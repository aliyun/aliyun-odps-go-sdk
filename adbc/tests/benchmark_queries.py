# Licensed under the Apache License, Version 2.0.

"""Compare the three query paths using the same deterministic IPC response."""

import os
from pathlib import Path
import resource
import subprocess
import sys
from time import perf_counter

from adbc_driver_manager import dbapi
import pyarrow as pa
import pyarrow.compute as pc
import pytest


SQL = "SELECT id FROM benchmark_fixture"
SCHEMA = pa.schema([("id", pa.int64())])
SAMPLES = 5


def measure_python(endpoint, expected_rows):
    options = {"maxcompute.endpoint": endpoint, "maxcompute.project": "adbc_fixture"}
    first_batch = total = read_time = 0.0
    with dbapi.connect(
        driver=os.environ["MAXCOMPUTE_ADBC_LIBRARY"], db_kwargs=options, autocommit=True
    ) as conn, conn.cursor() as cursor:
        for _ in range(SAMPLES):
            start = perf_counter()
            cursor.execute(SQL)
            read_start = perf_counter()
            with cursor.fetch_record_batch() as reader:
                assert reader.schema == SCHEMA
                first = reader.read_next_batch()
                ready = perf_counter()
                assert first.schema == SCHEMA
                count = first.num_rows
                checksum = pc.sum(first.column(0)).as_py()
                del first
                for batch in reader:
                    assert batch.schema == SCHEMA
                    count += batch.num_rows
                    checksum += pc.sum(batch.column(0)).as_py()
                first_batch += ready - start
                read_time += perf_counter() - read_start
            total += perf_counter() - start
            assert count == expected_rows
            assert checksum == expected_rows * (expected_rows - 1) // 2
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_mib = rss / (2**20 if sys.platform == "darwin" else 2**10)
    print(
        f"PythonADBC {SAMPLES} samples  {first_batch * 1000 / SAMPLES:.3f} ms/first_batch  "
        f"{total * 1000 / SAMPLES:.3f} ms/query  {expected_rows * SAMPLES / read_time:,.0f} rows/s  "
        f"{expected_rows * SAMPLES * 8 / read_time / 2**20:.2f} MiB/s  {rss_mib:.1f} MiB peak RSS"
    )


@pytest.mark.parametrize(
    "maxcompute",
    [
        (SQL, [range(1024)]),
        (SQL, [range(i, i + 65536) for i in range(0, 262144, 65536)], "lz4"),
    ],
    indirect=True,
    ids=["1024-rows", "262144-rows-lz4"],
)
def test_query_benchmarks(maxcompute, query_events):
    endpoint = maxcompute["maxcompute.endpoint"]
    rows = str(query_events.row_count)
    env = {
        **os.environ,
        "MAXCOMPUTE_ADBC_BENCHMARK_ENDPOINT": endpoint,
        "MAXCOMPUTE_ADBC_BENCHMARK_ROWS": rows,
    }
    print(f"\n{rows} fixture rows", flush=True)
    subprocess.run(
        ["go", "test", "-run", "^$", "-bench", "^BenchmarkQuery$", "-benchmem", f"-benchtime={SAMPLES}x", "./driver"],
        cwd=Path(__file__).resolve().parents[1], env=env, check=True, timeout=120,
    )
    subprocess.run(
        [sys.executable, __file__, endpoint, rows], check=True, timeout=30,
    )


if __name__ == "__main__":
    measure_python(sys.argv[1], int(sys.argv[2]))

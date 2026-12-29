# MaxCompute ADBC Driver

The driver connects to MaxCompute using the Go SDK. It streams SQL results as
Arrow record batches and appends Arrow data to existing managed tables through
Storage API V2. The candidate targets CPython 3.13 on Linux x86_64 and macOS arm64. The
driver uses the ADBC 1.1 C ABI. [Design](DESIGN.md)

## Install

See the [prerelease installation and usage guide](../docs/maxcompute.md)
for Linux x86_64 and macOS 13+ arm64. Windows is a documented platform
exception until DLL export and installation checks are available.
[Build from source](#build-and-test) or install a trusted local candidate
with dbc 0.3.1. The proposed registry name is `maxcompute`.
The [Foundry External model](https://adbc-drivers.org/building-drivers/#repository-modes)
allows building this driver and the SDK from one checkout.

## ADBC 1.1 coverage

| Capability | First-version behavior |
| --- | --- |
| Connect and inspect | AK or explicit STS credentials, driver information, and the configured catalog and schema. |
| Configure execution | String and typed query options on databases, connections, and statements. |
| Browse metadata | `GetObjects` lists catalogs, schemas, tables, and columns within the connected project. It supports search patterns and table type filters. Two-level projects use an unnamed schema. |
| Describe tables | `GetTableTypes` reports five MaxCompute object types. `GetTableSchema` returns typed data columns followed by partition columns. |
| Read statistics | `GetStatistics` exposes cached row counts for managed, unpartitioned tables when MaxCompute reports them. `GetStatisticNames` returns an empty list because the row count uses the standard ADBC key. |
| Query and stream | Non-parameterized SQL returns Arrow batches with the server's field types. Empty results retain their schema. |
| Inspect a query schema | `adbc_execute_schema(sql)` asks MaxCompute to describe one query with `EXPLAIN OUTPUT`. The resulting Arrow fields are nullable because the explanation provides column names and types. |
| Execute a SQL update | Execute a non-parameterized SQL statement through the SQL service. The driver reports the affected row count as unknown (`-1`). |
| Append Arrow data | `Bind` and `BindStream` supply Arrow data for direct Storage API V2 append to an existing managed table or specified partition. A confirmed upload returns the number of rows written. |
| Reopen a result partition | `ExecutePartitions` returns one partition for a non-empty result to preserve row order. `ReadPartition` can reopen it on a separately authenticated connection to the same project and Storage route for the life of the result snapshot. |
| Cancel and diagnose | Cancel SQL execution, result reads, metadata requests and Storage upload requests. ADBC errors include safe request, instance or upload session identifiers when available. |
| Transactions | The driver runs in autocommit mode. Calls to `Commit` and `Rollback` return `INVALID_STATE`. |
| Pending | Prepared statements and SQL parameter binding, ingest modes involving table creation or replacement, Substrait, constraints, column statistics, and parallel result partitions. |

[ADBC API standard](https://arrow.apache.org/adbc/current/format/specification.html) · [C API inventory and coverage](API-COVERAGE.md)

## Build and test

Use Go 1.26.11 or newer, a C compiler, Python 3.13, and OpenSSL. On macOS,
build with Go 1.27 or newer so the driver can load the fixture certificate
from `SSL_CERT_FILE`. The candidate workflow uses Go 1.27.4 on both platforms.
From this directory, build against the SDK in the checkout and run the
offline tests over a local TLS connection.

```sh
python3.13 -m venv .venv
. .venv/bin/activate
python -m pip install -r tests/requirements-foundry.txt
export MAXCOMPUTE_ADBC_LIBRARY="$(GOEXPERIMENT=cgocheck2 bash build.sh)"
ADBC_PYTHON=python bash tests/run.sh
ADBC_PYTHON=python bash tests/run.sh --foundry
```

The shared library exports `AdbcDriverInit` and `AdbcDriverMaxcomputeInit`.
Regenerate the bindings with `bash generate-ffi.sh` using `goimports` from
`golang.org/x/tools@v0.52.0`, clang-format 21.1.8 and `patch`.

Run `ADBC_TEST_STS=1 ADBC_PYTHON=python bash tests/run.sh -k preserves_bigint`
to verify STS signing against the fixture. Run
`ADBC_PYTHON=python bash tests/run.sh --benchmark -s` for a local comparison of
Go SDK, Go ADBC, and Python ADBC. Rebuild without `GOEXPERIMENT=cgocheck2` for
performance measurements. The benchmark checks each result before reporting
latency, throughput, and memory measurements.

The [candidate workflow](../.github/workflows/adbc-release.yml) builds Linux
x86_64 in the Foundry manylinux2014 image and macOS arm64 on a native runner.
It checks exported symbols and dependencies, bundles notices and licenses,
then runs both test suites and an STS signing check on the installed driver.
The [shared validation cases](tests/foundry_checks.py) exercise the URI,
metadata, errors, multi-batch queries, nulls, strings, booleans and BIGINT.
The local TLS fixture requires no cloud account.

From this directory in the Linux build image or on Apple silicon, with the
test environment above, Git, dbc 0.3.1 and Go's bin directory on PATH, run

```sh
GOWORK=off go install github.com/google/go-licenses/v2@v2.0.1
bash package.sh 0.1.0-alpha.1
ADBC_PYTHON=python bash tests/verify-package.sh \
    "dist/maxcompute_$(go env GOOS)_$(go env GOARCH)_v0.1.0-alpha.1.tar.gz" 0.1.0-alpha.1 --all
```

## Query a project

Provide the target project's MaxCompute endpoint and name. Set
`ALIBABA_CLOUD_ACCESS_KEY_ID` and `ALIBABA_CLOUD_ACCESS_KEY_SECRET` in the
environment before starting the application. Include
`ALIBABA_CLOUD_SECURITY_TOKEN` for STS credentials. Start a new process after
changing credentials.

Use the standard ADBC `uri` option to provide the service endpoint and
project together. The `maxcompute://` scheme uses HTTPS. Keep the endpoint
path (usually `/api`) and add `project` and optionally `schema` as query
parameters. A full `https://` endpoint works too. An explicit `http://`
endpoint uses unencrypted transport.

~~~python
from adbc_driver_manager import dbapi

with dbapi.connect(
    driver="maxcompute",
    uri="maxcompute://service.cn-hangzhou.maxcompute.aliyun.com/api?project=demo&schema=analytics",
    autocommit=True,
) as connection, connection.cursor() as cursor:
    cursor.execute("SELECT 1")
    print(cursor.fetchone())
~~~

With the driver loaded by path, replace `"maxcompute"` with the shared
library path. The existing `maxcompute.endpoint`, `maxcompute.project`
and `maxcompute.schema` options still work. You can also supply `project`
or `schema` separately. If both forms specify a setting, their values must
agree. Duplicate parameters, unknown parameters, user information and
fragments are rejected. Keep credentials out of the URI.

The driver discovers the Tunnel endpoint by default. Set
`maxcompute.tunnel_endpoint` to supply one, `maxcompute.storage_quota` to
select a Storage quota, and `maxcompute.schema` to set the default SQL schema.
`maxcompute.query_timeout` bounds a statement execution, including reading SQL
results or uploading Arrow batches. It accepts a Go duration such as `2m`, an
integer number of seconds, or floating-point seconds. Use zero to disable the
driver timeout. Read a fractional value using the double or string getter.

`maxcompute.hints.<flag>` sets a MaxCompute SQL flag. Set
`maxcompute.hints_json` to a UTF-8 JSON object of string values as bytes to
replace the flags on that handle. Connections inherit query options when opened
and statements inherit them when created. Set typed connection options on the
open connection. To enable DECIMAL 2.0 on a project with legacy type settings, set
`maxcompute.hints.odps.sql.type.system.odps2` and
`maxcompute.hints.odps.sql.decimal.odps2` to `"true"`.
[MaxCompute DECIMAL data type](https://www.alibabacloud.com/help/en/maxcompute/decimal-data-type)

```python
import os

from adbc_driver_manager import dbapi

with dbapi.connect(
    driver=os.getenv("MAXCOMPUTE_ADBC_LIBRARY", "maxcompute"),
    autocommit=True,
    db_kwargs={
        "maxcompute.endpoint": os.environ["MAXCOMPUTE_ENDPOINT"],
        "maxcompute.project": os.environ["MAXCOMPUTE_PROJECT"],
        "maxcompute.query_timeout": "2m",
    },
) as connection, connection.cursor() as cursor:
    cursor.execute("SELECT CAST(4294967296 AS BIGINT) AS id")
    with cursor.fetch_record_batch() as reader:
        for batch in reader:
            print(batch)
```

## Write data

Set a SQL statement and call `execute_update()` to run DDL or DML through the
SQL service.

```python
cursor.adbc_statement.set_sql_query("CREATE TABLE IF NOT EXISTS target_table (id BIGINT)")
cursor.adbc_statement.execute_update()
```

Use `adbc_ingest(..., mode="append")` with an Arrow batch or stream to write to
an existing managed table in the connected project. The driver looks up the
table schema and sends Arrow batches directly to Storage API V2.

```python
import pyarrow as pa

batch = pa.record_batch({"id": pa.array([42, 4294967296], type=pa.int64())})
reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
assert cursor.adbc_ingest("target_table", reader, mode="append") == 2
```

Arrow fields must match the names, order and Arrow types of the table's data
columns. For a partitioned table, set the statement option
`maxcompute.ingest.partition` to a complete existing partition spec such as
`ds='20261123'` and bind only data columns. Use `db_schema_name` to qualify the
table in a project with schemas.

Storage API V2 commits each upload session. If a commit response is lost, the
error includes `maxcompute.storage_session_id` for status verification before
resubmitting. Rebind data before executing another append.
[ADBC bulk ingestion](https://arrow.apache.org/adbc/25/format/specification.html#bulk-data-ingestion) · [Go SDK Storage API V2 writes](../docs/storage-v2.md#read-and-write-tables)

Use the consumer's standard ADBC Driver Manager to load either entrypoint.
Driver development and packaging follow the
[Apache Arrow driver authoring guide](https://arrow.apache.org/adbc/current/driver/authoring.html)
and the [Foundry shared library requirements](https://adbc-drivers.org/building-drivers/shared-library-requirements.html).

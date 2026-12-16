import json
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

from adbc_driver_manager import AdbcStatusCode
from adbc_driver_manager import dbapi
import pyarrow as pa
import pytest


TWO_ROW_QUERY = "SELECT CAST(1 AS BIGINT) AS id UNION ALL SELECT CAST(2 AS BIGINT) AS id"
DECIMAL_QUERY = "SELECT CAST('1234567890.123456789012345678' AS DECIMAL(38,18)) AS id"
DECIMAL_VALUE = Decimal("1234567890.123456789012345678")


def test_query_preserves_bigint(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT CAST(4294967296 AS BIGINT) AS id")
            with cursor.fetch_record_batch() as reader:
                assert reader.schema.names == ["id"]
                assert reader.schema.field("id").type == pa.int64()
                assert reader.read_all().column("id").to_pylist() == [4_294_967_296]


@pytest.mark.parametrize("maxcompute", [("SELECT CAST(1 AS BIGINT) AS id WHERE 1=0", [])], indirect=True)
def test_empty_result_preserves_schema(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT CAST(1 AS BIGINT) AS id WHERE 1=0")
            with cursor.fetch_record_batch() as reader:
                assert reader.schema == pa.schema([("id", pa.int64())])
                assert list(reader) == []


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]])], indirect=True)
def test_retained_batch_survives_advance_and_close(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(TWO_ROW_QUERY)
            with cursor.fetch_record_batch() as reader:
                first = reader.read_next_batch()
                second = reader.read_next_batch()
                assert first.schema == second.schema == reader.schema
                assert second.column("id").to_pylist() == [2]
    assert first.column("id").to_pylist() == [1]


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]])], indirect=True)
def test_cancel_after_execute_stops_the_result_stream(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(TWO_ROW_QUERY)
            with cursor.fetch_record_batch() as reader:
                first = reader.read_next_batch()
                cursor.adbc_cancel()
                with pytest.raises((pa.ArrowCancelled, pa.ArrowIOError), match="(?i)cancel"):
                    reader.read_next_batch()
    assert first.column("id").to_pylist() == [1]


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]], "running")], indirect=True)
def test_cancel_while_waiting_requests_instance_termination(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor, ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(cursor.execute, TWO_ROW_QUERY)
            try:
                assert query_events.polling.wait(5)
                cursor.adbc_cancel()
                with pytest.raises(dbapi.Error) as error:
                    pending.result(timeout=5)
                assert error.value.status_code == AdbcStatusCode.CANCELLED
                assert query_events.terminated.wait(3), str(error.value)
            finally:
                query_events.finished.set()


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]], "running")], indirect=True)
@pytest.mark.parametrize("timeout", ["750ms", 0.75])
def test_query_timeout_ends_waiting(driver_path, maxcompute, query_events, timeout):
    options = {**maxcompute, "maxcompute.query_timeout": timeout}
    with dbapi.connect(driver=driver_path, db_kwargs=options, autocommit=True) as conn:
        with conn.cursor() as cursor, ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(cursor.execute, TWO_ROW_QUERY)
            try:
                assert query_events.polling.wait(5)
                with pytest.raises(dbapi.Error) as error:
                    pending.result(timeout=3)
                assert error.value.status_code == AdbcStatusCode.TIMEOUT
            finally:
                query_events.finished.set()


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]], "denied")], indirect=True)
def test_permission_error_exposes_only_safe_details(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            with pytest.raises(dbapi.Error) as error:
                cursor.execute(TWO_ROW_QUERY)
    assert error.value.status_code == AdbcStatusCode.UNAUTHORIZED
    assert "fixture-private-sql" not in str(error.value)
    assert dict(error.value.details) == {
        b"maxcompute.request_id": b"fixture-request-id",
        b"maxcompute.error_code": b"NoPermission",
    }


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]], "named_route")], indirect=True)
def test_query_uses_configured_schema_and_tunnel_quota(driver_path, maxcompute):
    options = {
        **maxcompute,
        "maxcompute.schema": "fixture_schema",
        "maxcompute.tunnel_endpoint": maxcompute["maxcompute.endpoint"],
        "maxcompute.storage_quota": "fixture_quota",
    }
    with dbapi.connect(driver=driver_path, db_kwargs=options, autocommit=True) as conn:
        assert conn.adbc_current_catalog == "adbc_fixture"
        assert conn.adbc_current_db_schema == "fixture_schema"
        with conn.cursor() as cursor:
            cursor.execute(TWO_ROW_QUERY)
            assert cursor.fetch_arrow_table().column("id").to_pylist() == [1, 2]


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1]], "short_result")], indirect=True)
def test_short_result_reports_stream_error_after_first_batch(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(TWO_ROW_QUERY)
            with cursor.fetch_record_batch() as reader:
                first = reader.read_next_batch()
                with pytest.raises(pa.ArrowIOError, match="incomplete Arrow stream"):
                    reader.read_next_batch()
    assert first.column("id").to_pylist() == [1]


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]], "no_receipt")], indirect=True)
def test_lost_submission_receipt_reports_unknown_outcome(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            with pytest.raises(dbapi.Error, match="submission outcome unknown") as error:
                cursor.execute(TWO_ROW_QUERY)
    assert error.value.status_code == AdbcStatusCode.IO
    assert query_events.submissions == [TWO_ROW_QUERY + "\n;"]


@pytest.mark.parametrize("maxcompute", [(DECIMAL_QUERY, [[DECIMAL_VALUE]], "decimal")], indirect=True)
@pytest.mark.parametrize("statement_hints", [False, True], ids=["database-strings", "statement-bytes"])
def test_query_applies_sql_hints_and_preserves_decimal(driver_path, maxcompute, statement_hints):
    options = dict(maxcompute)
    if not statement_hints:
        options["maxcompute.hints.odps.sql.type.system.odps2"] = "true"
        options["maxcompute.hints.odps.sql.decimal.odps2"] = "true"
    with dbapi.connect(driver=driver_path, db_kwargs=options, autocommit=True) as conn:
        with conn.cursor() as cursor:
            if statement_hints:
                cursor.adbc_statement.set_options(**{
                    "maxcompute.hints_json": b'{"odps.sql.type.system.odps2":"true","odps.sql.decimal.odps2":"true"}',
                })
            cursor.execute(DECIMAL_QUERY)
            with cursor.fetch_record_batch() as reader:
                assert reader.schema.field("id").type == pa.decimal128(38, 18)
                assert reader.read_all().column("id").to_pylist() == [DECIMAL_VALUE]


@pytest.mark.parametrize("maxcompute", [("SELECT (", [], "invalid_sql")], indirect=True)
def test_sql_parse_error_exposes_service_code_without_sql_text(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            with pytest.raises(dbapi.Error) as error:
                cursor.execute("SELECT (")
    assert error.value.status_code == AdbcStatusCode.INVALID_ARGUMENT
    assert "fixture-private-sql" not in str(error.value)
    assert dict(error.value.details) == {
        b"maxcompute.instance_id": b"fixture-instance",
        b"maxcompute.error_code": b"ODPS-0130161",
    }


def mixed_type_batch():
    fields = [
        pa.field("标记", pa.string()),
        pa.field("raw", pa.binary()),
        pa.field("ts", pa.timestamp("ns", "UTC")),
        pa.field("local_ts", pa.timestamp("ns")),
        pa.field("detail", pa.struct([
            pa.field("flags", pa.list_(pa.bool_())),
            pa.field("attributes", pa.map_(pa.string(), pa.int32())),
        ])),
    ]
    data = [
        ["有效", None],
        [b"\x00\xff", b""],
        [1234567890012345678, None],
        [1234567890012345679, None],
        [{"flags": [True, None, False], "attributes": [("weight", 3)]}, None],
    ]
    return pa.record_batch(
        [pa.array(values, type=field.type) for values, field in zip(data, fields, strict=True)],
        schema=pa.schema(fields),
    )


MIXED_TYPE_QUERY = "SELECT * FROM mixed_type_fixture"


@pytest.mark.parametrize("maxcompute", [(MIXED_TYPE_QUERY, [mixed_type_batch()], "lz4")], indirect=True)
def test_arrow_stream_preserves_nested_values_and_nanosecond_timestamps(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(MIXED_TYPE_QUERY)
            with cursor.fetch_record_batch() as reader:
                batch = reader.read_next_batch()
    assert batch.schema.field("ts").type == pa.timestamp("ns", "UTC")
    assert batch.schema.field("local_ts").type == pa.timestamp("ns")
    assert batch.column("ts").cast(pa.int64()).to_pylist() == [1_234_567_890_012_345_678, None]
    assert batch.column("local_ts").cast(pa.int64()).to_pylist() == [1_234_567_890_012_345_679, None]
    assert batch.column("标记").to_pylist() == ["有效", None]
    assert batch.column("raw").to_pylist() == [b"\x00\xff", b""]
    assert batch.column("detail").to_pylist() == [
        {"flags": [True, None, False], "attributes": [("weight", 3)]}, None,
    ]


SCHEMA_QUERY = (
    "SELECT CAST(4294967296 AS BIGINT) AS id, CAST('123.45' AS DECIMAL(10,2)) AS amount, "
    "'x;y' AS label -- comment;"
)


@pytest.mark.parametrize("maxcompute", [(f"EXPLAIN OUTPUT {SCHEMA_QUERY}", [], "explain_schema")], indirect=True)
def test_schema_only_request_explains_one_query_without_running_it(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            option = "maxcompute.hints.odps.sql.select.output.format"
            cursor.adbc_statement.set_options(**{option: "plain"})
            schema = cursor.adbc_execute_schema(SCHEMA_QUERY)
            assert cursor.adbc_statement.get_option(option) == "plain"
    assert schema == pa.schema([("id", pa.int64()), ("amount", pa.decimal128(10, 2)), ("label", pa.string())])
    assert query_events.submissions == [f"EXPLAIN OUTPUT {SCHEMA_QUERY}\n;"]
    assert query_events.sql_requests == 1


@pytest.mark.parametrize("maxcompute", [
    (f"EXPLAIN OUTPUT {SCHEMA_QUERY}", [], "explain_schema", "malformed_explain"),
], indirect=True)
def test_schema_only_request_rejects_missing_server_columns(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor, pytest.raises(dbapi.Error) as error:
            cursor.adbc_execute_schema(SCHEMA_QUERY)
    assert error.value.status_code == AdbcStatusCode.INVALID_DATA


def test_schema_only_request_rejects_multiple_statements(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor, pytest.raises(dbapi.Error) as error:
            cursor.adbc_execute_schema("SELECT 'x;y' AS label; /* comment; */ SELECT 2")
    assert error.value.status_code == AdbcStatusCode.INVALID_ARGUMENT
    assert query_events.submissions == []
    assert query_events.sql_requests == 0


@pytest.mark.parametrize("maxcompute", [(TWO_ROW_QUERY, [[1], [2]], "partitioned")], indirect=True)
@pytest.mark.parametrize("legacy_descriptor", [False, True], ids=["task-reference", "legacy"])
def test_result_partition_reopens_on_a_new_connection(driver_path, maxcompute, query_events, legacy_descriptor):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as producer:
        with producer.cursor() as cursor:
            partitions, schema = cursor.adbc_execute_partitions(TWO_ROW_QUERY)
    assert schema == pa.schema([("id", pa.int64())])
    assert len(partitions) == 1
    assert b"fixture-producer-route" not in partitions[0]
    descriptor = json.loads(partitions[0])
    assert descriptor["task"] == "AnonymousSQLTask"
    if legacy_descriptor:
        del descriptor["task"]
    partition = json.dumps(descriptor).encode()

    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as worker:
        with worker.cursor() as cursor:
            cursor.adbc_read_partition(partition)
            assert cursor.fetch_arrow_table().column("id").to_pylist() == [1, 2]
    assert query_events.submissions == [TWO_ROW_QUERY + "\n;"]
    assert query_events.partition_reads == [(1, "fixture-producer-route"), (2, "fixture-worker-route")]


@pytest.mark.parametrize("maxcompute", [("SELECT CAST(1 AS BIGINT) AS id WHERE 1=0", [], "partitioned")], indirect=True)
def test_empty_partitioned_query_returns_schema_without_descriptors(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            partitions, schema = cursor.adbc_execute_partitions("SELECT CAST(1 AS BIGINT) AS id WHERE 1=0")
    assert partitions == []
    assert schema == pa.schema([("id", pa.int64())])


def test_invalid_partition_fails_before_opening_a_snapshot(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            with pytest.raises(dbapi.Error) as error:
                cursor.adbc_read_partition(b"invalid-result-partition")
    assert error.value.status_code == AdbcStatusCode.INVALID_ARGUMENT


SQL_UPDATE = "INSERT INTO orders VALUES (11)"


@pytest.mark.parametrize("maxcompute", [(SQL_UPDATE, [], "sql_update")], indirect=True)
def test_explicit_sql_update_waits_for_job_without_reading_a_result(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            statement = cursor.adbc_statement
            statement.set_sql_query(SQL_UPDATE)
            assert statement.execute_update() == -1
    assert query_events.submissions == [SQL_UPDATE + "\n;"]


def test_bound_arrow_data_cannot_be_silently_ignored_in_sql(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            statement = cursor.adbc_statement
            statement.set_sql_query("SELECT ?")
            statement.bind(pa.record_batch([pa.array([11])], names=["p"]))
            with pytest.raises(dbapi.Error) as error:
                statement.execute_query()
    assert error.value.status_code == AdbcStatusCode.NOT_IMPLEMENTED
    assert query_events.sql_requests == 0

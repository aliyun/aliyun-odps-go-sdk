from decimal import Decimal

from adbc_driver_manager import AdbcStatusCode, dbapi
import pyarrow as pa
import pytest


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "ingest")], indirect=True)
@pytest.mark.parametrize("stream", [False, True], ids=["batch", "stream"])
def test_append_writes_arrow_directly_through_storage(driver_path, maxcompute, query_events, stream):
    batch = pa.record_batch([pa.array([11, 42], type=pa.int64())], names=["id"])
    data = pa.RecordBatchReader.from_batches(batch.schema, [batch.slice(0, 1), batch.slice(1)]) if stream else batch
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            assert cursor.adbc_ingest("orders", data, mode="append") == 2
    assert query_events.sql_requests == 0
    assert query_events.writes == ([(0, [11]), (1, [42])] if stream else [(0, [11, 42])])
    assert query_events.write_actions == [
        "TableCreateWriteSession", "TableCreateWriteStream",
        *["TableWrite"] * (2 if stream else 1),
        "TableCloseWriteStream", "TableGetWriteSession", "TableCommitWriteSession",
    ]


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "ingest", "write_fails")], indirect=True)
def test_failed_batch_aborts_uncommitted_upload(driver_path, maxcompute, query_events):
    batch = pa.record_batch([pa.array([11, 42], type=pa.int64())], names=["id"])
    stream = pa.RecordBatchReader.from_batches(batch.schema, [batch.slice(0, 1), batch.slice(1)])
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor, pytest.raises(dbapi.Error) as error:
            cursor.adbc_ingest("orders", stream, mode="append")
    assert error.value.status_code == AdbcStatusCode.UNAUTHORIZED
    assert dict(error.value.details)[b"maxcompute.storage_session_id"] == b"fixture-upload"
    assert query_events.writes == [(0, [11])]
    assert query_events.write_actions == [
        "TableCreateWriteSession", "TableCreateWriteStream", "TableWrite", "TableWrite", "TableAbortWriteSession",
    ]


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "ingest", "commit_receipt_lost")], indirect=True)
def test_lost_commit_receipt_reports_uncertain_outcome(driver_path, maxcompute, query_events):
    batch = pa.record_batch([pa.array([11], type=pa.int64())], names=["id"])
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            with pytest.raises(dbapi.Error, match="commit outcome could not be confirmed") as error:
                cursor.adbc_ingest("orders", batch, mode="append")
            assert dict(error.value.details)[b"maxcompute.storage_session_id"] == b"fixture-upload"
            with pytest.raises(dbapi.Error) as retry:
                cursor.adbc_statement.execute_update()
            assert retry.value.status_code == AdbcStatusCode.INVALID_STATE
    assert query_events.write_actions.count("TableCommitWriteSession") == 1
    assert "TableAbortWriteSession" not in query_events.write_actions


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "ingest", "commit_preflight_fails")], indirect=True)
def test_commit_preflight_failure_aborts_without_sending_commit(driver_path, maxcompute, query_events):
    batch = pa.record_batch([pa.array([11], type=pa.int64())], names=["id"])
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor, pytest.raises(dbapi.Error) as error:
            cursor.adbc_ingest("orders", batch, mode="append")
    assert error.value.status_code == AdbcStatusCode.UNAUTHORIZED
    assert "commit outcome could not be confirmed" not in str(error.value)
    assert query_events.write_actions[-2:] == ["TableGetWriteSession", "TableAbortWriteSession"]
    assert "TableCommitWriteSession" not in query_events.write_actions


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "ingest")], indirect=True)
def test_append_rejects_schema_mismatch_before_staging(driver_path, maxcompute, query_events):
    batch = pa.record_batch([pa.array(["eleven"], type=pa.string())], names=["id"])
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor, pytest.raises(dbapi.Error) as error:
            cursor.adbc_ingest("orders", batch, mode="append")
    assert error.value.status_code == AdbcStatusCode.INVALID_ARGUMENT
    assert query_events.write_actions == []


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "ingest", "partition_ingest")], indirect=True)
def test_append_routes_to_an_explicit_partition(driver_path, maxcompute, query_events):
    batch = pa.record_batch([
        pa.array([21], type=pa.int64()),
        pa.array([Decimal("12.34")], type=pa.decimal128(38, 18)),
    ], names=["id", "amount"])
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.adbc_statement.set_options(**{"maxcompute.ingest.partition": "ds='20261123'"})
            assert cursor.adbc_ingest("sales", batch, mode="append", db_schema_name="analytics") == 1
    assert query_events.sql_requests == 0
    assert query_events.writes == [(0, [21])]
    assert query_events.write_actions[-1] == "TableCommitWriteSession"

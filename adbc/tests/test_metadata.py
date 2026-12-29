from concurrent.futures import ThreadPoolExecutor
import os

from adbc_driver_manager import AdbcStatusCode, dbapi
import pyarrow as pa
import pytest


def test_driver_reports_packaged_version(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        assert conn.adbc_get_info()["driver_version"] == os.getenv("ADBC_DRIVER_VERSION", "0.1.0-dev")


def test_table_schema_includes_data_and_partition_columns(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        schema = conn.adbc_get_table_schema(
            "sales", catalog_filter="adbc_fixture", db_schema_filter="analytics"
        )
    assert schema == pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("amount", pa.decimal128(38, 18)),
        pa.field("ds", pa.string(), nullable=False),
    ])


def test_table_types_report_maxcompute_objects(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        assert set(conn.adbc_get_table_types()) == {
            "MANAGED_TABLE", "EXTERNAL_TABLE", "VIRTUAL_VIEW", "MATERIALIZED_VIEW", "OBJECT_TABLE",
        }


def test_catalog_and_schema_patterns_include_later_pages(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.adbc_get_objects(
            depth="db_schemas", catalog_filter="ADBC%", db_schema_filter="analyt_cs"
        ) as reader:
            rows = reader.read_all().to_pylist()
    assert rows == [{
        "catalog_name": "adbc_fixture",
        "catalog_db_schemas": [{"db_schema_name": "analytics", "db_schema_tables": None}],
    }]


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "prefix_required")], indirect=True)
def test_table_listing_preserves_types_and_filters_later_pages(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.adbc_get_objects(
            depth="tables", db_schema_filter="analytics", table_name_filter="SALES%",
            table_types_filter=["MANAGED_TABLE"],
        ) as reader:
            tables = reader.read_all().to_pylist()[0]["catalog_db_schemas"][0]["db_schema_tables"]
    assert tables == [{
        "table_name": "sales", "table_type": "MANAGED_TABLE",
        "table_columns": None, "table_constraints": None,
    }]


def test_column_filter_keeps_original_ordinal_and_metadata(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.adbc_get_objects(
            depth="columns", db_schema_filter="analytics", table_name_filter="sales",
            column_name_filter="a%t",
        ) as reader:
            table = reader.read_all().to_pylist()[0]["catalog_db_schemas"][0]["db_schema_tables"][0]
    columns = table["table_columns"]
    assert [
        (col["column_name"], col["ordinal_position"], col["remarks"], col["xdbc_is_nullable"])
        for col in columns
    ] == [("amount", 2, "Recorded amount", "YES")]


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "legacy_metadata")], indirect=True)
def test_legacy_project_lists_tables_under_an_unnamed_schema(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.adbc_get_objects(depth="tables", db_schema_filter="", table_name_filter="sales") as reader:
            catalog = reader.read_all().to_pylist()[0]
    assert catalog["catalog_db_schemas"] == [{
        "db_schema_name": "",
        "db_schema_tables": [{
            "table_name": "sales", "table_type": "MANAGED_TABLE",
            "table_columns": None, "table_constraints": None,
        }],
    }]


@pytest.mark.parametrize("maxcompute", [("SELECT 0", [], "blocked_metadata")], indirect=True)
def test_connection_cancel_interrupts_table_metadata_request(driver_path, maxcompute, query_events):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(conn.adbc_get_table_schema, "sales", db_schema_filter="analytics")
            try:
                assert query_events.polling.wait(4)
                conn.adbc_cancel()
                with pytest.raises(dbapi.Error) as error:
                    result.result(timeout=4)
                assert error.value.status_code == AdbcStatusCode.CANCELLED
            finally:
                query_events.finished.set()
        assert "MANAGED_TABLE" in conn.adbc_get_table_types()


def test_statistics_expose_cached_table_row_count(driver_path, maxcompute):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.adbc_get_statistics(
            catalog_filter="adbc_fixture", db_schema_filter="analytics", table_name_filter="orders"
        ) as reader:
            rows = reader.read_all().to_pylist()
    assert rows == [{
        "catalog_name": "adbc_fixture",
        "catalog_db_schemas": [{
            "db_schema_name": "analytics",
            "db_schema_statistics": [{
                "table_name": "orders", "column_name": None, "statistic_key": 6,
                "statistic_value": 421, "statistic_is_approximate": True,
            }],
        }],
    }]


@pytest.mark.parametrize(("maxcompute", "expected"), [
    (("SELECT 0", [], "missing_statistics"), []),
    (("SELECT 0", [], "empty_statistics"), [0]),
], indirect=["maxcompute"])
def test_statistics_distinguish_missing_and_zero_row_counts(driver_path, maxcompute, expected):
    with dbapi.connect(driver=driver_path, db_kwargs=maxcompute, autocommit=True) as conn:
        with conn.adbc_get_statistics(db_schema_filter="analytics", table_name_filter="orders") as reader:
            schema = reader.read_all().to_pylist()[0]["catalog_db_schemas"][0]
        with conn.adbc_get_statistic_names() as reader:
            names = reader.read_all()
    assert [row["statistic_value"] for row in schema["db_schema_statistics"]] == expected
    assert names.schema.names == ["statistic_name", "statistic_key"]
    assert names.num_rows == 0

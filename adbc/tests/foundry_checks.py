# Licensed under the Apache License, Version 2.0.

"""Run applicable Driver Foundry checks against the built driver."""

from pathlib import Path

from adbc_driver_manager import AdbcStatusCode, dbapi
from adbc_drivers_validation import model
from adbc_drivers_validation.tests import connection, query
import pyarrow as pa
import pytest


class MaxComputeQuirks(model.DriverQuirks):
    name = "maxcompute"
    driver_name = "ADBC MaxCompute Driver - Go"
    vendor_name = "MaxCompute"
    vendor_version = "unknown"
    short_version = "local"
    features = model.DriverFeatures(
        select_fixture_setup=False,
        connection_get_table_schema=True,
        get_objects=True,
        get_objects_tabletypes_filter=True,
        current_catalog="adbc_fixture",
        current_schema="analytics",
    )
    queries_paths = (Path(__file__).with_name("queries"),)

    def __init__(self, driver_path, options):
        self.driver = driver_path
        endpoint = options["maxcompute.endpoint"].replace("https://", "maxcompute://", 1)
        self.setup = model.DriverSetup(
            database={"uri": f"{endpoint}?project=adbc_fixture&schema=analytics"}
        )

    def is_table_not_found(self, error):
        return error.status_code == AdbcStatusCode.NOT_FOUND


@pytest.fixture
def driver(driver_path, maxcompute):
    return MaxComputeQuirks(driver_path, maxcompute)


@pytest.fixture
def conn(driver):
    with dbapi.connect(driver=driver.driver, db_kwargs=driver.setup.database, autocommit=True) as conn:
        yield conn


@pytest.fixture
def get_objects_table():
    return ("adbc_fixture", "analytics", "sales")


class TestFoundryConnection:
    test_get_info = connection.TestConnection.test_get_info
    test_get_info_arrow_version = connection.TestConnection.test_get_info_arrow_version
    test_current_catalog = connection.TestConnection.test_current_catalog
    test_current_db_schema = connection.TestConnection.test_current_db_schema
    test_get_objects_catalog = connection.TestConnection.test_get_objects_catalog
    test_get_objects_schema = connection.TestConnection.test_get_objects_schema
    test_get_objects_table_present = connection.TestConnection.test_get_objects_table_present
    test_get_objects_table_exact_table = connection.TestConnection.test_get_objects_table_exact_table
    test_get_table_schema_not_found = connection.TestConnection.test_get_table_schema_not_found
    test_get_objects_table_invalid_catalog = connection.TestConnection.test_get_objects_table_invalid_catalog
    test_get_objects_table_invalid_schema = connection.TestConnection.test_get_objects_table_invalid_schema
    test_get_objects_table_invalid_table = connection.TestConnection.test_get_objects_table_invalid_table
    test_unknown_option = connection.TestConnection.test_unknown_option


@pytest.mark.parametrize(
    "name,maxcompute",
    [
        ("bigint", ("SELECT CAST(4294967296 AS BIGINT) AS id", [[4_294_967_296]])),
        ("null", ("SELECT CAST(NULL AS BIGINT) AS id", [[None]])),
        ("batches", ("SELECT CAST(1 AS BIGINT) AS id UNION ALL SELECT CAST(2 AS BIGINT) AS id", [[1], [2]])),
        ("string", ("SELECT '中文' AS label", [pa.record_batch({"label": ["中文"]})])),
        ("boolean", ("SELECT TRUE AS flag", [pa.record_batch({"flag": [True]})])),
    ],
    indirect=["maxcompute"],
)
def test_foundry_query(driver, conn, name):
    case = driver.query_set.queries[f"maxcompute/{name}"]
    query.TestQuery().test_query(driver, conn, case, query_setup=None)

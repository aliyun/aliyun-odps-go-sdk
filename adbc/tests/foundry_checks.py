# Licensed under the Apache License, Version 2.0.

"""Run applicable Driver Foundry checks against the built driver."""

from pathlib import Path

from adbc_driver_manager import AdbcStatusCode, dbapi
from adbc_drivers_validation import model
from adbc_drivers_validation.tests import connection, query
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
        self.setup = model.DriverSetup(database={**options, "maxcompute.schema": "analytics"})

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


def test_foundry_bigint(driver, conn):
    case = driver.query_set.queries["maxcompute/bigint"]
    query.TestQuery().test_query(driver, conn, case, query_setup=None)

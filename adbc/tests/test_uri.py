# Licensed under the Apache License, Version 2.0.

import adbc_driver_manager as adbc
from adbc_driver_manager import dbapi
import pytest


@pytest.mark.parametrize("scheme", ["maxcompute", "https"])
def test_uri_connects_and_reads_arrow(driver_path, maxcompute, scheme):
    uri = maxcompute["maxcompute.endpoint"].replace("https:", scheme + ":") + "?project=adbc_fixture"
    with dbapi.connect(driver=driver_path, uri=uri, autocommit=True) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT CAST(4294967296 AS BIGINT) AS id")
        assert cursor.fetch_arrow_table().to_pylist() == [{"id": 4_294_967_296}]


def test_uri_preserves_endpoint_path_and_accepts_matching_options(driver_path):
    with adbc.AdbcDatabase(
        driver=driver_path, uri="maxcompute://[::1]:8443/service/api?project=test%5Fproject&schema=analytics",
        **{"maxcompute.project": "test_project", "maxcompute.endpoint": "https://[::1]:8443/service/api"},
    ) as db:
        assert db.get_option("maxcompute.endpoint") == "https://[::1]:8443/service/api"
        assert db.get_option("maxcompute.project") == "test_project"
        assert db.get_option("maxcompute.schema") == "analytics"


def test_endpoint_uri_can_use_separate_project(driver_path):
    with adbc.AdbcDatabase(driver=driver_path, uri="https://demo.invalid/api",
                           **{"maxcompute.project": "demo"}) as db:
        assert db.get_option("maxcompute.endpoint") == "https://demo.invalid/api"
        assert db.get_option("maxcompute.project") == "demo"


@pytest.mark.parametrize("key", ["project", "schema", "endpoint"])
def test_conflicting_uri_options_fail(driver_path, key):
    with pytest.raises(adbc.Error, match="conflict") as exc:
        adbc.AdbcDatabase(driver=driver_path, uri="maxcompute://demo.invalid/api?project=p&schema=s",
                          **{"maxcompute." + key: "different"})
    assert exc.value.status_code == adbc.AdbcStatusCode.INVALID_ARGUMENT


@pytest.mark.parametrize("uri", [
    "maxcompute://user:private-value@demo.invalid/api?project=p",
    "maxcompute://demo.invalid/api?project=p&password=private-value",
    "maxcompute://demo.invalid/api?project=p#private-value",
    "maxcompute://demo.invalid/api?project=p&project=private-value",
    "maxcompute://demo.invalid/api?project=p&schema=s&schema=other",
    "maxcompute://demo.invalid/api?project=%zzprivate-value",
    "maxcompute://demo.invalid/api?project=",
    "maxcompute://demo.invalid/api",
    "maxcompute:///api?project=p",
    "ftp://demo.invalid/api?project=p",
    "maxcompute://demo.invalid:private-value/api?project=p",
])
def test_bad_uri_fails_without_disclosing_input(driver_path, uri):
    with pytest.raises(adbc.Error) as exc:
        adbc.AdbcDatabase(driver=driver_path, uri=uri)
    assert exc.value.status_code == adbc.AdbcStatusCode.INVALID_ARGUMENT
    assert "private-value" not in str(exc.value)

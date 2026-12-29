import json

import adbc_driver_manager as adbc
import pytest


def test_database_gets_configured_strings(driver_path, maxcompute):
    with adbc.AdbcDatabase(
        driver=driver_path, **maxcompute, **{"maxcompute.query_timeout": "750ms"}
    ) as database:
        assert database.get_option("maxcompute.project") == "adbc_fixture"
        assert database.get_option("maxcompute.endpoint") == maxcompute["maxcompute.endpoint"]
        assert database.get_option("maxcompute.query_timeout") == "750ms"


def test_database_applies_typed_query_options(driver_path, maxcompute):
    options = {
        **maxcompute,
        "maxcompute.query_timeout": 2,
        "maxcompute.hints_json": b'{"odps.sql.type.system.odps2":"true"}',
    }
    with adbc.AdbcDatabase(driver=driver_path, **options) as database:
        assert database.get_option_int("maxcompute.query_timeout") == 2
        assert json.loads(database.get_option_bytes("maxcompute.hints_json")) == {
            "odps.sql.type.system.odps2": "true",
        }
        database.set_options(**{"maxcompute.query_timeout": 0.75})
        assert database.get_option_float("maxcompute.query_timeout") == 0.75
        assert database.get_option("maxcompute.query_timeout") == "750ms"


def test_connection_and_statement_inherit_and_override_query_options(driver_path, maxcompute):
    with adbc.AdbcDatabase(driver=driver_path, **maxcompute, **{"maxcompute.query_timeout": 2}) as database:
        with adbc.AdbcConnection(database) as connection:
            assert connection.get_option_int("maxcompute.query_timeout") == 2
            connection.set_options(**{
                "maxcompute.query_timeout": 0.75,
                "maxcompute.hints_json": b'{"odps.sql.type.system.odps2":"true"}',
            })
            assert connection.get_option_float("maxcompute.query_timeout") == 0.75
            assert database.get_option_int("maxcompute.query_timeout") == 2
            with adbc.AdbcStatement(connection) as statement:
                assert statement.get_option_float("maxcompute.query_timeout") == 0.75
                assert json.loads(statement.get_option_bytes("maxcompute.hints_json")) == {
                    "odps.sql.type.system.odps2": "true",
                }
                statement.set_options(**{
                    "maxcompute.query_timeout": 3,
                    "maxcompute.hints_json": b"{}",
                })
                assert statement.get_option_int("maxcompute.query_timeout") == 3
                assert statement.get_option_bytes("maxcompute.hints_json") == b"{}"
                assert "odps.sql.type.system.odps2" in json.loads(
                    connection.get_option_bytes("maxcompute.hints_json")
                )


def test_connection_uses_autocommit_without_manual_transactions(driver_path, maxcompute):
    with adbc.AdbcDatabase(driver=driver_path, **maxcompute) as database:
        with adbc.AdbcConnection(database) as connection:
            assert connection.get_option("adbc.connection.autocommit") == "true"
            with pytest.raises(adbc.Error) as mode:
                connection.set_options(**{"adbc.connection.autocommit": "false"})
            assert mode.value.status_code == adbc.AdbcStatusCode.NOT_IMPLEMENTED
            for operation in (connection.commit, connection.rollback):
                with pytest.raises(adbc.Error) as status:
                    operation()
                assert status.value.status_code == adbc.AdbcStatusCode.INVALID_STATE

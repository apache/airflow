#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import importlib.util
import json
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import current_thread
from time import sleep
from unittest import mock
from unittest.mock import MagicMock, Mock, patch

import jaydebeapi
import pytest

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.jdbc.hooks.jdbc import JdbcHook, suppress_and_warn

jdbc_conn_mock = Mock(
    spec=jaydebeapi.Connection,
    name="jdbc_conn",
    # ``jconn`` is set on the connection instance by jaydebeapi, so it is not part of the class spec.
    jconn=Mock(spec=["setAutoCommit", "getAutoCommit"]),
)
jdbc_conn_mock.name = "jdbc_conn"
logger = logging.getLogger(__name__)


def get_hook(
    hook_params=None,
    conn_params=None,
    conn_type: str | None = None,
    login: str | None = "login",
    password: str | None = "password",
    host: str | None = "host",
    schema: str | None = "schema",
    port: int | None = 1234,
    uri: str | None = None,
):
    hook_params = hook_params or {}
    conn_params = conn_params or {}
    connection = Connection(
        **{
            **dict(
                conn_type=conn_type,
                login=login,
                password=password,
                host=host,
                schema=schema,
                port=port,
                uri=uri,
            ),
            **conn_params,
        }
    )

    class MockedJdbcHook(JdbcHook):
        @classmethod
        def get_connection(cls, conn_id: str) -> Connection:
            return connection

    hook = MockedJdbcHook(**hook_params)
    return hook


class TestJdbcHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="jdbc_default",
                conn_type="jdbc",
                host="jdbc://localhost/",
                port=443,
                extra=json.dumps(
                    {
                        "driver_path": "/path1/test.jar,/path2/t.jar2",
                        "driver_class": "com.driver.main",
                    }
                ),
            )
        )

    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True, return_value=jdbc_conn_mock)
    def test_jdbc_conn_connection(self, jdbc_mock):
        jdbc_hook = JdbcHook()
        jdbc_conn = jdbc_hook.get_conn()
        assert jdbc_mock.called
        assert isinstance(jdbc_conn, Mock)
        assert jdbc_conn.name == jdbc_mock.return_value.name

    @pytest.mark.parametrize(
        ("login", "password"),
        [
            pytest.param("login", None, id="login-only"),
            pytest.param(None, None, id="no-credentials"),
        ],
    )
    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True)
    def test_get_conn_passes_credentials_unchanged(self, mock_connect, login, password):
        get_hook(login=login, password=password).get_conn()

        assert mock_connect.call_args.kwargs["driver_args"] == [login, password]

    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True)
    def test_jdbc_conn_set_autocommit(self, _):
        jdbc_hook = JdbcHook()
        jdbc_conn = jdbc_hook.get_conn()
        jdbc_hook.set_autocommit(jdbc_conn, False)
        jdbc_conn.jconn.setAutoCommit.assert_called_once_with(False)

    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True)
    def test_jdbc_conn_set_autocommit_when_not_supported(self, _):
        jdbc_hook = JdbcHook()
        jdbc_conn = jdbc_hook.get_conn()
        jdbc_conn.jconn.setAutoCommit.side_effect = jaydebeapi.Error()
        jdbc_hook.set_autocommit(jdbc_conn, False)

    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True)
    def test_jdbc_conn_get_autocommit(self, _):
        jdbc_hook = JdbcHook()
        jdbc_conn = jdbc_hook.get_conn()
        jdbc_hook.get_autocommit(jdbc_conn)
        jdbc_conn.jconn.getAutoCommit.assert_called_once_with()

    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True)
    def test_jdbc_conn_get_autocommit_when_not_supported_then_return_false(self, _):
        jdbc_hook = JdbcHook()
        jdbc_conn = jdbc_hook.get_conn()
        jdbc_conn.jconn.getAutoCommit.side_effect = jaydebeapi.Error()
        assert jdbc_hook.get_autocommit(jdbc_conn) is False

    def test_driver_hook_params(self):
        hook = get_hook(hook_params=dict(driver_path="Blah driver path", driver_class="Blah driver class"))
        assert hook.driver_path == "Blah driver path"
        assert hook.driver_class == "Blah driver class"

    def test_driver_in_extra_not_used(self):
        conn_params = dict(
            extra=json.dumps(dict(driver_path="ExtraDriverPath", driver_class="ExtraDriverClass"))
        )
        hook_params = {"driver_path": "ParamDriverPath", "driver_class": "ParamDriverClass"}
        hook = get_hook(conn_params=conn_params, hook_params=hook_params)
        assert hook.driver_path == "ParamDriverPath"
        assert hook.driver_class == "ParamDriverClass"

    def test_driver_extra_raises_warning_by_default(self, caplog):
        with caplog.at_level(logging.WARNING, logger="airflow.providers.jdbc.hooks.test_jdbc"):
            driver_path = get_hook(conn_params=dict(extra='{"driver_path": "Blah driver path"}')).driver_path
            assert (
                "You have supplied 'driver_path' via connection extra but it will not be used"
            ) in caplog.text
            assert driver_path is None

            driver_class = get_hook(
                conn_params=dict(extra='{"driver_class": "Blah driver class"}')
            ).driver_class
            assert (
                "You have supplied 'driver_class' via connection extra but it will not be used"
            ) in caplog.text
            assert driver_class is None

    @mock.patch.dict("os.environ", {"AIRFLOW__PROVIDERS_JDBC__ALLOW_DRIVER_PATH_IN_EXTRA": "TRUE"})
    @mock.patch.dict("os.environ", {"AIRFLOW__PROVIDERS_JDBC__ALLOW_DRIVER_CLASS_IN_EXTRA": "TRUE"})
    def test_driver_extra_works_when_allow_driver_extra(self):
        hook = get_hook(
            conn_params=dict(extra='{"driver_path": "Blah driver path", "driver_class": "Blah driver class"}')
        )
        assert hook.driver_path == "Blah driver path"
        assert hook.driver_class == "Blah driver class"

    def test_default_driver_set(self):
        with (
            patch.object(JdbcHook, "default_driver_path", "Blah driver path") as _,
            patch.object(JdbcHook, "default_driver_class", "Blah driver class") as _,
        ):
            hook = get_hook()
            assert hook.driver_path == "Blah driver path"
            assert hook.driver_class == "Blah driver class"

    def test_driver_none_by_default(self):
        hook = get_hook()
        assert hook.driver_path is None
        assert hook.driver_class is None

    def test_driver_extra_raises_warning_and_returns_default_driver_by_default(self, caplog):
        with patch.object(JdbcHook, "default_driver_path", "Blah driver path"):
            with caplog.at_level(logging.WARNING, logger="airflow.providers.jdbc.hooks.test_jdbc"):
                driver_path = get_hook(
                    conn_params=dict(extra='{"driver_path": "Blah driver path2"}')
                ).driver_path
                assert (
                    "have supplied 'driver_path' via connection extra but it will not be used"
                ) in caplog.text
                assert driver_path == "Blah driver path"

        with patch.object(JdbcHook, "default_driver_class", "Blah driver class"):
            with caplog.at_level(logging.WARNING, logger="airflow.providers.jdbc.hooks.test_jdbc"):
                driver_class = get_hook(
                    conn_params=dict(extra='{"driver_class": "Blah driver class2"}')
                ).driver_class
                assert (
                    "have supplied 'driver_class' via connection extra but it will not be used"
                ) in caplog.text
                assert driver_class == "Blah driver class"

    def test_suppress_and_warn_when_raised_exception_is_suppressed(self):
        with pytest.warns(UserWarning, match="Exception suppressed: Foo Bar"):
            with suppress_and_warn(RuntimeError):
                raise RuntimeError("Foo Bar")

    def test_suppress_and_warn_when_raised_exception_is_not_suppressed(self):
        with pytest.raises(RuntimeError, match="Spam Egg"):
            with suppress_and_warn(KeyError):
                raise RuntimeError("Spam Egg")

    def test_sqlalchemy_url_without_sqlalchemy_scheme(self):
        hook_params = {"driver_path": "ParamDriverPath", "driver_class": "ParamDriverClass"}
        hook = get_hook(hook_params=hook_params)

        with pytest.raises(ValueError, match="'sqlalchemy_scheme' must be defined"):
            hook.sqlalchemy_url

    def test_sqlalchemy_url_with_sqlalchemy_scheme(self):
        conn_params = dict(extra=json.dumps(dict(sqlalchemy_scheme="mssql")))
        hook_params = {"driver_path": "ParamDriverPath", "driver_class": "ParamDriverClass"}
        hook = get_hook(conn_params=conn_params, hook_params=hook_params)

        expected = "mssql://login:password@host:1234/schema"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_sqlalchemy_url_with_sqlalchemy_scheme_and_query(self):
        conn_params = dict(
            extra=json.dumps(dict(sqlalchemy_scheme="mssql", sqlalchemy_query={"servicename": "test"}))
        )
        hook_params = {"driver_path": "ParamDriverPath", "driver_class": "ParamDriverClass"}
        hook = get_hook(conn_params=conn_params, hook_params=hook_params)

        expected = "mssql://login:password@host:1234/schema?servicename=test"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_sqlalchemy_url_with_sqlalchemy_scheme_and_wrong_query_value(self):
        conn_params = dict(extra=json.dumps(dict(sqlalchemy_scheme="mssql", sqlalchemy_query="wrong type")))
        hook_params = {"driver_path": "ParamDriverPath", "driver_class": "ParamDriverClass"}
        hook = get_hook(conn_params=conn_params, hook_params=hook_params)

        with pytest.raises(TypeError, match="'sqlalchemy_query' must be of type dict"):
            hook.sqlalchemy_url

    def test_sqlalchemy_url_raises_when_sqlalchemy_is_not_installed(self):
        conn_params = dict(extra=json.dumps(dict(sqlalchemy_scheme="mssql")))
        hook = get_hook(conn_params=conn_params)

        with patch.dict("sys.modules", {"sqlalchemy.engine": None}):
            with pytest.raises(
                AirflowOptionalProviderFeatureException,
                match=r"apache-airflow-providers-jdbc\[sqlalchemy\]",
            ):
                hook.sqlalchemy_url

    def test_get_sqlalchemy_engine_verify_creator_is_being_used(self):
        jdbc_hook = get_hook(
            conn_params=dict(extra={"sqlalchemy_scheme": "sqlite"}),
            login=None,
            password=None,
            host=None,
            schema=":memory:",
            port=None,
        )

        with sqlite3.connect(":memory:") as connection:
            jdbc_hook.get_conn = lambda: connection
            engine = jdbc_hook.get_sqlalchemy_engine()
            assert engine.connect().connection.connection == connection

    def test_dialect_name(self):
        jdbc_hook = get_hook(
            conn_params=dict(extra={"sqlalchemy_scheme": "hana"}),
            conn_type="jdbc",
            login=None,
            password=None,
            host="localhost",
            schema="sap",
            port=30215,
        )

        assert jdbc_hook.dialect_name == "hana"

    def test_dialect_name_when_host_is_jdbc_url(self):
        jdbc_hook = get_hook(
            conn_params=dict(
                extra={
                    "driver_class": "com.sap.db.jdbc.Driver",
                    "driver_path": "/usr/local/lib/java/ngdbc.jar",
                    "placeholder": "?",
                    "sqlalchemy_scheme": "hana",
                    "replace_statement_format": "UPSERT {} {} VALUES ({}) WITH PRIMARY KEY",
                }
            ),
            conn_type="jdbc",
            login=None,
            password=None,
            host="jdbc:sap://localhost:30015",
        )

        assert jdbc_hook.dialect_name == "hana"

    def test_get_conn_thread_safety(self):
        mock_conn = MagicMock(spec=jaydebeapi.Connection)
        open_connections = 0

        def connect_side_effect(*args, **kwargs):
            nonlocal open_connections
            open_connections += 1
            logger.debug("Thread %s has %s open connections", current_thread().name, open_connections)

            try:
                if open_connections > 1:
                    raise OSError("JVM is already started")
            finally:
                sleep(0.1)  # wait a bit before releasing the connection again
                open_connections -= 1

            return mock_conn

        with patch.object(
            jaydebeapi, "connect", side_effect=connect_side_effect, autospec=True
        ) as mock_connect:
            jdbc_hook = get_hook()

            def call_get_conn():
                conn = jdbc_hook.get_conn()
                assert conn is mock_conn

            with ThreadPoolExecutor(max_workers=10) as executor:
                futures = []

                for _ in range(0, 10):
                    futures.append(executor.submit(call_get_conn))

                for future in as_completed(futures):
                    future.result()  # This will raise OSError if get_conn isn't threadsafe

            assert mock_connect.call_count == 10

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True, return_value=jdbc_conn_mock)
    def test_run_hook_lineage(self, jdbc_mock, mock_send_lineage):
        hook = get_hook()
        jdbc_conn_mock.cursor.return_value.rowcount = 0
        sql = "SELECT 1"
        hook.run(sql)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] is None

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @patch("airflow.providers.jdbc.hooks.jdbc.jaydebeapi.connect", autospec=True, return_value=jdbc_conn_mock)
    def test_insert_rows_hook_lineage(self, jdbc_mock, mock_send_lineage):
        hook = get_hook()
        table = "table"
        rows = [("hello",), ("world",)]
        hook.insert_rows(table, rows)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == "INSERT INTO table  VALUES (%s)"
        assert call_kw["row_count"] == 2

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df", autospec=True)
    def test_get_df_hook_lineage(self, mock_get_pandas_df, mock_send_lineage):
        hook = get_hook()
        sql = "SELECT 1"
        hook.get_df(sql, df_type="pandas")

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] is None

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks", autospec=True)
    def test_get_df_by_chunks_hook_lineage(self, mock_get_pandas_df_by_chunks, mock_send_lineage):
        hook = get_hook()
        sql = "SELECT 1"
        parameters = ("x",)
        hook.get_df_by_chunks(sql, parameters=parameters, chunksize=1)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    @pytest.mark.parametrize(
        ("params", "expected_uri"),
        [
            # JDBC URL fallback cases
            pytest.param(
                {"host": "jdbc:mysql://localhost:3306/test"},
                "jdbc:mysql://localhost:3306/test",
                id="jdbc-mysql",
            ),
            pytest.param(
                {"host": "jdbc:postgresql://localhost:5432/test?user=user&password=pass%40word"},
                "jdbc:postgresql://localhost:5432/test?user=user&password=pass%40word",
                id="jdbc-postgresql",
            ),
            pytest.param(
                {"host": "jdbc:oracle:thin:@localhost:1521:xe"},
                "jdbc:oracle:thin:@localhost:1521:xe",
                id="jdbc-oracle",
            ),
            pytest.param(
                {"host": "jdbc:sqlserver://localhost:1433;databaseName=test;trustServerCertificate=true"},
                "jdbc:sqlserver://localhost:1433;databaseName=test;trustServerCertificate=true",
                id="jdbc-sqlserver",
            ),
            # SQLAlchemy URI cases
            pytest.param(
                {
                    "conn_params": {
                        "extra": json.dumps(
                            {"sqlalchemy_scheme": "mssql", "sqlalchemy_query": {"servicename": "test"}}
                        )
                    }
                },
                "mssql://login:password@host:1234/schema?servicename=test",
                id="sqlalchemy-scheme-with-query",
            ),
            pytest.param(
                {
                    "conn_params": {
                        "extra": json.dumps(
                            {"sqlalchemy_scheme": "postgresql", "sqlalchemy_driver": "psycopg2"}
                        )
                    }
                },
                "postgresql+psycopg2://login:password@host:1234/schema",
                id="sqlalchemy-scheme-with-driver",
            ),
            pytest.param(
                {
                    "conn_params": {
                        "extra": json.dumps(
                            {"sqlalchemy_scheme": "postgresql", "sqlalchemy_driver": "psycopg"}
                        )
                    }
                },
                "postgresql+psycopg://login:password@host:1234/schema",
                id="sqlalchemy-scheme-with-driver-ppg3",
            ),
            pytest.param(
                {
                    "login": "user@domain",
                    "password": "pass/word",
                    "schema": "my/db",
                    "conn_params": {"extra": json.dumps({"sqlalchemy_scheme": "mysql"})},
                },
                "mysql://user%40domain:pass%2Fword@host:1234/my%2Fdb",
                id="sqlalchemy-with-encoding",
            ),
        ],
    )
    def test_get_uri(self, params, expected_uri):
        """Test get_uri with different configurations including JDBC URLs and SQLAlchemy URIs."""
        valid_keys = {"host", "login", "password", "schema", "conn_params"}
        hook_params = {key: params[key] for key in valid_keys & params.keys()}

        jdbc_hook = get_hook(**hook_params)
        assert jdbc_hook.get_uri() == expected_uri


class TestJdbcHookOpenLineage:
    """Static tests for the OpenLineage methods on JdbcHook."""

    pytestmark = pytest.mark.skipif(
        importlib.util.find_spec("airflow.providers.openlineage") is None,
        reason="apache-airflow-providers-openlineage is not installed",
    )

    @pytest.mark.parametrize(
        ("conn_params", "host", "port", "schema", "expected"),
        [
            # sqlalchemy_scheme extra (preferred path)
            (
                {"extra": json.dumps({"sqlalchemy_scheme": "postgresql"})},
                "myhost",
                5432,
                "mydb",
                {
                    "scheme": "postgres",  # normalized from postgresql
                    "authority": "myhost:5432",
                    "database": "mydb",
                },
            ),
            # sqlalchemy_scheme with driver — driver suffix stripped
            (
                {"extra": json.dumps({"sqlalchemy_scheme": "oracle+oracledb"})},
                "oracle-host",
                1521,
                "ORCL",
                {
                    "scheme": "oracle",
                    "authority": "oracle-host:1521",
                    "database": "ORCL",
                },
            ),
            # JDBC URL in host (no sqlalchemy_scheme extra)
            (
                {"extra": json.dumps({})},
                "jdbc:mysql://mysql-host:3306/mydb",
                None,
                "mydb",
                {
                    "scheme": "mysql",
                    "authority": "mysql-host:3306",
                    "database": "mydb",
                },
            ),
            # sqlalchemy_scheme passthrough for non-normalized dialects
            (
                {"extra": json.dumps({"sqlalchemy_scheme": "snowflake"})},
                "account.snowflakecomputing.com",
                443,
                "WAREHOUSE_DB",
                {
                    "scheme": "snowflake",
                    "authority": "account.snowflakecomputing.com:443",
                    "database": "WAREHOUSE_DB",
                },
            ),
        ],
    )
    def test_get_openlineage_database_info_returns_expected_fields(
        self, conn_params, host, port, schema, expected
    ):
        hook = get_hook(host=host, port=port, schema=schema, conn_params=conn_params)
        info = hook.get_openlineage_database_info(hook.get_connection("jdbc_default"))
        assert info is not None
        assert info.scheme == expected["scheme"]
        assert info.authority == expected["authority"]
        assert info.database == expected["database"]

    def test_get_openlineage_database_info_returns_none_when_scheme_unknown(self):
        """No sqlalchemy_scheme extra and host is not a JDBC URL — returns None.

        OL then skips dataset event emission rather than emit events with an
        unidentifiable namespace.
        """
        hook = get_hook(host="plain-host", port=1234, conn_params={"extra": json.dumps({})})
        assert hook.get_openlineage_database_info(hook.get_connection("jdbc_default")) is None

    @pytest.mark.parametrize(
        ("conn_params", "host", "expected_dialect"),
        [
            # sqlalchemy_scheme path with normalization
            ({"extra": json.dumps({"sqlalchemy_scheme": "postgresql"})}, "h", "postgres"),
            ({"extra": json.dumps({"sqlalchemy_scheme": "mysql"})}, "h", "mysql"),
            ({"extra": json.dumps({"sqlalchemy_scheme": "oracle+oracledb"})}, "h", "oracle"),
            # JDBC URL fallback
            ({"extra": json.dumps({})}, "jdbc:trino://h:8080/c", "trino"),
            ({"extra": json.dumps({})}, "jdbc:postgresql://h:5432/db", "postgres"),
            # ``jdbc:`` prefix is case-insensitive; extracted dialect is lower-cased
            ({"extra": json.dumps({})}, "JDBC:POSTGRESQL://h:5432/db", "postgres"),
            # neither path resolves -> generic fallback
            ({"extra": json.dumps({})}, "plain-host", "generic"),
            ({"extra": json.dumps({})}, "", "generic"),
        ],
    )
    def test_get_openlineage_database_dialect(self, conn_params, host, expected_dialect):
        hook = get_hook(host=host, port=None, conn_params=conn_params)
        dialect = hook.get_openlineage_database_dialect(hook.get_connection("jdbc_default"))
        assert dialect == expected_dialect

    @pytest.mark.parametrize(
        ("schema", "expected"),
        [
            ("mydb", "mydb"),
            (None, None),
            ("", None),
        ],
    )
    def test_get_openlineage_default_schema(self, schema, expected):
        hook = get_hook(schema=schema)
        assert hook.get_openlineage_default_schema() == expected

    @pytest.mark.parametrize(
        ("host", "port", "expected_authority"),
        [
            # plain host + port (sqlalchemy-style setup)
            ("myhost", 5432, "myhost:5432"),
            # JDBC URL with embedded host:port
            ("jdbc:postgresql://pg-host:5432/mydb", None, "pg-host:5432"),
            # JDBC URL with query-string options after the database
            ("jdbc:mysql://my-host:3306/mydb?useSSL=true", None, "my-host:3306"),
            # SQL Server uses ``;`` to separate connection properties
            ("jdbc:sqlserver://sql-host:1433;databaseName=db", None, "sql-host:1433"),
            # plain host without port falls through to host-only
            ("plain-host", None, "plain-host"),
            # Non-standard JDBC URL with no ``://`` — unparsable, returns None
            # (Oracle thin SID ``thin:@host:port:sid`` and H2 ``mem:test`` formats)
            ("jdbc:oracle:thin:@host:1521:sid", None, None),
            ("jdbc:h2:mem:test", None, None),
            # Oracle thin service-name format uses ``@//`` instead of ``://``
            ("jdbc:oracle:thin:@//ora-host:1521/service", None, "ora-host:1521"),
            # Userinfo embedded in URL (legal for several drivers) is stripped
            # so credentials never leak into the OL namespace
            ("jdbc:postgresql://user:pass@pg-host:5432/mydb", None, "pg-host:5432"),
            # ``jdbc:`` prefix is case-insensitive per the JDBC spec
            ("JDBC:postgresql://pg-host:5432/mydb", None, "pg-host:5432"),
        ],
    )
    def test_get_openlineage_authority_extraction(self, host, port, expected_authority):
        hook = get_hook(
            host=host,
            port=port,
            conn_params={"extra": json.dumps({"sqlalchemy_scheme": "postgresql"})},
        )
        info = hook.get_openlineage_database_info(hook.get_connection("jdbc_default"))
        assert info is not None
        assert info.authority == expected_authority

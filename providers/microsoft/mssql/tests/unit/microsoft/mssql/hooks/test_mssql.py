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

from os.path import dirname
from unittest import mock

import pytest
import sqlalchemy
from sqlalchemy.engine.reflection import Inspector

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, conf
from airflow.providers.microsoft.mssql.dialects.mssql import MsSqlDialect

from tests_common.test_utils.file_loading import load_file_from_resources

pytestmark = pytest.mark.db_test

try:
    import pymssql

    from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
except ImportError:
    pytest.skip("MSSQL not available", allow_module_level=True)


def get_target_fields(self, table: str) -> list[str] | None:
    return [
        "ReportRefreshDate",
        "UserId",
        "UserPrincipalName",
        "LastActivityDate",
        "IsDeleted",
        "DeletedDate",
        "AssignedProducts",
        "TeamChatMessageCount",
        "PrivateChatMessageCount",
        "CallCount",
        "MeetingCount",
        "MeetingsOrganizedCount",
        "MeetingsAttendedCount",
        "AdHocMeetingsOrganizedCount",
        "AdHocMeetingsAttendedCount",
        "ScheduledOne-timeMeetingsOrganizedCount",
        "ScheduledOne-timeMeetingsAttendedCount",
        "ScheduledRecurringMeetingsOrganizedCount",
        "ScheduledRecurringMeetingsAttendedCount",
        "AudioDuration",
        "VideoDuration",
        "ScreenShareDuration",
        "AudioDurationInSeconds",
        "VideoDurationInSeconds",
        "ScreenShareDurationInSeconds",
        "HasOtherAction",
        "UrgentMessages",
        "PostMessages",
        "TenantDisplayName",
        "SharedChannelTenantDisplayNames",
        "ReplyMessages",
        "IsLicensed",
        "ReportPeriod",
        "LoadDate",
    ]


def get_primary_keys(self, table: str) -> list[str] | None:
    return [
        "GroupDisplayName",
        "OwnerPrincipalName",
        "ReportPeriod",
        "ReportRefreshDate",
    ]


@pytest.fixture
def mssql_connections():
    return {
        "default": Connection(
            conn_type="mssql", host="ip", schema="share", login="username", password="password", port=8081
        ),
        "alt": Connection(
            conn_type="mssql", host="ip", schema="", login="username", password="password", port=8081
        ),
        "alt_1": Connection(
            conn_type="mssql",
            host="ip",
            schema="",
            login="username",
            password="password",
            port=8081,
            extra={"SQlalchemy_Scheme": "mssql+testdriver"},
        ),
        "alt_2": Connection(
            conn_type="mssql",
            host="ip",
            schema="",
            login="username",
            password="password",
            port=8081,
            extra={"SQlalchemy_Scheme": "mssql+testdriver", "myparam": "5@-//*"},
        ),
        "alt_3": Connection(
            conn_type="mssql",
            host="ip",
            schema="testdb",
            login="username",
            password="password",
            port=8081,
            extra={"SQlalchemy_Scheme": "mssql+testdriver", "myparam": "5@-//*"},
        ),
    }


URI_TEST_CASES = [
    ("default", "mssql+pymssql://username:password@ip:8081/share"),
    ("alt", "mssql+pymssql://username:password@ip:8081"),
    ("alt_1", "mssql+testdriver://username:password@ip:8081/"),
    ("alt_2", "mssql+testdriver://username:password@ip:8081/?myparam=5%40-%2F%2F%2A"),
    ("alt_3", "mssql+testdriver://username:password@ip:8081/testdb?myparam=5%40-%2F%2F%2A"),
]


class TestMsSqlHook:
    def setup_method(self):
        MsSqlHook._resolve_target_fields = True

    def teardown_method(self, method):
        MsSqlHook._resolve_target_fields = conf.getboolean(
            "core", "dbapihook_resolve_target_fields", fallback=False
        )

    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.MsSqlHook.get_conn", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_conn_should_return_connection(self, get_connection, mssql_get_conn, mssql_connections):
        get_connection.return_value = mssql_connections["default"]
        mssql_get_conn.return_value = mock.Mock(spec=pymssql.Connection)

        hook = MsSqlHook()
        conn = hook.get_conn()

        assert mssql_get_conn.return_value == conn
        mssql_get_conn.assert_called_once()

    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.MsSqlHook.get_conn", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_set_autocommit_should_invoke_autocommit(self, get_connection, mssql_get_conn, mssql_connections):
        get_connection.return_value = mssql_connections["default"]
        mssql_get_conn.return_value = mock.Mock(spec=pymssql.Connection)
        autocommit_value = True

        hook = MsSqlHook()
        conn = hook.get_conn()

        hook.set_autocommit(conn, autocommit_value)
        mssql_get_conn.assert_called_once()
        mssql_get_conn.return_value.autocommit.assert_called_once_with(autocommit_value)

    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.MsSqlHook.get_conn", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_autocommit_should_return_autocommit_state(
        self, get_connection, mssql_get_conn, mssql_connections
    ):
        get_connection.return_value = mssql_connections["default"]
        mssql_get_conn.return_value = mock.Mock(spec=pymssql.Connection)
        mssql_get_conn.return_value.autocommit_state = "autocommit_state"

        hook = MsSqlHook()
        conn = hook.get_conn()

        mssql_get_conn.assert_called_once()
        assert hook.get_autocommit(conn) == "autocommit_state"

    @pytest.mark.parametrize(("conn_id", "exp_uri"), URI_TEST_CASES)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_uri_driver_rewrite(self, get_connection, mssql_connections, conn_id, exp_uri):
        get_connection.return_value = mssql_connections[conn_id]

        hook = MsSqlHook()
        res_uri = hook.get_uri()

        get_connection.assert_called()
        assert res_uri == exp_uri

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_sqlalchemy_scheme_is_default(self, get_connection, mssql_connections):
        get_connection.return_value = mssql_connections["default"]

        hook = MsSqlHook()
        assert hook.sqlalchemy_scheme == hook.DEFAULT_SQLALCHEMY_SCHEME

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.MsSqlHook.get_conn", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_run_hook_lineage(self, get_connection, mssql_get_conn, mock_send_lineage, mssql_connections):
        get_connection.return_value = mssql_connections["default"]
        cur = mock.MagicMock(spec=pymssql.Cursor, rowcount=0)
        cur.fetchall.return_value = []
        conn = mock.MagicMock(spec=pymssql.Connection)
        conn.cursor.return_value = cur
        mssql_get_conn.return_value = conn

        hook = MsSqlHook()
        statement = "SELECT 1"
        hook.run(statement)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is cur

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.MsSqlHook.get_conn", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_insert_rows_hook_lineage(
        self, get_connection, mssql_get_conn, mock_send_lineage, mssql_connections
    ):
        get_connection.return_value = mssql_connections["default"]
        cur = mock.MagicMock(spec=pymssql.Cursor, rowcount=0)
        conn = mock.MagicMock(spec=pymssql.Connection)
        conn.cursor.return_value = cur
        mssql_get_conn.return_value = conn

        hook = MsSqlHook()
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
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_df_hook_lineage(
        self, get_connection, mock_get_pandas_df, mock_send_lineage, mssql_connections
    ):
        get_connection.return_value = mssql_connections["default"]

        hook = MsSqlHook()
        sql = "SELECT 1"
        parameters = ("x",)
        hook.get_df(sql, parameters=parameters)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_df_by_chunks_hook_lineage(
        self, get_connection, mock_get_pandas_df_by_chunks, mock_send_lineage, mssql_connections
    ):
        get_connection.return_value = mssql_connections["default"]

        hook = MsSqlHook()
        sql = "SELECT 1"
        parameters = ("x",)
        hook.get_df_by_chunks(sql, parameters=parameters, chunksize=1)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    def test_sqlalchemy_scheme_is_from_hook(self):
        hook = MsSqlHook(sqlalchemy_scheme="mssql+mytestdriver")
        assert hook.sqlalchemy_scheme == "mssql+mytestdriver"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_sqlalchemy_scheme_is_from_conn_extra(self, get_connection, mssql_connections):
        get_connection.return_value = mssql_connections["alt_1"]

        hook = MsSqlHook()
        scheme = hook.sqlalchemy_scheme
        get_connection.assert_called()
        assert scheme == mssql_connections["alt_1"].extra_dejson["SQlalchemy_Scheme"]

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_sqlalchemy_engine(self, get_connection, mssql_connections):
        get_connection.return_value = mssql_connections["default"]

        hook = MsSqlHook()
        hook.get_sqlalchemy_engine()

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @mock.patch(
        "airflow.providers.microsoft.mssql.dialects.mssql.MsSqlDialect.get_target_fields",
        get_target_fields,
    )
    @mock.patch(
        "airflow.providers.microsoft.mssql.dialects.mssql.MsSqlDialect.get_primary_keys",
        get_primary_keys,
    )
    def test_generate_insert_sql(self, get_connection):
        PYMSSQL_CONN = Connection(
            conn_type="mssql", host="ip", schema="share", login="username", password="password", port=8081
        )
        get_connection.return_value = PYMSSQL_CONN

        hook = MsSqlHook(escape_word_format="[{}]")
        sql = hook._generate_insert_sql(
            table="YAMMER_GROUPS_ACTIVITY_DETAIL",
            values=[
                "2024-07-17",
                "daa5b44c-80d6-4e22-85b5-a94e04cf7206",
                "no-reply@microsoft.com",
                "2024-07-17",
                0,
                0.0,
                "MICROSOFT FABRIC (FREE)+MICROSOFT 365 E5",
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                "PT0S",
                "PT0S",
                "PT0S",
                0,
                0,
                0,
                "Yes",
                0,
                0,
                "APACHE",
                0.0,
                0,
                "Yes",
                1,
                "2024-07-17T00:00:00+00:00",
            ],
            replace=True,
        )
        assert sql == load_file_from_resources(dirname(__file__), "..", "resources", "replace.sql")

    def test_dialect_name(self):
        hook = MsSqlHook()
        assert hook.dialect_name == "mssql"

    def test_dialect(self):
        hook = MsSqlHook()
        assert isinstance(hook.dialect, MsSqlDialect)

    def test_dialect_is_cached_per_hook(self):
        hook = MsSqlHook()
        assert hook.dialect is hook.dialect

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.MsSqlHook.inspector", spec=Inspector)
    def test_generate_insert_sql_looks_the_columns_up_once_per_hook(self, inspector, get_connection):
        get_connection.return_value = Connection(
            conn_type="mssql", host="ip", schema="share", login="u", password="p"
        )
        inspector.get_columns.return_value = [{"name": "id"}, {"name": "value"}]
        hook = MsSqlHook()
        hook._resolve_target_fields = True

        first = hook._generate_insert_sql("dbo.table", [1, "a"])
        second = hook._generate_insert_sql("dbo.table", [2, "b"])

        assert first == second
        inspector.get_columns.assert_called_once()

    def test_reserved_words(self):
        hook = MsSqlHook()
        assert hook.reserved_words == sqlalchemy.dialects.mssql.base.RESERVED_WORDS

    @pytest.mark.db_test
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_extra(self, get_connection, mssql_connections):
        get_connection.return_value = mssql_connections["alt_2"]

        hook = MsSqlHook()
        assert hook.get_connection(hook.get_conn_id()).extra


def _mssql_hook(extra: str = "{}", port: int | None = 1433) -> MsSqlHook:
    conn = Connection(
        conn_id="mssql_default",
        conn_type="mssql",
        host="localhost",
        login="user",
        password="secret",
        schema="db",
        port=port,
        extra=extra,
    )
    return MsSqlHook(connection=conn)


class TestMsSqlHookDbapiDriver:
    def test_default_driver_is_pymssql(self):
        hook = _mssql_hook()
        assert hook.dbapi_driver == "pymssql"
        assert hook.sqlalchemy_scheme == "mssql+pymssql"
        assert hook.placeholder == "%s"

    @pytest.mark.parametrize(
        "extra",
        [
            '{"dbapi_driver": "mssql_python"}',
            '{"DBAPI_Driver": "MSSQL_Python"}',
        ],
    )
    def test_mssql_python_driver_selection(self, extra):
        hook = _mssql_hook(extra)
        assert hook.dbapi_driver == "mssql_python"
        assert hook.sqlalchemy_scheme == "mssql+mssqlpython"

    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param('{"dbapi_driver": "odbc"}', id="unknown-string"),
            pytest.param('{"dbapi_driver": ""}', id="empty-string"),
            pytest.param('{"dbapi_driver": false}', id="false"),
            pytest.param('{"dbapi_driver": 0}', id="zero"),
            pytest.param('{"dbapi_driver": ["mssql_python"]}', id="list"),
            pytest.param('{"dbapi_driver": {"name": "mssql_python"}}', id="dict"),
        ],
    )
    def test_unsupported_driver_raises(self, extra):
        hook = _mssql_hook(extra)
        with pytest.raises(ValueError, match="Unsupported dbapi_driver"):
            _ = hook.dbapi_driver

    def test_sqlalchemy_scheme_extra_wins_over_driver_default(self):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python", "sqlalchemy_scheme": "mssql+pyodbc"}')
        assert hook.sqlalchemy_scheme == "mssql+pyodbc"

    def test_get_uri_strips_dbapi_driver(self):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python", "TrustServerCertificate": "yes"}')
        uri = hook.get_uri()
        assert uri.startswith("mssql+mssqlpython://user:secret@localhost:1433/db")
        assert "dbapi_driver" not in uri
        assert "TrustServerCertificate=yes" in uri

    def test_get_uri_strips_hook_only_extras_for_mssql_python(self):
        hook = _mssql_hook(
            '{"dbapi_driver": "mssql_python", "placeholder": "?", "escape_word_format": "[{}]", '
            '"TrustServerCertificate": "yes"}'
        )
        uri = hook.get_uri()
        assert "placeholder" not in uri
        assert "escape_word_format" not in uri
        assert "TrustServerCertificate=yes" in uri

    def test_get_uri_mssql_python_has_no_extra_param_for_non_string_extras(self):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python", "TrustServerCertificate": true}')
        uri = hook.get_uri()
        assert "__extra__" not in uri
        assert "dbapi_driver" not in uri
        assert "TrustServerCertificate=True" in uri

    def test_sqlalchemy_url_for_mssql_python(self):
        hook = _mssql_hook(
            '{"dbapi_driver": "mssql_python", "placeholder": "?", '
            '"TrustServerCertificate": true, "Encrypt": ""}'
        )
        url = hook.sqlalchemy_url
        assert url.drivername == "mssql+mssqlpython"
        assert (url.username, url.password, url.host, url.port, url.database) == (
            "user",
            "secret",
            "localhost",
            1433,
            "db",
        )
        assert dict(url.query) == {"TrustServerCertificate": "True"}

    def test_sqlalchemy_url_is_not_built_for_pymssql(self):
        with pytest.raises(NotImplementedError):
            _ = _mssql_hook().sqlalchemy_url

    def test_mssql_python_placeholder_defaults_to_qmark(self):
        assert _mssql_hook('{"dbapi_driver": "mssql_python"}').placeholder == "?"

    def test_mssql_python_placeholder_extra_override(self):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python", "placeholder": "%s"}')
        assert hook.placeholder == "%s"

    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.import_module", autospec=True)
    def test_get_conn_mssql_python(self, mock_import_module):
        extra = (
            '{"dbapi_driver": "mssql_python", "sqlalchemy_scheme": "mssql+mssqlpython", '
            '"placeholder": "?", "TrustServerCertificate": "yes", "Encrypt": ""}'
        )
        hook = _mssql_hook(extra)
        conn = hook.get_conn()
        mock_import_module.assert_called_once_with("mssql_python")
        mock_import_module.return_value.connect.assert_called_once_with(
            Server="localhost,1433",
            Database="db",
            UID="user",
            PWD="secret",
            TrustServerCertificate="yes",
        )
        assert conn is mock_import_module.return_value.connect.return_value

    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.import_module", autospec=True)
    def test_get_conn_mssql_python_without_port(self, mock_import_module):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python"}', port=None)
        hook.get_conn()
        mock_import_module.return_value.connect.assert_called_once_with(
            Server="localhost",
            Database="db",
            UID="user",
            PWD="secret",
        )

    @mock.patch(
        "airflow.providers.microsoft.mssql.hooks.mssql.import_module",
        autospec=True,
        side_effect=ImportError("no module"),
    )
    def test_get_conn_mssql_python_not_installed(self, mock_import_module):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python"}')
        with pytest.raises(AirflowOptionalProviderFeatureException, match="mssql-python"):
            hook.get_conn()

    @mock.patch("pymssql.connect", autospec=True)
    def test_get_conn_pymssql_ignores_hook_only_extras(self, mock_connect):
        hook = _mssql_hook('{"dbapi_driver": "pymssql", "sqlalchemy_scheme": "mssql+pymssql", "timeout": 5}')
        hook.get_conn()
        mock_connect.assert_called_once_with(
            server="localhost",
            user="user",
            password="secret",
            database="db",
            port="1433",
            timeout=5,
        )

    @pytest.mark.parametrize("autocommit", [True, False])
    def test_mssql_python_autocommit_uses_property(self, autocommit):
        hook = _mssql_hook('{"dbapi_driver": "mssql_python"}')
        conn = mock.Mock(spec=["autocommit"])
        hook.set_autocommit(conn, autocommit)
        assert conn.autocommit is autocommit
        assert hook.get_autocommit(conn) is autocommit

    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.import_module", autospec=True)
    def test_mssql_python_rows_become_tuples(self, mock_import_module):
        class Row:
            def __init__(self, *values):
                self._values = values

            def __iter__(self):
                return iter(self._values)

        hook = _mssql_hook('{"dbapi_driver": "mssql_python"}')
        mock_import_module.return_value.Row = Row
        assert hook._make_common_data_structure([Row(1, "a"), Row(2, "b")]) == [(1, "a"), (2, "b")]
        assert hook._make_common_data_structure(Row(1, "a")) == (1, "a")
        assert hook._make_common_data_structure(None) is None

    @pytest.mark.parametrize("result", ["dbo", 5, 0, {"a": 1}, [{"a": 1}], [1, 2], (1, "a")])
    @mock.patch("airflow.providers.microsoft.mssql.hooks.mssql.import_module", autospec=True)
    def test_mssql_python_non_row_results_are_left_alone(self, mock_import_module, result):
        mock_import_module.return_value.Row = type("Row", (), {})
        hook = _mssql_hook('{"dbapi_driver": "mssql_python"}')
        assert hook._make_common_data_structure(result) == result

    def test_pymssql_rows_are_left_alone(self):
        hook = _mssql_hook()
        assert hook._make_common_data_structure([(1,), (2,)]) == [(1,), (2,)]

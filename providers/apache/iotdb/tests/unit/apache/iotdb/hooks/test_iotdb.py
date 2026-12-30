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

import json
from unittest import mock

import pytest

from airflow.providers.apache.iotdb.hooks.iotdb import (
    IoTDBHook,
    _is_query,
    _resolve_node_urls,
    _strip_leading_sql_comments,
    _to_bool,
    _to_optional_positive_int,
)
from airflow.providers.common.compat.sdk import Connection


def _connection(
    *,
    conn_id: str = "iotdb_default",
    conn_type: str = "iotdb",
    host: str = "iotdb",
    port: int = 6667,
    login: str = "root",
    password: str = "root",
    schema: str = "demo",
    extra: dict[str, object] | str | None = None,
) -> Connection:
    if isinstance(extra, dict):
        extra = json.dumps(extra)
    return Connection(
        conn_id=conn_id,
        conn_type=conn_type,
        host=host,
        port=port,
        login=login,
        password=password,
        schema=schema,
        extra=extra,
    )


def _hook(connection: Connection, **kwargs) -> IoTDBHook:
    hook = IoTDBHook(**kwargs)
    hook.get_connection = mock.create_autospec(  # type: ignore[method-assign]
        hook.get_connection, return_value=connection
    )
    return hook


class TestHelpers:
    @pytest.mark.parametrize(
        ("value", "default", "expected"),
        [
            pytest.param(None, True, True, id="none-uses-default"),
            pytest.param(True, False, True, id="bool-true"),
            pytest.param(False, True, False, id="bool-false"),
            pytest.param("true", False, True, id="string-true"),
            pytest.param("FALSE", True, False, id="string-false"),
            pytest.param(1, False, True, id="integer-truthy"),
            pytest.param(0, True, False, id="integer-falsy"),
        ],
    )
    def test_to_bool(self, value, default, expected):
        assert _to_bool(value, default) is expected

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param(None, None, id="none"),
            pytest.param("", None, id="empty-string"),
            pytest.param(5, 5, id="int"),
            pytest.param("10", 10, id="numeric-string"),
        ],
    )
    def test_to_optional_positive_int(self, value, expected):
        assert _to_optional_positive_int(value, "fetch_size") == expected

    @pytest.mark.parametrize("value", [0, -1, "abc", object()])
    def test_to_optional_positive_int_rejects_invalid_values(self, value):
        with pytest.raises(ValueError, match="fetch_size must be a positive integer"):
            _to_optional_positive_int(value, "fetch_size")

    @pytest.mark.parametrize(
        ("sql", "expected"),
        [
            pytest.param("SELECT * FROM t", True, id="select"),
            pytest.param("  show databases", True, id="show"),
            pytest.param("DESC t", True, id="desc"),
            pytest.param("describe t", True, id="describe"),
            pytest.param("EXPLAIN SELECT * FROM t", True, id="explain"),
            pytest.param("WITH x AS (SELECT 1) SELECT * FROM x", True, id="with"),
            pytest.param("INSERT INTO t VALUES (1)", False, id="insert"),
            pytest.param("CREATE TABLE t (time TIMESTAMP TIME)", False, id="create"),
            pytest.param("DELETE FROM t", False, id="delete"),
            pytest.param("UPDATE t SET x = 1", False, id="update"),
            pytest.param("", False, id="empty"),
        ],
    )
    def test_is_query(self, sql, expected):
        assert _is_query(sql) is expected

    @pytest.mark.parametrize(
        ("sql", "expected"),
        [
            pytest.param("-- comment\nSELECT 1", "SELECT 1", id="line-comment"),
            pytest.param("-- comment", "", id="line-comment-only"),
            pytest.param("/* comment */ SELECT 1", "SELECT 1", id="block-comment"),
            pytest.param("/* comment */", "", id="block-comment-only"),
            pytest.param("/* unterminated", "", id="unterminated-comment"),
            pytest.param("  SELECT 1", "SELECT 1", id="whitespace"),
        ],
    )
    def test_strip_leading_sql_comments(self, sql, expected):
        assert _strip_leading_sql_comments(sql) == expected

    @pytest.mark.parametrize(
        ("host", "port", "node_urls", "expected"),
        [
            pytest.param("iotdb", 6667, None, ["iotdb:6667"], id="host-port"),
            pytest.param("127.0.0.1", 6667, None, ["127.0.0.1:6667"], id="ipv4"),
            pytest.param("::1", 6667, None, ["[::1]:6667"], id="ipv6"),
            pytest.param("[::1]", 6667, None, ["[::1]:6667"], id="bracketed-ipv6"),
            pytest.param(
                "iotdb",
                6667,
                ["iotdb-1:6667", "iotdb-2:6667"],
                ["iotdb-1:6667", "iotdb-2:6667"],
                id="explicit-list",
            ),
        ],
    )
    def test_resolve_node_urls(self, host, port, node_urls, expected):
        assert _resolve_node_urls(host, port, node_urls) == expected

    @pytest.mark.parametrize("node_urls", ["iotdb:6667", [], [""], ["ok", 1]])
    def test_resolve_node_urls_rejects_invalid_values(self, node_urls):
        with pytest.raises(ValueError, match="node_urls must be a non-empty list"):
            _resolve_node_urls("iotdb", 6667, node_urls)


class TestIoTDBHook:
    def test_init_rejects_one_tls_cert_argument(self):
        with pytest.raises(ValueError, match="client_cert and client_key must be provided together"):
            IoTDBHook(client_cert="client.crt")

    def test_ui_field_behaviour(self):
        assert IoTDBHook.get_ui_field_behaviour()["relabeling"] == {"schema": "Database"}

    def test_get_conn_table(self):
        connection = _connection(
            extra={"sql_dialect": "table", "fetch_size": 100, "time_zone": "UTC", "ca_certs": "/etc/passwd"}
        )
        config = mock.Mock(name="TableSessionConfig")
        session = mock.Mock(name="TableSession")
        config.return_value = mock.Mock(name="config")
        with (
            mock.patch("iotdb.table_session.TableSessionConfig", config),
            mock.patch("iotdb.table_session.TableSession", session),
        ):
            hook = _hook(connection)
            result = hook.get_conn()

        assert result is session.return_value
        config.assert_called_once_with(
            node_urls=["iotdb:6667"],
            username="root",
            password="root",
            database="demo",
            fetch_size=100,
            time_zone="UTC",
        )
        session.assert_called_once_with(config.return_value)
        assert "ca_certs" not in config.call_args.kwargs

    def test_get_conn_hook_arguments_override_connection_extra(self):
        connection = _connection(
            extra={
                "sql_dialect": "tree",
                "fetch_size": 10,
                "use_ssl": "false",
                "enable_compression": "false",
            }
        )
        config = mock.Mock(name="TableSessionConfig")
        session = mock.Mock(name="TableSession")
        with (
            mock.patch("iotdb.table_session.TableSessionConfig", config),
            mock.patch("iotdb.table_session.TableSession", session),
        ):
            hook = _hook(
                connection,
                sql_dialect="table",
                fetch_size=20,
                use_ssl=True,
                enable_compression=True,
            )
            hook.get_conn()

        assert config.call_args.kwargs["fetch_size"] == 20
        assert config.call_args.kwargs["use_ssl"] is True
        assert config.call_args.kwargs["enable_compression"] is True

    def test_get_conn_forwards_tls_file_arguments(self):
        connection = _connection()
        config = mock.Mock(name="TableSessionConfig")
        session = mock.Mock(name="TableSession")
        with (
            mock.patch("iotdb.table_session.TableSessionConfig", config),
            mock.patch("iotdb.table_session.TableSession", session),
        ):
            hook = _hook(
                connection,
                ca_certs="ca.pem",
                client_cert="client.crt",
                client_key="client.key",
            )
            hook.get_conn()

        assert config.call_args.kwargs["ca_certs"] == "ca.pem"
        assert config.call_args.kwargs["client_cert"] == "client.crt"
        assert config.call_args.kwargs["client_key"] == "client.key"

    def test_get_conn_tree_session_options(self):
        connection = _connection(
            extra={
                "sql_dialect": "tree",
                "fetch_size": 100,
                "time_zone": "UTC",
                "use_ssl": True,
                "enable_compression": True,
                "enable_redirection": False,
                "connection_timeout_in_ms": 5000,
            }
        )
        session = mock.Mock(name="Session")
        with mock.patch("iotdb.Session.Session.init_from_node_urls", return_value=session) as init:
            hook = _hook(connection, ca_certs="ca.pem")
            hook.get_conn()

        init.assert_called_once_with(
            ["iotdb:6667"],
            user="root",
            password="root",
            fetch_size=100,
            zone_id="UTC",
            use_ssl=True,
            enable_redirection=False,
            connection_timeout_in_ms=5000,
            ca_certs="ca.pem",
        )
        session.open.assert_called_once_with(enable_rpc_compression=True)
        assert session.database == "demo"

    def test_get_conn_is_cached(self):
        connection = _connection()
        config = mock.Mock(name="TableSessionConfig")
        session = mock.Mock(name="TableSession")
        with (
            mock.patch("iotdb.table_session.TableSessionConfig", config),
            mock.patch("iotdb.table_session.TableSession", session),
        ):
            hook = _hook(connection)
            first = hook.get_conn()
            second = hook.get_conn()

        assert first is second
        config.assert_called_once()
        session.assert_called_once()

    def test_get_conn_rejects_invalid_sql_dialect(self):
        connection = _connection(extra={"sql_dialect": "invalid"})
        hook = _hook(connection)
        with pytest.raises(ValueError, match="Unsupported sql_dialect"):
            hook.get_conn()

    def test_get_conn_rejects_invalid_dialect_from_constructor(self):
        connection = _connection()
        hook = _hook(connection, sql_dialect="invalid")
        with pytest.raises(ValueError, match="Unsupported sql_dialect"):
            hook.get_conn()

    def test_get_conn_rejects_non_string_dialect(self):
        connection = _connection(extra={"sql_dialect": 1})
        with pytest.raises(ValueError, match="Unsupported sql_dialect"):
            _hook(connection).get_conn()

    def test_close(self):
        hook = _hook(_connection())
        session = mock.Mock(name="session")
        hook._session = session
        hook.close()
        hook.close()
        session.close.assert_called_once()
        assert hook._session is None

    def test_query(self):
        hook = _hook(_connection())
        session = mock.Mock()
        data_set = mock.Mock()
        frame = mock.Mock()
        frame.values.tolist.return_value = [[1, "a"], [2, "b"]]
        data_set.todf.return_value = frame
        session.execute_query_statement.return_value = data_set
        hook.get_conn = mock.Mock(return_value=session)

        assert hook.query("SELECT * FROM t") == [(1, "a"), (2, "b")]
        session.execute_query_statement.assert_called_once_with("SELECT * FROM t")
        data_set.close_operation_handle.assert_called_once()

    def test_run_query_returns_rows(self):
        hook = _hook(_connection())
        session = mock.Mock()
        data_set = mock.Mock()
        frame = mock.Mock()
        frame.values.tolist.return_value = [[1, "a"], [2, "b"]]
        data_set.todf.return_value = frame
        session.execute_query_statement.return_value = data_set
        hook.get_conn = mock.Mock(return_value=session)

        assert hook.run("SELECT * FROM t") == [(1, "a"), (2, "b")]
        session.execute_query_statement.assert_called_once_with("SELECT * FROM t")
        data_set.close_operation_handle.assert_called_once()

    def test_run_non_query(self):
        hook = _hook(_connection())
        session = mock.Mock()
        hook.get_conn = mock.Mock(return_value=session)

        assert hook.run("CREATE TABLE t (time TIMESTAMP TIME)") is None
        session.execute_non_query_statement.assert_called_once_with("CREATE TABLE t (time TIMESTAMP TIME)")

    def test_run_multiple_statements_returns_last_query(self):
        hook = _hook(_connection())
        session = mock.Mock()
        first_data_set = mock.Mock()
        first_frame = mock.Mock()
        first_frame.values.tolist.return_value = [[1]]
        first_data_set.todf.return_value = first_frame
        second_data_set = mock.Mock()
        second_frame = mock.Mock()
        second_frame.values.tolist.return_value = [[2]]
        second_data_set.todf.return_value = second_frame
        session.execute_query_statement.side_effect = [first_data_set, second_data_set]
        hook.get_conn = mock.Mock(return_value=session)

        assert hook.run(["SELECT 1", "INSERT INTO t VALUES (1)", "SELECT 2"]) == [(2,)]
        assert session.execute_query_statement.call_count == 2
        session.execute_non_query_statement.assert_called_once_with("INSERT INTO t VALUES (1)")

    def test_run_none_frame_returns_empty_list(self):
        hook = _hook(_connection())
        session = mock.Mock()
        data_set = mock.Mock()
        data_set.todf.return_value = None
        session.execute_query_statement.return_value = data_set
        hook.get_conn = mock.Mock(return_value=session)

        assert hook.run("SELECT * FROM t") == []
        data_set.close_operation_handle.assert_called_once()

    def test_run_closes_handle_when_reading_rows_fails(self):
        hook = _hook(_connection())
        session = mock.Mock()
        data_set = mock.Mock()
        data_set.todf.side_effect = RuntimeError("read failed")
        session.execute_query_statement.return_value = data_set
        hook.get_conn = mock.Mock(return_value=session)

        with pytest.raises(RuntimeError, match="read failed"):
            hook.run("SELECT * FROM t")
        data_set.close_operation_handle.assert_called_once()

    @pytest.mark.parametrize(
        ("sql", "expected_exception", "message"),
        [
            pytest.param("", ValueError, "SQL statements must not be empty", id="empty-string"),
            pytest.param([], ValueError, "At least one SQL statement is required", id="empty-list"),
            pytest.param([""], ValueError, "SQL statements must not be empty", id="empty-item"),
            pytest.param([1], TypeError, "Each SQL statement must be a string", id="non-string-item"),
            pytest.param(None, TypeError, "sql must be a string or a sequence of strings", id="none"),
        ],
    )
    def test_run_validates_statements(self, sql, expected_exception, message):
        hook = _hook(_connection())
        hook.get_conn = mock.Mock()
        with pytest.raises(expected_exception, match=message):
            hook.run(sql)

    def test_test_connection_success(self):
        hook = _hook(_connection())
        hook.run = mock.Mock(return_value=[])
        hook.close = mock.Mock()

        assert hook.test_connection() == (True, "Connection successfully tested")
        hook.run.assert_called_once_with("SHOW DATABASES")
        hook.close.assert_called_once()

    def test_test_connection_failure(self):
        hook = _hook(_connection())
        hook.run = mock.Mock(side_effect=RuntimeError("boom"))
        hook.close = mock.Mock()

        assert hook.test_connection() == (False, "boom")
        hook.close.assert_called_once()

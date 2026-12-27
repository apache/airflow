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

import json
from unittest import mock
from unittest.mock import patch

import pytest
from vertica_python import Connection as VerticaConnection
from vertica_python.vertica.cursor import Cursor

from airflow.models import Connection
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler, fetch_one_handler
from airflow.providers.vertica.hooks.vertica import VerticaHook, vertica_fetch_all_handler


class TestVerticaHookConn:
    def setup_method(self):
        self.connection = Connection(
            login="login",
            password="password",
            host="host",
            schema="vertica",
        )

        class UnitTestVerticaHook(VerticaHook):
            conn_name_attr = "vertica_conn_id"

        self.db_hook = UnitTestVerticaHook()
        self.db_hook.get_connection = mock.create_autospec(
            self.db_hook.get_connection, return_value=self.connection
        )

    @patch("airflow.providers.vertica.hooks.vertica.connect", autospec=True)
    def test_get_conn(self, mock_connect):
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            host="host", port=5433, database="vertica", user="login", password="password"
        )

    @patch("airflow.providers.vertica.hooks.vertica.connect", autospec=True)
    def test_get_conn_extra_parameters_no_cast(self, mock_connect):
        """Test if parameters are correctly passed to connection"""
        extra_dict = self.connection.extra_dejson
        bool_options = [
            "connection_load_balance",
            "binary_transfer",
            "disable_copy_local",
            "use_prepared_statements",
        ]
        for bo in bool_options:
            extra_dict.update({bo: True})
        extra_dict.update({"request_complex_types": False})

        std_options = [
            "session_label",
            "kerberos_host_name",
            "kerberos_service_name",
            "unicode_error",
            "workload",
            "ssl",
        ]
        for so in std_options:
            extra_dict.update({so: so})
        bck_server_node = ["1.2.3.4", "4.3.2.1"]
        conn_timeout = 30
        log_lvl = 40
        extra_dict.update({"backup_server_node": bck_server_node})
        extra_dict.update({"connection_timeout": conn_timeout})
        extra_dict.update({"log_level": log_lvl})
        self.connection.extra = json.dumps(extra_dict)
        self.db_hook.get_conn()
        assert mock_connect.call_count == 1
        args, kwargs = mock_connect.call_args
        assert args == ()
        for bo in bool_options:
            assert kwargs[bo] is True
        assert kwargs["request_complex_types"] is False
        for so in std_options:
            assert kwargs[so] == so
        assert bck_server_node[0] in kwargs["backup_server_node"]
        assert bck_server_node[1] in kwargs["backup_server_node"]
        assert kwargs["connection_timeout"] == conn_timeout
        assert kwargs["log_level"] == log_lvl
        assert kwargs["log_path"] is None

    @patch("airflow.providers.vertica.hooks.vertica.connect", autospec=True)
    def test_get_conn_extra_parameters_cast(self, mock_connect):
        """Test if parameters that can be passed either as string or int/bool
        like log_level are correctly converted when passed as string
        (while test_get_conn_extra_parameters_no_cast tests them passed as int/bool)"""
        import logging

        extra_dict = self.connection.extra_dejson
        bool_options = [
            "connection_load_balance",
            "binary_transfer",
            "disable_copy_local",
            "use_prepared_statements",
        ]
        for bo in bool_options:
            extra_dict.update({bo: "True"})
        extra_dict.update({"request_complex_types": "False"})
        extra_dict.update({"log_level": "Error"})
        self.connection.extra = json.dumps(extra_dict)
        self.db_hook.get_conn()
        assert mock_connect.call_count == 1
        args, kwargs = mock_connect.call_args
        assert args == ()
        for bo in bool_options:
            assert kwargs[bo] is True
        assert kwargs["request_complex_types"] is False
        assert kwargs["log_level"] == logging.ERROR
        assert kwargs["log_path"] is None


class TestVerticaHook:
    def setup_method(self):
        self.cur = mock.MagicMock(spec=Cursor, rowcount=0, description=[("col",)])
        self.cur.nextset.side_effect = [None]
        # The hook drains the cursor with fetchone() until it returns None.
        self.cur.fetchone.return_value = None
        self.conn = mock.MagicMock(spec=VerticaConnection)
        self.conn.cursor.return_value = self.cur
        conn = self.conn

        class UnitTestVerticaHook(VerticaHook):
            conn_name_attr = "test_conn_id"

            def get_conn(self):
                return conn

        self.db_hook = UnitTestVerticaHook()

    @patch("airflow.providers.common.sql.hooks.sql.DbApiHook.insert_rows", autospec=True)
    def test_insert_rows(self, mock_insert_rows):
        table = "table"
        rows = [("hello",), ("world",)]
        target_fields = None
        commit_every = 10
        self.db_hook.insert_rows(table, rows, target_fields, commit_every)
        mock_insert_rows.assert_called_once_with(mock.ANY, table, rows, None, 10)

    def test_get_first_record(self):
        statement = "SQL"
        result_sets = [("row1",), ("row2",)]
        self.cur.fetchone.side_effect = [result_sets[0], None]

        assert result_sets[0] == self.db_hook.get_first(statement)
        self.conn.close.assert_called_once_with()
        self.cur.close.assert_called_once_with()
        self.cur.execute.assert_called_once_with(statement)

    def test_get_records(self):
        statement = "SQL"
        result_sets = [("row1",), ("row2",)]
        self.cur.fetchall.return_value = result_sets

        assert result_sets == self.db_hook.get_records(statement)
        self.conn.close.assert_called_once_with()
        self.cur.close.assert_called_once_with()
        self.cur.execute.assert_called_once_with(statement)

    def test_get_df_pandas(self):
        statement = "SQL"
        column = "col"
        result_sets = [("row1",), ("row2",)]
        self.cur.description = [(column,)]
        self.cur.fetchall.return_value = result_sets
        df = self.db_hook.get_df(statement, df_type="pandas")

        assert column == df.columns[0]

        assert result_sets[0][0] == df.values.tolist()[0][0]
        assert result_sets[1][0] == df.values.tolist()[1][0]

    def test_get_df_polars(self):
        statement = "SQL"
        column = "col"
        result_sets = [("row1",), ("row2",)]
        mock_execute = mock.MagicMock(spec=Cursor)
        mock_execute.description = [(column, None, None, None, None, None, None)]
        mock_execute.fetchall.return_value = result_sets
        self.cur.execute.return_value = mock_execute
        df = self.db_hook.get_df(statement, df_type="polars")

        self.cur.execute.assert_called_once_with(statement)
        mock_execute.fetchall.assert_called_once_with()
        assert column == df.columns[0]
        assert result_sets[0][0] == df.row(0)[0]
        assert result_sets[1][0] == df.row(1)[0]


class TestVerticaHookLineage:
    def setup_method(self):
        self.cur = mock.MagicMock(spec=Cursor, rowcount=0, description=[("col",)])
        self.cur.nextset.return_value = False
        self.cur.fetchone.return_value = None
        self.conn = mock.MagicMock(spec=VerticaConnection)
        self.conn.cursor.return_value = self.cur
        conn = self.conn

        class UnitTestVerticaHook(VerticaHook):
            conn_name_attr = "vertica_conn_id"

            def get_conn(self):
                return conn

        self.db_hook = UnitTestVerticaHook()
        self.db_hook.get_connection = mock.create_autospec(
            self.db_hook.get_connection,
            return_value=Connection(
                login="login",
                password="password",
                host="host",
                schema="vertica",
            ),
        )

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    def test_run_hook_lineage(self, mock_send_lineage):
        statement = "SELECT 1"
        self.cur.fetchall.return_value = []

        self.db_hook.run(statement)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is self.cur

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    def test_insert_rows_hook_lineage(self, mock_send_lineage):
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == "INSERT INTO table  VALUES (%s)"
        assert call_kw["row_count"] == 2

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df", autospec=True)
    def test_get_df_hook_lineage(self, mock_get_pandas_df, mock_send_lineage):
        sql = "SELECT 1"
        parameters = ("x",)
        self.db_hook.get_df(sql, parameters=parameters)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks", autospec=True)
    def test_get_df_by_chunks_hook_lineage(self, mock_get_pandas_df_by_chunks, mock_send_lineage):
        sql = "SELECT 1"
        parameters = ("x",)
        self.db_hook.get_df_by_chunks(sql, parameters=parameters, chunksize=1)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters


class TestVerticaHookResultSetDrain:
    """
    vertica-python only raises the error of a non-first statement once the client reads up to it.

    The mocks follow the driver: ``fetchone()`` returns rows of the current result set, then
    ``None``, and raises if the server error arrives in the middle of the set; ``nextset()`` moves to
    the next result set and raises if the next "set" is an error.
    """

    def setup_method(self):
        self.cur = mock.MagicMock(spec=Cursor, rowcount=0, description=None)
        self.cur.fetchone.return_value = None
        self.conn = mock.MagicMock(spec=VerticaConnection)
        self.conn.cursor.return_value = self.cur
        conn = self.conn

        class UnitTestVerticaHook(VerticaHook):
            conn_name_attr = "test_conn_id"

            def get_conn(self):
                return conn

        self.db_hook = UnitTestVerticaHook()

    @pytest.mark.parametrize(
        "handler",
        [None, fetch_all_handler, fetch_one_handler, lambda cur: "custom"],
        ids=["no_handler", "fetch_all", "fetch_one", "custom"],
    )
    def test_error_in_later_statement_is_raised(self, handler):
        self.cur.nextset.side_effect = [True, RuntimeError("Duplicate key values")]
        with pytest.raises(RuntimeError, match="Duplicate key values"):
            self.db_hook.run("INSERT INTO t VALUES (1); INSERT INTO t VALUES (1);", handler=handler)

    @pytest.mark.parametrize(
        "handler",
        [None, fetch_all_handler, fetch_one_handler, lambda cur: "custom"],
        ids=["no_handler", "fetch_all", "fetch_one", "custom"],
    )
    def test_error_after_rows_of_later_statement_is_raised(self, handler):
        # SELECT 1; SELECT a/b FROM t; -- the second statement returns a row, then fails on the next
        # one. nextset() would skip that error, only fetchone() raises it.
        self.cur.fetchall.return_value = [(1,)]
        self.cur.fetchone.side_effect = [None, (4,), RuntimeError("Division by zero")]
        self.cur.nextset.side_effect = [True, False]
        with pytest.raises(RuntimeError, match="Division by zero"):
            self.db_hook.run("SELECT 1; SELECT a/b FROM t;", handler=handler)

    def test_error_in_rest_of_consumed_result_set_is_raised(self):
        # fetch_one_handler reads one row of the only statement; its next row fails.
        self.cur.fetchone.side_effect = [(4,), RuntimeError("Division by zero")]
        self.cur.nextset.return_value = False
        with pytest.raises(RuntimeError, match="Division by zero"):
            self.db_hook.run("SELECT a/b FROM t;", handler=fetch_one_handler)

    def test_all_result_sets_are_consumed(self):
        self.cur.nextset.side_effect = [True, True, False]
        assert self.db_hook.run("CREATE TABLE t (a INT); INSERT INTO t VALUES (1); SELECT 1;") is None
        assert self.cur.nextset.call_count == 3

    def test_handler_result_is_returned_after_drain(self):
        self.cur.nextset.side_effect = [True, False]
        self.cur.description = [("?column?", None, None, None, None, None, None)]
        self.cur.fetchone.side_effect = [(1,), None, (2,), None]
        assert self.db_hook.run("SELECT 1; SELECT 2;", handler=fetch_one_handler) == (1,)
        assert self.cur.nextset.call_count == 2

    def test_each_split_statement_is_drained(self):
        self.cur.nextset.side_effect = [False, False]
        self.db_hook.run("SELECT 1; SELECT 2;", split_statements=True)
        assert self.cur.execute.call_count == 2
        assert self.cur.nextset.call_count == 2

    def test_vertica_fetch_all_handler_drains(self):
        self.cur.fetchall.return_value = [(1,)]
        self.cur.nextset.side_effect = [True, RuntimeError("Division by zero")]
        with pytest.raises(RuntimeError, match="Division by zero"):
            vertica_fetch_all_handler(self.cur)

    @pytest.mark.parametrize(
        "handler",
        [fetch_all_handler, fetch_one_handler, lambda cur: cur.fetchone()],
        ids=["fetch_all", "fetch_one", "custom"],
    )
    def test_description_of_consumed_result_set_is_kept(self, handler):
        first_description = [("a", None, None, None, None, None, None)]
        last_description = [
            ("b", None, None, None, None, None, None),
            ("c", None, None, None, None, None, None),
        ]
        self.cur.description = first_description
        self.cur.fetchone.side_effect = [(1,), None, (2, 3), None]
        self.cur.fetchall.return_value = [(1,)]

        def nextset():
            if self.cur.description is first_description:
                self.cur.description = last_description
                return True
            return False

        self.cur.nextset.side_effect = nextset
        self.db_hook.run("SELECT 1 AS a; SELECT 2 AS b, 3 AS c;", handler=handler)
        assert self.db_hook.descriptions == [first_description]

    def test_no_descriptions_without_handler(self):
        self.cur.description = [("a", None, None, None, None, None, None)]
        self.cur.nextset.side_effect = [False]
        self.db_hook.run("SELECT 1 AS a;")
        assert self.db_hook.descriptions == []

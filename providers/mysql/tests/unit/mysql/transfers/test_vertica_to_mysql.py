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

import datetime
from pathlib import Path
from unittest import mock

import pytest

from airflow.models.dag import DAG

try:
    from airflow.providers.mysql.transfers.vertica_to_mysql import (
        MySqlHook,
        VerticaHook,
        VerticaToMySqlOperator,
    )
except ImportError:
    pytest.skip("MySQL not available", allow_module_level=True)


def _make_connection(*, is_vertica):
    from MySQLdb.connections import Connection as MySqlConnection
    from MySQLdb.cursors import Cursor as MySqlCursor
    from vertica_python.vertica.connection import Connection as VerticaConnection
    from vertica_python.vertica.cursor import Cursor as VerticaCursor

    class MockCol:
        def __init__(self, name):
            self.name = name

    col_a = MockCol(name="a")
    col_b = MockCol(name="b")
    col_c = MockCol(name="c")

    cursor_mock = mock.MagicMock(spec=VerticaCursor if is_vertica else MySqlCursor)
    if is_vertica:
        cursor_mock.description = [col_a, col_b, col_c]
        cursor_mock.iterate.return_value = [["1", "2", "3"]]
    cursor_mock.execute.return_value = []
    cursor_mock.fetchall.return_value = [["1", "2", "3"]]
    conn_mock = mock.MagicMock(spec=VerticaConnection if is_vertica else MySqlConnection)
    conn_mock.cursor.return_value = cursor_mock

    return conn_mock


class TestVerticaToMySqlTransfer:
    def setup_method(self):
        args = {"owner": "airflow", "start_date": datetime.datetime(2017, 1, 1)}
        self.dag = DAG("test_dag_id", schedule=None, default_args=args)

    @mock.patch(
        "airflow.providers.mysql.transfers.vertica_to_mysql.VerticaHook.get_conn",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.mysql.transfers.vertica_to_mysql.MySqlHook.get_conn",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.mysql.transfers.vertica_to_mysql.MySqlHook.insert_rows",
        autospec=True,
        return_value=True,
    )
    def test_select_insert_transfer(self, mock_insert, mock_mysql_get_conn, mock_vertica_get_conn):
        """
        Test check selection from vertica into memory and
        after that inserting into mysql
        """
        vertica_conn = _make_connection(is_vertica=True)
        mock_vertica_get_conn.return_value = vertica_conn
        task = VerticaToMySqlOperator(
            task_id="test_task_id",
            sql="select a, b, c",
            mysql_table="test_table",
            vertica_conn_id="test_vertica_conn_id",
            mysql_conn_id="test_mysql_conn_id",
            params={},
            bulk_load=False,
            dag=self.dag,
        )
        task.execute(None)

        mock_vertica_get_conn.assert_called_once()
        assert isinstance(mock_vertica_get_conn.call_args.args[0], VerticaHook)
        vertica_cursor = vertica_conn.cursor.return_value
        vertica_cursor.execute.assert_called_once_with("select a, b, c")
        vertica_cursor.fetchall.assert_called_once_with()
        mock_mysql_get_conn.assert_not_called()
        mock_insert.assert_called_once_with(
            mock.ANY, table="test_table", rows=[["1", "2", "3"]], target_fields=["a", "b", "c"]
        )
        assert isinstance(mock_insert.call_args.args[0], MySqlHook)

    @mock.patch(
        "airflow.providers.mysql.transfers.vertica_to_mysql.VerticaHook.get_conn",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.mysql.transfers.vertica_to_mysql.MySqlHook.get_conn",
        autospec=True,
    )
    def test_select_bulk_insert_transfer(self, mock_mysql_get_conn, mock_vertica_get_conn):
        """
        Test check selection from vertica into temporary file and
        after that bulk inserting into mysql
        """
        vertica_conn = _make_connection(is_vertica=True)
        mysql_conn = _make_connection(is_vertica=False)
        mock_vertica_get_conn.return_value = vertica_conn
        mock_mysql_get_conn.return_value = mysql_conn
        loaded_files = []

        def capture_file(sql):
            path = sql.partition("'")[2].partition("'")[0]
            loaded_files.append((path, Path(path).read_bytes()))

        mysql_cursor = mysql_conn.cursor.return_value
        mysql_cursor.execute.side_effect = capture_file
        task = VerticaToMySqlOperator(
            task_id="test_task_id",
            sql="select a, b, c",
            mysql_table="test_table",
            vertica_conn_id="test_vertica_conn_id",
            mysql_conn_id="test_mysql_conn_id",
            params={},
            bulk_load=True,
            dag=self.dag,
        )
        task.execute(None)

        mock_vertica_get_conn.assert_called_once()
        assert isinstance(mock_vertica_get_conn.call_args.args[0], VerticaHook)
        vertica_cursor = vertica_conn.cursor.return_value
        vertica_cursor.execute.assert_called_once_with("select a, b, c")
        vertica_cursor.iterate.assert_called_once_with()
        mock_mysql_get_conn.assert_called_once()
        assert isinstance(mock_mysql_get_conn.call_args.args[0], MySqlHook)
        assert len(loaded_files) == 1
        path, contents = loaded_files[0]
        assert contents == b"1\t2\t3\r\n"
        mysql_cursor.execute.assert_called_once_with(
            f"LOAD DATA LOCAL INFILE '{path}' INTO TABLE test_table LINES TERMINATED BY '\r\n' (a, b, c)"
        )
        mysql_conn.commit.assert_called_once_with()

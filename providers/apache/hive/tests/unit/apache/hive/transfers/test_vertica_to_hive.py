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

import os
from unittest import mock

import pytest
from vertica_python.vertica.connection import Connection
from vertica_python.vertica.cursor import Cursor

from airflow.providers.apache.hive.transfers.vertica_to_hive import VerticaToHiveOperator

MODULE = "airflow.providers.apache.hive.transfers.vertica_to_hive"


class TestVerticaToHiveTransfer:
    @pytest.fixture(autouse=True)
    def setup_hooks(self):
        self.cursor = mock.MagicMock(spec=Cursor, description=[("a", 6), ("b", 8), ("c", 5)])
        self.cursor.iterate.return_value = [[1, "x", True], [2, None, False]]
        self.conn = mock.MagicMock(spec=Connection)
        self.conn.cursor.return_value = self.cursor
        self.loaded_file = None

        with (
            mock.patch(f"{MODULE}.VerticaHook", autospec=True) as self.vertica_hook,
            mock.patch(f"{MODULE}.HiveCliHook", autospec=True) as self.hive_hook,
        ):
            self.vertica_hook.return_value.get_conn.return_value = self.conn
            self.load_file = self.hive_hook.return_value.load_file
            self.load_file.side_effect = self.read_loaded_file
            yield

    def read_loaded_file(self, filepath, *args, **kwargs):
        # The operator deletes the file after the load, so read it here.
        with open(filepath, encoding="utf-8", newline="") as f:
            self.loaded_file = f.read()

    @staticmethod
    def run_operator(**kwargs):
        VerticaToHiveOperator(
            task_id="vertica_to_hive", sql="SELECT a, b, c", hive_table="db.target", **kwargs
        ).execute({})

    def test_loads_query_result_with_defaults(self):
        self.run_operator()

        self.vertica_hook.assert_called_once_with(vertica_conn_id="vertica_default")
        self.hive_hook.assert_called_once_with(hive_cli_conn_id="hive_cli_default", auth=None)
        self.cursor.execute.assert_called_once_with("SELECT a, b, c")
        self.load_file.assert_called_once_with(
            mock.ANY,
            "db.target",
            field_dict={"a": "INT", "b": "STRING", "c": "BOOLEAN"},
            create=True,
            partition={},
            delimiter="\x01",
            recreate=False,
        )
        assert self.loaded_file == "1\x01x\x01True\r\n2\x01\x01False\r\n"

    def test_passes_custom_arguments(self):
        self.run_operator(
            create=False,
            recreate=True,
            partition={"ds": "2026-01-01"},
            delimiter="|",
            vertica_conn_id="my_vertica",
            hive_cli_conn_id="my_hive",
            hive_auth="noSasl",
        )

        self.vertica_hook.assert_called_once_with(vertica_conn_id="my_vertica")
        self.hive_hook.assert_called_once_with(hive_cli_conn_id="my_hive", auth="noSasl")
        self.load_file.assert_called_once_with(
            mock.ANY,
            "db.target",
            field_dict={"a": "INT", "b": "STRING", "c": "BOOLEAN"},
            create=False,
            partition={"ds": "2026-01-01"},
            delimiter="|",
            recreate=True,
        )
        assert self.loaded_file == "1|x|True\r\n2||False\r\n"

    def test_unnamed_columns_are_named_by_position(self):
        self.cursor.description = [("a", 6), ("", 8), ("", 5)]

        self.run_operator()

        assert self.load_file.call_args.kwargs["field_dict"] == {
            "a": "INT",
            "Column2": "STRING",
            "Column3": "BOOLEAN",
        }

    def test_closes_vertica_and_removes_file(self):
        self.run_operator()

        self.cursor.close.assert_called_once_with()
        self.conn.close.assert_called_once_with()
        assert not os.path.exists(self.load_file.call_args.args[0])

    def test_failed_query_loads_nothing(self):
        self.cursor.execute.side_effect = RuntimeError("query failed")

        with pytest.raises(RuntimeError, match="query failed"):
            self.run_operator()

        self.load_file.assert_not_called()

    def test_failed_load_is_raised(self):
        self.load_file.side_effect = RuntimeError("load failed")

        with pytest.raises(RuntimeError, match="load failed"):
            self.run_operator()

    @pytest.mark.parametrize(
        ("vertica_type", "hive_type"),
        [
            (5, "BOOLEAN"),
            (6, "INT"),
            (7, "FLOAT"),
            (8, "STRING"),
            (9, "STRING"),
            (16, "FLOAT"),
            (12, "STRING"),
        ],
    )
    def test_type_map(self, vertica_type, hive_type):
        assert VerticaToHiveOperator.type_map(vertica_type) == hive_type

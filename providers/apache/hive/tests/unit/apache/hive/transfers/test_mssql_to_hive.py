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

from pathlib import Path
from unittest.mock import patch

import pymssql

from airflow.providers.apache.hive.transfers.mssql_to_hive import MsSqlToHiveOperator


class TestMsSqlToHiveTransfer:
    def setup_method(self):
        self.kwargs = dict(sql="sql", hive_table="table", task_id="test_mssql_to_hive", dag=None)

    def test_type_map_binary(self):
        mapped_type = MsSqlToHiveOperator(**self.kwargs).type_map(pymssql.BINARY.value)

        assert mapped_type == "INT"

    def test_type_map_decimal(self):
        mapped_type = MsSqlToHiveOperator(**self.kwargs).type_map(pymssql.DECIMAL.value)

        assert mapped_type == "FLOAT"

    def test_type_map_number(self):
        mapped_type = MsSqlToHiveOperator(**self.kwargs).type_map(pymssql.NUMBER.value)

        assert mapped_type == "INT"

    def test_type_map_string(self):
        mapped_type = MsSqlToHiveOperator(**self.kwargs).type_map(None)

        assert mapped_type == "STRING"

    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.csv", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.NamedTemporaryFile", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.MsSqlHook", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.HiveCliHook", autospec=True)
    def test_execute(self, mock_hive_hook, mock_mssql_hook, mock_tmp_file, mock_csv):
        tmp_file = mock_tmp_file.return_value.__enter__.return_value
        tmp_file.name = "tmp_file"
        mock_mssql_hook_get_conn = mock_mssql_hook.return_value.get_conn.return_value.__enter__
        mock_mssql_hook_cursor = mock_mssql_hook_get_conn.return_value.cursor.return_value.__enter__
        mock_mssql_hook_cursor.return_value.description = [("anything", "some-other-thing")]

        mssql_to_hive_transfer = MsSqlToHiveOperator(**self.kwargs)
        mssql_to_hive_transfer.execute(context={})

        mock_mssql_hook_cursor.return_value.execute.assert_called_once_with(mssql_to_hive_transfer.sql)
        mock_tmp_file.assert_called_with(mode="w", encoding="utf-8")
        mock_csv.writer.assert_called_once_with(tmp_file, delimiter=mssql_to_hive_transfer.delimiter)
        field_dict = {}
        for field in mock_mssql_hook_cursor.return_value.description:
            field_dict[field[0]] = mssql_to_hive_transfer.type_map(field[1])
        mock_csv.writer.return_value.writerows.assert_called_once_with(mock_mssql_hook_cursor.return_value)
        mock_hive_hook.return_value.load_file.assert_called_once_with(
            tmp_file.name,
            mssql_to_hive_transfer.hive_table,
            field_dict=field_dict,
            create=mssql_to_hive_transfer.create,
            partition=mssql_to_hive_transfer.partition,
            delimiter=mssql_to_hive_transfer.delimiter,
            recreate=mssql_to_hive_transfer.recreate,
            tblproperties=mssql_to_hive_transfer.tblproperties,
        )

    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.csv", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.NamedTemporaryFile", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.MsSqlHook", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.HiveCliHook", autospec=True)
    def test_execute_empty_description_field(self, mock_hive_hook, mock_mssql_hook, mock_tmp_file, mock_csv):
        tmp_file = mock_tmp_file.return_value.__enter__.return_value
        tmp_file.name = "tmp_file"
        mock_mssql_hook_get_conn = mock_mssql_hook.return_value.get_conn.return_value.__enter__
        mock_mssql_hook_cursor = mock_mssql_hook_get_conn.return_value.cursor.return_value.__enter__
        mock_mssql_hook_cursor.return_value.description = [("", "")]

        mssql_to_hive_transfer = MsSqlToHiveOperator(**self.kwargs)
        mssql_to_hive_transfer.execute(context={})

        field_dict = {}
        for col_count, field in enumerate(mock_mssql_hook_cursor.return_value.description, start=1):
            col_position = f"Column{col_count}"
            field_dict[col_position] = mssql_to_hive_transfer.type_map(field[1])
        mock_hive_hook.return_value.load_file.assert_called_once_with(
            tmp_file.name,
            mssql_to_hive_transfer.hive_table,
            field_dict=field_dict,
            create=mssql_to_hive_transfer.create,
            partition=mssql_to_hive_transfer.partition,
            delimiter=mssql_to_hive_transfer.delimiter,
            recreate=mssql_to_hive_transfer.recreate,
            tblproperties=mssql_to_hive_transfer.tblproperties,
        )

    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.MsSqlHook", autospec=True)
    @patch("airflow.providers.apache.hive.transfers.mssql_to_hive.HiveCliHook", autospec=True)
    def test_execute_loads_file_before_it_is_deleted(self, mock_hive_hook, mock_mssql_hook):
        mock_conn = mock_mssql_hook.return_value.get_conn.return_value.__enter__.return_value
        mock_cursor = mock_conn.cursor.return_value.__enter__.return_value
        mock_cursor.description = [("id", pymssql.NUMBER.value), ("name", pymssql.STRING.value)]
        mock_cursor.__iter__.return_value = iter([(1, "a"), (2, "b")])
        loaded = []
        mock_hive_hook.return_value.load_file.side_effect = lambda filepath, *args, **kwargs: loaded.append(
            Path(filepath).read_text()
        )

        MsSqlToHiveOperator(**self.kwargs, delimiter=",").execute(context={})

        assert loaded == ["1,a\n2,b\n"]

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

from unittest.mock import patch

import pytest

from airflow.exceptions import AirflowException
from airflow.providers.apache.hbase.operators.hbase import (
    BackupSetAction,
    HBaseBackupHistoryOperator,
    HBaseBackupSetOperator,
    HBaseBatchGetOperator,
    HBaseBatchPutOperator,
    HBaseCreateTableOperator,
    HBaseDeleteTableOperator,
    HBasePutOperator,
    HBaseScanOperator,
    IfExistsAction,
    IfNotExistsAction,
)


class TestHBasePutOperator:
    """Test HBasePutOperator."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute(self, mock_hook_class):
        """Test execute method."""
        mock_hook = mock_hook_class.return_value

        operator = HBasePutOperator(
            task_id="test_put", table_name="test_table", row_key="row1", data={"cf1:col1": "value1"}
        )

        operator.execute()

        mock_hook.put_row.assert_called_once_with("test_table", "row1", {"cf1:col1": "value1"})


class TestHBaseCreateTableOperator:
    """Test HBaseCreateTableOperator."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_create_new_table(self, mock_hook_class):
        """Test execute method for creating new table."""
        mock_hook = mock_hook_class.return_value
        mock_hook.table_exists.return_value = False

        operator = HBaseCreateTableOperator(
            task_id="test_create", table_name="test_table", families={"cf1": {}, "cf2": {}}
        )

        operator.execute()

        mock_hook.table_exists.assert_called_once_with("test_table")
        mock_hook.create_table.assert_called_once_with("test_table", {"cf1": {}, "cf2": {}})

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_table_exists(self, mock_hook_class):
        """Test execute method when table already exists."""
        mock_hook = mock_hook_class.return_value
        mock_hook.table_exists.return_value = True

        operator = HBaseCreateTableOperator(
            task_id="test_create", table_name="test_table", families={"cf1": {}, "cf2": {}}
        )

        operator.execute()

        mock_hook.table_exists.assert_called_once_with("test_table")
        mock_hook.create_table.assert_not_called()

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_table_exists_error(self, mock_hook_class):
        """Test execute method when table exists and if_exists=ERROR."""
        mock_hook = mock_hook_class.return_value
        mock_hook.table_exists.return_value = True

        operator = HBaseCreateTableOperator(
            task_id="test_create",
            table_name="test_table",
            families={"cf1": {}, "cf2": {}},
            if_exists=IfExistsAction.ERROR,
        )

        with pytest.raises(ValueError, match="Table test_table already exists"):
            operator.execute()

        mock_hook.table_exists.assert_called_once_with("test_table")
        mock_hook.create_table.assert_not_called()


class TestHBaseDeleteTableOperator:
    """Test HBaseDeleteTableOperator."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_delete_existing_table(self, mock_hook_class):
        """Test execute method for deleting existing table."""
        mock_hook = mock_hook_class.return_value
        mock_hook.table_exists.return_value = True

        operator = HBaseDeleteTableOperator(task_id="test_delete", table_name="test_table")

        operator.execute()

        mock_hook.table_exists.assert_called_once_with("test_table")
        mock_hook.delete_table.assert_called_once_with("test_table")

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_table_not_exists(self, mock_hook_class):
        """Test execute method when table doesn't exist."""
        mock_hook = mock_hook_class.return_value
        mock_hook.table_exists.return_value = False

        operator = HBaseDeleteTableOperator(task_id="test_delete", table_name="test_table")

        operator.execute()

        mock_hook.table_exists.assert_called_once_with("test_table")
        mock_hook.delete_table.assert_not_called()

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_table_not_exists_error(self, mock_hook_class):
        """Test execute method when table doesn't exist and if_not_exists=ERROR."""
        mock_hook = mock_hook_class.return_value
        mock_hook.table_exists.return_value = False

        operator = HBaseDeleteTableOperator(
            task_id="test_delete", table_name="test_table", if_not_exists=IfNotExistsAction.ERROR
        )

        with pytest.raises(ValueError, match="Table test_table does not exist"):
            operator.execute()

        mock_hook.table_exists.assert_called_once_with("test_table")
        mock_hook.delete_table.assert_not_called()


class TestHBaseScanOperator:
    """Test HBaseScanOperator."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute(self, mock_hook_class):
        """Test execute method."""
        mock_hook = mock_hook_class.return_value
        mock_hook.scan_table.return_value = [
            ("row1", {"cf1:col1": b"value1"}),
            ("row2", {"cf1:col1": b"\x00\xff"}),
        ]

        operator = HBaseScanOperator(task_id="test_scan", table_name="test_table", limit=10)

        result = operator.execute()

        assert result == [
            {"row_key": "row1", "cf1:col1": "dmFsdWUx"},
            {"row_key": "row2", "cf1:col1": "AP8="},
        ]
        mock_hook.scan_table.assert_called_once_with(
            table_name="test_table", row_start=None, row_stop=None, columns=None, limit=10
        )

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_with_value_processor(self, mock_hook_class):
        """Test execute method with custom value processing."""
        mock_hook = mock_hook_class.return_value
        mock_hook.scan_table.return_value = [
            ("row1", {"cf1:col1": "café".encode("latin-1")}),
            ("row2", {"cf1:col1": "naïve".encode("latin-1")}),
        ]

        operator = HBaseScanOperator(
            task_id="test_scan",
            table_name="test_table",
            limit=10,
            value_processor=lambda column, value: value.decode("latin-1"),
        )

        result = operator.execute()

        assert len(result) == 2
        assert result[0]["row_key"] == "row1"
        assert result[0]["cf1:col1"] == "café"
        assert result[1]["cf1:col1"] == "naïve"

    def test_limit_is_required(self):
        with pytest.raises((AirflowException, TypeError), match="limit"):
            HBaseScanOperator(task_id="test_scan", table_name="test_table")

    @pytest.mark.parametrize("limit", [None, 0, -1, True, 1.5, "10"])
    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_limit_must_be_a_positive_integer(self, mock_hook_class, limit):
        operator = HBaseScanOperator(task_id="test_scan", table_name="test_table", limit=limit)

        with pytest.raises(ValueError, match="limit must be a positive integer"):
            operator.execute()

        mock_hook_class.assert_not_called()


class TestHBaseBatchPutOperator:
    """Test HBaseBatchPutOperator."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute(self, mock_hook_class):
        """Test execute method."""
        mock_hook = mock_hook_class.return_value

        rows = [{"row_key": "row1", "cf1:col1": "value1"}, {"row_key": "row2", "cf1:col1": "value2"}]

        operator = HBaseBatchPutOperator(
            task_id="test_batch_put",
            table_name="test_table",
            rows=rows,
            batch_size=500,
            max_workers=2,
            batch_delay=0,
            chunk_size_warning_threshold=50,
        )

        operator.execute()

        mock_hook.batch_put_rows.assert_called_once_with("test_table", rows, 500, 2, 0, 50)

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_default_params(self, mock_hook_class):
        """Test execute method with default parameters."""
        mock_hook = mock_hook_class.return_value

        rows = [{"row_key": "row1", "cf1:col1": "value1"}, {"row_key": "row2", "cf1:col1": "value2"}]

        operator = HBaseBatchPutOperator(task_id="test_batch_put", table_name="test_table", rows=rows)

        operator.execute()

        mock_hook.batch_put_rows.assert_called_once_with("test_table", rows, 200, 4, 0.1, 64 * 1024 * 1024)


class TestHBaseBatchGetOperator:
    """Test HBaseBatchGetOperator."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute(self, mock_hook_class):
        """Test execute method."""
        mock_hook = mock_hook_class.return_value
        mock_hook.batch_get_rows.return_value = [
            ("row2", {"cf1:col1": b"value2"}),
            ("missing", None),
            ("row2", {"cf1:col1": b"value2"}),
        ]

        operator = HBaseBatchGetOperator(
            task_id="test_batch_get",
            table_name="test_table",
            row_keys=["row2", "missing", "row2"],
            columns=["cf1:col1"],
        )

        result = operator.execute()

        assert result == [
            {"row_key": "row2", "data": {"cf1:col1": "dmFsdWUy"}},
            {"row_key": "missing", "data": None},
            {"row_key": "row2", "data": {"cf1:col1": "dmFsdWUy"}},
        ]
        mock_hook.batch_get_rows.assert_called_once_with(
            "test_table", ["row2", "missing", "row2"], ["cf1:col1"]
        )

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseThriftHook", autospec=True)
    def test_execute_with_value_processor(self, mock_hook_class):
        """Test execute method with custom value processing."""
        mock_hook = mock_hook_class.return_value
        mock_hook.batch_get_rows.return_value = [
            ("row1", {"cf1:col1": "résumé".encode("latin-1")}),
            ("row2", {"cf1:col1": "façade".encode("latin-1")}),
        ]

        operator = HBaseBatchGetOperator(
            task_id="test_batch_get",
            table_name="test_table",
            row_keys=["row1", "row2"],
            value_processor=lambda column, value: value.decode("latin-1"),
        )

        result = operator.execute()

        assert len(result) == 2
        assert result[0] == {"row_key": "row1", "data": {"cf1:col1": "résumé"}}
        assert result[1] == {"row_key": "row2", "data": {"cf1:col1": "façade"}}


class TestHBaseBackupSetOperatorLogging:
    """Test HBaseBackupSetOperator log messages."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_add_empty_output_logs_success(self, mock_hook_class):
        """Test that empty CLI output produces a clear success message."""
        mock_hook = mock_hook_class.return_value
        mock_hook.create_backup_set.return_value = ""

        operator = HBaseBackupSetOperator(
            task_id="test_add",
            action=BackupSetAction.ADD,
            backup_set_name="my_set",
            tables=["table1", "table2"],
        )

        result = operator.execute()

        assert result == ""
        mock_hook.create_backup_set.assert_called_once_with("my_set", ["table1", "table2"])

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_add_with_output_logs_result(self, mock_hook_class):
        """Test that non-empty CLI output is logged as result."""
        mock_hook = mock_hook_class.return_value
        mock_hook.create_backup_set.return_value = "Backup set created"

        operator = HBaseBackupSetOperator(
            task_id="test_add",
            action=BackupSetAction.ADD,
            backup_set_name="my_set",
            tables=["table1"],
        )

        result = operator.execute()

        assert result == "Backup set created"

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_list_empty_output(self, mock_hook_class):
        """Test that empty list result produces 'No backup sets found' log."""
        mock_hook = mock_hook_class.return_value
        mock_hook.list_backup_sets.return_value = ""

        operator = HBaseBackupSetOperator(
            task_id="test_list",
            action=BackupSetAction.LIST,
        )

        result = operator.execute()

        assert result == ""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_list_with_output(self, mock_hook_class):
        """Test that non-empty list result is logged."""
        mock_hook = mock_hook_class.return_value
        mock_hook.list_backup_sets.return_value = "set1\nset2"

        operator = HBaseBackupSetOperator(
            task_id="test_list",
            action=BackupSetAction.LIST,
        )

        result = operator.execute()

        assert result == "set1\nset2"


class TestHBaseBackupHistoryOperatorLogging:
    """Test HBaseBackupHistoryOperator log messages."""

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_empty_history_no_filters(self, mock_hook_class):
        """Test empty history without filters."""
        mock_hook = mock_hook_class.return_value
        mock_hook.get_backup_history.return_value = ""

        operator = HBaseBackupHistoryOperator(task_id="test_history")

        result = operator.execute()

        assert result == ""
        mock_hook.get_backup_history.assert_called_once_with(backup_set_name=None, backup_path=None)

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_empty_history_with_set_filter(self, mock_hook_class):
        """Test empty history with backup_set_name filter."""
        mock_hook = mock_hook_class.return_value
        mock_hook.get_backup_history.return_value = ""

        operator = HBaseBackupHistoryOperator(
            task_id="test_history",
            backup_set_name="my_set",
        )

        result = operator.execute()

        assert result == ""
        mock_hook.get_backup_history.assert_called_once_with(backup_set_name="my_set", backup_path=None)

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_empty_history_with_both_filters(self, mock_hook_class):
        """Test empty history with both filters."""
        mock_hook = mock_hook_class.return_value
        mock_hook.get_backup_history.return_value = ""

        operator = HBaseBackupHistoryOperator(
            task_id="test_history",
            backup_set_name="my_set",
            backup_path="/hbase/backup",
        )

        result = operator.execute()

        assert result == ""
        mock_hook.get_backup_history.assert_called_once_with(
            backup_set_name="my_set", backup_path="/hbase/backup"
        )

    @patch("airflow.providers.apache.hbase.operators.hbase.HBaseCLIHook", autospec=True)
    def test_history_with_output(self, mock_hook_class):
        """Test history with non-empty output."""
        mock_hook = mock_hook_class.return_value
        mock_hook.get_backup_history.return_value = "backup_123 FULL 2024-01-01"

        operator = HBaseBackupHistoryOperator(
            task_id="test_history",
            backup_set_name="my_set",
        )

        result = operator.execute()

        assert result == "backup_123 FULL 2024-01-01"

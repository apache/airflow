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

from unittest import mock

import pytest

from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.google.cloud.transfers.bigquery_to_sql import BigQueryToSqlBaseOperator


class DummyBigQueryToSqlOperator(BigQueryToSqlBaseOperator):
    """Minimal concrete operator, because the base class is abstract."""

    def get_sql_hook(self):
        return mock.MagicMock(spec=DbApiHook)


class TestBigQueryToSqlBaseOperator:
    def test_dataset_table_is_split_into_dataset_and_table(self):
        operator = DummyBigQueryToSqlOperator(
            task_id="test_task",
            dataset_table="my_dataset.my_table",
            target_table_name="target",
        )

        assert operator.dataset_id == "my_dataset"
        assert operator.table_id == "my_table"

    def test_invalid_dataset_table_raises_error(self):
        with pytest.raises(ValueError, match="Could not parse"):
            DummyBigQueryToSqlOperator(
                task_id="test_task",
                dataset_table="my_table",
                target_table_name="target",
            )

    @mock.patch.object(DummyBigQueryToSqlOperator, "get_sql_hook", autospec=True)
    @mock.patch("airflow.providers.google.cloud.transfers.bigquery_to_sql.BigQueryHook", autospec=True)
    def test_execute_inserts_rows_into_target_table(self, mock_bq_hook, mock_get_sql_hook):
        sql_hook = mock.MagicMock(spec=DbApiHook)
        mock_get_sql_hook.return_value = sql_hook
        mock_bq_hook.return_value.list_rows.side_effect = [
            [{"id": 1, "name": "An"}, {"id": 2, "name": "Binh"}],
            [],
        ]
        operator = DummyBigQueryToSqlOperator(
            task_id="test_task",
            dataset_table="my_dataset.my_table",
            target_table_name="target",
            selected_fields=["id", "name"],
            batch_size=2,
        )

        operator.execute(context={})

        sql_hook.insert_rows.assert_called_once()
        call = sql_hook.insert_rows.call_args.kwargs
        assert call["table"] == "target"
        assert [list(row) for row in call["rows"]] == [[1, "An"], [2, "Binh"]]
        assert call["target_fields"] == ["id", "name"]

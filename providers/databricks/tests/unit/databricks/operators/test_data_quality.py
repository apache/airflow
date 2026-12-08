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

import aiohttp
import pytest
from tenacity import stop_after_attempt

from airflow.providers.databricks.exceptions import DatabricksApiError
from airflow.providers.databricks.hooks.data_quality import DatabricksDataQualityHook
from airflow.providers.databricks.operators.data_quality import DatabricksDataQualityRefreshOperator


class TestDatabricksDataQualityRefreshOperator:
    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch(
        "airflow.providers.databricks.operators.data_quality.DatabricksDataQualityHook", autospec=True
    )
    def test_execute(self, mock_hook_class, wait_for_completion):
        hook = mock_hook_class.return_value
        hook.get_table_id.return_value = "table-id"
        hook.create_refresh.return_value = 42
        retry_args = {"stop": stop_after_attempt(2)}
        task = DatabricksDataQualityRefreshOperator(
            task_id="refresh",
            table_name="catalog.schema.table",
            databricks_conn_id="custom_databricks",
            wait_for_completion=wait_for_completion,
            polling_period_seconds=7,
            timeout=120,
            databricks_retry_limit=2,
            databricks_retry_delay=3,
            databricks_retry_args=retry_args,
        )
        assert task.execute({}) == 42
        mock_hook_class.assert_called_with(
            databricks_conn_id="custom_databricks",
            retry_limit=2,
            retry_delay=3,
            retry_args=retry_args,
            caller="DatabricksDataQualityRefreshOperator",
        )
        hook.get_table_id.assert_called_once_with("catalog.schema.table")
        hook.create_refresh.assert_called_once_with("table-id")
        if wait_for_completion:
            hook.a_wait_for_refresh.assert_awaited_once_with(
                "table-id", 42, timeout=120, polling_period_seconds=7
            )
        else:
            hook.a_wait_for_refresh.assert_not_called()

    @mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "create_refresh", autospec=True, return_value=0)
    @mock.patch.object(DatabricksDataQualityHook, "get_table_id", autospec=True, return_value="table-id")
    def test_default_wait_and_single_http_attempt(self, mock_table, mock_create, mock_wait):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        assert task.execute({}) == 0
        assert mock_create.call_args.args[0].retry_limit == 1
        mock_wait.assert_awaited_once_with(
            mock_table.call_args.args[0], "table-id", 0, timeout=3600, polling_period_seconds=30
        )

    @mock.patch("aiohttp.ClientSession.get", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "_do_api_call", autospec=True)
    def test_retry_status_read_without_resubmitting(self, submit, get, monkeypatch):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        submit.side_effect = [{"table_id": "table-id"}, {"refresh_id": 42}]
        response = mock.create_autospec(aiohttp.ClientResponse, instance=True)
        response.__aenter__.return_value = response
        response.json.return_value = {"state": "MONITOR_REFRESH_STATE_SUCCESS", "refresh_id": 42}
        get.side_effect = [
            aiohttp.ClientResponseError(mock.Mock(spec=aiohttp.RequestInfo), (), status=503),
            response,
        ]
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")

        assert task.execute({}) == 42
        assert [call.args[1][0] for call in submit.call_args_list] == ["GET", "POST"]
        assert [call.args[1] for call in get.call_args_list] == [
            "https://unit.invalid/api/data-quality/v1/monitors/table/table-id/refreshes/42"
        ] * 2

    def test_submit_503_with_custom_retry_args(self, requests_mock, monkeypatch):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        requests_mock.get(
            "https://unit.invalid/api/2.1/unity-catalog/tables/catalog.schema.table",
            json={"table_id": "table-id"},
        )
        submit = requests_mock.post(
            "https://unit.invalid/api/data-quality/v1/monitors/table/table-id/refreshes",
            [{"status_code": 503}, {"json": {"refresh_id": 42}}],
        )
        task = DatabricksDataQualityRefreshOperator(
            task_id="refresh",
            table_name="catalog.schema.table",
            wait_for_completion=False,
            databricks_retry_args={"reraise": True},
        )
        with pytest.raises(DatabricksApiError, match="503"):
            task.execute({})
        assert submit.call_count == 1

    def test_templating(self):
        task = DatabricksDataQualityRefreshOperator(
            task_id="refresh", table_name="{{ params.table }}", databricks_conn_id="{{ params.connection }}"
        )
        task.render_template_fields({"params": {"table": "catalog.schema.table", "connection": "custom"}})
        assert task.table_name == "catalog.schema.table"
        assert task.databricks_conn_id == "custom"

    @pytest.mark.parametrize("parameter", ["timeout", "polling_period_seconds"])
    @pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
    def test_invalid_wait_parameters(self, parameter, value):
        with pytest.raises(ValueError, match=parameter):
            DatabricksDataQualityRefreshOperator(
                task_id="refresh", table_name="catalog.schema.table", **{parameter: value}
            )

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
from tenacity import wait_fixed

from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred
from airflow.providers.databricks.exceptions import (
    DatabricksApiError,
    DatabricksDataQualityError,
    DatabricksDataQualityRefreshFailedError,
    DatabricksDataQualityTimeout,
)
from airflow.providers.databricks.hooks.data_quality import DatabricksDataQualityHook
from airflow.providers.databricks.operators.data_quality import DatabricksDataQualityRefreshOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS


class TestDatabricksDataQualityRefreshOperator:
    @mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "create_refresh", autospec=True, return_value=0)
    @mock.patch.object(DatabricksDataQualityHook, "get_table_id", autospec=True, return_value="table-id")
    def test_default_wait(self, table, create, wait):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        assert task.execute({}) == 0
        wait.assert_awaited_once_with(
            table.call_args.args[0],
            table_id="table-id",
            refresh_id=0,
            timeout=3600,
            polling_period_seconds=30,
        )

    @mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "create_refresh", autospec=True, return_value=42)
    @mock.patch.object(DatabricksDataQualityHook, "get_table_id", autospec=True, return_value="table-id")
    def test_submit_only(self, table, create, wait):
        task = DatabricksDataQualityRefreshOperator(
            task_id="refresh", table_name="catalog.schema.table", wait_for_termination=False, deferrable=True
        )
        assert task.execute({}) == 42
        create.assert_called_once()
        wait.assert_not_awaited()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Requires task state store")
    @pytest.mark.parametrize("state", ["MONITOR_REFRESH_STATE_RUNNING", "MONITOR_REFRESH_STATE_SUCCESS"])
    @mock.patch.object(DatabricksDataQualityHook, "get_refresh_state", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "create_refresh", autospec=True, return_value=42)
    @mock.patch.object(DatabricksDataQualityHook, "get_table_id", autospec=True, return_value="table-id")
    def test_retry_reuses_persisted_refresh(self, table, create, wait, get_state, state):
        saved = {}
        store = mock.Mock(spec=["get", "set"])
        store.get.side_effect = saved.get
        store.set.side_effect = saved.__setitem__
        context = {"task_state_store": store}
        args = {"task_id": "refresh", "table_name": "catalog.schema.table"}
        wait.side_effect = [DatabricksDataQualityTimeout("interrupted wait"), None]
        with pytest.raises(DatabricksDataQualityTimeout):
            DatabricksDataQualityRefreshOperator(**args).execute(context)
        get_state.return_value = state
        assert DatabricksDataQualityRefreshOperator(**args).execute(context) == 42
        create.assert_called_once()
        assert get_state.call_args.kwargs == {"table_id": "table-id", "refresh_id": 42}

    @mock.patch.object(DatabricksDataQualityHook, "create_refresh", autospec=True, return_value=42)
    @mock.patch.object(DatabricksDataQualityHook, "get_table_id", autospec=True, return_value="table-id")
    def test_defer_and_resume(self, table, create):
        task = DatabricksDataQualityRefreshOperator(
            task_id="refresh", table_name="catalog.schema.table", deferrable=True
        )
        with pytest.raises(TaskDeferred) as deferred:
            task.execute({})
        trigger = deferred.value.trigger
        path, args = trigger.serialize()
        assert path == f"{type(trigger).__module__}.{type(trigger).__name__}"
        assert type(trigger)(**args).serialize() == (path, args)
        assert deferred.value.timeout.total_seconds() > args["timeout"]
        ref = {"table_id": "table-id", "refresh_id": 42}
        assert deferred.value.kwargs == {"ref": ref}
        assert task.execute_complete({}, {"ref": ref, "status": "success"}, **deferred.value.kwargs) == 42

    @pytest.mark.parametrize(
        ("event", "error"),
        [
            (None, DatabricksDataQualityError),
            (
                {"ref": {"table_id": "other", "refresh_id": 42}, "status": "success"},
                DatabricksDataQualityError,
            ),
            (
                {"ref": {"table_id": "table-id", "refresh_id": 42}, "status": "error"},
                DatabricksDataQualityError,
            ),
            (
                {"ref": {"table_id": "table-id", "refresh_id": 42}, "status": "timeout"},
                DatabricksDataQualityTimeout,
            ),
        ],
    )
    def test_invalid_or_failed_event(self, event, error):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        with pytest.raises(error):
            task.execute_complete({}, event, ref={"table_id": "table-id", "refresh_id": 42})

    @pytest.mark.parametrize("state", ["MONITOR_REFRESH_STATE_FAILED", "MONITOR_REFRESH_STATE_CANCELED"])
    def test_terminal_failure_preserves_refresh_state(self, state):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        ref = {"table_id": "table-id", "refresh_id": 42}
        with pytest.raises(DatabricksDataQualityRefreshFailedError) as exc:
            task.execute_complete({}, {"ref": ref, "status": state}, ref=ref)
        assert exc.value.state == state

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

    @pytest.mark.parametrize(("overrides", "expected_delay"), [({}, 3), ({"wait": wait_fixed(1)}, 1)])
    def test_read_retry_policy_with_custom_args(self, requests_mock, monkeypatch, overrides, expected_delay):
        monkeypatch.setenv("AIRFLOW_CONN_DATABRICKS_DEFAULT", "databricks://user:token@unit.invalid")
        read = requests_mock.get(
            "https://unit.invalid/api/data-quality/v1/monitors/table/table-id/refreshes/42",
            [
                {"status_code": 503},
                {"status_code": 503},
                {"json": {"refresh_id": 42, "state": "MONITOR_REFRESH_STATE_SUCCESS"}},
            ],
        )
        delays = []
        task = DatabricksDataQualityRefreshOperator(
            task_id="refresh",
            table_name="catalog.schema.table",
            databricks_retry_limit=2,
            databricks_retry_delay=3,
            databricks_retry_args={"reraise": True, "sleep": delays.append, **overrides},
            deferrable=False,
        )
        with pytest.raises(DatabricksApiError) as exc:
            task.get_job_status({"table_id": "table-id", "refresh_id": 42}, {})
        assert exc.value.http_status_code == 503
        assert read.call_count == 2
        assert delays == [expected_delay]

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
            wait_for_termination=False,
            databricks_retry_limit=5,
            databricks_retry_args={"reraise": True},
        )
        with pytest.raises(AirflowException, match="503"):
            task.execute({})
        assert submit.call_count == 1

    @mock.patch.object(DatabricksDataQualityHook, "_do_api_call", autospec=True)
    @mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
    def test_kill_cancels_only_during_worker_wait(self, wait, api):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        wait.side_effect = lambda *args, **kwargs: task.on_kill()
        task.on_kill()
        task.poll_until_complete({"table_id": "table/id", "refresh_id": 42}, {})
        task.on_kill()
        api.assert_called_once_with(
            task._write_hook, ("POST", "data-quality/v1/monitors/table/table%2Fid/refreshes/42/cancel"), {}
        )

    @mock.patch.object(DatabricksDataQualityHook, "get_refresh_state", autospec=True)
    def test_missing_refresh_allows_resubmission(self, read):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        read.side_effect = DatabricksApiError("missing", http_status_code=404)
        ref = {"table_id": "table-id", "refresh_id": 42}
        status = task.get_job_status(ref, {})
        assert not task.is_job_active(status)
        assert not task.is_job_succeeded(status)

    @mock.patch.object(DatabricksDataQualityHook, "get_refresh_state", autospec=True)
    def test_forbidden_status_lookup_propagates(self, read):
        task = DatabricksDataQualityRefreshOperator(task_id="refresh", table_name="catalog.schema.table")
        ref = {"table_id": "table-id", "refresh_id": 42}
        read.side_effect = DatabricksApiError("forbidden", http_status_code=403)
        with pytest.raises(DatabricksApiError, match="forbidden"):
            task.get_job_status(ref, {})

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

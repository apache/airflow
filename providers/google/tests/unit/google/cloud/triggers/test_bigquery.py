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

import asyncio
import contextlib
import logging
from types import SimpleNamespace
from typing import Any
from unittest import mock
from unittest.mock import AsyncMock

import pytest
from aiohttp import ClientResponseError, ClientSession, RequestInfo
from gcloud.aio.bigquery import Table
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.google.cloud.hooks.bigquery import BigQueryTableAsyncHook
from airflow.providers.google.cloud.triggers.bigquery import (
    BigQueryCheckTrigger,
    BigQueryGetDataTrigger,
    BigQueryInsertJobTrigger,
    BigQueryIntervalCheckTrigger,
    BigQueryStreamingBufferEmptyTrigger,
    BigQueryTableExistenceTrigger,
    BigQueryTablePartitionExistenceTrigger,
    BigQueryTablePartitionReadyTrigger,
    BigQueryValueCheckTrigger,
)
from airflow.triggers.base import TriggerEvent
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_3_PLUS

TEST_CONN_ID = "bq_default"
TEST_JOB_ID = "1234"
TEST_GCP_PROJECT_ID = "test-project"
TEST_DATASET_ID = "bq_dataset"
TEST_TABLE_ID = "bq_table"
TEST_LOCATION = "US"
POLLING_PERIOD_SECONDS = 4.0
INTERVAL_CHECK_POLLING_PERIOD_SECONDS = 9.0
TEST_SQL_QUERY = "SELECT count(*) from Any"
TEST_PASS_VALUE = 2
TEST_TOLERANCE = 1
TEST_FIRST_JOB_ID = "5678"
TEST_SECOND_JOB_ID = "6789"
TEST_METRIC_THRESHOLDS: dict[str, int] = {}
TEST_DATE_FILTER_COLUMN = "ds"
TEST_DAYS_BACK = -7
TEST_RATIO_FORMULA = "max_over_min"
TEST_IGNORE_ZERO = True
TEST_GCP_CONN_ID = "TEST_GCP_CONN_ID"
TEST_IMPERSONATION_CHAIN = "TEST_SERVICE_ACCOUNT"
TEST_HOOK_PARAMS: dict[str, Any] = {}
TEST_PARTITION_ID = "1234"
TEST_SELECTED_FIELDS = "f0_,f1_"


@pytest.fixture
def insert_job_trigger():
    return BigQueryInsertJobTrigger(
        conn_id=TEST_CONN_ID,
        job_id=TEST_JOB_ID,
        project_id=TEST_GCP_PROJECT_ID,
        dataset_id=TEST_DATASET_ID,
        table_id=TEST_TABLE_ID,
        location=TEST_LOCATION,
        poll_interval=POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
    )


@pytest.fixture
def get_data_trigger():
    return BigQueryGetDataTrigger(
        conn_id=TEST_CONN_ID,
        job_id=TEST_JOB_ID,
        project_id=TEST_GCP_PROJECT_ID,
        dataset_id=TEST_DATASET_ID,
        table_id=TEST_TABLE_ID,
        location=None,
        poll_interval=POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
        selected_fields=TEST_SELECTED_FIELDS,
    )


@pytest.fixture
def table_existence_trigger():
    return BigQueryTableExistenceTrigger(
        TEST_GCP_PROJECT_ID,
        TEST_DATASET_ID,
        TEST_TABLE_ID,
        TEST_GCP_CONN_ID,
        TEST_HOOK_PARAMS,
        POLLING_PERIOD_SECONDS,
        TEST_IMPERSONATION_CHAIN,
    )


@pytest.fixture
def interval_check_trigger():
    return BigQueryIntervalCheckTrigger(
        conn_id=TEST_CONN_ID,
        first_job_id=TEST_FIRST_JOB_ID,
        second_job_id=TEST_SECOND_JOB_ID,
        project_id=TEST_GCP_PROJECT_ID,
        table=TEST_TABLE_ID,
        metrics_thresholds=TEST_METRIC_THRESHOLDS,
        date_filter_column=TEST_DATE_FILTER_COLUMN,
        days_back=TEST_DAYS_BACK,
        ratio_formula=TEST_RATIO_FORMULA,
        ignore_zero=TEST_IGNORE_ZERO,
        dataset_id=TEST_DATASET_ID,
        table_id=TEST_TABLE_ID,
        poll_interval=INTERVAL_CHECK_POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
    )


@pytest.fixture
def check_trigger():
    return BigQueryCheckTrigger(
        conn_id=TEST_CONN_ID,
        job_id=TEST_JOB_ID,
        project_id=TEST_GCP_PROJECT_ID,
        dataset_id=TEST_DATASET_ID,
        table_id=TEST_TABLE_ID,
        location=None,
        poll_interval=POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
    )


@pytest.fixture
def value_check_trigger():
    return BigQueryValueCheckTrigger(
        conn_id=TEST_CONN_ID,
        pass_value=TEST_PASS_VALUE,
        job_id=TEST_JOB_ID,
        dataset_id=TEST_DATASET_ID,
        project_id=TEST_GCP_PROJECT_ID,
        sql=TEST_SQL_QUERY,
        table_id=TEST_TABLE_ID,
        tolerance=TEST_TOLERANCE,
        poll_interval=POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
    )


class TestBigQueryInsertJobTrigger:
    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS or AIRFLOW_V_3_3_PLUS,
        reason="The task state is read through the task SDK on Airflow 3.0 to 3.2 only",
    )
    @pytest.mark.parametrize(
        ("map_index", "state_key"), [(-1, "test_task"), (3, "test_task_3")], ids=["unmapped", "mapped"]
    )
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_get_task_state_uses_map_index_key(
        self, mock_get_task_states, insert_job_trigger, map_index, state_key
    ):
        """The execution API keys a mapped task instance as ``<task_id>_<map_index>``."""
        insert_job_trigger.task_instance = SimpleNamespace(
            dag_id="test_dag", task_id="test_task", run_id="test_run", map_index=map_index
        )
        mock_get_task_states.return_value = {"test_run": {state_key: TaskInstanceState.DEFERRED}}

        assert await insert_job_trigger.get_task_state() == TaskInstanceState.DEFERRED

    def test_serialization(self, insert_job_trigger):
        """
        Asserts that the BigQueryInsertJobTrigger correctly serializes its arguments and classpath.
        """
        classpath, kwargs = insert_job_trigger.serialize()
        assert classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger"
        assert kwargs == {
            "cancel_on_kill": True,
            "conn_id": TEST_CONN_ID,
            "job_id": TEST_JOB_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "dataset_id": TEST_DATASET_ID,
            "table_id": TEST_TABLE_ID,
            "location": TEST_LOCATION,
            "poll_interval": POLLING_PERIOD_SECONDS,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_insert_job_op_trigger_success(self, mock_job_status, insert_job_trigger):
        """
        Tests the BigQueryInsertJobTrigger only fires once the query execution reaches a successful state.
        """
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}

        generator = insert_job_trigger.run()
        actual = await generator.asend(None)
        assert (
            TriggerEvent({"status": "success", "message": "Job completed", "job_id": TEST_JOB_ID}) == actual
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook._get_job")
    async def test_bigquery_insert_job_trigger_running(self, mock_get_job, caplog, insert_job_trigger):
        """Test that BigQuery Triggers do not fire while a query is still running."""

        mock_get_job.return_value = mock.MagicMock(state="RUNNING")
        caplog.set_level(logging.INFO)

        task = asyncio.create_task(insert_job_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # TriggerEvent was not returned
        assert task.done() is False

        assert "Bigquery job status is running. Sleeping for 4.0 seconds." in caplog.text

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_op_trigger_terminated(self, mock_job_status, caplog, insert_job_trigger):
        """Test that BigQuery Triggers fire the correct event in case of an error."""
        mock_job_status.return_value = {
            "status": "error",
            "message": "The conn_id `bq_default` isn't defined",
        }

        generator = insert_job_trigger.run()
        actual = await generator.asend(None)
        assert (
            TriggerEvent({"status": "error", "message": "The conn_id `bq_default` isn't defined"}) == actual
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_op_trigger_exception(self, mock_job_status, caplog, insert_job_trigger):
        """Test that BigQuery Triggers fire the correct event in case of an error."""
        mock_job_status.side_effect = Exception("Test exception")

        generator = insert_job_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "error", "message": "Test exception"}) == actual

    @pytest.mark.asyncio
    @pytest.mark.skipif(AIRFLOW_V_3_3_PLUS, reason="on_kill() handles cancellation for Airflow 3.3.0+")
    @pytest.mark.parametrize("is_safe_to_cancel", [True, False])
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger._get_async_hook")
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger.safe_to_cancel")
    async def test_insert_job_trigger_run_cancelled(
        self, mock_safe_to_cancel, mock_get_async_hook, insert_job_trigger, is_safe_to_cancel
    ):
        """Test CancelledError handling for Airflow < 3.3.0."""
        mock_safe_to_cancel.return_value = is_safe_to_cancel
        mock_hook = mock_get_async_hook.return_value
        mock_hook.get_job_status = AsyncMock()
        mock_hook.get_job_status.side_effect = asyncio.CancelledError
        mock_hook.cancel_job = AsyncMock()

        async_gen = insert_job_trigger.run()
        try:
            await async_gen.asend(None)
        except (asyncio.CancelledError, StopAsyncIteration):
            pass
        except Exception as e:
            pytest.fail(f"Unexpected exception raised: {e}")

        if insert_job_trigger.cancel_on_kill and is_safe_to_cancel:
            mock_hook.cancel_job.assert_awaited_once_with(
                job_id=insert_job_trigger.job_id,
                project_id=insert_job_trigger.project_id,
                location=insert_job_trigger.location,
            )
        else:
            mock_hook.cancel_job.assert_not_awaited()

        await async_gen.aclose()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger._get_async_hook")
    async def test_on_kill_cancels_job(self, mock_get_async_hook, insert_job_trigger):
        """Test that on_kill cancels the BigQuery job."""
        mock_hook = mock_get_async_hook.return_value
        mock_hook.cancel_job = AsyncMock()
        insert_job_trigger.job_id = TEST_JOB_ID
        insert_job_trigger.cancel_on_kill = True

        await insert_job_trigger.on_kill()

        mock_hook.cancel_job.assert_awaited_once_with(
            job_id=TEST_JOB_ID,
            project_id=TEST_GCP_PROJECT_ID,
            location=TEST_LOCATION,
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger._get_async_hook")
    async def test_on_kill_respects_cancel_on_kill_false(self, mock_get_async_hook, insert_job_trigger):
        """Test that on_kill does not cancel the job when cancel_on_kill is False."""
        mock_hook = mock_get_async_hook.return_value
        mock_hook.cancel_job = AsyncMock()
        insert_job_trigger.job_id = TEST_JOB_ID
        insert_job_trigger.cancel_on_kill = False

        await insert_job_trigger.on_kill()

        mock_hook.cancel_job.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.BigQueryInsertJobTrigger._get_async_hook")
    async def test_on_kill_no_job_id_does_not_cancel(self, mock_get_async_hook, insert_job_trigger):
        """Test that on_kill does not attempt to cancel when job_id is not set."""
        mock_hook = mock_get_async_hook.return_value
        mock_hook.cancel_job = AsyncMock()
        insert_job_trigger.job_id = None
        insert_job_trigger.cancel_on_kill = True

        await insert_job_trigger.on_kill()

        mock_hook.cancel_job.assert_not_called()


class TestBigQueryGetDataTrigger:
    def test_bigquery_get_data_trigger_serialization(self, get_data_trigger):
        """Asserts that the BigQueryGetDataTrigger correctly serializes its arguments and classpath."""

        classpath, kwargs = get_data_trigger.serialize()
        assert classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryGetDataTrigger"
        assert kwargs == {
            "as_dict": False,
            "conn_id": TEST_CONN_ID,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "job_id": TEST_JOB_ID,
            "dataset_id": TEST_DATASET_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "table_id": TEST_TABLE_ID,
            "location": None,
            "selected_fields": TEST_SELECTED_FIELDS,
            "poll_interval": POLLING_PERIOD_SECONDS,
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook._get_job")
    async def test_bigquery_get_data_trigger_running(self, mock_get_job, caplog, get_data_trigger):
        """Test that BigQuery Triggers do not fire while a query is still running."""

        mock_get_job.return_value = mock.MagicMock(state="running")
        caplog.set_level(logging.INFO)

        task = asyncio.create_task(get_data_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # TriggerEvent was not returned
        assert task.done() is False

        assert "Bigquery job status is running. Sleeping for 4.0 seconds." in caplog.text

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_get_data_trigger_terminated(self, mock_job_status, caplog, get_data_trigger):
        """Test that BigQuery Triggers fire the correct event in case of an error."""
        # Set the status to a value other than success or pending

        mock_job_status.return_value = {
            "status": "error",
            "message": "The conn_id `bq_default` isn't defined",
        }

        generator = get_data_trigger.run()
        actual = await generator.asend(None)
        assert (
            TriggerEvent({"status": "error", "message": "The conn_id `bq_default` isn't defined"}) == actual
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_get_data_trigger_exception(self, mock_job_status, caplog, get_data_trigger):
        """Test that BigQuery Triggers fire the correct event in case of an error."""
        mock_job_status.side_effect = Exception("Test exception")

        generator = get_data_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "error", "message": "Test exception"}) == actual

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_sync_hook")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    async def test_bigquery_get_data_trigger_success_with_data(
        self, mock_job_output, mock_job_status, mock_get_sync_hook, get_data_trigger
    ):
        """
        Tests that BigQueryGetDataTrigger only fires once the query execution reaches a successful state.
        """
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}
        mock_job_output.return_value = {
            "kind": "bigquery#tableDataList",
            "etag": "test_etag",
            "schema": {
                "fields": [
                    {"name": "f0_", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "f1_", "type": "STRING", "mode": "NULLABLE"},
                ]
            },
            "jobReference": {
                "projectId": "test-airflow-providers",
                "jobId": "test_jobid",
                "location": "US",
            },
            "totalRows": "10",
            "rows": [{"f": [{"v": "42"}, {"v": "monthy python"}]}, {"f": [{"v": "42"}, {"v": "fishy fish"}]}],
            "totalBytesProcessed": "0",
            "jobComplete": True,
            "cacheHit": False,
        }

        generator = get_data_trigger.run()
        actual = await generator.asend(None)
        # The extracted row will be parsed and formatted to retrieve the value from the
        # structure - 'rows":[{"f":[{"v":"42"},{"v":"monthy python"}]},{"f":[{"v":"42"},{"v":"fishy fish"}]}]

        assert (
            TriggerEvent(
                {
                    "status": "success",
                    "message": "Job completed",
                    "records": [[42, "monthy python"], [42, "fishy fish"]],
                }
            )
            == actual
        )
        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.sync_to_async")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_sync_hook")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_get_data_trigger_success_with_data_custom_universe(
        self, mock_job_status, mock_get_sync_hook, mock_sync_to_async, get_data_trigger
    ):
        """
        Tests that when a custom universe is detected, the trigger uses sync_to_async
        to call the sync hook's get_query_results with the correct arguments.
        """
        TEST_LOCATION = "custom_private_loc"
        get_data_trigger.location = TEST_LOCATION

        mock_job_status.return_value = {"status": "success", "message": "Job completed"}

        mock_sync_hook = mock.MagicMock()
        mock_sync_hook.is_default_universe.return_value = False  # Force the "else" branch
        mock_get_sync_hook.return_value = mock_sync_hook

        mock_wrapped_func = mock.AsyncMock()
        mock_sync_to_async.return_value = mock_wrapped_func
        mock_wrapped_func.return_value = [[1, "data"]]

        generator = get_data_trigger.run()
        actual_event = await generator.asend(None)

        mock_sync_to_async.assert_called_once_with(mock_sync_hook.get_query_results)

        expected_args = {
            "job_id": TEST_JOB_ID,
            "location": TEST_LOCATION,
            "selected_fields": TEST_SELECTED_FIELDS,
            "project_id": TEST_GCP_PROJECT_ID,
        }
        mock_wrapped_func.assert_called_once_with(**expected_args)

        assert actual_event.payload["status"] == "success"
        assert actual_event.payload["records"] == [[1, "data"]]


class TestBigQueryCheckTrigger:
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook._get_job")
    async def test_bigquery_check_trigger_running(self, mock_get_job, caplog, check_trigger):
        """Test that BigQuery Triggers do not fire while a query is still running."""

        mock_get_job.return_value = mock.MagicMock(state="running")

        task = asyncio.create_task(check_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # TriggerEvent was not returned
        assert task.done() is False

        assert "Bigquery job status is running. Sleeping for 4.0 seconds." in caplog.text

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_bigquery_check_trigger_terminated(self, mock_job_status, caplog, check_trigger):
        """Test that BigQuery Triggers fire the correct event in case of an error."""
        # Set the status to a value other than success or pending

        check_trigger.location = TEST_LOCATION
        mock_job_status.return_value = {
            "status": "error",
            "message": "The conn_id `bq_default` isn't defined",
        }

        generator = check_trigger.run()
        actual = await generator.asend(None)
        assert (
            TriggerEvent({"status": "error", "message": "The conn_id `bq_default` isn't defined"}) == actual
        )
        mock_job_status.assert_called_once_with(
            job_id=TEST_JOB_ID, project_id=TEST_GCP_PROJECT_ID, location=TEST_LOCATION
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_check_trigger_exception(self, mock_job_status, caplog, check_trigger):
        """Test that BigQuery Triggers fire the correct event in case of an error."""
        mock_job_status.side_effect = Exception("Test exception")

        generator = check_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "error", "message": "Test exception"}) == actual

    def test_check_trigger_serialization(self, check_trigger):
        """Asserts that the BigQueryCheckTrigger correctly serializes its arguments and classpath."""

        classpath, kwargs = check_trigger.serialize()
        assert classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryCheckTrigger"
        assert kwargs == {
            "conn_id": TEST_CONN_ID,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "job_id": TEST_JOB_ID,
            "dataset_id": TEST_DATASET_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "table_id": TEST_TABLE_ID,
            "location": None,
            "poll_interval": POLLING_PERIOD_SECONDS,
            "cancel_on_kill": True,
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    async def test_check_trigger_success_with_data(self, mock_job_output, mock_job_status, check_trigger):
        """
        Test the BigQueryCheckTrigger only fires once the query execution reaches a successful state.
        """
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}
        mock_job_output.return_value = {
            "kind": "bigquery#getQueryResultsResponse",
            "etag": "test_etag",
            "schema": {"fields": [{"name": "f0_", "type": "INTEGER", "mode": "NULLABLE"}]},
            "jobReference": {
                "projectId": "test_airflow-providers",
                "jobId": "test_jobid",
                "location": "US",
            },
            "totalRows": "1",
            "rows": [{"f": [{"v": "22"}]}],
            "totalBytesProcessed": "0",
            "jobComplete": True,
            "cacheHit": False,
        }

        generator = check_trigger.run()
        actual = await generator.asend(None)

        assert TriggerEvent({"status": "success", "message": "Job completed", "records": [22]}) == actual

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    async def test_check_trigger_success_without_data(self, mock_job_output, mock_job_status, check_trigger):
        """
        Tests that BigQueryCheckTrigger sends TriggerEvent when no rows are available in the query result.
        """
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}
        mock_job_output.return_value = {
            "kind": "bigquery#getQueryResultsResponse",
            "etag": "test_etag",
            "schema": {
                "fields": [
                    {"name": "value", "type": "INTEGER", "mode": "NULLABLE"},
                    {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "ds", "type": "DATE", "mode": "NULLABLE"},
                ]
            },
            "jobReference": {
                "projectId": "test_airflow-airflow-providers",
                "jobId": "test_jobid",
                "location": "US",
            },
            "totalRows": "0",
            "totalBytesProcessed": "0",
            "jobComplete": True,
            "cacheHit": False,
        }

        generator = check_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "success", "message": "Job completed", "records": None}) == actual


class TestBigQueryIntervalCheckTrigger:
    def test_interval_check_trigger_serialization(self, interval_check_trigger):
        """
        Asserts that the BigQueryIntervalCheckTrigger correctly serializes its arguments and classpath.
        """

        classpath, kwargs = interval_check_trigger.serialize()
        assert classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryIntervalCheckTrigger"
        assert kwargs == {
            "conn_id": TEST_CONN_ID,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "first_job_id": TEST_FIRST_JOB_ID,
            "second_job_id": TEST_SECOND_JOB_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "table": TEST_TABLE_ID,
            "location": None,
            "dataset_id": TEST_DATASET_ID,
            "table_id": TEST_TABLE_ID,
            "poll_interval": INTERVAL_CHECK_POLLING_PERIOD_SECONDS,
            "metrics_thresholds": TEST_METRIC_THRESHOLDS,
            "date_filter_column": TEST_DATE_FILTER_COLUMN,
            "days_back": TEST_DAYS_BACK,
            "ratio_formula": TEST_RATIO_FORMULA,
            "ignore_zero": TEST_IGNORE_ZERO,
        }

    def test_interval_check_trigger_round_trip(self, interval_check_trigger):
        """Assert explicit interval check parameters survive triggerer re-instantiation."""
        classpath, kwargs = interval_check_trigger.serialize()

        trigger_cls = import_string(classpath)
        reconstructed_trigger = trigger_cls(**kwargs)

        assert reconstructed_trigger.serialize() == (classpath, kwargs)
        assert reconstructed_trigger.dataset_id == TEST_DATASET_ID
        assert reconstructed_trigger.table_id == TEST_TABLE_ID
        assert reconstructed_trigger.poll_interval == INTERVAL_CHECK_POLLING_PERIOD_SECONDS

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_sync_hook")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.aget_records")
    async def test_interval_check_trigger_success(
        self, mock_aget_records, mock_get_job_output, mock_job_status, mock_sync_hook, interval_check_trigger
    ):
        """
        Tests the BigQueryIntervalCheckTrigger only fires once the query execution reaches a successful state.
        """
        mock_aget_records.return_value = []
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}
        mock_get_job_output.return_value = ["0"]

        generator = interval_check_trigger.run()
        actual = await generator.asend(None)
        assert actual == TriggerEvent({"status": "error", "message": "The second SQL query returned None"})

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.sync_to_async")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_sync_hook")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.interval_check")
    async def test_interval_check_trigger_success_non_default_universe(
        self,
        mock_interval_check,
        mock_job_status,
        mock_get_sync_hook,
        mock_sync_to_async,
        interval_check_trigger,
    ):
        TEST_LOCATION = "custom_private_loc"
        interval_check_trigger.location = TEST_LOCATION
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}

        mock_sync_hook = mock.MagicMock()
        mock_sync_hook.is_default_universe.return_value = False
        mock_get_sync_hook.return_value = mock_sync_hook

        mock_wrapper = mock.AsyncMock()
        mock_sync_to_async.return_value = mock_wrapper

        mock_row_1 = {"f0_": 100}
        mock_row_2 = {"f0_": 150}
        mock_wrapper.side_effect = [[mock_row_1], [mock_row_2]]

        generator = interval_check_trigger.run()
        actual_event = await generator.asend(None)

        mock_sync_to_async.assert_called_with(mock_sync_hook.get_query_results)

        expected_args_base = {
            "location": interval_check_trigger.location,
            "max_results": 1,
            "project_id": interval_check_trigger.project_id,
        }

        mock_wrapper.assert_any_call(**(expected_args_base | {"job_id": interval_check_trigger.first_job_id}))
        mock_wrapper.assert_any_call(
            **(expected_args_base | {"job_id": interval_check_trigger.second_job_id})
        )

        mock_interval_check.assert_called_once_with(
            [100],
            [150],
            interval_check_trigger.metrics_thresholds,
            interval_check_trigger.ignore_zero,
            interval_check_trigger.ratio_formula,
        )

        assert actual_event.payload == {
            "status": "success",
            "message": "Job completed",
            "first_row_data": [100],
            "second_row_data": [150],
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_interval_check_trigger_pending(self, mock_job_status, caplog, interval_check_trigger):
        """
        Tests that the BigQueryIntervalCheckTrigger do not fire while a query is still running.
        """
        mock_job_status.return_value = {"status": "pending", "message": "Job pending"}
        caplog.set_level(logging.INFO)

        task = asyncio.create_task(interval_check_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # TriggerEvent was not returned
        assert task.done() is False

        assert "Query is still running..." in caplog.text
        assert f"Sleeping for {INTERVAL_CHECK_POLLING_PERIOD_SECONDS} seconds." in caplog.text

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_interval_check_trigger_terminated(self, mock_job_status, interval_check_trigger):
        """Tests the BigQueryIntervalCheckTrigger fires the correct event in case of an error."""
        # Set the status to a value other than success or pending
        mock_job_status.return_value = {
            "status": "error",
            "message": "The conn_id `bq_default` isn't defined",
        }

        generator = interval_check_trigger.run()
        actual = await generator.asend(None)

        assert (
            TriggerEvent(
                {"status": "error", "message": "The conn_id `bq_default` isn't defined", "data": None}
            )
            == actual
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("first_status", "second_status"),
        [
            pytest.param("running", "success", id="first-running"),
            pytest.param("success", "running", id="second-running"),
            pytest.param("running", "running", id="both-running"),
        ],
    )
    @mock.patch("asyncio.sleep", new_callable=AsyncMock)
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.interval_check")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.aget_records")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_sync_hook")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_interval_check_trigger_keeps_polling_while_a_job_is_running(
        self,
        mock_job_status,
        mock_sync_hook,
        mock_get_job_output,
        mock_aget_records,
        mock_interval_check,
        mock_sleep,
        first_status,
        second_status,
        interval_check_trigger,
    ):
        """A job that is still running is polled again instead of failing the check (#73981)."""
        mock_job_status.side_effect = [
            {"status": first_status, "message": f"Job {first_status}"},
            {"status": second_status, "message": f"Job {second_status}"},
            {"status": "success", "message": "Job completed"},
            {"status": "success", "message": "Job completed"},
        ]
        mock_sync_hook.return_value.is_default_universe.return_value = True
        mock_aget_records.side_effect = lambda *_, **__: [[100]]

        actual = await interval_check_trigger.run().asend(None)

        assert actual == TriggerEvent(
            {
                "status": "success",
                "message": "Job completed",
                "first_row_data": [100],
                "second_row_data": [100],
            }
        )
        mock_sleep.assert_awaited_once_with(INTERVAL_CHECK_POLLING_PERIOD_SECONDS)
        mock_interval_check.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("first_response", "second_response", "expected_message"),
        [
            pytest.param(
                {"status": "error", "message": "first failed"},
                {"status": "success", "message": "Job completed"},
                "first failed",
                id="first-failed-second-succeeded",
            ),
            pytest.param(
                {"status": "success", "message": "Job completed"},
                {"status": "error", "message": "second failed"},
                "second failed",
                id="second-failed",
            ),
            pytest.param(
                {"status": "error", "message": "first failed"},
                {"status": "running", "message": "Job running"},
                "first failed",
                id="first-failed-second-still-running",
            ),
        ],
    )
    @mock.patch("asyncio.sleep", new_callable=AsyncMock)
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_interval_check_trigger_reports_the_failed_job(
        self,
        mock_job_status,
        mock_sleep,
        first_response,
        second_response,
        expected_message,
        interval_check_trigger,
    ):
        """The error event carries the message of the job that failed, without waiting for the other one."""
        mock_job_status.side_effect = [first_response, second_response]

        actual = await interval_check_trigger.run().asend(None)

        assert actual == TriggerEvent({"status": "error", "message": expected_message, "data": None})
        mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_interval_check_trigger_exception(self, mock_job_status, caplog, interval_check_trigger):
        """Tests that the BigQueryIntervalCheckTrigger fires the correct event in case of an error."""
        mock_job_status.side_effect = Exception("Test exception")
        caplog.set_level(logging.DEBUG)

        generator = interval_check_trigger.run()
        actual = await generator.asend(None)

        assert TriggerEvent({"status": "error", "message": "Test exception"}) == actual


class TestBigQueryValueCheckTrigger:
    def test_bigquery_value_check_op_trigger_serialization(self, value_check_trigger):
        """Asserts that the BigQueryValueCheckTrigger correctly serializes its arguments and classpath."""

        classpath, kwargs = value_check_trigger.serialize()

        assert classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryValueCheckTrigger"
        assert kwargs == {
            "conn_id": TEST_CONN_ID,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "pass_value": TEST_PASS_VALUE,
            "job_id": TEST_JOB_ID,
            "dataset_id": TEST_DATASET_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "location": None,
            "sql": TEST_SQL_QUERY,
            "table_id": TEST_TABLE_ID,
            "tolerance": TEST_TOLERANCE,
            "poll_interval": POLLING_PERIOD_SECONDS,
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.aget_records")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_value_check_op_trigger_success(
        self, mock_job_status, get_job_output, aget_records, value_check_trigger
    ):
        """
        Tests BigQueryValueCheckTrigger only fires once the query execution reaches a successful state.
        """
        mock_job_status.return_value = {"status": "success", "message": "Job completed"}
        get_job_output.return_value = {}
        aget_records.return_value = [[2], [4]]

        await value_check_trigger.run().__anext__()
        await asyncio.sleep(0.5)

        generator = value_check_trigger.run()
        actual = await generator.asend(None)
        assert actual == TriggerEvent({"status": "success", "message": "Job completed", "records": [4]})

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_value_check_op_trigger_pending(self, mock_job_status, caplog, value_check_trigger):
        """
        Tests BigQueryValueCheckTrigger only fires once the query execution reaches a successful state.
        """
        mock_job_status.return_value = {"status": "pending", "message": "Job pending"}
        caplog.set_level(logging.INFO)

        task = asyncio.create_task(value_check_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # TriggerEvent was returned
        assert task.done() is False

        assert "Query is still running..." in caplog.text

        assert f"Sleeping for {POLLING_PERIOD_SECONDS} seconds." in caplog.text

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("asyncio.sleep", new_callable=AsyncMock)
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.value_check")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.aget_records")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_output")
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_value_check_op_trigger_keeps_polling_while_job_is_running(
        self,
        mock_job_status,
        mock_get_job_output,
        mock_aget_records,
        mock_value_check,
        mock_sleep,
        value_check_trigger,
    ):
        """A job that is still running is polled again instead of failing the check (#73981)."""
        mock_job_status.side_effect = [
            {"status": "running", "message": "Job running"},
            {"status": "success", "message": "Job completed"},
        ]
        mock_aget_records.side_effect = lambda *_, **__: [[4]]

        actual = await value_check_trigger.run().asend(None)

        assert actual == TriggerEvent({"status": "success", "message": "Job completed", "records": [4]})
        mock_sleep.assert_awaited_once_with(POLLING_PERIOD_SECONDS)
        mock_value_check.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_value_check_op_trigger_fail(self, mock_job_status, value_check_trigger):
        """
        Tests BigQueryValueCheckTrigger only fires once the query execution reaches a successful state.
        """
        value_check_trigger.location = TEST_LOCATION
        mock_job_status.return_value = {"status": "error", "message": "dummy"}

        generator = value_check_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "error", "message": "dummy", "records": None}) == actual
        mock_job_status.assert_called_once_with(
            job_id=TEST_JOB_ID, project_id=TEST_GCP_PROJECT_ID, location=TEST_LOCATION
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.get_job_status")
    async def test_value_check_trigger_exception(self, mock_job_status):
        """Tests the BigQueryValueCheckTrigger does not fire if there is an exception."""
        mock_job_status.side_effect = Exception("Test exception")

        trigger = BigQueryValueCheckTrigger(
            conn_id=TEST_CONN_ID,
            sql=TEST_SQL_QUERY,
            pass_value=TEST_PASS_VALUE,
            tolerance=1,
            job_id=TEST_JOB_ID,
            project_id=TEST_GCP_PROJECT_ID,
        )
        generator = trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "error", "message": "Test exception"}) == actual


class TestBigQueryTableExistenceTrigger:
    def test_table_existence_trigger_serialization(self, table_existence_trigger):
        """
        Asserts that the BigQueryTableExistenceTrigger correctly serializes its arguments and classpath.
        """

        classpath, kwargs = table_existence_trigger.serialize()
        assert classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryTableExistenceTrigger"
        assert kwargs == {
            "dataset_id": TEST_DATASET_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "table_id": TEST_TABLE_ID,
            "gcp_conn_id": TEST_GCP_CONN_ID,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "poll_interval": POLLING_PERIOD_SECONDS,
            "hook_params": TEST_HOOK_PARAMS,
        }

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.google.cloud.triggers.bigquery.BigQueryTableExistenceTrigger._table_exists"
    )
    async def test_big_query_table_existence_trigger_success(
        self, mock_table_exists, table_existence_trigger
    ):
        """Tests success case BigQueryTableExistenceTrigger"""
        mock_table_exists.return_value = True

        generator = table_existence_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "success", "message": "success"}) == actual

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.google.cloud.triggers.bigquery.BigQueryTableExistenceTrigger._table_exists"
    )
    async def test_table_existence_trigger_pending(self, mock_table_exists, table_existence_trigger):
        """Test that BigQueryTableExistenceTrigger is in loop till the table exist."""
        mock_table_exists.return_value = False

        task = asyncio.create_task(table_existence_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # TriggerEvent was not returned
        assert task.done() is False
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.google.cloud.triggers.bigquery.BigQueryTableExistenceTrigger._table_exists"
    )
    async def test_table_existence_trigger_exception(self, mock_table_exists, table_existence_trigger):
        """Test BigQueryTableExistenceTrigger throws exception if any error."""
        mock_table_exists.side_effect = AsyncMock(side_effect=Exception("Test exception"))

        generator = table_existence_trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "error", "message": "Test exception"}) == actual

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryTableAsyncHook.get_table_client")
    async def test_table_exists(self, mock_get_table_client, table_existence_trigger):
        """Test BigQueryTableExistenceTrigger._table_exists async function with mocked value
        and mocked return value"""
        hook = BigQueryTableAsyncHook()
        mock_get_table_client.return_value = AsyncMock(Table)

        res = await table_existence_trigger._table_exists(
            hook, TEST_DATASET_ID, TEST_TABLE_ID, TEST_GCP_PROJECT_ID
        )
        assert res is True

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryTableAsyncHook.get_table_client")
    async def test_table_exists_exception(self, mock_get_table_client, table_existence_trigger):
        """Test BigQueryTableExistenceTrigger._table_exists async function with exception and return False"""
        hook = BigQueryTableAsyncHook()
        mock_get_table_client.side_effect = ClientResponseError(
            history=(),
            request_info=RequestInfo(
                headers=CIMultiDict(),
                real_url=URL("https://example.com"),
                method="GET",
                url=URL("https://example.com"),
            ),
            status=404,
            message="Not Found",
        )

        res = await table_existence_trigger._table_exists(
            hook, TEST_DATASET_ID, TEST_TABLE_ID, TEST_GCP_PROJECT_ID
        )
        expected_response = False
        assert res == expected_response

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryTableAsyncHook.get_table_client")
    async def test_table_exists_raise_exception(self, mock_get_table_client, table_existence_trigger):
        """Test BigQueryTableExistenceTrigger._table_exists async function with raise exception"""
        hook = BigQueryTableAsyncHook()
        mock_get_table_client.side_effect = ClientResponseError(
            history=(),
            request_info=RequestInfo(
                headers=CIMultiDict(),
                real_url=URL("https://example.com"),
                method="GET",
                url=URL("https://example.com"),
            ),
            status=400,
            message="Not Found",
        )

        with pytest.raises(ClientResponseError):
            await table_existence_trigger._table_exists(
                hook, TEST_DATASET_ID, TEST_TABLE_ID, TEST_GCP_PROJECT_ID
            )


class TestBigQueryTablePartitionExistenceTrigger:
    def test_serialization_successfully(self):
        """
        Asserts that the BigQueryTablePartitionExistenceTrigger correctly serializes its arguments
        and classpath.
        """

        trigger = BigQueryTablePartitionExistenceTrigger(
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            project_id=TEST_GCP_PROJECT_ID,
            partition_id=TEST_PARTITION_ID,
            poll_interval=POLLING_PERIOD_SECONDS,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            hook_params={},
        )

        classpath, kwargs = trigger.serialize()
        assert (
            classpath
            == "airflow.providers.google.cloud.triggers.bigquery.BigQueryTablePartitionExistenceTrigger"
        )
        assert kwargs == {
            "dataset_id": TEST_DATASET_ID,
            "project_id": TEST_GCP_PROJECT_ID,
            "table_id": TEST_TABLE_ID,
            "partition_id": TEST_PARTITION_ID,
            "gcp_conn_id": TEST_GCP_CONN_ID,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "poll_interval": POLLING_PERIOD_SECONDS,
            "hook_params": TEST_HOOK_PARAMS,
        }


@pytest.fixture
def streaming_buffer_trigger():
    return BigQueryStreamingBufferEmptyTrigger(
        project_id=TEST_GCP_PROJECT_ID,
        dataset_id=TEST_DATASET_ID,
        table_id=TEST_TABLE_ID,
        gcp_conn_id=TEST_GCP_CONN_ID,
        poll_interval=POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
    )


def _make_client_response_error(status: int, message: str = "Not Found") -> ClientResponseError:
    return ClientResponseError(
        history=(),
        request_info=RequestInfo(
            headers=CIMultiDictProxy(CIMultiDict()),
            real_url=URL("https://example.com"),
            method="GET",
            url=URL("https://example.com"),
        ),
        status=status,
        message=message,
    )


_TRIGGER_PATH = "airflow.providers.google.cloud.triggers.bigquery.BigQueryStreamingBufferEmptyTrigger"


class TestBigQueryStreamingBufferEmptyTrigger:
    def test_serialization(self, streaming_buffer_trigger):
        classpath, kwargs = streaming_buffer_trigger.serialize()
        assert classpath == _TRIGGER_PATH
        assert kwargs == {
            "project_id": TEST_GCP_PROJECT_ID,
            "dataset_id": TEST_DATASET_ID,
            "table_id": TEST_TABLE_ID,
            "gcp_conn_id": TEST_GCP_CONN_ID,
            "poll_interval": POLLING_PERIOD_SECONDS,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
            "empty_confirmations": 2,
        }

    def test_init_rejects_non_positive_empty_confirmations(self):
        with pytest.raises(ValueError, match="empty_confirmations must be at least 1"):
            BigQueryStreamingBufferEmptyTrigger(
                project_id=TEST_GCP_PROJECT_ID,
                dataset_id=TEST_DATASET_ID,
                table_id=TEST_TABLE_ID,
                gcp_conn_id=TEST_GCP_CONN_ID,
                empty_confirmations=0,
            )

    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.BigQueryTableAsyncHook")
    def test_async_hook_receives_impersonation_chain(self, mock_hook_cls, streaming_buffer_trigger):
        streaming_buffer_trigger._get_async_hook()
        mock_hook_cls.assert_called_once_with(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )

    @pytest.mark.asyncio
    @mock.patch(f"{_TRIGGER_PATH}._is_streaming_buffer_empty")
    @mock.patch(f"{_TRIGGER_PATH}._get_async_hook")
    async def test_run_yields_success_when_buffer_empty(self, _mock_hook, mock_is_empty):
        trigger = BigQueryStreamingBufferEmptyTrigger(
            project_id=TEST_GCP_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            poll_interval=POLLING_PERIOD_SECONDS,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            empty_confirmations=1,
        )
        mock_is_empty.return_value = True
        actual = await trigger.run().asend(None)

        table_uri = f"{TEST_GCP_PROJECT_ID}:{TEST_DATASET_ID}.{TEST_TABLE_ID}"
        assert actual == TriggerEvent(
            {"status": "success", "message": f"Streaming buffer is empty for table: {table_uri}"}
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("empty_confirmations", "side_effect", "expected_polls"),
        [
            pytest.param(2, [True, True], 2, id="default"),
            pytest.param(3, [True, True, True], 3, id="three_confirmations"),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.asyncio.sleep", new_callable=AsyncMock)
    @mock.patch(f"{_TRIGGER_PATH}._is_streaming_buffer_empty")
    @mock.patch(f"{_TRIGGER_PATH}._get_async_hook")
    async def test_run_waits_for_consecutive_empty_confirmations(
        self,
        _mock_hook,
        mock_is_empty,
        mock_sleep,
        empty_confirmations,
        side_effect,
        expected_polls,
    ):
        # A single empty reading must not yield success; success only after
        # ``empty_confirmations`` consecutive empty polls.
        mock_is_empty.side_effect = side_effect

        trigger = BigQueryStreamingBufferEmptyTrigger(
            project_id=TEST_GCP_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            empty_confirmations=empty_confirmations,
        )

        actual = await trigger.run().asend(None)

        assert mock_is_empty.await_count == expected_polls

        table_uri = f"{TEST_GCP_PROJECT_ID}:{TEST_DATASET_ID}.{TEST_TABLE_ID}"
        assert actual == TriggerEvent(
            {"status": "success", "message": f"Streaming buffer is empty for table: {table_uri}"}
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.asyncio.sleep", new_callable=AsyncMock)
    @mock.patch(f"{_TRIGGER_PATH}._is_streaming_buffer_empty")
    @mock.patch(f"{_TRIGGER_PATH}._get_async_hook")
    async def test_run_resets_confirmations_when_buffer_reappears(
        self, _mock_hook, mock_is_empty, mock_sleep, streaming_buffer_trigger
    ):
        # empty, then non-empty (resets), then two consecutive empties -> success.
        mock_is_empty.side_effect = [True, False, True, True]
        actual = await streaming_buffer_trigger.run().asend(None)

        assert mock_is_empty.await_count == 4
        table_uri = f"{TEST_GCP_PROJECT_ID}:{TEST_DATASET_ID}.{TEST_TABLE_ID}"
        assert actual == TriggerEvent(
            {"status": "success", "message": f"Streaming buffer is empty for table: {table_uri}"}
        )

    @pytest.mark.asyncio
    @mock.patch(f"{_TRIGGER_PATH}._is_streaming_buffer_empty")
    @mock.patch(f"{_TRIGGER_PATH}._get_async_hook")
    async def test_run_keeps_polling_while_buffer_not_empty(
        self, _mock_hook, mock_is_empty, streaming_buffer_trigger
    ):
        mock_is_empty.return_value = False
        task = asyncio.create_task(streaming_buffer_trigger.run().__anext__())
        try:
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(task), timeout=0.2)
            assert not task.done()
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    @pytest.mark.asyncio
    @mock.patch(f"{_TRIGGER_PATH}._is_streaming_buffer_empty")
    @mock.patch(f"{_TRIGGER_PATH}._get_async_hook")
    async def test_run_yields_error_when_table_not_found(
        self, _mock_hook, mock_is_empty, streaming_buffer_trigger
    ):
        message = f"Table {TEST_GCP_PROJECT_ID}.{TEST_DATASET_ID}.{TEST_TABLE_ID} not found"
        mock_is_empty.side_effect = ValueError(message)

        actual = await streaming_buffer_trigger.run().asend(None)

        assert actual == TriggerEvent({"status": "error", "message": message})

    @pytest.mark.asyncio
    @mock.patch(f"{_TRIGGER_PATH}._is_streaming_buffer_empty")
    @mock.patch(f"{_TRIGGER_PATH}._get_async_hook")
    async def test_run_yields_error_on_unexpected_exception(
        self, _mock_hook, mock_is_empty, streaming_buffer_trigger
    ):
        mock_is_empty.side_effect = Exception("API failure")

        actual = await streaming_buffer_trigger.run().asend(None)

        assert actual == TriggerEvent({"status": "error", "message": "API failure"})

    @pytest.mark.asyncio
    async def test_is_streaming_buffer_empty_true_when_key_absent(self, streaming_buffer_trigger):
        mock_hook = mock.MagicMock(spec=BigQueryTableAsyncHook)
        mock_client = mock.MagicMock()
        mock_client.get = AsyncMock(return_value={"id": "some-table"})
        mock_hook.get_table_client = AsyncMock(return_value=mock_client)

        async with ClientSession() as session:
            result = await streaming_buffer_trigger._is_streaming_buffer_empty(
                hook=mock_hook,
                session=session,
                project_id=TEST_GCP_PROJECT_ID,
                dataset_id=TEST_DATASET_ID,
                table_id=TEST_TABLE_ID,
            )

        assert result is True
        mock_hook.get_table_client.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_is_streaming_buffer_empty_false_when_key_present(self, streaming_buffer_trigger):
        mock_hook = mock.MagicMock(spec=BigQueryTableAsyncHook)
        mock_client = mock.MagicMock()
        mock_client.get = AsyncMock(
            return_value={"streamingBuffer": {"estimatedRows": "10"}, "id": "some-table"}
        )
        mock_hook.get_table_client = AsyncMock(return_value=mock_client)

        async with ClientSession() as session:
            result = await streaming_buffer_trigger._is_streaming_buffer_empty(
                hook=mock_hook,
                session=session,
                project_id=TEST_GCP_PROJECT_ID,
                dataset_id=TEST_DATASET_ID,
                table_id=TEST_TABLE_ID,
            )

        assert result is False

    @pytest.mark.asyncio
    async def test_is_streaming_buffer_empty_raises_value_error_on_404(self, streaming_buffer_trigger):
        mock_hook = mock.MagicMock(spec=BigQueryTableAsyncHook)
        mock_hook.get_table_client = AsyncMock(side_effect=_make_client_response_error(404))

        async with ClientSession() as session:
            with pytest.raises(ValueError, match="not found"):
                await streaming_buffer_trigger._is_streaming_buffer_empty(
                    hook=mock_hook,
                    session=session,
                    project_id=TEST_GCP_PROJECT_ID,
                    dataset_id=TEST_DATASET_ID,
                    table_id=TEST_TABLE_ID,
                )

    @pytest.mark.asyncio
    async def test_is_streaming_buffer_empty_propagates_other_client_errors(self, streaming_buffer_trigger):
        mock_hook = mock.MagicMock(spec=BigQueryTableAsyncHook)
        mock_hook.get_table_client = AsyncMock(side_effect=_make_client_response_error(500, "Server Error"))

        async with ClientSession() as session:
            with pytest.raises(ClientResponseError):
                await streaming_buffer_trigger._is_streaming_buffer_empty(
                    hook=mock_hook,
                    session=session,
                    project_id=TEST_GCP_PROJECT_ID,
                    dataset_id=TEST_DATASET_ID,
                    table_id=TEST_TABLE_ID,
                )


def _make_ready_trigger():
    return BigQueryTablePartitionReadyTrigger(
        project_id=TEST_GCP_PROJECT_ID,
        dataset_id=TEST_DATASET_ID,
        table_id=TEST_TABLE_ID,
        partition_id=TEST_PARTITION_ID,
        settle_period_seconds=600.0,
        gcp_conn_id=TEST_GCP_CONN_ID,
        poll_interval=POLLING_PERIOD_SECONDS,
        impersonation_chain=TEST_IMPERSONATION_CHAIN,
    )


class TestBigQueryTablePartitionReadyTrigger:
    def test_serialization(self):
        classpath, kwargs = _make_ready_trigger().serialize()

        assert (
            classpath == "airflow.providers.google.cloud.triggers.bigquery.BigQueryTablePartitionReadyTrigger"
        )
        assert kwargs == {
            "project_id": TEST_GCP_PROJECT_ID,
            "dataset_id": TEST_DATASET_ID,
            "table_id": TEST_TABLE_ID,
            "partition_id": TEST_PARTITION_ID,
            "settle_period_seconds": 600.0,
            "gcp_conn_id": TEST_GCP_CONN_ID,
            "poll_interval": POLLING_PERIOD_SECONDS,
            "impersonation_chain": TEST_IMPERSONATION_CHAIN,
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.bigquery.asyncio.sleep", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.is_partition_ready", autospec=True
    )
    async def test_run_waits_until_ready(self, mock_is_ready, mock_sleep):
        mock_is_ready.side_effect = [False, True]

        events = [event async for event in _make_ready_trigger().run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "success",
                    "message": f"Partition {TEST_PARTITION_ID} of {TEST_TABLE_ID} is ready",
                }
            )
        ]
        mock_sleep.assert_called_once_with(POLLING_PERIOD_SECONDS)
        mock_is_ready.assert_called_with(
            mock.ANY,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            project_id=TEST_GCP_PROJECT_ID,
            settle_period_seconds=600.0,
        )

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.google.cloud.hooks.bigquery.BigQueryAsyncHook.is_partition_ready", autospec=True
    )
    async def test_run_raises_errors(self, mock_is_ready):
        mock_is_ready.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            await _make_ready_trigger().run().__anext__()

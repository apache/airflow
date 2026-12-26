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

from unittest import mock

import httplib2
import pytest
from googleapiclient.errors import HttpError

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.google.cloud.hooks.dataflow import (
    DEFAULT_DATAFLOW_LOCATION,
    DataflowJobStatus,
)
from airflow.providers.google.cloud.operators.dataflow import (
    DataflowCreatePipelineOperator,
    DataflowDeletePipelineOperator,
    DataflowRunPipelineOperator,
    DataflowStartFlexTemplateOperator,
    DataflowStartYamlJobOperator,
    DataflowStopJobOperator,
    DataflowTemplatedJobStartOperator,
)
from airflow.version import version

from tests_common.test_utils.task_state import get_non_reserved_task_state_writes
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

TASK_ID = "test-dataflow-operator"
JOB_ID = "test-dataflow-pipeline-id"
JOB_NAME = "test-dataflow-pipeline-name"
TEMPLATE = "gs://dataflow-templates/wordcount/template_file"
PARAMETERS = {
    "inputFile": "gs://dataflow-samples/shakespeare/kinglear.txt",
    "output": "gs://test/output/my_output",
}
PY_FILE = "gs://my-bucket/my-object.py"
PY_INTERPRETER = "python3"
JAR_FILE = "gs://my-bucket/example/test.jar"
LOCAL_JAR_FILE = "/mnt/dev/example/test.jar"
JOB_CLASS = "com.test.NotMain"
PY_OPTIONS = ["-m"]
DEFAULT_OPTIONS_PYTHON = DEFAULT_OPTIONS_JAVA = {
    "project": "test",
    "stagingLocation": "gs://test/staging",
}
DEFAULT_OPTIONS_TEMPLATE = {
    "project": "test",
    "stagingLocation": "gs://test/staging",
    "tempLocation": "gs://test/temp",
    "zone": "us-central1-f",
}
ADDITIONAL_OPTIONS = {"output": "gs://test/output", "labels": {"foo": "bar"}}
TEST_VERSION = f"v{version.replace('.', '-').replace('+', '-')}"
EXPECTED_ADDITIONAL_OPTIONS = {
    "output": "gs://test/output",
    "labels": {"foo": "bar", "airflow-version": TEST_VERSION},
}
POLL_SLEEP = 30
GCS_HOOK_STRING = "airflow.providers.google.cloud.operators.dataflow.{}"
TEST_FLEX_PARAMETERS = {
    "containerSpecGcsPath": "gs://test-bucket/test-file",
    "jobName": "test-job-name",
    "parameters": {
        "inputSubscription": "test-subscription",
        "outputTable": "test-project:test-dataset.streaming_beam_sql",
    },
}
TEST_LOCATION = "custom-location"
TEST_REGION = "custom-region"
TEST_PROJECT = "test-project"
TEST_SQL_JOB_NAME = "test-sql-job-name"
TEST_DATASET = "test-dataset"
TEST_SQL_OPTIONS = {
    "bigquery-project": TEST_PROJECT,
    "bigquery-dataset": TEST_DATASET,
    "bigquery-table": "beam_output",
    "bigquery-write-disposition": "write-truncate",
}
TEST_SQL_QUERY = """
SELECT
    sales_region as sales_region,
    count(state_id) as count_state
FROM
    bigquery.table.test-project.beam_samples.beam_table
GROUP BY sales_region;
"""
TEST_SQL_JOB = {"id": "test-job-id"}
GCP_CONN_ID = "test_gcp_conn_id"
IMPERSONATION_CHAIN = ["impersonate", "this"]
CANCEL_TIMEOUT = 10 * 420
DATAFLOW_PATH = "airflow.providers.google.cloud.operators.dataflow"

TEST_PIPELINE_NAME = "test_data_pipeline_name"
TEST_PIPELINE_BODY = {
    "name": f"projects/test-datapipeline-operators/locations/test-location/pipelines/{TEST_PIPELINE_NAME}",
    "type": "PIPELINE_TYPE_BATCH",
    "workload": {
        "dataflowFlexTemplateRequest": {
            "launchParameter": {
                "containerSpecGcsPath": "gs://dataflow-templates-us-central1/latest/Word_Count_metadata",
                "jobName": "test-job",
                "environment": {"tempLocation": "test-temp-location"},
                "parameters": {
                    "inputFile": "gs://dataflow-samples/shakespeare/kinglear.txt",
                    "output": "gs://test/output/my_output",
                },
            },
            "projectId": f"{TEST_PROJECT}",
            "location": f"{TEST_LOCATION}",
        }
    },
}
CONFLICTING_DEFERRABLE_WAIT_UNTIL_FINISHED = "Conflict between deferrable and wait_until_finished parameters because it makes operator as blocking when it requires to be deferred. It should be True as deferrable parameter or True as wait_until_finished."


def _build_flex_template_context(operator, task_store):
    # Airflow 2.x BaseGoogleLink.persist reads context["task"].
    return {
        "ti": mock.MagicMock(spec_set=["stats_tags", "xcom_push"], stats_tags={}),
        "task_instance": mock.MagicMock(spec_set=["xcom_push"]),
        "task": operator,
        "task_state_store": task_store,
    }


TEMPLATED_DONE_JOB = {"id": JOB_ID, "name": "job", "currentState": DataflowJobStatus.JOB_STATE_DONE}


class TestDataflowTemplatedJobStartOperator:
    @pytest.fixture
    def sync_operator(self):
        return DataflowTemplatedJobStartOperator(
            project_id=TEST_PROJECT,
            task_id=TASK_ID,
            template=TEMPLATE,
            job_name=JOB_NAME,
            parameters=PARAMETERS,
            options=DEFAULT_OPTIONS_TEMPLATE,
            dataflow_default_options={"EXTRA_OPTION": "TEST_A"},
            poll_sleep=POLL_SLEEP,
            location=TEST_LOCATION,
            environment={"maxWorkers": 2},
        )

    @pytest.fixture
    def deferrable_operator(self):
        return DataflowTemplatedJobStartOperator(
            project_id=TEST_PROJECT,
            task_id=TASK_ID,
            template=TEMPLATE,
            job_name=JOB_NAME,
            parameters=PARAMETERS,
            options=DEFAULT_OPTIONS_TEMPLATE,
            dataflow_default_options={"EXTRA_OPTION": "TEST_A"},
            poll_sleep=POLL_SLEEP,
            location=TEST_LOCATION,
            environment={"maxWorkers": 2},
            deferrable=True,
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            cancel_timeout=CANCEL_TIMEOUT,
        )

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_execute(self, hook_mock, sync_operator):
        hook = hook_mock.return_value
        hook.launch_job_with_template.return_value = TEMPLATED_DONE_JOB
        hook.get_job.return_value = TEMPLATED_DONE_JOB
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set", "delete"])
        task_store.get.return_value = None

        result = sync_operator.execute(_build_flex_template_context(sync_operator, task_store))

        assert result == JOB_ID
        expected_options = {
            "project": "test",
            "stagingLocation": "gs://test/staging",
            "tempLocation": "gs://test/temp",
            "zone": "us-central1-f",
            "EXTRA_OPTION": "TEST_A",
        }
        hook.launch_job_with_template.assert_called_once_with(
            job_name=JOB_NAME,
            variables=expected_options,
            parameters=PARAMETERS,
            dataflow_template=TEMPLATE,
            project_id=TEST_PROJECT,
            append_job_name=True,
            location=TEST_LOCATION,
            environment={"maxWorkers": 2},
        )
        hook.wait_for_done.assert_called_once_with(
            job_name="", location=TEST_LOCATION, project_id=TEST_PROJECT, job_id=JOB_ID
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @pytest.mark.parametrize(
        ("stored_state", "launches", "waits"),
        [
            pytest.param(DataflowJobStatus.JOB_STATE_RUNNING, 0, 1, id="reconnect"),
            pytest.param(DataflowJobStatus.JOB_STATE_STOPPED, 0, 1, id="reconnect_not_started"),
            pytest.param(DataflowJobStatus.JOB_STATE_DONE, 0, 0, id="already_done"),
            pytest.param(DataflowJobStatus.JOB_STATE_FAILED, 1, 1, id="start_over_failed"),
            pytest.param(DataflowJobStatus.JOB_STATE_CANCELLED, 1, 1, id="start_over_cancelled"),
            pytest.param("not_found", 1, 1, id="start_over_not_found"),
        ],
    )
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_durable_retry(self, mock_hook, sync_operator, stored_state, launches, waits):
        hook = mock_hook.return_value
        stored_job = {"id": JOB_ID, "name": "job", "currentState": stored_state}
        new_job = {"id": "new-job-id", "name": "job", "currentState": DataflowJobStatus.JOB_STATE_DONE}
        if stored_state == "not_found":
            hook.get_job.side_effect = [HttpError(httplib2.Response({"status": 404}), b""), new_job]
        else:
            # The first read is the retry's status check; after wait_for_done the stored job is finished.
            stored_reads = iter([stored_job])
            done_job = {**stored_job, "currentState": DataflowJobStatus.JOB_STATE_DONE}
            hook.get_job.side_effect = lambda job_id, **_: (
                next(stored_reads, done_job) if job_id == JOB_ID else new_job
            )
        hook.launch_job_with_template.return_value = new_job
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = JOB_ID
        context = _build_flex_template_context(sync_operator, task_store)

        result = sync_operator.execute(context)

        assert hook.launch_job_with_template.call_count == launches
        assert hook.wait_for_done.call_count == waits
        expected_id = "new-job-id" if launches else JOB_ID
        assert result == expected_id
        context["task_instance"].xcom_push.assert_called_once_with(key="job_id", value=expected_id)
        expected_writes = [mock.call("dataflow_job_id", "new-job-id")] if launches else []
        assert get_non_reserved_task_state_writes(task_store) == expected_writes

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_not_durable_launches_new_job_despite_stored_id(self, mock_hook):
        hook = mock_hook.return_value
        new_job = {"id": "new-job-id", "name": "job", "currentState": DataflowJobStatus.JOB_STATE_DONE}
        hook.launch_job_with_template.return_value = new_job
        hook.get_job.return_value = new_job
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = JOB_ID
        operator = DataflowTemplatedJobStartOperator(
            task_id=TASK_ID,
            template=TEMPLATE,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            durable=False,
        )

        result = operator.execute(_build_flex_template_context(operator, task_store))

        assert result == "new-job-id"
        hook.launch_job_with_template.assert_called_once()
        task_store.get.assert_not_called()

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @pytest.mark.parametrize(
        ("final_state", "forgets_id"),
        [
            pytest.param(DataflowJobStatus.JOB_STATE_RUNNING, True, id="still_running"),
            pytest.param(DataflowJobStatus.JOB_STATE_DONE, False, id="done"),
        ],
    )
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_forgets_job_id_when_job_outlives_task(self, mock_hook, sync_operator, final_state, forgets_id):
        hook = mock_hook.return_value
        job = {"id": JOB_ID, "name": "job", "currentState": final_state}
        hook.launch_job_with_template.return_value = job
        hook.get_job.return_value = job
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set", "delete"])
        task_store.get.return_value = None

        sync_operator.execute(_build_flex_template_context(sync_operator, task_store))

        assert task_store.delete.call_args_list == ([mock.call("dataflow_job_id")] if forgets_id else [])

    @mock.patch(f"{DATAFLOW_PATH}.DataflowTemplatedJobStartOperator.defer")
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook")
    def test_execute_with_deferrable_mode(self, mock_hook, mock_defer_method, deferrable_operator):
        deferrable_operator.execute(mock.MagicMock())
        expected_variables = {
            "project": "test",
            "stagingLocation": "gs://test/staging",
            "tempLocation": "gs://test/temp",
            "zone": "us-central1-f",
            "EXTRA_OPTION": "TEST_A",
        }
        mock_hook.return_value.launch_job_with_template.assert_called_once_with(
            job_name=JOB_NAME,
            variables=expected_variables,
            parameters=PARAMETERS,
            dataflow_template=TEMPLATE,
            project_id=TEST_PROJECT,
            append_job_name=True,
            location=TEST_LOCATION,
            environment={"maxWorkers": 2},
        )
        mock_defer_method.assert_called_once()

    @mock.patch(f"{DATAFLOW_PATH}.DataflowTemplatedJobStartOperator.defer", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_deferrable_threads_cancel_on_kill_false_into_trigger(self, mock_hook, mock_defer_method):
        """cancel_on_kill=False reaches the trigger, so a deferred kill leaves the job running."""
        operator = DataflowTemplatedJobStartOperator(
            project_id=TEST_PROJECT,
            task_id=TASK_ID,
            template=TEMPLATE,
            job_name=JOB_NAME,
            location=TEST_LOCATION,
            deferrable=True,
            cancel_on_kill=False,
        )
        operator.execute(mock.MagicMock(spec=dict))

        assert mock_defer_method.call_args.kwargs["trigger"].cancel_on_kill is False

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_on_kill_respects_cancel_on_kill_false(self, mock_hook, sync_operator):
        sync_operator.cancel_on_kill = False
        sync_operator.job = {"id": "test-job", "projectId": TEST_PROJECT, "location": TEST_LOCATION}

        sync_operator.on_kill()

        mock_hook.return_value.cancel_job.assert_not_called()

    def test_validation_deferrable_params_raises_error(self):
        init_kwargs = {
            "project_id": TEST_PROJECT,
            "task_id": TASK_ID,
            "template": TEMPLATE,
            "job_name": JOB_NAME,
            "parameters": PARAMETERS,
            "options": DEFAULT_OPTIONS_TEMPLATE,
            "dataflow_default_options": {"EXTRA_OPTION": "TEST_A"},
            "poll_sleep": POLL_SLEEP,
            "location": TEST_LOCATION,
            "environment": {"maxWorkers": 2},
            "wait_until_finished": True,
            "deferrable": True,
            "gcp_conn_id": GCP_CONN_ID,
            "impersonation_chain": IMPERSONATION_CHAIN,
            "cancel_timeout": CANCEL_TIMEOUT,
        }
        with pytest.raises(ValueError, match=CONFLICTING_DEFERRABLE_WAIT_UNTIL_FINISHED):
            DataflowTemplatedJobStartOperator(**init_kwargs)

    @pytest.mark.db_test
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook.wait_for_done", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook.get_job", autospec=True, return_value=TEMPLATED_DONE_JOB)
    @mock.patch(
        f"{DATAFLOW_PATH}.DataflowHook.launch_job_with_template",
        autospec=True,
        return_value=TEMPLATED_DONE_JOB,
    )
    def test_start_with_custom_region(self, dataflow_mock, get_job_mock, wait_for_done_mock):
        init_kwargs = {
            "task_id": TASK_ID,
            "template": TEMPLATE,
            "dataflow_default_options": {
                "region": TEST_REGION,
            },
            "poll_sleep": POLL_SLEEP,
            "wait_until_finished": True,
            "cancel_timeout": CANCEL_TIMEOUT,
        }
        operator = DataflowTemplatedJobStartOperator(**init_kwargs)
        operator.execute(_build_flex_template_context(operator, None))
        assert dataflow_mock.called
        _, kwargs = dataflow_mock.call_args_list[0]
        assert kwargs["variables"]["region"] == TEST_REGION
        assert kwargs["location"] == DEFAULT_DATAFLOW_LOCATION

    @pytest.mark.db_test
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook.wait_for_done", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook.get_job", autospec=True, return_value=TEMPLATED_DONE_JOB)
    @mock.patch(
        f"{DATAFLOW_PATH}.DataflowHook.launch_job_with_template",
        autospec=True,
        return_value=TEMPLATED_DONE_JOB,
    )
    def test_start_with_location(self, dataflow_mock, get_job_mock, wait_for_done_mock):
        init_kwargs = {
            "task_id": TASK_ID,
            "template": TEMPLATE,
            "location": TEST_LOCATION,
            "poll_sleep": POLL_SLEEP,
            "wait_until_finished": True,
            "cancel_timeout": CANCEL_TIMEOUT,
        }
        operator = DataflowTemplatedJobStartOperator(**init_kwargs)
        operator.execute(_build_flex_template_context(operator, None))
        assert dataflow_mock.called
        _, kwargs = dataflow_mock.call_args_list[0]
        assert not kwargs["variables"]
        assert kwargs["location"] == TEST_LOCATION


class TestDataflowStartFlexTemplateOperator:
    @pytest.fixture
    def sync_operator(self):
        return DataflowStartFlexTemplateOperator(
            task_id="start_flex_template_streaming_beam_sql",
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            do_xcom_push=True,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_DONE,
        )

    @pytest.fixture
    def deferrable_operator(self):
        return DataflowStartFlexTemplateOperator(
            task_id="start_flex_template_streaming_beam_sql",
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            do_xcom_push=True,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            deferrable=True,
        )

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook")
    def test_execute(self, mock_dataflow, sync_operator):
        job = {"id": JOB_ID, "name": "job", "currentState": DataflowJobStatus.JOB_STATE_DONE}
        mock_dataflow.return_value.launch_job_with_flex_template.return_value = job
        mock_dataflow.return_value.get_job.return_value = job
        mock_dataflow.return_value.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set", "delete"])
        task_store.get.return_value = None

        sync_operator.execute(_build_flex_template_context(sync_operator, task_store))
        mock_dataflow.assert_called_once_with(
            gcp_conn_id="google_cloud_default",
            drain_pipeline=False,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_DONE,
            cancel_timeout=600,
            wait_until_finished=None,
            impersonation_chain=None,
            poll_sleep=10,
        )
        mock_dataflow.return_value.launch_job_with_flex_template.assert_called_once_with(
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            location=TEST_LOCATION,
            project_id=TEST_PROJECT,
        )
        mock_dataflow.return_value.wait_for_done.assert_called_once_with(
            job_name="", location=TEST_LOCATION, project_id=TEST_PROJECT, job_id=JOB_ID
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @pytest.mark.parametrize(
        ("stored_state", "launches", "waits"),
        [
            pytest.param(DataflowJobStatus.JOB_STATE_RUNNING, 0, 1, id="reconnect"),
            pytest.param(DataflowJobStatus.JOB_STATE_STOPPED, 0, 1, id="reconnect_not_started"),
            pytest.param(DataflowJobStatus.JOB_STATE_DONE, 0, 0, id="already_done"),
            pytest.param(DataflowJobStatus.JOB_STATE_FAILED, 1, 1, id="start_over_failed"),
            pytest.param(DataflowJobStatus.JOB_STATE_DRAINED, 1, 1, id="start_over_drained"),
            pytest.param("not_found", 1, 1, id="start_over_not_found"),
        ],
    )
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_durable_retry(self, mock_hook, sync_operator, stored_state, launches, waits):
        hook = mock_hook.return_value
        stored_job = {"id": JOB_ID, "name": "job", "currentState": stored_state}
        new_job = {"id": "new-job-id", "name": "job", "currentState": DataflowJobStatus.JOB_STATE_DONE}
        if stored_state == "not_found":
            hook.get_job.side_effect = [HttpError(httplib2.Response({"status": 404}), b""), new_job]
        else:
            # The first read is the retry's status check; after wait_for_done the stored job is finished.
            stored_reads = iter([stored_job])
            done_job = {**stored_job, "currentState": DataflowJobStatus.JOB_STATE_DONE}
            hook.get_job.side_effect = lambda job_id, **_: (
                next(stored_reads, done_job) if job_id == JOB_ID else new_job
            )
        hook.launch_job_with_flex_template.return_value = new_job
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = JOB_ID
        context = _build_flex_template_context(sync_operator, task_store)

        result = sync_operator.execute(context)

        assert hook.launch_job_with_flex_template.call_count == launches
        assert hook.wait_for_done.call_count == waits
        expected_id = "new-job-id" if launches else JOB_ID
        assert result["id"] == expected_id
        context["task_instance"].xcom_push.assert_called_once_with(key="job_id", value=expected_id)
        expected_writes = [mock.call("dataflow_job_id", "new-job-id")] if launches else []
        assert get_non_reserved_task_state_writes(task_store) == expected_writes

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_not_durable_launches_new_job_despite_stored_id(self, mock_hook):
        hook = mock_hook.return_value
        new_job = {"id": "new-job-id", "name": "job", "currentState": DataflowJobStatus.JOB_STATE_DONE}
        hook.launch_job_with_flex_template.return_value = new_job
        hook.get_job.return_value = new_job
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = JOB_ID
        operator = DataflowStartFlexTemplateOperator(
            task_id="start_flex_template_streaming_beam_sql",
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            durable=False,
        )

        result = operator.execute(_build_flex_template_context(operator, task_store))

        assert result["id"] == "new-job-id"
        hook.launch_job_with_flex_template.assert_called_once()
        task_store.get.assert_not_called()

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @pytest.mark.parametrize(
        ("final_state", "forgets_id"),
        [
            pytest.param(DataflowJobStatus.JOB_STATE_RUNNING, True, id="still_running"),
            pytest.param(DataflowJobStatus.JOB_STATE_DONE, False, id="done"),
        ],
    )
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_forgets_job_id_when_job_outlives_task(self, mock_hook, sync_operator, final_state, forgets_id):
        hook = mock_hook.return_value
        job = {"id": JOB_ID, "name": "job", "currentState": final_state}
        hook.launch_job_with_flex_template.return_value = job
        hook.get_job.return_value = job
        hook.extract_job_id.side_effect = lambda job: job["id"]
        task_store = mock.MagicMock(spec_set=["get", "set", "delete"])
        task_store.get.return_value = None

        sync_operator.execute(_build_flex_template_context(sync_operator, task_store))

        assert task_store.delete.call_args_list == ([mock.call("dataflow_job_id")] if forgets_id else [])

    def test_on_kill(self, sync_operator):
        sync_operator.hook = mock.MagicMock()
        sync_operator.job = {"id": JOB_ID, "projectId": TEST_PROJECT, "location": TEST_LOCATION}
        sync_operator.on_kill()
        sync_operator.hook.cancel_job.assert_called_once_with(
            job_id="test-dataflow-pipeline-id", project_id=TEST_PROJECT, location=TEST_LOCATION
        )

    def test_validation_deferrable_params_raises_error(self):
        init_kwargs = {
            "task_id": "start_flex_template_streaming_beam_sql",
            "body": {"launchParameter": TEST_FLEX_PARAMETERS},
            "do_xcom_push": True,
            "location": TEST_LOCATION,
            "project_id": TEST_PROJECT,
            "wait_until_finished": True,
            "deferrable": True,
        }
        with pytest.raises(ValueError, match=CONFLICTING_DEFERRABLE_WAIT_UNTIL_FINISHED):
            DataflowStartFlexTemplateOperator(**init_kwargs)

    @mock.patch(f"{DATAFLOW_PATH}.DataflowStartFlexTemplateOperator.defer")
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook")
    def test_execute_with_deferrable_mode(self, mock_hook, mock_defer_method, deferrable_operator):
        deferrable_operator.execute(mock.MagicMock())

        mock_hook.return_value.launch_job_with_flex_template.assert_called_once_with(
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            location=TEST_LOCATION,
            project_id=TEST_PROJECT,
        )
        mock_defer_method.assert_called_once()

    @mock.patch(f"{DATAFLOW_PATH}.DataflowStartFlexTemplateOperator.defer", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_deferrable_threads_cancel_on_kill_false_into_trigger(self, mock_hook, mock_defer_method):
        """cancel_on_kill=False reaches the trigger, so a deferred kill leaves the job running."""
        operator = DataflowStartFlexTemplateOperator(
            task_id="start_flex_template_streaming_beam_sql",
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            deferrable=True,
            cancel_on_kill=False,
        )
        operator.execute(mock.MagicMock(spec=dict))

        assert mock_defer_method.call_args.kwargs["trigger"].cancel_on_kill is False

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_on_kill_respects_cancel_on_kill_false(self, mock_hook, sync_operator):
        sync_operator.cancel_on_kill = False
        sync_operator.job = {"id": "test-job", "projectId": TEST_PROJECT, "location": TEST_LOCATION}

        sync_operator.on_kill()

        mock_hook.return_value.cancel_job.assert_not_called()

    @mock.patch(f"{DATAFLOW_PATH}.DataflowStartFlexTemplateOperator.defer", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_deferrable_threads_drain_pipeline_into_trigger(self, mock_hook, mock_defer_method):
        operator = DataflowStartFlexTemplateOperator(
            task_id="start_flex_template_streaming_beam_sql",
            body={"launchParameter": TEST_FLEX_PARAMETERS},
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            deferrable=True,
            drain_pipeline=True,
        )
        operator.execute(mock.MagicMock(spec=dict))

        assert mock_defer_method.call_args.kwargs["trigger"].drain_pipeline is True


class TestDataflowStartYamlJobOperator:
    @pytest.fixture
    def sync_operator(self):
        return DataflowStartYamlJobOperator(
            task_id="start_dataflow_yaml_job_sync",
            job_name="dataflow_yaml_job",
            yaml_pipeline_file="test_file_path",
            append_job_name=False,
            project_id=TEST_PROJECT,
            region=TEST_LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_DONE,
        )

    @pytest.fixture
    def deferrable_operator(self):
        return DataflowStartYamlJobOperator(
            task_id="start_dataflow_yaml_job_def",
            job_name="dataflow_yaml_job",
            yaml_pipeline_file="test_file_path",
            append_job_name=False,
            project_id=TEST_PROJECT,
            region=TEST_LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            deferrable=True,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_RUNNING,
        )

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook")
    def test_execute(self, mock_hook, sync_operator):
        sync_operator.execute(mock.MagicMock())
        mock_hook.assert_called_once_with(
            poll_sleep=sync_operator.poll_sleep,
            drain_pipeline=False,
            impersonation_chain=None,
            cancel_timeout=sync_operator.cancel_timeout,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_DONE,
            gcp_conn_id=GCP_CONN_ID,
        )
        mock_hook.return_value.launch_beam_yaml_job.assert_called_once_with(
            job_name=sync_operator.job_name,
            yaml_pipeline_file=sync_operator.yaml_pipeline_file,
            append_job_name=False,
            options=None,
            jinja_variables=None,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
        )

    @mock.patch(f"{DATAFLOW_PATH}.DataflowStartYamlJobOperator.defer")
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook")
    def test_execute_with_deferrable_mode(self, mock_hook, mock_defer_method, deferrable_operator):
        deferrable_operator.execute(mock.MagicMock())
        mock_hook.assert_called_once_with(
            poll_sleep=deferrable_operator.poll_sleep,
            drain_pipeline=False,
            impersonation_chain=None,
            cancel_timeout=deferrable_operator.cancel_timeout,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_RUNNING,
            gcp_conn_id=GCP_CONN_ID,
        )
        mock_defer_method.assert_called_once()

    @mock.patch(f"{DATAFLOW_PATH}.DataflowStartYamlJobOperator.defer", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_deferrable_threads_cancel_on_kill_false_into_trigger(self, mock_hook, mock_defer_method):
        """cancel_on_kill=False reaches the trigger, so a deferred kill leaves the job running."""
        operator = DataflowStartYamlJobOperator(
            task_id="start_dataflow_yaml_job_cancel_false",
            job_name="dataflow_yaml_job",
            yaml_pipeline_file="test_file_path",
            append_job_name=False,
            project_id=TEST_PROJECT,
            region=TEST_LOCATION,
            deferrable=True,
            cancel_on_kill=False,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_RUNNING,
        )
        operator.execute(mock.MagicMock(spec=dict))

        assert mock_defer_method.call_args.kwargs["trigger"].cancel_on_kill is False

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_on_kill_respects_cancel_on_kill_false(self, mock_hook, sync_operator):
        sync_operator.cancel_on_kill = False
        sync_operator.job_id = "test-job-id"

        sync_operator.on_kill()

        mock_hook.return_value.cancel_job.assert_not_called()

    @mock.patch(f"{DATAFLOW_PATH}.DataflowStartYamlJobOperator.defer", autospec=True)
    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook", autospec=True)
    def test_deferrable_threads_drain_pipeline_into_trigger(self, mock_hook, mock_defer_method):
        """drain_pipeline reaches the trigger so a killed deferred task drains instead of cancels."""
        operator = DataflowStartYamlJobOperator(
            task_id="start_dataflow_yaml_job_drain",
            job_name="dataflow_yaml_job",
            yaml_pipeline_file="test_file_path",
            append_job_name=False,
            project_id=TEST_PROJECT,
            region=TEST_LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            deferrable=True,
            drain_pipeline=True,
            expected_terminal_state=DataflowJobStatus.JOB_STATE_RUNNING,
        )
        operator.execute(mock.MagicMock(spec=dict))

        trigger = mock_defer_method.call_args.kwargs["trigger"]
        assert trigger.drain_pipeline is True
        assert trigger.cancel_on_kill is True

    @mock.patch(f"{DATAFLOW_PATH}.DataflowHook")
    def test_execute_complete_success(self, mock_hook, deferrable_operator):
        expected_result = {"id": JOB_ID}
        mock_context = {"task_instance": mock.MagicMock()}
        actual_result = deferrable_operator.execute_complete(
            context=mock_context,
            event={
                "status": "success",
                "message": "Batch job completed.",
                "job": expected_result,
            },
        )
        assert actual_result == expected_result

    def test_execute_complete_error_status_raises_exception(self, deferrable_operator):
        with pytest.raises(AirflowException, match="Job failed."):
            deferrable_operator.execute_complete(
                context=None, event={"status": "error", "message": "Job failed."}
            )
        with pytest.raises(AirflowException, match="Job was stopped."):
            deferrable_operator.execute_complete(
                context=None, event={"status": "stopped", "message": "Job was stopped."}
            )


class TestDataflowStopJobOperator:
    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    def test_exec_job_id(self, dataflow_mock):
        self.dataflow = DataflowStopJobOperator(
            task_id=TASK_ID,
            project_id=TEST_PROJECT,
            job_id=JOB_ID,
            poll_sleep=POLL_SLEEP,
            location=TEST_LOCATION,
        )
        """
        Test DataflowHook is created and the right args are passed to cancel_job.
        """
        cancel_job_hook = dataflow_mock.return_value.cancel_job
        mock_context = {"task_instance": mock.MagicMock()}
        self.dataflow.execute(mock_context)
        assert dataflow_mock.called
        cancel_job_hook.assert_called_once_with(
            job_name=None,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            job_id=JOB_ID,
        )

    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    def test_exec_job_name_prefix(self, dataflow_mock):
        self.dataflow = DataflowStopJobOperator(
            task_id=TASK_ID,
            project_id=TEST_PROJECT,
            job_name_prefix=JOB_NAME,
            poll_sleep=POLL_SLEEP,
            location=TEST_LOCATION,
        )
        """
        Test DataflowHook is created and the right args are passed to cancel_job
        and is_job_dataflow_running.
        """
        is_job_running_hook = dataflow_mock.return_value.is_job_dataflow_running
        cancel_job_hook = dataflow_mock.return_value.cancel_job
        mock_context = {"task_instance": mock.MagicMock()}
        self.dataflow.execute(mock_context)
        assert dataflow_mock.called
        is_job_running_hook.assert_called_once_with(
            name=JOB_NAME,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
        )
        cancel_job_hook.assert_called_once_with(
            job_name=JOB_NAME,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            job_id=None,
        )


class TestDataflowCreatePipelineOperator:
    @pytest.fixture
    def create_operator(self):
        """
        Creates a mock create datapipeline operator to be used in testing.
        """
        return DataflowCreatePipelineOperator(
            task_id="test_create_datapipeline",
            body=TEST_PIPELINE_BODY,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            gcp_conn_id=GCP_CONN_ID,
        )

    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    def test_execute(self, mock_hook, create_operator):
        """
        Test that operator creates and calls the Dataflow Data Pipeline hook with the correct parameters
        """
        create_operator.execute(mock.MagicMock())
        mock_hook.assert_called_once_with(
            gcp_conn_id="test_gcp_conn_id",
            impersonation_chain=None,
        )

        mock_hook.return_value.create_data_pipeline.assert_called_once_with(
            project_id=TEST_PROJECT, body=TEST_PIPELINE_BODY, location=TEST_LOCATION
        )

    def test_body_invalid(self, sdk_connection_not_found):
        """
        Test that if the operator is not passed a Request Body, an AirflowException is raised
        """
        init_kwargs = {
            "task_id": "test_create_datapipeline",
            "body": {},
            "project_id": TEST_PROJECT,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowCreatePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_projectid_invalid(self):
        """
        Test that if the operator is not passed a Project ID, an AirflowException is raised
        """
        init_kwargs = {
            "task_id": "test_create_datapipeline",
            "body": TEST_PIPELINE_BODY,
            "project_id": None,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowCreatePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_location_invalid(self):
        """
        Test that if the operator is not passed a location, an AirflowException is raised
        """
        init_kwargs = {
            "task_id": "test_create_datapipeline",
            "body": TEST_PIPELINE_BODY,
            "project_id": TEST_PROJECT,
            "location": None,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowCreatePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_response_invalid(self, sdk_connection_not_found):
        """
        Test that if the Response Body contains an error message, an AirflowException is raised
        """
        init_kwargs = {
            "task_id": "test_create_datapipeline",
            "body": {"name": TEST_PIPELINE_NAME, "error": "Testing that AirflowException is raised"},
            "project_id": TEST_PROJECT,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowCreatePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    def test_response_409(self, mock_hook, create_operator):
        """
        Test that if the Pipeline already exists, the operator does not fail and retrieves existed Pipeline
        """
        mock_hook.return_value.create_data_pipeline.side_effect = HttpError(
            resp=httplib2.Response({"status": "409"}), content=b"content"
        )
        create_operator.execute(mock.MagicMock())
        mock_hook.assert_called_once_with(
            gcp_conn_id="test_gcp_conn_id",
            impersonation_chain=None,
        )

        mock_hook.return_value.get_data_pipeline.assert_called_once_with(
            project_id=TEST_PROJECT, pipeline_name=TEST_PIPELINE_NAME, location=TEST_LOCATION
        )


class TestDataflowRunPipelineOperator:
    @pytest.fixture
    def run_operator(self):
        """
        Create a DataflowRunPipelineOperator instance with test data
        """
        return DataflowRunPipelineOperator(
            task_id=TASK_ID,
            pipeline_name=TEST_PIPELINE_NAME,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            gcp_conn_id=GCP_CONN_ID,
        )

    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    def test_execute(self, data_pipeline_hook_mock, run_operator):
        """
        Test Run Operator execute with correct parameters
        """
        run_operator.execute(mock.MagicMock())
        data_pipeline_hook_mock.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=None,
        )

        data_pipeline_hook_mock.return_value.run_data_pipeline.assert_called_once_with(
            pipeline_name=TEST_PIPELINE_NAME,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
        )

    def test_invalid_data_pipeline_name(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Run Operator is not given a data pipeline name.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": None,
            "project_id": TEST_PROJECT,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowRunPipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_invalid_project_id(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Run Operator is not given a project ID.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": TEST_PIPELINE_NAME,
            "project_id": None,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowRunPipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_invalid_location(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Run Operator is not given a location.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": TEST_PIPELINE_NAME,
            "project_id": TEST_PROJECT,
            "location": None,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowRunPipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_invalid_response(self):
        """
        Test that AirflowException is raised if Run Operator fails execution and returns error.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "data_pipeline_name": TEST_PIPELINE_NAME,
            "project_id": TEST_PROJECT,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises((TypeError, AirflowException), match="missing keyword argument"):
            DataflowRunPipelineOperator(**init_kwargs).execute(mock.MagicMock()).return_value = {
                "error": {"message": "example error"}
            }

    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    def test_response_404(self, mock_hook, run_operator):
        """
        Test that if the Pipeline does not exist, the operator raise AirflowException
        """
        mock_hook.return_value.run_data_pipeline.side_effect = HttpError(
            resp=httplib2.Response({"status": "404"}), content=b"content"
        )
        with pytest.raises(AirflowException):
            run_operator.execute(mock.MagicMock())
        mock_hook.assert_called_once_with(
            gcp_conn_id="test_gcp_conn_id",
            impersonation_chain=None,
        )


class TestDataflowDeletePipelineOperator:
    @pytest.fixture
    def run_operator(self):
        """
        Create a DataflowDeletePipelineOperator instance with test data
        """
        return DataflowDeletePipelineOperator(
            task_id=TASK_ID,
            pipeline_name=TEST_PIPELINE_NAME,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
            gcp_conn_id=GCP_CONN_ID,
        )

    @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook")
    # @mock.patch("airflow.providers.google.cloud.operators.dataflow.DataflowHook.delete_data_pipeline")
    def test_execute(self, data_pipeline_hook_mock, run_operator):
        """
        Test Delete Operator execute with correct parameters
        """
        data_pipeline_hook_mock.return_value.delete_data_pipeline.return_value = None
        run_operator.execute(mock.MagicMock())
        data_pipeline_hook_mock.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=None,
        )

        data_pipeline_hook_mock.return_value.delete_data_pipeline.assert_called_once_with(
            pipeline_name=TEST_PIPELINE_NAME,
            project_id=TEST_PROJECT,
            location=TEST_LOCATION,
        )

    def test_invalid_data_pipeline_name(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Delete Operator is not given a data pipeline name.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": None,
            "project_id": TEST_PROJECT,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowDeletePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_invalid_project_id(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Delete Operator is not given a project ID.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": TEST_PIPELINE_NAME,
            "project_id": None,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowDeletePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_invalid_location(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Delete Operator is not given a location.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": TEST_PIPELINE_NAME,
            "project_id": TEST_PROJECT,
            "location": None,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowDeletePipelineOperator(**init_kwargs).execute(mock.MagicMock())

    def test_invalid_response(self, sdk_connection_not_found):
        """
        Test that AirflowException is raised if Delete Operator fails execution and returns error.
        """
        init_kwargs = {
            "task_id": TASK_ID,
            "pipeline_name": TEST_PIPELINE_NAME,
            "project_id": TEST_PROJECT,
            "location": TEST_LOCATION,
            "gcp_conn_id": GCP_CONN_ID,
        }
        with pytest.raises(AirflowException):
            DataflowDeletePipelineOperator(**init_kwargs).execute(mock.MagicMock()).return_value = {
                "error": {"message": "example error"}
            }

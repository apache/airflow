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
from datetime import datetime
from unittest import mock

import pytest
from google.api_core.exceptions import NotFound
from google.cloud import batch_v1

from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred
from airflow.providers.google.cloud.operators.cloud_batch import (
    CloudBatchDeleteJobOperator,
    CloudBatchListJobsOperator,
    CloudBatchListTasksOperator,
    CloudBatchSubmitJobOperator,
)

from tests_common.test_utils.compat import DagSerialization
from tests_common.test_utils.task_state import get_non_reserved_task_state_writes
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

CLOUD_BATCH_HOOK_PATH = "airflow.providers.google.cloud.operators.cloud_batch.CloudBatchHook"
TASK_ID = "test"
PROJECT_ID = "testproject"
REGION = "us-central1"
JOB_NAME = "test"
JOB = batch_v1.Job()
JOB.name = JOB_NAME
FULL_JOB_NAME = f"projects/{PROJECT_ID}/locations/{REGION}/jobs/{JOB_NAME}"
NEW_FULL_JOB_NAME = f"projects/{PROJECT_ID}/locations/{REGION}/jobs/{JOB_NAME}-new"


def _job_with_state(state: batch_v1.JobStatus.State | int, name: str = FULL_JOB_NAME) -> batch_v1.Job:
    return batch_v1.Job(name=name, status=batch_v1.JobStatus(state=state))


def _build_context(task_store):
    return {
        "ti": mock.MagicMock(spec_set=["stats_tags"], stats_tags={}),
        "task_state_store": task_store,
    }


class TestCloudBatchSubmitJobOperator:
    @mock.patch(CLOUD_BATCH_HOOK_PATH, autospec=True)
    def test_execute(self, mock_hook):
        mock_hook.return_value.submit_batch_job.return_value = _job_with_state(
            batch_v1.JobStatus.State.QUEUED
        )
        mock_hook.return_value.wait_for_job.return_value = _job_with_state(batch_v1.JobStatus.State.SUCCEEDED)
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = None
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, job_name=JOB_NAME, job=JOB
        )

        completed_job = operator.execute(context=_build_context(task_store))

        assert completed_job["name"] == FULL_JOB_NAME
        mock_hook.return_value.submit_batch_job.assert_called_once_with(
            job_name=JOB_NAME, job=JOB, region=REGION, project_id=PROJECT_ID
        )
        mock_hook.return_value.wait_for_job.assert_called_once_with(
            job_name=FULL_JOB_NAME, polling_period_seconds=10, timeout=None
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @pytest.mark.parametrize(
        ("stored_state", "submits", "waits"),
        [
            pytest.param(batch_v1.JobStatus.State.QUEUED, 0, 1, id="reconnect_queued"),
            pytest.param(batch_v1.JobStatus.State.SCHEDULED, 0, 1, id="reconnect_scheduled"),
            pytest.param(batch_v1.JobStatus.State.RUNNING, 0, 1, id="reconnect_running"),
            pytest.param(batch_v1.JobStatus.State.SUCCEEDED, 0, 0, id="already_succeeded"),
            pytest.param(batch_v1.JobStatus.State.FAILED, 1, 1, id="submit_again_failed"),
            pytest.param(
                batch_v1.JobStatus.State.CANCELLATION_IN_PROGRESS, 1, 1, id="submit_again_cancelling"
            ),
            pytest.param(batch_v1.JobStatus.State.CANCELLED, 1, 1, id="submit_again_cancelled"),
            pytest.param(99, 1, 1, id="submit_again_unknown_state"),
            pytest.param(None, 1, 1, id="submit_again_not_found"),
        ],
    )
    @mock.patch(CLOUD_BATCH_HOOK_PATH, autospec=True)
    def test_durable_retry(self, mock_hook, stored_state, submits, waits):
        hook = mock_hook.return_value
        stored_job = NotFound("Job not found") if stored_state is None else _job_with_state(stored_state)
        # The first read is the retry's status check; after wait_for_job the stored job is finished.
        hook.get_job.side_effect = [stored_job, _job_with_state(batch_v1.JobStatus.State.SUCCEEDED)]
        hook.submit_batch_job.return_value = _job_with_state(
            batch_v1.JobStatus.State.QUEUED, name=NEW_FULL_JOB_NAME
        )
        hook.wait_for_job.side_effect = lambda job_name, **_: _job_with_state(
            batch_v1.JobStatus.State.SUCCEEDED, name=job_name
        )
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = FULL_JOB_NAME
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, job_name=JOB_NAME, job=JOB
        )

        result = operator.execute(context=_build_context(task_store))

        expected_name = NEW_FULL_JOB_NAME if submits else FULL_JOB_NAME
        assert result["name"] == expected_name
        assert result["status"]["state"] == batch_v1.JobStatus.State.SUCCEEDED
        assert hook.get_job.call_args_list[0] == mock.call(job_name=FULL_JOB_NAME)
        assert hook.submit_batch_job.call_count == submits
        assert (
            hook.wait_for_job.call_args_list
            == [mock.call(job_name=expected_name, polling_period_seconds=10, timeout=None)] * waits
        )
        expected_writes = [mock.call("cloud_batch_job_name", NEW_FULL_JOB_NAME)] if submits else []
        assert get_non_reserved_task_state_writes(task_store) == expected_writes

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
    )
    @mock.patch(CLOUD_BATCH_HOOK_PATH, autospec=True)
    def test_not_durable_submits_despite_stored_job_name(self, mock_hook):
        hook = mock_hook.return_value
        hook.submit_batch_job.return_value = _job_with_state(batch_v1.JobStatus.State.QUEUED)
        hook.wait_for_job.return_value = _job_with_state(batch_v1.JobStatus.State.SUCCEEDED)
        task_store = mock.MagicMock(spec_set=["get", "set"])
        task_store.get.return_value = FULL_JOB_NAME
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, job_name=JOB_NAME, job=JOB, durable=False
        )

        result = operator.execute(context=_build_context(task_store))

        assert result["name"] == FULL_JOB_NAME
        hook.submit_batch_job.assert_called_once()
        hook.get_job.assert_not_called()
        task_store.get.assert_not_called()
        task_store.set.assert_not_called()

    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute_deferrable(self, mock):
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, job_name=JOB_NAME, job=JOB, deferrable=True
        )

        with pytest.raises(expected_exception=TaskDeferred):
            operator.execute(context=mock.MagicMock())

    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute_complete(self, mock):
        mock.return_value.get_job.return_value = JOB
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, job_name=JOB_NAME, job=JOB, deferrable=True
        )

        event = {"status": "success", "job_name": JOB_NAME, "message": "test error"}
        completed_job = operator.execute_complete(context=mock.MagicMock(), event=event)

        assert completed_job["name"] == JOB_NAME

        mock.return_value.get_job.assert_called_once_with(job_name=JOB_NAME)

    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute_complete_exception(self, mock):
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, job_name=JOB_NAME, job=JOB, deferrable=True
        )

        event = {"status": "error", "job_name": JOB_NAME, "message": "test error"}
        with pytest.raises(
            expected_exception=AirflowException, match="Unexpected error in the operation: test error"
        ):
            operator.execute_complete(context=mock.MagicMock(), event=event)


def _job_dict_with_template() -> dict:
    return {
        "task_groups": [
            {
                "task_spec": {
                    "runnables": [
                        {
                            "container": {
                                "image_uri": "gcr.io/google-containers/busybox",
                                "entrypoint": "/bin/sh",
                                "commands": ["-c", "echo {{ ds }}"],
                            }
                        }
                    ]
                }
            }
        ],
        "labels": {"run_id": "{{ run_id }}"},
    }


class TestCloudBatchSubmitJobOperatorTemplating:
    def test_template_fields_includes_job(self):
        assert "job" in CloudBatchSubmitJobOperator.template_fields

    @pytest.mark.parametrize(
        ("job_input_factory", "job_input_type"),
        [
            pytest.param(lambda d: d, dict, id="dict"),
            pytest.param(lambda d: batch_v1.Job.from_json(json.dumps(d)), batch_v1.Job, id="protobuf-Job"),
        ],
    )
    def test_job_is_unchanged_until_template_preparation(self, job_input_factory, job_input_type):
        job = job_input_factory(_job_dict_with_template())
        operator = CloudBatchSubmitJobOperator(
            task_id=TASK_ID,
            project_id=PROJECT_ID,
            region=REGION,
            job_name=JOB_NAME,
            job=job,
        )

        assert operator.job is job
        assert isinstance(operator.job, job_input_type)

        operator.resolve_template_files()
        assert isinstance(operator.job, dict)
        prepared_job = operator.job
        operator.resolve_template_files()
        assert operator.job is prepared_job

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        "job_input_factory",
        [
            pytest.param(lambda d: d, id="dict"),
            pytest.param(lambda d: batch_v1.Job.from_json(json.dumps(d)), id="protobuf-Job"),
        ],
    )
    def test_jinja_in_job_commands_is_rendered(
        self, dag_maker, create_task_instance_of_operator, job_input_factory
    ):
        job = job_input_factory(_job_dict_with_template())
        ti = create_task_instance_of_operator(
            CloudBatchSubmitJobOperator,
            dag_id="test_cloud_batch_render",
            task_id=TASK_ID,
            project_id=PROJECT_ID,
            region=REGION,
            job_name=JOB_NAME,
            job=job,
            logical_date=datetime(2026, 1, 15),
        )
        operator = dag_maker.dag.get_task(TASK_ID)
        assert isinstance(operator.job, dict)

        task = ti.render_templates()

        assert isinstance(task.job, dict)
        rendered_cmd = task.job["task_groups"][0]["task_spec"]["runnables"][0]["container"]["commands"][1]
        assert rendered_cmd == "echo 2026-01-15"
        # dag_maker's default run_id is "test"; the point is {{ run_id }} got substituted at all.
        assert task.job["labels"]["run_id"] == "test"

    @pytest.mark.db_test
    @pytest.mark.need_serialized_dag
    def test_protobuf_job_is_prepared_before_serialization(self, dag_maker):
        job = batch_v1.Job.from_json(json.dumps(_job_dict_with_template()))

        with dag_maker(dag_id="test_cloud_batch_serialization"):
            operator = CloudBatchSubmitJobOperator(
                task_id=TASK_ID,
                project_id=PROJECT_ID,
                region=REGION,
                job_name=JOB_NAME,
                job=job,
            )
            assert operator.job is job
            dag_maker.dag.resolve_template_files()

        serialized_dag = DagSerialization.deserialize_dag(dag_maker.get_serialized_data()["dag"])
        serialized_job = serialized_dag.get_task(TASK_ID).job

        assert isinstance(serialized_job, dict)
        command = serialized_job["task_groups"][0]["task_spec"]["runnables"][0]["container"]["commands"][1]
        assert command == "echo {{ ds }}"


class TestCloudBatchDeleteJobOperator:
    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute(self, hook_mock):
        delete_operation_mock = self._delete_operation_mock()
        hook_mock.return_value.delete_job.return_value = delete_operation_mock

        operator = CloudBatchDeleteJobOperator(
            task_id=TASK_ID,
            project_id=PROJECT_ID,
            region=REGION,
            job_name=JOB_NAME,
        )

        operator.execute(context=mock.MagicMock())

        hook_mock.return_value.delete_job.assert_called_once_with(
            job_name=JOB_NAME, region=REGION, project_id=PROJECT_ID
        )
        delete_operation_mock.result.assert_called_once()

    def _delete_operation_mock(self):
        operation = mock.MagicMock()
        operation.result.return_value = mock.MagicMock()
        return operation


class TestCloudBatchListJobsOperator:
    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute(self, hook_mock):
        filter = "filter_description"
        limit = 2
        operator = CloudBatchListJobsOperator(
            task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, filter=filter, limit=limit
        )

        operator.execute(context=mock.MagicMock())

        hook_mock.return_value.list_jobs.assert_called_once_with(
            region=REGION, project_id=PROJECT_ID, filter=filter, limit=limit
        )

    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute_with_invalid_limit(self, hook_mock):
        filter = "filter_description"
        limit = -1

        with pytest.raises(expected_exception=AirflowException):
            CloudBatchListJobsOperator(
                task_id=TASK_ID, project_id=PROJECT_ID, region=REGION, filter=filter, limit=limit
            )


class TestCloudBatchListTasksOperator:
    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute(self, hook_mock):
        filter = "filter_description"
        limit = 2
        job_name = "test_job"

        operator = CloudBatchListTasksOperator(
            task_id=TASK_ID,
            project_id=PROJECT_ID,
            region=REGION,
            job_name=job_name,
            filter=filter,
            limit=limit,
        )

        operator.execute(context=mock.MagicMock())

        hook_mock.return_value.list_tasks.assert_called_once_with(
            region=REGION,
            project_id=PROJECT_ID,
            filter=filter,
            job_name=job_name,
            limit=limit,
            group_name="group0",
        )

    @mock.patch(CLOUD_BATCH_HOOK_PATH)
    def test_execute_with_invalid_limit(self, hook_mock):
        filter = "filter_description"
        limit = -1
        job_name = "test_job"

        with pytest.raises(expected_exception=AirflowException):
            CloudBatchListTasksOperator(
                task_id=TASK_ID,
                project_id=PROJECT_ID,
                region=REGION,
                job_name=job_name,
                filter=filter,
                limit=limit,
            )

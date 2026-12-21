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

import contextlib
import datetime as dt
import json
import logging
import os
from unittest import mock
from unittest.mock import ANY, patch
from uuid import UUID, uuid4

import pytest
import yaml
from botocore.exceptions import ClientError, NoCredentialsError
from semver import VersionInfo
from sqlalchemy.orm import Session

from airflow.executors.base_executor import BaseExecutor
from airflow.models import TaskInstance
from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.providers.amazon.aws.executors.batch import batch_executor, batch_executor_config
from airflow.providers.amazon.aws.executors.batch.batch_executor import (
    AwsBatchExecutor,
    BatchJob,
    BatchJobCollection,
)
from airflow.providers.amazon.aws.executors.batch.utils import (
    CONFIG_DEFAULTS,
    CONFIG_GROUP_NAME,
    AllBatchConfigKeys,
)
from airflow.providers.common.compat.sdk import AirflowException, conf
from airflow.utils.helpers import convert_camel_to_snake
from airflow.utils.state import State, TaskInstanceState
from airflow.version import version as airflow_version_str

from tests_common import RUNNING_TESTS_AGAINST_AIRFLOW_PACKAGES
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)

if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid

    if not AIRFLOW_V_3_4_PLUS:
        from airflow.models.taskinstancehistory import TaskInstanceHistory

airflow_version = VersionInfo(*map(int, airflow_version_str.split(".")[:3]))
ARN1 = "arn1"

MOCK_JOB_ID = "batch-job-id"


@pytest.fixture
def set_env_vars():
    overrides: dict[tuple[str, str], str] = {
        (CONFIG_GROUP_NAME, AllBatchConfigKeys.REGION_NAME): "us-east-1",
        (CONFIG_GROUP_NAME, AllBatchConfigKeys.JOB_NAME): "some-job-name",
        (CONFIG_GROUP_NAME, AllBatchConfigKeys.JOB_QUEUE): "some-job-queue",
        (CONFIG_GROUP_NAME, AllBatchConfigKeys.JOB_DEFINITION): "some-job-def",
        (CONFIG_GROUP_NAME, AllBatchConfigKeys.MAX_SUBMIT_JOB_ATTEMPTS): "3",
        (CONFIG_GROUP_NAME, AllBatchConfigKeys.CHECK_HEALTH_ON_STARTUP): "True",
    }
    with conf_vars(overrides):
        yield


@pytest.fixture
def mock_executor(set_env_vars) -> AwsBatchExecutor:
    """Mock Batch Executor to a repeatable starting state."""
    executor = AwsBatchExecutor()
    executor.IS_BOTO_CONNECTION_HEALTHY = True

    # Replace boto3 Batch client with mock.
    batch_mock = mock.Mock(spec=executor.batch)
    submit_job_ret_val = {"tasks": [{"taskArn": ARN1}], "failures": []}
    batch_mock.submit_job.return_value = submit_job_ret_val
    executor.batch = batch_mock

    return executor


def build_callback_workload(*, routed: bool):
    """Build a callback workload: a routed Dag processor callback, or a deadline callback."""
    from airflow.executors.workloads import ExecuteCallback
    from airflow.executors.workloads.base import BundleInfo
    from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

    return ExecuteCallback(
        callback=CallbackDTO(
            id=str(uuid4()),
            fetch_method=CallbackFetchMethod.DAG_ATTRIBUTE if routed else CallbackFetchMethod.IMPORT_PATH,
            data={"path": "test.module.alert_func", "kwargs": {}},
        ),
        dag_rel_path="test.py",
        bundle_info=BundleInfo(name="test_bundle", version="1.0"),
        token="test_token",
        log_path="test.log",
    )


@pytest.fixture(autouse=True)
def mock_airflow_key():
    return mock.Mock(spec=TaskInstanceKey)


@pytest.fixture(autouse=True)
def mock_cmd():
    return mock.Mock(spec=list)


class TestBatchJobCollection:
    """Tests BatchJobCollection Class"""

    @pytest.fixture(autouse=True)
    def _setup_method(self):
        """
        Create a BatchJobCollection object and add 2 airflow tasks. Populates self.collection,
        self.first/second_task, self.first/second_airflow_key, and self.first/second_airflow_cmd.
        """
        self.collection = BatchJobCollection()
        # Add first task
        self.first_job_id = "001"
        self.first_airflow_key = mock.Mock(spec=TaskInstanceKey)
        self.collection.add_job(
            job_id=self.first_job_id,
            airflow_workload_key=self.first_airflow_key,
            airflow_cmd="command1",
            queue="queue1",
            exec_config={},
            attempt_number=1,
        )
        # Add second task
        self.second_job_id = "002"
        self.second_airflow_key = mock.Mock(spec=TaskInstanceKey)
        self.collection.add_job(
            job_id=self.second_job_id,
            airflow_workload_key=self.second_airflow_key,
            airflow_cmd="command2",
            queue="queue2",
            exec_config={},
            attempt_number=1,
        )

    def test_get_and_add(self):
        """Test add_task, task_by_arn, cmd_by_key"""
        assert len(self.collection) == 2

    def test_list(self):
        """Test get_all_arns() and get_all_task_keys()"""
        # Check basic list by ARNs & airflow-task-keys
        assert self.collection.get_all_jobs() == [self.first_job_id, self.second_job_id]

    def test_pop(self):
        """Test pop_by_key()"""
        # pop first task & ensure that it's removed
        self.collection.pop_by_id(self.first_job_id)
        assert len(self.collection) == 1
        assert self.collection.get_all_jobs() == [self.second_job_id]

    def test_remove_job(self):
        """Test remove_job() clears every mapping and returns the workload key"""
        assert self.collection.remove_job(self.first_job_id) is self.first_airflow_key
        assert self.collection.get_all_jobs() == [self.second_job_id]
        assert self.first_job_id not in self.collection.id_to_failure_counts
        assert self.first_job_id not in self.collection.id_to_job_info
        assert self.first_airflow_key not in self.collection.key_to_id

    def test_remove_job_tolerates_partially_cleaned_state(self):
        """remove_job() must not raise where pop_by_id() would"""
        del self.collection.key_to_id[self.first_airflow_key]
        assert self.collection.remove_job(self.first_job_id) is self.first_airflow_key
        assert self.first_job_id not in self.collection.id_to_key
        assert self.collection.remove_job("untracked-job-id") is None


class TestBatchJob:
    """Tests the BatchJob DTO"""

    @pytest.fixture(autouse=True)
    def _setup_method(self):
        self.all_statuses = ["SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING", "SUCCEEDED", "FAILED"]
        self.running = "RUNNING"
        self.success = "SUCCEEDED"
        self.failed = "FAILED"

    def test_queued_jobs(self):
        """Jobs that are pending launch identified as 'queued'"""
        for status in self.all_statuses:
            if status not in (self.success, self.failed, self.running):
                job = BatchJob("id", status)
                job_state = job.get_job_state()
                assert job_state not in (State.RUNNING, State.FAILED, State.SUCCESS)
                assert job_state == State.QUEUED

    def test_running_jobs(self):
        """Jobs that have been launched are identified as 'running'"""
        assert self.running in self.all_statuses
        running_job = BatchJob("AAA", self.running)
        assert running_job.get_job_state() == State.RUNNING

    def test_success_jobs(self):
        """Jobs that have been launched are identified as 'SUCCEEDED'"""
        assert self.success in self.all_statuses

        success_job = BatchJob("BBB", self.success)
        assert success_job.get_job_state() == State.SUCCESS

    def test_failed_jobs(self):
        """Jobs that have been launched are identified as 'FAILED'"""
        assert self.failed in self.all_statuses
        running_job = BatchJob("CCC", self.failed)
        assert running_job.get_job_state() == State.FAILED


class TestAwsBatchExecutor:
    """Tests the AWS Batch Executor itself"""

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    def test_can_route_callbacks(self, mock_executor):
        assert mock_executor.can_route_callbacks

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("stage", ["queued", "pending", "submitted"])
    @pytest.mark.parametrize("terminate_fails", [False, True], ids=["terminated", "terminate-fails"])
    def test_revoke_callback_terminates_its_batch_job_and_forgets_it(
        self, mock_executor, stage, terminate_fails
    ):
        from airflow.executors.workloads.base import WorkloadType
        from airflow.models.callback import ExecutorCallback

        workload = build_callback_workload(routed=True)
        key = workload.key
        other_key = TaskInstanceUuid(uuid4())
        mock_executor.active_workers.add_job("other-job", other_key, ["task"], "queue", {}, 1)
        mock_executor.running.add(other_key)
        mock_executor.queue_workload(workload, session=None)
        if stage != "queued":
            mock_executor.trigger_workloads(1)
        if stage == "submitted":
            mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}
            mock_executor.attempt_submit_jobs()
        mock_executor.get_event_buffer()
        if terminate_fails:
            mock_executor.batch.terminate_job.side_effect = ClientError(
                {"Error": {"Code": "ServerException", "Message": "boom"}}, "TerminateJob"
            )

        mock_executor.revoke_callback(callback=mock.Mock(spec=ExecutorCallback, key=key))

        assert not mock_executor.executor_queues[WorkloadType.EXECUTE_CALLBACK]
        assert not mock_executor.pending_jobs
        assert mock_executor.active_workers.key_to_id == {other_key: "other-job"}
        assert set(mock_executor.active_workers.id_to_job_info) == {"other-job"}
        assert mock_executor.running == {other_key}
        assert not mock_executor.get_event_buffer()
        assert mock_executor.batch.terminate_job.call_args_list == (
            [mock.call(jobId=ARN1, reason="Airflow revoked this callback")] if stage == "submitted" else []
        )
        mock_executor.batch.cancel_job.assert_not_called()

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("routed", [True, False], ids=["routed", "import-path"])
    def test_only_a_routed_callback_is_not_submitted_again_after_a_submit_job_failure(
        self, mock_executor, routed
    ):
        from airflow.executors.workloads.callback import CallbackLaunchUnconfirmed
        from airflow.utils.state import CallbackState

        workload = build_callback_workload(routed=routed)
        mock_executor.batch.submit_job.side_effect = RuntimeError("submit failure")
        mock_executor.queue_workload(workload, session=None)
        mock_executor.trigger_workloads(1)

        mock_executor.attempt_submit_jobs()

        key = workload.key
        events = mock_executor.get_event_buffer()
        assert key in mock_executor.running
        if routed:
            state, info = events[key]
            assert state == CallbackState.FAILED
            assert isinstance(info, CallbackLaunchUnconfirmed)
            assert str(info) == "submit failure"
            assert not mock_executor.pending_jobs

            # The scheduler releases the slot once it has replaced the callback.
            mock_executor.release_callback(key)

            assert key not in mock_executor.running
            assert not mock_executor._routed_callback_keys
        else:
            assert key not in events
            assert [job.key for job in mock_executor.pending_jobs] == [key]

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("routed", [True, False], ids=["routed", "import-path"])
    def test_only_a_routed_callback_is_not_submitted_again_after_its_batch_job_fails(
        self, mock_executor, routed
    ):
        from airflow.utils.state import CallbackState

        workload = build_callback_workload(routed=routed)
        mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}
        mock_executor.queue_workload(workload, session=None)
        mock_executor.trigger_workloads(1)
        mock_executor.attempt_submit_jobs()
        mock_executor.get_event_buffer()
        mock_executor.batch.describe_jobs.return_value = {
            "jobs": [{"jobId": ARN1, "status": "FAILED", "container": {"exitCode": 1}}]
        }

        mock_executor.sync_running_jobs()

        key = workload.key
        assert not mock_executor.active_workers.id_to_key
        if routed:
            assert mock_executor.get_event_buffer() == {key: (CallbackState.FAILED, None)}
            assert key not in mock_executor.running
            assert not mock_executor.pending_jobs
            assert not mock_executor._routed_callback_keys
        else:
            assert not mock_executor.get_event_buffer()
            assert [job.key for job in mock_executor.pending_jobs] == [key]

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    @pytest.mark.parametrize("submitted", [False, True], ids=["pending", "submitted"])
    def test_release_callback_stops_submission_and_tracking(self, mock_executor, submitted, time_machine):
        from airflow.executors.workloads import ExecuteTask
        from airflow.executors.workloads.base import WorkloadType
        from airflow.models.callback import CallbackKey

        time_machine.move_to("2026-10-27T00:00:00Z", tick=False)
        callback_key = CallbackKey(str(uuid4()))
        pending_key, active_key, queued_key = (TaskInstanceUuid(uuid4()) for _ in range(3))
        command = ["unrelated", "task"]
        queued_workload = mock.Mock(spec=ExecuteTask)
        task_queue = mock_executor.executor_queues[WorkloadType.EXECUTE_TASK]
        task_queue[queued_key] = queued_workload
        mock_executor.execute_async(pending_key, command)
        mock_executor.active_workers.add_job("active-task", active_key, command, "queue", {}, 1)
        mock_executor.running.update((callback_key, pending_key, active_key))
        if submitted:
            mock_executor.active_workers.add_job("callback-job", callback_key, ["callback"], "queue", {}, 2)
        else:
            mock_executor.execute_async(callback_key, ["callback", "command"])
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False

        mock_executor.release_callback(callback_key)
        mock_executor.release_callback(callback_key)

        assert mock_executor.batch.cancel_job.call_args_list == (
            [mock.call(jobId="callback-job", reason="Airflow settled this callback")] if submitted else []
        )

        assert [job.key for job in mock_executor.pending_jobs] == [pending_key]
        assert mock_executor.active_workers.key_to_id == {active_key: "active-task"}
        assert mock_executor.active_workers.id_to_key == {"active-task": active_key}
        assert set(mock_executor.active_workers.id_to_job_info) == {"active-task"}
        assert set(mock_executor.active_workers.id_to_failure_counts) == {"active-task"}
        assert mock_executor.running == {pending_key, active_key}
        assert task_queue == {queued_key: queued_workload}
        assert callback_key not in mock_executor.event_buffer

        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        mock_executor.batch.describe_jobs.return_value = {
            "jobs": [{"jobId": "active-task", "status": "RUNNING"}]
        }
        mock_executor.batch.submit_job.return_value = {"jobId": "new-task", "jobName": "some-job-name"}
        mock_executor.sync()

        mock_executor.batch.describe_jobs.assert_called_once_with(jobs=["active-task"])
        mock_executor.batch.submit_job.assert_called_once()
        assert mock_executor.batch.submit_job.call_args.kwargs["containerOverrides"]["command"] == command
        assert mock_executor.active_workers.key_to_id == {active_key: "active-task", pending_key: "new-task"}
        assert callback_key not in mock_executor.event_buffer
        mock_executor.batch.terminate_job.assert_not_called()

    def test_execute(self, mock_executor):
        """Test execution from end-to-end"""
        airflow_key = mock.Mock(spec=TaskInstanceKey)
        airflow_cmd = ["1", "2"]

        mock_executor.batch.submit_job.return_value = {"jobId": MOCK_JOB_ID, "jobName": "some-job-name"}

        mock_executor.execute_async(airflow_key, airflow_cmd)
        assert len(mock_executor.pending_jobs) == 1
        mock_executor.attempt_submit_jobs()
        mock_executor.batch.submit_job.assert_called_once()
        assert len(mock_executor.active_workers) == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    @mock.patch(
        "airflow.providers.amazon.aws.executors.batch.batch_executor.AwsBatchExecutor.running_state",
        autospec=True,
    )
    def test_task_sdk(self, running_state_mock, mock_airflow_key, mock_executor, mock_cmd):
        """Test task sdk execution from end-to-end."""
        from airflow.executors.workloads import ExecuteTask

        workload = mock.Mock(spec=ExecuteTask)
        workload.ti = mock.Mock(spec=TaskInstance)
        workload.ti.id = uuid4()
        workload.ti.key = mock_airflow_key()
        workload.ti.queue = "some-job-queue"
        tags_exec_config = [{"key": "FOO", "value": "BAR"}]
        workload.ti.executor_config = {"tags": tags_exec_config}
        ser_workload = json.dumps({"test_key": "test_value"})
        workload.model_dump_json.return_value = ser_workload

        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_TASK
            workload.key = workload.ti.key
            task_queue = mock_executor.executor_queues[WorkloadType.EXECUTE_TASK]
        else:
            task_queue = mock_executor.queued_tasks

        executor_key = (
            TaskInstanceUuid(workload.ti.id) if mock_executor.supports_task_instance_uuid else workload.ti.key
        )
        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}

        assert task_queue[executor_key] == workload
        assert len(mock_executor.pending_jobs) == 0
        assert len(mock_executor.running) == 0
        mock_executor._process_workloads([workload])
        assert len(task_queue) == 0
        assert len(mock_executor.running) == 1
        assert executor_key in mock_executor.running
        assert len(mock_executor.pending_jobs) == 1
        assert mock_executor.pending_jobs[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            '{"test_key": "test_value"}',
        ]

        mock_executor.attempt_submit_jobs()
        mock_executor.batch.submit_job.assert_called_once()
        assert len(mock_executor.pending_jobs) == 0
        mock_executor.batch.submit_job.assert_called_once_with(
            jobDefinition="some-job-def",
            jobName="some-job-name",
            jobQueue="some-job-queue",
            tags=tags_exec_config,
            containerOverrides={
                "command": [
                    "python",
                    "-m",
                    "airflow.sdk.execution_time.execute_workload",
                    "--json-string",
                    ser_workload,
                ],
                "environment": [
                    {
                        "name": "AIRFLOW_IS_EXECUTOR_CONTAINER",
                        "value": "true",
                    },
                ],
            },
        )

        # Task is stored in active worker.
        assert len(mock_executor.active_workers) == 1
        # Get the job_id for this task key
        job_id = next(
            job_id for job_id, key in mock_executor.active_workers.id_to_key.items() if key == executor_key
        )
        assert job_id == ARN1
        running_state_mock.assert_called_once_with(ANY, executor_key, ARN1)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    @mock.patch(
        "airflow.providers.amazon.aws.executors.batch.batch_executor.AwsBatchExecutor.running_state",
        autospec=True,
    )
    def test_task_sdk_callback(self, running_state_mock, mock_airflow_key, mock_executor, mock_cmd):
        """Test task sdk execution for callbacks from end-to-end."""
        from airflow.executors.workloads import ExecuteCallback
        from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

        workload = mock.Mock(spec=ExecuteCallback)
        workload.callback = mock.Mock(spec=CallbackDTO)
        workload.callback.key = mock_airflow_key()
        workload.callback.data = {}
        workload.callback.fetch_method = CallbackFetchMethod.IMPORT_PATH
        workload.key = workload.callback.key
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_CALLBACK
        ser_workload = json.dumps({"test_key": "test_value"})
        workload.model_dump_json.return_value = ser_workload

        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}

        assert mock_executor.queued_callbacks[workload.callback.key] == workload
        assert len(mock_executor.pending_jobs) == 0
        assert len(mock_executor.running) == 0
        mock_executor._process_workloads([workload])
        assert len(mock_executor.queued_callbacks) == 0
        assert len(mock_executor.running) == 1
        assert workload.callback.key in mock_executor.running
        assert len(mock_executor.pending_jobs) == 1
        assert mock_executor.pending_jobs[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            '{"test_key": "test_value"}',
        ]

        mock_executor.attempt_submit_jobs()
        mock_executor.batch.submit_job.assert_called_once()
        assert len(mock_executor.pending_jobs) == 0
        mock_executor.batch.submit_job.assert_called_once_with(
            jobDefinition="some-job-def",
            jobName="some-job-name",
            jobQueue="some-job-queue",
            containerOverrides={
                "command": [
                    "python",
                    "-m",
                    "airflow.sdk.execution_time.execute_workload",
                    "--json-string",
                    ser_workload,
                ],
                "environment": [
                    {
                        "name": "AIRFLOW_IS_EXECUTOR_CONTAINER",
                        "value": "true",
                    },
                ],
            },
        )

        # Task is stored in active worker.
        assert len(mock_executor.active_workers) == 1
        # Get the job_id for this task key
        job_id = next(
            job_id
            for job_id, key in mock_executor.active_workers.id_to_key.items()
            if key == workload.callback.key
        )
        assert job_id == ARN1
        running_state_mock.assert_called_once_with(ANY, workload.callback.key, ARN1)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    @pytest.mark.parametrize("legacy_workload", [False, True], ids=["configured", "older-core"])
    @mock.patch.object(
        batch_executor, "calculate_next_attempt_delay", autospec=True, return_value=dt.timedelta(0)
    )
    def test_callback_executor_config_survives_launch_retry(
        self, mock_backoff, mock_executor, legacy_workload
    ):
        from airflow.executors.workloads import ExecuteCallback
        from airflow.executors.workloads.base import BundleInfo
        from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

        workload = ExecuteCallback(
            callback=CallbackDTO(
                id=str(uuid4()),
                fetch_method=CallbackFetchMethod.IMPORT_PATH,
                data={"path": "test.module.alert_func", "kwargs": {}},
            ),
            dag_rel_path="test.py",
            bundle_info=BundleInfo(name="test_bundle", version="1.0"),
            token="test_token",
            log_path="test.log",
        )
        assert mock_executor.supports_routed_callbacks
        resource_requirements = [{"type": "VCPU", "value": "2"}]
        executor_config = {
            "jobDefinition": "callback-job-def",
            "containerOverrides": {"resourceRequirements": resource_requirements},
        }
        if legacy_workload:
            if hasattr(workload, "executor_config"):
                del workload.executor_config
        elif hasattr(workload, "executor_config"):
            workload.executor_config = executor_config
        else:
            pytest.skip("Core does not carry executor configuration on callback workloads")

        mock_executor.queue_workload(workload, session=None)
        mock_executor._process_workloads([workload])
        queued = mock_executor.pending_jobs[0]
        assert queued.executor_config == ({} if legacy_workload else executor_config)
        serialized = json.loads(queued.command[-1])
        assert serialized["callback"]["id"] == str(workload.callback.id)
        assert "executor_config" not in serialized
        mock_executor.batch.submit_job.side_effect = [
            RuntimeError("temporary launch failure"),
            {"jobId": ARN1, "jobName": "some-job-name"},
        ]

        mock_executor.attempt_submit_jobs()
        mock_executor.attempt_submit_jobs()

        assert not mock_executor.pending_jobs
        assert mock_executor.batch.submit_job.call_count == 2
        for call in mock_executor.batch.submit_job.call_args_list:
            kwargs = call.kwargs
            assert kwargs["jobDefinition"] == ("some-job-def" if legacy_workload else "callback-job-def")
            assert kwargs["containerOverrides"].get("resourceRequirements") == (
                None if legacy_workload else resource_requirements
            )
            assert kwargs["containerOverrides"]["command"] == queued.command
        assert mock_executor.active_workers.id_to_key[ARN1] == workload.callback.key

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires monitored callbacks"
    )
    def test_lost_submit_job_response_preserves_callback_slot(self, mock_executor):
        from airflow.executors.workloads.callback import CallbackLaunchUnconfirmed
        from airflow.models.callback import CallbackKey
        from airflow.utils.state import CallbackState

        key = CallbackKey(str(uuid4()))
        mock_executor.max_submit_job_attempts = 1
        mock_executor.batch.submit_job.side_effect = TimeoutError("lost SubmitJob response")
        mock_executor.execute_async(key, ["airflow", "workload"])
        mock_executor.running.add(key)

        mock_executor.attempt_submit_jobs()

        state, info = mock_executor.get_event_buffer()[key]
        assert state == CallbackState.FAILED
        assert isinstance(info, CallbackLaunchUnconfirmed)
        assert str(info) == "lost SubmitJob response"
        assert key in mock_executor.running
        assert not mock_executor.pending_jobs

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires monitored callbacks"
    )
    @pytest.mark.parametrize("is_callback", [True, False], ids=["callback", "task"])
    def test_duplicate_exit_only_discards_a_callback_job(self, mock_executor, is_callback):
        from airflow.models.callback import CallbackKey

        key = CallbackKey(str(uuid4())) if is_callback else TaskInstanceUuid(uuid4())
        mock_executor.active_workers.add_job(ARN1, key, ["workload"], "queue", {}, 1)
        mock_executor.running.add(key)
        mock_executor.batch.describe_jobs.return_value = {
            "jobs": [{"jobId": ARN1, "status": "FAILED", "container": {"exitCode": os.EX_TEMPFAIL}}]
        }

        mock_executor.sync_running_jobs()

        assert not mock_executor.active_workers.id_to_key
        assert key in mock_executor.running
        assert not mock_executor.get_event_buffer()
        assert [job.key for job in mock_executor.pending_jobs] == ([] if is_callback else [key])

    @mock.patch(
        "airflow.providers.amazon.aws.executors.batch.batch_executor.AwsBatchExecutor.running_state",
        autospec=True,
    )
    def test_task_sdk_callback_with_queue(self, running_state_mock, mock_airflow_key, mock_executor):
        """Test task sdk execution for callbacks with queue from end-to-end."""
        from airflow.executors.workloads import ExecuteCallback
        from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

        workload = mock.Mock(spec=ExecuteCallback)
        workload.callback = mock.Mock(spec=CallbackDTO)
        workload.callback.key = mock_airflow_key()
        workload.callback.data = {"queue": "fast-queue"}
        workload.callback.fetch_method = CallbackFetchMethod.IMPORT_PATH
        workload.key = workload.callback.key
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_CALLBACK

        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}

        assert mock_executor.queued_callbacks[workload.callback.key] == workload
        assert len(mock_executor.pending_jobs) == 0
        assert len(mock_executor.running) == 0
        mock_executor._process_workloads([workload])
        assert len(mock_executor.queued_callbacks) == 0
        assert len(mock_executor.running) == 1
        assert workload.callback.key in mock_executor.running
        assert len(mock_executor.pending_jobs) == 1
        assert mock_executor.pending_jobs[0].queue == "fast-queue"

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    @mock.patch(
        "airflow.providers.amazon.aws.executors.batch.batch_executor.AwsBatchExecutor.running_state",
        autospec=True,
    )
    def test_task_sdk_connection_test(self, running_state_mock, mock_executor):
        from airflow.executors.workloads import TestConnection

        workload = TestConnection(
            connection_test_id=uuid4(),
            connection_id="test_conn",
            timeout=60,
            queue="ct-queue",
            token="test_token",
        )
        key = workload.key
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            queued = mock_executor.executor_queues[WorkloadType.TEST_CONNECTION]
        else:
            queued = mock_executor.queued_connection_tests

        mock_executor.queue_workload(workload, mock.Mock(spec=Session))
        mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}

        assert queued[key] is workload
        assert len(mock_executor.pending_jobs) == 0
        mock_executor._process_workloads([workload])
        assert key not in queued
        assert key in mock_executor.running
        assert len(mock_executor.pending_jobs) == 1
        assert mock_executor.pending_jobs[0].queue == "ct-queue"
        assert mock_executor.pending_jobs[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            workload.model_dump_json(),
        ]

        mock_executor.attempt_submit_jobs()

        mock_executor.batch.submit_job.assert_called_once()
        assert len(mock_executor.pending_jobs) == 0
        assert mock_executor.active_workers.id_to_key[ARN1] == key
        running_state_mock.assert_called_once_with(mock_executor, key, ARN1)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_fail_connection_test_drops_pending_job(self, mock_executor):
        from airflow.executors.workloads import TestConnection

        workload = TestConnection(
            connection_test_id=uuid4(),
            connection_id="test_conn",
            timeout=60,
            queue="ct-queue",
            token="test_token",
        )
        key = workload.key
        mock_executor.queue_workload(workload, mock.Mock(spec=Session))
        mock_executor._process_workloads([workload])
        assert len(mock_executor.pending_jobs) == 1

        mock_executor.fail_connection_test(key)

        assert len(mock_executor.pending_jobs) == 0
        assert key not in mock_executor.running
        mock_executor.attempt_submit_jobs()
        mock_executor.batch.submit_job.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_fail_connection_test_forgets_submitted_job(self, mock_executor):
        from airflow.executors.workloads import TestConnection

        workload = TestConnection(
            connection_test_id=uuid4(),
            connection_id="test_conn",
            timeout=60,
            queue="ct-queue",
            token="test_token",
        )
        key = workload.key
        mock_executor.batch.submit_job.return_value = {"jobId": ARN1, "jobName": "some-job-name"}
        mock_executor.queue_workload(workload, mock.Mock(spec=Session))
        mock_executor._process_workloads([workload])
        mock_executor.attempt_submit_jobs()
        assert mock_executor.active_workers.key_to_id[key] == ARN1

        mock_executor.fail_connection_test(key)

        assert len(mock_executor.active_workers) == 0
        assert mock_executor.active_workers.get_all_jobs() == []
        assert key not in mock_executor.running

    @mock.patch.object(
        batch_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_attempt_all_jobs_when_some_jobs_fail(self, _, mock_executor):
        """
        Test how jobs are tried when one job fails, but others pass.

        The expected behaviour is that in one sync() iteration, all the jobs are attempted
        exactly once. Successful jobs are removed from pending_jobs to active_workers, and
        failed jobs are added back to the pending_jobs queue to be run in the next iteration.
        """
        airflow_key = TaskInstanceKey("a", "b", "c", 1, -1)
        airflow_cmd1 = ["1", "2"]
        airflow_cmd2 = ["3", "4"]
        airflow_commands = [airflow_cmd1, airflow_cmd2]
        responses = [Exception("Failure 1"), {"jobId": "job-2"}]

        submit_job_args = {
            "jobDefinition": "some-job-def",
            "jobName": "some-job-name",
            "jobQueue": "some-job-queue",
            "containerOverrides": {
                "command": ["command"],
                "environment": [{"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"}],
            },
        }
        mock_executor.execute_async(airflow_key, airflow_cmd1)
        mock_executor.execute_async(airflow_key, airflow_cmd2)
        assert len(mock_executor.pending_jobs) == 2

        mock_executor.batch.submit_job.side_effect = responses
        mock_executor.attempt_submit_jobs()

        for i in range(2):
            submit_job_args["containerOverrides"]["command"] = airflow_commands[i]
            assert mock_executor.batch.submit_job.call_args_list[i].kwargs == submit_job_args
        assert len(mock_executor.pending_jobs) == 1
        assert mock_executor.pending_jobs[0].command == airflow_cmd1
        assert len(mock_executor.active_workers.get_all_jobs()) == 1

        # Add more tasks to pending_jobs. This simulates tasks being scheduled by Airflow
        airflow_cmd3 = ["5", "6"]
        airflow_cmd4 = ["7", "8"]
        airflow_commands.extend([airflow_cmd1, airflow_cmd3, airflow_cmd4])
        responses.extend([Exception("Failure 1"), {"jobId": "job-3"}, {"jobId": "job-4"}])
        mock_executor.execute_async(airflow_key, airflow_cmd3)
        mock_executor.execute_async(airflow_key, airflow_cmd4)
        assert len(mock_executor.pending_jobs) == 3

        mock_executor.attempt_submit_jobs()
        assert len(mock_executor.pending_jobs) == 1
        assert len(mock_executor.active_workers.get_all_jobs()) == 3

        for i in range(2, 5):
            submit_job_args["containerOverrides"]["command"] = airflow_commands[i]
            assert mock_executor.batch.submit_job.call_args_list[i].kwargs == submit_job_args
        assert len(mock_executor.pending_jobs) == 1
        assert mock_executor.pending_jobs[0].command == airflow_cmd1
        assert len(mock_executor.active_workers.get_all_jobs()) == 3

        airflow_commands.append(airflow_cmd1)
        responses.append(Exception("Failure 1"))

        mock_executor.attempt_submit_jobs()
        submit_job_args["containerOverrides"]["command"] = airflow_commands[0]
        assert mock_executor.batch.submit_job.call_args_list[5].kwargs == submit_job_args
        if airflow_version >= (2, 10, 0):
            log_record = mock_executor._task_event_logs[0]
            assert log_record.event == "batch job submit failure"

    @mock.patch.object(
        batch_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_attempt_all_jobs_when_jobs_fail(self, _, mock_executor):
        """
        Test job retry behaviour when jobs fail validation.

        Test that when a job fails with a client sided exception, all the jobs are
        attempted once. If all jobs fail, then the length of pending tasks should not change,
        until all the tasks have been attempted the maximum number of times.
        """
        airflow_key = TaskInstanceKey("a", "b", "c", 1, -1)
        airflow_cmd1 = ["1", "2"]
        airflow_cmd2 = ["3", "4"]
        commands = [airflow_cmd1, airflow_cmd2]
        failures = [Exception("Failure 1"), Exception("Failure 2")]
        submit_job_args = {
            "containerOverrides": {
                "command": ["command"],
                "environment": [{"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"}],
            },
            "jobDefinition": "some-job-def",
            "jobName": "some-job-name",
            "jobQueue": "some-job-queue",
        }
        mock_executor.execute_async(airflow_key, airflow_cmd1)
        mock_executor.execute_async(airflow_key, airflow_cmd2)
        assert len(mock_executor.pending_jobs) == 2

        mock_executor.batch.submit_job.side_effect = failures
        mock_executor.attempt_submit_jobs()

        for i in range(2):
            submit_job_args["containerOverrides"]["command"] = commands[i]
            assert mock_executor.batch.submit_job.call_args_list[i].kwargs == submit_job_args
        assert len(mock_executor.pending_jobs) == 2

        mock_executor.batch.submit_job.side_effect = failures
        mock_executor.attempt_submit_jobs()
        for i in range(2):
            submit_job_args["containerOverrides"]["command"] = commands[i]
            assert mock_executor.batch.submit_job.call_args_list[i].kwargs == submit_job_args
        assert len(mock_executor.pending_jobs) == 2

        mock_executor.batch.submit_job.side_effect = failures
        mock_executor.attempt_submit_jobs()
        if VersionInfo.parse(str(airflow_version)) >= (2, 10, 0):
            events = [(x.event, x.task_id, x.try_number) for x in mock_executor._task_event_logs]
            assert events == [("batch job submit failure", "b", 1)] * 2

    def test_attempt_submit_jobs_failure(self, mock_executor):
        mock_executor.batch.submit_job.side_effect = NoCredentialsError()
        mock_executor.execute_async(mock.Mock(spec=TaskInstanceKey), "airflow_cmd")
        assert len(mock_executor.pending_jobs) == 1
        with pytest.raises(NoCredentialsError, match="Unable to locate credentials"):
            mock_executor.attempt_submit_jobs()
        assert len(mock_executor.active_workers.get_all_jobs()) == 0
        assert len(mock_executor.pending_jobs) == 1
        mock_resp = {
            "Error": {
                "Code": "ExpiredTokenException",
                "Message": "Expired token error",
            },
        }
        mock_executor.batch.submit_job.side_effect = ClientError(mock_resp, "test_submit_jobs")
        with pytest.raises(ClientError, match="Expired token error"):
            mock_executor.attempt_submit_jobs()
        assert len(mock_executor.active_workers.get_all_jobs()) == 0
        assert len(mock_executor.pending_jobs) == 1

    @mock.patch.object(
        batch_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_task_retry_on_api_failure(self, _, mock_executor, caplog):
        """Test API failure retries"""
        airflow_keys = [
            TaskInstanceKey("dag", "task1", "run", 1, -1),
            TaskInstanceKey("dag", "task2", "run", 1, -1),
        ]
        airflow_cmds = [["1", "2"], ["3", "4"]]

        mock_executor.execute_async(airflow_keys[0], airflow_cmds[0])
        mock_executor.execute_async(airflow_keys[1], airflow_cmds[1])
        assert len(mock_executor.pending_jobs) == 2
        jobs = [
            {
                "jobName": "job-1",
                "jobId": "job-1",
                "status": "FAILED",
                "statusReason": "Test Failure for job1",
            },
            {
                "jobName": "job-2",
                "jobId": "job-2",
                "status": "FAILED",
                "statusReason": "Test Failure for job2",
            },
        ]
        mock_executor.batch.describe_jobs.return_value = {"jobs": jobs}
        mock_executor.batch.submit_job.side_effect = [
            {"jobId": "job-1"},
            {"jobId": "job-2"},
            {"jobId": "job-1"},
            {"jobId": "job-2"},
            {"jobId": "job-1"},
            {"jobId": "job-2"},
        ]
        mock_executor.attempt_submit_jobs()

        assert len(mock_executor.active_workers.get_all_jobs()) == 2
        assert len(mock_executor.pending_jobs) == 0

        mock_executor.sync_running_jobs()
        for i in range(2):
            assert (
                f"Airflow workload {airflow_keys[i]} failed due to {jobs[i]['statusReason']}. Failure 1 out of {mock_executor.max_submit_job_attempts} occurred on {jobs[i]['jobId']}. Rescheduling."
                in caplog.messages[i]
            )

        caplog.clear()
        mock_executor.attempt_submit_jobs()
        mock_executor.sync_running_jobs()
        for i in range(2):
            assert (
                f"Airflow workload {airflow_keys[i]} failed due to {jobs[i]['statusReason']}. Failure 2 out of {mock_executor.max_submit_job_attempts} occurred on {jobs[i]['jobId']}. Rescheduling."
                in caplog.messages[i]
            )

        caplog.clear()
        mock_executor.attempt_submit_jobs()
        mock_executor.sync_running_jobs()
        for i in range(2):
            assert (
                f"Airflow workload {airflow_keys[i]} has failed a maximum of {mock_executor.max_submit_job_attempts} times. Marking as failed"
                in caplog.text
            )

    @mock.patch(
        "airflow.providers.amazon.aws.executors.batch.batch_executor.exponential_backoff_retry", autospec=True
    )
    def test_sync_unhealthy_boto_connection(self, mock_exponentional_backoff_retry, mock_executor):
        mock_exponentional_backoff_retry.return_value = None
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sync()
        mock_exponentional_backoff_retry.assert_called_once()
        assert mock_executor.IS_BOTO_CONNECTION_HEALTHY is False

    def test_sync_running_jobs_no_jobs(self, mock_executor, caplog):
        caplog.set_level("DEBUG")
        assert len(mock_executor.active_workers.get_all_jobs()) == 0
        mock_executor.sync_running_jobs()
        assert "No active Airflow workloads, skipping sync" in caplog.messages[0]

    def test_sync_client_error(self, mock_executor, caplog):
        mock_executor.execute_async(mock.Mock(spec=TaskInstanceKey), "airflow_cmd")
        assert len(mock_executor.pending_jobs) == 1
        mock_resp = {
            "Error": {
                "Code": "ExpiredTokenException",
                "Message": "Expired token error",
            },
        }
        caplog.set_level("WARNING")
        mock_executor.batch.submit_job.side_effect = ClientError(mock_resp, "test-sync")
        mock_executor.sync()
        assert "AWS credentials are either missing or expired" in caplog.messages[0]

    def test_sync_exception(self, mock_executor, caplog):
        mock_executor.active_workers.add_job(
            job_id="job_id",
            airflow_workload_key="airflow_key",
            airflow_cmd="command",
            queue="queue",
            exec_config={},
            attempt_number=1,
        )
        assert len(mock_executor.active_workers.get_all_jobs()) == 1
        caplog.set_level("ERROR")
        mock_executor.batch.describe_jobs.side_effect = Exception("test-exception")
        mock_executor.sync()
        assert f"Failed to sync {mock_executor.__class__.__name__}" in caplog.messages[0]

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync(self, success_mock, fail_mock, mock_airflow_key, mock_executor):
        """Test sync from end-to-end. Mocks a successful job & makes sure it's removed"""
        self._mock_sync(executor=mock_executor, airflow_key=mock_airflow_key())
        mock_executor.sync()

        mock_executor.batch.describe_jobs.assert_called_once()

        # task is not stored in active workers
        assert len(mock_executor.active_workers) == 0
        # Task is immediately succeeded
        success_mock.assert_called_once()
        assert fail_mock.call_count == 0

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    @mock.patch.object(
        batch_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_failed_sync(self, _, success_mock, fail_mock, mock_airflow_key, mock_executor):
        """Test failure states"""
        self._mock_sync(
            executor=mock_executor,
            airflow_key=mock_airflow_key(),
            status="FAILED",
            attempt_number=2,
        )

        mock_executor.sync()

        mock_executor.batch.describe_jobs.assert_called_once()

        # task is not stored in active workers
        assert len(mock_executor.active_workers) == 0
        # Task is immediately failed
        fail_mock.assert_called_once()
        assert success_mock.call_count == 0

    @staticmethod
    def _describe_jobs_response(*job_id_status_pairs: tuple[str, str]) -> dict:
        return {
            "jobs": [
                {
                    "jobName": "some-job-name",
                    "jobId": job_id,
                    "jobQueue": "some-job-queue",
                    "status": status,
                    "statusReason": "",
                    "createdAt": dt.datetime.now().timestamp(),
                    "jobDefinition": "some-job-def",
                }
                for job_id, status in job_id_status_pairs
            ]
        }

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_evicts_job_that_cannot_be_synced(self, success_mock, fail_mock, mock_executor):
        """
        An error while handling one job must evict that job and fail its workload,
        without blocking the handling of the remaining jobs in the same cycle.
        """
        poisoned_key = mock.Mock(spec=TaskInstanceKey)
        healthy_key = mock.Mock(spec=TaskInstanceKey)
        for job_id, key in (("001", poisoned_key), ("002", healthy_key)):
            mock_executor.active_workers.add_job(
                job_id=job_id,
                airflow_workload_key=key,
                airflow_cmd="airflow_cmd",
                queue="queue",
                exec_config={},
                attempt_number=1,
            )
        # Partially cleaned bookkeeping (e.g. left behind by a duplicate submission for
        # the same workload key) makes pop_by_id raise KeyError for this job forever.
        del mock_executor.active_workers.key_to_id[poisoned_key]
        mock_executor.batch.describe_jobs.return_value = self._describe_jobs_response(
            ("001", "SUCCEEDED"), ("002", "SUCCEEDED")
        )

        mock_executor.sync_running_jobs()

        fail_mock.assert_called_once_with(ANY, poisoned_key)
        success_mock.assert_called_once_with(ANY, healthy_key)
        assert len(mock_executor.active_workers) == 0
        assert mock_executor.active_workers.get_all_jobs() == []

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    def test_sync_eviction_survives_fail_raising(self, fail_mock, mock_executor, mock_airflow_key):
        """Even fail() blowing up during eviction must not leave the job tracked."""
        airflow_key = mock_airflow_key()
        mock_executor.active_workers.add_job(
            job_id="001",
            airflow_workload_key=airflow_key,
            airflow_cmd="airflow_cmd",
            queue="queue",
            exec_config={},
            attempt_number=1,
        )
        del mock_executor.active_workers.key_to_id[airflow_key]
        mock_executor.batch.describe_jobs.return_value = self._describe_jobs_response(("001", "SUCCEEDED"))
        fail_mock.side_effect = RuntimeError("fail() also broken")

        mock_executor.sync_running_jobs()

        assert mock_executor.active_workers.get_all_jobs() == []
        assert "001" not in mock_executor.active_workers.id_to_key

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_eviction_fails_workload_already_removed_from_collection(
        self, success_mock, fail_mock, mock_executor, mock_airflow_key
    ):
        """
        When the error strikes after pop_by_id() already removed the job (here success()
        itself raising), the collection can no longer resolve the workload key, so the
        key snapshotted before handling must be used to fail the workload instead of
        leaving it with no terminal state.
        """
        airflow_key = mock_airflow_key()
        mock_executor.active_workers.add_job(
            job_id="001",
            airflow_workload_key=airflow_key,
            airflow_cmd="airflow_cmd",
            queue="queue",
            exec_config={},
            attempt_number=1,
        )
        mock_executor.batch.describe_jobs.return_value = self._describe_jobs_response(("001", "SUCCEEDED"))
        success_mock.side_effect = RuntimeError("state change failed")

        mock_executor.sync_running_jobs()

        fail_mock.assert_called_once_with(ANY, airflow_key)
        assert mock_executor.active_workers.get_all_jobs() == []
        assert airflow_key not in mock_executor.active_workers.key_to_id

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_reraises_credential_errors_instead_of_evicting(
        self, success_mock, fail_mock, mock_executor, mock_airflow_key
    ):
        """
        Credential problems are executor-wide, not job-specific: they must propagate to
        sync()'s connection handling rather than evict the job they happened to surface on.
        """
        airflow_key = mock_airflow_key()
        mock_executor.active_workers.add_job(
            job_id="001",
            airflow_workload_key=airflow_key,
            airflow_cmd="airflow_cmd",
            queue="queue",
            exec_config={},
            attempt_number=1,
        )
        mock_executor.batch.describe_jobs.return_value = self._describe_jobs_response(("001", "SUCCEEDED"))
        success_mock.side_effect = ClientError(
            {"Error": {"Code": "ExpiredTokenException", "Message": "token expired"}}, "SomeBotoOperation"
        )

        with pytest.raises(ClientError):
            mock_executor.sync_running_jobs()

        fail_mock.assert_not_called()

    @mock.patch.object(AwsBatchExecutor, "attempt_submit_jobs", autospec=True)
    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    def test_sync_submits_pending_jobs_despite_poisoned_job(
        self, fail_mock, attempt_submit_jobs_mock, mock_executor, mock_airflow_key
    ):
        """
        The reported production impact: a job that deterministically errors during sync
        used to abort sync() before attempt_submit_jobs(), halting all task submission
        until a scheduler restart.
        """
        airflow_key = mock_airflow_key()
        mock_executor.active_workers.add_job(
            job_id="001",
            airflow_workload_key=airflow_key,
            airflow_cmd="airflow_cmd",
            queue="queue",
            exec_config={},
            attempt_number=1,
        )
        del mock_executor.active_workers.key_to_id[airflow_key]
        mock_executor.batch.describe_jobs.return_value = self._describe_jobs_response(("001", "SUCCEEDED"))

        mock_executor.sync()

        attempt_submit_jobs_mock.assert_called_once()

    def test_start_failure_with_invalid_permissions(self, set_env_vars):
        executor = AwsBatchExecutor()

        # Replace boto3 Batch client with mock.
        batch_mock = mock.Mock(spec=executor.batch)
        batch_mock.describe_jobs.return_value = {}
        executor.batch = batch_mock

        mock_resp = {
            "Error": {
                "Code": "AccessDeniedException",
                "Message": "is not authorized to perform: batch:DescribeJobs on resource:",
            }
        }
        batch_mock.describe_jobs.side_effect = ClientError(mock_resp, "DescribeJobs")

        executor.batch = batch_mock

        with pytest.raises(AirflowException, match=mock_resp["Error"]["Message"]):
            executor.start()

    def test_start_success(self, set_env_vars, caplog):
        executor = AwsBatchExecutor()

        # Replace boto3 Batch client with mock.
        batch_mock = mock.Mock(spec=executor.batch)
        batch_mock.describe_jobs.return_value = {}
        executor.batch = batch_mock

        caplog.clear()
        with caplog.at_level(logging.DEBUG):
            executor.start()

        assert "succeeded" in caplog.text

    def test_health_check_failure(self, mock_executor, set_env_vars):
        mock_executor.batch.describe_jobs.side_effect = Exception("Test_failure")
        executor = AwsBatchExecutor()
        batch_mock = mock.Mock(spec=executor.batch)
        batch_mock.describe_jobs.side_effect = Exception("Test_failure")
        executor.batch = batch_mock

        with pytest.raises(Exception, match="Test_failure"):
            executor.start()

    def test_start_health_check_config(self, set_env_vars):
        executor = AwsBatchExecutor()

        # Replace boto3 Batch client with mock.
        batch_mock = mock.Mock(spec=executor.batch)
        batch_mock.describe_jobs.side_effect = {}
        executor.batch = batch_mock

        env_var_key = f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.CHECK_HEALTH_ON_STARTUP}".upper()
        with mock.patch.dict(os.environ, {env_var_key: "False"}):
            executor.start()

        batch_mock.describe_jobs.assert_not_called()

    def test_terminate(self, mock_airflow_key, mock_executor):
        """Test that executor can shut everything down; forcing all tasks to unnaturally exit"""
        self._mock_sync(executor=mock_executor, airflow_key=mock_airflow_key(), status="FAILED")

        mock_executor.terminate()
        mock_executor.batch.terminate_job.assert_called_once()

    def test_terminate_failure(self, mock_executor, caplog):
        mock_executor.active_workers.add_job(
            job_id="job_id",
            airflow_workload_key="airflow_key",
            airflow_cmd="command",
            queue="queue",
            exec_config={},
            attempt_number=1,
        )
        assert len(mock_executor.active_workers.get_all_jobs()) == 1
        caplog.set_level("ERROR")
        mock_executor.batch.terminate_job.side_effect = Exception("test-exception")
        mock_executor.terminate()
        assert f"Failed to terminate {mock_executor.__class__.__name__}" in caplog.messages[0]

    def test_end(self, mock_airflow_key, mock_executor):
        """The end() function should call sync 3 times, and the task should fail on the 3rd call"""
        self.sync_call_count = 0
        sync_func = mock_executor.sync
        self._mock_sync(executor=mock_executor, airflow_key=mock_airflow_key(), status="RUNNING")

        def sync_mock():
            """This is to count the number of times sync is called. On the 3rd time, mock the job to fail"""
            if self.sync_call_count >= 2:
                self._mock_sync(executor=mock_executor, airflow_key=mock_airflow_key(), status="FAILED")
            sync_func()
            self.sync_call_count += 1

        mock_executor.sync = sync_mock
        self._mock_sync(executor=mock_executor, airflow_key=mock_airflow_key(), status="RUNNING")
        mock_executor.end(heartbeat_interval=0)
        assert self.sync_call_count == 3
        mock_executor.sync = sync_func

    def _mock_sync(
        self,
        executor: AwsBatchExecutor,
        airflow_key: str,
        job_id: str = MOCK_JOB_ID,
        status: str = "SUCCEEDED",
        status_reason: str = "",
        attempt_number: int = 0,
    ):
        """
        This function is not mocking sync so much as it is preparing for
        sync to be called. It adds a job to active_workers and mocks the describe_jobs API call.
        """
        executor.active_workers.add_job(
            job_id=job_id,
            airflow_workload_key=airflow_key,
            airflow_cmd="airflow_cmd",
            queue="queue",
            exec_config={},
            attempt_number=attempt_number,
        )

        after_batch_job = {
            "jobName": "some-job-queue",
            "jobId": job_id,
            "jobQueue": "some-job-queue",
            "status": status,
            "statusReason": status_reason,
            "createdAt": dt.datetime.now().timestamp(),
            "jobDefinition": "some-job-def",
        }
        executor.batch.describe_jobs.return_value = {"jobs": [after_batch_job]}

    def test_try_adopt_task_instances(self, mock_executor):
        """Test that executor can adopt orphaned task instances from a SchedulerJob shutdown event."""
        mock_executor.batch.describe_jobs.return_value = {
            "jobs": [
                {"jobId": "001", "status": "SUCCEEDED"},
                {"jobId": "002", "status": "SUCCEEDED"},
            ],
        }

        orphaned_tasks = [
            mock.Mock(spec=TaskInstance),
            mock.Mock(spec=TaskInstance),
            mock.Mock(spec=TaskInstance),
        ]
        orphaned_tasks[0].external_executor_id = "001"  # Matches a running task_arn
        orphaned_tasks[1].external_executor_id = "002"  # Matches a running task_arn
        orphaned_tasks[2].external_executor_id = None  # One orphaned task has no external_executor_id

        for idx, task in enumerate(orphaned_tasks):
            task.try_number = 1
            task.key = mock.Mock(spec=TaskInstanceKey)
            task.queue = "default"
            task.executor_config = {}
            task.id = uuid4()
            task.dag_version_id = uuid4()
            task.task_id = f"task_{idx}"
            task.dag_id = "test_dag"
            task.run_id = "test_run"
            task.hostname = "host"
            task.map_index = -1
            task.region_id = UUID(int=0)
            task.region_index = -1
            task.pool_slots = 1
            task.priority_weight = 1
            task.context_carrier = {}
            task.queued_dttm = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
            task.dag_model = mock.Mock(spec=["bundle_name", "relative_fileloc"])
            task.dag_model.bundle_name = "test_bundle"
            task.dag_model.relative_fileloc = "test_dag.py"
            task.dag_version = mock.Mock(spec=["version_data"], version_data=None)
            task.dag_run = mock.Mock(spec=["bundle_version", "context_carrier", "created_dag_version"])
            task.dag_run.bundle_version = "1.0.0"
            # ExecuteTask.make() sources version_data from the run's pinned version.
            task.dag_run.created_dag_version = mock.Mock(
                spec=["bundle_version", "version_data"], bundle_version="1.0.0", version_data=None
            )
            task.dag_run.context_carrier = {}

            if not AIRFLOW_V_3_0_PLUS:
                task.command_as_list.return_value = [
                    "airflow",
                    "tasks",
                    "run",
                    "dag",
                    f"task_{idx}",
                    "2024-01-01",
                ]

        with contextlib.ExitStack() as stack:
            # Newer Airflow versions look up the task log address through the task instance's session, which
            # the mocks do not have. Older versions have no such lookup: the import fails, nothing is patched.
            with contextlib.suppress(ImportError):
                from airflow.utils.log.task_log_address import TaskLogContext

                stack.enter_context(
                    mock.patch("airflow.executors.workloads.task.object_session", autospec=True)
                )
                stack.enter_context(
                    mock.patch(
                        "airflow.utils.log.task_log_address.prepare_task_log_contexts",
                        autospec=True,
                        side_effect=lambda tis, **_: {
                            ti.id: TaskLogContext(
                                filename_template="{dag_id}/{run_id}/{task_id}/{try_number}.log",
                                logical_date="",
                                data_interval_start="",
                                data_interval_end="",
                            )
                            for ti in tis
                        },
                    )
                )
            not_adopted_tasks = mock_executor.try_adopt_task_instances(orphaned_tasks)

        mock_executor.batch.describe_jobs.assert_called_once()
        # Two of the three tasks should be adopted.
        assert len(orphaned_tasks) - 1 == len(mock_executor.active_workers)
        # The remaining one task is unable to be adopted.
        assert len(not_adopted_tasks) == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    def test_serialize_workload_to_command(self, mock_executor):
        """Test that _serialize_workload_to_command properly serializes a Task SDK workload."""
        from airflow.executors.workloads import ExecuteTask

        workload = mock.Mock(spec=ExecuteTask)
        ser_workload = json.dumps({"test_key": "test_value"})
        workload.model_dump_json.return_value = ser_workload

        command = mock_executor._serialize_workload_to_command(workload)

        assert command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            ser_workload,
        ]
        workload.model_dump_json.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    @mock.patch("airflow.executors.workloads.ExecuteTask", autospec=True)
    def test_build_task_command_airflow3(self, mock_execute_task_class, mock_executor):
        """Test _build_task_command for Airflow 3.x+ using Task SDK."""
        mock_ti = mock.Mock(spec=TaskInstance)
        ser_workload = json.dumps({"task": "data"})
        mock_workload = mock.Mock(spec=["model_dump_json"])
        mock_workload.model_dump_json.return_value = ser_workload
        mock_execute_task_class.make.return_value = mock_workload

        command = mock_executor._build_task_command(mock_ti)

        mock_execute_task_class.make.assert_called_once_with(mock_ti)
        assert command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            ser_workload,
        ]

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 2.x")
    def test_build_task_command_airflow2(self, mock_executor):
        """Test _build_task_command for Airflow 2.x using command_as_list."""
        mock_ti = mock.Mock(spec=TaskInstance)
        expected_command = ["airflow", "tasks", "run", "dag_id", "task_id", "execution_date"]
        mock_ti.command_as_list.return_value = expected_command

        command = mock_executor._build_task_command(mock_ti)

        mock_ti.command_as_list.assert_called_once()
        assert command == expected_command

    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Multi-team support requires Airflow 3.1+")
    def test_team_config(self):
        """Test that the executor uses team-specific configuration when provided via self.conf."""
        # Team name to be used throughout
        team_name = "team_a"
        # Patch environment to include two sets of configs for the Batch executor. One that is related to a
        # team and one that is not. Then we will create two executors (one with a team and one without) and
        # ensure the correct configs are used.
        config_overrides = [
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.JOB_QUEUE}", "some-job-queue"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.JOB_DEFINITION}", "some-job-def"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.JOB_NAME}", "some-job-name"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.REGION_NAME}", "us-west-1"),
            # team Config
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.JOB_QUEUE}",
                "team_a_job_queue",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.JOB_DEFINITION}",
                "team_a_job_def",
            ),
            (f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.JOB_NAME}", "team_a_job_name"),
            (f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.REGION_NAME}", "us-west-2"),
        ]
        with patch("os.environ", {key.upper(): value for key, value in config_overrides}):
            team_executor = AwsBatchExecutor(team_name=team_name)
            submit_kwargs = batch_executor_config.build_submit_kwargs(team_executor.conf)

            assert submit_kwargs["jobQueue"] == "team_a_job_queue"
            assert submit_kwargs["jobDefinition"] == "team_a_job_def"
            assert submit_kwargs["jobName"] == "team_a_job_name"

            # Now create an executor without a team and ensure the non-team configs are used.
            non_team_executor = AwsBatchExecutor()
            submit_kwargs = batch_executor_config.build_submit_kwargs(non_team_executor.conf)

            assert submit_kwargs["jobQueue"] == "some-job-queue"
            assert submit_kwargs["jobDefinition"] == "some-job-def"
            assert submit_kwargs["jobName"] == "some-job-name"

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(None, {}, id="without_team"),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS, reason="Multi-team support requires Airflow 3.1+"
                ),
            ),
        ],
    )
    @mock.patch.object(batch_executor.Stats, "timer", autospec=True)
    def test_try_adopt_task_instances_emits_team_name_tag(
        self, mock_timer, mock_executor, team_name, expected_tags
    ):
        """Test that the adopt task instances duration metric is tagged with the team name."""
        mock_executor.team_name = team_name

        mock_executor.try_adopt_task_instances([])

        mock_timer.assert_called_once_with("batch_executor.adopt_task_instances.duration", tags=expected_tags)


class TestBatchExecutorConfig:
    @staticmethod
    def _unset_conf():
        for env in os.environ:
            if env.startswith(f"AIRFLOW__{CONFIG_GROUP_NAME.upper()}__"):
                os.environ.pop(env)

    def teardown_method(self) -> None:
        self._unset_conf()

    @pytest.mark.skipif(
        RUNNING_TESTS_AGAINST_AIRFLOW_PACKAGES,
        reason="Config defaults are validated against provider.yaml so this test "
        "should only run when tests are run from sources",
    )
    def test_validate_config_defaults(self):
        """Assert that the defaults stated in the config.yml file match those in utils.CONFIG_DEFAULTS."""
        from airflow.providers.amazon import __file__ as provider_path

        config_filename = os.path.join(os.path.dirname(provider_path), "provider.yaml")

        with open(config_filename) as config:
            options = yaml.safe_load(config)["config"][CONFIG_GROUP_NAME]["options"]
            file_defaults = {
                option: default for (option, value) in options.items() if (default := value.get("default"))
            }

        assert len(file_defaults) == len(CONFIG_DEFAULTS)
        for key in file_defaults.keys():
            assert file_defaults[key] == CONFIG_DEFAULTS[key]

    @pytest.mark.parametrize(
        "bad_config",
        [
            pytest.param({"command": "bad_robot"}, id="executor_config_can_not_overwrite_command"),
        ],
    )
    def test_executor_config_exceptions(self, bad_config, mock_executor):
        with pytest.raises(ValueError, match='Executor Config should never override "command'):
            mock_executor.execute_async(mock_airflow_key, mock_cmd, executor_config=bad_config)

    def test_config_defaults_are_applied(self):
        submit_kwargs = batch_executor_config.build_submit_kwargs(conf)
        found_keys = {convert_camel_to_snake(key): key for key in submit_kwargs.keys()}

        for expected_key, expected_value in CONFIG_DEFAULTS.items():
            # these config options are used by the executor,
            # but are not expected to appear in the submit_kwargs.
            if expected_key in [
                AllBatchConfigKeys.AWS_CONN_ID,
                AllBatchConfigKeys.CHECK_HEALTH_ON_STARTUP,
                AllBatchConfigKeys.MAX_SUBMIT_JOB_ATTEMPTS,
                AllBatchConfigKeys.SUBMIT_JOB_KWARGS,
                AllBatchConfigKeys.REGION_NAME,
            ]:
                assert expected_key not in found_keys.keys()
            else:
                assert expected_key in found_keys.keys()
                assert expected_value == submit_kwargs[found_keys[expected_key]]

    def test_verify_tags_are_used_as_provided(self):
        """Confirm that the ``tags`` provided are not converted to camelCase."""
        templated_tags = {"Apache": "Airflow"}

        provided_run_submit_kwargs = {
            "tags": templated_tags,  # The user should be allowed to pass arbitrary submit_job args
        }

        run_submit_kwargs_env_key = (
            f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.SUBMIT_JOB_KWARGS}".upper()
        )
        os.environ[run_submit_kwargs_env_key] = json.dumps(provided_run_submit_kwargs)
        submit_kwargs = batch_executor_config.build_submit_kwargs(conf)

        # Verify that tag names are exempt from the camel-case conversion.
        assert submit_kwargs["tags"] == templated_tags

    @pytest.mark.parametrize(
        ("submit_job_kwargs", "match"),
        [
            ({"nodeOverrides": {}}, "Multi-node jobs are not currently supported."),
            ({"eksPropertiesOverride": {}}, "Eks jobs are not currently supported."),
        ],
    )
    def test_rejects_unsupported_submit_job_kwargs(self, submit_job_kwargs, match):
        submit_job_kwargs_env_key = (
            f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.SUBMIT_JOB_KWARGS}".upper()
        )
        os.environ[submit_job_kwargs_env_key] = json.dumps(submit_job_kwargs)

        with pytest.raises(KeyError, match=match):
            batch_executor_config.build_submit_kwargs(conf)

    @pytest.mark.parametrize(
        ("submit_job_kwargs", "exec_config", "expected_result"),
        [
            # No input submit_job_kwargs or executor overrides
            (
                {},
                {},
                {
                    "jobDefinition": "some-job-def",
                    "jobQueue": "some-job-queue",
                    "jobName": "some-job-name",
                    "containerOverrides": {
                        "command": ["command"],
                        "environment": [{"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"}],
                    },
                },
            ),
            # submit_job_kwargs provided, not exec_config
            (
                {
                    "shareIdentifier": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "containerOverrides": {
                        "memory": 500,
                        "vcpus": 10,
                        "environment": [{"name": "X", "value": "Y"}],
                    },
                },
                {},
                {
                    "shareIdentifier": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "jobDefinition": "some-job-def",
                    "jobQueue": "some-job-queue",
                    "jobName": "some-job-name",
                    "containerOverrides": {
                        "command": ["command"],
                        "memory": 500,
                        "vcpus": 10,
                        "environment": [
                            {"name": "X", "value": "Y"},
                            # Added by the batch executor
                            {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"},
                        ],
                    },
                },
            ),
            # exec_config provided, no submit_job_kwargs
            (
                {},
                {
                    "shareIdentifier": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "containerOverrides": {
                        "memory": 500,
                        "vcpus": 10,
                        "environment": [{"name": "X", "value": "Y"}],
                    },
                },
                {
                    "shareIdentifier": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "jobDefinition": "some-job-def",
                    "jobQueue": "some-job-queue",
                    "jobName": "some-job-name",
                    "containerOverrides": {
                        "command": ["command"],
                        "memory": 500,
                        "vcpus": 10,
                        "environment": [
                            {"name": "X", "value": "Y"},
                            # Added by the batch executor
                            {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"},
                        ],
                    },
                },
            ),
            # Both submit_job_kwargs and executor_config provided. The latter should override the former,
            # following a recursive python dict update strategy
            (
                {
                    "shareIdentifier": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "propagateTags": True,
                    "containerOverrides": {
                        "memory": 500,
                        "vcpus": 10,
                        "environment": [{"name": "X", "value": "Y"}],
                    },
                },
                {
                    "shareIdentifier": "Fish",
                    "tags": [{"key": "X", "value": "Y"}, {"key": "W", "value": "Z"}],
                    "containerOverrides": {
                        "memory": 300,
                        "environment": [{"name": "W", "value": "Z"}],
                    },
                },
                {
                    # tags and shareIdentifier are overridden by exec_config
                    "shareIdentifier": "Fish",
                    # List types overwrite entirely, as python dict update would do
                    "tags": [{"key": "X", "value": "Y"}, {"key": "W", "value": "Z"}],
                    # propagateTags remains since it is not a list type and not overridden by exec config
                    "propagateTags": True,
                    "jobDefinition": "some-job-def",
                    "jobQueue": "some-job-queue",
                    "jobName": "some-job-name",
                    "containerOverrides": {
                        "command": ["command"],
                        "memory": 300,
                        # vcpus is present because it is missing from the exec config
                        "vcpus": 10,
                        "environment": [
                            # Overridden list type
                            {"name": "W", "value": "Z"},  # Only new env vars present, overwritten
                            # Added by the batch executor
                            {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"},
                        ],
                    },
                },
            ),
        ],
    )
    def test_submit_job_kwargs_exec_config_overrides(
        self, set_env_vars, submit_job_kwargs, exec_config, expected_result
    ):
        submit_job_kwargs_env_key = (
            f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllBatchConfigKeys.SUBMIT_JOB_KWARGS}".upper()
        )
        os.environ[submit_job_kwargs_env_key] = json.dumps(submit_job_kwargs)

        mock_ti_key = mock.Mock(spec=TaskInstanceKey)
        command = ["command"]

        executor = AwsBatchExecutor()

        final_run_task_kwargs = executor._submit_job_kwargs(
            mock_ti_key, command, expected_result["jobQueue"], exec_config
        )

        assert final_run_task_kwargs == expected_result

    def test_short_import_path(self):
        from airflow.providers.amazon.aws.executors.batch import AwsBatchExecutor as AwsBatchExecutorShortPath

        assert AwsBatchExecutor is AwsBatchExecutorShortPath


@pytest.mark.skipif(not hasattr(BaseExecutor, "get_task_key"), reason="Requires executor UUID capability")
class TestTaskIdentity:
    @pytest.mark.parametrize(("native", "modern_queue"), [(True, True), (False, True), (False, False)])
    @pytest.mark.parametrize("success", [False, True])
    def test_task_results_preserve_submitted_identity(
        self, mock_executor, task_identity_workloads, monkeypatch, native, modern_queue, success
    ):
        monkeypatch.setattr(batch_executor, "AIRFLOW_V_3_4_PLUS", modern_queue)
        if not native:
            monkeypatch.setattr(AwsBatchExecutor, "supports_task_instance_uuid", False)
            task_identity_workloads[1].ti.try_number = 2
        keys = [TaskInstanceUuid(w.ti.id) if native else w.ti.key for w in task_identity_workloads]
        for workload in task_identity_workloads:
            mock_executor.queue_workload(workload, session=None)
        mock_executor._process_workloads(task_identity_workloads)
        assert mock_executor.running == set(keys)
        mock_executor.batch.submit_job.side_effect = [
            {"jobId": name, "jobName": "job"} for name in ("remote-a", "remote-b")
        ]
        mock_executor.attempt_submit_jobs()
        mock_executor.get_event_buffer()
        mock_executor.max_submit_job_attempts = 1
        mock_executor.batch.describe_jobs.return_value = {
            "jobs": [{"jobId": "remote-a", "status": "SUCCEEDED" if success else "FAILED"}]
        }
        mock_executor.sync_running_jobs()
        assert mock_executor.get_event_buffer() == {
            keys[0]: (
                TaskInstanceState.SUCCESS if success else TaskInstanceState.FAILED,
                None,
            )
        }
        assert mock_executor.running == {keys[1]}

    @pytest.mark.parametrize("native", [False, True])
    def test_adoption_captures_uuid_for_remote_task(
        self, mock_executor, task_identity_workloads, monkeypatch, native
    ):
        if not native:
            monkeypatch.setattr(AwsBatchExecutor, "supports_task_instance_uuid", False)
        source = task_identity_workloads[0].ti
        ti = mock.Mock(
            spec=TaskInstance,
            id=source.id,
            key=source.key,
            state=TaskInstanceState.RUNNING,
            try_number=source.try_number,
            queue="default",
            executor_config={},
        )
        ti.external_executor_id = "remote-a"
        expected_key = TaskInstanceUuid(ti.id) if native else ti.key
        mock_executor.batch.describe_jobs.return_value = {
            "jobs": [{"jobId": "remote-a", "status": "RUNNING"}]
        }
        with mock.patch.object(mock_executor, "_build_task_command", autospec=True, return_value=["command"]):
            assert mock_executor.try_adopt_task_instances([ti]) == []
        ti.id = uuid4()
        assert mock_executor.active_workers.id_to_key["remote-a"] == expected_key
        assert mock_executor.running == {expected_key}

    @pytest.mark.db_test
    def test_retry_does_not_adopt_previous_worker(self, mock_executor, create_task_instance, session):
        ti = create_task_instance(state=TaskInstanceState.RUNNING, external_executor_id="previous-worker")
        ti.task.retries = 1
        ti.try_number = 1
        ti.max_tries = 1
        session.commit()
        old_id = ti.id

        if AIRFLOW_V_3_4_PLUS:
            successor = ti.handle_failure("worker lost", session=session)
            history = session.get(TaskInstance, old_id)
            ti = successor
        else:
            ti.handle_failure("worker lost", session=session)
            session.refresh(ti)
            history = session.get(TaskInstanceHistory, old_id)

        assert ti.state == TaskInstanceState.UP_FOR_RETRY
        assert ti.id != old_id
        assert ti.try_number == 2
        assert ti.external_executor_id is None
        assert history.external_executor_id == "previous-worker"
        ti.state = TaskInstanceState.QUEUED
        session.flush()
        assert mock_executor.try_adopt_task_instances([ti]) == [ti]
        mock_executor.batch.describe_jobs.assert_not_called()
        assert not mock_executor.running
        assert not mock_executor.get_event_buffer()

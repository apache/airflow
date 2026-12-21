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
import re
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, wait
from functools import partial
from unittest import mock
from unittest.mock import ANY, patch
from uuid import UUID, uuid4

import pytest
import time_machine
import yaml
from botocore.exceptions import ClientError
from inflection import camelize
from semver import VersionInfo
from sqlalchemy.orm import Session

from airflow.executors.base_executor import BaseExecutor
from airflow.models import TaskInstance
from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.providers.amazon.aws.executors.ecs import ecs_executor, ecs_executor_config
from airflow.providers.amazon.aws.executors.ecs.boto_schema import BotoTaskSchema
from airflow.providers.amazon.aws.executors.ecs.ecs_executor import (
    CONFIG_GROUP_NAME,
    AllEcsConfigKeys,
    AwsEcsExecutor,
    EcsTaskCollection,
)
from airflow.providers.amazon.aws.executors.ecs.utils import (
    CONFIG_DEFAULTS,
    EcsExecutorTask,
    EcsQueuedTask,
    _recursive_flatten_dict,
    parse_assign_public_ip,
)
from airflow.providers.amazon.aws.hooks.ecs import EcsHook
from airflow.providers.common.compat.sdk import AirflowException, conf, timezone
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
from unit.amazon.aws.utils.boto_specs import get_client_class

if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid

    if not AIRFLOW_V_3_4_PLUS:
        from airflow.models.taskinstancehistory import TaskInstanceHistory

airflow_version = VersionInfo(*map(int, airflow_version_str.split(".")[:3]))

ARN1 = "arn1"
ARN2 = "arn2"
ARN3 = "arn3"
RUN_TASK_KWARGS = {
    "cluster": "some-cluster",
    "launchType": "FARGATE",
    "taskDefinition": "some-task-def",
    "platformVersion": "LATEST",
    "count": 1,
    "overrides": {
        "containerOverrides": [
            {
                "name": "container-name",
                "command": [""],
                "environment": [{"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"}],
            }
        ]
    },
    "networkConfiguration": {
        "awsvpcConfiguration": {
            "subnets": ["sub1", "sub2"],
            "securityGroups": ["sg1", "sg2"],
            "assignPublicIp": "DISABLED",
        }
    },
}


def mock_task(arn=ARN1, state=State.RUNNING):
    task = mock.Mock(spec=EcsExecutorTask, task_arn=arn)
    task.api_failure_count = 0
    task.get_task_state.return_value = state

    return task


# These first two fixtures look unusual.  For tests which do not care if the object
# returned by the fixture is unique, use it like a normal fixture.  If your test
# requires a unique value, then call it like a method.
#
# See `test_info_by_key` for an example of a test that requires two unique mocked queues.


@pytest.fixture(autouse=True)
def mock_airflow_key():
    def _key():
        return mock.Mock(spec=TaskInstanceKey)

    return _key


@pytest.fixture(autouse=True)
def mock_queue():
    def _queue():
        return mock.Mock(spec=str)

    return _queue


def _generate_mock_cmd():
    _mock = mock.MagicMock(spec=list)
    _mock.__len__.return_value = 3  # Simply some int greater than 1
    return _mock


# The following two fixtures look different because no existing test
# cares if they have unique values, so the same value is always used.
@pytest.fixture
def mock_cmd():
    return _generate_mock_cmd()


@pytest.fixture(autouse=True)
def mock_config():
    return mock.Mock(spec=dict)


@pytest.fixture
def set_env_vars():
    overrides: dict[tuple[str, str], str] = {
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.REGION_NAME): "us-west-1",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.CLUSTER): "some-cluster",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.CONTAINER_NAME): "container-name",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.TASK_DEFINITION): "some-task-def",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.LAUNCH_TYPE): "FARGATE",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.PLATFORM_VERSION): "LATEST",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.ASSIGN_PUBLIC_IP): "False",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.SECURITY_GROUPS): "sg1,sg2",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.SUBNETS): "sub1,sub2",
        (CONFIG_GROUP_NAME, AllEcsConfigKeys.MAX_RUN_TASK_ATTEMPTS): "3",
    }
    with conf_vars(overrides):
        yield


@pytest.fixture
def mock_executor(set_env_vars) -> AwsEcsExecutor:
    """Mock ECS to a repeatable starting state.."""
    executor = AwsEcsExecutor()
    executor.IS_BOTO_CONNECTION_HEALTHY = True

    # Replace boto3 ECS client with mock.
    ecs_mock = mock.Mock(spec=executor.ecs)
    run_task_ret_val = {"tasks": [{"taskArn": ARN1}], "failures": []}
    ecs_mock.run_task.return_value = run_task_ret_val
    executor.ecs = ecs_mock

    return executor


class TestEcsTaskCollection:
    """Tests EcsTaskCollection Class."""

    # You can't use a fixture in _setup_method unless you declare _setup_method to be a fixture itself.
    @pytest.fixture(autouse=True)
    def _setup_method(self, mock_airflow_key):
        # Create a new Collection and verify it is empty.
        self.collection = EcsTaskCollection()
        assert len(self.collection) == 0

        # Generate two mock keys and assert they are different.  If the value
        # of the key does not matter for a test, let it use the auto-fixture.
        self.key1 = mock_airflow_key()
        self.key2 = mock_airflow_key()
        assert self.key1 != self.key2

    def test_add_task(self, mock_cmd):
        # Add a task, verify that the collection has grown and the task arn matches.
        self.collection.add_task(mock_task(ARN1), self.key1, mock_queue, mock_cmd, mock_config, 1)
        assert len(self.collection) == 1
        assert self.collection.tasks[ARN1].task_arn == ARN1

        # Add a task, verify that the collection has grown and the task arn is not the same as the first.
        self.collection.add_task(mock_task(ARN2), self.key2, mock_queue, mock_cmd, mock_config, 1)
        assert len(self.collection) == 2
        assert self.collection.tasks[ARN2].task_arn == ARN2
        assert self.collection.tasks[ARN2].task_arn != self.collection.tasks[ARN1].task_arn

    def test_task_by_key(self, mock_cmd):
        self.collection.add_task(mock_task(), mock_airflow_key, mock_queue, mock_cmd, mock_config, 1)

        task = self.collection.task_by_key(mock_airflow_key)

        assert task == self.collection.tasks[ARN1]

    def test_task_by_arn(self, mock_cmd):
        self.collection.add_task(mock_task(), mock_airflow_key, mock_queue, mock_cmd, mock_config, 1)

        task = self.collection.task_by_arn(ARN1)

        assert task == self.collection.tasks[ARN1]

    def test_info_by_key(self, mock_queue, mock_cmd):
        self.collection.add_task(mock_task(ARN1), self.key1, queue1 := mock_queue(), mock_cmd, mock_config, 1)
        self.collection.add_task(mock_task(ARN2), self.key2, queue2 := mock_queue(), mock_cmd, mock_config, 1)
        assert queue1 != queue2

        task1_info = self.collection.info_by_key(self.key1)
        assert task1_info.queue == queue1
        assert task1_info.cmd == mock_cmd
        assert task1_info.config == mock_config

        task2_info = self.collection.info_by_key(self.key2)
        assert task2_info.queue == queue2
        assert task2_info.cmd == mock_cmd
        assert task2_info.config == mock_config

        assert task1_info != task2_info

    def test_get_all_arns(self, mock_cmd):
        self.collection.add_task(mock_task(ARN1), self.key1, mock_queue, mock_cmd, mock_config, 1)
        self.collection.add_task(mock_task(ARN2), self.key2, mock_queue, mock_cmd, mock_config, 1)

        assert self.collection.get_all_arns() == [ARN1, ARN2]

    def test_get_all_task_keys(self, mock_cmd):
        self.collection.add_task(mock_task(ARN1), self.key1, mock_queue, mock_cmd, mock_config, 1)
        self.collection.add_task(mock_task(ARN2), self.key2, mock_queue, mock_cmd, mock_config, 1)

        assert self.collection.get_all_task_keys() == [self.key1, self.key2]

    def test_pop_by_key(self, mock_cmd):
        self.collection.add_task(mock_task(ARN1), self.key1, mock_queue, mock_cmd, mock_config, 1)
        self.collection.add_task(mock_task(ARN2), self.key2, mock_queue, mock_cmd, mock_config, 1)
        task1_as_saved = self.collection.tasks[ARN1]

        assert len(self.collection) == 2
        task1_as_popped = self.collection.pop_by_key(self.key1)
        assert len(self.collection) == 1
        # Assert it returns the same task.
        assert task1_as_popped == task1_as_saved
        # Assert the popped task is removed.
        with pytest.raises(KeyError):
            assert self.collection.task_by_key(self.key1)
        # Assert the remaining task is task2.
        assert self.collection.task_by_key(self.key2)

    def test_update_task(self, mock_cmd):
        self.collection.add_task(
            initial_task := mock_task(), mock_airflow_key, mock_queue, mock_cmd, mock_config, 1
        )
        assert self.collection[ARN1] == initial_task
        self.collection.update_task(updated_task := mock_task())

        assert self.collection[ARN1] == updated_task
        assert initial_task != updated_task

    def test_failure_count(self, mock_cmd):
        # Create a new Collection and add a two tasks.
        self.collection.add_task(mock_task(ARN1), self.key1, mock_queue, mock_cmd, mock_config, 1)
        self.collection.add_task(mock_task(ARN2), self.key2, mock_queue, mock_cmd, mock_config, 1)

        # failure_count is set to attempt number, which is initialized as 1.
        assert self.collection.failure_count_by_key(self.key1) == 1
        for i in range(1, 5):
            self.collection.increment_failure_count(self.key1)
            assert self.collection.failure_count_by_key(self.key1) == i + 1
        assert self.collection.failure_count_by_key(self.key2) == 1


class TestEcsExecutorTask:
    """Tests the EcsExecutorTask DTO."""

    def test_repr(self):
        last_status = "QUEUED"
        desired_status = "SUCCESS"
        running_task = EcsExecutorTask(
            task_arn=ARN1, last_status=last_status, desired_status=desired_status, containers=[{}]
        )
        assert f"({ARN1}, {last_status}->{desired_status}, {running_task.get_task_state()})" == repr(
            running_task
        )

    def test_queued_tasks(self):
        """Tasks that are pending launch identified as 'queued'."""
        queued_tasks = [
            EcsExecutorTask(
                task_arn=ARN1, last_status="PROVISIONING", desired_status="RUNNING", containers=[{}]
            ),
            EcsExecutorTask(task_arn=ARN2, last_status="PENDING", desired_status="RUNNING", containers=[{}]),
            EcsExecutorTask(
                task_arn=ARN3, last_status="ACTIVATING", desired_status="RUNNING", containers=[{}]
            ),
        ]
        for task in queued_tasks:
            assert task.get_task_state() == State.QUEUED

    def test_running_tasks(self):
        """Tasks that have been launched are identified as 'running'."""
        running_task = EcsExecutorTask(
            task_arn=ARN1, last_status="RUNNING", desired_status="RUNNING", containers=[{}]
        )
        assert running_task.get_task_state() == State.RUNNING

    def test_running_tasks_edge_cases(self):
        """Tasks that are not finished have been launched are identified as 'running'."""
        running_task = EcsExecutorTask(
            task_arn=ARN1, last_status="QUEUED", desired_status="SUCCESS", containers=[{}]
        )
        assert running_task.get_task_state() == State.RUNNING

    def test_removed_tasks(self):
        """Tasks that failed to launch are identified as 'removed'."""
        deprovisioning_tasks = [
            EcsExecutorTask(
                task_arn=ARN1, last_status="DEACTIVATING", desired_status="STOPPED", containers=[{}]
            ),
            EcsExecutorTask(task_arn=ARN2, last_status="STOPPING", desired_status="STOPPED", containers=[{}]),
            EcsExecutorTask(
                task_arn=ARN3, last_status="DEPROVISIONING", desired_status="STOPPED", containers=[{}]
            ),
        ]
        for task in deprovisioning_tasks:
            assert task.get_task_state() == State.REMOVED

        removed_task = EcsExecutorTask(
            task_arn="DEAD",
            last_status="STOPPED",
            desired_status="STOPPED",
            containers=[{}],
            stopped_reason="Timeout waiting for network interface provisioning to complete.",
        )
        assert removed_task.get_task_state() == State.REMOVED

    def test_stopped_tasks(self):
        """Tasks that have terminated are identified as either 'success' or 'failure'."""
        successful_container = {"exit_code": 0, "last_status": "STOPPED"}
        error_container = {"exit_code": 100, "last_status": "STOPPED"}

        for status in ("DEACTIVATING", "STOPPING", "DEPROVISIONING", "STOPPED"):
            success_task = EcsExecutorTask(
                task_arn="GOOD",
                last_status=status,
                desired_status="STOPPED",
                stopped_reason="Essential container in task exited",
                started_at=dt.datetime.now(),
                containers=[successful_container],
            )
            assert success_task.get_task_state() == State.SUCCESS

        for status in ("DEACTIVATING", "STOPPING", "DEPROVISIONING", "STOPPED"):
            failed_task = EcsExecutorTask(
                task_arn="FAIL",
                last_status=status,
                desired_status="STOPPED",
                stopped_reason="Essential container in task exited",
                started_at=dt.datetime.now(),
                containers=[successful_container, successful_container, error_container],
            )
            assert failed_task.get_task_state() == State.FAILED


class TestAwsEcsExecutor:
    """Tests the AWS ECS Executor."""

    def test_supports_multi_team(self):
        assert AwsEcsExecutor.supports_multi_team

    @mock.patch(
        "airflow.providers.amazon.aws.executors.ecs.ecs_executor.AwsEcsExecutor.change_state", autospec=True
    )
    def test_execute(self, change_state_mock, mock_airflow_key, mock_executor, mock_cmd):
        """Test execution from end-to-end."""
        airflow_key = mock_airflow_key()

        mock_executor.ecs.run_task.return_value = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "",
                    "desiredStatus": "",
                    "containers": [{"name": "some-ecs-container"}],
                }
            ],
            "failures": [],
        }

        assert len(mock_executor.pending_workloads) == 0
        mock_executor.execute_async(airflow_key, mock_cmd)
        assert len(mock_executor.pending_workloads) == 1

        mock_executor.attempt_workload_runs()
        mock_executor.ecs.run_task.assert_called_once()

        # Task is stored in active worker.
        assert len(mock_executor.active_workers) == 1
        assert ARN1 in mock_executor.active_workers.task_by_key(airflow_key).task_arn
        change_state_mock.assert_called_once_with(
            ANY, airflow_key, TaskInstanceState.RUNNING, ARN1, remove_running=False
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    @mock.patch(
        "airflow.providers.amazon.aws.executors.ecs.ecs_executor.AwsEcsExecutor.change_state", autospec=True
    )
    def test_task_sdk(self, change_state_mock, mock_airflow_key, mock_executor, mock_cmd):
        """Test task sdk execution from end-to-end."""
        from airflow.executors.workloads import ExecuteTask

        workload = mock.Mock(spec=ExecuteTask)
        workload.ti = mock.Mock(spec=TaskInstance)
        workload.ti.id = uuid4()
        workload.ti.key = mock_airflow_key()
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

        mock_executor.ecs.run_task.return_value = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "",
                    "desiredStatus": "",
                    "containers": [{"name": "some-ecs-container"}],
                }
            ],
            "failures": [],
        }

        assert task_queue[executor_key] == workload
        assert len(mock_executor.pending_workloads) == 0
        assert len(mock_executor.running) == 0
        mock_executor._process_workloads([workload])
        assert len(task_queue) == 0
        assert len(mock_executor.running) == 1
        assert executor_key in mock_executor.running
        assert len(mock_executor.pending_workloads) == 1
        assert mock_executor.pending_workloads[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            '{"test_key": "test_value"}',
        ]

        mock_executor.attempt_workload_runs()
        mock_executor.ecs.run_task.assert_called_once()
        assert len(mock_executor.pending_workloads) == 0
        mock_executor.ecs.run_task.assert_called_once_with(
            cluster="some-cluster",
            count=1,
            launchType="FARGATE",
            platformVersion="LATEST",
            taskDefinition="some-task-def",
            tags=tags_exec_config,
            networkConfiguration={
                "awsvpcConfiguration": {
                    "assignPublicIp": "DISABLED",
                    "securityGroups": ["sg1", "sg2"],
                    "subnets": ["sub1", "sub2"],
                },
            },
            overrides={
                "containerOverrides": [
                    {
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
                        "name": "container-name",
                    },
                ],
            },
        )

        # Task is stored in active worker.
        assert len(mock_executor.active_workers) == 1
        assert ARN1 in mock_executor.active_workers.task_by_key(executor_key).task_arn
        change_state_mock.assert_called_once_with(
            ANY, executor_key, TaskInstanceState.RUNNING, ARN1, remove_running=False
        )

    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_success_execute_api_exception(self, mock_backoff, mock_executor, mock_cmd):
        """Test what happens when ECS throws an exception, but ultimately runs the task."""
        run_task_exception = Exception("Test exception")
        run_task_success = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "",
                    "desiredStatus": "",
                    "containers": [{"name": "some-ecs-container"}],
                }
            ],
            "failures": [],
        }
        mock_executor.ecs.run_task.side_effect = [run_task_exception, run_task_exception, run_task_success]
        mock_executor.execute_async(mock.Mock(spec=TaskInstanceKey), mock_cmd)
        expected_retry_count = 2

        # Fail 2 times
        for _ in range(expected_retry_count):
            mock_executor.attempt_workload_runs()
            # Task is not stored in active workers.
            assert len(mock_executor.active_workers) == 0

        # Pass in last attempt
        mock_executor.attempt_workload_runs()
        assert len(mock_executor.pending_workloads) == 0
        assert ARN1 in mock_executor.active_workers.get_all_arns()
        assert mock_backoff.call_count == expected_retry_count
        for attempt_number in range(1, expected_retry_count):
            mock_backoff.assert_has_calls([mock.call(attempt_number)])

    def test_failed_execute_api_exception(self, mock_executor, mock_cmd):
        """Test what happens when ECS refuses to execute a task and throws an exception"""
        mock_executor.ecs.run_task.side_effect = Exception("Test exception")
        mock_executor.execute_async(mock_airflow_key, mock_cmd)

        # No matter what, don't schedule until run_task becomes successful.
        for _ in range(int(mock_executor.max_run_task_attempts) * 2):
            mock_executor.attempt_workload_runs()
            # Task is not stored in active workers.
            assert len(mock_executor.active_workers) == 0

    def test_failed_execute_api(self, mock_executor, mock_cmd):
        """Test what happens when ECS refuses to execute a task."""
        mock_executor.ecs.run_task.return_value = {
            "tasks": [],
            "failures": [
                {"arn": ARN1, "reason": "Sample Failure", "detail": "UnitTest Failure - Please ignore"}
            ],
        }

        mock_executor.execute_async(mock_airflow_key, mock_cmd)

        # No matter what, don't schedule until run_task becomes successful.
        for _ in range(int(mock_executor.max_run_task_attempts) * 2):
            mock_executor.attempt_workload_runs()
            # Task is not stored in active workers.
            assert len(mock_executor.active_workers) == 0

    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_attempt_workload_runs_attempts_when_tasks_fail(self, _, mock_executor):
        """
        Test case when all tasks fail to run.

        The executor should attempt each task exactly once per sync() iteration.
        It should preserve the order of tasks, and attempt each task up to
        `max_run_task_attempts` times before dropping the task.
        """
        airflow_keys = [
            TaskInstanceKey("a", "task_a", "c", 1, -1),
            TaskInstanceKey("a", "task_b", "c", 1, -1),
        ]
        airflow_cmd1 = _generate_mock_cmd()
        airflow_cmd2 = _generate_mock_cmd()
        commands = [airflow_cmd1, airflow_cmd2]

        failures = [Exception("Failure 1"), Exception("Failure 2")]

        mock_executor.execute_async(airflow_keys[0], commands[0])
        mock_executor.execute_async(airflow_keys[1], commands[1])

        assert len(mock_executor.pending_workloads) == 2
        assert len(mock_executor.active_workers.get_all_arns()) == 0

        mock_executor.ecs.run_task.side_effect = failures
        mock_executor.attempt_workload_runs()

        for i in range(2):
            RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = commands[i]
            assert mock_executor.ecs.run_task.call_args_list[i].kwargs == RUN_TASK_KWARGS
        assert len(mock_executor.pending_workloads) == 2
        assert len(mock_executor.active_workers.get_all_arns()) == 0

        mock_executor.ecs.run_task.call_args_list.clear()

        mock_executor.ecs.run_task.side_effect = failures
        mock_executor.attempt_workload_runs()

        for i in range(2):
            RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = commands[i]
            assert mock_executor.ecs.run_task.call_args_list[i].kwargs == RUN_TASK_KWARGS
        assert len(mock_executor.pending_workloads) == 2
        assert len(mock_executor.active_workers.get_all_arns()) == 0

        mock_executor.ecs.run_task.call_args_list.clear()

        mock_executor.ecs.run_task.side_effect = failures
        mock_executor.attempt_workload_runs()

        assert len(mock_executor.active_workers.get_all_arns()) == 0
        assert len(mock_executor.pending_workloads) == 0

        if airflow_version >= (2, 10, 0):
            events = [(x.event, x.task_id, x.try_number) for x in mock_executor._task_event_logs]
            assert events == [
                ("ecs task submit failure", "task_a", 1),
                ("ecs task submit failure", "task_b", 1),
            ]

    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_attempt_workload_runs_attempts_when_some_tasks_fal(self, _, mock_executor):
        """
        Test case when one task fail to run, and a new task gets queued.

        The executor should attempt each task exactly once per sync() iteration.
        It should preserve the order of tasks, and attempt each task up to
        `max_run_task_attempts` times before dropping the task. If a task succeeds, the task
        should be removed from pending_jobs and into active_workers.
        """
        airflow_keys = [
            TaskInstanceKey("a", "task_a", "c", 1, -1),
            TaskInstanceKey("a", "task_b", "c", 1, -1),
        ]
        airflow_cmd1 = _generate_mock_cmd()
        airflow_cmd2 = _generate_mock_cmd()
        airflow_commands = [airflow_cmd1, airflow_cmd2]
        task = {
            "taskArn": ARN1,
            "lastStatus": "",
            "desiredStatus": "",
            "containers": [{"name": "some-ecs-container"}],
        }
        success_response = {"tasks": [task], "failures": []}

        responses = [Exception("Failure 1"), success_response]

        mock_executor.execute_async(airflow_keys[0], airflow_commands[0])
        mock_executor.execute_async(airflow_keys[1], airflow_commands[1])

        assert len(mock_executor.pending_workloads) == 2

        mock_executor.ecs.run_task.side_effect = responses
        mock_executor.attempt_workload_runs()

        for i in range(2):
            RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = airflow_commands[i]
            assert mock_executor.ecs.run_task.call_args_list[i].kwargs == RUN_TASK_KWARGS

        assert len(mock_executor.pending_workloads) == 1
        assert len(mock_executor.active_workers.get_all_arns()) == 1

        mock_executor.ecs.run_task.call_args_list.clear()

        # queue new task
        airflow_keys[1] = mock.Mock(spec=TaskInstanceKey)
        airflow_commands[1] = _generate_mock_cmd()
        mock_executor.execute_async(airflow_keys[1], airflow_commands[1])

        assert len(mock_executor.pending_workloads) == 2
        # assert that the order of pending tasks is preserved i.e. the first task is 1st etc.
        assert mock_executor.pending_workloads[0].key == airflow_keys[0]
        assert mock_executor.pending_workloads[0].command == airflow_commands[0]

        task["taskArn"] = ARN2
        success_response = {"tasks": [task], "failures": []}
        responses = [Exception("Failure 1"), success_response]
        mock_executor.ecs.run_task.side_effect = responses
        mock_executor.attempt_workload_runs()

        for i in range(2):
            RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = airflow_commands[i]
            assert mock_executor.ecs.run_task.call_args_list[i].kwargs == RUN_TASK_KWARGS

        assert len(mock_executor.pending_workloads) == 1
        assert len(mock_executor.active_workers.get_all_arns()) == 2

        mock_executor.ecs.run_task.call_args_list.clear()

        responses = [Exception("Failure 1")]
        mock_executor.ecs.run_task.side_effect = responses
        mock_executor.attempt_workload_runs()

        RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = airflow_commands[0]
        assert mock_executor.ecs.run_task.call_args_list[0].kwargs == RUN_TASK_KWARGS

        if airflow_version >= (2, 10, 0):
            events = [(x.event, x.task_id, x.try_number) for x in mock_executor._task_event_logs]
            assert events == [("ecs task submit failure", "task_a", 1)]

    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_task_retry_on_api_failure_all_tasks_fail(self, _, mock_executor, caplog):
        """
        Test API failure retries.
        """
        mock_executor.max_run_task_attempts = "2"
        airflow_keys = [
            TaskInstanceKey("dag", "task1", "run", 1, -1),
            TaskInstanceKey("dag", "task2", "run", 1, -1),
        ]
        airflow_commands = [_generate_mock_cmd(), _generate_mock_cmd()]

        mock_executor.execute_async(airflow_keys[0], airflow_commands[0])
        mock_executor.execute_async(airflow_keys[1], airflow_commands[1])
        assert len(mock_executor.pending_workloads) == 2
        caplog.set_level("WARNING")

        describe_tasks = [
            {
                "taskArn": ARN1,
                "desiredStatus": "STOPPED",
                "lastStatus": "FAILED",
                "startedAt": dt.datetime.now(),
                "stoppedReason": "Task marked as FAILED",
                "containers": [
                    {
                        "name": "some-ecs-container",
                        "lastStatus": "STOPPED",
                        "exitCode": 100,
                    }
                ],
            },
            {
                "taskArn": ARN2,
                "desiredStatus": "STOPPED",
                "lastStatus": "FAILED",
                "stoppedReason": "Task marked as REMOVED",
                "containers": [
                    {
                        "name": "some-ecs-container",
                        "lastStatus": "STOPPED",
                        "exitCode": 100,
                    }
                ],
            },
        ]
        run_tasks = [
            {
                "taskArn": ARN1,
                "lastStatus": "",
                "desiredStatus": "",
                "containers": [{"name": "some-ecs-container"}],
            },
            {
                "taskArn": ARN2,
                "lastStatus": "",
                "desiredStatus": "",
                "containers": [{"name": "some-ecs-container"}],
            },
        ]
        mock_executor.ecs.run_task.side_effect = [
            {"tasks": [run_tasks[0]], "failures": []},
            {"tasks": [run_tasks[1]], "failures": []},
        ]
        mock_executor.ecs.describe_tasks.side_effect = [{"tasks": describe_tasks, "failures": []}]

        mock_executor.attempt_workload_runs()

        for i in range(2):
            RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = airflow_commands[i]
            assert mock_executor.ecs.run_task.call_args_list[i].kwargs == RUN_TASK_KWARGS

        assert len(mock_executor.pending_workloads) == 0
        assert len(mock_executor.active_workers.get_all_arns()) == 2

        mock_executor.sync_running_workloads()
        for i in range(2):
            assert (
                f"Airflow workload {airflow_keys[i]} failed due to {describe_tasks[i]['stoppedReason']}. Failure 1 out of 2"
                in caplog.messages[i]
            )

        caplog.clear()
        mock_executor.ecs.run_task.call_args_list.clear()

        mock_executor.ecs.run_task.side_effect = [
            {"tasks": [run_tasks[0]], "failures": []},
            {"tasks": [run_tasks[1]], "failures": []},
        ]
        mock_executor.ecs.describe_tasks.side_effect = [{"tasks": describe_tasks, "failures": []}]

        mock_executor.attempt_workload_runs()

        mock_executor.attempt_workload_runs()

        for i in range(2):
            RUN_TASK_KWARGS["overrides"]["containerOverrides"][0]["command"] = airflow_commands[i]
            assert mock_executor.ecs.run_task.call_args_list[i].kwargs == RUN_TASK_KWARGS

        mock_executor.sync_running_workloads()
        for i in range(2):
            assert (
                f"Airflow workload {airflow_keys[i]} has failed a maximum of 2 times. Marking as failed"
                in caplog.messages[i]
            )

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync(self, success_mock, fail_mock, mock_executor):
        """Test sync from end-to-end."""
        self._mock_sync(mock_executor)

        mock_executor.sync_running_workloads()
        mock_executor.ecs.describe_tasks.assert_called_once()

        # Task is not stored in active workers.
        assert len(mock_executor.active_workers) == 0
        # Task is immediately succeeded.
        success_mock.assert_called_once()
        fail_mock.assert_not_called()

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    @mock.patch.object(EcsTaskCollection, "get_all_arns", return_value=[], autospec=True)
    def test_sync_short_circuits_with_no_arns(self, _, success_mock, fail_mock, mock_executor):
        self._mock_sync(mock_executor)

        mock_executor.sync_running_workloads()

        mock_executor.ecs.describe_tasks.assert_not_called()
        fail_mock.assert_not_called()
        success_mock.assert_not_called()

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_failed_sync(self, success_mock, fail_mock, mock_executor):
        """Test success and failure states."""
        mock_executor.max_run_task_attempts = "1"
        self._mock_sync(mock_executor, State.FAILED)

        mock_executor.sync()
        mock_executor.ecs.describe_tasks.assert_called_once()

        # Task is not stored in active workers.
        assert len(mock_executor.active_workers) == 0
        # Task is immediately failed.
        fail_mock.assert_called_once()
        success_mock.assert_not_called()

    @mock.patch.object(BaseExecutor, "success", autospec=True)
    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    def test_removed_sync(self, fail_mock, success_mock, mock_executor):
        """A removed task will be treated as a failed task."""
        mock_executor.max_run_task_attempts = "1"
        self._mock_sync(mock_executor, expected_state=State.REMOVED, set_task_state=State.REMOVED)

        mock_executor.sync_running_workloads()

        # Task is not stored in active workers.
        assert len(mock_executor.active_workers) == 0
        # Task is immediately failed.
        fail_mock.assert_called_once()
        success_mock.assert_not_called()

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_failed_sync_cumulative_fail(
        self, _, success_mock, fail_mock, mock_airflow_key, mock_executor, mock_cmd
    ):
        """Test that failure_count/attempt_number is cumulative for pending tasks and active workers."""
        mock_executor.max_run_task_attempts = "5"
        mock_executor.ecs.run_task.return_value = {
            "tasks": [],
            "failures": [
                {"arn": ARN1, "reason": "Sample Failure", "detail": "UnitTest Failure - Please ignore"}
            ],
        }
        task_key = mock_airflow_key()
        mock_executor.execute_async(task_key, mock_cmd)
        for _ in range(2):
            assert len(mock_executor.pending_workloads) == 1
            keys = [task.key for task in mock_executor.pending_workloads]
            assert task_key in keys
            mock_executor.attempt_workload_runs()
            assert len(mock_executor.pending_workloads) == 1

        mock_executor.ecs.run_task.return_value = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "",
                    "desiredStatus": "",
                    "containers": [{"name": "some-ecs-container"}],
                }
            ],
            "failures": [],
        }
        mock_executor.attempt_workload_runs()
        assert len(mock_executor.pending_workloads) == 0
        assert ARN1 in mock_executor.active_workers.get_all_arns()

        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [],
            "failures": [
                {"arn": ARN1, "reason": "Sample Failure", "detail": "UnitTest Failure - Please ignore"}
            ],
        }

        # Call sync_running_workloads and attempt_workload_runs 2 times with failures.
        for _ in range(2):
            mock_executor.sync_running_workloads()

            # Ensure task gets removed from active_workers.
            assert ARN1 not in mock_executor.active_workers.get_all_arns()
            # Ensure task gets back on the pending_workloads queue
            assert len(mock_executor.pending_workloads) == 1
            keys = [task.key for task in mock_executor.pending_workloads]
            assert task_key in keys

            mock_executor.attempt_workload_runs()
            assert len(mock_executor.pending_workloads) == 0
            assert ARN1 in mock_executor.active_workers.get_all_arns()

        # Task is neither failed nor succeeded.
        fail_mock.assert_not_called()
        success_mock.assert_not_called()

        # run_task failed twice, and passed 3 times
        assert mock_executor.ecs.run_task.call_count == 5
        # describe_tasks failed 2 times so far
        assert mock_executor.ecs.describe_tasks.call_count == 2

        # 2 run_task failures + 2 describe_task failures = 4 failures
        # Last call should fail the task.
        mock_executor.sync_running_workloads()
        assert ARN1 not in mock_executor.active_workers.get_all_arns()
        fail_mock.assert_called()
        success_mock.assert_not_called()

    def test_failed_sync_api_exception(self, mock_executor, caplog):
        """Test what happens when ECS sync fails for certain tasks repeatedly."""
        self._mock_sync(mock_executor)
        mock_executor.ecs.describe_tasks.side_effect = Exception("Test Exception")

        mock_executor.sync()
        assert "Failed to sync" in caplog.messages[0]

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_failed_sync_api(self, _, success_mock, fail_mock, mock_executor, mock_cmd):
        """Test what happens when ECS sync fails for certain tasks repeatedly."""
        airflow_key = TaskInstanceKey("dag", "task", "run", 1, -1)
        mock_executor.execute_async(airflow_key, mock_cmd)
        assert len(mock_executor.pending_workloads) == 1

        run_task_ret_val = {
            "taskArn": ARN1,
            "desiredStatus": "STOPPED",
            "lastStatus": "RUNNING",
            "containers": [
                {
                    "name": "some-ecs-container",
                    "lastStatus": "STOPPED",
                    "exitCode": 0,
                }
            ],
        }
        mock_executor.ecs.run_task.return_value = {"tasks": [run_task_ret_val], "failures": []}
        describe_tasks_ret_value = {
            "tasks": [],
            "failures": [
                {"arn": ARN1, "reason": "Sample Failure", "detail": "UnitTest Failure - Please ignore"}
            ],
        }
        mock_executor.ecs.describe_tasks.return_value = describe_tasks_ret_value
        mock_executor.attempt_workload_runs()
        assert len(mock_executor.pending_workloads) == 0
        assert len(mock_executor.active_workers.get_all_arns()) == 1
        task_key = mock_executor.active_workers.arn_to_key[ARN1]

        # Call Sync 2 times with failures. The task can only fail max_run_task_attempts times.
        for check_count in range(1, int(mock_executor.max_run_task_attempts)):
            mock_executor.sync_running_workloads()
            assert mock_executor.ecs.describe_tasks.call_count == check_count

            # Ensure task gets removed from active_workers.
            assert ARN1 not in mock_executor.active_workers.get_all_arns()
            # Ensure task gets back on the pending_workloads queue
            assert len(mock_executor.pending_workloads) == 1
            keys = [task.key for task in mock_executor.pending_workloads]
            assert task_key in keys

            # Task is neither failed nor succeeded.
            fail_mock.assert_not_called()
            success_mock.assert_not_called()
            mock_executor.attempt_workload_runs()

            assert len(mock_executor.pending_workloads) == 0
            assert len(mock_executor.active_workers.get_all_arns()) == 1
            assert ARN1 in mock_executor.active_workers.get_all_arns()
            task_key = mock_executor.active_workers.arn_to_key[ARN1]

        # Last call should fail the task.
        mock_executor.sync_running_workloads()
        assert ARN1 not in mock_executor.active_workers.get_all_arns()
        fail_mock.assert_called()
        success_mock.assert_not_called()

    def test_terminate(self, mock_executor):
        """Test that executor can shut everything down; forcing all tasks to unnaturally exit."""
        self._mock_sync(mock_executor, State.FAILED)

        mock_executor.terminate()

        mock_executor.ecs.stop_task.assert_called()

    def test_end(self, mock_executor):
        """Test that executor can end successfully; waiting for all tasks to naturally exit."""
        mock_executor.sync = partial(self._sync_mock_with_call_counts, mock_executor.sync)

        self._mock_sync(mock_executor, State.FAILED)

        mock_executor.end(heartbeat_interval=0)

    @mock.patch.object(time, "sleep", return_value=None, autospec=True)
    def test_end_with_queued_tasks_will_wait(self, _, mock_executor):
        """Test that executor can end successfully; waiting for all tasks to naturally exit."""
        sync_call_count = 0
        sync_func = mock_executor.sync

        def sync_mock():
            """Mock won't work here, because we actually want to call the 'sync' func."""
            nonlocal sync_call_count
            sync_func()
            sync_call_count += 1

            if sync_call_count == 1:
                # On the second pass, remove the pending task. This is the equivalent of using
                # mock side_effects to simulate a pending task the first time (triggering the
                # sleep()) and no pending task the second pass, triggering the break and allowing
                # the executor to shut down.
                mock_executor.active_workers.update_task(
                    EcsExecutorTask(
                        ARN2,
                        "STOPPED",
                        "STOPPED",
                        {"exit_code": 0, "name": "some-ecs-container", "last_status": "STOPPED"},
                    )
                )
                self.response_task2_json.update({"desiredStatus": "STOPPED", "lastStatus": "STOPPED"})
                mock_executor.ecs.describe_tasks.return_value = {
                    "tasks": [self.response_task2_json],
                    "failures": [],
                }

        mock_executor.sync = sync_mock

        self._add_mock_task(mock_executor, ARN1)
        self._add_mock_task(mock_executor, ARN2)

        base_response_task_json = {
            "startedAt": dt.datetime.now(),
            "containers": [{"name": "some-ecs-container", "lastStatus": "STOPPED", "exitCode": 0}],
        }
        self.response_task1_json = {
            "taskArn": ARN1,
            "desiredStatus": "STOPPED",
            "lastStatus": "SUCCESS",
            **base_response_task_json,
        }
        self.response_task2_json = {
            "taskArn": ARN2,
            "desiredStatus": "QUEUED",
            "lastStatus": "QUEUED",
            **base_response_task_json,
        }

        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [self.response_task1_json, self.response_task2_json],
            "failures": [],
        }

        mock_executor.end(heartbeat_interval=0)

        assert sync_call_count == 2

    @pytest.mark.parametrize(
        "bad_config",
        [
            pytest.param({"name": "bad_robot"}, id="executor_config_can_not_overwrite_name"),
            pytest.param({"command": "bad_robot"}, id="executor_config_can_not_overwrite_command"),
        ],
    )
    def test_executor_config_exceptions(self, bad_config, mock_executor, mock_cmd):
        with pytest.raises(ValueError, match='Executor Config should never override "name" or "command"'):
            mock_executor.execute_async(mock_airflow_key, mock_cmd, executor_config=bad_config)

        assert len(mock_executor.pending_workloads) == 0

    @mock.patch.object(ecs_executor_config, "build_task_kwargs", autospec=True)
    def test_container_not_found(self, mock_build_task_kwargs, mock_executor):
        mock_build_task_kwargs.return_value({"overrides": {"containerOverrides": [{"name": "foo"}]}})

        with pytest.raises(KeyError) as raised:
            AwsEcsExecutor()
        assert raised.match(
            re.escape(
                "Rendered JSON template does not contain key "
                '"overrides[containerOverrides][containers][x][command]"'
            )
        )
        assert len(mock_executor.pending_workloads) == 0

    def _mock_sync(
        self,
        executor: AwsEcsExecutor,
        expected_state=TaskInstanceState.SUCCESS,
        set_task_state=TaskInstanceState.RUNNING,
    ) -> None:
        """Mock ECS to the expected state."""
        executor.pending_workloads.clear()
        self._add_mock_task(executor, ARN1, set_task_state)

        response_task_json = {
            "taskArn": ARN1,
            "desiredStatus": "STOPPED",
            "lastStatus": set_task_state,
            "containers": [
                {
                    "name": "some-ecs-container",
                    "lastStatus": "STOPPED",
                    "exitCode": 100 if expected_state in [State.FAILED, State.QUEUED] else 0,
                }
            ],
        }
        if not set_task_state == State.REMOVED:
            response_task_json["startedAt"] = dt.datetime.now()
        assert expected_state == BotoTaskSchema().load(response_task_json).get_task_state()

        executor.ecs.describe_tasks.return_value = {"tasks": [response_task_json], "failures": []}

    @staticmethod
    def _add_mock_task(executor: AwsEcsExecutor, arn: str, state=TaskInstanceState.RUNNING):
        task = mock_task(arn, state)
        executor.active_workers.add_task(
            task,
            mock.Mock(spec=TaskInstanceKey),
            mock_queue,  # type:ignore[arg-type]
            mock_cmd,  # type:ignore[arg-type]
            mock_config,  # type:ignore[arg-type]
            1,
        )

    def _sync_mock_with_call_counts(self, sync_func: Callable):
        """Mock won't work here, because we actually want to call the 'sync' func."""
        # If we call `mock_executor.sync()` here directly we get endless recursion below
        # because we are assigning it to itself with `mock_executor.sync = sync_mock`.
        self.sync_call_count = 0

        sync_func()
        self.sync_call_count += 1

    @pytest.mark.parametrize(
        ("desired_status", "last_status", "exit_code", "expected_status"),
        [
            ("RUNNING", "QUEUED", 0, State.QUEUED),
            ("STOPPED", "RUNNING", 0, State.RUNNING),
            ("STOPPED", "QUEUED", 0, State.REMOVED),
        ],
    )
    def test_update_running_tasks(
        self, mock_executor, desired_status, last_status, exit_code, expected_status
    ):
        self._add_mock_task(mock_executor, ARN1)
        test_response_task_json = {
            "taskArn": ARN1,
            "desiredStatus": desired_status,
            "lastStatus": last_status,
            "containers": [
                {
                    "name": "test_container",
                    "lastStatus": "QUEUED",
                    "exitCode": exit_code,
                }
            ],
        }
        mock_executor.ecs.describe_tasks.return_value = {"tasks": [test_response_task_json], "failures": []}
        mock_executor.sync_running_workloads()
        if expected_status != State.REMOVED:
            assert mock_executor.active_workers.tasks["arn1"].get_task_state() == expected_status
            # The task is not removed from active_workers in these states
            assert len(mock_executor.active_workers) == 1
        else:
            # The task is removed from active_workers in this state
            assert len(mock_executor.active_workers) == 0

    def test_update_running_tasks_success(self, mock_executor, mocker):
        self._add_mock_task(mock_executor, ARN1)
        test_response_task_json = {
            "taskArn": ARN1,
            "desiredStatus": "STOPPED",
            "lastStatus": "STOPPED",
            "startedAt": dt.datetime.now(),
            "containers": [
                {
                    "name": "test_container",
                    "lastStatus": "STOPPED",
                    "exitCode": 0,
                }
            ],
        }
        mock_success_function = mocker.patch.object(AwsEcsExecutor, "success", autospec=True)
        mock_executor.ecs.describe_tasks.return_value = {"tasks": [test_response_task_json], "failures": []}
        mock_executor.sync_running_workloads()
        assert len(mock_executor.active_workers) == 0
        mock_success_function.assert_called_once()

    def test_update_running_tasks_failed(self, mock_executor, caplog, mocker):
        mock_executor.max_run_task_attempts = "1"
        caplog.set_level(logging.WARNING)
        self._add_mock_task(mock_executor, ARN1)
        test_response_task_json = {
            "taskArn": ARN1,
            "desiredStatus": "STOPPED",
            "lastStatus": "STOPPED",
            "startedAt": dt.datetime.now(),
            "containers": [
                {
                    "containerArn": "test-container-arn1",
                    "name": "test_container",
                    "lastStatus": "STOPPED",
                    "exitCode": 30,
                    "reason": "test failure",
                }
            ],
        }

        mock_failed_function = mocker.patch.object(AwsEcsExecutor, "fail", autospec=True)
        mock_executor.ecs.describe_tasks.return_value = {"tasks": [test_response_task_json], "failures": []}
        mock_executor.sync_running_workloads()
        assert len(mock_executor.active_workers) == 0
        mock_failed_function.assert_called_once()
        assert (
            "The ECS task failed due to the following containers failing:\ntest-container-arn1 - "
            "test failure" in caplog.messages[0]
        )

    def test_try_adopt_task_instances(self, mock_executor):
        """Test that executor can adopt orphaned task instances from a SchedulerJob shutdown event."""
        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [
                {
                    "taskArn": "001",
                    "lastStatus": "RUNNING",
                    "desiredStatus": "RUNNING",
                    "containers": [{"name": "some-ecs-container"}],
                },
                {
                    "taskArn": "002",
                    "lastStatus": "RUNNING",
                    "desiredStatus": "RUNNING",
                    "containers": [{"name": "another-ecs-container"}],
                },
            ],
            "failures": [],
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
            task.map_index = -1
            task.region_id = UUID(int=0)
            task.region_index = -1
            task.pool_slots = 1
            task.priority_weight = 1
            task.context_carrier = {}
            task.hostname = None
            task.queued_dttm = dt.datetime.now()
            # Set up nested attributes for BundleInfo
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

            # Mock command generation based on Airflow version
            if not AIRFLOW_V_3_0_PLUS:
                # For Airflow 2.x, command_as_list will be called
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

        mock_executor.ecs.describe_tasks.assert_called_once()
        # Two of the three tasks should be adopted.
        assert len(orphaned_tasks) - 1 == len(mock_executor.active_workers)
        # The remaining one task is unable to be adopted.
        assert len(not_adopted_tasks) == 1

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
    @mock.patch.object(ecs_executor.Stats, "timer", autospec=True)
    def test_try_adopt_task_instances_emits_team_name_tag(
        self, mock_timer, mock_executor, team_name, expected_tags
    ):
        """Test that the adopt task instances duration metric is tagged with the team name."""
        mock_executor.team_name = team_name

        mock_executor.try_adopt_task_instances([])

        mock_timer.assert_called_once_with("ecs_executor.adopt_task_instances.duration", tags=expected_tags)


@pytest.fixture
def concurrent_executor(set_env_vars):
    with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.RUN_TASK_CONCURRENCY): "2"}):
        executor = AwsEcsExecutor()
    executor.IS_BOTO_CONNECTION_HEALTHY = True
    executor.ecs = mock.Mock(spec=executor.ecs)
    yield executor
    if executor._run_task_pool is not None:
        executor._run_task_pool.shutdown(wait=True, cancel_futures=True)


class TestRunTaskConcurrency:
    """RunTask calls made in background threads when ``run_task_concurrency`` is above 1."""

    def test_scheduler_loop_does_not_wait_for_run_task(self, concurrent_executor):
        started = threading.Semaphore(0)
        release = threading.Event()

        def run_task(**kwargs):
            started.release()
            release.wait(timeout=10)
            task_number = kwargs["overrides"]["containerOverrides"][0]["command"][-1]
            task = {
                "taskArn": f"{ARN1}-{task_number}",
                "lastStatus": "",
                "desiredStatus": "",
                "containers": [{"name": "some-ecs-container"}],
            }
            return {"tasks": [task], "failures": []}

        concurrent_executor.ecs.run_task.side_effect = run_task
        keys = [TaskInstanceKey("dag", f"task_{i}", "run", 1, -1) for i in range(3)]
        for i, key in enumerate(keys):
            concurrent_executor.execute_async(key, ["airflow", "tasks", str(i)])

        concurrent_executor.attempt_workload_runs()

        assert started.acquire(timeout=10)
        assert started.acquire(timeout=10)
        assert not started.acquire(timeout=0.2), "more RunTask calls in flight than run_task_concurrency"
        assert not concurrent_executor.pending_workloads
        assert len(concurrent_executor._run_task_futures) == 3
        assert len(concurrent_executor.active_workers) == 0

        release.set()
        wait(list(concurrent_executor._run_task_futures), timeout=10)
        concurrent_executor.attempt_workload_runs()

        assert not concurrent_executor._run_task_futures
        assert set(concurrent_executor.active_workers.get_all_task_keys()) == set(keys)
        assert set(concurrent_executor.active_workers.get_all_arns()) == {f"{ARN1}-{i}" for i in range(3)}

    def test_credentials_error_is_raised_once_for_all_finished_calls(self, concurrent_executor):
        release = threading.Event()

        def run_task(**kwargs):
            release.wait(timeout=10)
            raise ClientError({"Error": {"Code": "ExpiredTokenException", "Message": "expired"}}, "RunTask")

        concurrent_executor.ecs.run_task.side_effect = run_task
        for i in range(2):
            concurrent_executor.execute_async(
                TaskInstanceKey("dag", f"task_{i}", "run", 1, -1), ["airflow", "tasks", str(i)]
            )
        concurrent_executor.attempt_workload_runs()
        release.set()
        wait(list(concurrent_executor._run_task_futures), timeout=10)

        with pytest.raises(ClientError, match="ExpiredTokenException"):
            concurrent_executor.attempt_workload_runs()

        assert not concurrent_executor._run_task_futures
        assert len(concurrent_executor.pending_workloads) == 2

    def test_end_waits_for_in_flight_run_task_calls(self, concurrent_executor):
        in_flight = Future()
        concurrent_executor._run_task_futures[in_flight] = mock.Mock(spec=EcsQueuedTask)

        def finish_run_task_on_second_sync():
            if concurrent_executor.sync.call_count == 2:
                del concurrent_executor._run_task_futures[in_flight]

        concurrent_executor.sync = mock.create_autospec(
            concurrent_executor.sync, side_effect=finish_run_task_on_second_sync
        )

        concurrent_executor.end(heartbeat_interval=0)

        assert concurrent_executor.sync.call_count == 2

    def test_terminate_stops_the_tasks_of_run_task_calls_in_flight(self, concurrent_executor):
        started = threading.Semaphore(0)
        release = threading.Event()

        def run_task(**kwargs):
            started.release()
            release.wait(timeout=10)
            task_number = kwargs["overrides"]["containerOverrides"][0]["command"][-1]
            task = {
                "taskArn": f"{ARN1}-{task_number}",
                "lastStatus": "",
                "desiredStatus": "",
                "containers": [{"name": "some-ecs-container"}],
            }
            return {"tasks": [task], "failures": []}

        concurrent_executor.ecs.run_task.side_effect = run_task
        for i in range(3):
            concurrent_executor.execute_async(
                TaskInstanceKey("dag", f"task_{i}", "run", 1, -1), ["airflow", "tasks", str(i)]
            )
        concurrent_executor.attempt_workload_runs()
        # Two calls run (run_task_concurrency is 2), the third waits for a thread.
        assert started.acquire(timeout=10)
        assert started.acquire(timeout=10)
        threading.Timer(0.2, release.set).start()

        with mock.patch.object(concurrent_executor, "end", autospec=True):
            concurrent_executor.terminate()

        assert concurrent_executor.ecs.run_task.call_count == 2
        assert not concurrent_executor._run_task_futures
        stopped = {call.kwargs["task"] for call in concurrent_executor.ecs.stop_task.call_args_list}
        assert stopped == {f"{ARN1}-0", f"{ARN1}-1"}

    def test_terminate_stops_the_tasks_started_when_another_response_fails(self, concurrent_executor):
        task = {
            "taskArn": ARN1,
            "lastStatus": "",
            "desiredStatus": "",
            "containers": [{"name": "some-ecs-container"}],
        }
        release = threading.Event()

        def run_task(**kwargs):
            release.wait(timeout=10)
            if kwargs["overrides"]["containerOverrides"][0]["command"][-1] == "0":
                # Neither tasks nor failures: handling this response raises an EcsExecutorException.
                return {"tasks": [], "failures": []}
            return {"tasks": [task], "failures": []}

        concurrent_executor.ecs.run_task.side_effect = run_task
        for i in range(2):
            concurrent_executor.execute_async(
                TaskInstanceKey("dag", f"task_{i}", "run", 1, -1), ["airflow", "tasks", str(i)]
            )
        concurrent_executor.attempt_workload_runs()
        release.set()
        wait(list(concurrent_executor._run_task_futures), timeout=10)

        with mock.patch.object(concurrent_executor, "end", autospec=True):
            concurrent_executor.terminate()

        concurrent_executor.ecs.stop_task.assert_called_once_with(
            cluster=concurrent_executor.cluster, task=ARN1, reason="Airflow Executor received a SIGTERM"
        )

    def test_run_task_calls_are_made_in_the_scheduler_loop_after_terminate(self, concurrent_executor):
        task = {
            "taskArn": ARN1,
            "lastStatus": "",
            "desiredStatus": "",
            "containers": [{"name": "some-ecs-container"}],
        }
        concurrent_executor.ecs.run_task.return_value = {"tasks": [task], "failures": []}
        with mock.patch.object(concurrent_executor, "end", autospec=True):
            concurrent_executor.terminate()
        key = TaskInstanceKey("dag", "task", "run", 1, -1)
        concurrent_executor.execute_async(key, ["airflow", "tasks", "run"])

        concurrent_executor.attempt_workload_runs()

        assert not concurrent_executor._run_task_futures
        assert concurrent_executor.active_workers.get_all_task_keys() == [key]

    @pytest.mark.parametrize("concurrency", ["0", "-1"])
    def test_run_task_concurrency_below_one_is_rejected(self, set_env_vars, concurrency):
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.RUN_TASK_CONCURRENCY): concurrency}):
            with pytest.raises(
                ValueError, match=f"run_task_concurrency must be 1 or more, got {concurrency}"
            ):
                AwsEcsExecutor()

    @pytest.mark.parametrize(
        ("concurrency", "connection_config", "expected_pool_size"),
        [
            pytest.param("16", {}, 17, id="one-per-thread-and-for-the-scheduler-thread"),
            pytest.param("16", {"max_pool_connections": 50}, 50, id="larger-connection-setting-kept"),
        ],
    )
    def test_client_has_a_connection_for_each_thread(
        self, set_env_vars, monkeypatch, concurrency, connection_config, expected_pool_size
    ):
        config_kwargs = {"connect_timeout": 7, **connection_config}
        monkeypatch.setenv(
            "AIRFLOW_CONN_AWS_DEFAULT",
            json.dumps({"conn_type": "aws", "extra": {"config_kwargs": config_kwargs}}),
        )
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.RUN_TASK_CONCURRENCY): concurrency}):
            executor = AwsEcsExecutor(parallelism=32)

        assert executor.ecs.meta.config.max_pool_connections == expected_pool_size
        assert executor.ecs.meta.config.connect_timeout == 7


class TestRunTaskThrottling:
    @pytest.mark.parametrize("concurrency", ["1", "2"])
    @time_machine.travel("2026-10-27 12:00:00", tick=False)
    def test_throttled_run_task_is_retried_without_using_an_attempt(self, set_env_vars, concurrency):
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.RUN_TASK_CONCURRENCY): concurrency}):
            executor = AwsEcsExecutor()
        executor.ecs = mock.Mock(spec=executor.ecs)
        executor.ecs.run_task.side_effect = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}}, "RunTask"
        )
        key = TaskInstanceKey("dag", "task", "run", 1, -1)
        executor.execute_async(key, ["airflow", "tasks", "run"])

        executor.attempt_workload_runs()
        if executor._run_task_pool is not None:
            wait(list(executor._run_task_futures), timeout=10)
            executor.attempt_workload_runs()
            executor._run_task_pool.shutdown(wait=True)

        assert executor.ecs.run_task.call_count == 1
        [ecs_task] = executor.pending_workloads
        assert ecs_task.attempt_number == 1
        assert ecs_task.throttled_attempts == 1
        assert ecs_task.next_attempt_time == timezone.utcnow() + dt.timedelta(seconds=2)
        assert key not in executor.event_buffer

    @time_machine.travel("2026-10-27 12:00:00", tick=False)
    def test_throttled_run_task_retries_back_off_then_use_attempts(self, mock_executor):
        mock_executor.ecs.run_task.side_effect = ClientError(
            {"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"}}, "RunTask"
        )
        key = TaskInstanceKey("dag", "task", "run", 1, -1)
        mock_executor.execute_async(key, ["airflow", "tasks", "run"])
        delays = []
        for _ in range(ecs_executor.MAX_THROTTLED_RUN_TASK_RETRIES + 1):
            mock_executor.pending_workloads[0].next_attempt_time = timezone.utcnow()
            mock_executor.attempt_workload_runs()
            delays.append((mock_executor.pending_workloads[0].next_attempt_time - timezone.utcnow()).seconds)

        assert delays == [2, 4, 8, 16, 32, 4]
        assert mock_executor.pending_workloads[0].attempt_number == 2

    @mock.patch.object(ecs_executor.Stats, "timer", autospec=True)
    def test_run_task_duration_is_timed(self, mock_timer, mock_executor):
        mock_executor.execute_async(TaskInstanceKey("dag", "task", "run", 1, -1), ["airflow", "tasks", "run"])

        mock_executor.attempt_workload_runs()

        mock_timer.assert_called_once_with("ecs_executor.run_task.duration", tags={})


class TestEcsExecutorConfig:
    @pytest.fixture
    def assign_subnets(self):
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.SUBNETS): "sub1,sub2"}):
            yield

    @pytest.fixture
    def assign_container_name(self):
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.CONTAINER_NAME): "foobar"}):
            yield

    def test_flatten_dict(self):
        nested_dict = {"a": "a", "b": "b", "c": {"d": "d"}}
        assert _recursive_flatten_dict(nested_dict) == {"a": "a", "b": "b", "d": "d"}

    @pytest.mark.skipif(
        RUNNING_TESTS_AGAINST_AIRFLOW_PACKAGES,
        reason="Config defaults are validated against provider.yaml so this test "
        "should only run when tests are run from sources",
    )
    def test_validate_config_defaults(self):
        """Assert that the defaults stated in the config.yml file match those in utils.CONFIG_DEFAULTS.

        This test should only be run to verify configuration defaults are the same when it is run from
        airflow sources, not when airflow is installed from packages, because airflow installed from packages
        will not have the provider.yml file.
        """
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

    def test_subnets_required(self):
        conf_overrides = {
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.SUBNETS): None,
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.REGION_NAME): "us-west-1",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.CLUSTER): "some-cluster",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.CONTAINER_NAME): "container-name",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.TASK_DEFINITION): "some-task-def",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.LAUNCH_TYPE): "FARGATE",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.PLATFORM_VERSION): "LATEST",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.ASSIGN_PUBLIC_IP): "False",
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.SECURITY_GROUPS): "sg1,sg2",
        }
        with conf_vars(conf_overrides):
            with pytest.raises(ValueError, match="At least one subnet is required to run a task"):
                ecs_executor_config.build_task_kwargs(conf)

    # TODO: When merged this needs updating to the actually supported version
    @pytest.mark.skip(
        reason="Test requires a version of airflow which includes updates to support multi team"
    )
    def test_team_config(self):
        # Team name to be used throughout
        team_name = "team_a"
        # Patch environment to include two sets of configs for the ECS executor. One that is related to a
        # team and one that is not. The we will create two executors (one with a team and one without) and
        # ensure the correct configs are used.
        config_overrides = [
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.CLUSTER}", "some_cluster"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.CONTAINER_NAME}", "container_name"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.TASK_DEFINITION}", "some_task_def"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.LAUNCH_TYPE}", "FARGATE"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.PLATFORM_VERSION}", "LATEST"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.ASSIGN_PUBLIC_IP}", "False"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.SECURITY_GROUPS}", "sg1,sg2"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.SUBNETS}", "sub1,sub2"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.REGION_NAME}", "us-west-1"),
            # team Config
            (f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.CLUSTER}", "team_a_cluster"),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.CONTAINER_NAME}",
                "team_a_container",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.TASK_DEFINITION}",
                "team_a_task_def",
            ),
            (f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.LAUNCH_TYPE}", "EC2"),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.SECURITY_GROUPS}",
                "team_a_sg1,team_a_sg2",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.SUBNETS}",
                "team_a_sub1,team_a_sub2",
            ),
            (f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.REGION_NAME}", "us-west-2"),
        ]
        with patch("os.environ", {key.upper(): value for key, value in config_overrides}):
            team_executor = AwsEcsExecutor(team_name=team_name)
            task_kwargs = ecs_executor_config.build_task_kwargs(team_executor.conf)

            assert task_kwargs["cluster"] == "team_a_cluster"
            assert task_kwargs["overrides"]["containerOverrides"][0]["name"] == "team_a_container"
            assert task_kwargs["networkConfiguration"]["awsvpcConfiguration"] == {
                "subnets": ["team_a_sub1", "team_a_sub2"],
                "securityGroups": ["team_a_sg1", "team_a_sg2"],
            }
            assert task_kwargs["launchType"] == "EC2"
            assert task_kwargs["taskDefinition"] == "team_a_task_def"
            # Now create an executor without a team and ensure the non-team configs are used.
            non_team_executor = AwsEcsExecutor()
            task_kwargs = ecs_executor_config.build_task_kwargs(non_team_executor.conf)
            assert task_kwargs["cluster"] == "some_cluster"
            assert task_kwargs["overrides"]["containerOverrides"][0]["name"] == "container_name"
            assert task_kwargs["networkConfiguration"]["awsvpcConfiguration"] == {
                "subnets": ["sub1", "sub2"],
                "securityGroups": ["sg1", "sg2"],
                "assignPublicIp": "DISABLED",
            }
            assert task_kwargs["launchType"] == "FARGATE"
            assert task_kwargs["taskDefinition"] == "some_task_def"

    @conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.CONTAINER_NAME): "container-name"})
    def test_config_defaults_are_applied(self, assign_subnets):
        from airflow.providers.amazon.aws.executors.ecs import ecs_executor_config

        task_kwargs = _recursive_flatten_dict(ecs_executor_config.build_task_kwargs(conf))
        found_keys = {convert_camel_to_snake(key): key for key in task_kwargs.keys()}

        for expected_key, expected_value_raw in CONFIG_DEFAULTS.items():
            # conn_id, max_run_task_attempts, check_health_on_startup and run_task_concurrency are used by
            # the executor, but are not expected to appear in the task_kwargs.
            if expected_key in [
                AllEcsConfigKeys.AWS_CONN_ID,
                AllEcsConfigKeys.MAX_RUN_TASK_ATTEMPTS,
                AllEcsConfigKeys.CHECK_HEALTH_ON_STARTUP,
                AllEcsConfigKeys.RUN_TASK_CONCURRENCY,
            ]:
                assert expected_key not in found_keys.keys()
            else:
                assert expected_key in found_keys.keys()
                # Make sure to convert "assign_public_ip" from True/False to ENABLE/DISABLE.
                expected_value = (
                    parse_assign_public_ip(expected_value_raw)
                    if expected_key is AllEcsConfigKeys.ASSIGN_PUBLIC_IP
                    else expected_value_raw
                )
                assert expected_value == task_kwargs[found_keys[expected_key]]

    def test_provided_values_override_defaults(self, assign_subnets, assign_container_name, monkeypatch):
        """
        Expected precedence is default values are overwritten by values provided explicitly,
        and those values are overwritten by those provided in run_task_kwargs.
        """
        run_task_kwargs_env_key = f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.RUN_TASK_KWARGS}".upper()
        platform_version_env_key = (
            f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.PLATFORM_VERSION}".upper()
        )
        default_version = CONFIG_DEFAULTS[AllEcsConfigKeys.PLATFORM_VERSION]
        templated_version = "1"
        first_explicit_version = "2"
        second_explicit_version = "3"

        # Confirm the default value is applied when no value is provided.
        monkeypatch.delenv(platform_version_env_key, raising=False)
        monkeypatch.delenv(run_task_kwargs_env_key, raising=False)
        from airflow.providers.amazon.aws.executors.ecs import ecs_executor_config

        task_kwargs = ecs_executor_config.build_task_kwargs(conf)
        assert task_kwargs["platformVersion"] == default_version

        # Provide a new value explicitly and assert that it is applied over the default.
        monkeypatch.setenv(platform_version_env_key, first_explicit_version)
        task_kwargs = ecs_executor_config.build_task_kwargs(conf)
        assert task_kwargs["platformVersion"] == first_explicit_version

        # Provide a value via template and assert that it is applied over the explicit value.
        monkeypatch.setenv(
            run_task_kwargs_env_key,
            json.dumps({AllEcsConfigKeys.PLATFORM_VERSION: templated_version}),
        )
        task_kwargs = ecs_executor_config.build_task_kwargs(conf)
        assert task_kwargs["platformVersion"] == templated_version

        # Provide a new value explicitly and assert it is not applied over the templated values.
        monkeypatch.setenv(platform_version_env_key, second_explicit_version)
        task_kwargs = ecs_executor_config.build_task_kwargs(conf)
        assert task_kwargs["platformVersion"] == templated_version

    @mock.patch.object(EcsHook, "conn", spec=get_client_class("ecs"))
    def test_count_can_not_be_modified_by_the_user(
        self, _, assign_subnets, assign_container_name, monkeypatch
    ):
        """The ``count`` parameter must always be 1; verify that the user can not override this value."""
        templated_version = "1"
        templated_cluster = "templated_cluster_name"
        provided_run_task_kwargs = {
            AllEcsConfigKeys.PLATFORM_VERSION: templated_version,
            AllEcsConfigKeys.CLUSTER: templated_cluster,
            "count": 2,  # The user should not be allowed to overwrite count, it must be value of 1
        }

        # Provide values via task run kwargs template and assert that they are applied,
        # which verifies that the OTHER values were changed.
        monkeypatch.setenv(
            f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.RUN_TASK_KWARGS}".upper(),
            json.dumps(provided_run_task_kwargs),
        )
        task_kwargs = ecs_executor_config.build_task_kwargs(conf)
        assert task_kwargs["platformVersion"] == templated_version
        assert task_kwargs["cluster"] == templated_cluster

        # Assert that count was NOT overridden when the others were applied.
        assert task_kwargs["count"] == 1

    def test_verify_tags_are_used_as_provided(self, assign_subnets, assign_container_name, monkeypatch):
        """Confirm that the ``tags`` provided are not converted to camelCase."""
        templated_tags = {"Apache": "Airflow"}

        provided_run_task_kwargs = {
            "tags": templated_tags,  # The user should be allowed to pass arbitrary run task args
        }

        run_task_kwargs_env_key = f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.RUN_TASK_KWARGS}".upper()
        monkeypatch.setenv(run_task_kwargs_env_key, json.dumps(provided_run_task_kwargs))
        task_kwargs = ecs_executor_config.build_task_kwargs(conf)

        # Verify that tag names are exempt from the camel-case conversion.
        assert task_kwargs["tags"] == templated_tags

    def test_that_provided_kwargs_are_moved_to_correct_nesting(self, monkeypatch):
        """
        kwargs such as subnets, security groups,  public ip, and container name are valid run task kwargs,
        but they are not placed at the root of the kwargs dict, they should be nested in various sub dicts.
        Ensure we don't leave any behind in the wrong location.
        """
        kwargs_to_test = {
            AllEcsConfigKeys.CONTAINER_NAME: "foobar",
            AllEcsConfigKeys.ASSIGN_PUBLIC_IP: "True",
            AllEcsConfigKeys.SECURITY_GROUPS: "sg1,sg2",
            AllEcsConfigKeys.SUBNETS: "sub1,sub2",
        }
        for key, value in kwargs_to_test.items():
            monkeypatch.setenv(f"AIRFLOW__{CONFIG_GROUP_NAME}__{key}".upper(), value)

        run_task_kwargs = ecs_executor_config.build_task_kwargs(conf)
        run_task_kwargs_network_config = run_task_kwargs["networkConfiguration"]["awsvpcConfiguration"]
        for key, value in kwargs_to_test.items():
            # Assert that the values are not at the root of the kwargs
            camelized_key = camelize(key, uppercase_first_letter=False)

            assert key not in run_task_kwargs
            assert camelized_key not in run_task_kwargs
            if key == AllEcsConfigKeys.CONTAINER_NAME:
                # The actual ECS run_task_kwarg is "name" not "containerName"
                assert run_task_kwargs["overrides"]["containerOverrides"][0]["name"] == value
            elif key == AllEcsConfigKeys.ASSIGN_PUBLIC_IP:
                # The value for this kwarg is cast from bool to enabled/disabled
                assert run_task_kwargs_network_config[camelized_key] == "ENABLED"
            else:
                assert run_task_kwargs_network_config[camelized_key] == value.split(",")

    def test_start_failure_with_invalid_permissions(self, set_env_vars):
        executor = AwsEcsExecutor()

        # Replace boto3 ECS client with mock.
        ecs_mock = mock.Mock(spec=executor.ecs)
        mock_resp = {
            "Error": {
                "Code": "AccessDeniedException",
                "Message": "no identity-based policy allows the ecs:StopTask action",
            }
        }
        ecs_mock.stop_task.side_effect = ClientError(mock_resp, "StopTask")

        executor.ecs = ecs_mock

        with pytest.raises(AirflowException, match=mock_resp["Error"]["Message"]):
            executor.start()

    def test_start_failure_with_invalid_cluster_name(self, set_env_vars):
        executor = AwsEcsExecutor()

        # Replace boto3 ECS client with mock.
        ecs_mock = mock.Mock(spec=executor.ecs)
        mock_resp = {"Error": {"Code": "ClusterNotFoundException", "Message": "Cluster not found."}}
        ecs_mock.stop_task.side_effect = ClientError(mock_resp, "StopTask")

        executor.ecs = ecs_mock

        with pytest.raises(AirflowException, match=mock_resp["Error"]["Message"]):
            executor.start()

    def test_start_success(self, set_env_vars, caplog):
        executor = AwsEcsExecutor()

        # Replace boto3 ECS client with mock.
        ecs_mock = mock.Mock(spec=executor.ecs)
        mock_resp = {
            "Error": {"Code": "InvalidParameterException", "Message": "The referenced task was not found."}
        }
        ecs_mock.stop_task.side_effect = ClientError(mock_resp, "StopTask")

        executor.ecs = ecs_mock

        caplog.set_level(logging.DEBUG)

        executor.start()

        assert "succeeded" in caplog.text

    def test_start_health_check_config(self, set_env_vars):
        executor = AwsEcsExecutor()

        # Replace boto3 ECS client with mock.
        ecs_mock = mock.Mock(spec=executor.ecs)
        mock_resp = {
            "Error": {"Code": "InvalidParameterException", "Message": "The referenced task was not found."}
        }
        ecs_mock.stop_task.side_effect = ClientError(mock_resp, "StopTask")

        executor.ecs = ecs_mock

        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.CHECK_HEALTH_ON_STARTUP): "False"}):
            executor.start()

        ecs_mock.stop_task.assert_not_called()

    def test_providing_both_capacity_provider_and_launch_type_fails(self, set_env_vars, monkeypatch):
        cps = "[{'capacityProvider': 'cp1', 'weight': 5}, {'capacityProvider': 'cp2', 'weight': 1}]"
        expected_error = re.escape(
            "capacity_provider_strategy and launch_type are mutually exclusive, you can not provide both."
        )
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.CAPACITY_PROVIDER_STRATEGY): cps}):
            with pytest.raises(ValueError, match=expected_error):
                AwsEcsExecutor()

    def test_providing_capacity_provider(self, set_env_vars):
        # If a capacity provider strategy is supplied without a launch type, use the strategy.
        valid_capacity_provider = (
            "[{'capacityProvider': 'cp1', 'weight': 5}, {'capacityProvider': 'cp2', 'weight': 1}]"
        )
        conf_overrides = {
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.CAPACITY_PROVIDER_STRATEGY): valid_capacity_provider,
            (CONFIG_GROUP_NAME, AllEcsConfigKeys.LAUNCH_TYPE): None,
        }
        with conf_vars(conf_overrides):
            from airflow.providers.amazon.aws.executors.ecs import ecs_executor_config

            task_kwargs = ecs_executor_config.build_task_kwargs(conf)
            assert "launchType" not in task_kwargs
            assert task_kwargs["capacityProviderStrategy"] == valid_capacity_provider

    @mock.patch.object(EcsHook, "conn", spec=get_client_class("ecs"))
    def test_providing_no_capacity_provider_no_lunch_type_with_cluster_default(self, mock_conn, set_env_vars):
        # If no capacity provider strategy is supplied and no launch type, but the
        # cluster has a default capacity provider strategy, use the cluster's default.
        mock_conn.describe_clusters.return_value = {
            "clusters": [{"defaultCapacityProviderStrategy": ["some_strategy"]}]
        }
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.LAUNCH_TYPE): None}):
            from airflow.providers.amazon.aws.executors.ecs import ecs_executor_config

            task_kwargs = ecs_executor_config.build_task_kwargs(conf)
            assert "launchType" not in task_kwargs
            assert "capacityProviderStrategy" not in task_kwargs
            mock_conn.describe_clusters.assert_called_once()

    @mock.patch.object(EcsHook, "conn", spec=get_client_class("ecs"))
    def test_providing_no_capacity_provider_no_lunch_type_no_cluster_default(self, mock_conn, set_env_vars):
        # If no capacity provider strategy is supplied and no launch type, and the cluster
        # does not have a default capacity provider strategy, use the FARGATE launch type.
        mock_conn.describe_clusters.return_value = {"clusters": [{"status": "ACTIVE"}]}
        with conf_vars({(CONFIG_GROUP_NAME, AllEcsConfigKeys.LAUNCH_TYPE): None}):
            from airflow.providers.amazon.aws.executors.ecs import ecs_executor_config

            task_kwargs = ecs_executor_config.build_task_kwargs(conf)
            assert task_kwargs["launchType"] == "FARGATE"

    @pytest.mark.parametrize(
        ("run_task_kwargs", "exec_config", "expected_result"),
        [
            # No input run_task_kwargs or executor overrides
            (
                {},
                {},
                {
                    "taskDefinition": "some-task-def",
                    "launchType": "FARGATE",
                    "cluster": "some-cluster",
                    "platformVersion": "LATEST",
                    "count": 1,
                    "overrides": {
                        "containerOverrides": [
                            {
                                "command": ["command"],
                                "name": "container-name",
                                "environment": [{"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"}],
                            }
                        ]
                    },
                    "networkConfiguration": {
                        "awsvpcConfiguration": {
                            "subnets": ["sub1", "sub2"],
                            "securityGroups": ["sg1", "sg2"],
                            "assignPublicIp": "DISABLED",
                        }
                    },
                },
            ),
            # run_task_kwargs provided, not exec_config
            (
                {
                    "startedBy": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "overrides": {
                        "containerOverrides": [
                            {
                                "name": "container-name",
                                "memory": 500,
                                "cpu": 10,
                                "environment": [{"name": "X", "value": "Y"}],
                            }
                        ]
                    },
                },
                {},
                {
                    "startedBy": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "taskDefinition": "some-task-def",
                    "launchType": "FARGATE",
                    "cluster": "some-cluster",
                    "platformVersion": "LATEST",
                    "count": 1,
                    "overrides": {
                        "containerOverrides": [
                            {
                                "memory": 500,
                                "cpu": 10,
                                "command": ["command"],
                                "name": "container-name",
                                "environment": [
                                    {"name": "X", "value": "Y"},
                                    # Added by the ecs executor
                                    {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"},
                                ],
                            }
                        ]
                    },
                    # Added by the ecs executor
                    "networkConfiguration": {
                        "awsvpcConfiguration": {
                            "subnets": ["sub1", "sub2"],
                            "securityGroups": ["sg1", "sg2"],
                            "assignPublicIp": "DISABLED",
                        }
                    },
                },
            ),
            # exec_config provided, no run_task_kwargs
            (
                {},
                {
                    "startedBy": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "overrides": {
                        "containerOverrides": [
                            {
                                "name": "container-name",
                                "memory": 500,
                                "cpu": 10,
                                "environment": [{"name": "X", "value": "Y"}],
                            }
                        ]
                    },
                },
                {
                    "startedBy": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "taskDefinition": "some-task-def",
                    "launchType": "FARGATE",
                    "cluster": "some-cluster",
                    "platformVersion": "LATEST",
                    "count": 1,
                    "overrides": {
                        "containerOverrides": [
                            {
                                "memory": 500,
                                "cpu": 10,
                                "command": ["command"],
                                "name": "container-name",
                                "environment": [
                                    {"name": "X", "value": "Y"},
                                    # Added by the ecs executor
                                    {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"},
                                ],
                            }
                        ]
                    },
                    # Added by the ecs executor
                    "networkConfiguration": {
                        "awsvpcConfiguration": {
                            "subnets": ["sub1", "sub2"],
                            "securityGroups": ["sg1", "sg2"],
                            "assignPublicIp": "DISABLED",
                        }
                    },
                },
            ),
            # Both run_task_kwargs and executor_config provided. The latter should override the former,
            # following a recursive python dict update strategy
            (
                {
                    "startedBy": "Banana",
                    "tags": [{"key": "FOO", "value": "BAR"}],
                    "taskDefinition": "foobar",
                    "overrides": {
                        "containerOverrides": [
                            {
                                "name": "container-name",
                                "memory": 500,
                                "cpu": 10,
                                "environment": [{"name": "X", "value": "Y"}],
                            }
                        ]
                    },
                },
                {
                    "startedBy": "Fish",
                    "tags": [{"key": "X", "value": "Y"}, {"key": "W", "value": "Z"}],
                    "overrides": {
                        "containerOverrides": [
                            {
                                "name": "container-name",
                                "memory": 300,
                                "environment": [{"name": "W", "value": "Z"}],
                            }
                        ]
                    },
                },
                {
                    # tags and startedBy are overridden by exec_config
                    "startedBy": "Fish",
                    # List types overwrite entirely, as python dict update would do
                    "tags": [{"key": "X", "value": "Y"}, {"key": "W", "value": "Z"}],
                    # taskDefinition remains since it is not a list type and not overridden by exec config
                    "taskDefinition": "foobar",
                    "launchType": "FARGATE",
                    "cluster": "some-cluster",
                    "platformVersion": "LATEST",
                    "count": 1,
                    "overrides": {
                        "containerOverrides": [
                            {
                                "memory": 300,
                                # cpu is not present because it was missing from the container overrides in
                                # the exec_config
                                "command": ["command"],
                                "name": "container-name",
                                "environment": [
                                    # Overridden list type
                                    {"name": "W", "value": "Z"},  # Only new env vars present, overwritten
                                    # Added by the ecs executor
                                    {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"},
                                ],
                            }
                        ]
                    },
                    # Added by the ecs executor
                    "networkConfiguration": {
                        "awsvpcConfiguration": {
                            "subnets": ["sub1", "sub2"],
                            "securityGroups": ["sg1", "sg2"],
                            "assignPublicIp": "DISABLED",
                        }
                    },
                },
            ),
        ],
    )
    def test_run_task_kwargs_exec_config_overrides(
        self, set_env_vars, run_task_kwargs, exec_config, expected_result, monkeypatch
    ):
        run_task_kwargs_env_key = f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllEcsConfigKeys.RUN_TASK_KWARGS}".upper()
        monkeypatch.setenv(run_task_kwargs_env_key, json.dumps(run_task_kwargs))

        mock_ti_key = mock.Mock(spec=TaskInstanceKey)
        command = ["command"]

        executor = AwsEcsExecutor()

        final_run_task_kwargs = executor._run_task_kwargs(mock_ti_key, command, "queue", exec_config)

        assert final_run_task_kwargs == expected_result

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    def test_serialize_workload_to_command(self, mock_executor):
        """Test that _serialize_workload_to_command properly serializes an ExecuteTask workload."""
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

    def test_short_import_path(self):
        from airflow.providers.amazon.aws.executors.ecs import AwsEcsExecutor as AwsEcsExecutorShortPath

        assert AwsEcsExecutor is AwsEcsExecutorShortPath


class TestEcsExecutorCallbackSupport:
    """Tests for ExecuteCallback support in the ECS Executor."""

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    def test_can_route_callbacks(self, mock_executor):
        assert mock_executor.can_route_callbacks

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("stage", ["queued", "pending", "submitted"])
    @pytest.mark.parametrize("stop_fails", [False, True], ids=["stopped", "stop-fails"])
    def test_revoke_callback_stops_its_ecs_task_and_forgets_it(
        self, mock_executor, routed_callback_workload, stage, stop_fails
    ):
        from airflow.executors.workloads.base import WorkloadType
        from airflow.models.callback import ExecutorCallback

        key = routed_callback_workload.key
        other_key = TaskInstanceUuid(uuid4())
        mock_executor.active_workers.add_task(mock_task("other-task"), other_key, None, ["task"], {}, 1)
        mock_executor.running.add(other_key)
        mock_executor.queue_workload(routed_callback_workload, session=None)
        if stage != "queued":
            mock_executor.trigger_workloads(1)
        if stage == "submitted":
            mock_executor.ecs.run_task.return_value = {
                "tasks": [
                    {"taskArn": ARN1, "lastStatus": "PENDING", "desiredStatus": "RUNNING", "containers": []}
                ],
                "failures": [],
            }
            mock_executor.attempt_workload_runs()
        mock_executor.get_event_buffer()
        if stop_fails:
            mock_executor.ecs.stop_task.side_effect = ClientError(
                {"Error": {"Code": "ServerException", "Message": "boom"}}, "StopTask"
            )

        mock_executor.revoke_callback(callback=mock.Mock(spec=ExecutorCallback, key=key))

        assert not mock_executor.executor_queues[WorkloadType.EXECUTE_CALLBACK]
        assert not mock_executor.pending_workloads
        assert mock_executor.active_workers.key_to_arn == {other_key: "other-task"}
        assert set(mock_executor.active_workers.tasks) == {"other-task"}
        assert mock_executor.running == {other_key}
        assert not mock_executor.get_event_buffer()
        assert mock_executor.ecs.stop_task.call_args_list == (
            [mock.call(cluster=mock_executor.cluster, task=ARN1, reason="Airflow revoked this callback")]
            if stage == "submitted"
            else []
        )

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("routed", [True, False], ids=["routed", "import-path"])
    def test_only_a_routed_callback_is_not_launched_again_after_a_run_task_failure(
        self, mock_executor, callback_workload, routed_callback_workload, routed
    ):
        from airflow.executors.workloads.callback import CallbackLaunchUnconfirmed
        from airflow.utils.state import CallbackState

        workload = routed_callback_workload if routed else callback_workload
        mock_executor.ecs.run_task.side_effect = RuntimeError("launch failure")
        mock_executor.queue_workload(workload, session=None)
        mock_executor.trigger_workloads(1)

        mock_executor.attempt_workload_runs()

        key = workload.key
        events = mock_executor.get_event_buffer()
        assert key in mock_executor.running
        if routed:
            state, info = events[key]
            assert state == CallbackState.FAILED
            assert isinstance(info, CallbackLaunchUnconfirmed)
            assert str(info) == "launch failure"
            assert not mock_executor.pending_workloads

            # The scheduler releases the slot once it has replaced the callback.
            mock_executor.release_callback(key)

            assert key not in mock_executor.running
            assert not mock_executor._routed_callback_keys
        else:
            assert key not in events
            assert [task.key for task in mock_executor.pending_workloads] == [key]

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("routed", [True, False], ids=["routed", "import-path"])
    def test_only_a_routed_callback_is_not_launched_again_after_its_ecs_task_fails(
        self, mock_executor, callback_workload, routed_callback_workload, routed
    ):
        from airflow.utils.state import CallbackState

        workload = routed_callback_workload if routed else callback_workload
        task = {"taskArn": ARN1, "lastStatus": "PENDING", "desiredStatus": "RUNNING", "containers": []}
        mock_executor.ecs.run_task.return_value = {"tasks": [task], "failures": []}
        mock_executor.queue_workload(workload, session=None)
        mock_executor.trigger_workloads(1)
        mock_executor.attempt_workload_runs()
        mock_executor.get_event_buffer()
        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [
                {
                    **task,
                    "lastStatus": "STOPPED",
                    "desiredStatus": "STOPPED",
                    "startedAt": "2024-01-01T00:00:00Z",
                    "containers": [{"name": "container-name", "exitCode": 1}],
                }
            ],
            "failures": [],
        }

        mock_executor.sync_running_workloads()

        key = workload.key
        assert not mock_executor.active_workers.arn_to_key
        if routed:
            assert mock_executor.get_event_buffer() == {key: (CallbackState.FAILED, None)}
            assert key not in mock_executor.running
            assert not mock_executor.pending_workloads
            assert not mock_executor._routed_callback_keys
        else:
            assert not mock_executor.get_event_buffer()
            assert [task.key for task in mock_executor.pending_workloads] == [key]

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    @pytest.mark.parametrize("submitted", [False, True], ids=["pending", "submitted"])
    def test_release_callback_stops_submission_and_tracking(
        self, mock_executor, callback_workload, submitted, time_machine
    ):
        from airflow.executors.workloads import ExecuteTask
        from airflow.executors.workloads.base import WorkloadType

        time_machine.move_to("2026-10-27T00:00:00Z", tick=False)
        callback_key = callback_workload.key
        pending_key, active_key, queued_key = (TaskInstanceUuid(uuid4()) for _ in range(3))
        command = ["unrelated", "task"]
        queued_workload = mock.Mock(spec=ExecuteTask)
        task_queue = mock_executor.executor_queues[WorkloadType.EXECUTE_TASK]
        task_queue[queued_key] = queued_workload
        mock_executor.execute_async(pending_key, command)
        mock_executor.active_workers.add_task(mock_task("active-task"), active_key, None, command, {}, 1)
        mock_executor.running.update((callback_key, pending_key, active_key))
        if submitted:
            mock_executor.active_workers.add_task(
                mock_task("callback-task"), callback_key, None, ["callback"], {}, 2
            )
        else:
            mock_executor.execute_async(callback_key, [callback_workload])
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False

        mock_executor.release_callback(callback_key)
        mock_executor.release_callback(callback_key)

        assert [task.key for task in mock_executor.pending_workloads] == [pending_key]
        assert mock_executor.active_workers.key_to_arn == {active_key: "active-task"}
        assert mock_executor.active_workers.arn_to_key == {"active-task": active_key}
        assert set(mock_executor.active_workers.tasks) == {"active-task"}
        assert set(mock_executor.active_workers.key_to_task_info) == {active_key}
        assert set(mock_executor.active_workers.key_to_failure_counts) == {active_key}
        assert mock_executor.running == {pending_key, active_key}
        assert task_queue == {queued_key: queued_workload}
        assert callback_key not in mock_executor.event_buffer

        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        active_task = {
            "taskArn": "active-task",
            "lastStatus": "RUNNING",
            "desiredStatus": "RUNNING",
            "containers": [],
        }
        mock_executor.ecs.describe_tasks.return_value = {"tasks": [active_task], "failures": []}
        mock_executor.ecs.run_task.return_value = {
            "tasks": [{**active_task, "taskArn": "new-task"}],
            "failures": [],
        }
        mock_executor.sync()

        mock_executor.ecs.describe_tasks.assert_called_once_with(
            tasks=["active-task"], cluster="some-cluster"
        )
        mock_executor.ecs.run_task.assert_called_once()
        overrides = mock_executor.ecs.run_task.call_args.kwargs["overrides"]["containerOverrides"]
        assert overrides[0]["command"] == command
        assert mock_executor.active_workers.key_to_arn == {active_key: "active-task", pending_key: "new-task"}
        assert callback_key not in mock_executor.event_buffer
        mock_executor.ecs.stop_task.assert_not_called()

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    def test_release_callback_cancels_its_run_task_call_not_yet_started(
        self, concurrent_executor, callback_workload
    ):
        started = threading.Semaphore(0)
        release = threading.Event()

        def run_task(**kwargs):
            started.release()
            release.wait(timeout=10)
            task_number = kwargs["overrides"]["containerOverrides"][0]["command"][-1]
            task = {
                "taskArn": f"{ARN1}-{task_number}",
                "lastStatus": "",
                "desiredStatus": "",
                "containers": [{"name": "some-ecs-container"}],
            }
            return {"tasks": [task], "failures": []}

        concurrent_executor.ecs.run_task.side_effect = run_task
        task_keys = [TaskInstanceKey("dag", f"task_{i}", "run", 1, -1) for i in range(2)]
        for i, key in enumerate(task_keys):
            concurrent_executor.execute_async(key, ["airflow", "tasks", str(i)])
        concurrent_executor.execute_async(callback_workload.key, [callback_workload])
        concurrent_executor.attempt_workload_runs()
        # Both threads (run_task_concurrency is 2) are busy, so the callback's call waits for one.
        assert started.acquire(timeout=10)
        assert started.acquire(timeout=10)

        concurrent_executor.release_callback(callback_workload.key)
        release.set()
        wait(list(concurrent_executor._run_task_futures), timeout=10)
        concurrent_executor.attempt_workload_runs()

        assert concurrent_executor.ecs.run_task.call_count == 2
        assert set(concurrent_executor.active_workers.get_all_task_keys()) == set(task_keys)

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    @pytest.mark.parametrize(
        ("response", "stopped"),
        [
            pytest.param(
                {
                    "tasks": [{"taskArn": ARN1, "lastStatus": "", "desiredStatus": "", "containers": []}],
                    "failures": [],
                },
                [ARN1],
                id="started",
            ),
            pytest.param(
                {"tasks": [], "failures": [{"arn": ARN1, "reason": "RESOURCE:MEMORY"}]},
                [],
                id="failed-to-start",
            ),
            pytest.param(
                ClientError({"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, "RunTask"),
                [],
                id="throttled",
            ),
        ],
    )
    @pytest.mark.parametrize("revoked", [True, False], ids=["revoked", "settled"])
    def test_a_run_task_call_in_flight_does_not_revive_its_released_callback(
        self, concurrent_executor, callback_workload, response, stopped, revoked
    ):
        from airflow.models.callback import ExecutorCallback

        started = threading.Event()
        release = threading.Event()

        def run_task(**kwargs):
            started.set()
            release.wait(timeout=10)
            if isinstance(response, Exception):
                raise response
            return response

        concurrent_executor.ecs.run_task.side_effect = run_task
        key = callback_workload.key
        concurrent_executor.execute_async(key, [callback_workload])
        concurrent_executor.attempt_workload_runs()
        assert started.wait(timeout=10)

        if revoked:
            concurrent_executor.revoke_callback(callback=mock.Mock(spec=ExecutorCallback, key=key))
        else:
            concurrent_executor.release_callback(key)
        release.set()
        wait(list(concurrent_executor._run_task_futures), timeout=10)
        concurrent_executor.attempt_workload_runs()

        assert not concurrent_executor._run_task_futures
        assert not concurrent_executor.pending_workloads
        assert len(concurrent_executor.active_workers) == 0
        assert key not in concurrent_executor.event_buffer
        assert [call.kwargs["task"] for call in concurrent_executor.ecs.stop_task.call_args_list] == (
            stopped if revoked else []
        )

    @pytest.fixture
    def callback_workload(self):
        """Create a mock ExecuteCallback workload for testing."""
        from airflow.executors.workloads import ExecuteCallback
        from airflow.executors.workloads.base import BundleInfo
        from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

        callback_data = CallbackDTO(
            id="12345678-1234-5678-1234-567812345678",
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
            data={"path": "test.module.alert_func", "kwargs": {}},
        )
        return ExecuteCallback(
            callback=callback_data,
            dag_rel_path="test.py",
            bundle_info=BundleInfo(name="test_bundle", version="1.0"),
            token="test_token",
            log_path="test.log",
        )

    @pytest.fixture
    def routed_callback_workload(self, callback_workload):
        """Create a Dag processor callback workload, as the scheduler routes it."""
        from airflow.executors.workloads.callback import CallbackFetchMethod

        callback = callback_workload.callback.model_copy(
            update={"fetch_method": CallbackFetchMethod.DAG_ATTRIBUTE}
        )
        return callback_workload.model_copy(update={"callback": callback})

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_supports_callbacks_attribute(self, mock_executor):
        """Verify that the ECS executor declares callback support."""
        assert mock_executor.supports_callbacks is True

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_queue_callback_workload(self, mock_executor, callback_workload):
        """Test that queue_workload correctly stores ExecuteCallback in queued_callbacks."""
        mock_executor.queue_workload(callback_workload, session=None)

        assert len(mock_executor.queued_callbacks) == 1
        assert callback_workload.callback.key in mock_executor.queued_callbacks
        assert mock_executor.queued_callbacks[callback_workload.callback.key] is callback_workload

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_process_callback_workload(self, mock_executor, callback_workload):
        """Test that _process_workloads handles ExecuteCallback correctly."""
        callback_key = callback_workload.callback.key
        mock_executor.queued_callbacks[callback_key] = callback_workload

        mock_executor._process_workloads([callback_workload])

        # Callback should be removed from queued_callbacks
        assert callback_key not in mock_executor.queued_callbacks
        # Callback should be added to running set
        assert callback_key in mock_executor.running
        # Callback should be added to pending_workloads for execution
        assert len(mock_executor.pending_workloads) == 1
        queued = mock_executor.pending_workloads[0]
        assert queued.key == callback_key
        assert queued.queue is None

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_execute_async_callback_workload(self, mock_executor, callback_workload):
        """Test that execute_async serializes ExecuteCallback workloads correctly."""
        callback_key = callback_workload.callback.key
        mock_executor.execute_async(key=callback_key, command=[callback_workload], queue=None)

        assert len(mock_executor.pending_workloads) == 1
        queued = mock_executor.pending_workloads[0]
        assert queued.key == callback_key
        # Command should be serialized to the execute_workload entrypoint
        assert queued.command[0] == "python"
        assert queued.command[2] == "airflow.sdk.execution_time.execute_workload"
        assert queued.command[3] == "--json-string"

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    @pytest.mark.parametrize("legacy_workload", [False, True], ids=["configured", "older-core"])
    @mock.patch.object(
        ecs_executor, "calculate_next_attempt_delay", autospec=True, return_value=dt.timedelta(0)
    )
    def test_callback_executor_config_survives_launch_retry(
        self, mock_backoff, mock_executor, callback_workload, legacy_workload
    ):
        assert mock_executor.supports_routed_callbacks
        executor_config = {
            "overrides": {"taskRoleArn": "arn:aws:iam::123456789012:role/callback-role"},
            "networkConfiguration": {"awsvpcConfiguration": {"subnets": ["callback-subnet"]}},
        }
        if legacy_workload:
            if hasattr(callback_workload, "executor_config"):
                del callback_workload.executor_config
        elif hasattr(callback_workload, "executor_config"):
            callback_workload.executor_config = executor_config
        else:
            pytest.skip("Core does not carry executor configuration on callback workloads")

        mock_executor.queue_workload(callback_workload, session=None)
        mock_executor._process_workloads([callback_workload])
        queued = mock_executor.pending_workloads[0]
        assert queued.executor_config == ({} if legacy_workload else executor_config)
        serialized = json.loads(queued.command[-1])
        assert serialized["callback"]["id"] == str(callback_workload.callback.id)
        assert "executor_config" not in serialized
        mock_executor.ecs.run_task.side_effect = [
            RuntimeError("temporary launch failure"),
            {
                "tasks": [
                    {
                        "taskArn": ARN1,
                        "lastStatus": "PENDING",
                        "desiredStatus": "RUNNING",
                        "containers": [{"name": "container-name"}],
                    }
                ],
                "failures": [],
            },
        ]

        mock_executor.attempt_workload_runs()
        mock_executor.attempt_workload_runs()

        assert not mock_executor.pending_workloads
        assert mock_executor.ecs.run_task.call_count == 2
        for call in mock_executor.ecs.run_task.call_args_list:
            kwargs = call.kwargs
            assert kwargs["overrides"].get("taskRoleArn") == (
                None if legacy_workload else executor_config["overrides"]["taskRoleArn"]
            )
            assert kwargs["networkConfiguration"]["awsvpcConfiguration"]["subnets"] == (
                ["sub1", "sub2"] if legacy_workload else ["callback-subnet"]
            )
            assert kwargs["overrides"]["containerOverrides"][0]["command"] == queued.command
        assert mock_executor.active_workers.arn_to_key[ARN1] == callback_workload.callback.key

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires monitored callbacks"
    )
    def test_lost_run_task_response_preserves_callback_slot(self, mock_executor, callback_workload):
        from airflow.executors.workloads.callback import CallbackLaunchUnconfirmed
        from airflow.utils.state import CallbackState

        mock_executor.max_run_task_attempts = 1
        mock_executor.ecs.run_task.side_effect = TimeoutError("lost RunTask response")
        mock_executor.queue_workload(callback_workload, session=None)
        mock_executor.trigger_workloads(1)

        mock_executor.attempt_workload_runs()

        key = callback_workload.key
        state, info = mock_executor.get_event_buffer()[key]
        assert state == CallbackState.FAILED
        assert isinstance(info, CallbackLaunchUnconfirmed)
        assert str(info) == "lost RunTask response"
        assert key in mock_executor.running
        assert not mock_executor.pending_workloads

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires monitored callbacks"
    )
    @pytest.mark.parametrize(
        ("is_callback", "failed_container"),
        [(True, "container-name"), (True, "sidecar"), (False, "container-name")],
    )
    def test_duplicate_exit_only_discards_a_callback_in_its_airflow_container(
        self, mock_executor, is_callback, failed_container
    ):
        from airflow.models.callback import CallbackKey

        key = CallbackKey(str(uuid4())) if is_callback else TaskInstanceUuid(uuid4())
        mock_executor.active_workers.add_task(mock_task(ARN1), key, None, ["workload"], {}, 1)
        mock_executor.running.add(key)
        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "STOPPED",
                    "desiredStatus": "STOPPED",
                    "startedAt": "2024-01-01T00:00:00Z",
                    "containers": [
                        {"name": name, "exitCode": os.EX_TEMPFAIL if name == failed_container else 0}
                        for name in ("container-name", "sidecar")
                    ],
                }
            ],
            "failures": [],
        }

        mock_executor.sync_running_workloads()

        assert not mock_executor.active_workers.arn_to_key
        assert key in mock_executor.running
        assert not mock_executor.get_event_buffer()
        duplicate = is_callback and failed_container == "container-name"
        assert [task.key for task in mock_executor.pending_workloads] == ([] if duplicate else [key])

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_callback_sync_running_success(self, mock_executor, callback_workload):
        """Test that sync_running_workloads correctly handles successful callback ECS tasks."""
        callback_key = callback_workload.callback.key
        ecs_task = mock_task(ARN1, State.SUCCESS)
        mock_cmd = _generate_mock_cmd()
        mock_executor.active_workers.add_task(ecs_task, callback_key, None, mock_cmd, {}, 1)

        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "STOPPED",
                    "desiredStatus": "STOPPED",
                    "containers": [{"name": "container-name", "exitCode": 0, "lastStatus": "STOPPED"}],
                    "startedAt": "2024-01-01T00:00:00Z",
                }
            ],
            "failures": [],
        }

        mock_executor.sync_running_workloads()

        # Callback should be removed from active workers after success
        assert len(mock_executor.active_workers) == 0

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_collection_mixed_key_types(self):
        """Test that EcsTaskCollection works with both TaskInstanceKey and CallbackKey workload keys."""
        from airflow.models.callback import CallbackKey

        collection = EcsTaskCollection()
        mock_cmd = _generate_mock_cmd()
        task_key = mock.Mock(spec=TaskInstanceKey)
        callback_key = CallbackKey("12345678-1234-5678-1234-567812345678")

        collection.add_task(mock_task(ARN1), task_key, "default", mock_cmd, {}, 1)
        collection.add_task(mock_task(ARN2), callback_key, None, mock_cmd, {}, 1)

        assert len(collection) == 2
        assert collection.key_to_arn[task_key] == ARN1
        assert collection.key_to_arn[callback_key] == ARN2


class TestEcsExecutorConnectionTestSupport:
    @pytest.fixture
    def connection_test_workload(self):
        from airflow.executors.workloads import TestConnection

        return TestConnection(
            connection_test_id=uuid4(),
            connection_id="test_conn",
            timeout=60,
            queue="ct-queue",
            token="test_token",
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_declares_connection_test_support(self, mock_executor):
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            assert WorkloadType.TEST_CONNECTION in mock_executor.supported_workload_types
        else:
            assert mock_executor.supports_connection_test is True

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_process_connection_test_workload(self, mock_executor, connection_test_workload):
        key = connection_test_workload.key
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            queued = mock_executor.executor_queues[WorkloadType.TEST_CONNECTION]
        else:
            queued = mock_executor.queued_connection_tests

        mock_executor.queue_workload(connection_test_workload, session=None)
        assert queued[key] is connection_test_workload

        mock_executor._process_workloads([connection_test_workload])

        assert key not in queued
        assert key in mock_executor.running
        assert len(mock_executor.pending_workloads) == 1
        pending = mock_executor.pending_workloads[0]
        assert pending.key == key
        assert pending.queue == "ct-queue"
        assert pending.command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            connection_test_workload.model_dump_json(),
        ]

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_fail_connection_test_drops_pending_workload(self, mock_executor, connection_test_workload):
        key = connection_test_workload.key
        mock_executor.queue_workload(connection_test_workload, session=None)
        mock_executor._process_workloads([connection_test_workload])
        assert len(mock_executor.pending_workloads) == 1

        mock_executor.fail_connection_test(key)

        assert len(mock_executor.pending_workloads) == 0
        assert key not in mock_executor.running
        mock_executor.attempt_workload_runs()
        mock_executor.ecs.run_task.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_fail_connection_test_forgets_launched_task(self, mock_executor, connection_test_workload):
        key = connection_test_workload.key
        mock_executor.ecs.run_task.return_value = {
            "tasks": [
                {
                    "taskArn": ARN1,
                    "lastStatus": "",
                    "desiredStatus": "",
                    "containers": [{"name": "some-ecs-container"}],
                }
            ],
            "failures": [],
        }
        mock_executor.queue_workload(connection_test_workload, session=None)
        mock_executor._process_workloads([connection_test_workload])
        mock_executor.attempt_workload_runs()
        assert mock_executor.active_workers.key_to_arn[key] == ARN1

        mock_executor.fail_connection_test(key)

        assert len(mock_executor.active_workers) == 0
        assert key not in mock_executor.running
        mock_executor.sync_running_workloads()
        mock_executor.ecs.describe_tasks.assert_not_called()
        assert len(mock_executor.pending_workloads) == 0


@pytest.mark.skipif(not hasattr(BaseExecutor, "get_task_key"), reason="Requires executor UUID capability")
class TestTaskIdentity:
    @pytest.mark.parametrize(("native", "modern_queue"), [(True, True), (False, True), (False, False)])
    @pytest.mark.parametrize("success", [False, True])
    def test_task_results_preserve_submitted_identity(
        self, mock_executor, task_identity_workloads, monkeypatch, native, modern_queue, success
    ):
        monkeypatch.setattr(ecs_executor, "AIRFLOW_V_3_4_PLUS", modern_queue)
        if not native:
            monkeypatch.setattr(AwsEcsExecutor, "supports_task_instance_uuid", False)
            task_identity_workloads[1].ti.try_number = 2
        keys = [TaskInstanceUuid(w.ti.id) if native else w.ti.key for w in task_identity_workloads]
        for workload in task_identity_workloads:
            mock_executor.queue_workload(workload, session=None)
        mock_executor._process_workloads(task_identity_workloads)
        assert mock_executor.running == set(keys)
        mock_executor.ecs.run_task.side_effect = [
            {
                "tasks": [
                    {"taskArn": name, "lastStatus": "RUNNING", "desiredStatus": "RUNNING", "containers": []}
                ],
                "failures": [],
            }
            for name in ("remote-a", "remote-b")
        ]
        mock_executor.attempt_workload_runs()
        mock_executor.get_event_buffer()
        mock_executor.max_run_task_attempts = 1
        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [
                {
                    "taskArn": "remote-a",
                    "lastStatus": "STOPPED",
                    "desiredStatus": "STOPPED",
                    "startedAt": 1,
                    "containers": [{"name": "worker", "exitCode": 0 if success else 1}],
                }
            ],
            "failures": [],
        }
        mock_executor.sync_running_workloads()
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
            monkeypatch.setattr(AwsEcsExecutor, "supports_task_instance_uuid", False)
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
        mock_executor.ecs.describe_tasks.return_value = {
            "tasks": [
                {"taskArn": "remote-a", "lastStatus": "RUNNING", "desiredStatus": "RUNNING", "containers": []}
            ],
            "failures": [],
        }
        with mock.patch.object(mock_executor, "_build_task_command", autospec=True, return_value=["command"]):
            assert mock_executor.try_adopt_task_instances([ti]) == []
        ti.id = uuid4()
        assert mock_executor.active_workers.arn_to_key["remote-a"] == expected_key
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
        mock_executor.ecs.describe_tasks.assert_not_called()
        assert not mock_executor.running
        assert not mock_executor.get_event_buffer()

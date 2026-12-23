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

import time
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import AsyncMock

import pytest
from botocore.exceptions import ClientError, WaiterError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.amazon.aws.hooks.ecs import EcsHook
from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.triggers.ecs import (
    TaskDoneTrigger,
)
from airflow.providers.common.compat.sdk import AirflowException

if TYPE_CHECKING:
    from airflow.triggers.base import TriggerEvent


def _make_async_hook(client):
    ctx = mock.MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=client)
    ctx.__aexit__ = AsyncMock(return_value=False)
    instance = mock.MagicMock()
    instance.get_async_conn = AsyncMock(return_value=ctx)
    return instance


class TestTaskDoneTrigger:
    def test_deprecated_region_alias(self):
        with pytest.warns(AirflowProviderDeprecationWarning, match="region"):
            trigger = TaskDoneTrigger(
                cluster="cluster",
                task_arn="task_arn",
                waiter_delay=5,
                waiter_max_attempts=10,
                aws_conn_id="my_conn",
                region="eu-west-1",
            )
        assert trigger.region_name == "eu-west-1"
        _, kwargs = trigger.serialize()
        assert kwargs["region_name"] == "eu-west-1"
        assert "region" not in kwargs

    def test_serialize_includes_generic_hook_params(self):
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=5,
            waiter_max_attempts=10,
            aws_conn_id="my_conn",
            region_name="eu-west-1",
            log_group="lg",
            log_stream="ls",
            verify=False,
            botocore_config={"read_timeout": 7},
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.ecs.TaskDoneTrigger"
        assert kwargs == {
            "cluster": "cluster",
            "task_arn": "task_arn",
            "waiter_delay": 5,
            "waiter_max_attempts": 10,
            "aws_conn_id": "my_conn",
            "region_name": "eu-west-1",
            "log_region_name": None,
            "log_group": "lg",
            "log_stream": "ls",
            "verify": False,
            "botocore_config": {"read_timeout": 7},
        }

    @pytest.mark.parametrize(("cancel_on_kill", "serialized"), [(True, False), (False, True)])
    def test_serialize_writes_cancel_on_kill_only_when_disabled(self, cancel_on_kill, serialized):
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=5,
            waiter_max_attempts=10,
            aws_conn_id=None,
            cancel_on_kill=cancel_on_kill,
        )
        _, kwargs = trigger.serialize()
        assert ("cancel_on_kill" in kwargs) is serialized
        assert TaskDoneTrigger(**kwargs).cancel_on_kill is cancel_on_kill

    @pytest.mark.parametrize("execution_deadline", [None, 1_700_000_000.0])
    def test_serialize_writes_execution_deadline_only_when_set(self, execution_deadline):
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=5,
            waiter_max_attempts=10,
            aws_conn_id=None,
            execution_deadline=execution_deadline,
        )
        _, kwargs = trigger.serialize()
        assert ("execution_deadline" in kwargs) is (execution_deadline is not None)
        assert TaskDoneTrigger(**kwargs).execution_deadline == execution_deadline

    def test_serialize_keeps_log_region_name_as_passed(self):
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=5,
            waiter_max_attempts=10,
            aws_conn_id="my_conn",
            region_name="ap-northeast-1",
            log_region_name="us-east-1",
        )
        _, kwargs = trigger.serialize()
        assert kwargs["log_region_name"] == "us-east-1"
        assert kwargs["region_name"] == "ap-northeast-1"

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.AwsLogsHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_run_builds_hooks_with_generic_params(self, ecs_hook_cls, logs_hook_cls):
        ecs_client = mock.MagicMock()
        ecs_client.get_waiter().wait = AsyncMock()
        ecs_hook_cls.return_value = _make_async_hook(ecs_client)
        logs_hook_cls.return_value = _make_async_hook(mock.MagicMock())

        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=0,
            waiter_max_attempts=10,
            aws_conn_id="my_conn",
            region_name="eu-west-1",
            verify=False,
            botocore_config={"read_timeout": 7},
        )
        await trigger.run().asend(None)

        expected = {
            "aws_conn_id": "my_conn",
            "region_name": "eu-west-1",
            "verify": False,
            "config": {"read_timeout": 7},
        }
        ecs_hook_cls.assert_called_once_with(**expected)
        logs_hook_cls.assert_called_once_with(**expected)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("log_region_name", "expected_logs_hook_region"),
        [
            pytest.param(None, "ap-northeast-1", id="falls-back-to-cluster-region"),
            pytest.param("us-east-1", "us-east-1", id="uses-explicit-log-region"),
        ],
    )
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.AwsLogsHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_run_reads_logs_from_log_region(
        self, ecs_hook_cls, logs_hook_cls, log_region_name, expected_logs_hook_region
    ):
        ecs_client = mock.MagicMock()
        ecs_client.get_waiter().wait = AsyncMock()
        ecs_hook_cls.return_value = _make_async_hook(ecs_client)
        logs_hook_cls.return_value = _make_async_hook(mock.MagicMock())

        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=0,
            waiter_max_attempts=10,
            aws_conn_id="my_conn",
            region_name="ap-northeast-1",
            log_region_name=log_region_name,
        )
        await trigger.run().asend(None)

        assert ecs_hook_cls.call_args.kwargs["region_name"] == "ap-northeast-1"
        assert logs_hook_cls.call_args.kwargs["region_name"] == expected_logs_hook_region

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_on_kill_stops_task_by_default(self, ecs_hook_cls, monkeypatch):
        monkeypatch.setattr("airflow.providers.amazon.aws.triggers.ecs.AIRFLOW_V_3_4_PLUS", True)
        ecs_client = mock.MagicMock(spec=["stop_task"])
        ecs_client.stop_task = AsyncMock(spec=["__call__"])
        ecs_hook_cls.return_value = _make_async_hook(ecs_client)
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=0,
            waiter_max_attempts=10,
            aws_conn_id="my_conn",
            region_name="eu-west-1",
            verify=False,
            botocore_config={"read_timeout": 7},
        )

        await trigger.on_kill()

        ecs_hook_cls.assert_called_once_with(
            aws_conn_id="my_conn", region_name="eu-west-1", verify=False, config={"read_timeout": 7}
        )
        ecs_client.stop_task.assert_awaited_once_with(
            cluster="cluster", task="task_arn", reason="Task killed by the user"
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_on_kill_logs_stop_task_failure(self, ecs_hook_cls, monkeypatch, caplog):
        monkeypatch.setattr("airflow.providers.amazon.aws.triggers.ecs.AIRFLOW_V_3_4_PLUS", True)
        ecs_client = mock.MagicMock(spec=["stop_task"])
        ecs_client.stop_task = AsyncMock(
            spec=["__call__"],
            side_effect=ClientError({"Error": {"Code": "AccessDeniedException"}}, "StopTask"),
        )
        ecs_hook_cls.return_value = _make_async_hook(ecs_client)
        trigger = TaskDoneTrigger(
            cluster="cluster", task_arn="task_arn", waiter_delay=0, waiter_max_attempts=10, aws_conn_id=None
        )

        await trigger.on_kill()

        ecs_client.stop_task.assert_awaited_once()
        assert (
            "Failed to stop ECS task task_arn on cluster cluster. It may still be running." in caplog.messages
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("cancel_on_kill", "airflow_3_4_plus"),
        [
            pytest.param(False, True, id="disabled"),
            pytest.param(True, False, id="before-airflow-3-4"),
        ],
    )
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_on_kill_leaves_task_running(
        self, ecs_hook_cls, monkeypatch, cancel_on_kill, airflow_3_4_plus
    ):
        monkeypatch.setattr("airflow.providers.amazon.aws.triggers.ecs.AIRFLOW_V_3_4_PLUS", airflow_3_4_plus)
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=0,
            waiter_max_attempts=10,
            aws_conn_id=None,
            cancel_on_kill=cancel_on_kill,
        )

        await trigger.on_kill()

        ecs_hook_cls.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch.object(EcsHook, "get_async_conn", autospec=True)
    # this mock is only necessary to avoid a "No module named 'aiobotocore'" error in the LatestBoto CI step
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    async def test_run_until_error(self, _, client_mock):
        a_mock = mock.MagicMock()
        client_mock.return_value.__aenter__.return_value = a_mock
        wait_mock = AsyncMock()
        wait_mock.side_effect = [
            WaiterError("name", "reason", {"tasks": [{"lastStatus": "my_status"}]}),
            WaiterError("name", "reason", {"tasks": [{"lastStatus": "my_status"}]}),
            WaiterError("terminal failure", "reason", {}),
        ]
        a_mock.get_waiter().wait = wait_mock

        trigger = TaskDoneTrigger("cluster", "task_arn", 0, 10, None, None)
        generator = trigger.run()
        with pytest.raises(WaiterError):
            await generator.asend(None)
        assert wait_mock.call_count == 3

    @pytest.mark.asyncio
    @mock.patch.object(EcsHook, "get_async_conn", autospec=True)
    # this mock is only necessary to avoid a "No module named 'aiobotocore'" error in the LatestBoto CI step
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    async def test_run_until_timeout(self, _, client_mock):
        a_mock = mock.MagicMock()
        client_mock.return_value.__aenter__.return_value = a_mock
        wait_mock = AsyncMock()
        wait_mock.side_effect = WaiterError("name", "reason", {"tasks": [{"lastStatus": "my_status"}]})
        a_mock.get_waiter().wait = wait_mock

        trigger = TaskDoneTrigger("cluster", "task_arn", 0, 10, None, None)
        generator = trigger.run()
        with pytest.raises(AirflowException) as err:
            await generator.asend(None)

        assert wait_mock.call_count == 10
        assert "max attempts" in str(err.value)

    @pytest.mark.asyncio
    @mock.patch.object(EcsHook, "get_async_conn", autospec=True)
    # this mock is only necessary to avoid a "No module named 'aiobotocore'" error in the LatestBoto CI step
    @mock.patch.object(AwsLogsHook, "get_async_conn", autospec=True)
    async def test_run_success(self, _, client_mock):
        a_mock = mock.MagicMock()
        client_mock.return_value.__aenter__.return_value = a_mock
        wait_mock = AsyncMock()
        a_mock.get_waiter().wait = wait_mock

        trigger = TaskDoneTrigger("cluster", "my_task_arn", 0, 10, None, None)

        generator = trigger.run()
        response: TriggerEvent = await generator.asend(None)

        assert response.payload["status"] == "success"
        assert response.payload["task_arn"] == "my_task_arn"
        assert response.payload["cluster"] == "cluster"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("cancel_on_kill", "stops_task"), [(True, True), (False, False)])
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.AwsLogsHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_run_times_out_after_execution_deadline(
        self, ecs_hook_cls, logs_hook_cls, cancel_on_kill, stops_task
    ):
        waiter = mock.MagicMock(spec=["wait"])
        waiter.wait = AsyncMock(spec=["__call__"])
        ecs_client = mock.MagicMock(spec=["get_waiter", "stop_task"])
        ecs_client.get_waiter.return_value = waiter
        ecs_client.stop_task = AsyncMock(spec=["__call__"])
        ecs_hook_cls.return_value = _make_async_hook(ecs_client)
        logs_hook_cls.return_value = _make_async_hook(mock.MagicMock(spec=[]))
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=6,
            waiter_max_attempts=10,
            aws_conn_id=None,
            cancel_on_kill=cancel_on_kill,
            execution_deadline=time.time() - 1,
        )

        generator = trigger.run()
        response: TriggerEvent = await generator.asend(None)

        assert response.payload["status"] == "timeout"
        assert response.payload["task_arn"] == "task_arn"
        assert response.payload["cluster"] == "cluster"
        assert "execution_timeout" in response.payload["message"]
        with pytest.raises(StopAsyncIteration):
            await generator.asend(None)
        waiter.wait.assert_not_awaited()
        if stops_task:
            ecs_client.stop_task.assert_awaited_once_with(
                cluster="cluster", task="task_arn", reason="Task exceeded the Airflow execution_timeout"
            )
        else:
            ecs_client.stop_task.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.asyncio.sleep", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.AwsLogsHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.triggers.ecs.EcsHook", autospec=True)
    async def test_run_sleeps_no_longer_than_execution_deadline(
        self, ecs_hook_cls, logs_hook_cls, sleep_mock
    ):
        waiter = mock.MagicMock(spec=["wait"])
        waiter.wait = AsyncMock(
            spec=["__call__"],
            side_effect=[WaiterError("name", "reason", {"tasks": [{"lastStatus": "RUNNING"}]}), None],
        )
        ecs_client = mock.MagicMock(spec=["get_waiter"])
        ecs_client.get_waiter.return_value = waiter
        ecs_hook_cls.return_value = _make_async_hook(ecs_client)
        logs_hook_cls.return_value = _make_async_hook(mock.MagicMock(spec=[]))
        trigger = TaskDoneTrigger(
            cluster="cluster",
            task_arn="task_arn",
            waiter_delay=600,
            waiter_max_attempts=10,
            aws_conn_id=None,
            execution_deadline=time.time() + 30,
        )

        response: TriggerEvent = await trigger.run().asend(None)

        assert response.payload["status"] == "success"
        sleep_mock.assert_awaited_once()
        assert 0 < sleep_mock.await_args.args[0] <= 30

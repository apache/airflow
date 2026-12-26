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
from unittest import mock
from unittest.mock import AsyncMock

import pytest
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.triggers.athena import AthenaSparkTrigger, AthenaTrigger

VERSION_FLAG = "airflow.providers.amazon.aws.triggers.athena.AIRFLOW_V_3_4_PLUS"


def _make_hook(client):
    """Return an AthenaHook mock whose ``get_async_conn()`` yields ``client``."""

    @contextlib.asynccontextmanager
    async def _conn():
        yield client

    hook = mock.MagicMock(spec=AthenaHook)
    hook.get_async_conn = AsyncMock(spec=["__call__"], side_effect=lambda: _conn())
    return hook


class TestAthenaTrigger:
    def test_serialization(self):
        query_execution_id = "test_query_execution_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = AthenaTrigger(
            query_execution_id=query_execution_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.athena.AthenaTrigger"
        assert kwargs == {
            "query_execution_id": "test_query_execution_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }

    @pytest.mark.parametrize(("cancel_on_kill", "serialized"), [(True, False), (False, True)])
    def test_serialize_writes_cancel_on_kill_only_when_disabled(self, cancel_on_kill, serialized):
        trigger = AthenaTrigger(
            query_execution_id="query_id",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id=None,
            cancel_on_kill=cancel_on_kill,
        )
        _, kwargs = trigger.serialize()
        assert ("cancel_on_kill" in kwargs) is serialized
        assert AthenaTrigger(**kwargs).cancel_on_kill is cancel_on_kill

    @pytest.mark.asyncio
    async def test_on_kill_stops_query_by_default(self, monkeypatch):
        monkeypatch.setattr(VERSION_FLAG, True)
        client = mock.MagicMock(spec=["stop_query_execution"])
        client.stop_query_execution = AsyncMock(spec=["__call__"])
        trigger = AthenaTrigger(
            query_execution_id="query_id", waiter_delay=30, waiter_max_attempts=60, aws_conn_id=None
        )

        with mock.patch.object(AthenaTrigger, "hook", autospec=True, return_value=_make_hook(client)):
            await trigger.on_kill()

        client.stop_query_execution.assert_awaited_once_with(QueryExecutionId="query_id")

    @pytest.mark.asyncio
    async def test_on_kill_logs_stop_failure(self, monkeypatch, caplog):
        monkeypatch.setattr(VERSION_FLAG, True)
        client = mock.MagicMock(spec=["stop_query_execution"])
        client.stop_query_execution = AsyncMock(
            spec=["__call__"],
            side_effect=ClientError({"Error": {"Code": "AccessDeniedException"}}, "StopQueryExecution"),
        )
        trigger = AthenaTrigger(
            query_execution_id="query_id", waiter_delay=30, waiter_max_attempts=60, aws_conn_id=None
        )

        with mock.patch.object(AthenaTrigger, "hook", autospec=True, return_value=_make_hook(client)):
            await trigger.on_kill()

        client.stop_query_execution.assert_awaited_once()
        assert "Failed to stop Athena query query_id. It may still be running." in caplog.messages

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("cancel_on_kill", "airflow_3_4_plus"),
        [
            pytest.param(False, True, id="disabled"),
            pytest.param(True, False, id="before-airflow-3-4"),
        ],
    )
    async def test_on_kill_leaves_query_running(self, monkeypatch, cancel_on_kill, airflow_3_4_plus):
        monkeypatch.setattr(VERSION_FLAG, airflow_3_4_plus)
        trigger = AthenaTrigger(
            query_execution_id="query_id",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id=None,
            cancel_on_kill=cancel_on_kill,
        )

        with mock.patch.object(AthenaTrigger, "hook", autospec=True) as hook:
            await trigger.on_kill()

        hook.assert_not_called()


class TestAthenaSparkTrigger:
    @pytest.mark.parametrize(
        "aws_kwargs",
        [
            pytest.param({}, id="defaults"),
            pytest.param(
                {
                    "region_name": "eu-west-1",
                    "verify": False,
                    "botocore_config": {"read_timeout": 42},
                },
                id="custom-aws-settings",
            ),
        ],
    )
    def test_serialization(self, aws_kwargs):
        expected_kwargs = {
            "calculation_execution_id": "test_calculation_execution_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
            **aws_kwargs,
        }
        trigger = AthenaSparkTrigger(**expected_kwargs)

        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.amazon.aws.triggers.athena.AthenaSparkTrigger"
        assert kwargs == expected_kwargs
        assert AthenaSparkTrigger(**kwargs).serialize() == (classpath, kwargs)

    def test_waiter_configuration(self):
        calculation_execution_id = "test_calculation_execution_id"

        trigger = AthenaSparkTrigger(
            calculation_execution_id=calculation_execution_id,
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
        )

        assert trigger.aws_hook_class is AthenaHook
        assert trigger.waiter_name == "spark_calculation_terminal"
        assert trigger.waiter_args == {
            "CalculationExecutionId": calculation_execution_id,
        }
        assert trigger.status_queries == ["Status.State", "Status.StateChangeReason"]
        assert trigger.return_value == calculation_execution_id

    @pytest.mark.parametrize(("cancel_on_kill", "serialized"), [(True, False), (False, True)])
    def test_serialize_writes_cancel_on_kill_only_when_disabled(self, cancel_on_kill, serialized):
        trigger = AthenaSparkTrigger(calculation_execution_id="calc_id", cancel_on_kill=cancel_on_kill)
        _, kwargs = trigger.serialize()
        assert ("cancel_on_kill" in kwargs) is serialized
        assert AthenaSparkTrigger(**kwargs).cancel_on_kill is cancel_on_kill

    @pytest.mark.asyncio
    async def test_on_kill_stops_calculation_by_default(self, monkeypatch):
        monkeypatch.setattr(VERSION_FLAG, True)
        client = mock.MagicMock(spec=["stop_calculation_execution"])
        client.stop_calculation_execution = AsyncMock(spec=["__call__"])
        trigger = AthenaSparkTrigger(calculation_execution_id="calc_id")

        with mock.patch.object(AthenaSparkTrigger, "hook", autospec=True, return_value=_make_hook(client)):
            await trigger.on_kill()

        client.stop_calculation_execution.assert_awaited_once_with(CalculationExecutionId="calc_id")

    @pytest.mark.asyncio
    async def test_on_kill_logs_stop_failure(self, monkeypatch, caplog):
        monkeypatch.setattr(VERSION_FLAG, True)
        client = mock.MagicMock(spec=["stop_calculation_execution"])
        client.stop_calculation_execution = AsyncMock(
            spec=["__call__"],
            side_effect=ClientError({"Error": {"Code": "AccessDeniedException"}}, "StopCalculationExecution"),
        )
        trigger = AthenaSparkTrigger(calculation_execution_id="calc_id")

        with mock.patch.object(AthenaSparkTrigger, "hook", autospec=True, return_value=_make_hook(client)):
            await trigger.on_kill()

        client.stop_calculation_execution.assert_awaited_once()
        assert "Failed to stop Athena Spark calculation calc_id. It may still be running." in caplog.messages

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("cancel_on_kill", "airflow_3_4_plus"),
        [
            pytest.param(False, True, id="disabled"),
            pytest.param(True, False, id="before-airflow-3-4"),
        ],
    )
    async def test_on_kill_leaves_calculation_running(self, monkeypatch, cancel_on_kill, airflow_3_4_plus):
        monkeypatch.setattr(VERSION_FLAG, airflow_3_4_plus)
        trigger = AthenaSparkTrigger(calculation_execution_id="calc_id", cancel_on_kill=cancel_on_kill)

        with mock.patch.object(AthenaSparkTrigger, "hook", autospec=True) as hook:
            await trigger.on_kill()

        hook.assert_not_called()

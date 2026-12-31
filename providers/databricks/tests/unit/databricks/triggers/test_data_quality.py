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
from unittest import mock

import pytest
import time_machine

from airflow.providers.databricks.exceptions import (
    DatabricksDataQualityError,
    DatabricksDataQualityRefreshFailedError,
    DatabricksDataQualityTimeout,
    DatabricksSqlExecutionTimeout,
)
from airflow.providers.databricks.hooks.data_quality import DatabricksDataQualityHook
from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
from airflow.providers.databricks.triggers.data_quality import (
    DatabricksAnomalyDetectionTrigger,
    DatabricksDataQualityRefreshTrigger,
)


@pytest.fixture
def trigger():
    return DatabricksDataQualityRefreshTrigger(
        table_id="table-id",
        refresh_id=42,
        databricks_conn_id="custom",
        timeout=120,
        polling_period_seconds=10,
        retry_limit=4,
        retry_delay=2,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "status"),
    [
        (None, "success"),
        (
            DatabricksDataQualityRefreshFailedError(42, "MONITOR_REFRESH_STATE_CANCELED"),
            "MONITOR_REFRESH_STATE_CANCELED",
        ),
        (DatabricksDataQualityTimeout("expired"), "timeout"),
        (DatabricksDataQualityError("failed"), "error"),
    ],
)
@mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
async def test_poll_refresh(wait, trigger, error, status):
    wait.side_effect = error
    events = [event.payload async for event in trigger.run()]
    assert events == [{"ref": {"table_id": "table-id", "refresh_id": 42}, "status": status}]
    hook = wait.await_args.args[0]
    assert (hook.databricks_conn_id, hook.retry_limit, hook.retry_delay) == ("custom", 4, 2)
    wait.assert_awaited_once_with(hook, "table-id", 42, timeout=120, polling_period_seconds=10)


@pytest.mark.asyncio
@mock.patch.object(DatabricksDataQualityHook, "a_wait_for_refresh", autospec=True)
async def test_trigger_cancellation_propagates(wait, trigger):
    wait.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await anext(trigger.run())


@pytest.mark.asyncio
@time_machine.travel("2025-01-01T00:00:00Z", tick=False)
@mock.patch.object(DatabricksSqlHook, "run", autospec=True, side_effect=RuntimeError("Query failed"))
async def test_trigger_propagates_query_error(run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name="main.sales.orders",
        databricks_conn_id="custom",
        poke_interval=0,
        end_time=1735689690,
    )
    with pytest.raises(RuntimeError, match="Query failed"):
        await anext(trigger.run())


@pytest.mark.asyncio
@time_machine.travel("2025-01-01T00:00:00Z", tick=False)
@mock.patch.object(DatabricksSqlHook, "run", autospec=True)
@mock.patch("airflow.providers.databricks.triggers.data_quality.sleep", autospec=True)
async def test_expired_trigger_does_not_query(sleep, run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name="main.sales.orders", databricks_conn_id="custom", poke_interval=300, end_time=1735689600
    )
    assert [event.payload async for event in trigger.run()] == [{"status": "timeout"}]
    sleep.assert_not_awaited()
    run.assert_not_called()


@pytest.mark.asyncio
@mock.patch("airflow.providers.databricks.triggers.data_quality.sleep", autospec=True)
@mock.patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_trigger_limits_sleep_to_remaining_time(run, sleep):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name="main.sales.orders", databricks_conn_id="custom", poke_interval=300, end_time=1735689610
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:
        sleep.side_effect = clock.shift
        assert [event.payload async for event in trigger.run()] == [{"status": "timeout"}]
    sleep.assert_awaited_once_with(10)
    run.assert_not_called()


@pytest.mark.asyncio
@mock.patch("airflow.providers.databricks.triggers.data_quality.to_thread", autospec=True)
@mock.patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_expiry_in_thread_queue_prevents_query(run, to_thread):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name="main.sales.orders", databricks_conn_id="custom", poke_interval=0, end_time=1735689610
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:

        def delayed_start(func, *args):
            clock.shift(11)
            return func(*args)

        to_thread.side_effect = delayed_start
        assert [event.payload async for event in trigger.run()] == [{"status": "timeout"}]
    run.assert_not_called()


@pytest.mark.asyncio
@mock.patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_trigger_rejects_late_healthy_result(run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name="main.sales.orders", databricks_conn_id="custom", poke_interval=0, end_time=1735689610
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:

        def late_result(*args, **kwargs):
            clock.shift(11)
            return ("Healthy",)

        run.side_effect = late_result
        assert [event.payload async for event in trigger.run()] == [{"status": "timeout"}]


@pytest.mark.asyncio
@time_machine.travel("2025-01-01T00:00:00Z", tick=False)
@mock.patch.object(
    DatabricksSqlHook, "run", autospec=True, side_effect=DatabricksSqlExecutionTimeout("Timed out")
)
async def test_trigger_reports_sql_timeout(run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name="main.sales.orders", databricks_conn_id="custom", poke_interval=0, end_time=1735689690
    )
    assert [event.payload async for event in trigger.run()] == [{"status": "timeout"}]

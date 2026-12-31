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

from datetime import timedelta
from unittest.mock import patch

import pytest
import time_machine

from airflow.providers.common.compat.sdk import (
    AirflowSensorTimeout,
    AirflowSkipException,
    BaseSensorOperator,
    TaskDeferred,
)
from airflow.providers.databricks.exceptions import (
    DatabricksDataQualityError,
    DatabricksDataQualityTimeout,
    DatabricksSqlExecutionTimeout,
)
from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
from airflow.providers.databricks.sensors.data_quality import DatabricksAnomalyDetectionSensor
from airflow.providers.databricks.triggers.data_quality import DatabricksAnomalyDetectionTrigger

TABLE = "Main.Sales.Orders"
VERSION = "airflow.providers.databricks.sensors.data_quality.get_base_airflow_version_tuple"


@pytest.fixture
def sensor():
    return DatabricksAnomalyDetectionSensor(task_id="quality", table_name=TABLE, deferrable=False)


@pytest.mark.parametrize("row", [None, ("Unknown",)])
@patch.object(DatabricksSqlHook, "run", autospec=True)
def test_wait_for_latest_result(run, sensor, row):
    run.return_value = row
    assert sensor.poke({}) is False
    hook, sql = run.call_args.args
    assert hook.databricks_conn_id == "databricks_default"
    assert hook.additional_params["use_inline_params"] is False
    assert run.call_args.kwargs["execution_timeout"] == timedelta(seconds=sensor.timeout)
    assert "ORDER BY event_time DESC LIMIT 1" in sql
    assert run.call_args.kwargs["parameters"] == ["main", "sales", "orders"]


@pytest.mark.parametrize("status", ["Healthy", "Training"])
@patch.object(DatabricksSqlHook, "run", autospec=True)
def test_success(run, sensor, status, caplog):
    run.return_value = (status,)
    sensor.execute(context={})
    assert any("Training" in record.getMessage() for record in caplog.records) == (status == "Training")


@pytest.mark.parametrize("status", ["Unhealthy", "Error", "Unexpected", None])
@patch.object(DatabricksSqlHook, "run", autospec=True)
def test_fail_closed(run, sensor, status):
    run.return_value = (status,)
    with pytest.raises(DatabricksDataQualityError, match=TABLE):
        sensor.poke({})


@pytest.mark.parametrize("name", ["sales.orders", "`main`.`sales`.`orders`"])
def test_invalid_table(sensor, name):
    sensor.table_name = name
    with pytest.raises(ValueError, match="three-level"):
        sensor.poke({})


@pytest.mark.parametrize("release", [(3, 0, 0), (3, 2, 1)])
@patch(VERSION, autospec=True)
@patch.object(BaseSensorOperator, "execute", autospec=True)
def test_older_triggerer_falls_back_to_worker(execute, version, sensor, release):
    version.return_value = release
    sensor.deferrable = True
    sensor.execute(context={})
    execute.assert_called_once_with(sensor, {})


@pytest.mark.asyncio
@time_machine.travel("2025-01-01T00:00:00Z", tick=False)
@pytest.mark.parametrize("release", [(2, 11, 0), (3, 2, 2)])
@patch(VERSION, autospec=True)
@patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_deferred_training(run, version, release):
    version.return_value = release
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality",
        table_name=TABLE,
        databricks_conn_id="custom",
        deferrable=True,
        poke_interval=0,
        timeout=90,
    )
    run.side_effect = [None, ("Unknown",), ("Training",)]
    with pytest.raises(TaskDeferred) as exc:
        sensor.execute(context={})
    assert exc.value.timeout == timedelta(seconds=90)
    assert exc.value.method_name == "execute_complete"
    path, kwargs = exc.value.trigger.serialize()
    assert path == "airflow.providers.databricks.triggers.data_quality.DatabricksAnomalyDetectionTrigger"
    assert kwargs == {
        "table_name": TABLE,
        "databricks_conn_id": "custom",
        "poke_interval": 0,
        "end_time": 1735689690,
    }
    with time_machine.travel("2025-01-01T00:01:00Z", tick=False):
        events = [event.payload async for event in DatabricksAnomalyDetectionTrigger(**kwargs).run()]
    assert run.call_args.kwargs["execution_timeout"] == timedelta(seconds=30)
    assert events == [{"status": "Training"}]
    assert run.call_args.args[0].databricks_conn_id == "custom"


def test_strict_training_on_resume(sensor):
    sensor.fail_on_training = True
    with pytest.raises(DatabricksDataQualityError, match="Training"):
        sensor.execute_complete({}, {"status": "Training"})


@patch.object(DatabricksSqlHook, "run", autospec=True, side_effect=RuntimeError("Query failed"))
def test_query_error_is_not_pending(run, sensor):
    with pytest.raises(RuntimeError, match="Query failed"):
        sensor.poke({})


@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "run", autospec=True, return_value=("Healthy",))
def test_ready_before_deferral(run, version, sensor):
    sensor.deferrable = True
    sensor.execute(context={})
    run.assert_called_once()


@pytest.mark.asyncio
@time_machine.travel("2025-01-01T00:00:00Z", tick=False)
@patch.object(DatabricksSqlHook, "run", autospec=True, side_effect=RuntimeError("Query failed"))
async def test_trigger_propagates_query_error(run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name=TABLE,
        databricks_conn_id="custom",
        poke_interval=0,
        end_time=1735689690,
    )
    with pytest.raises(RuntimeError, match="Query failed"):
        await anext(trigger.run())


@pytest.mark.asyncio
@time_machine.travel("2025-01-01T00:00:00Z", tick=False)
@patch.object(DatabricksSqlHook, "run", autospec=True)
@patch("airflow.providers.databricks.triggers.data_quality.sleep", autospec=True)
async def test_expired_trigger_does_not_query(sleep, run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name=TABLE, databricks_conn_id="custom", poke_interval=300, end_time=1735689600
    )
    with pytest.raises(DatabricksDataQualityTimeout):
        await anext(trigger.run())
    sleep.assert_not_awaited()
    run.assert_not_called()


@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "run", autospec=True, return_value=("Unhealthy",))
def test_never_fail_skips_on_first_check(run, version):
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality", table_name=TABLE, deferrable=True, never_fail=True
    )
    with pytest.raises(AirflowSkipException):
        sensor.execute(context={})


@pytest.mark.parametrize(
    ("soft_fail", "expected"), [(True, AirflowSkipException), (False, AirflowSensorTimeout)]
)
@patch.object(DatabricksSqlHook, "run", autospec=True, side_effect=DatabricksSqlExecutionTimeout("Timed out"))
def test_sql_timeout_respects_soft_fail(run, sensor, soft_fail, expected):
    sensor.soft_fail = soft_fail
    with pytest.raises(expected):
        sensor.execute(context={})


@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "run", autospec=True, side_effect=[None, ("Unhealthy",)])
def test_soft_fail_preserves_worker_failure_after_waiting(run, version):
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality", table_name=TABLE, deferrable=True, soft_fail=True, poke_interval=0
    )
    with pytest.raises(DatabricksDataQualityError, match="Unhealthy"):
        sensor.execute(context={})


@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(
    DatabricksSqlHook, "run", autospec=True, side_effect=[RuntimeError("Query failed"), ("Healthy",)]
)
def test_silent_fail_retries_query_on_worker(run, version):
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality", table_name=TABLE, deferrable=True, silent_fail=True, poke_interval=0
    )
    sensor.execute(context={})
    assert run.call_count == 2


@pytest.mark.asyncio
@patch("airflow.providers.databricks.triggers.data_quality.sleep", autospec=True)
@patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_trigger_limits_sleep_to_remaining_time(run, sleep):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name=TABLE, databricks_conn_id="custom", poke_interval=300, end_time=1735689610
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:
        sleep.side_effect = clock.shift
        with pytest.raises(DatabricksDataQualityTimeout):
            await anext(trigger.run())
    sleep.assert_awaited_once_with(10)
    run.assert_not_called()


@pytest.mark.parametrize(("timeout", "elapsed"), [(60, 50), (12.5, 2.25)])
@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "run", autospec=True)
def test_first_poll_counts_toward_deadline(run, version, timeout, elapsed):
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality", table_name=TABLE, deferrable=True, timeout=timeout
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:
        run.side_effect = lambda *args, **kwargs: clock.shift(elapsed)
        with pytest.raises(TaskDeferred) as exc:
            sensor.execute(context={})
    assert exc.value.timeout == timedelta(seconds=timeout - elapsed)
    assert exc.value.trigger.end_time == 1735689600 + timeout


@pytest.mark.parametrize("elapsed", [15, 16])
@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "run", autospec=True)
def test_first_poll_exhausts_timeout(run, version, elapsed):
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality", table_name=TABLE, deferrable=True, timeout=15
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:
        run.side_effect = lambda *args, **kwargs: clock.shift(elapsed)
        with pytest.raises(AirflowSensorTimeout):
            sensor.execute(context={})


@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "run", autospec=True, return_value=None)
@patch.object(BaseSensorOperator, "execute", autospec=True)
def test_backoff_uses_worker(execute, run, version):
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality", table_name=TABLE, deferrable=True, exponential_backoff=True, max_wait=5
    )
    sensor.execute(context={})
    execute.assert_called_once_with(sensor, {})
    run.assert_not_called()


@pytest.mark.asyncio
@patch("airflow.providers.databricks.triggers.data_quality.to_thread", autospec=True)
@patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_expiry_in_thread_queue_prevents_query(run, to_thread):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name=TABLE, databricks_conn_id="custom", poke_interval=0, end_time=1735689610
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:

        def delayed_start(func, *args):
            clock.shift(11)
            return func(*args)

        to_thread.side_effect = delayed_start
        with pytest.raises(DatabricksDataQualityTimeout):
            await anext(trigger.run())
    run.assert_not_called()


@pytest.mark.asyncio
@patch.object(DatabricksSqlHook, "run", autospec=True)
async def test_trigger_rejects_late_healthy_result(run):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name=TABLE, databricks_conn_id="custom", poke_interval=0, end_time=1735689610
    )
    with time_machine.travel("2025-01-01T00:00:00Z", tick=False) as clock:

        def late_result(*args, **kwargs):
            clock.shift(11)
            return ("Healthy",)

        run.side_effect = late_result
        with pytest.raises(DatabricksDataQualityTimeout):
            await anext(trigger.run())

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

from airflow.providers.common.compat.sdk import BaseSensorOperator, TaskDeferred
from airflow.providers.databricks.exceptions import DatabricksDataQualityError
from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
from airflow.providers.databricks.sensors.data_quality import DatabricksAnomalyDetectionSensor
from airflow.providers.databricks.triggers.data_quality import DatabricksAnomalyDetectionTrigger

TABLE = "Main.Sales.Orders"
VERSION = "airflow.providers.databricks.sensors.data_quality.get_base_airflow_version_tuple"


@pytest.fixture
def sensor():
    return DatabricksAnomalyDetectionSensor(task_id="quality", table_name=TABLE, deferrable=False)


@pytest.mark.parametrize("row", [None, ("Unknown",)])
@patch.object(DatabricksSqlHook, "get_first", autospec=True)
def test_wait_for_latest_result(get_first, sensor, row):
    get_first.return_value = row
    assert sensor.poke({}) is False
    hook, sql = get_first.call_args.args
    assert hook.databricks_conn_id == "databricks_default"
    assert "ORDER BY event_time DESC LIMIT 1" in sql
    assert get_first.call_args.kwargs["parameters"] == ["main", "sales", "orders"]


@pytest.mark.parametrize("status", ["Healthy", "Training"])
@patch.object(DatabricksSqlHook, "get_first", autospec=True)
def test_success(get_first, sensor, status, caplog):
    get_first.return_value = (status,)
    sensor.execute(context={})
    assert any("Training" in record.getMessage() for record in caplog.records) == (status == "Training")


@pytest.mark.parametrize("status", ["Unhealthy", "Error", "Unexpected", None])
@patch.object(DatabricksSqlHook, "get_first", autospec=True)
def test_fail_closed(get_first, sensor, status):
    get_first.return_value = (status,)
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
@pytest.mark.parametrize("release", [(2, 11, 0), (3, 2, 2)])
@patch(VERSION, autospec=True)
@patch.object(DatabricksSqlHook, "get_first", autospec=True)
async def test_deferred_training(get_first, version, release):
    version.return_value = release
    sensor = DatabricksAnomalyDetectionSensor(
        task_id="quality",
        table_name=TABLE,
        databricks_conn_id="custom",
        deferrable=True,
        poke_interval=0,
        timeout=90,
    )
    get_first.side_effect = [None, ("Unknown",), ("Training",)]
    with pytest.raises(TaskDeferred) as exc:
        sensor.execute(context={})
    assert exc.value.timeout == timedelta(seconds=90)
    assert exc.value.method_name == "execute_complete"
    path, kwargs = exc.value.trigger.serialize()
    assert path == "airflow.providers.databricks.triggers.data_quality.DatabricksAnomalyDetectionTrigger"
    assert kwargs == {"table_name": TABLE, "databricks_conn_id": "custom", "poke_interval": 0}
    events = [event.payload async for event in DatabricksAnomalyDetectionTrigger(**kwargs).run()]
    assert events == [{"status": "Training"}]
    assert get_first.call_args.args[0].databricks_conn_id == "custom"


def test_strict_training_on_resume(sensor):
    sensor.fail_on_training = True
    with pytest.raises(DatabricksDataQualityError, match="Training"):
        sensor.execute_complete({}, {"status": "Training"})


@patch.object(DatabricksSqlHook, "get_first", autospec=True, side_effect=RuntimeError("Query failed"))
def test_query_error_is_not_pending(get_first, sensor):
    with pytest.raises(RuntimeError, match="Query failed"):
        sensor.poke({})


@patch(VERSION, autospec=True, return_value=(3, 3, 0))
@patch.object(DatabricksSqlHook, "get_first", autospec=True, return_value=("Healthy",))
def test_ready_before_deferral(get_first, version, sensor):
    sensor.deferrable = True
    sensor.execute(context={})
    get_first.assert_called_once()


@pytest.mark.asyncio
@patch.object(DatabricksSqlHook, "get_first", autospec=True, side_effect=RuntimeError("Query failed"))
async def test_trigger_propagates_query_error(get_first):
    trigger = DatabricksAnomalyDetectionTrigger(
        table_name=TABLE,
        databricks_conn_id="custom",
        poke_interval=0,
    )
    with pytest.raises(RuntimeError, match="Query failed"):
        await anext(trigger.run())

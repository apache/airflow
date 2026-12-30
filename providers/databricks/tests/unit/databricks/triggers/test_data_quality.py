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

from airflow.providers.databricks.exceptions import (
    DatabricksDataQualityError,
    DatabricksDataQualityRefreshFailedError,
    DatabricksDataQualityTimeout,
)
from airflow.providers.databricks.hooks.data_quality import DatabricksDataQualityHook
from airflow.providers.databricks.triggers.data_quality import DatabricksDataQualityRefreshTrigger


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

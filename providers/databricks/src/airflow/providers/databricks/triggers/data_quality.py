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
"""Trigger for Databricks data quality refreshes."""

from __future__ import annotations

from asyncio import sleep, to_thread
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from airflow.providers.databricks.exceptions import (
    DatabricksDataQualityRefreshFailedError,
    DatabricksDataQualityTimeout,
    DatabricksSqlExecutionTimeout,
)
from airflow.providers.databricks.hooks.data_quality import (
    DatabricksDataQualityHook,
    _build_read_retry_args,
    _get_anomaly_status,
)
from airflow.triggers.base import BaseTrigger, TriggerEvent


class DatabricksDataQualityRefreshTrigger(BaseTrigger):
    """Poll the submitted table refresh until it succeeds, fails or times out."""

    def __init__(
        self,
        *,
        table_id: str,
        refresh_id: int,
        databricks_conn_id: str,
        timeout: float,
        polling_period_seconds: float,
        retry_limit: int,
        retry_delay: float,
        retry_args: dict[Any, Any] | None = None,
    ) -> None:
        super().__init__()
        self.table_id = table_id
        self.refresh_id = refresh_id
        self.databricks_conn_id = databricks_conn_id
        self.timeout = timeout
        self.polling_period_seconds = polling_period_seconds
        self.retry_limit = retry_limit
        self.retry_delay = retry_delay
        self.retry_args = retry_args

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return "airflow.providers.databricks.triggers.data_quality.DatabricksDataQualityRefreshTrigger", {
            "table_id": self.table_id,
            "refresh_id": self.refresh_id,
            "databricks_conn_id": self.databricks_conn_id,
            "timeout": self.timeout,
            "polling_period_seconds": self.polling_period_seconds,
            "retry_limit": self.retry_limit,
            "retry_delay": self.retry_delay,
            "retry_args": self.retry_args,
        }

    async def run(self) -> AsyncIterator[TriggerEvent]:
        ref = {"table_id": self.table_id, "refresh_id": self.refresh_id}
        try:
            hook = DatabricksDataQualityHook(
                databricks_conn_id=self.databricks_conn_id,
                retry_limit=self.retry_limit,
                retry_delay=self.retry_delay,
                retry_args=_build_read_retry_args(self.retry_args, self.retry_limit, self.retry_delay),
                caller=type(self).__name__,
            )
            await hook.a_wait_for_refresh(
                self.table_id,
                self.refresh_id,
                timeout=self.timeout,
                polling_period_seconds=self.polling_period_seconds,
            )
        except DatabricksDataQualityRefreshFailedError as err:
            status = err.state
        except DatabricksDataQualityTimeout:
            status = "timeout"
        except Exception:
            self.log.exception("Polling data quality refresh %s failed", self.refresh_id)
            status = "error"
        else:
            status = "success"
        yield TriggerEvent({"ref": ref, "status": status})


class DatabricksAnomalyDetectionTrigger(BaseTrigger):
    """Wait for a table to have an anomaly detection result other than Unknown."""

    def __init__(
        self, *, table_name: str, databricks_conn_id: str, poke_interval: float, end_time: float
    ) -> None:
        super().__init__()
        self.table_name = table_name
        self.databricks_conn_id = databricks_conn_id
        self.poke_interval = poke_interval
        self.end_time = end_time

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return "airflow.providers.databricks.triggers.data_quality.DatabricksAnomalyDetectionTrigger", {
            "table_name": self.table_name,
            "databricks_conn_id": self.databricks_conn_id,
            "poke_interval": self.poke_interval,
            "end_time": self.end_time,
        }

    def _get_remaining_time(self) -> float:
        remaining = self.end_time - datetime.now(UTC).timestamp()
        if remaining <= 0:
            raise DatabricksDataQualityTimeout(
                f"Timed out waiting for anomaly detection for {self.table_name}."
            )
        return remaining

    def _poll(self) -> str | None:
        return _get_anomaly_status(self.table_name, self.databricks_conn_id, self._get_remaining_time())

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            while True:
                await sleep(min(self.poke_interval, self._get_remaining_time()))
                status = await to_thread(self._poll)
                self._get_remaining_time()
                if status is not None:
                    break
        except (DatabricksDataQualityTimeout, DatabricksSqlExecutionTimeout):
            status = "timeout"
        yield TriggerEvent({"status": status})

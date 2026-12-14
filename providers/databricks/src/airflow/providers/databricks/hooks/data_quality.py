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
"""Refresh Databricks data profiling monitors."""

from __future__ import annotations

import asyncio
import math
from asyncio import sleep
from datetime import timedelta
from typing import Any
from urllib.parse import quote

from tenacity import stop_after_attempt, wait_exponential

from airflow.providers.databricks.exceptions import (
    DatabricksDataQualityError,
    DatabricksDataQualityRefreshFailedError,
    DatabricksDataQualityTimeout,
)
from airflow.providers.databricks.hooks.databricks_base import BaseDatabricksHook

_REFRESH_ENDPOINT = "data-quality/v1/monitors/table"
_PENDING_STATES = frozenset({"MONITOR_REFRESH_STATE_PENDING", "MONITOR_REFRESH_STATE_RUNNING"})
_FAILURE_STATES = frozenset({"MONITOR_REFRESH_STATE_FAILED", "MONITOR_REFRESH_STATE_CANCELED"})


def _build_read_retry_args(
    retry_args: dict[Any, Any] | None, retry_limit: int, retry_delay: float
) -> dict[Any, Any] | None:
    if not retry_args:
        return retry_args
    return {
        "stop": stop_after_attempt(retry_limit),
        "wait": wait_exponential(min=retry_delay, max=2**retry_limit),
        **retry_args,
    }


def _extract_refresh_state(refresh: dict[str, Any], refresh_id: int) -> str:
    state = refresh.get("state")
    if state == "MONITOR_REFRESH_STATE_UNKNOWN":
        raise DatabricksDataQualityError(
            f"Databricks reported MONITOR_REFRESH_STATE_UNKNOWN for refresh {refresh_id}."
        )
    if not isinstance(state, str) or state not in _PENDING_STATES | _FAILURE_STATES | {
        "MONITOR_REFRESH_STATE_SUCCESS"
    }:
        raise DatabricksDataQualityError(f"Data quality refresh {refresh_id} returned an unrecognized state.")
    return state


class DatabricksDataQualityHook(BaseDatabricksHook):
    """Use the Data Quality Monitoring REST API with a Databricks connection."""

    def get_table_id(self, table_name: str) -> str:
        """
        Resolve a Unity Catalog table name to its ID.

        :param table_name: Three-level Unity Catalog name.
        """
        if not table_name:
            raise ValueError("table_name must be provided.")
        table = self._do_api_call(("GET", f"2.1/unity-catalog/tables/{quote(table_name, safe='')}"))
        table_id = table.get("table_id")
        if not isinstance(table_id, str) or not table_id:
            raise DatabricksDataQualityError("Databricks returned a table without a table_id.")
        return table_id

    def create_refresh(self, table_id: str) -> int:
        """
        Start a refresh of an existing table monitor and return its refresh ID.

        :param table_id: Unity Catalog table ID.
        """
        if not table_id:
            raise ValueError("table_id must be provided.")
        refresh = self._do_api_call(("POST", f"{_REFRESH_ENDPOINT}/{quote(table_id, safe='')}/refreshes"), {})
        try:
            return int(refresh["refresh_id"])
        except (KeyError, TypeError, ValueError) as err:
            raise DatabricksDataQualityError(
                "Databricks returned a refresh without a valid refresh_id."
            ) from err

    def get_refresh_state(self, table_id: str, refresh_id: int) -> str:
        """Read and validate the status of a previously submitted refresh."""
        refresh = self._do_api_call(
            ("GET", f"{_REFRESH_ENDPOINT}/{quote(table_id, safe='')}/refreshes/{refresh_id}")
        )
        return _extract_refresh_state(refresh, refresh_id)

    def cancel_refresh(self, table_id: str, refresh_id: int) -> None:
        """Request cancellation of the identified refresh."""
        self._do_api_call(
            ("POST", f"{_REFRESH_ENDPOINT}/{quote(table_id, safe='')}/refreshes/{refresh_id}/cancel"), {}
        )

    async def a_get_refresh(self, table_id: str, refresh_id: int) -> dict[str, Any]:
        """
        Get the status of a specific table monitor refresh.

        :param table_id: Unity Catalog table ID.
        :param refresh_id: Refresh ID returned on submission.
        """
        return await self._a_do_api_call(
            ("GET", f"{_REFRESH_ENDPOINT}/{quote(table_id, safe='')}/refreshes/{refresh_id}")
        )

    @staticmethod
    def validate_wait_parameters(timeout: float, polling_period_seconds: float) -> None:
        """Validate the wait budget and polling interval before creating a refresh."""
        for name, value in (("timeout", timeout), ("polling_period_seconds", polling_period_seconds)):
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and greater than zero.")

    async def a_wait_for_refresh(
        self, table_id: str, refresh_id: int, *, timeout: float, polling_period_seconds: float = 30
    ) -> None:
        """
        Wait for the submitted refresh, managing the HTTP session within the timeout.

        :param table_id: Unity Catalog table ID.
        :param refresh_id: Refresh ID returned on submission.
        :param timeout: Maximum wait in seconds, including status requests and retries.
        :param polling_period_seconds: Interval between status requests, in seconds.
        """
        self.validate_wait_parameters(timeout, polling_period_seconds)
        budget = asyncio.timeout(timeout)
        try:
            async with budget, self:
                while True:
                    refresh = await self.a_get_refresh(table_id, refresh_id)
                    state = _extract_refresh_state(refresh, refresh_id)
                    if state == "MONITOR_REFRESH_STATE_SUCCESS":
                        return
                    if state in _FAILURE_STATES:
                        raise DatabricksDataQualityRefreshFailedError(refresh_id, state)
                    self.log.info("Data quality refresh %s is %s; waiting.", refresh_id, state)
                    await sleep(polling_period_seconds)
        except TimeoutError as err:
            if not budget.expired():
                raise
            raise DatabricksDataQualityTimeout(
                f"Data quality refresh {refresh_id} did not complete within {timeout}s."
            ) from err


def _get_anomaly_status(table_name: str, databricks_conn_id: str, timeout: float) -> str | None:
    """Return the latest reported status, or None while waiting for a result."""
    # Keep the SQL connector out of Dag parsing and the refresh-only trigger.
    from airflow.providers.common.sql.hooks.handlers import fetch_one_handler
    from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook

    parts = table_name.lower().split(".")
    if len(parts) != 3 or not all(parts) or "`" in table_name:
        raise ValueError("table_name must be an unquoted three-level name: catalog.schema.table")
    row = DatabricksSqlHook(databricks_conn_id=databricks_conn_id, use_inline_params=False).run(
        """
        SELECT status FROM system.data_quality_monitoring.table_results
        WHERE catalog_name = ? AND schema_name = ? AND table_name = ?
        ORDER BY event_time DESC LIMIT 1
        """,
        parameters=parts,
        handler=fetch_one_handler,
        execution_timeout=timedelta(seconds=timeout),
    )
    if row is None or row[0] == "Unknown":
        return None
    if not isinstance(row[0], str):
        raise DatabricksDataQualityError(f"Missing anomaly detection status for {table_name}.")
    return row[0]

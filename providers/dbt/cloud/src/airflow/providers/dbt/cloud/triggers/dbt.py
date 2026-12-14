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
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from airflow.providers.common.compat.triggers import PollingTrigger
from airflow.providers.dbt.cloud.hooks.dbt import DbtCloudHook, DbtCloudJobRunStatus
from airflow.triggers.base import TriggerEvent


class DbtCloudRunJobTrigger(PollingTrigger):
    """
    Poll the status of a dbt Cloud job until it reaches a terminal state.

    :param conn_id: The connection identifier for connecting to dbt Cloud.
    :param run_id: The ID of a dbt Cloud job run.
    :param end_time: Absolute Unix timestamp or timezone-aware UTC datetime
        by which the job must reach a terminal state.
    :param account_id: The ID of a dbt Cloud account.
    :param poll_interval: Polling interval in seconds.
    :param hook_params: Extra arguments passed to the DbtCloudHook constructor.
        Arguments that cannot be serialized to JSON are excluded.
    :param max_retries: Maximum number of additional polling retries.
    """

    def __init__(
        self,
        conn_id: str,
        run_id: int,
        end_time: float | datetime,
        poll_interval: float,
        account_id: int | None,
        hook_params: dict[str, Any] | None = None,
        max_retries: int = 0,
    ):
        if isinstance(end_time, (int, float)):
            end_time = datetime.fromtimestamp(end_time, tz=UTC)

        serializable_hook_params: dict[str, Any] = {}
        dropped_params: list[str] = []
        for name, value in (hook_params or {}).items():
            try:
                json.dumps(value)
            except (TypeError, ValueError):
                dropped_params.append(name)
            else:
                serializable_hook_params[name] = value

        super().__init__(
            end_time=end_time,
            poll_interval=poll_interval,
            max_retries=max_retries,
            serialized_fields={
                "run_id": run_id,
                "account_id": account_id,
                "conn_id": conn_id,
                "hook_params": serializable_hook_params,
            },
        )
        self.run_id = run_id
        self.account_id = account_id
        self.conn_id = conn_id
        self.hook_params = serializable_hook_params
        self._polling_hook: DbtCloudHook | None = None

        for name in dropped_params:
            self.log.warning(
                "The trigger drops hook_params[%r] because the value cannot be serialized to JSON. "
                "The DbtCloudHook in the trigger uses the default value for this argument instead.",
                name,
            )

    @asynccontextmanager
    async def polling_context(self) -> AsyncIterator[None]:
        """Reuse the dbt Cloud hook for the lifetime of the polling loop."""
        self._polling_hook = DbtCloudHook(self.conn_id, **self.hook_params)
        try:
            yield
        finally:
            self._polling_hook = None

    async def poll(self) -> TriggerEvent | None:
        """Poll the dbt Cloud job and return an event for a terminal state."""
        # Direct poll() calls remain supported outside the managed run() loop.
        hook = self._polling_hook or DbtCloudHook(self.conn_id, **self.hook_params)
        job_run_status = await hook.get_job_status(self.run_id, self.account_id)

        if job_run_status == DbtCloudJobRunStatus.SUCCESS.value:
            return TriggerEvent(
                {
                    "status": "success",
                    "message": f"Job run {self.run_id} has completed successfully.",
                    "run_id": self.run_id,
                }
            )

        if job_run_status == DbtCloudJobRunStatus.CANCELLED.value:
            return TriggerEvent(
                {
                    "status": "cancelled",
                    "message": f"Job run {self.run_id} has been cancelled.",
                    "run_id": self.run_id,
                }
            )

        if job_run_status == DbtCloudJobRunStatus.ERROR.value:
            return TriggerEvent(
                {
                    "status": "error",
                    "message": f"Job run {self.run_id} has failed.",
                    "run_id": self.run_id,
                }
            )

        return None

    async def _cancel_job_run(self) -> None:
        """Cancel the external dbt Cloud job run."""
        hook = DbtCloudHook(self.conn_id, **self.hook_params)
        await asyncio.to_thread(
            hook.cancel_job_run,
            account_id=self.account_id,
            run_id=self.run_id,
        )

    async def on_kill(self) -> None:
        """Cancel the dbt Cloud job when the deferred task is killed."""
        await self._cancel_job_run()

    async def on_timeout(self) -> None:
        """Cancel the dbt Cloud job when the deferred task exceeds its execution timeout."""
        await self._cancel_job_run()

    async def build_error_event(self, error: Exception) -> TriggerEvent:
        """Build an error event for an unexpected polling failure."""
        return TriggerEvent({"status": "error", "message": str(error), "run_id": self.run_id})

    async def build_timeout_event(self) -> TriggerEvent:
        """Build an error event when the polling deadline expires."""
        return TriggerEvent(
            {
                "status": "error",
                "message": f"Job run {self.run_id} has not reached a terminal status within the configured timeout.",
                "run_id": self.run_id,
            }
        )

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
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from airbyte_api.models import JobStatusEnum

from airflow.providers.airbyte.hooks.airbyte import AirbyteHook
from airflow.providers.common.compat.triggers import PollingTrigger
from airflow.triggers.base import TriggerEvent


class AirbyteSyncTrigger(PollingTrigger):
    """
    Poll the status of an Airbyte Sync job until it reaches a terminal state.

    :param conn_id: The connection identifier for connecting to Airbyte.
    :param job_id: The ID of an Airbyte Sync job.
    :param end_time: Absolute Unix timestamp or timezone-aware datetime
        by which the job must reach a terminal state.
    :param poll_interval: Polling interval in seconds.
    :param max_retries: Maximum number of additional polling retries.
    """

    def __init__(
        self,
        job_id: int,
        conn_id: str,
        end_time: float | datetime,
        poll_interval: float,
        max_retries: int = 0,
    ):
        if isinstance(end_time, (int, float)):
            end_time = datetime.fromtimestamp(end_time, tz=UTC)

        super().__init__(
            end_time=end_time,
            poll_interval=poll_interval,
            max_retries=max_retries,
            serialized_fields={
                "job_id": job_id,
                "conn_id": conn_id,
            },
        )
        self.job_id = job_id
        self.conn_id = conn_id
        self._polling_hook: AirbyteHook | None = None

    @asynccontextmanager
    async def polling_context(self) -> AsyncIterator[None]:
        """Reuse the Airbyte hook throughout the polling lifecycle."""
        self._polling_hook = AirbyteHook(airbyte_conn_id=self.conn_id)
        try:
            yield
        finally:
            self._polling_hook = None

    async def on_timeout(self) -> None:
        """Cancel the Airbyte job when the deferred task exceeds its execution timeout."""
        hook = AirbyteHook(airbyte_conn_id=self.conn_id)
        try:
            await asyncio.to_thread(hook.cancel_job, job_id=self.job_id)
        except Exception:
            self.log.warning(
                "Failed to cancel Airbyte job %s during timeout cleanup",
                self.job_id,
                exc_info=True,
            )

    async def poll(self) -> TriggerEvent | None:
        """Poll the Airbyte job and return an event when it reaches a terminal state."""
        if self._polling_hook is None:
            raise RuntimeError("Airbyte polling hook is not initialized")

        job_run_status = await asyncio.to_thread(self._polling_hook.get_job_status, self.job_id)

        if job_run_status == JobStatusEnum.SUCCEEDED:
            return TriggerEvent(
                {
                    "status": "success",
                    "message": f"Job run {self.job_id} has completed successfully.",
                    "job_id": self.job_id,
                }
            )

        if job_run_status == JobStatusEnum.CANCELLED:
            return TriggerEvent(
                {
                    "status": "cancelled",
                    "message": f"Job run {self.job_id} has been cancelled.",
                    "job_id": self.job_id,
                }
            )

        if job_run_status in (
            JobStatusEnum.RUNNING,
            JobStatusEnum.PENDING,
            JobStatusEnum.INCOMPLETE,
        ):
            return None

        return TriggerEvent(
            {
                "status": "error",
                "message": f"Job run {self.job_id} has failed.",
                "job_id": self.job_id,
            }
        )

    async def build_error_event(self, error: Exception) -> TriggerEvent:
        """Build an error event for an unexpected polling failure."""
        return TriggerEvent(
            {
                "status": "error",
                "message": str(error),
                "job_id": self.job_id,
            }
        )

    async def build_timeout_event(self) -> TriggerEvent:
        """Build an error event when the job exceeds its polling deadline."""
        return TriggerEvent(
            {
                "status": "error",
                "message": (
                    f"Job run {self.job_id} has not reached a terminal status "
                    f"after {self.end_time.timestamp()} seconds."
                ),
                "job_id": self.job_id,
            }
        )

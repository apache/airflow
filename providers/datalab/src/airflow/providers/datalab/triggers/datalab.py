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
"""Triggers that wait for Datalab document requests and pipeline executions."""

from __future__ import annotations

import asyncio
import time
from abc import abstractmethod
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

from datalab_sdk import DatalabError, DatalabNotFoundError, DatalabProcessingError

from airflow.providers.datalab.hooks.datalab import DatalabHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from datalab_sdk import AsyncDatalabClient

DEFAULT_POLL_INTERVAL = 5
# The statuses a pipeline execution ends in, as the SDK lists them. Any other status, including one Datalab
# adds later, means the execution is still going.
TERMINAL_PIPELINE_STATUSES = ("completed", "completed_with_errors", "needs_review", "failed")


class _DatalabStatusTrigger(BaseTrigger):
    """
    Check a Datalab job's status until it finishes, without downloading its result.

    The event is small: the task fetches the result on the worker in ``execute_complete``, so a
    large result never passes through the triggerer or the metadata database. A status check that
    fails with a retryable error is tried again at the next interval. ``end_time``, a POSIX
    timestamp, bounds the wait.

    Every event has ``status``, ``external_id`` and ``message``. ``status`` is one of:

    * ``"done"``: the job finished; the task checks its result.
    * ``"failed"``: Datalab reports that the request failed, or the SDK raised
      ``DatalabProcessingError`` because Datalab ended the request, for example over the team's
      page quota.
    * ``"not_found"``: Datalab answered 404. The result may have expired or been deleted, or the ID
      may belong to another team.
    * ``"error"``: checking the status failed in a way another try cannot fix, such as a bad API key.
    * ``"timeout"``: the job was still running at ``end_time``.
    """

    def __init__(
        self,
        *,
        datalab_conn_id: str = DatalabHook.default_conn_name,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
        end_time: float | None = None,
    ) -> None:
        super().__init__()
        self.datalab_conn_id = datalab_conn_id
        self.poll_interval = poll_interval
        self.end_time = end_time

    @property
    @abstractmethod
    def external_id(self) -> str: ...

    @abstractmethod
    async def check_done(self, client: AsyncDatalabClient) -> TriggerEvent | None:
        """Return the event once the job has finished, or ``None`` while it runs."""

    def is_past_end_time(self) -> bool:
        # A wall-clock timestamp, because it is set on the worker and read in the triggerer.
        return self.end_time is not None and time.time() >= self.end_time

    def compute_sleep_seconds(self) -> float:
        """Wait ``poll_interval``, but wake at ``end_time`` so a long interval cannot overshoot it."""
        if self.end_time is None:
            return self.poll_interval
        return min(self.poll_interval, max(0.0, self.end_time - time.time()))

    def build_event(self, status: str, message: str, **fields: Any) -> TriggerEvent:
        return TriggerEvent({"status": status, "external_id": self.external_id, "message": message, **fields})

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = DatalabHook(datalab_conn_id=self.datalab_conn_id)
        async with await hook.get_async_conn() as client:
            while True:
                try:
                    done = await self.check_done(client)
                except DatalabNotFoundError as e:
                    yield self.build_event("not_found", f"Datalab has no job {self.external_id}: {e}")
                    return
                except DatalabProcessingError as e:
                    yield self.build_event("failed", f"{self.external_id} failed: {e}")
                    return
                except DatalabError as e:
                    if not e.retryable:
                        yield self.build_event("error", f"{type(e).__name__}: {e}")
                        return
                    self.log.warning("Checking %s failed, trying again: %s", self.external_id, e)
                else:
                    if done is not None:
                        yield done
                        return
                if self.is_past_end_time():
                    yield self.build_event(
                        "timeout", f"{self.external_id} is still running after wait_timeout"
                    )
                    return
                await asyncio.sleep(self.compute_sleep_seconds())


class DatalabRequestTrigger(_DatalabStatusTrigger):
    """
    Wait for a submitted Datalab document request (convert, extract or segment) to finish.

    :param check_url: The request's check URL, from ``SubmittedRequest.check_url``.
    :param datalab_conn_id: :ref:`Datalab connection id <howto/connection:datalab>`.
    :param poll_interval: Seconds between status checks.
    :param end_time: POSIX timestamp after which the trigger fires a ``timeout`` event; ``None`` waits
        until the job finishes.
    """

    def __init__(self, check_url: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.check_url = check_url

    @property
    def external_id(self) -> str:
        return self.check_url

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.datalab.triggers.datalab.DatalabRequestTrigger",
            {
                "check_url": self.check_url,
                "datalab_conn_id": self.datalab_conn_id,
                "poll_interval": self.poll_interval,
                "end_time": self.end_time,
            },
        )

    async def check_done(self, client: AsyncDatalabClient) -> TriggerEvent | None:
        status = await client.check_status(self.check_url)
        if not status.done:
            self.log.info("Datalab request %s is %s", status.request_id, status.status)
            return None
        if status.success is False:
            return self.build_event(
                "failed", f"Datalab request {self.check_url} failed: {status.error or 'unknown error'}"
            )
        return self.build_event("done", f"{self.check_url} finished")


class DatalabPipelineTrigger(_DatalabStatusTrigger):
    """
    Wait for a Datalab pipeline execution to leave the ``pending`` and ``running`` states.

    :param execution_id: The pipeline execution ID (``pex_...``).
    :param datalab_conn_id: :ref:`Datalab connection id <howto/connection:datalab>`.
    :param poll_interval: Seconds between status checks.
    :param end_time: POSIX timestamp after which the trigger fires a ``timeout`` event; ``None`` waits
        until the job finishes.
    """

    def __init__(self, execution_id: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.execution_id = execution_id

    @property
    def external_id(self) -> str:
        return self.execution_id

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.datalab.triggers.datalab.DatalabPipelineTrigger",
            {
                "execution_id": self.execution_id,
                "datalab_conn_id": self.datalab_conn_id,
                "poll_interval": self.poll_interval,
                "end_time": self.end_time,
            },
        )

    async def check_done(self, client: AsyncDatalabClient) -> TriggerEvent | None:
        execution = await client.get_pipeline_execution(self.execution_id)
        if execution.status not in TERMINAL_PIPELINE_STATUSES:
            self.log.info("Datalab pipeline execution %s is %s", self.execution_id, execution.status)
            return None
        # The worker reads the steps' errors and fails the task when the execution did not succeed.
        return self.build_event("done", f"{self.execution_id} finished", pipeline_status=execution.status)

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
import time
from collections.abc import AsyncIterator
from typing import Any

from airflow.providers.anthropic.hooks.anthropic import (
    MAX_CONSECUTIVE_POLL_FAILURES,
    AnthropicHook,
    AsyncAnthropicClient,
    BatchStatus,
    _is_permanent_poll_error,
)
from airflow.triggers.base import BaseTrigger, TriggerEvent


class AnthropicBatchTrigger(BaseTrigger):
    """
    Poll an Anthropic Message Batch until it reaches the terminal ``ended`` status.

    :param conn_id: The Anthropic connection ID.
    :param batch_id: The batch to poll.
    :param poll_interval: Seconds to sleep between polls.
    :param end_time: Wall-clock deadline (``time.time()`` epoch seconds) after which a
        ``timeout`` event is emitted. Wall-clock is used deliberately: the trigger is
        serialized to the metadata DB and may resume in a different triggerer process,
        so a per-process ``time.monotonic()`` value would not survive serialization.
    :param cancel_on_kill: If True (default), cancel the batch when a user kills the deferred
        task. Set to False when the waiting task does not own the batch.
    """

    def __init__(
        self,
        conn_id: str,
        batch_id: str,
        poll_interval: float,
        end_time: float,
        *,
        cancel_on_kill: bool = True,
    ) -> None:
        super().__init__()
        self.conn_id = conn_id
        self.batch_id = batch_id
        self.poll_interval = poll_interval
        self.end_time = end_time
        self.cancel_on_kill = cancel_on_kill

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize AnthropicBatchTrigger arguments and class path."""
        kwargs: dict[str, Any] = {
            "conn_id": self.conn_id,
            "batch_id": self.batch_id,
            "poll_interval": self.poll_interval,
            "end_time": self.end_time,
        }
        # Written only when not the default, so a triggerer still on an older provider version
        # (rolling upgrade, rollback) can rebuild a default trigger instead of failing on an unknown kwarg.
        if not self.cancel_on_kill:
            kwargs["cancel_on_kill"] = False
        return "airflow.providers.anthropic.triggers.batch.AnthropicBatchTrigger", kwargs

    async def on_kill(self) -> None:
        """
        Cancel the batch when a user kills the deferred task.

        Runs in the triggerer event loop on Airflow 3.3+ (a no-op override on older
        versions, which never call it). Closes the gap the operator's ``on_kill`` leaves
        for deferred tasks, which have released their worker slot. Does nothing when
        ``cancel_on_kill`` is False.
        """
        if not self.cancel_on_kill:
            return
        hook = AnthropicHook(conn_id=self.conn_id)
        try:
            await hook.acancel_batch(self.batch_id)
            self.log.info("on_kill: cancelled Anthropic batch %s", self.batch_id)
        except Exception as e:
            self.log.warning("on_kill: failed to cancel batch %s: %s", self.batch_id, e)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Poll the batch status and yield exactly one terminal event."""
        # Resolved before yielding, so the client is closed by the time the event is
        # delivered rather than whenever the suspended generator is finalized.
        yield await self._poll_until_ended(AnthropicHook(conn_id=self.conn_id))

    async def _poll_until_ended(self, hook: AnthropicHook) -> TriggerEvent:
        """Poll until the batch ends, returning the event to emit."""
        consecutive_failures = 0
        # One client for the whole wait: rebuilding per poll would open a new HTTP
        # connection (and redo any workload-identity token exchange) every interval.
        client: AsyncAnthropicClient | None = None
        try:
            while True:
                try:
                    if client is None:
                        client = await hook.get_async_conn()
                    batch = await hook.aget_batch(self.batch_id, client=client)
                except Exception as e:
                    # Tolerate transient polling errors rather than failing a (up to 24h) wait.
                    consecutive_failures += 1
                    if (
                        _is_permanent_poll_error(e)
                        or consecutive_failures >= MAX_CONSECUTIVE_POLL_FAILURES
                        or time.time() > self.end_time
                    ):
                        return TriggerEvent({"status": "error", "batch_id": self.batch_id, "message": str(e)})
                    self.log.warning("Polling batch %s failed (%s); retrying.", self.batch_id, e)
                    await asyncio.sleep(self.poll_interval)
                    continue

                consecutive_failures = 0
                self.log.debug("Batch %s status=%s", self.batch_id, batch.processing_status)
                if not BatchStatus.is_in_progress(batch.processing_status):
                    counts = batch.request_counts
                    return TriggerEvent(
                        {
                            "status": "success",
                            "batch_id": self.batch_id,
                            "message": f"Batch {self.batch_id} has ended.",
                            "request_counts": {
                                "succeeded": counts.succeeded,
                                "errored": counts.errored,
                                "canceled": counts.canceled,
                                "expired": counts.expired,
                                "processing": counts.processing,
                            },
                        }
                    )
                if time.time() > self.end_time:
                    return TriggerEvent(
                        {
                            "status": "timeout",
                            "batch_id": self.batch_id,
                            "message": (
                                f"Batch {self.batch_id} did not reach a terminal status "
                                "before the configured timeout."
                            ),
                        }
                    )
                await asyncio.sleep(self.poll_interval)
        finally:
            if client is not None:
                try:
                    await client.close()
                except Exception:
                    # A failed close must not replace the terminal event or a cancellation.
                    self.log.warning(
                        "Failed to close Anthropic client for batch %s", self.batch_id, exc_info=True
                    )

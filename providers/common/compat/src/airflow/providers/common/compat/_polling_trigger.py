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
"""Compatibility implementation of PollingTrigger for older Airflow versions."""

from __future__ import annotations

import abc
import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.triggers.base import BaseTrigger, TriggerEvent


class PollingTrigger(BaseTrigger, abc.ABC):
    """
    Base class for triggers that poll until a terminal event or deadline.

    Subclasses implement ``poll()`` and provide their own serialized
    arguments through ``serialized_fields``. The framework serializes
    the polling interval, deadline, and retry budget centrally.

    A poll returns ``None`` while the external operation is pending,
    or a ``TriggerEvent`` when it is terminal.
    """

    def __init__(
        self,
        *,
        poll_interval: float,
        end_time: datetime | None = None,
        max_retries: int = 0,
        serialized_fields: dict[str, Any] | None = None,
    ) -> None:
        super().__init__()

        if not 0 < poll_interval < float("inf"):
            raise ValueError("poll_interval must be finite and greater than zero")

        if not isinstance(max_retries, int) or isinstance(max_retries, bool) or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")

        if end_time is not None and (
            not isinstance(end_time, datetime)
            or end_time.tzinfo is None
            or end_time.utcoffset() != timedelta(0)
        ):
            raise ValueError("end_time must be a timezone-aware UTC datetime")

        self.poll_interval = poll_interval
        self.end_time = end_time
        self.max_retries = max_retries
        self.serialized_fields = serialized_fields or {}

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the polling configuration and provider-specific arguments."""
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {
                **self.serialized_fields,
                "poll_interval": self.poll_interval,
                "end_time": self.end_time,
                "max_retries": self.max_retries,
            },
        )

    @abc.abstractmethod
    async def poll(self) -> TriggerEvent | None:
        """Perform one non-blocking status check; return an event or ``None``."""

    def is_retryable_error(self, error: Exception) -> bool:
        """Whether a polling failure can be retried. Default: fail immediately."""
        return False

    async def build_error_event(self, error: Exception) -> TriggerEvent:
        """Build the event emitted when polling fails or retries are exhausted."""
        return TriggerEvent({"status": "error", "message": str(error)})

    async def build_timeout_event(self) -> TriggerEvent:
        """Build the event emitted when the trigger-managed deadline expires."""
        return TriggerEvent({"status": "timeout", "message": "Polling deadline exceeded"})

    def _deadline_reached(self) -> bool:
        return self.end_time is not None and datetime.now(UTC) >= self.end_time

    def _sleep_duration(self) -> float:
        if self.end_time is None:
            return self.poll_interval
        remaining = (self.end_time - datetime.now(UTC)).total_seconds()
        return min(self.poll_interval, max(0.0, remaining))

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Poll, applying bounded retries and trigger-managed deadline semantics."""
        consecutive_failures = 0

        while True:
            if self._deadline_reached():
                yield await self.build_timeout_event()
                return

            try:
                event = await self.poll()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                # A deadline reached during a failing poll takes precedence
                # over retry classification or an error event.
                if self._deadline_reached():
                    yield await self.build_timeout_event()
                    return

                if not self.is_retryable_error(error) or consecutive_failures >= self.max_retries:
                    yield await self.build_error_event(error)
                    return
                consecutive_failures += 1
            else:
                consecutive_failures = 0
                # Preserve a terminal result even if the deadline passed
                # while its successful poll was in flight.
                if event is not None:
                    yield event
                    return

            # Never sleep past the deadline; the next iteration emits its event.
            await asyncio.sleep(self._sleep_duration())

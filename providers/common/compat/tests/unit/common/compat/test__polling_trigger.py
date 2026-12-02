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
import inspect
import textwrap
<<<<<<< HEAD
from datetime import UTC, datetime, timedelta, timezone
=======
from datetime import UTC, datetime, timedelta
>>>>>>> 05695836ed (Add PollingTrigger compatibility support for older Airflow versions)
from unittest.mock import AsyncMock

import pytest

from airflow.providers.common.compat import _polling_trigger, triggers
from airflow.triggers.base import TriggerEvent


class SerializablePollingTrigger(_polling_trigger.PollingTrigger):
    def __init__(
        self,
        *,
        job_id: int,
        poll_interval: float,
        end_time: datetime | None = None,
        max_retries: int = 0,
    ):
        super().__init__(
            poll_interval=poll_interval,
            end_time=end_time,
            max_retries=max_retries,
            serialized_fields={"job_id": job_id},
        )
        self.job_id = job_id

    async def poll(self):
        return TriggerEvent({"job_id": self.job_id})


class TestPollingTriggerImport:
    def test_polling_trigger_is_exported(self):
        assert "PollingTrigger" in triggers.__all__

    def test_resolves_to_core_or_fallback(self):
        try:
            from airflow.triggers.polling import PollingTrigger
        except ImportError:
            assert triggers.PollingTrigger is _polling_trigger.PollingTrigger
        else:
            assert triggers.PollingTrigger is PollingTrigger

    def test_fallback_matches_core(self):
        """Ensure the fallback implementation stays synchronized with Core."""
        try:
            from airflow.triggers.polling import PollingTrigger
        except ImportError:
            pytest.skip("Core PollingTrigger is unavailable")

        fallback_source = textwrap.dedent(inspect.getsource(_polling_trigger.PollingTrigger))
        core_source = textwrap.dedent(inspect.getsource(PollingTrigger))

        assert fallback_source == core_source


class TestStandIn:
    @staticmethod
    def make_trigger(
        *,
        poll_interval=0.001,
        end_time=None,
        max_retries=0,
    ):
        class TestTrigger(_polling_trigger.PollingTrigger):
            async def poll(self):
                return await self.poll_mock()

        trigger = TestTrigger(
            poll_interval=poll_interval,
            end_time=end_time,
            max_retries=max_retries,
        )
        trigger.poll_mock = AsyncMock()
        return trigger

    @staticmethod
    async def collect_events(trigger):
        return [event async for event in trigger.run()]

    def test_serialization(self):
        """Serialize polling configuration and subclass-specific fields."""
        deadline = datetime.now(UTC)
        trigger = SerializablePollingTrigger(
            job_id=123,
            poll_interval=5,
            end_time=deadline,
            max_retries=2,
        )

        classpath, kwargs = trigger.serialize()

        assert classpath == (
            f"{SerializablePollingTrigger.__module__}.{SerializablePollingTrigger.__qualname__}"
        )
        assert kwargs == {
            "job_id": 123,
            "poll_interval": 5,
            "end_time": deadline,
            "max_retries": 2,
        }

        restored = SerializablePollingTrigger(**kwargs)

        assert restored.serialize() == (classpath, kwargs)

    @pytest.mark.asyncio
    async def test_terminal_event(self):
        """A terminal event stops polling."""
        trigger = self.make_trigger()
        event = TriggerEvent({"status": "success"})
        trigger.poll_mock.return_value = event

        events = await self.collect_events(trigger)

        assert events == [event]
        trigger.poll_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_nonterminal_polling(self):
        """Continue polling until an event is returned."""
        trigger = self.make_trigger()
        event = TriggerEvent({"status": "success"})
        trigger.poll_mock.side_effect = [None, None, event]

        events = await self.collect_events(trigger)

        assert events == [event]
        assert trigger.poll_mock.await_count == 3

    @pytest.mark.asyncio
    async def test_timeout_before_poll(self):
        """An expired deadline prevents polling."""
        trigger = self.make_trigger(end_time=datetime.now(UTC) - timedelta(seconds=1))

        events = await self.collect_events(trigger)

        assert events == [
            TriggerEvent(
                {
<<<<<<< HEAD
                    "status": "timeout",
                    "message": "Polling deadline exceeded",
=======
                    "status": "error",
                    "message": "Polling timed out",
>>>>>>> 05695836ed (Add PollingTrigger compatibility support for older Airflow versions)
                }
            )
        ]
        trigger.poll_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_timeout_after_nonterminal_poll(self):
        """A deadline reached after polling produces a timeout event."""
        trigger = self.make_trigger(end_time=datetime.now(UTC) + timedelta(seconds=60))

        async def poll_after_deadline():
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            return None

        trigger.poll_mock.side_effect = poll_after_deadline

        events = await self.collect_events(trigger)

        assert events == [
            TriggerEvent(
                {
<<<<<<< HEAD
                    "status": "timeout",
                    "message": "Polling deadline exceeded",
=======
                    "status": "error",
                    "message": "Polling timed out",
>>>>>>> 05695836ed (Add PollingTrigger compatibility support for older Airflow versions)
                }
            )
        ]
        trigger.poll_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_terminal_event_takes_precedence_over_timeout(self):
        """A completed poll's terminal event wins over an elapsed deadline."""
        trigger = self.make_trigger(end_time=datetime.now(UTC) + timedelta(seconds=60))
        event = TriggerEvent({"status": "success"})

        async def complete_after_deadline():
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            return event

        trigger.poll_mock.side_effect = complete_after_deadline

        assert await self.collect_events(trigger) == [event]

    @pytest.mark.asyncio
    async def test_nonretryable_error(self):
        """A nonretryable exception produces an error event."""
        trigger = self.make_trigger(max_retries=3)
        trigger.poll_mock.side_effect = RuntimeError("API failure")

        events = await self.collect_events(trigger)

        assert events == [
            TriggerEvent(
                {
                    "status": "error",
                    "message": "API failure",
                }
            )
        ]
        trigger.poll_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_retryable_error_succeeds(self):
        """Retry a classified failure without emitting an intermediate event."""
        trigger = self.make_trigger(max_retries=2)
        trigger.is_retryable_error = lambda error: isinstance(error, ValueError)
        event = TriggerEvent({"status": "success"})
        trigger.poll_mock.side_effect = [ValueError("temporary"), event]

        assert await self.collect_events(trigger) == [event]
        assert trigger.poll_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_retry_exhaustion(self):
        """Stop after the configured number of additional retries."""
        trigger = self.make_trigger(max_retries=2)
        trigger.is_retryable_error = lambda error: isinstance(error, ValueError)
        trigger.poll_mock.side_effect = ValueError("temporary")

        events = await self.collect_events(trigger)

        assert events == [
            TriggerEvent(
                {
                    "status": "error",
                    "message": "temporary",
                }
            )
        ]
        assert trigger.poll_mock.await_count == 3

    @pytest.mark.asyncio
    async def test_successful_poll_resets_retry_counter(self):
        """A successful nonterminal poll resets consecutive failures."""
        trigger = self.make_trigger(max_retries=1)
        trigger.is_retryable_error = lambda error: isinstance(error, ValueError)
        event = TriggerEvent({"status": "success"})
        trigger.poll_mock.side_effect = [
            ValueError("first"),
            None,
            ValueError("second"),
            event,
        ]

        assert await self.collect_events(trigger) == [event]
        assert trigger.poll_mock.await_count == 4

    @pytest.mark.asyncio
    async def test_timeout_takes_precedence_over_polling_error(self):
        """An expired deadline wins over an exception from poll()."""
        trigger = self.make_trigger(
            end_time=datetime.now(UTC) + timedelta(seconds=60),
            max_retries=2,
        )
        trigger.is_retryable_error = lambda error: True

        async def fail_after_deadline():
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            raise ValueError("temporary")

        trigger.poll_mock.side_effect = fail_after_deadline

        assert await self.collect_events(trigger) == [
            TriggerEvent(
                {
<<<<<<< HEAD
                    "status": "timeout",
                    "message": "Polling deadline exceeded",
=======
                    "status": "error",
                    "message": "Polling timed out",
>>>>>>> 05695836ed (Add PollingTrigger compatibility support for older Airflow versions)
                }
            )
        ]
        trigger.poll_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_cancellation_propagates(self):
        """Cancellation is not converted into an error event."""
        trigger = self.make_trigger()
        started = asyncio.Event()

        async def wait_forever():
            started.set()
            await asyncio.Event().wait()

        trigger.poll_mock.side_effect = wait_forever

        task = asyncio.create_task(self.collect_events(trigger))
        await started.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            ({"poll_interval": 0}, "poll_interval"),
            ({"poll_interval": -1}, "poll_interval"),
<<<<<<< HEAD
            ({"poll_interval": float("inf")}, "poll_interval"),
            ({"poll_interval": float("nan")}, "poll_interval"),
            ({"max_retries": -1}, "max_retries"),
            ({"max_retries": 1.5}, "max_retries"),
            ({"max_retries": True}, "max_retries"),
            ({"end_time": datetime(2026, 1, 1)}, "end_time"),
        ],
    )
    def test_invalid_configuration(self, kwargs, message):
        """Reject invalid polling intervals, retry budgets and deadlines."""
        with pytest.raises(ValueError, match=message):
            self.make_trigger(**kwargs)

    def test_non_utc_deadline_is_rejected(self):
        """Reject deadlines with a non-UTC timezone offset."""
        offset = timezone(timedelta(hours=2))
        deadline = datetime(2026, 1, 1, 12, 0, tzinfo=offset)

        with pytest.raises(ValueError, match="end_time"):
            self.make_trigger(end_time=deadline)
=======
            ({"max_retries": -1}, "max_retries"),
            ({"end_time": datetime(2026, 1, 1)}, "timezone-aware"),
        ],
    )
    def test_invalid_configuration(self, kwargs, message):
        """Reject invalid polling intervals, retry budgets and naive deadlines."""
        with pytest.raises(ValueError, match=message):
            self.make_trigger(**kwargs)

    def test_aware_deadline_is_normalized_to_utc(self):
        """Normalize timezone-aware deadlines to UTC."""
        from datetime import timezone

        offset = timezone(timedelta(hours=2))
        deadline = datetime(2026, 1, 1, 12, 0, tzinfo=offset)

        trigger = self.make_trigger(end_time=deadline)

        assert trigger.end_time == datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
>>>>>>> 05695836ed (Add PollingTrigger compatibility support for older Airflow versions)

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
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock
=======
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import AsyncMock
>>>>>>> 342875a895 (Add PollingTrigger compatibility support for older Airflow versions)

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
                    "status": "timeout",
                    "message": "Polling deadline exceeded",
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
                    "status": "timeout",
                    "message": "Polling deadline exceeded",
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
    async def test_nonretryable_error_takes_precedence_over_expired_deadline(self):
        """A definitive polling error is preserved when the deadline expires during poll()."""
        trigger = self.make_trigger(
            end_time=datetime.now(UTC) + timedelta(seconds=60),
            max_retries=2,
        )
        trigger.is_retryable_error = Mock(return_value=False)

        async def fail_after_deadline():
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            raise ValueError("permanent failure")

        trigger.poll_mock.side_effect = fail_after_deadline

        assert await self.collect_events(trigger) == [
            TriggerEvent({"status": "error", "message": "permanent failure"})
        ]
        trigger.poll_mock.assert_awaited_once()
        trigger.is_retryable_error.assert_called_once()

    @pytest.mark.asyncio
    async def test_timeout_takes_precedence_over_retryable_polling_error(self, caplog):
        """A retryable error after the deadline produces a timeout and is logged."""
        trigger = self.make_trigger(
            end_time=datetime.now(UTC) + timedelta(seconds=60),
            max_retries=2,
        )
        trigger.is_retryable_error = Mock(return_value=True)

        async def fail_after_deadline():
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            raise ValueError("temporary")

        trigger.poll_mock.side_effect = fail_after_deadline

        with caplog.at_level("WARNING"):
            assert await self.collect_events(trigger) == [
                TriggerEvent(
                    {
                        "status": "timeout",
                        "message": "Polling deadline exceeded",
                    }
                )
            ]

        trigger.poll_mock.assert_awaited_once()
        trigger.is_retryable_error.assert_called_once()
        assert any(
            "Polling deadline reached after a retryable error" in record.message
            and record.exc_info is not None
            and record.exc_info[1].args == ("temporary",)
            for record in caplog.records
        )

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
<<<<<<< HEAD


class AliasedPollingTrigger(_polling_trigger.PollingTrigger):
    serialized_field_aliases = {"poll_interval": "polling_period_seconds"}

    def __init__(
        self,
        *,
        job_id: int,
        polling_period_seconds: float = 5,
        end_time: datetime | None = None,
        max_retries: int = 0,
    ):
        super().__init__(
            poll_interval=polling_period_seconds,
            end_time=end_time,
            max_retries=max_retries,
            serialized_fields={"job_id": job_id},
        )
        self.job_id = job_id

    async def poll(self):
        return TriggerEvent({"job_id": self.job_id})


class TestPollingTriggerExtensions:
    def test_serialization_alias_round_trip(self):
        deadline = datetime(2030, 1, 1, tzinfo=UTC)
        trigger = AliasedPollingTrigger(
            job_id=123, polling_period_seconds=3, end_time=deadline, max_retries=2
        )

        classpath, kwargs = trigger.serialize()

        assert classpath == f"{AliasedPollingTrigger.__module__}.{AliasedPollingTrigger.__qualname__}"
        assert kwargs == {
            "job_id": 123,
            "polling_period_seconds": 3.0,
            "end_time": deadline,
            "max_retries": 2,
        }
        assert "poll_interval" not in kwargs
        assert AliasedPollingTrigger(**kwargs).serialize() == (classpath, kwargs)

    def test_duplicate_serialized_argument_is_rejected(self):
        trigger = SerializablePollingTrigger(job_id=1, poll_interval=2)
        trigger.serialized_fields["poll_interval"] = 99

        with pytest.raises(ValueError, match="Duplicate serialized argument: poll_interval"):
            trigger.serialize()

    def test_duplicate_aliased_argument_is_rejected(self):
        trigger = AliasedPollingTrigger(job_id=1)
        trigger.serialized_fields["polling_period_seconds"] = 99

        with pytest.raises(ValueError, match="Duplicate serialized argument: polling_period_seconds"):
            trigger.serialize()

    def test_constructor_signature_validation(self):
        class IncompatibleTrigger(_polling_trigger.PollingTrigger):
            def __init__(self, *, job_id: int, poll_interval: float):
                super().__init__(poll_interval=poll_interval, serialized_fields={"job_id": job_id})

            async def poll(self):
                return None

        with pytest.raises(TypeError, match="unexpected keyword argument"):
            IncompatibleTrigger(job_id=1, poll_interval=2).serialize()

    @pytest.mark.asyncio
    async def test_custom_retry_delay(self, monkeypatch):
        sleep = AsyncMock()
        monkeypatch.setattr(_polling_trigger.asyncio, "sleep", sleep)
        trigger = TestStandIn.make_trigger(poll_interval=2, max_retries=1)
        trigger.poll_mock.side_effect = [ValueError("temporary"), TriggerEvent("done")]
        trigger.is_retryable_error = Mock(return_value=True)
        trigger.retry_delay = Mock(return_value=7)

        assert await TestStandIn.collect_events(trigger) == [TriggerEvent("done")]
        trigger.retry_delay.assert_called_once()
        sleep.assert_awaited_once_with(7)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("delay", [-1, float("inf"), float("nan"), "invalid", True])
    async def test_invalid_retry_delay(self, monkeypatch, delay):
        sleep = AsyncMock()
        monkeypatch.setattr(_polling_trigger.asyncio, "sleep", sleep)
        trigger = TestStandIn.make_trigger(max_retries=1)
        trigger.poll_mock.side_effect = ValueError("temporary")
        trigger.is_retryable_error = Mock(return_value=True)
        trigger.retry_delay = Mock(return_value=delay)

        with pytest.raises(ValueError, match="retry_delay"):
            await TestStandIn.collect_events(trigger)
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retry_delay_is_bounded_by_deadline(self, monkeypatch):
        sleep = AsyncMock()
        monkeypatch.setattr(_polling_trigger.asyncio, "sleep", sleep)
        trigger = TestStandIn.make_trigger(end_time=datetime.now(UTC) + timedelta(seconds=10), max_retries=1)
        trigger.poll_mock.side_effect = [ValueError("temporary"), TriggerEvent("done")]
        trigger.is_retryable_error = Mock(return_value=True)
        trigger.retry_delay = Mock(return_value=60)

        assert await TestStandIn.collect_events(trigger) == [TriggerEvent("done")]
        sleep.assert_awaited_once()
        assert 0 <= sleep.await_args.args[0] <= 10

    @pytest.mark.asyncio
    @pytest.mark.parametrize("outcome", ["success", "error", "cancelled", "timeout"])
    async def test_polling_context_exits(self, monkeypatch, outcome):
        sleep = AsyncMock()
        monkeypatch.setattr(_polling_trigger.asyncio, "sleep", sleep)
        trigger = TestStandIn.make_trigger()
        lifecycle = []

        @asynccontextmanager
        async def context():
            lifecycle.append("enter")
            try:
                yield
            finally:
                lifecycle.append("exit")

        trigger.polling_context = context
        if outcome == "success":
            trigger.poll_mock.return_value = TriggerEvent("done")
            assert await TestStandIn.collect_events(trigger) == [TriggerEvent("done")]
        elif outcome == "error":
            trigger.poll_mock.side_effect = RuntimeError("failed")
            assert (await TestStandIn.collect_events(trigger))[0].payload["status"] == "error"
        elif outcome == "cancelled":
            trigger.poll_mock.side_effect = asyncio.CancelledError()
            with pytest.raises(asyncio.CancelledError):
                await TestStandIn.collect_events(trigger)
        else:
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            assert (await TestStandIn.collect_events(trigger))[0].payload["status"] == "timeout"

        assert lifecycle == ["enter", "exit"]
=======
>>>>>>> 342875a895 (Add PollingTrigger compatibility support for older Airflow versions)

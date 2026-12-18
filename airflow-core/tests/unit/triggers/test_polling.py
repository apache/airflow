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
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest

from airflow.triggers.base import TriggerEvent
from airflow.triggers.polling import PollingTrigger


class _TestPollingTrigger(PollingTrigger):
    """Provide the polling implementation required to instantiate PollingTrigger."""

    async def poll(self):
        return None


async def collect_events(trigger):
    return [event.payload async for event in trigger.run()]


@pytest.mark.parametrize("interval", [0, -1, float("inf"), float("nan")])
def test_constructor_rejects_invalid_poll_interval(interval):
    with pytest.raises(ValueError, match="poll_interval"):
        _TestPollingTrigger(poll_interval=interval)


@pytest.mark.parametrize("retries", [-1, 1.5, True])
def test_constructor_rejects_invalid_retries(retries):
    with pytest.raises(ValueError, match="max_retries"):
        _TestPollingTrigger(poll_interval=1, max_retries=retries)


@pytest.mark.parametrize(
    "end_time",
    [datetime(2030, 1, 1), datetime(2030, 1, 1, tzinfo=timezone(timedelta(hours=1))), "2030"],
)
def test_constructor_requires_utc_aware_deadline(end_time):
    with pytest.raises(ValueError, match="end_time"):
        _TestPollingTrigger(poll_interval=1, end_time=end_time)


def test_serialized_deadline():
    deadline = datetime(2030, 1, 1, tzinfo=UTC)
    trigger = _TestPollingTrigger(
        poll_interval=2,
        end_time=deadline,
        max_retries=3,
    )

    classpath, kwargs = trigger.serialize()

    assert classpath == f"{_TestPollingTrigger.__module__}.{_TestPollingTrigger.__qualname__}"
    assert kwargs == {
        "poll_interval": 2,
        "end_time": deadline,
        "max_retries": 3,
    }

    restored = _TestPollingTrigger(**kwargs)

    assert restored.end_time == deadline
    assert restored.poll_interval == 2
    assert restored.max_retries == 3


@pytest.mark.asyncio
async def test_pending_polls_sleep_until_terminal_event(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=5)
    event = TriggerEvent({"status": "success"})
    trigger.poll = AsyncMock(side_effect=[None, None, event])

    assert await collect_events(trigger) == [event.payload]
    assert trigger.poll.await_count == 3
    assert sleep.await_count == 2
    sleep.assert_any_await(5)


@pytest.mark.asyncio
async def test_non_retryable_error_emits_error_event_without_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=1, max_retries=5)
    trigger.poll = AsyncMock(side_effect=ValueError("bad"))

    assert await collect_events(trigger) == [{"status": "error", "message": "bad"}]
    trigger.poll.assert_awaited_once()
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_retryable_error_recovers_within_budget(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=2, max_retries=2)
    trigger.poll = AsyncMock(
        side_effect=[ValueError("temporary"), ValueError("temporary"), TriggerEvent("done")]
    )
    trigger.is_retryable_error = Mock(return_value=True)

    assert await collect_events(trigger) == ["done"]
    assert trigger.poll.await_count == 3
    assert trigger.is_retryable_error.call_count == 2
    assert sleep.await_count == 2


@pytest.mark.asyncio
async def test_retryable_error_exhausts_budget(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=2, max_retries=1)
    trigger.poll = AsyncMock(side_effect=[ValueError("first"), ValueError("second")])
    trigger.is_retryable_error = Mock(return_value=True)

    assert await collect_events(trigger) == [{"status": "error", "message": "second"}]
    assert trigger.poll.await_count == 2
    sleep.assert_awaited_once_with(2)


@pytest.mark.asyncio
async def test_successful_pending_poll_resets_consecutive_retry_budget(monkeypatch):
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", AsyncMock())
    trigger = _TestPollingTrigger(poll_interval=1, max_retries=1)
    trigger.poll = AsyncMock(side_effect=[ValueError("one"), None, ValueError("two"), TriggerEvent("done")])
    trigger.is_retryable_error = Mock(return_value=True)

    assert await collect_events(trigger) == ["done"]
    assert trigger.poll.await_count == 4


@pytest.mark.asyncio
async def test_expired_deadline_emits_timeout_without_polling():
    trigger = _TestPollingTrigger(
        poll_interval=1,
        end_time=datetime.now(UTC) - timedelta(seconds=1),
    )
    trigger.poll = AsyncMock()

    assert await collect_events(trigger) == [{"status": "timeout", "message": "Polling deadline exceeded"}]
    trigger.poll.assert_not_awaited()


@pytest.mark.asyncio
async def test_terminal_event_wins_when_deadline_passes_during_successful_poll(monkeypatch):
    trigger = _TestPollingTrigger(poll_interval=1)
    trigger.poll = AsyncMock(return_value=TriggerEvent("completed"))
    checks = iter([False, True])
    monkeypatch.setattr(trigger, "_deadline_reached", lambda: next(checks))

    assert await collect_events(trigger) == ["completed"]
    trigger.poll.assert_awaited_once()


@pytest.mark.asyncio
async def test_non_retryable_error_takes_precedence_over_deadline(monkeypatch):
    trigger = _TestPollingTrigger(poll_interval=1)
    trigger.poll = AsyncMock(side_effect=ValueError("failed"))
    trigger.is_retryable_error = Mock(return_value=False)
    checks = iter([False, True])
    monkeypatch.setattr(trigger, "_deadline_reached", lambda: next(checks))

    assert await collect_events(trigger) == [{"status": "error", "message": "failed"}]
    trigger.poll.assert_awaited_once()
    trigger.is_retryable_error.assert_called_once()


@pytest.mark.asyncio
async def test_retryable_error_after_deadline_emits_timeout_and_logs_exception(monkeypatch):
    trigger = _TestPollingTrigger(poll_interval=1, max_retries=2)
    trigger.poll = AsyncMock(side_effect=ValueError("temporary failure"))
    trigger.is_retryable_error = Mock(return_value=True)
    trigger.retry_delay = Mock(return_value=5)
    trigger.log.warning = Mock()
    checks = iter([False, True])
    monkeypatch.setattr(trigger, "_deadline_reached", lambda: next(checks))

    assert await collect_events(trigger) == [{"status": "timeout", "message": "Polling deadline exceeded"}]
    trigger.poll.assert_awaited_once()
    trigger.is_retryable_error.assert_called_once()
    trigger.retry_delay.assert_not_called()
    trigger.log.warning.assert_called_once_with(
        "Polling deadline reached after a retryable error",
        exc_info=True,
    )


@pytest.mark.asyncio
async def test_non_retryable_error_after_deadline_skips_timeout_event(monkeypatch):
    trigger = _TestPollingTrigger(poll_interval=1)
    trigger.poll = AsyncMock(side_effect=ConnectionError("service unavailable"))
    trigger.is_retryable_error = Mock(return_value=False)
    trigger.build_timeout_event = AsyncMock()
    checks = iter([False, True])
    monkeypatch.setattr(trigger, "_deadline_reached", lambda: next(checks))

    assert await collect_events(trigger) == [{"status": "error", "message": "service unavailable"}]
    trigger.build_timeout_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_sleep_is_bounded_by_remaining_deadline(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(
        poll_interval=60,
        end_time=datetime.now(UTC) + timedelta(seconds=10),
    )
    trigger.poll = AsyncMock(side_effect=[None, TriggerEvent("done")])

    assert await collect_events(trigger) == ["done"]
    sleep.assert_awaited_once()
    assert 0 <= sleep.await_args.args[0] <= 10


@pytest.mark.asyncio
async def test_cancelled_error_propagates_without_emitting_event(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=1)
    trigger.poll = AsyncMock(side_effect=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await collect_events(trigger)
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancelled_sleep_propagates(monkeypatch):
    sleep = AsyncMock(side_effect=asyncio.CancelledError())
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=1)
    trigger.poll = AsyncMock(return_value=None)

    with pytest.raises(asyncio.CancelledError):
        await collect_events(trigger)


@pytest.mark.asyncio
async def test_run_does_not_invoke_cleanup_or_on_kill():
    trigger = _TestPollingTrigger(poll_interval=1)
    trigger.poll = AsyncMock(return_value=TriggerEvent("done"))
    trigger.cleanup = AsyncMock()
    trigger.on_kill = AsyncMock()

    assert await collect_events(trigger) == ["done"]
    trigger.cleanup.assert_not_awaited()
    trigger.on_kill.assert_not_awaited()


class _TestPollingTriggerWithFields(PollingTrigger):
    def __init__(self, *, job_id: int, **kwargs):
        super().__init__(
            serialized_fields={"job_id": job_id},
            **kwargs,
        )
        self.job_id = job_id

    async def poll(self):
        return None


def test_serialize_includes_provider_specific_fields():
    deadline = datetime(2030, 1, 1, tzinfo=UTC)

    trigger = _TestPollingTriggerWithFields(
        job_id=123,
        poll_interval=5,
        end_time=deadline,
        max_retries=2,
    )

    classpath, kwargs = trigger.serialize()

    assert classpath == (
        f"{_TestPollingTriggerWithFields.__module__}.{_TestPollingTriggerWithFields.__qualname__}"
    )
    assert kwargs == {
        "job_id": 123,
        "poll_interval": 5,
        "end_time": deadline,
        "max_retries": 2,
    }

    restored = _TestPollingTriggerWithFields(**kwargs)

    assert restored.job_id == 123
    assert restored.poll_interval == 5
    assert restored.end_time == deadline
    assert restored.max_retries == 2


def test_serialize_rejects_duplicate_framework_fields():
    trigger = _TestPollingTrigger(
        poll_interval=5,
        max_retries=2,
        serialized_fields={"poll_interval": 999},
    )

    with pytest.raises(ValueError, match="Duplicate serialized argument: poll_interval"):
        trigger.serialize()


class _TestPollingTriggerWithAlias(PollingTrigger):
    serialized_field_aliases = {"poll_interval": "polling_period_seconds"}

    def __init__(self, *, polling_period_seconds: float, job_id: int, end_time=None, max_retries=0):
        super().__init__(
            poll_interval=polling_period_seconds,
            end_time=end_time,
            max_retries=max_retries,
            serialized_fields={"job_id": job_id},
        )
        self.job_id = job_id

    async def poll(self):
        return None


def test_serialize_uses_provider_argument_alias_and_round_trips():
    trigger = _TestPollingTriggerWithAlias(polling_period_seconds=5, job_id=123)

    _, kwargs = trigger.serialize()

    assert kwargs == {
        "job_id": 123,
        "polling_period_seconds": 5,
        "end_time": None,
        "max_retries": 0,
    }
    assert "poll_interval" not in kwargs

    restored = _TestPollingTriggerWithAlias(**kwargs)
    assert restored.poll_interval == 5
    assert restored.job_id == 123


def test_serialize_rejects_duplicate_aliased_field():
    trigger = _TestPollingTriggerWithAlias(polling_period_seconds=5, job_id=123)
    trigger.serialized_fields["polling_period_seconds"] = 99

    with pytest.raises(ValueError, match="Duplicate serialized argument: polling_period_seconds"):
        trigger.serialize()


def test_serialize_rejects_constructor_argument_mismatch():
    trigger = _TestPollingTriggerWithAlias(polling_period_seconds=5, job_id=123)
    trigger.serialized_fields["unexpected"] = "value"

    with pytest.raises(TypeError, match="unexpected"):
        trigger.serialize()


@pytest.mark.asyncio
async def test_custom_retry_delay_is_used(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=2, max_retries=2)
    trigger.poll = AsyncMock(side_effect=[ValueError("temporary"), TriggerEvent("done")])
    trigger.is_retryable_error = Mock(return_value=True)
    trigger.retry_delay = Mock(return_value=7)

    assert await collect_events(trigger) == ["done"]
    trigger.retry_delay.assert_called_once()
    sleep.assert_awaited_once_with(7)


@pytest.mark.parametrize("delay", [-1, float("inf"), float("nan"), None, True])
@pytest.mark.asyncio
async def test_invalid_retry_delay_is_rejected(monkeypatch, delay):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(poll_interval=2, max_retries=1)
    trigger.poll = AsyncMock(side_effect=ValueError("temporary"))
    trigger.is_retryable_error = Mock(return_value=True)
    trigger.retry_delay = Mock(return_value=delay)

    with pytest.raises(ValueError, match="retry_delay"):
        await collect_events(trigger)
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_custom_retry_delay_is_bounded_by_deadline(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("airflow.triggers.polling.asyncio.sleep", sleep)
    trigger = _TestPollingTrigger(
        poll_interval=2,
        max_retries=1,
        end_time=datetime.now(UTC) + timedelta(seconds=10),
    )
    trigger.poll = AsyncMock(side_effect=[ValueError("temporary"), TriggerEvent("done")])
    trigger.is_retryable_error = Mock(return_value=True)
    trigger.retry_delay = Mock(return_value=60)

    assert await collect_events(trigger) == ["done"]
    sleep.assert_awaited_once()
    assert 0 <= sleep.await_args.args[0] <= 10


@pytest.mark.asyncio
async def test_polling_context_is_entered_once_and_exited_on_completion():
    trigger = _TestPollingTrigger(poll_interval=1)
    lifecycle = []

    @asynccontextmanager
    async def context():
        lifecycle.append("enter")
        try:
            yield
        finally:
            lifecycle.append("exit")

    trigger.polling_context = context

    async def poll():
        lifecycle.append("poll")
        return TriggerEvent("done")

    trigger.poll = poll
    assert await collect_events(trigger) == ["done"]
    assert lifecycle == ["enter", "poll", "exit"]


@pytest.mark.asyncio
async def test_polling_context_exits_on_cancellation():
    trigger = _TestPollingTrigger(poll_interval=1)
    lifecycle = []

    @asynccontextmanager
    async def context():
        lifecycle.append("enter")
        try:
            yield
        finally:
            lifecycle.append("exit")

    trigger.polling_context = context
    trigger.poll = AsyncMock(side_effect=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await collect_events(trigger)
    assert lifecycle == ["enter", "exit"]

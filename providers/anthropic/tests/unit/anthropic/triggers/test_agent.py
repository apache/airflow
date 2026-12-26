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
from unittest import mock

import pytest

from airflow.providers.anthropic.hooks.anthropic import AnthropicHook, SessionPollResult
from airflow.providers.anthropic.triggers.agent import AnthropicAgentSessionTrigger
from airflow.triggers.base import TriggerEvent

pytest.importorskip("anthropic")

from anthropic import AsyncAnthropic

TRIGGER_PATH = "airflow.providers.anthropic.triggers.agent"
POLL = "airflow.providers.anthropic.hooks.anthropic.AnthropicHook.apoll_session_completion"

STILL_RUNNING = SessionPollResult(done=False, error_message=None, stop_reason=None)
COMPLETED = SessionPollResult(done=True, error_message=None, stop_reason="end_turn")


@pytest.fixture(autouse=True)
def mock_get_async_conn():
    """Stand in for the async client the trigger opens once per run; never touch the network."""
    client = mock.create_autospec(AsyncAnthropic, instance=True)
    with mock.patch.object(AnthropicHook, "get_async_conn", autospec=True, return_value=client) as patched:
        patched.client = client
        yield patched


def _trigger(end_time=None, expect_outcome=False):
    return AnthropicAgentSessionTrigger(
        conn_id="anthropic_default",
        session_id="sess_1",
        poll_interval=1.0,
        end_time=end_time if end_time is not None else time.time() + 3600,
        expect_outcome=expect_outcome,
        kickoff_event_id="evt_kick",
    )


def test_serialization():
    end_time = time.time() + 3600
    path, kwargs = _trigger(end_time).serialize()
    assert path == "airflow.providers.anthropic.triggers.agent.AnthropicAgentSessionTrigger"
    assert kwargs == {
        "conn_id": "anthropic_default",
        "session_id": "sess_1",
        "poll_interval": 1.0,
        "end_time": end_time,
        "expect_outcome": False,
        "kickoff_event_id": "evt_kick",
    }


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.AnthropicHook", autospec=True)
async def test_on_kill_archives_session(mock_hook_cls):
    # A user killing the deferred task archives the still-running session (Airflow 3.3+).
    await _trigger().on_kill()
    mock_hook_cls.return_value.aarchive_session.assert_awaited_once_with("sess_1")


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.AnthropicHook", autospec=True)
async def test_on_kill_swallows_archive_failure(mock_hook_cls):
    mock_hook_cls.return_value.aarchive_session.side_effect = RuntimeError("archive 500")
    await _trigger().on_kill()
    mock_hook_cls.return_value.aarchive_session.assert_awaited_once_with("sess_1")


@pytest.mark.asyncio
@mock.patch(POLL, autospec=True)
async def test_done_success_yields_success(mock_poll):
    mock_poll.return_value = COMPLETED
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "success"
    assert event.payload["session_id"] == "sess_1"


@pytest.mark.asyncio
@mock.patch(POLL, autospec=True)
async def test_done_error_yields_error(mock_poll):
    mock_poll.return_value = SessionPollResult(
        done=True, error_message="Session sess_1 terminated.", stop_reason=None
    )
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "error"
    assert "terminated" in event.payload["message"]


@pytest.mark.asyncio
@mock.patch(POLL, autospec=True)
async def test_timeout_yields_timeout(mock_poll, mock_get_async_conn):
    mock_poll.return_value = STILL_RUNNING
    event = await _trigger(end_time=time.time() - 1).run().__anext__()
    assert event.payload["status"] == "timeout"
    mock_get_async_conn.client.close.assert_awaited_once()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
@mock.patch(POLL, autospec=True)
async def test_polls_until_done(mock_poll, mock_sleep):
    mock_poll.side_effect = [STILL_RUNNING, STILL_RUNNING, COMPLETED]
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "success"
    assert mock_poll.call_count == 3
    assert mock_sleep.await_count == 2


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
@mock.patch(POLL, autospec=True)
async def test_persistent_error_yields_error_after_retries(mock_poll, mock_sleep, mock_get_async_conn):
    mock_poll.side_effect = RuntimeError("kaboom")
    event = await _trigger().run().__anext__()
    assert event == TriggerEvent({"status": "error", "session_id": "sess_1", "message": "kaboom"})
    assert mock_poll.call_count == 5
    mock_get_async_conn.client.close.assert_awaited_once()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
@mock.patch(POLL, autospec=True)
async def test_transient_error_then_success(mock_poll, mock_sleep):
    mock_poll.side_effect = [RuntimeError("blip"), COMPLETED]
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "success"


@pytest.mark.asyncio
@mock.patch(POLL, autospec=True)
async def test_budget_stop_carries_stop_reason(mock_poll):
    # The resuming worker needs the reason to raise AnthropicSessionBudgetExceeded rather
    # than the generic session error; the message text is not a classification channel.
    mock_poll.return_value = SessionPollResult(
        done=True,
        error_message="Session sess_1 stopped against its budget.",
        stop_reason="budget_reached",
    )
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "error"
    assert event.payload["stop_reason"] == "budget_reached"


@pytest.mark.asyncio
@mock.patch(POLL, autospec=True)
async def test_outcome_failure_yields_error(mock_poll):
    mock_poll.return_value = SessionPollResult(
        done=True,
        error_message="Outcome not satisfied for session sess_1: max_iterations_reached.",
        stop_reason=None,
    )
    event = await _trigger(expect_outcome=True).run().__anext__()
    assert event.payload["status"] == "error"
    assert "max_iterations_reached" in event.payload["message"]


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.to_thread", autospec=True, side_effect=AssertionError("to_thread used"))
@mock.patch(f"{TRIGGER_PATH}.AnthropicHook", autospec=True)
async def test_run_and_on_kill_do_not_use_a_worker_thread(mock_hook_cls, mock_to_thread, mock_get_async_conn):
    mock_hook_cls.return_value.get_async_conn.return_value = mock_get_async_conn.client
    # to_thread would hold one of the triggerer's shared executor threads for the whole call
    # (about 25s when archive has to interrupt and retry).
    mock_hook_cls.return_value.apoll_session_completion.return_value = COMPLETED
    await _trigger().run().__anext__()
    await _trigger().on_kill()
    mock_to_thread.assert_not_called()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
@mock.patch(POLL, autospec=True)
async def test_one_client_is_shared_across_polls_and_closed(mock_poll, mock_sleep, mock_get_async_conn):
    # Rebuilding the client every poll would redo TLS and credential exchange each time.
    mock_poll.side_effect = [STILL_RUNNING, STILL_RUNNING, COMPLETED]
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "success"
    assert mock_get_async_conn.await_count == 1
    assert [c.kwargs["client"] for c in mock_poll.call_args_list] == [mock_get_async_conn.client] * 3
    mock_get_async_conn.client.close.assert_awaited_once()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True, side_effect=asyncio.CancelledError)
@mock.patch(POLL, autospec=True)
async def test_client_is_closed_when_the_trigger_is_cancelled(mock_poll, mock_sleep, mock_get_async_conn):
    mock_poll.return_value = STILL_RUNNING
    with pytest.raises(asyncio.CancelledError):
        await _trigger().run().__anext__()
    mock_get_async_conn.client.close.assert_awaited_once()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
@mock.patch(POLL, autospec=True)
async def test_client_creation_failure_counts_as_a_failed_poll(mock_poll, mock_sleep, mock_get_async_conn):
    mock_get_async_conn.side_effect = [RuntimeError("no credentials yet"), mock_get_async_conn.client]
    mock_poll.return_value = COMPLETED
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "success"
    assert mock_get_async_conn.await_count == 2
    mock_get_async_conn.client.close.assert_awaited_once()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
async def test_persistent_client_creation_failure_yields_error(mock_sleep, mock_get_async_conn):
    mock_get_async_conn.side_effect = RuntimeError("no credentials")
    event = await _trigger().run().__anext__()
    assert event == TriggerEvent({"status": "error", "session_id": "sess_1", "message": "no credentials"})
    mock_get_async_conn.client.close.assert_not_awaited()


@pytest.mark.asyncio
@mock.patch(POLL, autospec=True)
async def test_close_failure_does_not_replace_the_terminal_event(mock_poll, mock_get_async_conn):
    mock_poll.return_value = COMPLETED
    mock_get_async_conn.client.close.side_effect = RuntimeError("close failed")
    event = await _trigger().run().__anext__()
    assert event.payload["status"] == "success"
    mock_get_async_conn.client.close.assert_awaited_once()


@pytest.mark.asyncio
@mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True, side_effect=asyncio.CancelledError)
@mock.patch(POLL, autospec=True)
async def test_close_failure_does_not_swallow_cancellation(mock_poll, mock_sleep, mock_get_async_conn):
    mock_poll.return_value = STILL_RUNNING
    mock_get_async_conn.client.close.side_effect = RuntimeError("close failed")
    with pytest.raises(asyncio.CancelledError):
        await _trigger().run().__anext__()

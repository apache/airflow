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
from types import SimpleNamespace
from unittest import mock

import pytest
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.messages import MessageBatch, MessageBatchRequestCounts

from airflow.providers.anthropic.hooks.anthropic import AnthropicHook
from airflow.providers.anthropic.triggers.batch import AnthropicBatchTrigger
from airflow.triggers.base import TriggerEvent

pytest.importorskip("anthropic")

TRIGGER_PATH = "airflow.providers.anthropic.triggers.batch"
HOOK_PATH = "airflow.providers.anthropic.hooks.anthropic.AnthropicHook.aget_batch"


def _api_status_error(status_code: int) -> APIStatusError:
    # ``APIStatusError`` reads only these response attributes, so no HTTP library is needed.
    response = SimpleNamespace(status_code=status_code, headers={}, request=None)
    return APIStatusError(f"HTTP {status_code}", response=response, body=None)  # type: ignore[arg-type]


def _batch(status, succeeded=0, errored=0, canceled=0, expired=0, processing=0):
    counts = MessageBatchRequestCounts(
        succeeded=succeeded, errored=errored, canceled=canceled, expired=expired, processing=processing
    )
    return MessageBatch.model_construct(processing_status=status, request_counts=counts)


class TestAnthropicBatchTrigger:
    CONN_ID = "anthropic_default"
    BATCH_ID = "batch_1"
    POLL = 1.0

    @pytest.fixture(autouse=True)
    def client(self):
        """Stand-in async client handed out by ``get_async_conn`` (no connection lookup)."""
        client = mock.create_autospec(AsyncAnthropic, instance=True)
        with mock.patch.object(AnthropicHook, "get_async_conn", autospec=True, return_value=client):
            yield client

    def _trigger(self, end_time=None):
        return AnthropicBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL,
            end_time=end_time if end_time is not None else time.time() + 3600,
        )

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.AnthropicHook", autospec=True)
    async def test_on_kill_cancels_batch(self, mock_hook_cls):
        # A user killing the deferred task cancels the still-running batch (Airflow 3.3+).
        await self._trigger().on_kill()
        mock_hook_cls.return_value.acancel_batch.assert_awaited_once_with(self.BATCH_ID)

    def test_serialization(self):
        end_time = time.time() + 3600
        class_path, kwargs = self._trigger(end_time).serialize()
        assert class_path == "airflow.providers.anthropic.triggers.batch.AnthropicBatchTrigger"
        assert kwargs == {
            "conn_id": self.CONN_ID,
            "batch_id": self.BATCH_ID,
            "poll_interval": self.POLL,
            "end_time": end_time,
        }

    @pytest.mark.asyncio
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_ended_yields_success_with_counts(self, mock_get_batch):
        mock_get_batch.return_value = _batch("ended", succeeded=3, errored=1)
        event = await self._trigger().run().__anext__()
        assert event == TriggerEvent(
            {
                "status": "success",
                "batch_id": self.BATCH_ID,
                "message": f"Batch {self.BATCH_ID} has ended.",
                "request_counts": {
                    "succeeded": 3,
                    "errored": 1,
                    "canceled": 0,
                    "expired": 0,
                    "processing": 0,
                },
            }
        )

    @pytest.mark.asyncio
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_timeout_yields_timeout_event(self, mock_get_batch, client):
        mock_get_batch.return_value = _batch("in_progress")
        # end_time already in the past -> timeout on first poll.
        event = await self._trigger(end_time=time.time() - 1).run().__anext__()
        assert event.payload["status"] == "timeout"
        assert event.payload["batch_id"] == self.BATCH_ID
        client.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_persistent_error_yields_error_after_retries(self, mock_get_batch, mock_sleep, client):
        mock_get_batch.side_effect = RuntimeError("kaboom")
        event = await self._trigger().run().__anext__()
        assert event == TriggerEvent({"status": "error", "batch_id": self.BATCH_ID, "message": "kaboom"})
        assert mock_get_batch.call_count == 5
        client.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_permanent_api_error_yields_error_without_retry(self, mock_get_batch, mock_sleep):
        mock_get_batch.side_effect = _api_status_error(404)
        event = await self._trigger().run().__anext__()
        assert event == TriggerEvent({"status": "error", "batch_id": self.BATCH_ID, "message": "HTTP 404"})
        assert mock_get_batch.call_count == 1
        mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_retryable_api_error_then_success(self, mock_get_batch, mock_sleep):
        mock_get_batch.side_effect = [_api_status_error(408), _batch("ended", succeeded=1)]
        event = await self._trigger().run().__anext__()
        assert event.payload["status"] == "success"
        assert mock_get_batch.call_count == 2
        mock_sleep.assert_awaited_once_with(self.POLL)

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_transient_error_then_success(self, mock_get_batch, mock_sleep):
        mock_get_batch.side_effect = [RuntimeError("blip"), _batch("ended", succeeded=1)]
        event = await self._trigger().run().__anext__()
        assert event.payload["status"] == "success"

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_polls_until_ended(self, mock_get_batch, mock_sleep):
        mock_get_batch.side_effect = [
            _batch("in_progress"),
            _batch("canceling"),
            _batch("ended", succeeded=1),
        ]
        event = await self._trigger().run().__anext__()
        assert event.payload["status"] == "success"
        assert mock_get_batch.call_count == 3
        assert mock_sleep.await_count == 2

    @pytest.mark.asyncio
    @mock.patch(
        f"{TRIGGER_PATH}.asyncio.to_thread", autospec=True, side_effect=AssertionError("to_thread used")
    )
    @mock.patch(f"{TRIGGER_PATH}.AnthropicHook", autospec=True)
    async def test_run_and_on_kill_do_not_use_a_worker_thread(self, mock_hook_cls, mock_to_thread, client):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_async_conn.return_value = client
        mock_hook.aget_batch.return_value = _batch("ended", succeeded=1)
        trigger = self._trigger()

        event = await trigger.run().__anext__()
        await trigger.on_kill()

        assert event.payload["status"] == "success"
        mock_hook.aget_batch.assert_awaited_once_with(self.BATCH_ID, client=client)
        mock_hook.acancel_batch.assert_awaited_once_with(self.BATCH_ID)
        mock_hook.get_batch.assert_not_called()
        mock_hook.cancel_batch.assert_not_called()
        mock_to_thread.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_run_builds_one_client_for_all_polls_and_closes_it(
        self, mock_get_batch, mock_sleep, client
    ):
        mock_get_batch.side_effect = [_batch("in_progress"), _batch("in_progress"), _batch("ended")]
        events = self._trigger().run()

        event = await events.__anext__()

        client.close.assert_awaited_once_with()
        assert event.payload["status"] == "success"
        AnthropicHook.get_async_conn.assert_awaited_once()
        assert [c.kwargs["client"] for c in mock_get_batch.call_args_list] == [client] * 3
        with pytest.raises(StopAsyncIteration):
            await events.__anext__()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True, side_effect=asyncio.CancelledError)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_run_closes_client_when_cancelled(self, mock_get_batch, mock_sleep, client):
        mock_get_batch.return_value = _batch("in_progress")

        with pytest.raises(asyncio.CancelledError):
            await self._trigger().run().__anext__()

        client.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_client_creation_failure_counts_as_a_poll_failure_then_recovers(
        self, mock_get_batch, mock_sleep, client
    ):
        AnthropicHook.get_async_conn.side_effect = [RuntimeError("no creds yet"), client]
        mock_get_batch.return_value = _batch("ended", succeeded=1)

        event = await self._trigger().run().__anext__()

        assert event.payload["status"] == "success"
        assert AnthropicHook.get_async_conn.await_count == 2
        mock_get_batch.assert_awaited_once_with(mock.ANY, self.BATCH_ID, client=client)
        mock_sleep.assert_awaited_once_with(self.POLL)
        client.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True)
    async def test_persistent_client_creation_failure_yields_error(self, mock_sleep, client):
        AnthropicHook.get_async_conn.side_effect = RuntimeError("no creds")

        event = await self._trigger().run().__anext__()

        assert event == TriggerEvent({"status": "error", "batch_id": self.BATCH_ID, "message": "no creds"})
        assert AnthropicHook.get_async_conn.await_count == 5
        client.close.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_close_failure_does_not_replace_the_terminal_event(self, mock_get_batch, client):
        client.close.side_effect = RuntimeError("close failed")
        mock_get_batch.return_value = _batch("ended", succeeded=1)

        event = await self._trigger().run().__anext__()

        assert event.payload["status"] == "success"
        client.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_PATH}.asyncio.sleep", autospec=True, side_effect=asyncio.CancelledError)
    @mock.patch(HOOK_PATH, autospec=True)
    async def test_close_failure_does_not_replace_cancellation(self, mock_get_batch, mock_sleep, client):
        client.close.side_effect = RuntimeError("close failed")
        mock_get_batch.return_value = _batch("in_progress")

        with pytest.raises(asyncio.CancelledError):
            await self._trigger().run().__anext__()

        client.close.assert_awaited_once_with()

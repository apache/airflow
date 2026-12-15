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
import itertools
import time
from typing import Literal
from unittest import mock

import pytest
from openai.types import Batch

from airflow.providers.openai.hooks.openai import BatchStatus
from airflow.providers.openai.triggers.openai import OpenAIBatchTrigger
from airflow.triggers.base import TriggerEvent

openai = pytest.importorskip("openai")


class TestOpenAIBatchTrigger:
    BATCH_ID = "batch_id"
    CONN_ID = "openai_default"
    TIMEOUT = 24 * 60 * 60
    LEGACY_END_TIME = time.time() + 24 * 60 * 60
    POLL_INTERVAL = 3.0

    def mock_get_batch(
        self,
        status: Literal[
            "validating",
            "failed",
            "in_progress",
            "finalizing",
            "completed",
            "expired",
            "cancelling",
            "cancelled",
        ],
    ) -> Batch:
        return Batch(
            id=self.BATCH_ID,
            object="batch",
            completion_window="24h",
            created_at=1699061776,
            endpoint="/v1/chat/completions",
            input_file_id="file-id",
            status=status,
        )

    def test_serialization_with_timeout(self):
        """Trigger constructed with ``timeout`` round-trips through ``serialize``."""
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=self.TIMEOUT,
        )
        class_path, kwargs = trigger.serialize()
        assert class_path == "airflow.providers.openai.triggers.openai.OpenAIBatchTrigger"
        assert kwargs == {
            "conn_id": self.CONN_ID,
            "batch_id": self.BATCH_ID,
            "poll_interval": self.POLL_INTERVAL,
            "timeout": self.TIMEOUT,
        }

    def test_serialization_with_legacy_end_time(self):
        """A trigger constructed with the legacy ``end_time`` re-serializes with ``end_time``.

        This preserves on-disk compatibility with triggers that were serialized by the
        pre-fix operator and are still in flight during a rolling upgrade.
        """
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            end_time=self.LEGACY_END_TIME,
        )
        _, kwargs = trigger.serialize()
        assert kwargs == {
            "conn_id": self.CONN_ID,
            "batch_id": self.BATCH_ID,
            "poll_interval": self.POLL_INTERVAL,
            "end_time": self.LEGACY_END_TIME,
        }

    def test_requires_one_of_timeout_or_end_time(self):
        with pytest.raises(ValueError, match="requires either 'timeout' or 'end_time'"):
            OpenAIBatchTrigger(
                conn_id=self.CONN_ID,
                batch_id=self.BATCH_ID,
                poll_interval=self.POLL_INTERVAL,
            )

    def test_rejects_both_timeout_and_end_time(self):
        with pytest.raises(ValueError, match="not both"):
            OpenAIBatchTrigger(
                conn_id=self.CONN_ID,
                batch_id=self.BATCH_ID,
                poll_interval=self.POLL_INTERVAL,
                timeout=self.TIMEOUT,
                end_time=self.LEGACY_END_TIME,
            )

    @staticmethod
    def _patch_async_client(mock_aget_conn, retrieve_return=None, retrieve_side_effect=None):
        """Configure ``OpenAIHook.aget_conn`` to return an async context manager mock client."""
        mock_client = mock.MagicMock()
        mock_client.batches.retrieve = mock.AsyncMock(
            return_value=retrieve_return,
            side_effect=retrieve_side_effect,
        )
        mock_client.__aenter__ = mock.AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = mock.AsyncMock(return_value=None)
        mock_aget_conn.return_value = mock_client
        return mock_client

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("mock_batch_status", "mock_status", "mock_termination_reason", "mock_message"),
        [
            (
                str(BatchStatus.COMPLETED),
                "success",
                "completed",
                "Batch batch_id has completed successfully.",
            ),
            (str(BatchStatus.CANCELLING), "cancelled", "cancelled", "Batch batch_id has been cancelled."),
            (str(BatchStatus.CANCELLED), "cancelled", "cancelled", "Batch batch_id has been cancelled."),
            (str(BatchStatus.FAILED), "error", "failed", "Batch failed:\nbatch_id"),
            (
                str(BatchStatus.EXPIRED),
                "error",
                "expired",
                "Batch couldn't be completed within its completion window:\nbatch_id",
            ),
        ],
    )
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    async def test_openai_batch_for_terminal_status(
        self, mock_aget_conn, mock_batch_status, mock_status, mock_termination_reason, mock_message
    ):
        """Assert that run trigger messages in case of job finished"""
        mock_client = self._patch_async_client(
            mock_aget_conn, retrieve_return=self.mock_get_batch(mock_batch_status)
        )
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=self.TIMEOUT,
        )
        expected_result = {
            "status": mock_status,
            "termination_reason": mock_termination_reason,
            "message": mock_message,
            "batch_id": self.BATCH_ID,
        }
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert TriggerEvent(expected_result) == task.result()
        mock_client.batches.retrieve.assert_awaited_once_with(self.BATCH_ID)
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "mock_batch_status",
        [
            (str(BatchStatus.FINALIZING)),
            (str(BatchStatus.IN_PROGRESS)),
            (str(BatchStatus.VALIDATING)),
        ],
    )
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    @mock.patch("airflow.providers.openai.triggers.openai.time.monotonic")
    async def test_openai_batch_for_timeout(self, mock_monotonic, mock_aget_conn, mock_batch_status):
        """Trigger reports a timeout error once the monotonic elapsed time exceeds ``timeout``.

        ``time.monotonic`` is patched with an ever-increasing counter rather than a
        fixed list: the asyncio event loop also calls ``time.monotonic`` internally,
        so a finite ``side_effect`` would be exhausted by the loop and raise
        ``StopIteration``. The trigger reads the clock twice with no ``await`` in
        between, so its measured elapsed time is exactly one counter step (100s),
        which exceeds the 10s timeout.
        """
        mock_monotonic.side_effect = itertools.count(start=0.0, step=100.0).__next__
        self._patch_async_client(mock_aget_conn, retrieve_return=self.mock_get_batch(mock_batch_status))
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=10.0,
        )
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.1)
        event = task.result()
        assert event.payload["status"] == "error"
        assert event.payload["termination_reason"] == "timeout"
        assert f"Batch {self.BATCH_ID} has not reached a terminal status after" in event.payload["message"]
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    @mock.patch("airflow.providers.openai.triggers.openai.time.monotonic")
    @mock.patch("airflow.providers.openai.triggers.openai.time.time")
    async def test_timeout_uses_monotonic_not_wall_clock(self, mock_wall, mock_monotonic, mock_aget_conn):
        """Regression: the polling timeout is decided by the monotonic clock only.

        The pre-fix trigger compared ``self.end_time`` against ``time.time()`` inside
        the loop, so a wall-clock jump (NTP correction, DST, VM pause/resume) could
        extend or shorten the timeout. A ``timeout``-constructed trigger must never
        consult the wall clock for its timeout decision; ``time.time`` is asserted
        unused. ``time.monotonic`` uses an ever-increasing counter for the same
        event-loop reason as ``test_openai_batch_for_timeout``.
        """
        mock_monotonic.side_effect = itertools.count(start=0.0, step=100.0).__next__
        self._patch_async_client(
            mock_aget_conn, retrieve_return=self.mock_get_batch(str(BatchStatus.IN_PROGRESS))
        )
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=10.0,
        )
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.1)
        event = task.result()
        assert event.payload["status"] == "error"
        mock_wall.assert_not_called()
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    async def test_openai_batch_yields_single_terminal_event(self, mock_aget_conn):
        """A terminal batch must produce exactly one event, not a success followed by an error."""
        mock_client = self._patch_async_client(
            mock_aget_conn, retrieve_return=self.mock_get_batch(str(BatchStatus.COMPLETED))
        )
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=self.TIMEOUT,
        )
        events = [event async for event in trigger.run()]
        assert events == [
            TriggerEvent(
                {
                    "status": "success",
                    "termination_reason": "completed",
                    "message": f"Batch {self.BATCH_ID} has completed successfully.",
                    "batch_id": self.BATCH_ID,
                }
            )
        ]
        mock_client.__aexit__.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    async def test_openai_batch_for_unexpected_error(self, mock_aget_conn):
        """Assert that run trigger messages in case of unexpected error"""
        self._patch_async_client(mock_aget_conn, retrieve_return=1.0)  # FORCE FAILURE TO TEST EXCEPTION
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=self.TIMEOUT,
        )
        expected_result = {
            "status": "error",
            "termination_reason": "polling_error",
            "message": "'float' object has no attribute 'status'",
            "batch_id": self.BATCH_ID,
        }
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.1)
        assert TriggerEvent(expected_result) == task.result()
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    async def test_openai_batch_for_unexpected_status(self, mock_aget_conn):
        """A batch status outside the known terminal set falls into the `unexpected_status` branch."""
        bad_batch = self.mock_get_batch("validating")
        bad_batch.status = "some_future_status"
        self._patch_async_client(mock_aget_conn, retrieve_return=bad_batch)
        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=self.POLL_INTERVAL,
            timeout=self.TIMEOUT,
        )
        expected_result = {
            "status": "error",
            "termination_reason": "unexpected_status",
            "message": f"Batch {self.BATCH_ID} has failed.",
            "batch_id": self.BATCH_ID,
        }
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.1)
        assert TriggerEvent(expected_result) == task.result()
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.get_batch")
    @mock.patch("airflow.providers.openai.hooks.openai.OpenAIHook.aget_conn", new_callable=mock.AsyncMock)
    async def test_openai_batch_does_not_block_event_loop(self, mock_aget_conn, mock_sync_get_batch):
        """Ensure slow OpenAI batch status retrieval does not stall concurrent triggerer coroutines."""
        mock_sync_get_batch.side_effect = AssertionError("Synchronous get_batch must not be called")

        async def slow_retrieve(batch_id: str) -> Batch:
            await asyncio.sleep(0.5)
            return self.mock_get_batch(str(BatchStatus.COMPLETED))

        self._patch_async_client(mock_aget_conn, retrieve_side_effect=slow_retrieve)

        gaps: list[float] = []

        async def sentinel():
            last = time.monotonic()
            while True:
                await asyncio.sleep(0.05)
                now = time.monotonic()
                gaps.append(now - last)
                last = now

        sentinel_task = asyncio.create_task(sentinel())
        await asyncio.sleep(0.1)

        trigger = OpenAIBatchTrigger(
            conn_id=self.CONN_ID,
            batch_id=self.BATCH_ID,
            poll_interval=0.05,
            timeout=self.TIMEOUT,
        )
        events = [event async for event in trigger.run()]

        sentinel_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sentinel_task

        assert len(events) == 1
        assert events[0].payload["status"] == "success"
        assert gaps
        assert max(gaps) < 0.25

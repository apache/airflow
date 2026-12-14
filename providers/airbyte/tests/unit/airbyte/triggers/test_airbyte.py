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
from datetime import UTC, datetime, timedelta
from unittest import mock

import pytest
from airbyte_api.models import JobStatusEnum

from airflow.models import Connection
from airflow.providers.airbyte.hooks.airbyte import AirbyteHook
from airflow.providers.airbyte.triggers.airbyte import AirbyteSyncTrigger
from airflow.providers.common.compat.triggers import PollingTrigger
from airflow.triggers.base import TriggerEvent


class TestAirbyteSyncTrigger:
    JOB_ID = 1234
    CONN_ID = "airbyte_default"
    POLL_INTERVAL = 3.0

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(conn_id=self.CONN_ID, conn_type="airbyte", host="http://test-airbyte")
        )

    @pytest.fixture
    def end_time(self):
        return time.time() + 60 * 60 * 24 * 7

    def make_trigger(self, end_time, max_retries=0):
        return AirbyteSyncTrigger(
            conn_id=self.CONN_ID,
            poll_interval=self.POLL_INTERVAL,
            end_time=end_time,
            job_id=self.JOB_ID,
            max_retries=max_retries,
        )

    def test_inherits_polling_trigger(self, end_time):
        """The Airbyte trigger uses the shared polling lifecycle."""
        assert isinstance(self.make_trigger(end_time), PollingTrigger)

    def test_serialization(self, end_time):
        """Serialization preserves polling configuration and Airbyte arguments."""
        trigger = self.make_trigger(end_time, max_retries=2)

        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.airbyte.triggers.airbyte.AirbyteSyncTrigger"
        assert kwargs == {
            "job_id": self.JOB_ID,
            "conn_id": self.CONN_ID,
            "end_time": datetime.fromtimestamp(end_time, tz=UTC),
            "poll_interval": self.POLL_INTERVAL,
            "max_retries": 2,
        }

        restored = AirbyteSyncTrigger(**kwargs)
        assert restored.serialize() == (classpath, kwargs)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.airbyte.hooks.airbyte.AirbyteHook.cancel_job")
    async def test_on_timeout_cancels_job(self, mock_cancel_job, end_time):
        """Test that on_timeout cancels the associated Airbyte job."""
        trigger = AirbyteSyncTrigger(
            conn_id=self.CONN_ID,
            poll_interval=self.POLL_INTERVAL,
            end_time=end_time,
            job_id=self.JOB_ID,
        )

        await trigger.on_timeout()

        mock_cancel_job.assert_called_once_with(job_id=self.JOB_ID)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.airbyte.hooks.airbyte.AirbyteHook.cancel_job")
    async def test_on_timeout_handles_cancel_failure(self, mock_cancel_job, end_time, caplog):
        """Test that cancellation failures during timeout cleanup are logged."""
        mock_cancel_job.side_effect = RuntimeError("Cancellation failed")

        trigger = AirbyteSyncTrigger(
            conn_id=self.CONN_ID,
            poll_interval=self.POLL_INTERVAL,
            end_time=end_time,
            job_id=self.JOB_ID,
        )

        await trigger.on_timeout()

        mock_cancel_job.assert_called_once_with(job_id=self.JOB_ID)
        assert "Failed to cancel Airbyte job" in caplog.text

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status",
        [JobStatusEnum.RUNNING, JobStatusEnum.PENDING, JobStatusEnum.INCOMPLETE],
    )
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_nonterminal_poll_returns_none(self, mock_get_job_status, status, end_time):
        """Nonterminal states keep the polling lifecycle running."""
        mock_get_job_status.return_value = status
        trigger = self.make_trigger(end_time)

        async with trigger.polling_context():
            assert await trigger.poll() is None

        mock_get_job_status.assert_called_once_with(self.JOB_ID)
        assert trigger._polling_hook is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "expected_status", "message"),
        [
            (JobStatusEnum.SUCCEEDED, "success", "Job run 1234 has completed successfully."),
            (JobStatusEnum.CANCELLED, "cancelled", "Job run 1234 has been cancelled."),
            (JobStatusEnum.FAILED, "error", "Job run 1234 has failed."),
        ],
    )
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_terminal_status_emits_single_event(
        self, mock_get_job_status, status, expected_status, message, end_time
    ):
        """Terminal states emit one event and stop polling."""
        mock_get_job_status.return_value = status
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent({"status": expected_status, "message": message, "job_id": self.JOB_ID})
        ]
        mock_get_job_status.assert_called_once_with(self.JOB_ID)

    @pytest.mark.asyncio
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_pending_then_success(self, mock_get_job_status, end_time):
        """The framework repeats pending polls until the first terminal event."""
        mock_get_job_status.side_effect = [JobStatusEnum.RUNNING, JobStatusEnum.SUCCEEDED]
        trigger = self.make_trigger(end_time)

        with mock.patch("asyncio.sleep", new_callable=mock.AsyncMock) as mock_sleep:
            events = [event async for event in trigger.run()]

        assert [event.payload["status"] for event in events] == ["success"]
        assert mock_get_job_status.call_count == 2
        mock_sleep.assert_awaited_once()

        sleep_duration = mock_sleep.await_args.args[0]
        assert 0 < sleep_duration <= self.POLL_INTERVAL

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.airbyte.triggers.airbyte.AirbyteHook")
    async def test_polling_context_reuses_hook_across_polls(self, mock_hook_class, end_time):
        """Create one hook for multiple polls and release its reference on completion."""
        hook = mock_hook_class.return_value
        hook.get_job_status.side_effect = [JobStatusEnum.RUNNING, JobStatusEnum.SUCCEEDED]
        trigger = self.make_trigger(end_time)

        with mock.patch("asyncio.sleep", new_callable=mock.AsyncMock):
            events = [event async for event in trigger.run()]

        assert [event.payload["status"] for event in events] == ["success"]
        mock_hook_class.assert_called_once_with(airbyte_conn_id=self.CONN_ID)
        assert hook.get_job_status.call_count == 2
        hook.get_job_status.assert_has_calls([mock.call(self.JOB_ID), mock.call(self.JOB_ID)])
        assert trigger._polling_hook is None

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.airbyte.triggers.airbyte.AirbyteHook")
    async def test_polling_context_cleans_up_on_cancellation(self, mock_hook_class, end_time):
        """Propagate cancellation and clear the retained hook reference."""
        hook = mock_hook_class.return_value
        hook.get_job_status.side_effect = asyncio.CancelledError()
        trigger = self.make_trigger(end_time)

        with pytest.raises(asyncio.CancelledError):
            [event async for event in trigger.run()]

        mock_hook_class.assert_called_once_with(airbyte_conn_id=self.CONN_ID)
        hook.get_job_status.assert_called_once_with(self.JOB_ID)
        assert trigger._polling_hook is None

    @pytest.mark.asyncio
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_polling_exception_emits_error_event(self, mock_get_job_status, end_time):
        """Unexpected polling exceptions are converted to provider error events."""
        mock_get_job_status.side_effect = RuntimeError("Test exception")
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent({"status": "error", "message": "Test exception", "job_id": self.JOB_ID})
        ]
        mock_get_job_status.assert_called_once_with(self.JOB_ID)

    @pytest.mark.asyncio
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_expired_deadline_emits_timeout_without_polling(self, mock_get_job_status):
        """An expired deadline emits an error event without polling."""
        end_time = time.time() - 1
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "error",
                    "message": (
                        f"Job run {self.JOB_ID} has not reached a terminal status after {end_time} seconds."
                    ),
                    "job_id": self.JOB_ID,
                }
            )
        ]
        mock_get_job_status.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_terminal_event_wins_if_deadline_passes_during_poll(self, mock_get_job_status, end_time):
        """A terminal event takes precedence over a deadline reached during polling."""
        trigger = self.make_trigger(end_time)

        def complete_after_deadline(job_id):
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            return JobStatusEnum.SUCCEEDED

        mock_get_job_status.side_effect = complete_after_deadline

        events = [event async for event in trigger.run()]

        assert len(events) == 1
        assert events[0].payload["status"] == "success"
        mock_get_job_status.assert_called_once_with(self.JOB_ID)

    @pytest.mark.asyncio
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_nonretryable_error_takes_precedence_over_expired_deadline(
        self, mock_get_job_status, end_time
    ):
        """Preserve a non-retryable API error if the deadline expires during polling."""
        trigger = self.make_trigger(end_time)

        def fail_after_deadline(job_id):
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            raise RuntimeError("API failure")

        mock_get_job_status.side_effect = fail_after_deadline

        events = [event async for event in trigger.run()]

        assert events == [TriggerEvent({"status": "error", "message": "API failure", "job_id": self.JOB_ID})]
        mock_get_job_status.assert_called_once_with(self.JOB_ID)

    @pytest.mark.asyncio
    @mock.patch.object(AirbyteHook, "get_job_status")
    async def test_cancelled_poll_propagates(self, mock_get_job_status, end_time):
        """Cancellation is not converted into an Airbyte error event."""
        mock_get_job_status.side_effect = asyncio.CancelledError()
        trigger = self.make_trigger(end_time)

        with pytest.raises(asyncio.CancelledError):
            [event async for event in trigger.run()]

        mock_get_job_status.assert_called_once_with(self.JOB_ID)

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
from unittest.mock import AsyncMock

import pytest
from tenacity import stop_after_attempt, wait_fixed

from airflow.providers.common.compat.triggers import PollingTrigger
from airflow.providers.dbt.cloud.hooks.dbt import DbtCloudHook, DbtCloudJobRunStatus
from airflow.providers.dbt.cloud.triggers.dbt import DbtCloudRunJobTrigger
from airflow.triggers.base import TriggerEvent


class TestDbtCloudRunJobTrigger:
    RUN_ID = 1234
    CONN_ID = "dbt_cloud_default"
    ACCOUNT_ID = 12340
    POLL_INTERVAL = 3.0

    @pytest.fixture
    def end_time(self):
        return time.time() + 60 * 60 * 24 * 7

    def make_trigger(self, end_time, *, max_retries=0, hook_params=None):
        return DbtCloudRunJobTrigger(
            conn_id=self.CONN_ID,
            poll_interval=self.POLL_INTERVAL,
            end_time=end_time,
            run_id=self.RUN_ID,
            account_id=self.ACCOUNT_ID,
            hook_params=hook_params,
            max_retries=max_retries,
        )

    def test_inherits_polling_trigger(self, end_time):
        """Use the shared polling lifecycle."""
        assert isinstance(self.make_trigger(end_time), PollingTrigger)

    def test_serialization(self, end_time):
        """Preserve provider arguments and framework settings across reconstruction."""
        trigger = self.make_trigger(end_time, max_retries=2, hook_params={"retry_delay": 10})

        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.dbt.cloud.triggers.dbt.DbtCloudRunJobTrigger"
        assert kwargs == {
            "run_id": self.RUN_ID,
            "account_id": self.ACCOUNT_ID,
            "conn_id": self.CONN_ID,
            "end_time": datetime.fromtimestamp(end_time, tz=UTC),
            "poll_interval": self.POLL_INTERVAL,
            "max_retries": 2,
            "hook_params": {"retry_delay": 10},
        }
        assert DbtCloudRunJobTrigger(**kwargs).serialize() == (classpath, kwargs)

    def test_serialization_drops_hook_params_that_cannot_be_serialized(self, end_time, caplog):
        """Drop non-JSON hook parameters while retaining valid ones."""
        trigger = self.make_trigger(
            end_time,
            hook_params={
                "retry_limit": 3,
                "retry_delay": 2.0,
                "retry_args": {"stop": stop_after_attempt(3), "wait": wait_fixed(1)},
            },
        )

        _, kwargs = trigger.serialize()

        assert kwargs["hook_params"] == {"retry_limit": 3, "retry_delay": 2.0}
        assert any("hook_params['retry_args']" in message for message in caplog.messages)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.dbt.cloud.triggers.dbt.DbtCloudHook")
    async def test_polling_context_reuses_hook_and_cleans_up(self, mock_hook_class, end_time):
        """Construct the hook once across polls and clear it after completion."""
        mock_hook = mock_hook_class.return_value
        mock_hook.get_job_status = AsyncMock(
            side_effect=[DbtCloudJobRunStatus.RUNNING.value, DbtCloudJobRunStatus.SUCCESS.value]
        )
        trigger = self.make_trigger(end_time)

        with mock.patch("asyncio.sleep", new_callable=AsyncMock):
            events = [event async for event in trigger.run()]

        assert [event.payload["status"] for event in events] == ["success"]
        mock_hook_class.assert_called_once_with(self.CONN_ID)
        assert mock_hook.get_job_status.await_count == 2
        assert trigger._polling_hook is None

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.dbt.cloud.triggers.dbt.DbtCloudHook")
    async def test_polling_context_cleans_up_on_cancellation(self, mock_hook_class, end_time):
        """Release the retained hook when the polling task is cancelled."""
        mock_hook_class.return_value.get_job_status = AsyncMock(side_effect=asyncio.CancelledError())
        trigger = self.make_trigger(end_time)

        with pytest.raises(asyncio.CancelledError):
            [event async for event in trigger.run()]

        mock_hook_class.assert_called_once_with(self.CONN_ID)
        assert trigger._polling_hook is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status",
        [DbtCloudJobRunStatus.RUNNING.value],
    )
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_nonterminal_poll_returns_none(self, mock_get_job_status, status, end_time):
        """A running job requires another poll."""
        mock_get_job_status.return_value = status
        trigger = self.make_trigger(end_time)

        assert await trigger.poll() is None
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("job_status", "expected_status", "message"),
        [
            (DbtCloudJobRunStatus.SUCCESS.value, "success", "Job run 1234 has completed successfully."),
            (DbtCloudJobRunStatus.CANCELLED.value, "cancelled", "Job run 1234 has been cancelled."),
            (DbtCloudJobRunStatus.ERROR.value, "error", "Job run 1234 has failed."),
        ],
    )
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_terminal_status_emits_single_event(
        self, mock_get_job_status, job_status, expected_status, message, end_time
    ):
        """Each terminal state emits exactly one provider-specific event."""
        mock_get_job_status.return_value = job_status
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent({"status": expected_status, "message": message, "run_id": self.RUN_ID})
        ]
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_running_then_success(self, mock_get_job_status, end_time):
        """Continue after a nonterminal poll and stop after success."""
        mock_get_job_status.side_effect = [
            DbtCloudJobRunStatus.RUNNING.value,
            DbtCloudJobRunStatus.SUCCESS.value,
        ]
        trigger = self.make_trigger(end_time)

        with mock.patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            events = [event async for event in trigger.run()]

        assert [event.payload["status"] for event in events] == ["success"]
        assert mock_get_job_status.await_count == 2
        mock_sleep.assert_awaited_once()
        assert 0 < mock_sleep.await_args.args[0] <= self.POLL_INTERVAL

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_polling_exception_emits_error_event(self, mock_get_job_status, end_time):
        """Convert unexpected hook exceptions to provider error events."""
        mock_get_job_status.side_effect = RuntimeError("Test exception")
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent({"status": "error", "message": "Test exception", "run_id": self.RUN_ID})
        ]
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_expired_deadline_emits_error_without_polling(self, mock_get_job_status):
        """An already expired polling deadline prevents API requests."""
        trigger = self.make_trigger(time.time() - 1)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "error",
                    "message": (
                        f"Job run {self.RUN_ID} has not reached a terminal status "
                        "within the configured timeout."
                    ),
                    "run_id": self.RUN_ID,
                }
            )
        ]
        mock_get_job_status.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_terminal_event_wins_if_deadline_passes_during_poll(self, mock_get_job_status, end_time):
        """A successful terminal poll takes precedence over an elapsed deadline."""
        trigger = self.make_trigger(end_time)

        async def complete_after_deadline(*args):
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            return DbtCloudJobRunStatus.SUCCESS.value

        mock_get_job_status.side_effect = complete_after_deadline

        events = [event async for event in trigger.run()]

        assert len(events) == 1
        assert events[0].payload["status"] == "success"
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_nonretryable_error_takes_precedence_over_expired_deadline(
        self, mock_get_job_status, end_time
    ):
        """Preserve a non-retryable API failure when the deadline expires during polling."""
        trigger = self.make_trigger(end_time)

        async def fail_after_deadline(*args):
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            raise RuntimeError("API failure")

        mock_get_job_status.side_effect = fail_after_deadline

        events = [event async for event in trigger.run()]

        assert events == [TriggerEvent({"status": "error", "message": "API failure", "run_id": self.RUN_ID})]
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status", new_callable=AsyncMock)
    async def test_cancelled_poll_propagates(self, mock_get_job_status, end_time):
        """Cancellation is not converted into an error event."""
        mock_get_job_status.side_effect = asyncio.CancelledError()
        trigger = self.make_trigger(end_time)

        with pytest.raises(asyncio.CancelledError):
            [event async for event in trigger.run()]

        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("hook_name", ["on_timeout", "on_kill"])
    async def test_cancellation_hooks_cancel_external_job(self, hook_name, end_time):
        """Both Core cancellation lifecycle hooks cancel the external run."""
        trigger = self.make_trigger(end_time)
        with mock.patch.object(trigger, "_cancel_job_run", new_callable=AsyncMock) as mock_cancel:
            await getattr(trigger, hook_name)()

        mock_cancel.assert_awaited_once_with()

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "cancel_job_run")
    async def test_cancel_job_run_calls_hook(self, mock_cancel_job_run, end_time):
        """Cancel the correct dbt Cloud run using the provider hook."""
        trigger = self.make_trigger(end_time)

        await trigger._cancel_job_run()

        mock_cancel_job_run.assert_called_once_with(account_id=self.ACCOUNT_ID, run_id=self.RUN_ID)

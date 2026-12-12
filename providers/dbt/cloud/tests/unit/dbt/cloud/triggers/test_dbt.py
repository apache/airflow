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

    def make_trigger(self, end_time, hook_params=None, max_retries=0):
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
        """The dbt Cloud trigger uses the shared polling lifecycle."""
        assert isinstance(self.make_trigger(end_time), PollingTrigger)

    def test_serialization(self, end_time):
        """Serialization preserves dbt Cloud arguments and polling configuration."""
        trigger = self.make_trigger(
            end_time,
            hook_params={"retry_delay": 10},
            max_retries=2,
        )

        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.dbt.cloud.triggers.dbt.DbtCloudRunJobTrigger"
        assert kwargs == {
            "run_id": self.RUN_ID,
            "account_id": self.ACCOUNT_ID,
            "conn_id": self.CONN_ID,
            "hook_params": {"retry_delay": 10},
            "end_time": datetime.fromtimestamp(end_time, tz=UTC),
            "poll_interval": self.POLL_INTERVAL,
            "max_retries": 2,
        }

        restored = DbtCloudRunJobTrigger(**kwargs)
        assert restored.serialize() == (classpath, kwargs)

    def test_serialization_drops_hook_params_that_cannot_be_serialized(self, end_time, caplog):
        """Non-JSON hook arguments are excluded from trigger serialization."""
        trigger = self.make_trigger(
            end_time,
            hook_params={
                "retry_limit": 3,
                "retry_delay": 2.0,
                "retry_args": {
                    "stop": stop_after_attempt(3),
                    "wait": wait_fixed(1),
                },
            },
        )

        _, kwargs = trigger.serialize()

        assert kwargs["hook_params"] == {
            "retry_limit": 3,
            "retry_delay": 2.0,
        }
        assert any("hook_params['retry_args']" in message for message in caplog.messages)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_nonterminal_poll_returns_none(self, mock_get_job_status, end_time):
        """Nonterminal job states keep the polling lifecycle running."""
        mock_get_job_status.return_value = DbtCloudJobRunStatus.RUNNING.value
        trigger = self.make_trigger(end_time)

        assert await trigger.poll() is None
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "expected_status", "message"),
        [
            (
                DbtCloudJobRunStatus.SUCCESS.value,
                "success",
                "Job run 1234 has completed successfully.",
            ),
            (
                DbtCloudJobRunStatus.CANCELLED.value,
                "cancelled",
                "Job run 1234 has been cancelled.",
            ),
            (
                DbtCloudJobRunStatus.ERROR.value,
                "error",
                "Job run 1234 has failed.",
            ),
        ],
    )
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_terminal_status_emits_single_event(
        self, mock_get_job_status, status, expected_status, message, end_time
    ):
        """Terminal states emit one event and stop polling."""
        mock_get_job_status.return_value = status
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": expected_status,
                    "message": message,
                    "run_id": self.RUN_ID,
                }
            )
        ]
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_running_then_success(self, mock_get_job_status, end_time):
        """The framework polls until the job reaches a terminal state."""
        mock_get_job_status.side_effect = [
            DbtCloudJobRunStatus.RUNNING.value,
            DbtCloudJobRunStatus.SUCCESS.value,
        ]
        trigger = self.make_trigger(end_time)

        with mock.patch("asyncio.sleep", new_callable=mock.AsyncMock) as mock_sleep:
            events = [event async for event in trigger.run()]

        assert [event.payload["status"] for event in events] == ["success"]
        assert mock_get_job_status.await_count == 2
        mock_sleep.assert_awaited_once()

        sleep_duration = mock_sleep.await_args.args[0]
        assert 0 < sleep_duration <= self.POLL_INTERVAL

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_polling_exception_emits_error_event(self, mock_get_job_status, end_time):
        """Unexpected polling exceptions produce dbt Cloud error events."""
        mock_get_job_status.side_effect = RuntimeError("Test exception")
        trigger = self.make_trigger(end_time)

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "error",
                    "message": "Test exception",
                    "run_id": self.RUN_ID,
                }
            )
        ]
        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_expired_deadline_emits_timeout_without_polling(self, mock_get_job_status):
        """An expired polling deadline emits the existing error payload."""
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
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_terminal_event_wins_if_deadline_passes_during_poll(self, mock_get_job_status, end_time):
        """A terminal event takes precedence over a deadline reached during polling."""
        trigger = self.make_trigger(end_time)

        async def complete_after_deadline(*args):
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            return DbtCloudJobRunStatus.SUCCESS.value

        mock_get_job_status.side_effect = complete_after_deadline

        events = [event async for event in trigger.run()]

        assert len(events) == 1
        assert events[0].payload["status"] == "success"

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_deadline_takes_precedence_over_polling_exception(self, mock_get_job_status, end_time):
        """A deadline reached during a failed poll produces a timeout event."""
        trigger = self.make_trigger(end_time)

        async def fail_after_deadline(*args):
            trigger.end_time = datetime.now(UTC) - timedelta(seconds=1)
            raise RuntimeError("API failure")

        mock_get_job_status.side_effect = fail_after_deadline

        events = [event async for event in trigger.run()]

        assert len(events) == 1
        assert events[0].payload["status"] == "error"
        assert "not reached a terminal status" in events[0].payload["message"]

    @pytest.mark.asyncio
    @mock.patch.object(DbtCloudHook, "get_job_status")
    async def test_cancelled_poll_propagates(self, mock_get_job_status, end_time):
        """Cancellation propagates without producing a dbt Cloud error event."""
        mock_get_job_status.side_effect = asyncio.CancelledError()
        trigger = self.make_trigger(end_time)

        with pytest.raises(asyncio.CancelledError):
            [event async for event in trigger.run()]

        mock_get_job_status.assert_awaited_once_with(self.RUN_ID, self.ACCOUNT_ID)

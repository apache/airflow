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

from unittest import mock

import pytest
import time_machine
from datalab_sdk import (
    AsyncDatalabClient,
    DatalabAuthenticationError,
    DatalabNotFoundError,
    DatalabProcessingError,
    DatalabServerError,
    PipelineExecution,
    RequestStatus,
)

from airflow.providers.datalab.hooks.datalab import DatalabHook
from airflow.providers.datalab.triggers.datalab import DatalabPipelineTrigger, DatalabRequestTrigger
from airflow.triggers.base import TriggerEvent

CHECK_URL = "https://www.datalab.to/api/v1/convert/req-1"
RUNNING = RequestStatus(request_id="req-1", check_url=CHECK_URL, status="processing")
NOW = 1_800_000_000.0
COMPLETE = RequestStatus(request_id="req-1", check_url=CHECK_URL, status="complete", success=True)


def pipeline_execution(status):
    return PipelineExecution(execution_id="pex_1", pipeline_id="pl_1", pipeline_version=1, status=status)


@pytest.fixture
def client():
    """Patch the hook's async client with an autospecced AsyncDatalabClient."""
    client = mock.create_autospec(AsyncDatalabClient, instance=True)
    client.__aenter__.return_value = client
    with mock.patch.object(DatalabHook, "get_async_conn", autospec=True, return_value=client):
        yield client


@pytest.fixture(autouse=True)
def no_sleep():
    with mock.patch("airflow.providers.datalab.triggers.datalab.asyncio.sleep", autospec=True) as sleep:
        yield sleep


async def collect_events(trigger):
    return [event async for event in trigger.run()]


@pytest.mark.parametrize(
    ("trigger", "expected"),
    [
        pytest.param(
            DatalabRequestTrigger(
                check_url=CHECK_URL, datalab_conn_id="dl", poll_interval=9, end_time=1000.0
            ),
            (
                "airflow.providers.datalab.triggers.datalab.DatalabRequestTrigger",
                {"check_url": CHECK_URL, "datalab_conn_id": "dl", "poll_interval": 9, "end_time": 1000.0},
            ),
            id="request",
        ),
        pytest.param(
            DatalabPipelineTrigger(execution_id="pex_1", datalab_conn_id="dl", poll_interval=9),
            (
                "airflow.providers.datalab.triggers.datalab.DatalabPipelineTrigger",
                {"execution_id": "pex_1", "datalab_conn_id": "dl", "poll_interval": 9, "end_time": None},
            ),
            id="pipeline",
        ),
    ],
)
def test_serialize(trigger, expected):
    assert trigger.serialize() == expected


class TestDatalabRequestTrigger:
    @pytest.mark.asyncio
    async def test_fires_once_the_request_is_done_without_downloading_the_result(self, client, no_sleep):
        client.check_status.side_effect = [RUNNING, COMPLETE]

        events = await collect_events(DatalabRequestTrigger(check_url=CHECK_URL, poll_interval=7))

        assert events == [
            TriggerEvent(
                {
                    "status": "done",
                    "external_id": CHECK_URL,
                    "message": f"{CHECK_URL} finished",
                }
            )
        ]
        no_sleep.assert_called_once_with(7)
        client.get_result.assert_not_called()
        client.__aexit__.assert_called_once()

    @pytest.mark.asyncio
    async def test_retryable_error_checks_again(self, client):
        client.check_status.side_effect = [DatalabServerError("Service unavailable", 503), COMPLETE]

        events = await collect_events(DatalabRequestTrigger(check_url=CHECK_URL))

        assert [e.payload["status"] for e in events] == ["done"]

    @pytest.mark.asyncio
    async def test_failed_request_fires_a_failed_event(self, client):
        client.check_status.return_value = RequestStatus(
            request_id="req-1", check_url=CHECK_URL, status="complete", success=False, error="OCR failed"
        )

        events = await collect_events(DatalabRequestTrigger(check_url=CHECK_URL))

        assert [(e.payload["status"], e.payload["message"]) for e in events] == [
            ("failed", f"Datalab request {CHECK_URL} failed: OCR failed")
        ]
        client.get_result.assert_not_called()

    @pytest.mark.parametrize(
        ("error", "status"),
        [
            pytest.param(DatalabAuthenticationError("Invalid API key", 401), "error", id="final"),
            pytest.param(DatalabNotFoundError("Not found", 404), "not_found", id="not-found"),
            pytest.param(DatalabProcessingError("Page quota exceeded", 429), "failed", id="processing"),
        ],
    )
    @pytest.mark.asyncio
    async def test_error_fires_one_event(self, client, error, status):
        client.check_status.side_effect = error

        events = await collect_events(DatalabRequestTrigger(check_url=CHECK_URL))

        assert [(e.payload["status"], e.payload["external_id"]) for e in events] == [(status, CHECK_URL)]

    @pytest.mark.parametrize(
        ("end_time", "expected"),
        [
            pytest.param(NOW - 1, ["timeout"], id="past-end-time"),
            pytest.param(NOW + 60, ["done"], id="before-end-time"),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    @pytest.mark.asyncio
    async def test_fires_timeout_once_end_time_has_passed(self, client, no_sleep, end_time, expected):
        client.check_status.side_effect = [RUNNING, COMPLETE]

        events = await collect_events(DatalabRequestTrigger(check_url=CHECK_URL, end_time=end_time))

        assert [e.payload["status"] for e in events] == expected
        assert no_sleep.called is (expected == ["done"])

    @pytest.mark.parametrize(
        ("end_time", "expected"),
        [
            pytest.param(None, 3600, id="no-end-time"),
            pytest.param(NOW + 60, 60, id="end-time-sooner"),
            pytest.param(NOW + 7200, 3600, id="end-time-later"),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    @pytest.mark.asyncio
    async def test_sleep_stops_at_end_time(self, client, no_sleep, end_time, expected):
        client.check_status.side_effect = [RUNNING, COMPLETE]

        await collect_events(
            DatalabRequestTrigger(check_url=CHECK_URL, poll_interval=3600, end_time=end_time)
        )

        no_sleep.assert_called_once_with(expected)


class TestDatalabPipelineTrigger:
    @pytest.mark.asyncio
    async def test_fires_once_the_execution_reaches_a_terminal_status(self, client):
        client.get_pipeline_execution.side_effect = [
            pipeline_execution("pending"),
            pipeline_execution("running"),
            # A status this provider does not know yet.
            pipeline_execution("queued"),
            pipeline_execution("needs_review"),
        ]

        events = await collect_events(DatalabPipelineTrigger(execution_id="pex_1"))

        assert events == [
            TriggerEvent(
                {
                    "status": "done",
                    "external_id": "pex_1",
                    "message": "pex_1 finished",
                    "pipeline_status": "needs_review",
                }
            )
        ]
        assert client.get_pipeline_execution.call_args_list == [mock.call("pex_1")] * 4

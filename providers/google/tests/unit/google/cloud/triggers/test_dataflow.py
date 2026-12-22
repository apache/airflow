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
import logging
from unittest import mock

import pytest
from google.api_core.exceptions import ServiceUnavailable
from google.cloud.dataflow_v1beta3 import Job, JobState, JobType

from airflow.providers.google.cloud.hooks.dataflow import DataflowJobStatus, DataflowJobType
from airflow.providers.google.cloud.triggers.dataflow import (
    DataflowJobAutoScalingEventTrigger,
    DataflowJobMessagesTrigger,
    DataflowJobMetricsTrigger,
    DataflowJobStateCompleteTrigger,
    DataflowJobStatusTrigger,
    DataflowStartYamlJobTrigger,
    TemplateJobStartTrigger,
)
from airflow.triggers.base import TriggerEvent

PROJECT_ID = "test-project-id"
JOB_ID = "test_job_id_2012-12-23-10:00"
LOCATION = "us-central1"
GCP_CONN_ID = "test_gcp_conn_id"
POLL_SLEEP = 20
IMPERSONATION_CHAIN = ["impersonate", "this"]
CANCEL_TIMEOUT = 10 * 420
WAIT_UNTIL_FINISHED = None


@pytest.fixture
def template_job_start_trigger():
    return TemplateJobStartTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
        cancel_timeout=CANCEL_TIMEOUT,
    )


@pytest.fixture
def dataflow_job_autoscaling_event_trigger():
    return DataflowJobAutoScalingEventTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
        fail_on_terminal_state=False,
    )


@pytest.fixture
def dataflow_job_messages_trigger():
    return DataflowJobMessagesTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
        fail_on_terminal_state=False,
    )


@pytest.fixture
def dataflow_job_metrics_trigger():
    return DataflowJobMetricsTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
        fail_on_terminal_state=False,
    )


@pytest.fixture
def dataflow_job_status_trigger():
    return DataflowJobStatusTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        expected_statuses={JobState.JOB_STATE_DONE, JobState.JOB_STATE_FAILED},
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
    )


@pytest.fixture
def dataflow_start_yaml_job_trigger():
    return DataflowStartYamlJobTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
        cancel_timeout=CANCEL_TIMEOUT,
    )


@pytest.fixture
def dataflow_job_state_complete_trigger():
    return DataflowJobStateCompleteTrigger(
        project_id=PROJECT_ID,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        poll_sleep=POLL_SLEEP,
        impersonation_chain=IMPERSONATION_CHAIN,
        wait_until_finished=WAIT_UNTIL_FINISHED,
    )


@pytest.fixture
def test_dataflow_batch_job():
    return Job(id=JOB_ID, current_state=JobState.JOB_STATE_DONE, type_=JobType.JOB_TYPE_BATCH)


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger_class", [TemplateJobStartTrigger, DataflowStartYamlJobTrigger])
@pytest.mark.parametrize("project_id", [PROJECT_ID, None], ids=["explicit-project", "connection-project"])
@pytest.mark.parametrize(
    ("drain_pipeline", "requested_state"),
    [(False, DataflowJobStatus.JOB_STATE_CANCELLED), (True, DataflowJobStatus.JOB_STATE_DRAINED)],
)
@mock.patch(
    "airflow.providers.google.cloud.hooks.dataflow._DataflowJobsController._wait_for_states", autospec=True
)
@mock.patch("airflow.providers.google.cloud.hooks.dataflow.DataflowHook.get_conn", autospec=True)
@mock.patch("airflow.providers.google.common.hooks.base_google.BaseHook.get_connection", autospec=True)
@mock.patch(
    "airflow.providers.google.common.hooks.base_google.GoogleBaseHook.get_credentials_and_project_id",
    autospec=True,
    return_value=(None, PROJECT_ID),
)
async def test_on_kill_requests_stop_without_waiting(
    mock_credentials,
    mock_connection,
    mock_get_conn,
    mock_wait_for_states,
    trigger_class,
    project_id,
    drain_pipeline,
    requested_state,
):
    mock_connection.return_value.extra_dejson = {}
    jobs = mock_get_conn.return_value.projects.return_value.locations.return_value.jobs.return_value
    jobs.get.return_value.execute.return_value = {
        "id": JOB_ID,
        "name": "test-job",
        "currentState": DataflowJobStatus.JOB_STATE_RUNNING,
        "type": DataflowJobType.JOB_TYPE_STREAMING,
    }
    trigger = trigger_class(
        project_id=project_id,
        job_id=JOB_ID,
        location=LOCATION,
        gcp_conn_id=GCP_CONN_ID,
        cancel_timeout=CANCEL_TIMEOUT,
        drain_pipeline=drain_pipeline,
    )

    await trigger.on_kill()

    jobs.update.assert_called_once_with(
        projectId=PROJECT_ID,
        location=LOCATION,
        jobId=JOB_ID,
        body={"requestedState": requested_state},
    )
    jobs.update.return_value.execute.assert_called_once()
    mock_wait_for_states.assert_not_called()


class TestTemplateJobStartTrigger:
    def test_serialize(self, template_job_start_trigger):
        actual_data = template_job_start_trigger.serialize()
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.TemplateJobStartTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "location": LOCATION,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "impersonation_chain": IMPERSONATION_CHAIN,
                "cancel_timeout": CANCEL_TIMEOUT,
                "cancel_on_kill": True,
                "drain_pipeline": False,
            },
        )
        assert actual_data == expected_data

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
            ("cancel_timeout", CANCEL_TIMEOUT),
        ],
    )
    def test_get_async_hook(self, template_job_start_trigger, attr, expected):
        hook = template_job_start_trigger._get_async_hook()
        actual = hook._hook_kwargs.get(attr)
        assert actual is not None
        assert actual == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize("project_id", [PROJECT_ID, None], ids=["explicit-project", "connection-project"])
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_stops_the_job(self, mock_hook_class, template_job_start_trigger, project_id):
        template_job_start_trigger.project_id = project_id
        await template_job_start_trigger.on_kill()

        mock_hook_class.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            drain_pipeline=False,
            cancel_timeout=None,
            poll_sleep=POLL_SLEEP,
        )
        mock_hook_class.return_value.cancel_job.assert_called_once_with(
            job_id=JOB_ID,
            project_id=project_id,
            location=LOCATION,
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_passes_drain_pipeline_to_the_hook(self, mock_hook_class):
        trigger = TemplateJobStartTrigger(
            project_id=PROJECT_ID,
            job_id=JOB_ID,
            location=LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            poll_sleep=POLL_SLEEP,
            impersonation_chain=IMPERSONATION_CHAIN,
            cancel_timeout=CANCEL_TIMEOUT,
            drain_pipeline=True,
        )

        await trigger.on_kill()

        assert mock_hook_class.call_args.kwargs["drain_pipeline"] is True

    @pytest.mark.parametrize(
        ("cancel_on_kill", "job_id", "project_id"),
        [
            pytest.param(False, JOB_ID, PROJECT_ID, id="cancel-on-kill-disabled"),
            pytest.param(True, None, PROJECT_ID, id="no-job-id"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_does_not_stop_the_job(self, mock_hook_class, cancel_on_kill, job_id, project_id):
        trigger = TemplateJobStartTrigger(
            project_id=project_id,
            job_id=job_id,
            location=LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            cancel_on_kill=cancel_on_kill,
        )

        await trigger.on_kill()

        mock_hook_class.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_swallows_hook_errors(self, mock_hook_class, template_job_start_trigger):
        mock_hook_class.return_value.cancel_job.side_effect = RuntimeError("api down")

        await template_job_start_trigger.on_kill()

        mock_hook_class.return_value.cancel_job.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_swallows_hook_construction_errors(
        self, mock_hook_class, template_job_start_trigger
    ):
        # The hook resolves its connection during construction; that must not escape on_kill.
        mock_hook_class.side_effect = RuntimeError("no connection")

        await template_job_start_trigger.on_kill()

        mock_hook_class.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_loop_return_success_event(self, mock_job_status, template_job_start_trigger):
        mock_job_status.return_value = JobState.JOB_STATE_DONE

        expected_event = TriggerEvent(
            {
                "job_id": JOB_ID,
                "status": "success",
                "message": "Job completed",
            }
        )
        actual_event = await template_job_start_trigger.run().asend(None)

        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_loop_return_failed_event(self, mock_job_status, template_job_start_trigger):
        mock_job_status.return_value = JobState.JOB_STATE_FAILED

        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": f"Dataflow job with id {JOB_ID} has failed its execution",
            }
        )
        actual_event = await template_job_start_trigger.run().asend(None)

        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_loop_return_stopped_event(self, mock_job_status, template_job_start_trigger):
        mock_job_status.return_value = JobState.JOB_STATE_STOPPED
        expected_event = TriggerEvent(
            {
                "status": "stopped",
                "message": f"Dataflow job with id {JOB_ID} was stopped",
            }
        )
        actual_event = await template_job_start_trigger.run().asend(None)

        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_loop_is_still_running(self, mock_job_status, template_job_start_trigger, caplog):
        mock_job_status.return_value = JobState.JOB_STATE_RUNNING
        caplog.set_level(logging.INFO)

        task = asyncio.create_task(template_job_start_trigger.run().__anext__())
        await asyncio.sleep(0.5)

        assert not task.done()
        assert "Current job status is: JOB_STATE_RUNNING" in caplog.text
        assert f"Sleeping for {POLL_SLEEP} seconds." in caplog.text
        # cancel the task to suppress test warnings
        task.cancel()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.asyncio.sleep", new_callable=mock.AsyncMock)
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_continues_polling_after_retryable_service_unavailable(
        self, mock_job_status, mock_sleep, template_job_start_trigger
    ):
        mock_job_status.side_effect = [
            ServiceUnavailable(
                "Visibility check was unavailable. Please retry the request and contact support if the problem persists"
            ),
            JobState.JOB_STATE_DONE,
        ]
        expected_event = TriggerEvent(
            {
                "job_id": JOB_ID,
                "status": "success",
                "message": "Job completed",
            }
        )
        actual_event = await template_job_start_trigger.run().asend(None)

        assert actual_event == expected_event
        assert mock_job_status.await_count == 2
        mock_sleep.assert_awaited_once_with(POLL_SLEEP)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_returns_error_event_after_unexpected_status_polling_exception(
        self, mock_job_status, template_job_start_trigger
    ):
        mock_job_status.side_effect = Exception("Test exception")

        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": "Test exception",
            }
        )
        actual_event = await template_job_start_trigger.run().asend(None)

        assert actual_event == expected_event
        mock_job_status.assert_awaited_once_with(project_id=PROJECT_ID, job_id=JOB_ID, location=LOCATION)


class TestDataflowJobAutoScalingEventTrigger:
    def test_serialize(self, dataflow_job_autoscaling_event_trigger):
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.DataflowJobAutoScalingEventTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "location": LOCATION,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "impersonation_chain": IMPERSONATION_CHAIN,
                "fail_on_terminal_state": False,
            },
        )
        actual_data = dataflow_job_autoscaling_event_trigger.serialize()
        assert actual_data == expected_data

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
        ],
    )
    def test_async_hook(self, dataflow_job_autoscaling_event_trigger, attr, expected):
        hook = dataflow_job_autoscaling_event_trigger.async_hook
        actual = hook._hook_kwargs.get(attr)
        assert actual == expected

    @pytest.mark.parametrize(
        "job_status_value",
        [
            JobState.JOB_STATE_DONE,
            JobState.JOB_STATE_FAILED,
            JobState.JOB_STATE_CANCELLED,
            JobState.JOB_STATE_UPDATED,
            JobState.JOB_STATE_DRAINED,
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch(
        "airflow.providers.google.cloud.triggers.dataflow.DataflowJobAutoScalingEventTrigger.list_job_autoscaling_events"
    )
    async def test_run_yields_terminal_state_event_if_fail_on_terminal_state(
        self,
        mock_list_job_autoscaling_events,
        mock_job_status,
        job_status_value,
        dataflow_job_autoscaling_event_trigger,
    ):
        dataflow_job_autoscaling_event_trigger.fail_on_terminal_state = True
        mock_list_job_autoscaling_events.return_value = []
        mock_job_status.return_value = job_status_value
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": f"Job with id '{JOB_ID}' is already in terminal state: {job_status_value.name}",
                "result": None,
            }
        )
        actual_event = await dataflow_job_autoscaling_event_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch(
        "airflow.providers.google.cloud.triggers.dataflow.DataflowJobAutoScalingEventTrigger.list_job_autoscaling_events"
    )
    async def test_run_loop_is_still_running_if_fail_on_terminal_state(
        self,
        mock_list_job_autoscaling_events,
        mock_job_status,
        dataflow_job_autoscaling_event_trigger,
        caplog,
    ):
        """Test that DataflowJobAutoScalingEventTrigger is still in loop if the job status is RUNNING."""
        dataflow_job_autoscaling_event_trigger.fail_on_terminal_state = True
        mock_job_status.return_value = JobState.JOB_STATE_RUNNING
        mock_list_job_autoscaling_events.return_value = []
        caplog.set_level(logging.INFO)
        task = asyncio.create_task(dataflow_job_autoscaling_event_trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is False
        # cancel the task to suppress test warnings
        task.cancel()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch(
        "airflow.providers.google.cloud.triggers.dataflow.DataflowJobAutoScalingEventTrigger.list_job_autoscaling_events"
    )
    async def test_run_yields_autoscaling_events(
        self, mock_list_job_autoscaling_events, mock_job_status, dataflow_job_autoscaling_event_trigger
    ):
        mock_job_status.return_value = JobState.JOB_STATE_DONE
        test_autoscaling_events = [
            {
                "event_type": 2,
                "description": {},
                "time": "2024-02-05T13:43:31.066611771Z",
                "worker_pool": "Regular",
                "current_num_workers": "0",
                "target_num_workers": "0",
            },
            {
                "target_num_workers": "1",
                "event_type": 1,
                "description": {},
                "time": "2024-02-05T13:43:31.066611771Z",
                "worker_pool": "Regular",
                "current_num_workers": "0",
            },
        ]
        mock_list_job_autoscaling_events.return_value = test_autoscaling_events
        expected_event = TriggerEvent(
            {
                "status": "success",
                "message": f"Detected 2 autoscaling events for job '{JOB_ID}'",
                "result": test_autoscaling_events,
            }
        )
        actual_event = await dataflow_job_autoscaling_event_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_raises_exception(self, mock_job_status, dataflow_job_autoscaling_event_trigger):
        """
        Tests the DataflowJobAutoScalingEventTrigger does fire if there is an exception.
        """
        mock_job_status.side_effect = mock.AsyncMock(side_effect=Exception("Test exception"))
        expected_event = TriggerEvent({"status": "error", "message": "Test exception", "result": None})
        actual_event = await dataflow_job_autoscaling_event_trigger.run().asend(None)
        assert expected_event == actual_event


class TestDataflowJobMessagesTrigger:
    """Test case for DataflowJobMessagesTrigger"""

    def test_serialize(self, dataflow_job_messages_trigger):
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.DataflowJobMessagesTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "location": LOCATION,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "impersonation_chain": IMPERSONATION_CHAIN,
                "fail_on_terminal_state": False,
            },
        )
        actual_data = dataflow_job_messages_trigger.serialize()
        assert actual_data == expected_data

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
        ],
    )
    def test_async_hook(self, dataflow_job_messages_trigger, attr, expected):
        hook = dataflow_job_messages_trigger.async_hook
        actual = hook._hook_kwargs.get(attr)
        assert actual == expected

    @pytest.mark.parametrize(
        "job_status_value",
        [
            JobState.JOB_STATE_DONE,
            JobState.JOB_STATE_FAILED,
            JobState.JOB_STATE_CANCELLED,
            JobState.JOB_STATE_UPDATED,
            JobState.JOB_STATE_DRAINED,
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch(
        "airflow.providers.google.cloud.triggers.dataflow.DataflowJobMessagesTrigger.list_job_messages"
    )
    async def test_run_yields_terminal_state_event_if_fail_on_terminal_state(
        self,
        mock_list_job_messages,
        mock_job_status,
        job_status_value,
        dataflow_job_messages_trigger,
    ):
        dataflow_job_messages_trigger.fail_on_terminal_state = True
        mock_list_job_messages.return_value = []
        mock_job_status.return_value = job_status_value
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": f"Job with id '{JOB_ID}' is already in terminal state: {job_status_value.name}",
                "result": None,
            }
        )
        actual_event = await dataflow_job_messages_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch(
        "airflow.providers.google.cloud.triggers.dataflow.DataflowJobMessagesTrigger.list_job_messages"
    )
    async def test_run_loop_is_still_running_if_fail_on_terminal_state(
        self,
        mock_list_job_messages,
        mock_job_status,
        dataflow_job_messages_trigger,
        caplog,
    ):
        """Test that DataflowJobMessagesTrigger is still in loop if the job status is RUNNING."""
        dataflow_job_messages_trigger.fail_on_terminal_state = True
        mock_job_status.return_value = JobState.JOB_STATE_RUNNING
        mock_list_job_messages.return_value = []
        caplog.set_level(logging.INFO)
        task = asyncio.create_task(dataflow_job_messages_trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is False
        # cancel the task to suppress test warnings
        task.cancel()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch(
        "airflow.providers.google.cloud.triggers.dataflow.DataflowJobMessagesTrigger.list_job_messages"
    )
    async def test_run_yields_job_messages(
        self, mock_list_job_messages, mock_job_status, dataflow_job_messages_trigger
    ):
        mock_job_status.return_value = JobState.JOB_STATE_DONE
        test_job_messages = [
            {
                "id": "1707695235850",
                "time": "2024-02-06T23:47:15.850Z",
                "message_text": "msg.",
                "message_importance": 5,
            },
            {
                "id": "1707695635401",
                "time": "2024-02-06T23:53:55.401Z",
                "message_text": "msg.",
                "message_importance": 5,
            },
        ]
        mock_list_job_messages.return_value = test_job_messages
        expected_event = TriggerEvent(
            {
                "status": "success",
                "message": f"Detected 2 job messages for job '{JOB_ID}'",
                "result": test_job_messages,
            }
        )
        actual_event = await dataflow_job_messages_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_raises_exception(self, mock_job_status, dataflow_job_messages_trigger):
        """
        Tests the DataflowJobMessagesTrigger does fire if there is an exception.
        """
        mock_job_status.side_effect = mock.AsyncMock(side_effect=Exception("Test exception"))
        expected_event = TriggerEvent({"status": "error", "message": "Test exception", "result": None})
        actual_event = await dataflow_job_messages_trigger.run().asend(None)
        assert expected_event == actual_event


class TestDataflowJobMetricsTrigger:
    """Test case for DataflowJobMetricsTrigger"""

    def test_serialize(self, dataflow_job_metrics_trigger):
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.DataflowJobMetricsTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "location": LOCATION,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "impersonation_chain": IMPERSONATION_CHAIN,
                "fail_on_terminal_state": False,
            },
        )
        actual_data = dataflow_job_metrics_trigger.serialize()
        assert actual_data == expected_data

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
        ],
    )
    def test_async_hook(self, dataflow_job_metrics_trigger, attr, expected):
        hook = dataflow_job_metrics_trigger.async_hook
        actual = hook._hook_kwargs.get(attr)
        assert actual == expected

    @pytest.mark.parametrize(
        "job_status_value",
        [
            JobState.JOB_STATE_DONE,
            JobState.JOB_STATE_FAILED,
            JobState.JOB_STATE_CANCELLED,
            JobState.JOB_STATE_UPDATED,
            JobState.JOB_STATE_DRAINED,
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowJobMetricsTrigger.get_job_metrics")
    async def test_run_yields_terminal_state_event_if_fail_on_terminal_state(
        self,
        mock_get_job_metrics,
        mock_job_status,
        job_status_value,
        dataflow_job_metrics_trigger,
    ):
        dataflow_job_metrics_trigger.fail_on_terminal_state = True
        mock_get_job_metrics.return_value = []
        mock_job_status.return_value = job_status_value
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": f"Job with id '{JOB_ID}' is already in terminal state: {job_status_value.name}",
                "result": None,
            }
        )
        actual_event = await dataflow_job_metrics_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowJobMetricsTrigger.get_job_metrics")
    async def test_run_loop_is_still_running_if_fail_on_terminal_state(
        self,
        mock_get_job_metrics,
        mock_job_status,
        dataflow_job_metrics_trigger,
    ):
        """Test that DataflowJobMetricsTrigger is still in loop if the job status is RUNNING."""
        dataflow_job_metrics_trigger.fail_on_terminal_state = True
        mock_job_status.return_value = JobState.JOB_STATE_RUNNING
        mock_get_job_metrics.return_value = []
        task = asyncio.create_task(dataflow_job_metrics_trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is False
        # cancel the task to suppress test warnings
        task.cancel()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowJobMetricsTrigger.get_job_metrics")
    async def test_run_yields_job_messages(
        self, mock_get_job_metrics, mock_job_status, dataflow_job_metrics_trigger
    ):
        mock_job_status.return_value = JobState.JOB_STATE_DONE
        test_job_metrics = [
            {
                "name": {"origin": "", "name": "", "context": {}},
                "scalar": 0.0,
                "update_time": "2024-03-20T12:36:05.229Z",
                "kind": "",
                "cumulative": False,
            },
            {
                "name": {"origin": "", "name": "", "context": {}},
                "scalar": 0.0,
                "update_time": "2024-03-20T12:36:05.229Z",
                "kind": "",
                "cumulative": False,
            },
        ]
        mock_get_job_metrics.return_value = test_job_metrics
        expected_event = TriggerEvent(
            {
                "status": "success",
                "message": f"Detected 2 metrics for job '{JOB_ID}'",
                "result": test_job_metrics,
            }
        )
        actual_event = await dataflow_job_metrics_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_raises_exception(self, mock_job_status, dataflow_job_metrics_trigger):
        """
        Tests the DataflowJobMetrcisTrigger does fire if there is an exception.
        """
        mock_job_status.side_effect = mock.AsyncMock(side_effect=Exception("Test exception"))
        expected_event = TriggerEvent({"status": "error", "message": "Test exception", "result": None})
        actual_event = await dataflow_job_metrics_trigger.run().asend(None)
        assert expected_event == actual_event


class TestDataflowJobStatusTrigger:
    """Test case for DataflowJobStatusTrigger"""

    def test_serialize(self, dataflow_job_status_trigger):
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.DataflowJobStatusTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "job_name": None,
                "expected_statuses": {JobState.JOB_STATE_DONE, JobState.JOB_STATE_FAILED},
                "location": LOCATION,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "impersonation_chain": IMPERSONATION_CHAIN,
            },
        )
        actual_data = dataflow_job_status_trigger.serialize()
        assert actual_data == expected_data

    @pytest.mark.parametrize(
        ("job_id", "job_name", "error_message"),
        [
            (None, None, "Exactly one of job_id or job_name should be provided"),
            (JOB_ID, "test-job-name", "Exactly one of job_id or job_name should be provided"),
            (None, "", "job_name must be a non-empty string"),
        ],
        ids=["neither", "both", "empty_job_name"],
    )
    def test_init_requires_exactly_one_of_job_id_and_job_name(self, job_id, job_name, error_message):
        with pytest.raises(ValueError, match=error_message):
            DataflowJobStatusTrigger(
                job_id=job_id,
                job_name=job_name,
                expected_statuses={JobState.JOB_STATE_DONE.name},
                project_id=PROJECT_ID,
            )

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
        ],
    )
    def test_async_hook(self, dataflow_job_status_trigger, attr, expected):
        hook = dataflow_job_status_trigger.async_hook
        actual = hook._hook_kwargs.get(attr)
        assert actual == expected

    @pytest.mark.parametrize(
        "job_status_value",
        [
            JobState.JOB_STATE_DONE,
            JobState.JOB_STATE_FAILED,
            JobState.JOB_STATE_CANCELLED,
            JobState.JOB_STATE_UPDATED,
            JobState.JOB_STATE_DRAINED,
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_yields_terminal_state_event(
        self,
        mock_job_status,
        job_status_value,
        dataflow_job_status_trigger,
    ):
        dataflow_job_status_trigger.expected_statuses = {DataflowJobStatus.JOB_STATE_CANCELLING}
        mock_job_status.return_value = job_status_value
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": f"Job with id '{JOB_ID}' is already in terminal state: {job_status_value.name}",
            }
        )
        actual_event = await dataflow_job_status_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.parametrize(
        "job_status_value",
        [
            JobState.JOB_STATE_DONE,
            JobState.JOB_STATE_RUNNING,
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_yields_success_event_if_expected_job_status(
        self,
        mock_job_status,
        job_status_value,
        dataflow_job_status_trigger,
    ):
        dataflow_job_status_trigger.expected_statuses = {
            DataflowJobStatus.JOB_STATE_DONE,
            DataflowJobStatus.JOB_STATE_RUNNING,
        }
        mock_job_status.return_value = job_status_value
        expected_event = TriggerEvent(
            {
                "status": "success",
                "message": f"Job with id '{JOB_ID}' has reached an expected state: {job_status_value.name}",
            }
        )
        actual_event = await dataflow_job_status_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_loop_is_still_running_if_state_is_not_terminal_or_expected(
        self,
        mock_job_status,
        dataflow_job_status_trigger,
    ):
        """Test that DataflowJobStatusTrigger is still in loop if the job status neither terminal nor expected."""
        dataflow_job_status_trigger.expected_statuses = {DataflowJobStatus.JOB_STATE_DONE}
        mock_job_status.return_value = JobState.JOB_STATE_RUNNING
        task = asyncio.create_task(dataflow_job_status_trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is False
        task.cancel()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job_status")
    async def test_run_raises_exception(self, mock_job_status, dataflow_job_status_trigger):
        """
        Tests the DataflowJobStatusTrigger does fire if there is an exception.
        """
        mock_job_status.side_effect = mock.AsyncMock(side_effect=Exception("Test exception"))
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": "Test exception",
            }
        )
        actual_event = await dataflow_job_status_trigger.run().asend(None)
        assert expected_event == actual_event

    @pytest.mark.parametrize(
        ("job_state", "expected_status"),
        [
            pytest.param(JobState.JOB_STATE_DONE, "success", id="expected_state"),
            pytest.param(JobState.JOB_STATE_CANCELLED, "error", id="terminal_state"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_latest_job_by_name",
        autospec=True,
    )
    async def test_run_with_job_name(self, mock_get_latest_job, job_state, expected_status):
        mock_get_latest_job.return_value = Job(id=JOB_ID, current_state=job_state)
        trigger = DataflowJobStatusTrigger(
            job_id=None,
            job_name="test-job-name",
            expected_statuses={JobState.JOB_STATE_DONE.name},
            project_id=PROJECT_ID,
            location=LOCATION,
        )

        actual_event = await trigger.run().asend(None)

        assert actual_event.payload["status"] == expected_status
        assert f"Job with id '{JOB_ID}'" in actual_event.payload["message"]
        mock_get_latest_job.assert_awaited_once_with(
            mock.ANY, job_name="test-job-name", project_id=PROJECT_ID, location=LOCATION
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.asyncio.sleep", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_latest_job_by_name",
        autospec=True,
    )
    async def test_run_with_job_name_waits_until_job_exists(self, mock_get_latest_job, mock_sleep):
        mock_get_latest_job.side_effect = [None, Job(id=JOB_ID, current_state=JobState.JOB_STATE_DONE)]
        trigger = DataflowJobStatusTrigger(
            job_id=None,
            job_name="test-job-name",
            expected_statuses={JobState.JOB_STATE_DONE.name},
            project_id=PROJECT_ID,
            location=LOCATION,
            poll_sleep=POLL_SLEEP,
        )

        actual_event = await trigger.run().asend(None)

        assert actual_event.payload["status"] == "success"
        mock_sleep.assert_awaited_once_with(POLL_SLEEP)
        assert mock_get_latest_job.await_count == 2


class TestDataflowStartYamlJobTrigger:
    def test_serialize(self, dataflow_start_yaml_job_trigger):
        actual_data = dataflow_start_yaml_job_trigger.serialize()
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.DataflowStartYamlJobTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "location": LOCATION,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "expected_terminal_state": None,
                "impersonation_chain": IMPERSONATION_CHAIN,
                "cancel_timeout": CANCEL_TIMEOUT,
                "cancel_on_kill": True,
                "drain_pipeline": False,
            },
        )
        assert actual_data == expected_data

    @pytest.mark.asyncio
    @pytest.mark.parametrize("project_id", [PROJECT_ID, None], ids=["explicit-project", "connection-project"])
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_stops_the_job(self, mock_hook_class, dataflow_start_yaml_job_trigger, project_id):
        dataflow_start_yaml_job_trigger.project_id = project_id
        await dataflow_start_yaml_job_trigger.on_kill()

        mock_hook_class.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            drain_pipeline=False,
            cancel_timeout=None,
            poll_sleep=POLL_SLEEP,
        )
        mock_hook_class.return_value.cancel_job.assert_called_once_with(
            job_id=JOB_ID,
            project_id=project_id,
            location=LOCATION,
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_passes_drain_pipeline_to_the_hook(self, mock_hook_class):
        trigger = DataflowStartYamlJobTrigger(
            project_id=PROJECT_ID,
            job_id=JOB_ID,
            location=LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            poll_sleep=POLL_SLEEP,
            impersonation_chain=IMPERSONATION_CHAIN,
            cancel_timeout=CANCEL_TIMEOUT,
            drain_pipeline=True,
        )

        await trigger.on_kill()

        assert mock_hook_class.call_args.kwargs["drain_pipeline"] is True

    @pytest.mark.parametrize(
        ("cancel_on_kill", "job_id", "project_id"),
        [
            pytest.param(False, JOB_ID, PROJECT_ID, id="cancel-on-kill-disabled"),
            pytest.param(True, None, PROJECT_ID, id="no-job-id"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_does_not_stop_the_job(self, mock_hook_class, cancel_on_kill, job_id, project_id):
        trigger = DataflowStartYamlJobTrigger(
            project_id=project_id,
            job_id=job_id,
            location=LOCATION,
            gcp_conn_id=GCP_CONN_ID,
            cancel_on_kill=cancel_on_kill,
        )

        await trigger.on_kill()

        mock_hook_class.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_swallows_hook_errors(self, mock_hook_class, dataflow_start_yaml_job_trigger):
        mock_hook_class.return_value.cancel_job.side_effect = RuntimeError("api down")

        await dataflow_start_yaml_job_trigger.on_kill()

        mock_hook_class.return_value.cancel_job.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.dataflow.DataflowHook", autospec=True)
    async def test_on_kill_swallows_hook_construction_errors(
        self, mock_hook_class, dataflow_start_yaml_job_trigger
    ):
        # The hook resolves its connection during construction; that must not escape on_kill.
        mock_hook_class.side_effect = RuntimeError("no connection")

        await dataflow_start_yaml_job_trigger.on_kill()

        mock_hook_class.assert_called_once()

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
            ("cancel_timeout", CANCEL_TIMEOUT),
        ],
    )
    def test_get_async_hook(self, dataflow_start_yaml_job_trigger, attr, expected):
        hook = dataflow_start_yaml_job_trigger._get_async_hook()
        actual = hook._hook_kwargs.get(attr)
        assert actual is not None
        assert actual == expected

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_loop_return_success_event(
        self, mock_get_job, dataflow_start_yaml_job_trigger, test_dataflow_batch_job
    ):
        mock_get_job.return_value = test_dataflow_batch_job
        expected_event = TriggerEvent(
            {
                "job": Job.to_dict(test_dataflow_batch_job),
                "status": "success",
                "message": "Batch job completed.",
            }
        )
        actual_event = await dataflow_start_yaml_job_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_loop_return_failed_event(
        self, mock_get_job, dataflow_start_yaml_job_trigger, test_dataflow_batch_job
    ):
        test_dataflow_batch_job.current_state = JobState.JOB_STATE_FAILED
        mock_get_job.return_value = test_dataflow_batch_job
        expected_event = TriggerEvent(
            {
                "job": Job.to_dict(test_dataflow_batch_job),
                "status": "error",
                "message": "Job failed.",
            }
        )
        actual_event = await dataflow_start_yaml_job_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_loop_return_stopped_event(
        self, mock_get_job, dataflow_start_yaml_job_trigger, test_dataflow_batch_job
    ):
        test_dataflow_batch_job.current_state = JobState.JOB_STATE_STOPPED
        mock_get_job.return_value = test_dataflow_batch_job
        expected_event = TriggerEvent(
            {
                "job": Job.to_dict(test_dataflow_batch_job),
                "status": "stopped",
                "message": "Job was stopped.",
            }
        )
        actual_event = await dataflow_start_yaml_job_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_loop_return_expected_state_event(
        self, mock_get_job, dataflow_start_yaml_job_trigger, test_dataflow_batch_job
    ):
        dataflow_start_yaml_job_trigger.expected_terminal_state = DataflowJobStatus.JOB_STATE_RUNNING
        test_dataflow_batch_job.current_state = JobState.JOB_STATE_RUNNING
        mock_get_job.return_value = test_dataflow_batch_job
        expected_event = TriggerEvent(
            {
                "job": Job.to_dict(test_dataflow_batch_job),
                "status": "success",
                "message": f"Job reached the expected terminal state: {DataflowJobStatus.JOB_STATE_RUNNING}.",
            }
        )
        actual_event = await dataflow_start_yaml_job_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_loop_is_still_running(
        self, mock_get_job, dataflow_start_yaml_job_trigger, test_dataflow_batch_job
    ):
        """Test that DataflowStartYamlJobTrigger is still in loop if the job status neither terminal nor expected."""
        dataflow_start_yaml_job_trigger.expected_terminal_state = DataflowJobStatus.JOB_STATE_STOPPED
        test_dataflow_batch_job.current_state = JobState.JOB_STATE_RUNNING
        mock_get_job.return_value = test_dataflow_batch_job
        task = asyncio.create_task(dataflow_start_yaml_job_trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is False
        task.cancel()


class TestDataflowJobStateCompleteTrigger:
    """Test case for DataflowJobStatusTrigger"""

    def test_serialize(self, dataflow_job_state_complete_trigger):
        expected_data = (
            "airflow.providers.google.cloud.triggers.dataflow.DataflowJobStateCompleteTrigger",
            {
                "project_id": PROJECT_ID,
                "job_id": JOB_ID,
                "location": LOCATION,
                "wait_until_finished": WAIT_UNTIL_FINISHED,
                "gcp_conn_id": GCP_CONN_ID,
                "poll_sleep": POLL_SLEEP,
                "impersonation_chain": IMPERSONATION_CHAIN,
            },
        )
        actual_data = dataflow_job_state_complete_trigger.serialize()
        assert actual_data == expected_data

    @pytest.mark.parametrize(
        ("attr", "expected"),
        [
            ("gcp_conn_id", GCP_CONN_ID),
            ("poll_sleep", POLL_SLEEP),
            ("impersonation_chain", IMPERSONATION_CHAIN),
        ],
    )
    def test_async_hook(self, dataflow_job_state_complete_trigger, attr, expected):
        hook = dataflow_job_state_complete_trigger.async_hook
        actual = hook._hook_kwargs.get(attr)
        assert actual == expected

    @pytest.mark.parametrize(
        "job_status_value",
        [
            JobState.JOB_STATE_FAILED,
            JobState.JOB_STATE_CANCELLED,
            JobState.JOB_STATE_DRAINED,
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_yields_error_on_failed_state(
        self,
        mock_job,
        job_status_value,
        dataflow_job_state_complete_trigger,
    ):
        mock_job.return_value = Job(
            id=JOB_ID, current_state=job_status_value, type_=JobType.JOB_TYPE_STREAMING
        )
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": f"Job with id '{JOB_ID}' is in failed terminal state: {job_status_value.name}",
            }
        )
        actual_event = await dataflow_job_state_complete_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.parametrize(
        "job_item",
        [
            Job(id=JOB_ID, current_state=JobState.JOB_STATE_DONE, type_=JobType.JOB_TYPE_BATCH),
            Job(id=JOB_ID, current_state=JobState.JOB_STATE_RUNNING, type_=JobType.JOB_TYPE_STREAMING),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_yields_success_event_if_expected_job_status(
        self,
        mock_job,
        job_item,
        dataflow_job_state_complete_trigger,
    ):
        dataflow_job_state_complete_trigger.expected_statuses = {
            DataflowJobStatus.JOB_STATE_DONE,
            DataflowJobStatus.JOB_STATE_RUNNING,
        }
        mock_job.return_value = mock_job.return_value = job_item

        expected_event = TriggerEvent(
            {
                "status": "success",
                "message": f"Job with id '{JOB_ID}' has reached successful final state:"
                f" {job_item.current_state.name}",
            }
        )
        actual_event = await dataflow_job_state_complete_trigger.run().asend(None)
        assert actual_event == expected_event

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_loop_is_still_running_if_state_is_not_terminal_or_expected(
        self,
        mock_job,
        dataflow_job_state_complete_trigger,
    ):
        """
        Test that DataflowJobStateCompleteTrigger is still in loop if the job status neither
        terminal nor expected.
        """
        mock_job.return_value = Job(
            id=JOB_ID,
            current_state=JobState.JOB_STATE_PENDING,
            type_=JobType.JOB_TYPE_STREAMING,
        )
        task = asyncio.create_task(dataflow_job_state_complete_trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is False
        task.cancel()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.hooks.dataflow.AsyncDataflowHook.get_job")
    async def test_run_raises_exception(self, mock_job, dataflow_job_state_complete_trigger):
        """
        Tests the DataflowJobStateCompleteTrigger does trigger error if there is an exception.
        """
        mock_job.side_effect = mock.AsyncMock(side_effect=Exception("Test exception"))
        expected_event = TriggerEvent(
            {
                "status": "error",
                "message": "Test exception",
            }
        )
        actual_event = await dataflow_job_state_complete_trigger.run().asend(None)
        assert expected_event == actual_event

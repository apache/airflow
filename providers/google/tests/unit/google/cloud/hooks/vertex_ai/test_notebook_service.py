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

from contextlib import nullcontext
from unittest import mock

import pytest

pytest.importorskip("google.cloud.aiplatform_v1")

from google.cloud.aiplatform_v1 import JobState, NotebookExecutionJob, NotebookServiceClient

from airflow.providers.google.cloud.hooks.vertex_ai.notebook_service import (
    NotebookServiceAsyncHook,
    NotebookServiceHook,
)

from unit.google.cloud.utils.base_gcp_mock import mock_base_gcp_hook_default_project_id


@pytest.fixture(autouse=True)
def mock_connection(monkeypatch):
    monkeypatch.setattr(NotebookServiceHook, "__init__", mock_base_gcp_hook_default_project_id)


MODULE = "airflow.providers.google.cloud.hooks.vertex_ai.notebook_service"
NAME = "projects/project/locations/us-central1/notebookExecutionJobs/test"


@mock.patch(f"{MODULE}.NotebookServiceClient", autospec=True)
@mock.patch.object(NotebookServiceHook, "get_credentials", autospec=True)
def test_create_notebook_execution_job(credentials, client):
    hook = NotebookServiceHook()
    client.return_value.__enter__.return_value = client.return_value
    client.return_value.common_location_path.return_value = "projects/project/locations/us-central1"
    config = {"display_name": "test", "gcs_notebook_source": {"uri": "gs://bucket/input.ipynb"}}
    hook.create_notebook_execution_job(
        project_id="project",
        region="us-central1",
        notebook_execution_job_id="test",
        notebook_execution_job=config,
    )
    assert client.call_args.kwargs["credentials"] == credentials.return_value
    assert (
        client.call_args.kwargs["client_options"].api_endpoint == "us-central1-aiplatform.googleapis.com:443"
    )
    client.return_value.common_location_path.assert_called_once_with("project", "us-central1")
    client.return_value.create_notebook_execution_job.assert_called_once_with(
        parent="projects/project/locations/us-central1",
        notebook_execution_job_id="test",
        notebook_execution_job=NotebookExecutionJob(config),
        timeout=60.0,
    )
    client.return_value.__exit__.assert_called_once_with(None, None, None)


@pytest.fixture
def client_factory(monkeypatch):
    factory = mock.create_autospec(NotebookServiceHook.get_notebook_service_client)
    factory.return_value = mock.create_autospec(NotebookServiceClient, instance=True)
    factory.return_value.__enter__.return_value = factory.return_value
    monkeypatch.setattr(NotebookServiceHook, "get_notebook_service_client", factory)
    return factory


@mock.patch.object(NotebookServiceHook, "project_id", "connection-project")
def test_create_notebook_execution_job_uses_connection_project(client_factory):
    NotebookServiceHook().create_notebook_execution_job(
        region="us-central1", notebook_execution_job_id="test", notebook_execution_job={}
    )
    client_factory.return_value.common_location_path.assert_called_once_with(
        "connection-project", "us-central1"
    )


@pytest.mark.parametrize(
    "states",
    [
        (JobState.JOB_STATE_QUEUED, JobState.JOB_STATE_PENDING, JobState.JOB_STATE_RUNNING),
        (JobState.JOB_STATE_RUNNING, JobState.JOB_STATE_UPDATING, JobState.JOB_STATE_RUNNING),
        (JobState.JOB_STATE_RUNNING, JobState.JOB_STATE_CANCELLING),
    ],
    ids=["queued", "updating", "cancelling"],
)
@mock.patch(f"{MODULE}.time", autospec=True)
def test_wait_for_notebook_execution_job(mock_time, client_factory, states):
    get = client_factory.return_value.get_notebook_execution_job
    get.side_effect = [
        NotebookExecutionJob(job_state=state) for state in (*states, JobState.JOB_STATE_SUCCEEDED)
    ]
    NotebookServiceHook().wait_for_notebook_execution_job(name=NAME, region="us-central1", poll_interval=7)
    client_factory.assert_called_once_with(mock.ANY, "us-central1")
    client_factory.return_value.__exit__.assert_called_once_with(None, None, None)
    assert get.call_args_list == [mock.call(name=NAME, retry=mock.ANY, timeout=60.0)] * (len(states) + 1)
    assert mock_time.sleep.call_args_list == [mock.call(7)] * len(states)


@pytest.mark.parametrize(
    "state",
    [
        JobState.JOB_STATE_FAILED,
        JobState.JOB_STATE_CANCELLED,
        JobState.JOB_STATE_EXPIRED,
        JobState.JOB_STATE_PAUSED,
        JobState.JOB_STATE_PARTIALLY_SUCCEEDED,
        JobState.JOB_STATE_UNSPECIFIED,
        pytest.param(
            999,
            id="unrecognized",
            marks=pytest.mark.filterwarnings("ignore:Unrecognized JobState enum value:UserWarning"),
        ),
    ],
)
def test_unsuccessful_notebook_execution(client_factory, state):
    get = client_factory.return_value.get_notebook_execution_job
    get.return_value = NotebookExecutionJob(name=NAME, job_state=state, status={"message": "execution error"})
    expected_state = state.name if isinstance(state, JobState) else state
    with pytest.raises(RuntimeError, match=f"{expected_state}: execution error"):
        NotebookServiceHook().wait_for_notebook_execution_job(
            name=NAME, region="us-central1", poll_interval=7
        )
    client_factory.return_value.__exit__.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("terminal_job", "expectation"),
    [
        (NotebookExecutionJob(job_state=JobState.JOB_STATE_SUCCEEDED), nullcontext()),
        (
            NotebookExecutionJob(
                name=NAME, job_state=JobState.JOB_STATE_FAILED, status={"message": "execution error"}
            ),
            pytest.raises(RuntimeError, match="JOB_STATE_FAILED: execution error"),
        ),
    ],
    ids=["success", "failure"],
)
@mock.patch(f"{MODULE}.asyncio", autospec=True)
@mock.patch(f"{MODULE}.NotebookServiceAsyncClient", autospec=True)
@mock.patch.object(NotebookServiceHook, "get_credentials", autospec=True)
async def test_async_wait(credentials, client, mock_asyncio, terminal_job, expectation):
    client.return_value.__aenter__.return_value = client.return_value
    get = client.return_value.get_notebook_execution_job
    get.side_effect = [
        NotebookExecutionJob(job_state=JobState.JOB_STATE_RUNNING),
        terminal_job,
    ]
    with expectation:
        await NotebookServiceAsyncHook().wait_for_notebook_execution_job(
            name=NAME, region="us-central1", poll_interval=7
        )
    assert (
        client.call_args.kwargs["client_options"].api_endpoint == "us-central1-aiplatform.googleapis.com:443"
    )
    assert client.call_args.kwargs["credentials"] == credentials.return_value
    assert get.await_args_list == [mock.call(name=NAME, retry=mock.ANY, timeout=60.0)] * 2
    mock_asyncio.sleep.assert_awaited_once_with(7)
    client.return_value.__aexit__.assert_awaited_once()

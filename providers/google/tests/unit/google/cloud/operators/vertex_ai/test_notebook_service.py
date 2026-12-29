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

from datetime import timedelta
from unittest import mock

import pytest

pytest.importorskip("google.cloud.aiplatform_v1")

from airflow.providers.common.compat.sdk import TaskDeferred
from airflow.providers.google.cloud.operators.vertex_ai.notebook_service import (
    CreateNotebookExecutionJobOperator,
)
from airflow.providers.google.cloud.triggers.vertex_ai import CreateNotebookExecutionJobTrigger

MODULE = "airflow.providers.google.cloud.operators.vertex_ai.notebook_service"
CONFIG = {"display_name": "test", "gcs_notebook_source": {"uri": "gs://bucket/input.ipynb"}}


def build_operator(**kwargs):
    return CreateNotebookExecutionJobOperator(
        task_id="run_notebook",
        project_id="project",
        region="us-central1",
        notebook_execution_job=CONFIG,
        gcp_conn_id="other",
        impersonation_chain=["account"],
        **kwargs,
    )


@mock.patch(f"{MODULE}.NotebookServiceHook", autospec=True)
def test_execute_rejects_empty_project_id(hook):
    operator = build_operator(deferrable=False)
    operator.project_id = ""

    with pytest.raises(ValueError, match="project_id"):
        operator.execute(context={})

    hook.return_value.create_notebook_execution_job.assert_not_called()


@mock.patch(f"{MODULE}.NotebookServiceHook", autospec=True)
def test_execute_sync(hook):
    operator = build_operator(deferrable=False, poll_interval=5)
    result = operator.execute(context={})

    hook.assert_called_once_with(gcp_conn_id="other", impersonation_chain=["account"])
    create = hook.return_value.create_notebook_execution_job
    job_id = create.call_args.kwargs["notebook_execution_job_id"]
    create.assert_called_once_with(
        project_id="project",
        region="us-central1",
        notebook_execution_job_id=job_id,
        notebook_execution_job=CONFIG,
    )
    name = f"projects/project/locations/us-central1/notebookExecutionJobs/{job_id}"
    hook.return_value.wait_for_notebook_execution_job.assert_called_once_with(
        name=name, region="us-central1", poll_interval=5
    )
    assert result == name


@mock.patch(f"{MODULE}.NotebookServiceHook", autospec=True)
def test_execute_deferrable(hook):
    timeout = timedelta(minutes=20)
    operator = build_operator(deferrable=True, poll_interval=5, execution_timeout=timeout)
    with pytest.raises(TaskDeferred) as exc:
        operator.execute(context={})

    job_id = hook.return_value.create_notebook_execution_job.call_args.kwargs["notebook_execution_job_id"]
    name = f"projects/project/locations/us-central1/notebookExecutionJobs/{job_id}"
    hook.return_value.wait_for_notebook_execution_job.assert_not_called()
    assert exc.value.method_name == "execute_complete"
    assert exc.value.timeout == timeout
    assert isinstance(exc.value.trigger, CreateNotebookExecutionJobTrigger)
    assert exc.value.trigger.serialize() == (
        "airflow.providers.google.cloud.triggers.vertex_ai.CreateNotebookExecutionJobTrigger",
        dict(
            name=name,
            region="us-central1",
            gcp_conn_id="other",
            impersonation_chain=["account"],
            poll_interval=5,
        ),
    )


def test_execute_complete_success():
    name = "projects/project/locations/us-central1/notebookExecutionJobs/test"
    event = {"status": "success", "name": name, "message": None}
    assert build_operator().execute_complete(context={}, event=event) == name


def test_execute_complete_failure():
    name = "projects/project/locations/us-central1/notebookExecutionJobs/test"
    message = f"Failed to monitor notebook execution {name}: Job deadline exceeded"
    with pytest.raises(RuntimeError, match=message):
        build_operator().execute_complete(
            context={}, event={"status": "error", "name": name, "message": message}
        )


def test_invalid_poll_interval():
    with pytest.raises(ValueError, match="poll_interval"):
        build_operator(poll_interval=0)

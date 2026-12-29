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
"""Hooks for Colab Enterprise notebook executions."""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

from asgiref.sync import sync_to_async
from google.api_core.retry import AsyncRetry, Retry
from google.cloud.aiplatform_v1 import (
    JobState,
    NotebookExecutionJob,
    NotebookServiceAsyncClient,
    NotebookServiceClient,
)

from airflow.providers.google.common.consts import CLIENT_INFO
from airflow.providers.google.common.hooks.base_google import GoogleBaseAsyncHook, GoogleBaseHook

if TYPE_CHECKING:
    from google.api_core.operation import Operation


def is_notebook_execution_complete(job: NotebookExecutionJob) -> bool:
    """Return True on success and raise on unsuccessful or unknown states."""
    if job.job_state == JobState.JOB_STATE_SUCCEEDED:
        return True
    if job.job_state in (
        JobState.JOB_STATE_QUEUED,
        JobState.JOB_STATE_PENDING,
        JobState.JOB_STATE_RUNNING,
        JobState.JOB_STATE_UPDATING,
        JobState.JOB_STATE_CANCELLING,
    ):
        return False
    state = getattr(job.job_state, "name", job.job_state)
    raise RuntimeError(f"Notebook execution {job.name} ended in {state}: {job.status.message}")


class NotebookServiceHook(GoogleBaseHook):
    """Use the Vertex AI NotebookService to execute Colab Enterprise notebooks."""

    def get_notebook_service_client(self, region: str) -> NotebookServiceClient:
        """Return a client for the specified region."""
        return NotebookServiceClient(
            credentials=self.get_credentials(),
            client_options=self.get_client_options(
                api_endpoint_override=self.get_regional_api_endpoint("aiplatform", region)
            ),
            client_info=CLIENT_INFO,
        )

    def create_notebook_execution_job(
        self,
        *,
        project_id: str,
        region: str,
        notebook_execution_job_id: str,
        notebook_execution_job: dict,
    ) -> Operation:
        """Submit a notebook execution and return its creation operation."""
        client = self.get_notebook_service_client(region)
        return client.create_notebook_execution_job(
            parent=client.common_location_path(project_id, region),
            notebook_execution_job_id=notebook_execution_job_id,
            notebook_execution_job=NotebookExecutionJob(notebook_execution_job),
        )

    def get_notebook_execution_job(self, *, name: str, region: str) -> NotebookExecutionJob:
        """Fetch a notebook execution by its full resource name."""
        with self.get_notebook_service_client(region) as client:
            return client.get_notebook_execution_job(name=name, retry=Retry())

    def wait_for_notebook_execution_job(self, *, name: str, region: str, poll_interval: int) -> None:
        """Wait for successful execution, propagating job failures."""
        with self.get_notebook_service_client(region) as client:
            retry = Retry()
            while not is_notebook_execution_complete(
                client.get_notebook_execution_job(name=name, retry=retry)
            ):
                time.sleep(poll_interval)


class NotebookServiceAsyncHook(GoogleBaseAsyncHook):
    """Wait for a Colab Enterprise notebook in the triggerer."""

    sync_hook_class = NotebookServiceHook

    async def wait_for_notebook_execution_job(self, *, name: str, region: str, poll_interval: int) -> None:
        """Poll the notebook job asynchronously until it finishes."""
        hook = await self.get_sync_hook()
        async with NotebookServiceAsyncClient(
            credentials=await sync_to_async(hook.get_credentials)(),
            client_options=hook.get_client_options(
                api_endpoint_override=hook.get_regional_api_endpoint("aiplatform", region)
            ),
            client_info=CLIENT_INFO,
        ) as client:
            while True:
                job = await client.get_notebook_execution_job(name=name, retry=AsyncRetry())
                if is_notebook_execution_complete(job):
                    return
                await asyncio.sleep(poll_interval)

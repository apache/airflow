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
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.google.cloud.hooks.gen_ai import BatchJobStatus, GenAIGeminiAPIAsyncHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from google.genai.types import CreateBatchJobConfig


class GenAIGeminiCreateBatchJobTrigger(BaseTrigger):
    """
    Trigger that waits for a Gemini Batch Job to finish.

    Without ``job_name`` the trigger creates the job itself, and creates another one each time a
    triggerer restarts. This is kept for triggers saved by earlier provider versions.

    :param project_id: Required. The ID of the Google Cloud project that the service belongs to.
    :param location: Required. The ID of the Google Cloud location that the service belongs to.
    :param model: Required. The name of the publisher model to use for Batch job.
    :param gemini_api_key: Optional. Key to interact with the Gemini Developer API.
    :param input_source: Source of requests, could be inline requests or file name. Only used without
        ``job_name``.
    :param results_folder: Optional. Path to a folder on local machine where file with results will be saved.
    :param create_batch_job_config: Optional. Config for batch job creation.
    :param retrieve_result: Optional. Push the result to XCom. If the input_source is inline, this pushes
        the execution result. If a file name is specified, this pushes the output file path.
    :param polling_interval: Optional. The interval, in seconds, to poll the job status.
    :param gcp_conn_id: The connection ID to use connecting to Google Cloud.
    :param impersonation_chain: Optional service account to impersonate using short-term
        credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
        If set as a string, the account must grant the originating account
        the Service Account Token Creator IAM role.
        If set as a sequence, the identities from the list must grant
        Service Account Token Creator IAM role to the directly preceding identity, with first
        account from the list granting this role to the originating account (templated).
    :param use_vertex_ai: Optional. Whether to use Vertex AI instead of the Gemini Developer API.
    :param job_name: Optional. Name of an existing batch job to wait for.
    """

    def __init__(
        self,
        project_id: str,
        location: str,
        model: str,
        input_source: list | str | None = None,
        gemini_api_key: str | None = None,
        create_batch_job_config: CreateBatchJobConfig | dict | None = None,
        results_folder: str | None = None,
        gcp_conn_id: str = "google_cloud_default",
        impersonation_chain: str | Sequence[str] | None = None,
        retrieve_result: bool = False,
        polling_interval: int = 30,
        use_vertex_ai: bool = False,
        job_name: str | None = None,
    ):
        super().__init__()

        self.project_id = project_id
        self.location = location
        self.gcp_conn_id = gcp_conn_id
        self.impersonation_chain = impersonation_chain
        self.model = model
        self.input_source = input_source
        self.create_batch_job_config = create_batch_job_config
        self.gemini_api_key = gemini_api_key
        self.retrieve_result = retrieve_result
        self.polling_interval = polling_interval
        self.results_folder = results_folder
        self.use_vertex_ai = use_vertex_ai
        self.job_name = job_name

    def _get_async_hook(self) -> GenAIGeminiAPIAsyncHook:
        return GenAIGeminiAPIAsyncHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
            gemini_api_key=self.gemini_api_key,
            use_vertex_ai=self.use_vertex_ai,
            project_id=self.project_id,
            location=self.location,
        )

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize class arguments and classpath."""
        return (
            "airflow.providers.google.cloud.triggers.gen_ai.GenAIGeminiCreateBatchJobTrigger",
            {
                "project_id": self.project_id,
                "location": self.location,
                "gcp_conn_id": self.gcp_conn_id,
                "impersonation_chain": self.impersonation_chain,
                "model": self.model,
                "input_source": self.input_source,
                "create_batch_job_config": self.create_batch_job_config,
                "gemini_api_key": self.gemini_api_key,
                "retrieve_result": self.retrieve_result,
                "polling_interval": self.polling_interval,
                "results_folder": self.results_folder,
                "use_vertex_ai": self.use_vertex_ai,
                "job_name": self.job_name,
            },
        )

    async def run(self):
        """
        Loop until the job reaches  successful final or error state.

        Yields a TriggerEvent with success status, if the job reaches successful state.

        Yields a TriggerEvent with error status, if the client returns an unexpected terminal
        job status or any exception is raised while looping.

        In any other case the Trigger will wait for a specified amount of time
        stored in self.polling_interval variable.
        """
        try:
            hook = self._get_async_hook()
            job_name = self.job_name
            if job_name is None:
                job = await hook.create_batch_job(
                    model=self.model,
                    source=self.input_source,
                    create_batch_job_config=self.create_batch_job_config,
                )
                job_name = job.name
            while True:
                job = await hook.get_batch_job(job_name=job_name)
                if job.state.name == BatchJobStatus.SUCCEEDED.value:
                    self.log.info("Job execution completed")
                    yield TriggerEvent(
                        {
                            "status": "success",
                            "message": "Job completed",
                            "job_name": job.name,
                        }
                    )
                    return
                if job.state.name in [
                    BatchJobStatus.FAILED.value,
                    BatchJobStatus.EXPIRED.value,
                    BatchJobStatus.CANCELLED.value,
                ]:
                    self.log.error("Job execution was not completed!")
                    yield TriggerEvent(
                        {"status": "error", "message": f"Job {job.name} execution was not completed!"}
                    )
                    return
                self.log.info(
                    "Waiting for job execution, polling interval: %s seconds, current state: %s",
                    self.polling_interval,
                    job.state.name,
                )
                await asyncio.sleep(self.polling_interval)

        except Exception as e:
            self.log.exception("Exception occurred while checking for job completion.")
            yield TriggerEvent({"status": "error", "message": str(e)})


class GenAIGeminiCreateEmbeddingsBatchJobTrigger(BaseTrigger):
    """
    Trigger that waits for a Gemini Embeddings Batch Job to finish.

    Without ``job_name`` the trigger creates the job itself, and creates another one each time a
    triggerer restarts. This is kept for triggers saved by earlier provider versions.

    :param project_id: Required. The ID of the Google Cloud project that the service belongs to.
    :param location: Required. The ID of the Google Cloud location that the service belongs to.
    :param model: Required. The name of the publisher model to use for Batch job.
    :param gemini_api_key: Required. Key to interact with Gemini Batch API.
    :param input_source: Source of requests, could be inline requests or file name. Only used without
        ``job_name``, pass None otherwise.
    :param results_folder: Optional. Path to a folder on local machine where file with results will be saved.
    :param create_embeddings_config: Optional. Config for batch job creation.
    :param retrieve_result: Optional. Push the result to XCom. If the input_source is inline, this pushes
        the execution result. If a file name is specified, this pushes the output file path.
    :param polling_interval: Optional. The interval, in seconds, to poll the job status.
    :param gcp_conn_id: The connection ID to use connecting to Google Cloud.
    :param impersonation_chain: Optional service account to impersonate using short-term
        credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
        If set as a string, the account must grant the originating account
        the Service Account Token Creator IAM role.
        If set as a sequence, the identities from the list must grant
        Service Account Token Creator IAM role to the directly preceding identity, with first
        account from the list granting this role to the originating account (templated).
    :param job_name: Optional. Name of an existing batch job to wait for.
    """

    def __init__(
        self,
        project_id: str,
        location: str,
        model: str,
        input_source: dict | str | None,
        gemini_api_key: str,
        create_embeddings_config: CreateBatchJobConfig | dict | None = None,
        results_folder: str | None = None,
        gcp_conn_id: str = "google_cloud_default",
        impersonation_chain: str | Sequence[str] | None = None,
        retrieve_result: bool = False,
        polling_interval: int = 30,
        job_name: str | None = None,
    ):
        super().__init__()

        self.project_id = project_id
        self.location = location
        self.gcp_conn_id = gcp_conn_id
        self.impersonation_chain = impersonation_chain
        self.model = model
        self.input_source = input_source
        self.create_embeddings_config = create_embeddings_config
        self.gemini_api_key = gemini_api_key
        self.retrieve_result = retrieve_result
        self.polling_interval = polling_interval
        self.results_folder = results_folder
        self.job_name = job_name

    def _get_async_hook(self) -> GenAIGeminiAPIAsyncHook:
        return GenAIGeminiAPIAsyncHook(gemini_api_key=self.gemini_api_key)

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize class arguments and classpath."""
        return (
            "airflow.providers.google.cloud.triggers.gen_ai.GenAIGeminiCreateEmbeddingsBatchJobTrigger",
            {
                "project_id": self.project_id,
                "location": self.location,
                "gcp_conn_id": self.gcp_conn_id,
                "impersonation_chain": self.impersonation_chain,
                "model": self.model,
                "input_source": self.input_source,
                "create_embeddings_config": self.create_embeddings_config,
                "gemini_api_key": self.gemini_api_key,
                "retrieve_result": self.retrieve_result,
                "polling_interval": self.polling_interval,
                "results_folder": self.results_folder,
                "job_name": self.job_name,
            },
        )

    async def run(self):
        """
        Loop until the job reaches  successful final or error state.

        Yields a TriggerEvent with success status, if the job reaches successful state.

        Yields a TriggerEvent with error status, if the client returns an unexpected terminal
        job status or any exception is raised while looping.

        In any other case the Trigger will wait for a specified amount of time
        stored in self.polling_interval variable.
        """
        try:
            hook = self._get_async_hook()
            job_name = self.job_name
            if job_name is None:
                job = await hook.create_embeddings_batch_job(
                    model=self.model,
                    source=self.input_source,
                    create_embeddings_config=self.create_embeddings_config,
                )
                job_name = job.name
            while True:
                job = await hook.get_batch_job(job_name=job_name)
                if job.state.name == BatchJobStatus.SUCCEEDED.value:
                    self.log.info("Job execution completed")
                    yield TriggerEvent(
                        {
                            "status": "success",
                            "message": "Job completed",
                            "job": job.model_dump(),
                        }
                    )
                    return
                if job.state.name in [
                    BatchJobStatus.FAILED.value,
                    BatchJobStatus.EXPIRED.value,
                    BatchJobStatus.CANCELLED.value,
                ]:
                    self.log.error("Job execution was not completed!")
                    yield TriggerEvent(
                        {"status": "error", "message": f"Job {job.name} execution was not completed!"}
                    )
                    return
                self.log.info(
                    "Waiting for job execution, polling interval: %s seconds, current state: %s",
                    self.polling_interval,
                    job.state.name,
                )
                await asyncio.sleep(self.polling_interval)

        except Exception as e:
            self.log.exception("Exception occurred while checking for job completion.")
            yield TriggerEvent({"status": "error", "message": str(e)})

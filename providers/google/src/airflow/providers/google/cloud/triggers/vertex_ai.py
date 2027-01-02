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
from collections.abc import AsyncIterator, Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any

from google.cloud.aiplatform_v1 import (
    BatchPredictionJob,
    HyperparameterTuningJob,
    JobState,
    PipelineState,
    types,
)

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.google.cloud.hooks.vertex_ai.agent_engine import AgentEngineAsyncHook, serialize_value
from airflow.providers.google.cloud.hooks.vertex_ai.batch_prediction_job import BatchPredictionJobAsyncHook
from airflow.providers.google.cloud.hooks.vertex_ai.custom_job import CustomJobAsyncHook
from airflow.providers.google.cloud.hooks.vertex_ai.hyperparameter_tuning_job import (
    HyperparameterTuningJobAsyncHook,
)
from airflow.providers.google.cloud.hooks.vertex_ai.notebook_service import NotebookServiceAsyncHook
from airflow.providers.google.cloud.hooks.vertex_ai.pipeline_job import PipelineJobAsyncHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from proto import Message
    from vertexai._genai import types as vertexai_types


class BaseVertexAIJobTrigger(BaseTrigger):
    """
    Base class for Vertex AI job triggers.

    This trigger polls the Vertex AI job and checks its status.

    In order to use it properly, you must:
    - implement the following methods `_wait_job()`.
    - override required `job_type_verbose_name` attribute to provide meaningful message describing your
    job type.
    - override required `job_serializer_class` attribute to provide proto.Message class that will be used
    to serialize your job with `to_dict()` class method.
    """

    job_type_verbose_name: str = "Vertex AI Job"
    job_serializer_class: Message = None

    statuses_success = {
        JobState.JOB_STATE_PAUSED,
        JobState.JOB_STATE_SUCCEEDED,
    }

    def __init__(
        self,
        conn_id: str,
        project_id: str,
        location: str,
        job_id: str,
        poll_interval: int,
        impersonation_chain: str | Sequence[str] | None = None,
    ):
        super().__init__()
        self.conn_id = conn_id
        self.project_id = project_id
        self.location = location
        self.job_id = job_id
        self.poll_interval = poll_interval
        self.impersonation_chain = impersonation_chain
        self.trigger_class_path = (
            f"airflow.providers.google.cloud.triggers.vertex_ai.{self.__class__.__name__}"
        )

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            self.trigger_class_path,
            {
                "conn_id": self.conn_id,
                "project_id": self.project_id,
                "location": self.location,
                "job_id": self.job_id,
                "poll_interval": self.poll_interval,
                "impersonation_chain": self.impersonation_chain,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            job = await self._wait_job()
        except AirflowException as ex:
            yield TriggerEvent(
                {
                    "status": "error",
                    "message": str(ex),
                }
            )
            return

        status = "success" if job.state in self.statuses_success else "error"
        message = f"{self.job_type_verbose_name} {job.name} completed with status {job.state.name}"
        yield TriggerEvent(
            {
                "status": status,
                "message": message,
                "job": self._serialize_job(job),
            }
        )

    async def _wait_job(self) -> Any:
        """Awaits a Vertex AI job instance for a status examination."""
        raise NotImplementedError

    def _serialize_job(self, job: Any) -> Any:
        return self.job_serializer_class.to_dict(job)


class AgentEngineQueryJobTrigger(BaseTrigger):
    """Trigger that waits until a Vertex AI Agent Engine query job completes."""

    def __init__(
        self,
        project_id: str,
        location: str,
        operation_id: str,
        config: vertexai_types.CheckQueryJobAgentEngineConfigOrDict | None = None,
        gcp_conn_id: str = "google_cloud_default",
        impersonation_chain: str | Sequence[str] | None = None,
        poll_interval: float = 30,
        timeout: float | None = None,
    ):
        super().__init__()
        self.project_id = project_id
        self.location = location
        self.operation_id = operation_id
        self.config = config
        self.gcp_conn_id = gcp_conn_id
        self.impersonation_chain = impersonation_chain
        self.poll_interval = poll_interval
        self.timeout = timeout

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.google.cloud.triggers.vertex_ai.AgentEngineQueryJobTrigger",
            {
                "project_id": self.project_id,
                "location": self.location,
                "operation_id": self.operation_id,
                "config": serialize_value(self.config),
                "gcp_conn_id": self.gcp_conn_id,
                "impersonation_chain": self.impersonation_chain,
                "poll_interval": self.poll_interval,
                "timeout": self.timeout,
            },
        )

    @cached_property
    def async_hook(self) -> AgentEngineAsyncHook:
        return AgentEngineAsyncHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        start_time = time.monotonic()
        try:
            while True:
                query_job = await self.async_hook.check_query_agent_engine_job(
                    project_id=self.project_id,
                    location=self.location,
                    operation_id=self.operation_id,
                    config=self.config,
                )
                status = getattr(query_job, "status", None)
                serialized_query_job = serialize_value(query_job)
                if status == "SUCCESS":
                    yield TriggerEvent(
                        {
                            "status": "success",
                            "message": "Agent Engine query job completed",
                            "query_job": serialized_query_job,
                        }
                    )
                    return
                if status == "FAILED":
                    yield TriggerEvent(
                        {
                            "status": "error",
                            "message": f"Agent Engine query job {self.operation_id} failed.",
                            "query_job": serialized_query_job,
                        }
                    )
                    return
                if status not in (None, "RUNNING"):
                    yield TriggerEvent(
                        {
                            "status": "error",
                            "message": (
                                f"Agent Engine query job {self.operation_id} completed with "
                                f"unexpected status {status}."
                            ),
                            "query_job": serialized_query_job,
                        }
                    )
                    return

                if self.timeout is not None and time.monotonic() - start_time >= self.timeout:
                    yield TriggerEvent(
                        {
                            "status": "timeout",
                            "message": f"Timed out waiting for Agent Engine query job {self.operation_id}",
                            "query_job": serialized_query_job,
                        }
                    )
                    return

                self.log.info("Waiting for Agent Engine query job %s to complete.", self.operation_id)
                await asyncio.sleep(self.poll_interval)
        except Exception as err:
            self.log.exception("Exception occurred while waiting for Agent Engine query job.")
            yield TriggerEvent(
                {
                    "status": "error",
                    "message": f"Failed while polling Agent Engine query job: {err}",
                    "query_job": {"operation_id": self.operation_id},
                }
            )


class CreateHyperparameterTuningJobTrigger(BaseVertexAIJobTrigger):
    """CreateHyperparameterTuningJobTrigger run on the trigger worker to perform create operation."""

    job_type_verbose_name = "Hyperparameter Tuning Job"
    job_serializer_class = HyperparameterTuningJob

    @cached_property
    def async_hook(self) -> HyperparameterTuningJobAsyncHook:
        return HyperparameterTuningJobAsyncHook(
            gcp_conn_id=self.conn_id, impersonation_chain=self.impersonation_chain
        )

    async def _wait_job(self) -> types.HyperparameterTuningJob:
        job: types.HyperparameterTuningJob = await self.async_hook.wait_hyperparameter_tuning_job(
            project_id=self.project_id,
            location=self.location,
            job_id=self.job_id,
            poll_interval=self.poll_interval,
        )
        return job


class CreateBatchPredictionJobTrigger(BaseVertexAIJobTrigger):
    """CreateBatchPredictionJobTrigger run on the trigger worker to perform create operation."""

    job_type_verbose_name = "Batch Prediction Job"
    job_serializer_class = BatchPredictionJob

    @cached_property
    def async_hook(self) -> BatchPredictionJobAsyncHook:
        return BatchPredictionJobAsyncHook(
            gcp_conn_id=self.conn_id, impersonation_chain=self.impersonation_chain
        )

    async def _wait_job(self) -> types.BatchPredictionJob:
        job: types.BatchPredictionJob = await self.async_hook.wait_batch_prediction_job(
            project_id=self.project_id,
            location=self.location,
            job_id=self.job_id,
            poll_interval=self.poll_interval,
        )
        return job


class RunPipelineJobTrigger(BaseVertexAIJobTrigger):
    """Make async calls to Vertex AI to check the state of a Pipeline Job."""

    job_type_verbose_name = "Pipeline Job"
    job_serializer_class = types.PipelineJob
    statuses_success = {
        PipelineState.PIPELINE_STATE_PAUSED,
        PipelineState.PIPELINE_STATE_SUCCEEDED,
    }

    @cached_property
    def async_hook(self) -> PipelineJobAsyncHook:
        return PipelineJobAsyncHook(gcp_conn_id=self.conn_id, impersonation_chain=self.impersonation_chain)

    async def _wait_job(self) -> types.PipelineJob:
        job: types.PipelineJob = await self.async_hook.wait_for_pipeline_job(
            project_id=self.project_id,
            location=self.location,
            job_id=self.job_id,
            poll_interval=self.poll_interval,
        )
        return job


class _TrainingPipelineTrigger(BaseVertexAIJobTrigger):
    """
    Base class for triggers that wait for a Vertex AI training pipeline.

    :param cancel_on_kill: If True (default), cancel the training pipeline when the user acts on the
        deferred task (mark-failed, clear or mark-succeeded).
    """

    def __init__(
        self,
        conn_id: str,
        project_id: str,
        location: str,
        job_id: str,
        poll_interval: int,
        impersonation_chain: str | Sequence[str] | None = None,
        cancel_on_kill: bool = True,
    ):
        super().__init__(
            conn_id=conn_id,
            project_id=project_id,
            location=location,
            job_id=job_id,
            poll_interval=poll_interval,
            impersonation_chain=impersonation_chain,
        )
        self.cancel_on_kill = cancel_on_kill

    def serialize(self) -> tuple[str, dict[str, Any]]:
        classpath, kwargs = super().serialize()
        return classpath, {**kwargs, "cancel_on_kill": self.cancel_on_kill}

    @cached_property
    def async_hook(self) -> CustomJobAsyncHook:
        return CustomJobAsyncHook(
            gcp_conn_id=self.conn_id,
            impersonation_chain=self.impersonation_chain,
        )

    async def on_kill(self) -> None:
        """Cancel the training pipeline when the user acts on the deferred task."""
        if not self.cancel_on_kill or not self.job_id:
            return
        self.log.info(
            "Cancelling %s. Project ID: %s, Location: %s, Pipeline ID: %s",
            self.job_type_verbose_name,
            self.project_id,
            self.location,
            self.job_id,
        )
        try:
            await self.async_hook.cancel_training_pipeline(
                project_id=self.project_id,
                location=self.location,
                pipeline_id=self.job_id,
            )
            self.log.info("Cancellation requested for training pipeline %s.", self.job_id)
        except Exception:
            self.log.exception(
                "Failed to cancel training pipeline %s. The pipeline may still be running.",
                self.job_id,
            )


class CustomTrainingJobTrigger(_TrainingPipelineTrigger):
    """
    Make async calls to Vertex AI to check the state of a running custom training job.

    Return the job when it enters a completed state.
    """

    job_type_verbose_name = "Custom Training Job"
    job_serializer_class = types.TrainingPipeline
    statuses_success = {
        PipelineState.PIPELINE_STATE_PAUSED,
        PipelineState.PIPELINE_STATE_SUCCEEDED,
    }

    async def _wait_job(self) -> types.TrainingPipeline:
        pipeline: types.TrainingPipeline = await self.async_hook.wait_for_training_pipeline(
            project_id=self.project_id,
            location=self.location,
            pipeline_id=self.job_id,
            poll_interval=self.poll_interval,
        )
        return pipeline


class CustomContainerTrainingJobTrigger(_TrainingPipelineTrigger):
    """
    Make async calls to Vertex AI to check the state of a running custom container training job.

    Return the job when it enters a completed state.
    """

    job_type_verbose_name = "Custom Container Training Job"
    job_serializer_class = types.TrainingPipeline
    statuses_success = {
        PipelineState.PIPELINE_STATE_PAUSED,
        PipelineState.PIPELINE_STATE_SUCCEEDED,
    }

    async def _wait_job(self) -> types.TrainingPipeline:
        pipeline: types.TrainingPipeline = await self.async_hook.wait_for_training_pipeline(
            project_id=self.project_id,
            location=self.location,
            pipeline_id=self.job_id,
            poll_interval=self.poll_interval,
        )
        return pipeline


class CustomPythonPackageTrainingJobTrigger(_TrainingPipelineTrigger):
    """
    Make async calls to Vertex AI to check the state of a running custom python package training job.

    Return the job when it enters a completed state.
    """

    job_type_verbose_name = "Custom Python Package Training Job"
    job_serializer_class = types.TrainingPipeline
    statuses_success = {
        PipelineState.PIPELINE_STATE_PAUSED,
        PipelineState.PIPELINE_STATE_SUCCEEDED,
    }

    async def _wait_job(self) -> types.TrainingPipeline:
        pipeline: types.TrainingPipeline = await self.async_hook.wait_for_training_pipeline(
            project_id=self.project_id,
            location=self.location,
            pipeline_id=self.job_id,
            poll_interval=self.poll_interval,
        )
        return pipeline


class CustomJobTrigger(BaseTrigger):
    """
    Trigger that waits until a Vertex AI Custom job completes.

    :param cancel_on_kill: If True (default), cancel the Custom job when the user acts on the
        deferred task (mark-failed, clear or mark-succeeded).
    """

    def __init__(
        self,
        project_id: str,
        location: str,
        custom_job_id: str,
        gcp_conn_id: str = "google_cloud_default",
        impersonation_chain: str | Sequence[str] | None = None,
        poll_interval: int = 10,
        cancel_on_kill: bool = True,
    ):
        super().__init__()
        self.project_id = project_id
        self.location = location
        self.custom_job_id = custom_job_id
        self.gcp_conn_id = gcp_conn_id
        self.impersonation_chain = impersonation_chain
        self.poll_interval = poll_interval
        self.cancel_on_kill = cancel_on_kill

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.google.cloud.triggers.vertex_ai.CustomJobTrigger",
            {
                "project_id": self.project_id,
                "location": self.location,
                "custom_job_id": self.custom_job_id,
                "gcp_conn_id": self.gcp_conn_id,
                "impersonation_chain": self.impersonation_chain,
                "poll_interval": self.poll_interval,
                "cancel_on_kill": self.cancel_on_kill,
            },
        )

    async def on_kill(self) -> None:
        """Cancel the Custom job when the user acts on the deferred task."""
        if not self.cancel_on_kill or not self.custom_job_id:
            return
        self.log.info(
            "Cancelling Custom job. Project ID: %s, Location: %s, Job ID: %s",
            self.project_id,
            self.location,
            self.custom_job_id,
        )
        try:
            await self.async_hook.cancel_custom_job(
                project_id=self.project_id,
                location=self.location,
                job_id=self.custom_job_id,
            )
            self.log.info("Cancellation requested for Custom job %s.", self.custom_job_id)
        except Exception:
            self.log.exception(
                "Failed to cancel Custom job %s. The job may still be running.",
                self.custom_job_id,
            )

    @cached_property
    def async_hook(self) -> CustomJobAsyncHook:
        return CustomJobAsyncHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            custom_job = await self.async_hook.wait_for_custom_job(
                project_id=self.project_id,
                location=self.location,
                job_id=self.custom_job_id,
                poll_interval=self.poll_interval,
            )
        except (AirflowException, RuntimeError) as ex:
            yield TriggerEvent(
                {
                    "status": "error",
                    "message": str(ex),
                }
            )
            return

        message = f"Custom Job {custom_job.name} completed with status {custom_job.state.name}"
        yield TriggerEvent(
            {
                "status": "success",
                "message": message,
                "custom_job": types.custom_job.CustomJob.to_dict(custom_job),
            }
        )


class CreateNotebookExecutionJobTrigger(BaseTrigger):
    """Monitor a Colab Enterprise notebook execution by its full resource name."""

    def __init__(
        self,
        *,
        name: str,
        region: str,
        gcp_conn_id: str,
        poll_interval: int,
        impersonation_chain: str | Sequence[str] | None,
    ) -> None:
        super().__init__()
        self.name = name
        self.region = region
        self.gcp_conn_id = gcp_conn_id
        self.poll_interval = poll_interval
        self.impersonation_chain = impersonation_chain

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.google.cloud.triggers.vertex_ai.CreateNotebookExecutionJobTrigger",
            {
                "name": self.name,
                "region": self.region,
                "gcp_conn_id": self.gcp_conn_id,
                "poll_interval": self.poll_interval,
                "impersonation_chain": self.impersonation_chain,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = NotebookServiceAsyncHook(
            gcp_conn_id=self.gcp_conn_id, impersonation_chain=self.impersonation_chain
        )
        try:
            await hook.wait_for_notebook_execution_job(
                name=self.name, region=self.region, poll_interval=self.poll_interval
            )
        except Exception as exc:
            message = str(exc)
            if self.name not in message:
                message = f"Failed to monitor notebook execution {self.name}: {exc}"
            yield TriggerEvent({"status": "error", "name": self.name, "message": message})
            return
        yield TriggerEvent({"status": "success", "name": self.name, "message": None})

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
from collections.abc import AsyncIterator, Sequence
from enum import Enum
from typing import Any, Literal

from google.api_core.exceptions import (
    Aborted,
    DeadlineExceeded,
    GatewayTimeout,
    GoogleAPICallError,
    InternalServerError,
    ResourceExhausted,
    ServiceUnavailable,
)
from google.cloud.run_v2 import Execution

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.google.cloud.hooks.cloud_run import CloudRunAsyncHook, CloudRunHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

DEFAULT_BATCH_LOCATION = "us-central1"

# gRPC errors that indicate a transient failure of the Cloud Run API rather
# than a terminal state of the underlying job. Re-polling is the right move:
# any of these surfacing from get_operation while the Cloud Run execution is
# still progressing would otherwise crash the trigger and have Airflow's
# task-level retry re-submit the whole job. Anything outside this tuple
# (NotFound, PermissionDenied, auth failures, ...) still propagates.
_RETRYABLE_GRPC_EXCEPTIONS = (
    ServiceUnavailable,  # 503 / UNAVAILABLE
    InternalServerError,  # 500 / INTERNAL
    DeadlineExceeded,  # 504 / DEADLINE_EXCEEDED
    GatewayTimeout,  # 504 / gateway timeout
    ResourceExhausted,  # 429 / RESOURCE_EXHAUSTED
    Aborted,  # ABORTED — usually retryable concurrency conflict
)


class RunJobStatus(Enum):
    """Enum to represent the status of a job run."""

    SUCCESS = "Success"
    FAIL = "Fail"
    TIMEOUT = "Timeout"


class CloudRunJobFinishedTrigger(BaseTrigger):
    """
    Cloud Run trigger to check if templated job has been finished.

    :param operation_name: Required. Name of the operation.
    :param job_name: Required. Name of the job.
    :param project_id: Required. the Google Cloud project ID in which the job was started.
    :param location: Optional. the location where job is executed.
        If set to None then the value of DEFAULT_BATCH_LOCATION will be used.
    :param use_regional_endpoint: If set to True, regional endpoint will be used while creating Client.
        If not provided, the default one is global endpoint.
    :param gcp_conn_id: The connection ID to use connecting to Google Cloud.
    :param impersonation_chain: Optional. Service account to impersonate using short-term
        credentials, or chained list of accounts required to get the access_token of the last account
        in the list, which will be impersonated in the request.
        If set as a string, the account must grant the originating account
        the Service Account Token Creator IAM role.
        If set as a sequence, the identities from the list must grant
        Service Account Token Creator IAM role to the directly preceding identity, with first
        account from the list granting this role to the originating account (templated).
    :param poll_sleep: Polling period in seconds to check for the status.
    :timeout: The time to wait before failing the operation.
    :param transport: Optional. The transport to use for API requests. Can be 'rest' or 'grpc'.
        Defaults to 'grpc'. Use 'rest' if gRPC is not available or fails in your environment
        (e.g., Docker containers with certain network configurations).
    :param cancel_on_kill: If True (default), cancel the job execution when the user acts on the
        deferred task (mark failed, clear or mark success).
    :param execution_name: Optional. Full resource name of the job execution to cancel on kill.
        If not set, it is read from the operation.
    """

    def __init__(
        self,
        operation_name: str,
        job_name: str,
        project_id: str | None,
        location: str = DEFAULT_BATCH_LOCATION,
        use_regional_endpoint: bool = False,
        gcp_conn_id: str = "google_cloud_default",
        impersonation_chain: str | Sequence[str] | None = None,
        polling_period_seconds: float = 10,
        timeout: float | None = None,
        transport: Literal["rest", "grpc"] | None = None,
        cancel_on_kill: bool = True,
        execution_name: str | None = None,
    ):
        super().__init__()
        self.project_id = project_id
        self.job_name = job_name
        self.operation_name = operation_name
        self.location = location
        self.gcp_conn_id = gcp_conn_id
        self.polling_period_seconds = polling_period_seconds
        self.timeout = timeout
        self.impersonation_chain = impersonation_chain
        self.use_regional_endpoint = use_regional_endpoint
        self.transport = transport
        self.cancel_on_kill = cancel_on_kill
        self.execution_name = execution_name

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize class arguments and classpath."""
        return (
            "airflow.providers.google.cloud.triggers.cloud_run.CloudRunJobFinishedTrigger",
            {
                "project_id": self.project_id,
                "operation_name": self.operation_name,
                "job_name": self.job_name,
                "location": self.location,
                "gcp_conn_id": self.gcp_conn_id,
                "polling_period_seconds": self.polling_period_seconds,
                "timeout": self.timeout,
                "impersonation_chain": self.impersonation_chain,
                "use_regional_endpoint": self.use_regional_endpoint,
                "transport": self.transport,
                "cancel_on_kill": self.cancel_on_kill,
                "execution_name": self.execution_name,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        timeout = self.timeout
        self.hook = self._get_async_hook()
        while timeout is None or timeout > 0:
            try:
                operation = await self.hook.get_operation(
                    operation_name=self.operation_name,
                    location=self.location,
                    use_regional_endpoint=self.use_regional_endpoint,
                )
            except _RETRYABLE_GRPC_EXCEPTIONS as e:
                self.log.warning(
                    "Transient error from Cloud Run get_operation (%s). Retrying... (%s)",
                    type(e).__name__,
                    e,
                )

                if timeout is not None:
                    timeout -= self.polling_period_seconds

                if timeout is None or timeout > 0:
                    await asyncio.sleep(self.polling_period_seconds)

                continue

            if operation.done:
                # An operation can only have one of those two combinations: if it is failed, then
                # the error field will be populated, else, then the response field will be.
                # In both cases the metadata Any may still carry the Execution proto, which holds
                # the short execution name needed for fetching container logs from Cloud Logging.
                execution_name = self._extract_execution_name(operation)
                if operation.error.SerializeToString():
                    yield TriggerEvent(
                        {
                            "status": RunJobStatus.FAIL.value,
                            "operation_error_code": operation.error.code,
                            "operation_error_message": operation.error.message,
                            "job_name": self.job_name,
                            "execution_name": execution_name,
                        }
                    )
                    return

                # The LRO can complete without populating ``operation.error`` even when the
                # underlying Cloud Run Execution did not succeed — for example when the job is
                # cancelled from the Google Cloud UI or API, every remaining task ends up in
                # ``cancelled_count`` rather than ``failed_count``. Mirror the sync path's
                # ``_fail_if_execution_failed`` check on the Execution payload so deferrable mode
                # surfaces the same failure semantics.
                execution = Execution.deserialize(operation.response.value)
                if execution.succeeded_count + execution.failed_count != execution.task_count:
                    yield TriggerEvent(
                        {
                            "status": RunJobStatus.FAIL.value,
                            "operation_error_code": None,
                            "operation_error_message": (
                                f"Cloud Run Job did not finish all tasks: task_count="
                                f"{execution.task_count}, succeeded_count="
                                f"{execution.succeeded_count}, failed_count="
                                f"{execution.failed_count}, cancelled_count="
                                f"{execution.cancelled_count}."
                            ),
                            "job_name": self.job_name,
                            "execution_name": execution_name,
                        }
                    )
                    return
                if execution.failed_count > 0:
                    yield TriggerEvent(
                        {
                            "status": RunJobStatus.FAIL.value,
                            "operation_error_code": None,
                            "operation_error_message": (
                                f"Some Cloud Run Job tasks failed: failed_count="
                                f"{execution.failed_count} of task_count={execution.task_count}."
                            ),
                            "job_name": self.job_name,
                            "execution_name": execution_name,
                        }
                    )
                    return
                yield TriggerEvent(
                    {
                        "status": RunJobStatus.SUCCESS.value,
                        "job_name": self.job_name,
                        "execution_name": execution_name,
                    }
                )
                return
            elif operation.error.message:
                raise AirflowException(f"Cloud Run Job error: {operation.error.message}")

            if timeout is not None:
                timeout -= self.polling_period_seconds

            if timeout is None or timeout > 0:
                await asyncio.sleep(self.polling_period_seconds)

        yield TriggerEvent(
            {
                "status": RunJobStatus.TIMEOUT.value,
                "job_name": self.job_name,
            }
        )

    async def on_kill(self) -> None:
        """Cancel the job execution when the user acts on the deferred task."""
        if not self.cancel_on_kill:
            return
        try:
            execution_name = self.execution_name or await self._get_running_execution_name()
            if not execution_name:
                return
            self.log.info("Cancelling Cloud Run job execution %s.", execution_name)
            # Building the sync hook loads the connection and credentials; keep that off the event loop.
            await asyncio.to_thread(self._cancel_execution, execution_name)
        except GoogleAPICallError:
            self.log.exception("Failed to cancel the Cloud Run job execution. It may still be running.")

    async def _get_running_execution_name(self) -> str | None:
        """Return the operation's full execution name; ``None`` if it is done or names no execution."""
        operation = await self._get_async_hook().get_operation(
            operation_name=self.operation_name,
            location=self.location,
            use_regional_endpoint=self.use_regional_endpoint,
        )
        if operation.done:
            return None
        execution_pb = Execution.pb(Execution())
        if operation.metadata.Unpack(execution_pb) and execution_pb.name:
            return execution_pb.name
        return None

    def _cancel_execution(self, execution_name: str) -> None:
        CloudRunHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
            transport=self.transport,
        ).cancel_execution(
            execution_name=execution_name,
            region=self.location,
            use_regional_endpoint=self.use_regional_endpoint,
        )

    def _get_async_hook(self) -> CloudRunAsyncHook:
        return CloudRunAsyncHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
            transport=self.transport,
        )

    @staticmethod
    def _extract_execution_name(operation: Any) -> str | None:
        """Return the short execution name from a Cloud Run job LRO operation, or ``None``."""
        execution_pb = Execution.pb(Execution())
        if operation.metadata.Unpack(execution_pb) and execution_pb.name:
            return execution_pb.name.rsplit("/", 1)[-1]
        return None

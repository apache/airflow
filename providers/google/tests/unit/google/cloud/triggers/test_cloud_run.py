#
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
from google.api_core.exceptions import (
    Aborted,
    DeadlineExceeded,
    GatewayTimeout,
    InternalServerError,
    PermissionDenied,
    ResourceExhausted,
    ServiceUnavailable,
)
from google.auth.exceptions import RefreshError
from google.cloud.run_v2 import Execution
from google.longrunning import operations_pb2
from google.protobuf.any_pb2 import Any
from google.rpc.status_pb2 import Status

from airflow.providers.google.cloud.hooks.cloud_run import CloudRunAsyncHook
from airflow.providers.google.cloud.triggers.cloud_run import (
    CANCEL_EXECUTION_TIMEOUT_SECONDS,
    CloudRunJobFinishedTrigger,
    RunJobStatus,
)
from airflow.triggers.base import TriggerEvent


def _packed_execution_response(task_count, succeeded_count, failed_count, cancelled_count=0):
    """Build a ``google.protobuf.Any`` packed with an ``Execution`` proto for trigger tests."""
    execution = Execution()
    execution.task_count = task_count
    execution.succeeded_count = succeeded_count
    execution.failed_count = failed_count
    execution.cancelled_count = cancelled_count
    response = Any()
    response.Pack(Execution.pb(execution))
    return response


def _operation_with_execution(done, execution_name):
    """Build an ``Operation`` proto with an ``Execution`` named ``execution_name`` packed in its metadata."""
    metadata = Any()
    metadata.Pack(Execution.pb(Execution(name=execution_name)))
    return operations_pb2.Operation(done=done, metadata=metadata)


OPERATION_NAME = "operation"
JOB_NAME = "jobName"
ERROR_CODE = 13
ERROR_MESSAGE = "Some message"
PROJECT_ID = "projectId"
LOCATION = "us-central1"
GCP_CONNECTION_ID = "gcp_connection_id"
POLL_SLEEP = 0.01
TIMEOUT = 0.02
IMPERSONATION_CHAIN = "impersonation_chain"
USE_REGIONAL_ENDPOINT = True
EXECUTION_NAME = "jobname-abc12"
EXECUTION_FULL_NAME = (
    f"projects/{PROJECT_ID}/locations/{LOCATION}/jobs/{JOB_NAME}/executions/{EXECUTION_NAME}"
)


@pytest.fixture
def trigger():
    return CloudRunJobFinishedTrigger(
        operation_name=OPERATION_NAME,
        job_name=JOB_NAME,
        project_id=PROJECT_ID,
        location=LOCATION,
        use_regional_endpoint=USE_REGIONAL_ENDPOINT,
        gcp_conn_id=GCP_CONNECTION_ID,
        polling_period_seconds=POLL_SLEEP,
        timeout=TIMEOUT,
        impersonation_chain=IMPERSONATION_CHAIN,
        transport=None,
    )


class TestCloudBatchJobFinishedTrigger:
    def test_serialization(self, trigger):
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.google.cloud.triggers.cloud_run.CloudRunJobFinishedTrigger"
        assert kwargs == {
            "project_id": PROJECT_ID,
            "operation_name": OPERATION_NAME,
            "job_name": JOB_NAME,
            "location": LOCATION,
            "gcp_conn_id": GCP_CONNECTION_ID,
            "polling_period_seconds": POLL_SLEEP,
            "timeout": TIMEOUT,
            "use_regional_endpoint": USE_REGIONAL_ENDPOINT,
            "impersonation_chain": IMPERSONATION_CHAIN,
            "transport": None,
            "cancel_on_kill": True,
            "execution_name": None,
        }

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook", autospec=True)
    async def test_on_kill_cancels_the_execution(self, mock_async_hook, trigger: CloudRunJobFinishedTrigger):
        trigger.execution_name = EXECUTION_FULL_NAME

        await trigger.on_kill()

        mock_async_hook.assert_called_once_with(
            gcp_conn_id=GCP_CONNECTION_ID, impersonation_chain=IMPERSONATION_CHAIN, transport=None
        )
        mock_async_hook.return_value.get_operation.assert_not_awaited()
        mock_async_hook.return_value.cancel_execution.assert_awaited_once_with(
            execution_name=EXECUTION_FULL_NAME,
            region=LOCATION,
            use_regional_endpoint=USE_REGIONAL_ENDPOINT,
            timeout=CANCEL_EXECUTION_TIMEOUT_SECONDS,
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook", autospec=True)
    async def test_on_kill_uses_the_hook_of_run(self, mock_async_hook, trigger: CloudRunJobFinishedTrigger):
        trigger.execution_name = EXECUTION_FULL_NAME
        run_hook = mock.create_autospec(CloudRunAsyncHook, instance=True)
        trigger.hook = run_hook

        await trigger.on_kill()

        mock_async_hook.assert_not_called()
        run_hook.cancel_execution.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook", autospec=True)
    async def test_on_kill_reads_the_execution_name_from_the_operation(
        self, mock_async_hook, trigger: CloudRunJobFinishedTrigger
    ):
        mock_async_hook.return_value.get_operation.return_value = _operation_with_execution(
            done=False, execution_name=EXECUTION_FULL_NAME
        )

        await trigger.on_kill()

        mock_async_hook.return_value.cancel_execution.assert_awaited_once_with(
            execution_name=EXECUTION_FULL_NAME,
            region=LOCATION,
            use_regional_endpoint=USE_REGIONAL_ENDPOINT,
            timeout=CANCEL_EXECUTION_TIMEOUT_SECONDS,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("cancel_on_kill", "operation"),
        [
            pytest.param(
                False, _operation_with_execution(False, EXECUTION_FULL_NAME), id="cancel-on-kill-disabled"
            ),
            pytest.param(True, _operation_with_execution(True, EXECUTION_FULL_NAME), id="operation-done"),
            pytest.param(True, _operation_with_execution(False, ""), id="no-execution-name"),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook", autospec=True)
    async def test_on_kill_does_not_cancel(
        self, mock_async_hook, cancel_on_kill, operation, trigger: CloudRunJobFinishedTrigger
    ):
        trigger.cancel_on_kill = cancel_on_kill
        mock_async_hook.return_value.get_operation.return_value = operation

        await trigger.on_kill()

        mock_async_hook.return_value.cancel_execution.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(PermissionDenied("Permission denied."), id="api-error"),
            pytest.param(RefreshError("Token refresh failed."), id="auth-error"),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook", autospec=True)
    async def test_on_kill_swallows_cancel_errors(
        self, mock_async_hook, error, trigger: CloudRunJobFinishedTrigger
    ):
        trigger.execution_name = EXECUTION_FULL_NAME
        mock_async_hook.return_value.cancel_execution.side_effect = error

        await trigger.on_kill()

        mock_async_hook.return_value.cancel_execution.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_on_operation_completed_yield_successfully(
        self, mock_hook, trigger: CloudRunJobFinishedTrigger
    ):
        """
        Tests the CloudRunJobFinishedTrigger fires once the job execution reaches a successful state.

        The success event must carry the short ``execution_name`` parsed from the operation's
        Execution metadata so that ``execute_complete`` can fetch the container logs from
        Cloud Logging (see issue #36963).
        """

        metadata_any = Any()
        metadata_any.Pack(Execution.pb(Execution(name=EXECUTION_FULL_NAME)))

        async def _mock_operation(operation_name, location, use_regional_endpoint):
            operation = mock.MagicMock()
            operation.done = True
            operation.name = "name"
            operation.error = Any()
            operation.error.ParseFromString(b"")
            operation.response = _packed_execution_response(task_count=3, succeeded_count=3, failed_count=0)
            operation.metadata = metadata_any
            return operation

        mock_hook.return_value.get_operation = _mock_operation
        generator = trigger.run()
        actual = await generator.asend(None)  # type:ignore[attr-defined]
        assert (
            TriggerEvent(
                {
                    "status": RunJobStatus.SUCCESS.value,
                    "job_name": JOB_NAME,
                    "execution_name": EXECUTION_NAME,
                }
            )
            == actual
        )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_yields_fail_when_job_cancelled(
        self, mock_hook, trigger: CloudRunJobFinishedTrigger
    ):
        """
        When the Cloud Run Job is cancelled via the Google Cloud UI/API the LRO completes with
        no ``operation.error`` set but the Execution reports a non-zero ``cancelled_count``. The
        trigger must surface this as a failure to mirror the sync path's semantics — see #57791.
        """

        async def _mock_operation(operation_name, location, use_regional_endpoint):
            operation = mock.MagicMock()
            operation.done = True
            operation.error = Any()
            operation.error.ParseFromString(b"")
            operation.response = _packed_execution_response(
                task_count=3, succeeded_count=1, failed_count=0, cancelled_count=2
            )
            return operation

        mock_hook.return_value.get_operation = _mock_operation
        generator = trigger.run()
        actual = await generator.asend(None)  # type:ignore[attr-defined]
        assert actual.payload["status"] == RunJobStatus.FAIL.value
        assert actual.payload["job_name"] == JOB_NAME
        assert "cancelled_count=2" in actual.payload["operation_error_message"]
        assert "did not finish all tasks" in actual.payload["operation_error_message"]

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_yields_fail_when_some_tasks_failed(
        self, mock_hook, trigger: CloudRunJobFinishedTrigger
    ):
        """
        Regression-guard symmetry with the sync path: when ``failed_count > 0`` and the counts
        sum to ``task_count`` the deferrable trigger must still report failure.
        """

        async def _mock_operation(operation_name, location, use_regional_endpoint):
            operation = mock.MagicMock()
            operation.done = True
            operation.error = Any()
            operation.error.ParseFromString(b"")
            operation.response = _packed_execution_response(task_count=3, succeeded_count=1, failed_count=2)
            return operation

        mock_hook.return_value.get_operation = _mock_operation
        generator = trigger.run()
        actual = await generator.asend(None)  # type:ignore[attr-defined]
        assert actual.payload["status"] == RunJobStatus.FAIL.value
        assert "Some Cloud Run Job tasks failed" in actual.payload["operation_error_message"]

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_on_operation_failed_yield_error(
        self, mock_hook, trigger: CloudRunJobFinishedTrigger
    ):
        """
        Tests the CloudRunJobFinishedTrigger fires a FAIL event when the operation fails.

        The FAIL event must also carry ``execution_name`` (parsed from
        ``operation.metadata`` whenever it is populated) so that
        ``execute_complete`` can still pull container logs from Cloud Logging
        before raising — see issue #36963.
        """

        metadata_any = Any()
        metadata_any.Pack(Execution.pb(Execution(name=EXECUTION_FULL_NAME)))

        async def _mock_operation(operation_name, location, use_regional_endpoint):
            operation = mock.MagicMock()
            operation.done = True
            operation.name = "name"
            operation.error = Status(code=13, message="Some message")
            operation.metadata = metadata_any
            return operation

        mock_hook.return_value.get_operation = _mock_operation
        generator = trigger.run()

        actual = await generator.asend(None)  # type:ignore[attr-defined]
        assert (
            TriggerEvent(
                {
                    "status": RunJobStatus.FAIL.value,
                    "operation_error_code": ERROR_CODE,
                    "operation_error_message": ERROR_MESSAGE,
                    "job_name": JOB_NAME,
                    "execution_name": EXECUTION_NAME,
                }
            )
            == actual
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "transient_exception",
        [
            pytest.param(ServiceUnavailable("Service is currently unavailable."), id="ServiceUnavailable"),
            pytest.param(InternalServerError("Internal server error."), id="InternalServerError"),
            pytest.param(DeadlineExceeded("Deadline exceeded."), id="DeadlineExceeded"),
            pytest.param(GatewayTimeout("Gateway timeout."), id="GatewayTimeout"),
            pytest.param(ResourceExhausted("Quota exceeded."), id="ResourceExhausted"),
            pytest.param(Aborted("Aborted."), id="Aborted"),
        ],
    )
    @mock.patch(
        "airflow.providers.google.cloud.triggers.cloud_run.asyncio.sleep", new_callable=mock.AsyncMock
    )
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_continues_polling_after_retryable_grpc_error(
        self, mock_hook, mock_sleep, transient_exception, trigger: CloudRunJobFinishedTrigger
    ):
        """
        Transient gRPC errors from ``get_operation`` should be absorbed at the polling boundary
        so the triggerer keeps re-polling instead of failing the deferred task (which would
        otherwise cascade into Airflow re-submitting the whole Cloud Run job on task-level
        retry). Covers every error class in the retryable tuple.
        """
        done_operation = mock.MagicMock()
        done_operation.done = True
        done_operation.error = Any()
        done_operation.error.ParseFromString(b"")
        done_operation.response = _packed_execution_response(task_count=1, succeeded_count=1, failed_count=0)

        mock_hook.return_value.get_operation = mock.AsyncMock(
            side_effect=[transient_exception, done_operation]
        )

        generator = trigger.run()
        actual = await generator.asend(None)  # type:ignore[attr-defined]

        assert (
            TriggerEvent(
                {
                    "status": RunJobStatus.SUCCESS.value,
                    "job_name": JOB_NAME,
                    "execution_name": None,
                }
            )
            == actual
        )
        assert mock_hook.return_value.get_operation.await_count == 2
        mock_sleep.assert_awaited_once_with(POLL_SLEEP)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "fatal_exception",
        [
            pytest.param(PermissionDenied("Permission denied."), id="PermissionDenied"),
            pytest.param(RuntimeError("boom"), id="RuntimeError"),
        ],
    )
    @mock.patch(
        "airflow.providers.google.cloud.triggers.cloud_run.asyncio.sleep", new_callable=mock.AsyncMock
    )
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_propagates_unexpected_polling_exception(
        self, mock_hook, mock_sleep, fatal_exception, trigger: CloudRunJobFinishedTrigger
    ):
        """
        Only the retryable gRPC error set should be absorbed. Anything outside that tuple
        (auth failures, permission denied, unexpected runtime errors, ...) must propagate so
        Airflow's task-level retry can take over — and the trigger must NOT have backed off
        before re-raising (otherwise we'd be swallowing the exception class boundary).
        """
        mock_hook.return_value.get_operation = mock.AsyncMock(side_effect=fatal_exception)

        generator = trigger.run()
        with pytest.raises(type(fatal_exception)):
            await generator.asend(None)  # type:ignore[attr-defined]

        mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.google.cloud.triggers.cloud_run.asyncio.sleep", new_callable=mock.AsyncMock
    )
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_yields_timeout_when_retries_exhaust_timeout(
        self, mock_hook, mock_sleep, trigger: CloudRunJobFinishedTrigger
    ):
        """
        Retries during a perpetual transient outage must charge against the trigger's
        timeout budget the same way a normal poll does, so the trigger eventually yields
        TIMEOUT instead of extending the deferral indefinitely.
        """
        mock_hook.return_value.get_operation = mock.AsyncMock(side_effect=ServiceUnavailable("Always 503"))

        generator = trigger.run()
        actual = await generator.asend(None)  # type:ignore[attr-defined]

        assert TriggerEvent({"status": RunJobStatus.TIMEOUT.value, "job_name": JOB_NAME}) == actual

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.google.cloud.triggers.cloud_run.CloudRunAsyncHook")
    async def test_trigger_timeout(self, mock_hook, trigger: CloudRunJobFinishedTrigger):
        """
        Tests the CloudRunJobFinishedTrigger fires once the job execution times out with an error message.
        """

        async def _mock_operation(operation_name, location, use_regional_endpoint):
            operation = mock.MagicMock()
            operation.done = False
            operation.error = mock.MagicMock()
            operation.error.message = None
            operation.error.code = None
            return operation

        mock_hook.return_value.get_operation = _mock_operation

        generator = trigger.run()
        actual = await generator.asend(None)  # type:ignore[attr-defined]

        assert (
            TriggerEvent(
                {
                    "status": RunJobStatus.TIMEOUT.value,
                    "job_name": JOB_NAME,
                }
            )
            == actual
        )

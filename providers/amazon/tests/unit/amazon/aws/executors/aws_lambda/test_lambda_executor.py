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

import datetime as dt
import json
import os
import sys
from unittest import mock
from unittest.mock import ANY
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError
from semver import VersionInfo
from sqlalchemy.orm import Session

from airflow.executors.base_executor import BaseExecutor
from airflow.models.taskinstance import TaskInstance
from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.providers.amazon.aws.executors.aws_lambda import lambda_executor
from airflow.providers.amazon.aws.executors.aws_lambda.lambda_executor import AwsLambdaExecutor
from airflow.providers.amazon.aws.executors.aws_lambda.utils import CONFIG_GROUP_NAME, AllLambdaConfigKeys
from airflow.providers.common.compat.sdk import AirflowException
from airflow.utils.state import TaskInstanceState
from airflow.version import version as airflow_version_str

from tests_common.test_utils.compat import timezone
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)

if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid

if hasattr(BaseExecutor, "release_callback"):
    from airflow.models.callback import CallbackKey

airflow_version = VersionInfo(*map(int, airflow_version_str.split(".")[:3]))

DEFAULT_QUEUE_URL = "queue-url"
DEFAULT_DLQ_URL = "dlq-url"
DEFAULT_FUNCTION_NAME = "function-name"


@pytest.fixture
def set_env_vars():
    overrides: dict[tuple[str, str], str] = {
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.AWS_CONN_ID): "aws_default",
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.REGION_NAME): "us-west-1",
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.FUNCTION_NAME): DEFAULT_FUNCTION_NAME,
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.QUEUE_URL): DEFAULT_QUEUE_URL,
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.DLQ_URL): DEFAULT_DLQ_URL,
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.QUALIFIER): "1",
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.MAX_INVOKE_ATTEMPTS): "3",
        (CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP): "True",
    }
    with conf_vars(overrides):
        yield


@pytest.fixture
def mock_airflow_key():
    def _key():
        key_mock = mock.Mock(spec=TaskInstanceKey)
        # Use a "random" value (memory id of the mock obj) so each key serializes uniquely
        key_mock._asdict.return_value = {"mock_key": id(key_mock)}
        return key_mock

    return _key


def _generate_mock_cmd():
    return ["airflow", "tasks", "run", "dag_id", "task_id", "run_id", "--local"]


# The following two fixtures look different because no existing test
# cares if they have unique values, so the same value is always used.
@pytest.fixture
def mock_cmd():
    return _generate_mock_cmd()


@pytest.fixture
def callback_workload():
    from airflow.executors.workloads import ExecuteCallback
    from airflow.executors.workloads.base import BundleInfo
    from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

    return ExecuteCallback(
        callback=CallbackDTO(
            id=str(uuid4()),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
            data={"path": "test.module.alert_func", "kwargs": {}},
        ),
        dag_rel_path="test.py",
        bundle_info=BundleInfo(name="test_bundle", version="1.0"),
        token="test_token",
        log_path="test.log",
    )


@pytest.fixture
def routed_callback_workload(callback_workload):
    """Create a Dag processor callback workload, as the scheduler routes it."""
    from airflow.executors.workloads.callback import CallbackFetchMethod

    callback = callback_workload.callback.model_copy(
        update={"fetch_method": CallbackFetchMethod.DAG_ATTRIBUTE}
    )
    return callback_workload.model_copy(update={"callback": callback})


@pytest.fixture
def mock_executor(set_env_vars) -> AwsLambdaExecutor:
    """Mock Lambda to a repeatable starting state.."""
    executor = AwsLambdaExecutor()
    executor.IS_BOTO_CONNECTION_HEALTHY = True

    # Replace boto3 clients with mocks.
    lambda_mock = mock.Mock(spec=executor.lambda_client)
    lambda_mock.invoke.return_value = {"StatusCode": 0, "failures": []}
    executor.lambda_client = lambda_mock

    sqs_mock = mock.Mock(spec=executor.sqs_client)
    sqs_mock.receive_message.return_value = {"Messages": []}
    executor.sqs_client = sqs_mock

    return executor


class TestAwsLambdaExecutor:
    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    def test_can_route_callbacks(self, mock_executor):
        assert mock_executor.can_route_callbacks

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("stage", ["queued", "pending", "submitted"])
    def test_revoke_callback_forgets_its_invocation(self, mock_executor, routed_callback_workload, stage):
        from airflow.executors.workloads.base import WorkloadType
        from airflow.models.callback import ExecutorCallback

        key = routed_callback_workload.key
        other_key = TaskInstanceUuid(uuid4())
        mock_executor.running_workloads[str(other_key)] = other_key
        mock_executor.running.add(other_key)
        mock_executor.queue_workload(routed_callback_workload, session=None)
        if stage != "queued":
            mock_executor.trigger_workloads(1)
        if stage == "submitted":
            mock_executor.attempt_workload_runs()
        mock_executor.get_event_buffer()

        mock_executor.revoke_callback(callback=mock.Mock(spec=ExecutorCallback, key=key))

        assert not mock_executor.executor_queues[WorkloadType.EXECUTE_CALLBACK]
        assert not mock_executor.pending_workloads
        assert mock_executor.running_workloads == {str(other_key): other_key}
        assert mock_executor.running == {other_key}
        assert not mock_executor.get_event_buffer()
        if stage == "submitted":
            late_result = {"task_key": f"callback:{key}", "return_code": 1}
            mock_executor.sqs_client.receive_message.side_effect = [
                {"Messages": [{"ReceiptHandle": "late-result", "Body": json.dumps(late_result)}]},
                {},
            ]

            mock_executor.sync_running_workloads()

            assert not mock_executor.get_event_buffer()
            mock_executor.sqs_client.delete_message.assert_called_once_with(
                QueueUrl=DEFAULT_QUEUE_URL, ReceiptHandle="late-result"
            )

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    @pytest.mark.parametrize("routed", [True, False], ids=["routed", "import-path"])
    def test_only_a_routed_callback_is_not_invoked_again_after_an_invoke_failure(
        self, mock_executor, callback_workload, routed_callback_workload, routed
    ):
        from airflow.executors.workloads.callback import CallbackLaunchUnconfirmed
        from airflow.utils.state import CallbackState

        workload = routed_callback_workload if routed else callback_workload
        mock_executor.lambda_client.invoke.side_effect = RuntimeError("invoke failure")
        mock_executor.queue_workload(workload, session=None)
        mock_executor.trigger_workloads(1)

        mock_executor.attempt_workload_runs()

        key = workload.key
        events = mock_executor.get_event_buffer()
        assert key in mock_executor.running
        if routed:
            state, info = events[key]
            assert state == CallbackState.FAILED
            assert isinstance(info, CallbackLaunchUnconfirmed)
            assert str(info) == "invoke failure"
            assert not mock_executor.pending_workloads

            # The scheduler releases the slot once it has replaced the callback.
            mock_executor.release_callback(key)

            assert key not in mock_executor.running
            assert not mock_executor._routed_callback_keys
        else:
            assert key not in events
            assert [task.key for task in mock_executor.pending_workloads] == [key]

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires routed callback support"
    )
    def test_routed_callback_is_forgotten_once_it_succeeds(self, mock_executor, routed_callback_workload):
        from airflow.utils.state import CallbackState

        key = routed_callback_workload.key
        mock_executor.queue_workload(routed_callback_workload, session=None)
        mock_executor.trigger_workloads(1)
        mock_executor.attempt_workload_runs()
        mock_executor.get_event_buffer()
        result = {"task_key": f"callback:{key}", "return_code": 0}
        mock_executor.sqs_client.receive_message.side_effect = [
            {"Messages": [{"ReceiptHandle": "result", "Body": json.dumps(result)}]},
            {},
        ]

        mock_executor.sync_running_workloads()

        assert mock_executor.get_event_buffer() == {key: (CallbackState.SUCCESS, None)}
        assert not mock_executor.running
        assert not mock_executor._routed_callback_keys

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    @pytest.mark.parametrize("submitted", [False, True], ids=["pending", "submitted"])
    def test_release_callback_stops_submission_and_active_tracking(
        self, mock_executor, submitted, time_machine
    ):
        from airflow.executors.workloads import ExecuteTask
        from airflow.executors.workloads.base import WorkloadType

        time_machine.move_to("2026-10-27T00:00:00Z", tick=False)
        callback_key = CallbackKey(str(uuid4()))
        pending_key, active_key, queued_key = (TaskInstanceUuid(uuid4()) for _ in range(3))
        command = ["unrelated", "task"]
        queued_workload = mock.Mock(spec=ExecuteTask)
        task_queue = mock_executor.executor_queues[WorkloadType.EXECUTE_TASK]
        task_queue[queued_key] = queued_workload
        mock_executor.execute_async(pending_key, command)
        mock_executor.running_workloads[str(active_key)] = active_key
        mock_executor.running.update((callback_key, pending_key, active_key))
        if submitted:
            mock_executor.running_workloads[str(callback_key)] = callback_key
        else:
            mock_executor.execute_async(callback_key, ["callback", "command"])
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False

        mock_executor.release_callback(callback_key)
        mock_executor.release_callback(callback_key)

        assert [task.key for task in mock_executor.pending_workloads] == [pending_key]
        assert mock_executor.running_workloads == {str(active_key): active_key}
        assert set(mock_executor._released_callbacks) == ({str(callback_key)} if submitted else set())
        assert mock_executor.running == {pending_key, active_key}
        assert task_queue == {queued_key: queued_workload}
        assert callback_key not in mock_executor.event_buffer

        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        mock_executor.sync()

        mock_executor.lambda_client.invoke.assert_called_once()
        payload = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])
        assert payload["task_key"] == str(pending_key)
        assert payload["command"] == command
        assert mock_executor.running_workloads == {str(active_key): active_key, str(pending_key): pending_key}
        assert callback_key not in mock_executor.event_buffer

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    @pytest.mark.parametrize(
        ("queue_url", "result"),
        [
            pytest.param(DEFAULT_QUEUE_URL, {"return_code": 0}, id="success"),
            pytest.param(DEFAULT_QUEUE_URL, {"return_code": 1}, id="failure"),
            pytest.param(DEFAULT_DLQ_URL, {"command": ["callback"]}, id="dead-letter"),
        ],
    )
    @pytest.mark.parametrize("retry_delete", [False, True], ids=["acknowledged", "acknowledgment-retried"])
    def test_released_callback_acknowledges_late_result_without_another_event(
        self, mock_executor, queue_url, result, retry_delete
    ):
        callback_key = CallbackKey(str(uuid4()))
        transport_key = f"callback:{callback_key}"
        mock_executor.running_workloads[transport_key] = callback_key
        mock_executor.running.add(callback_key)

        mock_executor.release_callback(callback_key)

        response = {
            "Messages": [
                {
                    "ReceiptHandle": "late-result",
                    "Body": json.dumps({"task_key": transport_key, **result}),
                }
            ]
        }
        responses = [{}, response] if queue_url == DEFAULT_DLQ_URL else [response]
        if retry_delete:
            mock_executor.sqs_client.receive_message.side_effect = responses
            mock_executor.sqs_client.delete_message.side_effect = [
                ClientError({"Error": {"Code": "InternalError", "Message": "Try again"}}, "DeleteMessage"),
                None,
            ]
            with pytest.raises(ClientError, match="InternalError"):
                mock_executor.sync_running_workloads()
            assert transport_key in mock_executor._released_callbacks
            assert not mock_executor.event_buffer

        mock_executor.sqs_client.receive_message.side_effect = [*responses, {}]
        mock_executor.sync_running_workloads()

        assert not mock_executor.running_workloads
        assert (transport_key in mock_executor._released_callbacks) is (result.get("return_code") != 0)
        assert not mock_executor.running
        assert not mock_executor.event_buffer
        assert mock_executor.slots_available == mock_executor.parallelism
        mock_executor.sqs_client.change_message_visibility.assert_not_called()
        assert mock_executor.sqs_client.delete_message.call_args_list == [
            mock.call(QueueUrl=queue_url, ReceiptHandle="late-result")
        ] * (2 if retry_delete else 1)

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "release_callback"), reason="Requires callback release support"
    )
    @mock.patch("airflow.providers.amazon.aws.executors.aws_lambda.lambda_executor.time", autospec=True)
    def test_released_callbacks_expire_without_blocking_shutdown(
        self, mock_time, mock_executor, time_machine
    ):
        time_machine.move_to("2026-10-30T00:00:00Z", tick=False)
        first, second = (CallbackKey(str(uuid4())) for _ in range(2))
        mock_time.monotonic.return_value = 1000
        mock_executor.running_workloads[str(first)] = first
        mock_executor.release_callback(first)

        mock_time.monotonic.return_value += lambda_executor._RELEASED_CALLBACK_POLL_WINDOW
        mock_executor.sync_running_workloads()
        mock_executor.sqs_client.receive_message.assert_not_called()
        assert str(first) in mock_executor._released_callbacks

        mock_time.monotonic.return_value = 1000 + lambda_executor._RELEASED_CALLBACK_RETENTION / 2
        mock_executor.running_workloads[str(second)] = second
        mock_executor.release_callback(second)
        mock_executor.release_callback(first)

        mock_executor.end()

        mock_time.sleep.assert_not_called()
        assert set(mock_executor._released_callbacks) == {str(first), str(second)}
        mock_time.monotonic.return_value = 1000 + lambda_executor._RELEASED_CALLBACK_RETENTION
        mock_executor.sync_running_workloads()
        assert set(mock_executor._released_callbacks) == {str(second)}

        mock_time.monotonic.return_value += lambda_executor._RELEASED_CALLBACK_RETENTION / 2
        mock_executor.sqs_client.receive_message.reset_mock()
        mock_executor.sync_running_workloads()

        assert not mock_executor._released_callbacks
        mock_executor.sqs_client.receive_message.assert_not_called()
        assert not mock_executor.event_buffer

    @mock.patch(
        "airflow.providers.amazon.aws.executors.aws_lambda.lambda_executor.AwsLambdaExecutor.change_state",
        autospec=True,
    )
    def test_execute(self, change_state_mock, mock_airflow_key, mock_executor, mock_cmd):
        """Test execution from end-to-end."""
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        assert len(mock_executor.pending_workloads) == 0
        mock_executor.execute_async(airflow_key, mock_cmd)
        assert len(mock_executor.pending_workloads) == 1

        mock_executor.attempt_workload_runs()
        mock_executor.lambda_client.invoke.assert_called_once()
        payload = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])
        assert payload["executor_config"] == {}

        # Workload is stored in active worker.
        assert len(mock_executor.running_workloads) == 1
        assert json.dumps(airflow_key._asdict()) in mock_executor.running_workloads
        change_state_mock.assert_called_once_with(
            ANY, airflow_key, TaskInstanceState.RUNNING, ser_airflow_key, remove_running=False
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3+")
    @mock.patch(
        "airflow.providers.amazon.aws.executors.aws_lambda.lambda_executor.AwsLambdaExecutor.change_state",
        autospec=True,
    )
    def test_task_sdk(self, change_state_mock, mock_airflow_key, mock_executor, mock_cmd):
        """Test task sdk execution from end-to-end."""
        from airflow.executors.workloads import ExecuteTask

        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())
        executor_config = {"config_key": "config_value"}

        workload = mock.Mock(spec=ExecuteTask)
        workload.ti = mock.Mock(spec=TaskInstance)
        workload.ti.id = uuid4()
        workload.ti.key = airflow_key
        workload.ti.executor_config = executor_config
        ser_workload = json.dumps({"test_key": "test_value"})
        workload.model_dump_json.return_value = ser_workload

        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_TASK
            workload.key = airflow_key
            task_queue = mock_executor.executor_queues[WorkloadType.EXECUTE_TASK]
        else:
            task_queue = mock_executor.queued_tasks

        executor_key = (
            TaskInstanceUuid(workload.ti.id) if mock_executor.supports_task_instance_uuid else workload.ti.key
        )
        if mock_executor.supports_task_instance_uuid:
            ser_airflow_key = str(workload.ti.id)
        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        assert task_queue[executor_key] == workload
        assert len(mock_executor.pending_workloads) == 0
        assert len(mock_executor.running) == 0
        mock_executor._process_workloads([workload])
        assert len(task_queue) == 0
        assert len(mock_executor.running) == 1
        assert executor_key in mock_executor.running
        assert len(mock_executor.pending_workloads) == 1
        assert mock_executor.pending_workloads[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            '{"test_key": "test_value"}',
        ]

        mock_executor.attempt_workload_runs()
        mock_executor.lambda_client.invoke.assert_called_once()
        payload = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])
        assert payload["executor_config"] == executor_config
        assert len(mock_executor.pending_workloads) == 0

        # Workload is stored in active worker.
        assert len(mock_executor.running_workloads) == 1
        assert mock_executor.running_workloads[ser_airflow_key] == executor_key
        change_state_mock.assert_called_once_with(
            ANY, executor_key, TaskInstanceState.RUNNING, ser_airflow_key, remove_running=False
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_task_sdk_callback(self, mock_executor):
        """Test task sdk callback execution end-to-end."""
        from airflow.executors.workloads import ExecuteCallback
        from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod
        from airflow.models.callback import CallbackKey

        callback_id = CallbackKey("callback_123")

        workload = mock.Mock(spec=ExecuteCallback)
        workload.key = callback_id
        workload.callback = mock.Mock(spec=CallbackDTO)
        workload.callback.key = callback_id
        workload.callback.data = {}
        workload.callback.fetch_method = CallbackFetchMethod.IMPORT_PATH
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_CALLBACK

        ser_workload = json.dumps({"test_key": "test_value"})
        workload.model_dump_json.return_value = ser_workload

        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        assert mock_executor.queued_callbacks[callback_id] == workload
        assert len(mock_executor.pending_workloads) == 0
        assert len(mock_executor.running) == 0
        mock_executor._process_workloads([workload])
        assert len(mock_executor.queued_callbacks) == 0
        assert len(mock_executor.running) == 1
        assert callback_id in mock_executor.running
        assert len(mock_executor.pending_workloads) == 1
        assert mock_executor.pending_workloads[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            ser_workload,
        ]

        mock_executor.attempt_workload_runs()
        mock_executor.lambda_client.invoke.assert_called_once()
        payload = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])
        assert payload["task_key"] == f"callback:{callback_id}"
        assert payload["command"] == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            ser_workload,
        ]

        # Callback is stored in running workloads.
        assert len(mock_executor.running_workloads) == 1
        assert payload["task_key"] in mock_executor.running_workloads

    @pytest.mark.skipif(not hasattr(BaseExecutor, "release_callback"), reason="Requires monitored callbacks")
    @pytest.mark.parametrize("original", ["running", "released", "finished"])
    @pytest.mark.parametrize("legacy_transport", [False, True], ids=["typed-key", "legacy-key"])
    @mock.patch("airflow.sdk.execution_time.execute_workload.execute_workload", autospec=True)
    def test_redelivered_callback_cannot_settle_original(
        self, execute, mock_executor, callback_workload, original, legacy_transport, monkeypatch
    ):
        from airflow.sdk.exceptions import CallbackAlreadyStartedError
        from airflow.sdk.execution_time.execute_workload import main
        from airflow.utils.state import CallbackState

        key = callback_workload.callback.key
        mock_executor.queue_workload(callback_workload, session=None)
        mock_executor._process_workloads([callback_workload])
        mock_executor.attempt_workload_runs()
        mock_executor.get_event_buffer()
        payload = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])
        transport_key = payload["task_key"]
        if legacy_transport:
            mock_executor.running_workloads[str(key)] = mock_executor.running_workloads.pop(transport_key)
            transport_key = str(key)
        monkeypatch.setattr(sys, "argv", payload["command"][2:])
        execute.side_effect = CallbackAlreadyStartedError("A different worker already claimed the callback")
        with pytest.raises(SystemExit) as duplicate:
            main()
        execute.assert_called_once_with(callback_workload)

        def deliver(receipt, return_code):
            mock_executor.sqs_client.receive_message.return_value = {
                "Messages": [
                    {
                        "ReceiptHandle": receipt,
                        "Body": json.dumps({"task_key": transport_key, "return_code": return_code}),
                    }
                ],
            }
            mock_executor.process_queue(DEFAULT_QUEUE_URL)

        if original == "released":
            mock_executor.release_callback(key)
        elif original == "finished":
            deliver("original", 0)
            assert mock_executor.get_event_buffer() == {key: (CallbackState.SUCCESS, None)}

        deliver("duplicate", duplicate.value.code)

        assert not mock_executor.get_event_buffer()
        mock_executor.sqs_client.delete_message.assert_called_with(
            QueueUrl=DEFAULT_QUEUE_URL, ReceiptHandle="duplicate"
        )
        mock_executor.sqs_client.change_message_visibility.assert_not_called()
        if original == "running":
            assert key in mock_executor.running
            assert mock_executor.running_workloads[transport_key] == key
            deliver("original", 0)
            assert mock_executor.get_event_buffer() == {key: (CallbackState.SUCCESS, None)}
        elif original == "released":
            assert transport_key in mock_executor._released_callbacks
            deliver("original", 0)
            assert (transport_key in mock_executor._released_callbacks) is legacy_transport
            assert not mock_executor.get_event_buffer()

    @pytest.mark.skipif(
        not hasattr(BaseExecutor, "supports_routed_callbacks"), reason="Requires callback admission checks"
    )
    @pytest.mark.parametrize(
        ("queue_url", "failed_delivery", "reason"),
        [
            pytest.param(None, None, "lost invoke response", id="invoke-timeout"),
            pytest.param(DEFAULT_QUEUE_URL, {"return_code": 1}, "code 1", id="duplicate-fails-before-claim"),
            pytest.param(DEFAULT_DLQ_URL, {"command": ["callback"]}, "dead-letter", id="duplicate-in-dlq"),
        ],
    )
    @pytest.mark.parametrize("settled_by", ["late-result", "release"])
    @mock.patch.object(lambda_executor, "time", autospec=True)
    @mock.patch.object(
        lambda_executor, "calculate_next_attempt_delay", autospec=True, return_value=dt.timedelta(0)
    )
    def test_unconfirmed_callback_failure_retains_ownership_of_possible_worker(
        self,
        mock_backoff,
        mock_time,
        mock_executor,
        callback_workload,
        queue_url,
        failed_delivery,
        reason,
        settled_by,
    ):
        from airflow.executors.workloads.callback import CallbackLaunchUnconfirmed
        from airflow.utils.state import CallbackState

        key = callback_workload.callback.key
        mock_executor.queue_workload(callback_workload, session=None)
        mock_executor._process_workloads([callback_workload])
        if queue_url is None:
            mock_executor.lambda_client.invoke.side_effect = TimeoutError("lost invoke response")
            for _ in range(int(mock_executor.max_invoke_attempts)):
                mock_executor.attempt_workload_runs()
        else:
            mock_executor.attempt_workload_runs()
        transport_key = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])["task_key"]
        if queue_url is not None:
            mock_executor.sqs_client.receive_message.return_value = {
                "Messages": [
                    {
                        "ReceiptHandle": "duplicate",
                        "Body": json.dumps({"task_key": transport_key, **failed_delivery}),
                    }
                ]
            }
            mock_executor.process_queue(queue_url)
            mock_executor.sqs_client.delete_message.assert_called_once_with(
                QueueUrl=queue_url, ReceiptHandle="duplicate"
            )

        state, info = mock_executor.get_event_buffer()[key]
        assert state == CallbackState.FAILED
        assert isinstance(info, CallbackLaunchUnconfirmed)
        assert reason in str(info)
        assert key in mock_executor.running
        assert not mock_executor.pending_workloads
        assert mock_executor.running_workloads[transport_key] == key

        # The scheduler loop that would release the held callback has stopped before ``end()``.
        mock_time.monotonic.return_value = 0.0
        mock_time.sleep.side_effect = AssertionError("end() waited for a held callback")
        mock_executor.sqs_client.receive_message.return_value = {}
        mock_executor.end(heartbeat_interval=0)
        assert mock_executor.running_workloads[transport_key] == key

        if settled_by == "release":
            mock_executor.release_callback(key)
            assert transport_key in mock_executor._released_callbacks
        else:
            mock_executor.sqs_client.receive_message.return_value = {
                "Messages": [
                    {
                        "ReceiptHandle": "original",
                        "Body": json.dumps({"task_key": transport_key, "return_code": 0}),
                    }
                ]
            }
            mock_executor.process_queue(DEFAULT_QUEUE_URL)
            assert mock_executor.get_event_buffer() == {key: (CallbackState.SUCCESS, None)}
        assert not mock_executor.running_workloads
        assert not mock_executor._unconfirmed_callbacks
        assert key not in mock_executor.running

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    @pytest.mark.parametrize("legacy_workload", [False, True], ids=["configured", "older-core"])
    @mock.patch.object(
        lambda_executor, "calculate_next_attempt_delay", autospec=True, return_value=dt.timedelta(0)
    )
    def test_callback_executor_config_survives_launch_retry(
        self, mock_backoff, mock_executor, callback_workload, legacy_workload
    ):
        assert mock_executor.supports_routed_callbacks
        workload = callback_workload
        executor_config = {"callback_environment": "custom"}
        if legacy_workload:
            if hasattr(workload, "executor_config"):
                del workload.executor_config
        elif hasattr(workload, "executor_config"):
            workload.executor_config = executor_config
        else:
            pytest.skip("Core does not carry executor configuration on callback workloads")

        mock_executor.queue_workload(workload, session=None)
        mock_executor._process_workloads([workload])
        queued = mock_executor.pending_workloads[0]
        assert queued.executor_config == ({} if legacy_workload else executor_config)
        serialized = json.loads(queued.command[-1])
        assert serialized["callback"]["id"] == str(workload.callback.id)
        assert "executor_config" not in serialized
        mock_executor.lambda_client.invoke.side_effect = [
            RuntimeError("temporary launch failure"),
            {"StatusCode": 202},
        ]

        mock_executor.attempt_workload_runs()
        mock_executor.attempt_workload_runs()

        assert not mock_executor.pending_workloads
        assert mock_executor.lambda_client.invoke.call_count == 2
        for call in mock_executor.lambda_client.invoke.call_args_list:
            payload = json.loads(call.kwargs["Payload"])
            assert payload["executor_config"] == ({} if legacy_workload else executor_config)
            assert payload["command"] == queued.command
        assert mock_executor.running_workloads[payload["task_key"]] == workload.callback.key

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_task_sdk_callback_with_queue(self, mock_airflow_key, mock_executor):
        """Test callback workload execution with queue override."""
        from airflow.executors.workloads import ExecuteCallback
        from airflow.executors.workloads.callback import CallbackDTO, CallbackFetchMethod

        callback_id = mock_airflow_key()

        workload = mock.Mock(spec=ExecuteCallback)
        workload.key = callback_id
        workload.callback = mock.Mock(spec=CallbackDTO)
        workload.callback.key = callback_id
        workload.callback.data = {"queue": "fast-queue"}
        workload.callback.fetch_method = CallbackFetchMethod.IMPORT_PATH
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            workload.type = WorkloadType.EXECUTE_CALLBACK

        ser_workload = json.dumps({"test_key": "test_value"})
        workload.model_dump_json.return_value = ser_workload

        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        assert mock_executor.queued_callbacks[callback_id] == workload
        assert len(mock_executor.pending_workloads) == 0
        assert len(mock_executor.running) == 0

        mock_executor._process_workloads([workload])

        assert len(mock_executor.queued_callbacks) == 0
        assert len(mock_executor.running) == 1
        assert callback_id in mock_executor.running

        assert len(mock_executor.pending_workloads) == 1
        assert mock_executor.pending_workloads[0].queue == "fast-queue"

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_task_sdk_connection_test(self, mock_executor):
        from airflow.executors.workloads import TestConnection

        workload = TestConnection(
            connection_test_id=uuid4(),
            connection_id="test_conn",
            timeout=60,
            queue="ct-queue",
            token="test_token",
        )
        key = workload.key
        if AIRFLOW_V_3_4_PLUS:
            from airflow.executors.workloads.base import WorkloadType

            queued = mock_executor.executor_queues[WorkloadType.TEST_CONNECTION]
        else:
            queued = mock_executor.queued_connection_tests

        mock_executor.queue_workload(workload, mock.Mock(spec=Session))

        assert queued[key] is workload
        assert len(mock_executor.pending_workloads) == 0
        mock_executor._process_workloads([workload])
        assert key not in queued
        assert key in mock_executor.running
        assert len(mock_executor.pending_workloads) == 1
        assert mock_executor.pending_workloads[0].queue == "ct-queue"
        assert mock_executor.pending_workloads[0].command == [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            workload.model_dump_json(),
        ]

        mock_executor.attempt_workload_runs()

        mock_executor.lambda_client.invoke.assert_called_once()
        payload = json.loads(mock_executor.lambda_client.invoke.call_args.kwargs["Payload"])
        assert payload["task_key"] == str(key)
        assert mock_executor.running_workloads[str(key)] == key

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_fail_connection_test_drops_pending_workload(self, mock_executor):
        from airflow.executors.workloads import TestConnection

        workload = TestConnection(
            connection_test_id=uuid4(),
            connection_id="test_conn",
            timeout=60,
            queue="ct-queue",
            token="test_token",
        )
        key = workload.key
        mock_executor.queue_workload(workload, mock.Mock(spec=Session))
        mock_executor._process_workloads([workload])
        assert len(mock_executor.pending_workloads) == 1

        mock_executor.fail_connection_test(key)

        assert len(mock_executor.pending_workloads) == 0
        assert key not in mock_executor.running
        mock_executor.attempt_workload_runs()
        mock_executor.lambda_client.invoke.assert_not_called()

    @mock.patch.object(
        lambda_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_success_execute_api_exception(self, mock_backoff, mock_executor, mock_cmd, mock_airflow_key):
        """Test what happens when Lambda throws an initial exception on invoke, but ultimately passes on retries."""
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        invoke_exception = Exception("Test exception")
        invoke_success = {"StatusCode": 0, "failures": []}
        mock_executor.lambda_client.invoke.side_effect = [invoke_exception, invoke_exception, invoke_success]
        mock_executor.execute_async(airflow_key, mock_cmd)
        expected_retry_count = 2

        # Fail 2 times
        for _ in range(expected_retry_count):
            mock_executor.attempt_workload_runs()
            # Workload is not stored in active workers.
            assert len(mock_executor.running_workloads) == 0

        # Pass in last attempt
        mock_executor.attempt_workload_runs()
        assert len(mock_executor.pending_workloads) == 0
        assert ser_airflow_key in mock_executor.running_workloads
        assert mock_backoff.call_count == expected_retry_count
        for attempt_number in range(1, expected_retry_count):
            mock_backoff.assert_has_calls([mock.call(attempt_number)])

    def test_failed_execute_api_exception(self, mock_executor, mock_cmd, mock_airflow_key):
        """Test what happens when Lambda refuses to execute a workload and throws an exception"""
        mock_airflow_key = mock_airflow_key()

        mock_executor.lambda_client.invoke.side_effect = Exception("Test exception")
        mock_executor.execute_async(mock_airflow_key, mock_cmd)

        # No matter what, don't schedule until invoke becomes successful.
        for _ in range(int(mock_executor.max_invoke_attempts) * 2):
            mock_executor.attempt_workload_runs()
            # Workload is not stored in running workloads.
            assert len(mock_executor.running_workloads) == 0

    def test_failed_execute_creds_exception(self, mock_executor, mock_cmd, mock_airflow_key):
        """Test what happens when Lambda refuses to execute a workload and throws an exception due to credentials"""
        airflow_key = mock_airflow_key()

        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        mock_executor.execute_async(airflow_key, mock_cmd)
        assert mock_executor.pending_workloads[0].attempt_number == 1

        error_to_raise = ClientError(
            {"Error": {"Code": "ExpiredTokenException", "Message": "foobar"}}, "OperationName"
        )
        mock_executor.lambda_client.invoke.side_effect = error_to_raise

        # Sync will ultimately call attempt_workload_runs, which is the code under test.
        mock_executor.sync()

        # Workload should end up back in the queue.
        assert mock_executor.pending_workloads[0].key == airflow_key
        # The connection should get marked as unhealthy
        assert not mock_executor.IS_BOTO_CONNECTION_HEALTHY
        # We retry on connections issues indefinitely, so the attempt number should be 1
        assert mock_executor.pending_workloads[0].attempt_number == 1

    def test_failed_execute_client_error_exception(self, mock_executor, mock_cmd, mock_airflow_key):
        """Test what happens when Lambda refuses to execute a workload and throws an exception for non-credentials issue"""
        airflow_key = mock_airflow_key()
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        mock_executor.execute_async(airflow_key, mock_cmd)
        assert mock_executor.pending_workloads[0].attempt_number == 1

        error_to_raise = ClientError(
            {"Error": {"Code": "RandomeError", "Message": "foobar"}}, "OperationName"
        )
        mock_executor.lambda_client.invoke.side_effect = error_to_raise

        # Sync will ultimately call attempt_workload_runs, which is the code under test.
        mock_executor.sync()

        # Workload should end up back in the queue.
        assert mock_executor.pending_workloads[0].key == airflow_key
        # The connection should stay marked as healthy because the error is something else.
        assert mock_executor.IS_BOTO_CONNECTION_HEALTHY
        # Not a retry so increment attempts.
        assert mock_executor.pending_workloads[0].attempt_number == 2

    @mock.patch.object(
        lambda_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_attempt_workload_runs_attempts_when_workloads_fail(self, _, mock_executor):
        """
        Test case when all workloads fail to run.

        The executor should attempt each workload exactly once per sync() iteration.
        It should preserve the order of workloads, and attempt each workload up to
        `max_invoke_attempts` times before dropping the workload.
        """
        airflow_keys = [
            TaskInstanceKey("a", "task_a", "c", 1, -1),
            TaskInstanceKey("a", "task_b", "c", 1, -1),
        ]
        airflow_cmd1 = _generate_mock_cmd()
        airflow_cmd2 = _generate_mock_cmd()
        commands = [airflow_cmd1, airflow_cmd2]

        failures = [Exception("Failure 1"), Exception("Failure 2")]

        mock_executor.execute_async(airflow_keys[0], commands[0])
        mock_executor.execute_async(airflow_keys[1], commands[1])

        assert len(mock_executor.pending_workloads) == 2
        assert len(mock_executor.running_workloads) == 0

        mock_executor.lambda_client.invoke.side_effect = failures
        mock_executor.attempt_workload_runs()

        for i in range(2):
            payload = json.loads(mock_executor.lambda_client.invoke.call_args_list[i].kwargs["Payload"])
            assert airflow_keys[i].task_id in payload["task_key"]

        assert len(mock_executor.pending_workloads) == 2
        assert len(mock_executor.running_workloads) == 0

        mock_executor.lambda_client.invoke.call_args_list.clear()

        mock_executor.lambda_client.invoke.side_effect = failures
        mock_executor.attempt_workload_runs()

        for i in range(2):
            payload = json.loads(mock_executor.lambda_client.invoke.call_args_list[i].kwargs["Payload"])
            assert airflow_keys[i].task_id in payload["task_key"]

        assert len(mock_executor.pending_workloads) == 2
        assert len(mock_executor.running_workloads) == 0

        mock_executor.lambda_client.invoke.call_args_list.clear()

        mock_executor.lambda_client.invoke.side_effect = failures
        mock_executor.attempt_workload_runs()

        assert (
            len(mock_executor.pending_workloads) == 0
        )  # Pending now zero since we've had three failures to invoke.
        assert len(mock_executor.running_workloads) == 0

        if airflow_version >= (2, 10, 0):
            events = [(x.event, x.task_id, x.try_number) for x in mock_executor._task_event_logs]
            assert events == [
                ("lambda invoke failure", "task_a", 1),
                ("lambda invoke failure", "task_b", 1),
            ]

    @mock.patch.object(
        lambda_executor, "calculate_next_attempt_delay", return_value=dt.timedelta(seconds=0), autospec=True
    )
    def test_attempt_workload_runs_attempts_when_some_workloads_fail(self, _, mock_executor):
        """
        Test case when one workload fails to run, others succeed, and a new workload gets queued.

        """
        airflow_keys = [
            TaskInstanceKey("a", "task_a", "c", 1, -1),
            TaskInstanceKey("a", "task_b", "c", 1, -1),
        ]
        airflow_cmd1 = _generate_mock_cmd()
        airflow_cmd2 = _generate_mock_cmd()
        airflow_commands = [airflow_cmd1, airflow_cmd2]

        success_response = {"StatusCode": 0, "failures": []}

        responses = [Exception("Failure 1"), success_response]

        mock_executor.execute_async(airflow_keys[0], airflow_commands[0])
        mock_executor.execute_async(airflow_keys[1], airflow_commands[1])

        assert len(mock_executor.pending_workloads) == 2

        mock_executor.lambda_client.invoke.side_effect = responses
        mock_executor.attempt_workload_runs()

        for i in range(2):
            payload = json.loads(mock_executor.lambda_client.invoke.call_args_list[i].kwargs["Payload"])
            assert airflow_keys[i].task_id in payload["task_key"]

        assert len(mock_executor.pending_workloads) == 1
        assert len(mock_executor.running_workloads) == 1

        mock_executor.lambda_client.invoke.call_args_list.clear()

        # Queue new workload.
        airflow_keys[1] = TaskInstanceKey("a", "task_c", "c", 1, -1)
        airflow_commands[1] = _generate_mock_cmd()
        mock_executor.execute_async(airflow_keys[1], airflow_commands[1])

        assert len(mock_executor.pending_workloads) == 2
        # Assert that the order of pending workloads is preserved.
        assert mock_executor.pending_workloads[0].key == airflow_keys[0]
        assert mock_executor.pending_workloads[0].command == airflow_commands[0]

        responses = [Exception("Failure 1"), success_response]
        mock_executor.lambda_client.invoke.side_effect = responses
        mock_executor.attempt_workload_runs()

        for i in range(2):
            payload = json.loads(mock_executor.lambda_client.invoke.call_args_list[i].kwargs["Payload"])
            assert airflow_keys[i].task_id in payload["task_key"]

        assert len(mock_executor.pending_workloads) == 1
        assert len(mock_executor.running_workloads) == 2

        mock_executor.lambda_client.invoke.call_args_list.clear()

        responses = [Exception("Failure 1")]
        mock_executor.lambda_client.invoke.side_effect = responses
        mock_executor.attempt_workload_runs()

        payload = json.loads(mock_executor.lambda_client.invoke.call_args_list[0].kwargs["Payload"])
        assert airflow_keys[0].task_id in payload["task_key"]

        if airflow_version >= (2, 10, 0):
            events = [(x.event, x.task_id, x.try_number) for x in mock_executor._task_event_logs]
            assert events == [("lambda invoke failure", "task_a", 1)]

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_running_dlq(self, success_mock, fail_mock, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        mock_executor.sqs_client.receive_message.side_effect = [
            {},  # First request from the results queue will be empty.
            {
                # Second request from the DLQ will have a message.
                "Messages": [
                    {
                        "ReceiptHandle": "receipt_handle",
                        "Body": json.dumps(
                            {
                                "task_key": ser_airflow_key,
                                # DLQ messages will have the input (task_key, command) instead of return_code.
                                "command": "command",
                            }
                        ),
                    }
                ]
            },
        ]

        mock_executor.sync_running_workloads()
        # Receive messages should be called twice.
        assert mock_executor.sqs_client.receive_message.call_count == 2
        assert mock_executor.sqs_client.receive_message.call_args_list[0].kwargs == {
            "QueueUrl": DEFAULT_QUEUE_URL,
            "MaxNumberOfMessages": 10,
        }

        assert mock_executor.sqs_client.receive_message.call_args_list[1].kwargs == {
            "QueueUrl": DEFAULT_DLQ_URL,
            "MaxNumberOfMessages": 10,
        }

        # Workload is not stored in active workers.
        assert len(mock_executor.running_workloads) == 0
        success_mock.assert_not_called()
        fail_mock.assert_called_once()
        assert mock_executor.sqs_client.delete_message.call_count == 1
        assert mock_executor.sqs_client.delete_message.call_args_list[0].kwargs == {
            "QueueUrl": DEFAULT_DLQ_URL,
            "ReceiptHandle": "receipt_handle",
        }

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_running_success(self, success_mock, fail_mock, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        # Success message.
        mock_executor.sqs_client.receive_message.return_value = {
            "Messages": [
                {
                    "ReceiptHandle": "receipt_handle",
                    "Body": json.dumps(
                        {
                            "task_key": ser_airflow_key,
                            "return_code": 0,
                        }
                    ),
                }
            ]
        }

        mock_executor.sync_running_workloads()
        mock_executor.sqs_client.receive_message.assert_called_once()
        assert mock_executor.sqs_client.receive_message.call_args_list[0].kwargs == {
            "QueueUrl": DEFAULT_QUEUE_URL,
            "MaxNumberOfMessages": 10,
        }

        # Workload is not stored in active workers.
        assert len(mock_executor.running_workloads) == 0
        # Workload immediately succeeds.
        success_mock.assert_called_once()
        fail_mock.assert_not_called()
        assert mock_executor.sqs_client.delete_message.call_count == 1
        assert mock_executor.sqs_client.delete_message.call_args_list[0].kwargs == {
            "QueueUrl": DEFAULT_QUEUE_URL,
            "ReceiptHandle": "receipt_handle",
        }

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    @pytest.mark.parametrize("return_code", [1, os.EX_TEMPFAIL])
    def test_sync_running_fail(self, success_mock, fail_mock, mock_executor, mock_airflow_key, return_code):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        # Failure message.
        mock_executor.sqs_client.receive_message.return_value = {
            "Messages": [
                {
                    "ReceiptHandle": "receipt_handle",
                    "Body": json.dumps(
                        {
                            "task_key": ser_airflow_key,
                            "return_code": return_code,
                        }
                    ),
                }
            ]
        }

        mock_executor.sync_running_workloads()
        mock_executor.sqs_client.receive_message.assert_called_once()

        # Workload is not stored in active workers.
        assert len(mock_executor.running_workloads) == 0
        # Workload is immediately succeeded.
        success_mock.assert_not_called()
        fail_mock.assert_called_once()
        assert mock_executor.sqs_client.delete_message.call_count == 1

    def test_sync_running_fail_bad_json(self, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        mock_executor.sqs_client.receive_message.side_effect = [
            {
                "Messages": [
                    {
                        "ReceiptHandle": "receipt_handle",
                        "Body": "Banana",  # Body not json format.
                    }
                ]
            },
            {},  # Second request from the DLQ will be empty.
        ]

        mock_executor.sync_running_workloads()
        # Assert that the message is deleted if the message is not formatted as json.
        assert mock_executor.sqs_client.receive_message.call_count == 2
        assert mock_executor.sqs_client.delete_message.call_count == 1

    def test_sync_running_fail_bad_format(self, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        mock_executor.sqs_client.receive_message.side_effect = [
            {
                "Messages": [
                    {
                        "ReceiptHandle": "receipt_handle",
                        "Body": json.dumps(
                            {
                                "foo": "bar",  # Missing expected keys like "task_key".
                                "return_code": 1,  # Non-zero return code, workload failed.
                            }
                        ),
                    }
                ]
            },
            {},  # Second request from the DLQ will be empty.
        ]

        mock_executor.sync_running_workloads()
        # Assert that the message is deleted if the message does not contain the expected keys.
        assert mock_executor.sqs_client.receive_message.call_count == 2
        assert mock_executor.sqs_client.delete_message.call_count == 1

    def test_sync_running_fail_bad_format_dlq(self, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        # Failure message.
        mock_executor.sqs_client.receive_message.side_effect = [
            {},  # First request from the results queue will be empty.
            {
                # Second request from the DLQ will have a message.
                "Messages": [
                    {
                        "ReceiptHandle": "receipt_handle",
                        "Body": json.dumps(
                            {
                                "foo": "bar",  # Missing expected keys like "task_key".
                                "return_code": 1,
                            }
                        ),
                    }
                ]
            },
        ]

        mock_executor.sync_running_workloads()
        # Assert that the message is deleted if the message does not contain the expected keys.
        assert mock_executor.sqs_client.receive_message.call_count == 2
        assert mock_executor.sqs_client.delete_message.call_count == 1

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_running_short_circuit(self, success_mock, fail_mock, mock_executor, mock_airflow_key):
        mock_executor.running_workloads.clear()
        # No running workloads, so we will short circuit.

        mock_executor.sync_running_workloads()
        mock_executor.sqs_client.receive_message.assert_not_called()

        # Workload is still stored in active workers.
        assert len(mock_executor.running_workloads) == 0
        # Workload immediately succeeds.
        success_mock.assert_not_called()
        fail_mock.assert_not_called()
        assert mock_executor.sqs_client.delete_message.call_count == 0

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_running_no_updates(self, success_mock, fail_mock, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        # No messages, so we will not loop.
        mock_executor.sqs_client.receive_message.return_value = {"Messages": []}

        mock_executor.sync_running_workloads()
        # Both the results queue and DLQ should have been checked.
        assert mock_executor.sqs_client.receive_message.call_count == 2

        # Workload is still stored in active workers.
        assert len(mock_executor.running_workloads) == 1
        # Workload immediately succeeds.
        success_mock.assert_not_called()
        fail_mock.assert_not_called()
        assert mock_executor.sqs_client.delete_message.call_count == 0

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_running_two_workloads_one_relevant(
        self, success_mock, fail_mock, mock_executor, mock_airflow_key
    ):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())
        airflow_key_2 = mock_airflow_key()
        ser_airflow_key_2 = json.dumps(airflow_key_2._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        mock_executor.running_workloads[ser_airflow_key_2] = airflow_key_2
        # Success message.
        mock_executor.sqs_client.receive_message.side_effect = [
            {
                "Messages": [
                    {
                        "ReceiptHandle": "receipt_handle",
                        "Body": json.dumps(
                            {
                                "task_key": ser_airflow_key,
                                "return_code": 0,
                            }
                        ),
                    }
                ]
            },
            {},  # No messages from DLQ.
        ]

        mock_executor.sync_running_workloads()
        # Both the results queue and DLQ should have been checked.
        assert mock_executor.sqs_client.receive_message.call_count == 2

        # One workload left running.
        assert len(mock_executor.running_workloads) == 1
        # Workload one completed, Workload two is still running.
        assert ser_airflow_key_2 in mock_executor.running_workloads
        # Workload immediately succeeds.
        success_mock.assert_called_once()
        fail_mock.assert_not_called()
        assert mock_executor.sqs_client.delete_message.call_count == 1

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_sync_running_unknown_workload(self, success_mock, fail_mock, mock_executor, mock_airflow_key):
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())
        airflow_key_2 = mock_airflow_key()
        ser_airflow_key_2 = json.dumps(airflow_key_2._asdict())

        mock_executor.running_workloads.clear()
        # Only add one of the workloads to the running list, the other will be unknown.
        mock_executor.running_workloads[ser_airflow_key] = airflow_key

        # Receive the known workload and unknown workload.
        known_workload_receipt = "receipt_handle_known"
        unknown_workload_receipt = "receipt_handle_unknown"
        mock_executor.sqs_client.receive_message.return_value = {
            "Messages": [
                {
                    "ReceiptHandle": known_workload_receipt,
                    "Body": json.dumps(
                        {
                            "task_key": ser_airflow_key,
                            "return_code": 0,
                        }
                    ),
                },
                {
                    "ReceiptHandle": unknown_workload_receipt,
                    "Body": json.dumps(
                        {
                            "task_key": ser_airflow_key_2,
                            "return_code": 0,
                        }
                    ),
                },
            ]
        }

        mock_executor.sync_running_workloads()
        mock_executor.sqs_client.receive_message.assert_called_once()

        # The known workload is set to succeeded, unknown workload is dropped.
        assert len(mock_executor.running_workloads) == 0
        success_mock.assert_called_once()
        fail_mock.assert_not_called()
        # Only the known message from the queue should be deleted, the other should be marked as visible again.
        assert mock_executor.sqs_client.delete_message.call_count == 1
        assert mock_executor.sqs_client.change_message_visibility.call_count == 1
        # The argument to delete_message should be the known workload.
        assert mock_executor.sqs_client.delete_message.call_args_list[0].kwargs == {
            "QueueUrl": DEFAULT_QUEUE_URL,
            "ReceiptHandle": known_workload_receipt,
        }
        # The change_message_visibility should be called with the unknown workload.
        assert mock_executor.sqs_client.change_message_visibility.call_args_list[0].kwargs == {
            "QueueUrl": DEFAULT_QUEUE_URL,
            "ReceiptHandle": unknown_workload_receipt,
            "VisibilityTimeout": 0,
        }

    def test_start_no_check_health(self, mock_executor):
        mock_executor.check_health = mock.create_autospec(mock_executor.check_health)
        with conf_vars({(CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP): "False"}):
            mock_executor.start()

        assert mock_executor.check_health.call_count == 0

    def test_start_check_health_success(self, mock_executor):
        mock_executor.check_health = mock.create_autospec(mock_executor.check_health)
        with conf_vars({(CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP): "True"}):
            mock_executor.start()

        assert mock_executor.check_health.call_count == 1

    def test_start_check_health_fail(self, mock_executor):
        mock_executor.check_health = mock.create_autospec(mock_executor.check_health)
        mock_executor.check_health.side_effect = AirflowException("Test exception")
        with conf_vars({(CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP): "True"}):
            with pytest.raises(AirflowException):
                mock_executor.start()

        assert mock_executor.check_health.call_count == 1

    def test_check_health_success(self, mock_executor):
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sqs_client.get_queue_attributes.return_value = {
            "Attributes": {"ApproximateNumberOfMessages": 0}
        }
        mock_executor.lambda_client.get_function.return_value = {
            "Configuration": {
                "FunctionName": DEFAULT_FUNCTION_NAME,
                "State": "Active",
            }
        }
        mock_executor.check_health()
        assert mock_executor.sqs_client.get_queue_attributes.call_count == 2
        assert mock_executor.lambda_client.get_function.call_count == 1
        assert mock_executor.IS_BOTO_CONNECTION_HEALTHY

    def test_check_health_lambda_fails(self, mock_executor):
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sqs_client.get_queue_attributes.return_value = {
            "Attributes": {"ApproximateNumberOfMessages": 0}
        }
        mock_executor.lambda_client.get_function.return_value = ClientError(
            {"Error": {"Code": "ResourceNotFoundException", "Message": "foobar"}}, "OperationName"
        )

        with pytest.raises(AirflowException):
            mock_executor.check_health()
        assert mock_executor.lambda_client.get_function.call_count == 1
        # Lambda has already failed so SQS should not be called.
        assert mock_executor.sqs_client.get_queue_attributes.call_count == 0
        assert not mock_executor.IS_BOTO_CONNECTION_HEALTHY

    def test_check_health_sqs_fails(self, mock_executor):
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sqs_client.get_queue_attributes.return_value = ClientError(
            {"Error": {"Code": "ResourceNotFoundException", "Message": "foobar"}}, "OperationName"
        )
        mock_executor.lambda_client.get_function.return_value = {
            "Configuration": {
                "FunctionName": DEFAULT_FUNCTION_NAME,
                "State": "Active",
            }
        }
        with pytest.raises(AirflowException):
            mock_executor.check_health()
        assert mock_executor.lambda_client.get_function.call_count == 1
        # Lambda has already failed so SQS should not be called.
        assert mock_executor.sqs_client.get_queue_attributes.call_count == 1
        assert not mock_executor.IS_BOTO_CONNECTION_HEALTHY

    def test_check_health_sqs_results_queue_success_dlq_fails(self, mock_executor):
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sqs_client.get_queue_attributes.side_effect = [
            {"Attributes": {"ApproximateNumberOfMessages": 0}},
            ClientError(
                {"Error": {"Code": "ResourceNotFoundException", "Message": "foobar"}}, "OperationName"
            ),
        ]
        mock_executor.lambda_client.get_function.return_value = {
            "Configuration": {
                "FunctionName": DEFAULT_FUNCTION_NAME,
                "State": "Active",
            }
        }
        with pytest.raises(AirflowException):
            mock_executor.check_health()
        assert mock_executor.lambda_client.get_function.call_count == 1
        # Lambda has already failed so SQS should not be called.
        assert mock_executor.sqs_client.get_queue_attributes.call_count == 2
        assert not mock_executor.IS_BOTO_CONNECTION_HEALTHY

    def test_sync_already_unhealthy(self, mock_executor):
        # Something has set the connection to unhealthy (tested elsewhere).
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sync_running_workloads = mock.create_autospec(mock_executor.sync_running_workloads)
        mock_executor.attempt_workload_runs = mock.create_autospec(mock_executor.attempt_workload_runs)
        mock_executor.load_connections = mock.create_autospec(mock_executor.load_connections)
        # Set the last connection reload to be more than 60 seconds ago so that we get a reload.
        mock_executor.last_connection_reload = timezone.utcnow() - dt.timedelta(seconds=100)
        # We should not be able to sync.
        mock_executor.sync()
        assert not mock_executor.IS_BOTO_CONNECTION_HEALTHY
        mock_executor.sync_running_workloads.assert_not_called()
        mock_executor.attempt_workload_runs.assert_not_called()
        mock_executor.load_connections.assert_called_once()

    def test_sync_already_unhealthy_then_repaired(self, mock_executor):
        # Something has set the connection to unhealthy (tested elsewhere).
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = False
        mock_executor.sync_running_workloads = mock.create_autospec(mock_executor.sync_running_workloads)
        mock_executor.attempt_workload_runs = mock.create_autospec(mock_executor.attempt_workload_runs)

        def check_health_side_effect():
            mock_executor.IS_BOTO_CONNECTION_HEALTHY = True

        mock_executor.check_health = mock.create_autospec(
            mock_executor.check_health, side_effect=check_health_side_effect
        )
        # Set the last connection reload to be more than 60 seconds ago so that we get a reload.
        mock_executor.last_connection_reload = timezone.utcnow() - dt.timedelta(seconds=100)
        # Sync should repair itself and continue to call the sync methods.
        mock_executor.sync()
        assert mock_executor.IS_BOTO_CONNECTION_HEALTHY
        mock_executor.sync_running_workloads.assert_called_once()
        mock_executor.attempt_workload_runs.assert_called_once()

    @pytest.mark.parametrize(
        "error_code",
        [
            "ExpiredTokenException",
            "InvalidClientTokenId",
            "UnrecognizedClientException",
        ],
    )
    def test_sync_become_unhealthy_no_creds(self, error_code, mock_executor, monkeypatch):
        # Something has set the connection to unhealthy (tested elsewhere).
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        monkeypatch.setattr(mock_executor.log, "warning", mock.create_autospec(mock_executor.log.warning))
        mock_executor.attempt_workload_runs = mock.create_autospec(mock_executor.attempt_workload_runs)
        error_to_raise = ClientError({"Error": {"Code": error_code, "Message": "foobar"}}, "OperationName")
        mock_executor.sync_running_workloads = mock.create_autospec(
            mock_executor.sync_running_workloads, side_effect=error_to_raise
        )

        # sync should catch the error and handle it, setting connection to unhealthy.
        mock_executor.sync()
        assert not mock_executor.IS_BOTO_CONNECTION_HEALTHY
        mock_executor.sync_running_workloads.assert_called_once()
        mock_executor.attempt_workload_runs.assert_not_called()
        # Check that the substring "AWS credentials are either missing or expired" was logged.
        mock_executor.log.warning.assert_called_once()
        assert "AWS credentials are either missing or expired" in mock_executor.log.warning.call_args[0][0]

    def test_sync_exception(self, mock_executor, monkeypatch):
        # Something has set the connection to unhealthy (tested elsewhere)
        mock_executor.IS_BOTO_CONNECTION_HEALTHY = True
        monkeypatch.setattr(mock_executor.log, "exception", mock.create_autospec(mock_executor.log.exception))
        mock_executor.attempt_workload_runs = mock.create_autospec(mock_executor.attempt_workload_runs)
        mock_executor.sync_running_workloads = mock.create_autospec(
            mock_executor.sync_running_workloads, side_effect=Exception()
        )

        # sync should catch the error and log, don't kill scheduler by letting it raise up higher.
        mock_executor.sync()
        # Not a credentials error that we can tell, so connection stays healthy.
        assert mock_executor.IS_BOTO_CONNECTION_HEALTHY
        mock_executor.sync_running_workloads.assert_called_once()
        mock_executor.attempt_workload_runs.assert_not_called()
        # Check that the substring "AWS credentials are either missing or expired" was logged.
        mock_executor.log.exception.assert_called_once()
        assert "An error occurred while syncing workloads" in mock_executor.log.exception.call_args[0][0]

    def test_try_adopt_task_instances(self, mock_executor, mock_airflow_key):
        """Test that executor can adopt orphaned task instances from a SchedulerJob shutdown event."""
        # airflow_key_1 = mock_airflow_key()
        airflow_key_1 = TaskInstanceKey("a", "task_a", "c", 1, -1)
        ser_airflow_key_1 = json.dumps(airflow_key_1._asdict())
        # airflow_key_2 = mock_airflow_key()
        airflow_key_2 = TaskInstanceKey("a", "task_b", "c", 1, -1)
        ser_airflow_key_2 = json.dumps(airflow_key_2._asdict())

        orphaned_tasks = [
            mock.Mock(spec=TaskInstance),
            mock.Mock(spec=TaskInstance),
            mock.Mock(spec=TaskInstance),
        ]
        orphaned_tasks[0].external_executor_id = ser_airflow_key_1
        orphaned_tasks[1].external_executor_id = ser_airflow_key_2
        orphaned_tasks[
            2
        ].external_executor_id = None  # One orphaned task has no external_executor_id, not adopted.

        orphaned_tasks[0].key = airflow_key_1
        orphaned_tasks[1].key = airflow_key_2
        for task in orphaned_tasks:
            task.try_number = 1
            task.id = uuid4()

        not_adopted_tasks = mock_executor.try_adopt_task_instances(orphaned_tasks)

        # Two of the three tasks should be adopted.
        assert len(orphaned_tasks) - 1 == len(mock_executor.running_workloads)
        assert ser_airflow_key_1 in mock_executor.running_workloads

        assert mock_executor.running_workloads[ser_airflow_key_1] == (
            TaskInstanceUuid(orphaned_tasks[0].id)
            if mock_executor.supports_task_instance_uuid
            else airflow_key_1
        )
        assert ser_airflow_key_2 in mock_executor.running_workloads
        assert mock_executor.running_workloads[ser_airflow_key_2] == (
            TaskInstanceUuid(orphaned_tasks[1].id)
            if mock_executor.supports_task_instance_uuid
            else airflow_key_2
        )

        # The remaining one task is unable to be adopted.
        assert len(not_adopted_tasks) == 1
        assert not_adopted_tasks[0] == orphaned_tasks[2]

    @mock.patch.object(BaseExecutor, "fail", autospec=True)
    @mock.patch.object(BaseExecutor, "success", autospec=True)
    def test_end(self, success_mock, fail_mock, mock_executor, mock_airflow_key):
        """Test that executor can end successfully; waiting for all workloads to naturally exit."""
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        # First message is empty, so we loop again while waiting for workloads to finish.
        mock_executor.sqs_client.receive_message.side_effect = [
            {},
            {},
            {
                "Messages": [
                    {
                        "ReceiptHandle": "receipt_handle",
                        "Body": json.dumps(
                            {
                                "task_key": ser_airflow_key,
                                "return_code": 0,
                            }
                        ),
                    }
                ]
            },
        ]
        mock_executor.end(heartbeat_interval=0)
        # Assert that the sqs_client mock method receive_message was called exactly twice.
        assert mock_executor.sqs_client.receive_message.call_count == 3

        # Workload is not stored in active workers.
        assert len(mock_executor.running_workloads) == 0
        success_mock.assert_called_once()
        fail_mock.assert_not_called()
        assert mock_executor.sqs_client.delete_message.call_count == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test requires Airflow 3.3+")
    def test_legacy_adoption_callback_identifier(self, mock_executor, monkeypatch):
        """Retain the callback identifier fallback used by older Airflow versions."""
        monkeypatch.setattr(AwsLambdaExecutor, "supports_task_instance_uuid", False)
        callback_id = "callback_123"

        ti = mock.Mock(spec=TaskInstance)
        ti.external_executor_id = callback_id
        ti.try_number = 1

        not_adopted = mock_executor.try_adopt_task_instances([ti])

        assert len(mock_executor.running_workloads) == 1
        assert callback_id in mock_executor.running_workloads
        assert mock_executor.running_workloads[callback_id] == callback_id

        assert len(not_adopted) == 0

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(None, {}, id="without_team"),
            pytest.param(
                "team_a",
                {"team_name": "team_a"},
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_1_PLUS, reason="Multi-team support requires Airflow 3.1+"
                ),
            ),
        ],
    )
    @mock.patch.object(lambda_executor.Stats, "timer", autospec=True)
    def test_try_adopt_task_instances_emits_team_name_tag(
        self, mock_timer, mock_executor, team_name, expected_tags
    ):
        """Test that the adopt task instances duration metric is tagged with the team name."""
        mock_executor.team_name = team_name

        mock_executor.try_adopt_task_instances([])

        mock_timer.assert_called_once_with(
            "lambda_executor.adopt_task_instances.duration", tags=expected_tags
        )

    @mock.patch("airflow.providers.amazon.aws.executors.aws_lambda.lambda_executor.timezone", autospec=True)
    def test_end_timeout(self, mock_timezone, mock_executor, mock_airflow_key, monkeypatch):
        """Test that executor can end successfully; waiting for all workloads to naturally exit."""
        # Mock the sync method of the mock_executor object so we can count how many times it was called.
        mock_executor.sync = mock.create_autospec(mock_executor.sync)
        monkeypatch.setattr(mock_executor.log, "warning", mock.create_autospec(mock_executor.log.warning))
        current_time = timezone.utcnow()
        mock_timezone.utcnow.side_effect = [
            current_time,
            current_time,
            current_time + dt.timedelta(seconds=5),
            current_time + dt.timedelta(seconds=10),
        ]

        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key

        with conf_vars({(CONFIG_GROUP_NAME, AllLambdaConfigKeys.END_WAIT_TIMEOUT): "5"}):
            mock_executor.end(heartbeat_interval=0)

        # Workload is still stored in active workers.
        assert len(mock_executor.running_workloads) == 1
        assert mock_executor.sync.call_count == 2
        mock_executor.log.warning.assert_called_once_with(
            "Timed out waiting for workloads to finish. Some workloads may not be handled gracefully"
            " as the executor is force ending due to timeout."
        )

    def test_terminate(self, mock_executor, mock_airflow_key, monkeypatch):
        """Test that executor can terminate successfully."""
        airflow_key = mock_airflow_key()
        ser_airflow_key = json.dumps(airflow_key._asdict())

        mock_executor.running_workloads.clear()
        mock_executor.running_workloads[ser_airflow_key] = airflow_key
        monkeypatch.setattr(mock_executor.log, "warning", mock.create_autospec(mock_executor.log.warning))

        mock_executor.terminate()
        mock_executor.log.warning.assert_called_once_with(
            "Terminating Lambda executor. In-flight workloads cannot be stopped."
        )
        assert len(mock_executor.running_workloads) == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Multi-team support requires Airflow 3.1+")
    def test_team_config(self):
        """Test that the executor uses team-specific configuration when provided via self.conf."""
        from unittest.mock import patch

        # Team name to be used throughout.
        team_name = "team_a"
        # Patch environment to include two sets of configs for the Lambda executor. One that is related to a
        # team and one that is not. Then we will create two executors (one with a team and one without) and
        # ensure the correct configs are used.
        config_overrides = [
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.FUNCTION_NAME}", "global-function"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.QUEUE_URL}", "global-queue-url"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.DLQ_URL}", "global-dlq-url"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.QUALIFIER}", "global-qualifier"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.REGION_NAME}", "us-west-1"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.AWS_CONN_ID}", "aws_default"),
            (f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.MAX_INVOKE_ATTEMPTS}", "3"),
            (
                f"AIRFLOW__{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP}",
                "False",
            ),
            # Team Config
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.FUNCTION_NAME}",
                "team_a_function",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.QUEUE_URL}",
                "team_a_queue_url",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.DLQ_URL}",
                "team_a_dlq_url",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.QUALIFIER}",
                "team_a_qualifier",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.REGION_NAME}",
                "us-west-2",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.MAX_INVOKE_ATTEMPTS}",
                "5",
            ),
            (
                f"AIRFLOW__{team_name}___{CONFIG_GROUP_NAME}__{AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP}",
                "True",
            ),
        ]
        with patch("os.environ", {key.upper(): value for key, value in config_overrides}):
            # Create a team-specific executor.
            team_executor = AwsLambdaExecutor(team_name=team_name)

            assert team_executor.lambda_function_name == "team_a_function"
            assert team_executor.sqs_queue_url == "team_a_queue_url"
            assert team_executor.dlq_url == "team_a_dlq_url"
            assert team_executor.qualifier == "team_a_qualifier"
            assert team_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.MAX_INVOKE_ATTEMPTS) == "5"
            assert team_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.REGION_NAME) == "us-west-2"
            assert team_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.AWS_CONN_ID) == "aws_default"
            assert (
                team_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP)
                == "True"
            )

            # Now create an executor without a team and ensure the global configs are used.
            global_executor = AwsLambdaExecutor()

            assert global_executor.lambda_function_name == "global-function"
            assert global_executor.sqs_queue_url == "global-queue-url"
            assert global_executor.dlq_url == "global-dlq-url"
            assert global_executor.qualifier == "global-qualifier"
            assert global_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.MAX_INVOKE_ATTEMPTS) == "3"
            assert global_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.REGION_NAME) == "us-west-1"
            assert (
                global_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.AWS_CONN_ID) == "aws_default"
            )
            assert (
                global_executor.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP)
                == "False"
            )


@pytest.mark.skipif(not hasattr(BaseExecutor, "get_task_key"), reason="Requires executor UUID capability")
class TestTaskIdentity:
    @pytest.mark.parametrize(("native", "modern_queue"), [(True, True), (False, True), (False, False)])
    @pytest.mark.parametrize("success", [False, True])
    def test_task_results_preserve_submitted_identity(
        self, mock_executor, task_identity_workloads, monkeypatch, native, modern_queue, success
    ):
        monkeypatch.setattr(lambda_executor, "AIRFLOW_V_3_4_PLUS", modern_queue)
        if not native:
            monkeypatch.setattr(AwsLambdaExecutor, "supports_task_instance_uuid", False)
            task_identity_workloads[1].ti.try_number = 2
        keys = [TaskInstanceUuid(w.ti.id) if native else w.ti.key for w in task_identity_workloads]
        for workload in task_identity_workloads:
            mock_executor.queue_workload(workload, session=None)
        mock_executor._process_workloads(task_identity_workloads)
        assert mock_executor.running == set(keys)
        mock_executor.attempt_workload_runs()
        payloads = [
            json.loads(call.kwargs["Payload"]) for call in mock_executor.lambda_client.invoke.call_args_list
        ]
        first_key = str(keys[0]) if native else json.dumps(keys[0]._asdict())
        assert payloads[0]["task_key"] == first_key
        assert payloads[0]["task_key"] != payloads[1]["task_key"]
        mock_executor.get_event_buffer()
        mock_executor.sqs_client.receive_message.return_value = {
            "Messages": [
                {
                    "ReceiptHandle": "receipt",
                    "Body": json.dumps(
                        {
                            "task_key": first_key,
                            "return_code": 0 if success else 1,
                        }
                    ),
                }
            ]
        }
        mock_executor.process_queue(DEFAULT_QUEUE_URL)
        assert mock_executor.get_event_buffer() == {
            keys[0]: (
                TaskInstanceState.SUCCESS if success else TaskInstanceState.FAILED,
                None,
            )
        }
        assert mock_executor.running == {keys[1]}

    @pytest.mark.parametrize(
        "transport", ["uuid", "legacy", "mismatched_uuid", "mismatched_legacy", "invalid"]
    )
    def test_adoption_preserves_transport_identity(self, mock_executor, task_identity_workloads, transport):
        source = task_identity_workloads[0].ti
        ti = mock.Mock(
            spec=TaskInstance,
            id=source.id,
            key=source.key,
            state=TaskInstanceState.RUNNING,
            try_number=source.try_number,
            queue="default",
            executor_config={},
        )
        original_id = TaskInstanceUuid(ti.id)
        transport_key = {
            "uuid": str(ti.id),
            "legacy": json.dumps(ti.key._asdict()),
            "mismatched_uuid": str(uuid4()),
            "mismatched_legacy": json.dumps(ti.key.with_try_number(2)._asdict()),
            "invalid": "not-a-task-identity",
        }[transport]
        ti.external_executor_id = transport_key
        rejected = mock_executor.try_adopt_task_instances([ti])
        if transport.startswith("mismatched") or transport == "invalid":
            assert rejected == [ti]
            assert not mock_executor.running_workloads
            return
        assert rejected == []
        ti.id = uuid4()
        assert mock_executor.running_workloads == {transport_key: original_id}
        mock_executor.sqs_client.receive_message.return_value = {
            "Messages": [
                {
                    "ReceiptHandle": "receipt",
                    "Body": json.dumps(
                        {
                            "task_key": transport_key,
                            "return_code": 0,
                        }
                    ),
                }
            ]
        }
        mock_executor.process_queue(DEFAULT_QUEUE_URL)
        assert mock_executor.get_event_buffer() == {original_id: (TaskInstanceState.SUCCESS, None)}
        assert not mock_executor.running_workloads

    def test_legacy_adoption_preserves_coordinate_key(
        self, mock_executor, task_identity_workloads, monkeypatch
    ):
        monkeypatch.setattr(AwsLambdaExecutor, "supports_task_instance_uuid", False)
        source = task_identity_workloads[0].ti
        transport_key = json.dumps(source.key._asdict())
        ti = mock.Mock(
            spec=TaskInstance,
            id=source.id,
            key=source.key,
            state=TaskInstanceState.RUNNING,
            external_executor_id=transport_key,
        )
        assert mock_executor.try_adopt_task_instances([ti]) == []
        assert mock_executor.running_workloads == {transport_key: source.key}

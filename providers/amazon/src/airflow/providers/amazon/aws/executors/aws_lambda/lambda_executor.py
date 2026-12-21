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

import json
import os
import time
import warnings
from collections import OrderedDict, deque
from collections.abc import Sequence
from typing import TYPE_CHECKING, TypeAlias, cast
from uuid import UUID

from boto3.session import NoCredentialsError
from botocore.utils import ClientError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.executors.base_executor import BaseExecutor
from airflow.models.taskinstancekey import TaskInstanceKey
from airflow.providers.amazon.aws.executors.aws_lambda.utils import (
    CONFIG_GROUP_NAME,
    INVALID_CREDENTIALS_EXCEPTIONS,
    AllLambdaConfigKeys,
    CommandType,
    LambdaQueuedTask,
)
from airflow.providers.amazon.aws.executors.utils.exponential_backoff_retry import (
    calculate_next_attempt_delay,
    exponential_backoff_retry,
)
from airflow.providers.amazon.aws.hooks.lambda_function import LambdaHook
from airflow.providers.amazon.aws.hooks.sqs import SqsHook
from airflow.providers.amazon.version_compat import (
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.providers.common.compat.sdk import AirflowException, Stats, timezone
from airflow.utils.helpers import prune_dict

if AIRFLOW_V_3_3_PLUS:
    from airflow.models.callback import CallbackKey

if AIRFLOW_V_3_4_PLUS:
    from airflow.executors.workloads.base import WorkloadType

    _SUPPORTED_WORKLOAD_TYPES = frozenset(
        {WorkloadType.EXECUTE_TASK, WorkloadType.EXECUTE_CALLBACK, WorkloadType.TEST_CONNECTION}
    )

if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid

if hasattr(BaseExecutor, "supports_routed_callbacks"):
    from airflow.executors.workloads.callback import CallbackFetchMethod, CallbackLaunchUnconfirmed
    from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.executors import workloads
    from airflow.models.callback import ExecutorCallback
    from airflow.models.taskinstance import TaskInstance

    if AIRFLOW_V_3_3_PLUS:
        from airflow.executors.workloads.types import WorkloadKey as _WorkloadKey

        WorkloadKey: TypeAlias = _WorkloadKey
    else:
        WorkloadKey: TypeAlias = TaskInstanceKey  # type: ignore[no-redef, misc]


# Allow for Lambda's asynchronous retries before SQS's maximum 14-day message retention.
_RELEASED_CALLBACK_RETENTION = 15 * 24 * 60 * 60
# Once Lambda's async delivery and runtime windows pass, retain ownership for late SQS messages
# but only poll while other work is active.
_RELEASED_CALLBACK_POLL_WINDOW = (6 * 60 + 15) * 60
_CALLBACK_KEY_PREFIX = "callback:"


class AwsLambdaExecutor(BaseExecutor):
    """
    An Airflow Executor that submits workloads (tasks and callbacks) to AWS Lambda asynchronously.

    When execute_async() is called, the executor invokes a specified AWS Lambda function (asynchronously)
    with a payload that includes the workload command and a unique workload key.

    The Lambda function writes its result directly to an SQS queue, which is then polled by this executor
    to update workload state in Airflow.
    """

    supports_multi_team: bool = True
    supports_routed_callbacks: bool = True
    supports_task_instance_uuid = hasattr(BaseExecutor, "get_task_key")
    if AIRFLOW_V_3_4_PLUS:
        supported_workload_types: frozenset[WorkloadType] = _SUPPORTED_WORKLOAD_TYPES
    elif AIRFLOW_V_3_3_PLUS:
        supports_callbacks: bool = True
        supports_connection_test: bool = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.pending_workloads: deque = deque()
        self.running_workloads: dict[str, WorkloadKey] = {}
        self._released_callbacks: OrderedDict[str, float] = OrderedDict()
        self._unconfirmed_callbacks: set[str] = set()
        # The scheduler routes a replacement for a routed callback that fails before it starts, so these
        # are not invoked again here.
        self._routed_callback_keys: set[CallbackKey] = set()

        # Check if self has the ExecutorConf set on the self.conf attribute, and if not, set it to the global
        # configuration object. This allows the changes to be backwards compatible with older versions of
        # Airflow.
        # Can be removed when minimum supported provider version is equal to the version of core airflow
        # which introduces multi-team configuration.
        if not hasattr(self, "conf"):
            from airflow.providers.common.compat.sdk import conf

            self.conf = conf
        # TODO: Remove this fallback once the min Airflow version for providers is >= 3.1
        # (BaseExecutor.team_name is always defined from Airflow 3.1 onward).
        if not hasattr(self, "team_name"):
            self.team_name = None
        self.lambda_function_name = self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.FUNCTION_NAME)
        self.sqs_queue_url = self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.QUEUE_URL)
        self.dlq_url = self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.DLQ_URL)
        self.qualifier = self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.QUALIFIER, fallback=None)
        # Maximum number of retries to invoke Lambda.
        self.max_invoke_attempts = self.conf.get(
            CONFIG_GROUP_NAME,
            AllLambdaConfigKeys.MAX_INVOKE_ATTEMPTS,
        )

        self.attempts_since_last_successful_connection = 0
        self.IS_BOTO_CONNECTION_HEALTHY = False
        self.load_connections(check_connection=False)

    @property
    def pending_tasks(self) -> deque:
        """Deprecated: use pending_workloads."""
        return self.pending_workloads

    @property
    def running_tasks(self) -> dict[str, WorkloadKey]:
        """Deprecated: use running_workloads."""
        return self.running_workloads

    def start(self):
        """Call this when the Executor is run for the first time by the scheduler."""
        check_health = self.conf.getboolean(CONFIG_GROUP_NAME, AllLambdaConfigKeys.CHECK_HEALTH_ON_STARTUP)

        if not check_health:
            return

        self.log.info("Starting Lambda Executor and determining health...")
        try:
            self.check_health()
        except AirflowException:
            self.log.error("Stopping the Airflow Scheduler from starting until the issue is resolved.")
            raise

    def check_health(self):
        """
        Check the health of the Lambda and SQS connections.

        For lambda: Use get_function to test if the lambda connection works and the function can be
        described.
        For SQS: Use get_queue_attributes is used as a close analog to describe to test if the SQS
        connection is working.
        """
        self.IS_BOTO_CONNECTION_HEALTHY = False

        def _check_queue(queue_url):
            sqs_get_queue_attrs_response = self.sqs_client.get_queue_attributes(
                QueueUrl=queue_url, AttributeNames=["ApproximateNumberOfMessages"]
            )
            approx_num_msgs = sqs_get_queue_attrs_response.get("Attributes").get(
                "ApproximateNumberOfMessages"
            )
            self.log.info(
                "SQS connection is healthy and queue %s is present with %s messages.",
                queue_url,
                approx_num_msgs,
            )

        self.log.info("Checking Lambda and SQS connections")
        try:
            # Check Lambda health.
            lambda_get_response = self.lambda_client.get_function(FunctionName=self.lambda_function_name)
            if self.lambda_function_name not in lambda_get_response["Configuration"]["FunctionName"]:
                raise AirflowException(f"Lambda function {self.lambda_function_name} not found.")
            self.log.info(
                "Lambda connection is healthy and function %s is present.", self.lambda_function_name
            )

            # Check SQS results queue.
            _check_queue(self.sqs_queue_url)
            # Check SQS dead letter queue.
            _check_queue(self.dlq_url)

            # If we reach this point, both connections are healthy and all resources are present.
            self.IS_BOTO_CONNECTION_HEALTHY = True
        except Exception:
            self.log.exception("Lambda Executor health check failed")
            raise AirflowException(
                "The Lambda executor will not be able to run Airflow tasks until the issue is addressed."
            )

    def load_connections(self, check_connection: bool = True):
        """
        Retrieve the AWS connection via Hooks to leverage the Airflow connection system.

        :param check_connection: If True, check the health of the connection after loading it.
        """
        self.log.info("Loading Connections")
        aws_conn_id = self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.AWS_CONN_ID)
        region_name = self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.REGION_NAME, fallback=None)
        self.sqs_client = SqsHook(aws_conn_id=aws_conn_id, region_name=region_name).conn
        self.lambda_client = LambdaHook(aws_conn_id=aws_conn_id, region_name=region_name).conn

        self.attempts_since_last_successful_connection += 1
        self.last_connection_reload = timezone.utcnow()

        if check_connection:
            self.check_health()
            self.attempts_since_last_successful_connection = 0

    def sync(self):
        """
        Sync the executor with the current state of workloads.

        Check in on currently running tasks and callbacks and attempt to run any new workloads that have been queued.
        """
        if not self.IS_BOTO_CONNECTION_HEALTHY:
            exponential_backoff_retry(
                self.last_connection_reload,
                self.attempts_since_last_successful_connection,
                self.load_connections,
            )
            if not self.IS_BOTO_CONNECTION_HEALTHY:
                return
        try:
            self.sync_running_workloads()
            self.attempt_workload_runs()
        except (ClientError, NoCredentialsError) as error:
            error_code = error.response["Error"]["Code"]
            if error_code in INVALID_CREDENTIALS_EXCEPTIONS:
                self.IS_BOTO_CONNECTION_HEALTHY = False
                self.log.warning(
                    "AWS credentials are either missing or expired: %s.\nRetrying connection", error
                )
        except Exception:
            self.log.exception("An error occurred while syncing workloads.")

    if not AIRFLOW_V_3_1_PLUS:

        def queue_workload(self, workload: workloads.All, session: Session | None) -> None:
            from airflow.executors import workloads

            if not isinstance(workload, workloads.ExecuteTask):
                raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")
            self.queued_tasks[workload.ti.key] = workload

    def _process_workloads(self, workload_items: Sequence[workloads.All]) -> None:
        from airflow.executors import workloads

        for workload in workload_items:
            queue: str | None
            key: WorkloadKey
            command: CommandType
            if isinstance(workload, workloads.ExecuteTask):
                command = [workload]
                key = self.get_task_key(workload.ti) if self.supports_task_instance_uuid else workload.ti.key
                queue = workload.ti.queue
                executor_config = workload.ti.executor_config or {}

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.EXECUTE_TASK][key]
                else:
                    del self.queued_tasks[key]

                self.execute_async(
                    key=key,
                    command=command,
                    queue=queue,
                    executor_config=executor_config,
                )

                self.running.add(key)
                continue

            if AIRFLOW_V_3_3_PLUS and isinstance(workload, workloads.ExecuteCallback):
                command = [workload]
                key = workload.callback.key
                queue = None

                if isinstance(workload.callback.data, dict) and "queue" in workload.callback.data:
                    queue = workload.callback.data["queue"]

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.EXECUTE_CALLBACK][key]
                else:
                    del self.queued_callbacks[key]

                if (
                    hasattr(BaseExecutor, "supports_routed_callbacks")
                    and workload.callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE
                ):
                    self._routed_callback_keys.add(key)
                self.execute_async(
                    key=key,
                    command=command,
                    queue=queue,
                    executor_config=getattr(workload, "executor_config", None),
                )

                self.running.add(key)
                continue

            if AIRFLOW_V_3_3_PLUS and isinstance(workload, workloads.TestConnection):
                key = workload.key

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.TEST_CONNECTION][key]
                else:
                    del self.queued_connection_tests[key]  # type: ignore[attr-defined]

                self.execute_async(key=key, command=[workload], queue=workload.queue)
                self.running.add(key)
                continue

            raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")

    def fail_connection_test(self, key) -> None:
        # ``running_workloads`` keeps the key: the result message of an already invoked function is
        # only deleted from the queue when its key is still known.
        self.pending_workloads = deque(pending for pending in self.pending_workloads if pending.key != key)
        super().fail_connection_test(key)

    def execute_async(
        self,
        key: WorkloadKey,
        command: CommandType,
        queue=None,
        executor_config=None,
    ):
        """
        Save the workload to be executed in the next sync by inserting the commands into a queue.

        :param key: Task UUID (coordinate key on older Airflow versions) or callback identifier.
        :param command: The workload command or serialized shell command to execute.
        :param executor_config:  (Unused) to keep the same signature as the base.
        :param queue: (Unused) to keep the same signature as the base.
        """
        if len(command) == 1:
            from airflow.executors import workloads

            workload = command[0]

            if AIRFLOW_V_3_3_PLUS:
                if not isinstance(
                    workload, (workloads.ExecuteTask, workloads.ExecuteCallback, workloads.TestConnection)
                ):
                    raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")
            else:
                if not isinstance(workload, workloads.ExecuteTask):
                    raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")

            ser_input = workload.model_dump_json()

            command = [
                "python",
                "-m",
                "airflow.sdk.execution_time.execute_workload",
                "--json-string",
                ser_input,
            ]

        self.pending_workloads.append(
            LambdaQueuedTask(
                key, command, queue if queue else "", executor_config or {}, 1, timezone.utcnow()
            )
        )

    def attempt_workload_runs(self):
        """
        Attempt to run workloads that are queued in the pending_workloads.

        Each workload is submitted to AWS Lambda with a payload containing the workload key and command.
        The workload key is used to track the workload's state in Airflow.
        """
        queue_len = len(self.pending_workloads)
        for _ in range(queue_len):
            workload_to_run = self.pending_workloads.popleft()
            workload_key = workload_to_run.key
            cmd = workload_to_run.command
            attempt_number = workload_to_run.attempt_number
            failure_reasons = []

            try:
                ser_workload_key = json.dumps(workload_key._asdict())
            except AttributeError:
                ser_workload_key = str(workload_key)
                if AIRFLOW_V_3_3_PLUS and isinstance(workload_key, CallbackKey):
                    ser_workload_key = f"{_CALLBACK_KEY_PREFIX}{ser_workload_key}"

            payload = {
                "task_key": ser_workload_key,
                "command": cmd,
                "executor_config": workload_to_run.executor_config,
            }
            if timezone.utcnow() < workload_to_run.next_attempt_time:
                self.pending_workloads.append(workload_to_run)
                continue

            self.log.info(
                "Submitting workload %s to Lambda function %s", workload_key, self.lambda_function_name
            )

            try:
                invoke_kwargs = {
                    "FunctionName": self.lambda_function_name,
                    "InvocationType": "Event",
                    "Payload": json.dumps(payload),
                }
                if self.qualifier:
                    invoke_kwargs["Qualifier"] = self.qualifier
                response = self.lambda_client.invoke(**invoke_kwargs)
            except NoCredentialsError:
                self.pending_workloads.append(workload_to_run)
                raise
            except ClientError as e:
                error_code = e.response["Error"]["Code"]
                if error_code in INVALID_CREDENTIALS_EXCEPTIONS:
                    self.pending_workloads.append(workload_to_run)
                    raise
                failure_reasons.append(str(e))
            except Exception as e:
                # Failed to even get a response back from the Boto3 API or something else went
                # wrong.  For any possible failure we want to add the exception reasons to the
                # failure list so that it is logged to the user and most importantly the task is
                # added back to the pending list to be retried later.
                failure_reasons.append(str(e))

            if failure_reasons:
                if workload_key in self._routed_callback_keys:
                    reasons_str = ", ".join(failure_reasons)
                    self.log.error(
                        "Lambda could not invoke callback %s. Reasons: %s", workload_key, reasons_str
                    )
                    self._report_unconfirmed_callback(workload_key, ser_workload_key, reasons_str)
                # Make sure the number of attempts does not exceed max invoke attempts.
                elif int(attempt_number) < int(self.max_invoke_attempts):
                    workload_to_run.attempt_number += 1
                    workload_to_run.next_attempt_time = timezone.utcnow() + calculate_next_attempt_delay(
                        attempt_number
                    )
                    self.pending_workloads.append(workload_to_run)
                else:
                    reasons_str = ", ".join(failure_reasons)
                    self.log.error(
                        "Lambda invoke %s has failed a maximum of %s times. Marking as failed. Reasons: %s",
                        workload_key,
                        attempt_number,
                        reasons_str,
                    )
                    self.log_task_event(
                        event="lambda invoke failure",
                        ti_key=workload_key,
                        extra=(
                            f"Workload could not be queued after {attempt_number} attempts. "
                            f"Marking as failed. Reasons: {reasons_str}"
                        ),
                    )
                    if hasattr(BaseExecutor, "supports_routed_callbacks") and isinstance(
                        workload_key, CallbackKey
                    ):
                        self._report_unconfirmed_callback(workload_key, ser_workload_key, reasons_str)
                    else:
                        self.fail(workload_key)
            else:
                status_code = response.get("StatusCode")
                self.log.info("Invoked Lambda for workload %s with status %s", workload_key, status_code)
                self.running_workloads[ser_workload_key] = workload_key
                # Add the serialized workload key as the info, this will be assigned on the ti as the external_executor_id.
                self.running_state(workload_key, ser_workload_key)

    def attempt_task_runs(self):
        """Use attempt_workload_runs as attempt_task_runs is deprecated."""
        warnings.warn(
            "attempt_task_runs is deprecated, use attempt_workload_runs instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return self.attempt_workload_runs()

    def _report_unconfirmed_callback(self, key: CallbackKey, transport_key: str, reason: str) -> None:
        # AWS identifies the invocation by callback ID. A different invocation may have exchanged
        # the token, so the scheduler must check admission before settling the logical callback.
        self.running_workloads[transport_key] = key
        self._unconfirmed_callbacks.add(transport_key)
        self.change_state(
            key, CallbackState.FAILED, info=CallbackLaunchUnconfirmed(reason), remove_running=False
        )

    def change_state(self, key, state, info=None, remove_running=True) -> None:
        if remove_running:
            self._routed_callback_keys.discard(key)
        super().change_state(key, state, info, remove_running)

    def release_callback(self, key: CallbackKey) -> None:
        """Release a settled callback's slot, retaining ownership of any late Lambda result."""
        self._forget_callback(key)
        super().release_callback(key)

    def revoke_callback(self, *, callback: ExecutorCallback) -> None:
        """
        Stop invoking a callback that never started, and stop tracking it.

        Lambda cannot stop an asynchronous invocation, but the scheduler revokes only a callback it
        fails while still queued, so ``/run`` refuses any invocation of it.
        """
        key = callback.key
        self._forget_callback(key)
        self.executor_queues[WorkloadType.EXECUTE_CALLBACK].pop(key, None)
        self.running.discard(key)

    def _forget_callback(self, key: CallbackKey) -> None:
        self._routed_callback_keys.discard(key)
        self.pending_workloads = deque(task for task in self.pending_workloads if task.key != key)
        # A terminal API report can precede the Lambda result. Keep ownership until SQS acknowledges it.
        for transport_key, workload_key in list(self.running_workloads.items()):
            if workload_key == key:
                self._released_callbacks[transport_key] = time.monotonic()
                del self.running_workloads[transport_key]
                self._unconfirmed_callbacks.discard(transport_key)

    def sync_running_workloads(self):
        """
        Poll the SQS queue for messages indicating workload completion.

        Each message is expected to contain a JSON payload with 'task_key' and 'return_code'.
        Based on the return code, update the workload state accordingly.
        """
        now = time.monotonic()
        while self._released_callbacks:
            released_at = next(iter(self._released_callbacks.values()))
            if now - released_at < _RELEASED_CALLBACK_RETENTION:
                break
            self._released_callbacks.popitem(last=False)

        if not self.running_workloads:
            last_release = next(reversed(self._released_callbacks.values()), None)
            if last_release is None or now - last_release >= _RELEASED_CALLBACK_POLL_WINDOW:
                self.log.debug("No running workloads or recent callback releases to process.")
                return

        self.process_queue(self.sqs_queue_url)
        if self.dlq_url and (self.running_workloads or self._released_callbacks):
            self.process_queue(self.dlq_url)

    def sync_running_tasks(self):
        """Use sync_running_workloads as sync_running_tasks is deprecated."""
        warnings.warn(
            "sync_running_tasks is deprecated, use sync_running_workloads instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return self.sync_running_workloads()

    def process_queue(self, queue_url: str):
        """
        Poll the SQS queue for messages indicating workload completion.

        Each message is expected to contain a JSON payload with 'task_key' and 'return_code'.

        Based on the return code, update the workload state accordingly.
        """
        response = self.sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
        )

        # Pagination? Maybe we don't need it. But we don't always delete messages after viewing them so we
        # could possibly accumulate a lot of messages in the queue and get stuck if we don't read bigger
        # chunks and paginate.
        messages = response.get("Messages", [])
        # The keys that we validate in the messages below will be different depending on whether or not
        # the message is from the dead letter queue or the main results queue.
        message_keys = ("return_code", "task_key")
        if messages and queue_url == self.dlq_url:
            self.log.warning("%d messages received from the dead letter queue", len(messages))
            message_keys = ("command", "task_key")

        for message in messages:
            delete_message = False
            receipt_handle = message["ReceiptHandle"]
            try:
                body = json.loads(message["Body"])
            except json.JSONDecodeError:
                self.log.warning(
                    "Received a message from the queue that could not be parsed as JSON: %s",
                    message["Body"],
                )
                delete_message = True
            # If the message is not already marked for deletion, check if it has the required keys.
            if not delete_message and not all(key in body for key in message_keys):
                self.log.warning(
                    "Message is not formatted correctly, %s and/or %s are missing: %s", *message_keys, body
                )
                delete_message = True
            if delete_message:
                self.log.warning("Deleting the message to avoid processing it again.")
                self.sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
                continue
            return_code = body.get("return_code")
            ser_task_key = body.get("task_key")
            if (
                hasattr(BaseExecutor, "supports_routed_callbacks")
                and queue_url != self.dlq_url
                and return_code == os.EX_TEMPFAIL
                and isinstance(ser_task_key, str)
                and (
                    ser_task_key.startswith(_CALLBACK_KEY_PREFIX)
                    or ser_task_key in self._released_callbacks
                    or (
                        AIRFLOW_V_3_3_PLUS
                        and isinstance(self.running_workloads.get(ser_task_key), CallbackKey)
                    )
                )
            ):
                # Any scheduler may acknowledge this delivery, even after the original worker reported.
                # It conveys no outcome and must leave ownership of the original invocation intact.
                self.sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
                continue
            if ser_task_key in self._released_callbacks:
                self.sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
                if (
                    ser_task_key.startswith(_CALLBACK_KEY_PREFIX)
                    and return_code == 0
                    and queue_url != self.dlq_url
                ):
                    del self._released_callbacks[ser_task_key]
                continue
            # Fetch the real task key from the running_workloads dict, using the serialized task key.
            try:
                workload_key = self.running_workloads[ser_task_key]
            except KeyError:
                self.log.debug(
                    "Received workload %s from the queue which is not found in running workloads, it is likely "
                    "from another Lambda Executor sharing this queue or might be a stale message that needs "
                    "deleting manually. Marking the message as visible again.",
                    ser_task_key,
                )
                # Mark workload as visible again in SQS so that another executor can pick it up.
                self.sqs_client.change_message_visibility(
                    QueueUrl=queue_url,
                    ReceiptHandle=receipt_handle,
                    VisibilityTimeout=0,
                )
                continue

            if (
                hasattr(BaseExecutor, "supports_routed_callbacks")
                and isinstance(workload_key, CallbackKey)
                and (return_code != 0 or queue_url == self.dlq_url)
            ):
                reason = (
                    "Lambda delivered the callback invocation to its dead-letter queue"
                    if queue_url == self.dlq_url
                    else f"Lambda callback invocation exited with code {return_code}"
                )
                self._report_unconfirmed_callback(workload_key, ser_task_key, reason)
            elif workload_key:
                if return_code == 0:
                    self.success(workload_key)
                    self.log.info(
                        "Successful Lambda invocation for workload %s received from SQS queue.",
                        workload_key,
                    )
                else:
                    self.fail(workload_key)
                    if queue_url == self.dlq_url and return_code is None:
                        self.log.error(
                            "DLQ message received: Lambda invocation for workload %s was unable to "
                            "successfully execute. This likely indicates a Lambda-level failure "
                            "(timeout, memory limit, crash, etc.).",
                            workload_key,
                        )
                    else:
                        self.log.debug(
                            "Lambda invocation for workload %s returned a non-zero exit code %s",
                            workload_key,
                            return_code,
                        )

                # Remove the workload from the tracking mapping.
                self.running_workloads.pop(ser_task_key)
                self._unconfirmed_callbacks.discard(ser_task_key)
                if (
                    AIRFLOW_V_3_3_PLUS
                    and isinstance(workload_key, CallbackKey)
                    and not ser_task_key.startswith(_CALLBACK_KEY_PREFIX)
                ):
                    # Legacy callback transport keys look like task UUIDs once their owner is gone.
                    self._released_callbacks[ser_task_key] = time.monotonic()

            # Delete the message from the queue.
            self.sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)

    def try_adopt_task_instances(self, tis: Sequence[TaskInstance]) -> Sequence[TaskInstance]:
        """
        Adopt task instances which have an external_executor_id (the serialized workload key).

        Preserve the exact external_executor_id used in SQS messages, including coordinate keys
        submitted before upgrading to an Airflow version with UUID executor-key support.

        Anything that is not adopted will be cleared by the scheduler and becomes eligible for re-scheduling.

        :param tis: The task instances to adopt.
        """
        with Stats.timer(
            "lambda_executor.adopt_task_instances.duration", tags=prune_dict({"team_name": self.team_name})
        ):
            adopted_tis: list[TaskInstance] = []
            workload_key: WorkloadKey

            if serialized_workload_keys := [
                (ti, ti.external_executor_id) for ti in tis if ti.external_executor_id
            ]:
                for ti, ser_workload_key in serialized_workload_keys:
                    if self.supports_task_instance_uuid:
                        try:
                            task_id = UUID(ser_workload_key)
                        except ValueError:
                            try:
                                legacy_key = TaskInstanceKey.from_dict(json.loads(ser_workload_key))
                            except (ValueError, KeyError, TypeError):
                                self.log.warning(
                                    "Cannot adopt task with invalid identity %s", ser_workload_key
                                )
                                continue
                            if legacy_key != ti.key:
                                self.log.warning(
                                    "Cannot adopt task with mismatched identity %s", ser_workload_key
                                )
                                continue
                            workload_key = self.get_task_key(ti)
                        else:
                            if task_id != ti.id:
                                self.log.warning(
                                    "Cannot adopt task with mismatched identity %s", ser_workload_key
                                )
                                continue
                            workload_key = TaskInstanceUuid(task_id)
                    else:
                        try:
                            data = json.loads(ser_workload_key)
                            workload_key = TaskInstanceKey.from_dict(data)
                        except (json.JSONDecodeError, KeyError, TypeError) as e:
                            self.log.warning(
                                "Failed to deserialize workload_key '%s' (%s); "
                                "skipping deserialization and treating as callback id.",
                                ser_workload_key,
                                str(e),
                            )
                            workload_key = cast("WorkloadKey", ser_workload_key)

                    self.running_workloads[ser_workload_key] = workload_key
                    adopted_tis.append(ti)

            if adopted_tis:
                tasks = [f"{task} in state {task.state}" for task in adopted_tis]
                task_instance_str = "\n\t".join(tasks)
                self.log.info(
                    "Adopted the following %d tasks from a dead executor:\n\t%s",
                    len(adopted_tis),
                    task_instance_str,
                )

            not_adopted_tis = [ti for ti in tis if ti not in adopted_tis]
            return not_adopted_tis

    def end(self, heartbeat_interval=10):
        """
        End execution. Poll until all outstanding workloads are marked as completed.

        This is a blocking call and async Lambda workloads cannot be cancelled, so this will wait until
        all workloads are either completed or the timeout is reached.

        :param heartbeat_interval: The interval in seconds to wait between checks for workload completion.
        """
        self.log.info("Received signal to end, waiting for outstanding workloads to finish.")
        time_to_wait = int(
            self.conf.get(CONFIG_GROUP_NAME, AllLambdaConfigKeys.END_WAIT_TIMEOUT, fallback="0")
        )
        start_time = timezone.utcnow()
        while True:
            if time_to_wait:
                current_time = timezone.utcnow()
                elapsed_time = (current_time - start_time).total_seconds()
                if elapsed_time > time_to_wait:
                    self.log.warning(
                        "Timed out waiting for workloads to finish. Some workloads may not be handled gracefully"
                        " as the executor is force ending due to timeout."
                    )
                    break
            self.sync()
            # Only the scheduler loop releases callbacks held after an unconfirmed launch, and it has
            # stopped by now.
            outstanding = self.running_workloads.keys() - self._unconfirmed_callbacks
            if not outstanding:
                self.log.info("All workloads completed; executor ending.")
                break
            self.log.info("Waiting for %d workload(s) to complete.", len(outstanding))
            time.sleep(heartbeat_interval)

    def terminate(self):
        """Get called when the daemon receives a SIGTERM."""
        self.log.warning("Terminating Lambda executor. In-flight workloads cannot be stopped.")

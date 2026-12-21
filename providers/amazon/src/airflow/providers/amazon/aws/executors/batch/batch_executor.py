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

"""AWS Batch Executor. Each Airflow workload gets delegated out to an AWS Batch Job."""

from __future__ import annotations

import os
import time
from collections import deque
from collections.abc import Sequence
from copy import deepcopy
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError, NoCredentialsError

from airflow.executors.base_executor import BaseExecutor
from airflow.providers.amazon.aws.executors.utils.exponential_backoff_retry import (
    calculate_next_attempt_delay,
    exponential_backoff_retry,
)
from airflow.providers.amazon.aws.hooks.batch_client import BatchClientHook
from airflow.providers.amazon.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.providers.common.compat.sdk import AirflowException, Stats, timezone
from airflow.utils.helpers import merge_dicts, prune_dict

if AIRFLOW_V_3_3_PLUS:
    from airflow.models.callback import CallbackKey

if AIRFLOW_V_3_4_PLUS:
    from airflow.executors.workloads.base import WorkloadType

    _SUPPORTED_WORKLOAD_TYPES = frozenset(
        {WorkloadType.EXECUTE_TASK, WorkloadType.EXECUTE_CALLBACK, WorkloadType.TEST_CONNECTION}
    )

if hasattr(BaseExecutor, "supports_routed_callbacks"):
    from airflow.executors.workloads.callback import CallbackFetchMethod, CallbackLaunchUnconfirmed
    from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.executors import workloads
    from airflow.models.callback import ExecutorCallback
    from airflow.models.taskinstance import TaskInstance
    from airflow.providers.amazon.aws.executors.batch.utils import BatchJobWorkloadKey


from airflow.providers.amazon.aws.executors.batch.boto_schema import (
    BatchDescribeJobsResponseSchema,
    BatchSubmitJobResponseSchema,
)
from airflow.providers.amazon.aws.executors.batch.utils import (
    CONFIG_DEFAULTS,
    CONFIG_GROUP_NAME,
    AllBatchConfigKeys,
    BatchJob,
    BatchJobCollection,
    BatchQueuedJob,
)
from airflow.utils.state import State

CommandType = Sequence[str]
ExecutorConfigType = dict[str, Any]

INVALID_CREDENTIALS_EXCEPTIONS = [
    "ExpiredTokenException",
    "InvalidClientTokenId",
    "UnrecognizedClientException",
]


class AwsBatchExecutor(BaseExecutor):
    """
    The Airflow Scheduler creates a shell command, and passes it to the executor.

    This Batch Executor simply runs said airflow command in a resource provisioned and managed
    by AWS Batch. It then periodically checks in with the launched jobs (via job-ids) to
    determine the status.
    The `submit_job_kwargs` is a dictionary that should match the kwargs for the
    SubmitJob definition per AWS' documentation (see below).
    For maximum flexibility, individual tasks can specify `executor_config` as a dictionary, with keys that
    match the request syntax for the SubmitJob definition per AWS' documentation (see link below). The
    `executor_config` will update the `submit_job_kwargs` dictionary when calling the task. This allows
    individual jobs to specify CPU, memory, GPU, env variables, etc.
    Prerequisite: proper configuration of Boto3 library
    .. seealso:: https://boto3.amazonaws.com/v1/documentation/api/latest/guide/configuration.html for
    authentication and access-key management. You can store an environmental variable, setup aws config from
    console, or use IAM roles.
    .. seealso:: https://docs.aws.amazon.com/batch/latest/APIReference/API_SubmitJob.html for an
    Airflow TaskInstance's executor_config.
    """

    supports_multi_team: bool = True
    supports_routed_callbacks: bool = True
    supports_task_instance_uuid = hasattr(BaseExecutor, "get_task_key")
    if AIRFLOW_V_3_4_PLUS:
        supported_workload_types: frozenset[WorkloadType] = _SUPPORTED_WORKLOAD_TYPES
    elif AIRFLOW_V_3_3_PLUS:
        supports_callbacks: bool = True
        supports_connection_test: bool = True

    # AWS only allows a maximum number of JOBs in the describe_jobs function
    DESCRIBE_JOBS_BATCH_SIZE = 99

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.active_workers = BatchJobCollection()
        self.pending_jobs: deque = deque()
        # The scheduler routes a replacement for a routed callback that fails before it starts, so these
        # are not submitted again here.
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
        self.attempts_since_last_successful_connection = 0
        self.load_batch_connection(check_connection=False)
        self.IS_BOTO_CONNECTION_HEALTHY = False
        self.submit_job_kwargs = self._load_submit_kwargs()

        # Maximum number of retries to submit a Batch job.
        self.max_submit_job_attempts = self.conf.get(
            CONFIG_GROUP_NAME,
            AllBatchConfigKeys.MAX_SUBMIT_JOB_ATTEMPTS,
            fallback=CONFIG_DEFAULTS[AllBatchConfigKeys.MAX_SUBMIT_JOB_ATTEMPTS],
        )

    if not AIRFLOW_V_3_1_PLUS:

        def queue_workload(self, workload: workloads.All, session: Session | None) -> None:
            from airflow.executors import workloads

            if not isinstance(workload, workloads.ExecuteTask):
                raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")
            self.queued_tasks[workload.ti.key] = workload

    def _process_workloads(self, workload_items: Sequence[workloads.All]) -> None:
        from airflow.executors import workloads

        for workload in workload_items:
            if isinstance(workload, workloads.ExecuteTask):
                task_command = [workload]
                task_key = (
                    self.get_task_key(workload.ti) if self.supports_task_instance_uuid else workload.ti.key
                )
                queue = workload.ti.queue
                executor_config = workload.ti.executor_config or {}

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.EXECUTE_TASK][task_key]
                else:
                    del self.queued_tasks[task_key]
                self.execute_async(
                    key=task_key,
                    command=task_command,  # type: ignore[arg-type]
                    queue=queue,
                    executor_config=executor_config,
                )
                self.running.add(task_key)
            elif AIRFLOW_V_3_3_PLUS and isinstance(workload, workloads.ExecuteCallback):
                callback_command = [workload]
                callback_key = workload.callback.key
                queue = None
                if isinstance(workload.callback.data, dict) and "queue" in workload.callback.data:
                    queue = workload.callback.data["queue"]

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.EXECUTE_CALLBACK][callback_key]
                else:
                    del self.queued_callbacks[callback_key]
                if (
                    hasattr(BaseExecutor, "supports_routed_callbacks")
                    and workload.callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE
                ):
                    self._routed_callback_keys.add(callback_key)
                self.execute_async(
                    key=callback_key,
                    command=callback_command,  # type: ignore[arg-type]
                    queue=queue,
                    executor_config=getattr(workload, "executor_config", None),
                )
                self.running.add(callback_key)
            elif AIRFLOW_V_3_3_PLUS and isinstance(workload, workloads.TestConnection):
                connection_test_command = [workload]
                connection_test_key = workload.key

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.TEST_CONNECTION][connection_test_key]
                else:
                    del self.queued_connection_tests[connection_test_key]  # type: ignore[attr-defined]
                self.execute_async(
                    key=connection_test_key,
                    command=connection_test_command,  # type: ignore[arg-type]
                    queue=workload.queue,
                )
                self.running.add(connection_test_key)
            else:
                raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")

    def fail_connection_test(self, key) -> None:
        self.pending_jobs = deque(batch_job for batch_job in self.pending_jobs if batch_job.key != key)
        # Forgotten so its non-zero exit, once the Execution API rejects it, is not resubmitted.
        if (job_id := self.active_workers.key_to_id.get(key)) is not None:
            self.active_workers.remove_job(job_id)
        super().fail_connection_test(key)

    def check_health(self):
        """Make a test API call to check the health of the Batch Executor."""
        success_status = "succeeded."
        status = success_status

        try:
            invalid_job_id = "a" * 32
            self.batch.describe_jobs(jobs=[invalid_job_id])
            # If an empty response was received, then that is considered to be the success case.
        except ClientError as ex:
            error_code = ex.response["Error"]["Code"]
            error_message = ex.response["Error"]["Message"]
            status = f"failed because: {error_code}: {error_message}. "
        except Exception as e:
            # Any non-ClientError exceptions. This can include Botocore exceptions for example
            status = f"failed because: {e}. "
        finally:
            msg_prefix = "Batch Executor health check has %s"
            if status == success_status:
                self.IS_BOTO_CONNECTION_HEALTHY = True
                self.log.info(msg_prefix, status)
            else:
                msg_error_suffix = (
                    "The Batch executor will not be able to run Airflow tasks until the issue is addressed."
                )
                raise AirflowException(msg_prefix % status + msg_error_suffix)

    def start(self):
        """Call this when the Executor is run for the first time by the scheduler."""
        check_health = self.conf.getboolean(
            CONFIG_GROUP_NAME, AllBatchConfigKeys.CHECK_HEALTH_ON_STARTUP, fallback=False
        )

        if not check_health:
            return

        self.log.info("Starting Batch Executor and determining health...")
        try:
            self.check_health()
        except AirflowException:
            self.log.error("Stopping the Airflow Scheduler from starting until the issue is resolved.")
            raise

    def load_batch_connection(self, check_connection: bool = True):
        self.log.info("Loading Connection information")
        aws_conn_id = self.conf.get(
            CONFIG_GROUP_NAME,
            AllBatchConfigKeys.AWS_CONN_ID,
            fallback=CONFIG_DEFAULTS[AllBatchConfigKeys.AWS_CONN_ID],
        )
        region_name = self.conf.get(CONFIG_GROUP_NAME, AllBatchConfigKeys.REGION_NAME, fallback=None)
        self.batch = BatchClientHook(aws_conn_id=aws_conn_id, region_name=region_name).conn
        self.attempts_since_last_successful_connection += 1
        self.last_connection_reload = timezone.utcnow()

        if check_connection:
            self.check_health()
            self.attempts_since_last_successful_connection = 0

    def sync(self):
        """Sync will get called periodically by the heartbeat method in the scheduler."""
        if not self.IS_BOTO_CONNECTION_HEALTHY:
            exponential_backoff_retry(
                self.last_connection_reload,
                self.attempts_since_last_successful_connection,
                self.load_batch_connection,
            )
            if not self.IS_BOTO_CONNECTION_HEALTHY:
                return
        try:
            self.sync_running_jobs()
            self.attempt_submit_jobs()
        except (ClientError, NoCredentialsError) as error:
            error_code = error.response["Error"]["Code"]
            if error_code in INVALID_CREDENTIALS_EXCEPTIONS:
                self.IS_BOTO_CONNECTION_HEALTHY = False
                self.log.warning(
                    "AWS credentials are either missing or expired: %s.\nRetrying connection", error
                )
        except Exception:
            # We catch any and all exceptions because otherwise they would bubble
            # up and kill the scheduler process
            self.log.exception("Failed to sync %s", self.__class__.__name__)

    def change_state(self, key, state, info=None, remove_running=True) -> None:
        if remove_running:
            self._routed_callback_keys.discard(key)
        super().change_state(key, state, info, remove_running)

    def release_callback(self, key: CallbackKey) -> None:
        """Stop submitting or tracking a callback settled by the scheduler."""
        if job_id := self._forget_callback(key):
            try:
                # CancelJob only affects queued jobs. A worker already running can finish reporting.
                self.batch.cancel_job(jobId=job_id, reason="Airflow settled this callback")
            except Exception:
                self.log.exception("Failed to cancel Batch job %s for released callback %s", job_id, key)
        super().release_callback(key)

    def revoke_callback(self, *, callback: ExecutorCallback) -> None:
        """Terminate the Batch job of a callback that never started, and stop tracking it."""
        key = callback.key
        if job_id := self._forget_callback(key):
            # The scheduler revokes only a callback it fails while still queued, so ``/run`` refuses any
            # worker of this job. TerminateJob also stops a job already starting or running.
            try:
                self.batch.terminate_job(jobId=job_id, reason="Airflow revoked this callback")
            except Exception:
                self.log.exception("Failed to terminate Batch job %s of revoked callback %s", job_id, key)
        self.executor_queues[WorkloadType.EXECUTE_CALLBACK].pop(key, None)
        self.running.discard(key)

    def _forget_callback(self, key: CallbackKey) -> str | None:
        """Drop a callback's pending and active Batch jobs, returning the active job's ID."""
        self._routed_callback_keys.discard(key)
        self.pending_jobs = deque(job for job in self.pending_jobs if job.key != key)
        if job_id := self.active_workers.key_to_id.pop(key, None):
            self.active_workers.remove_job(job_id)
        return job_id

    def sync_running_jobs(self):
        all_job_ids = self.active_workers.get_all_jobs()
        if not all_job_ids:
            self.log.debug("No active Airflow workloads, skipping sync")
            return
        describe_job_response = self._describe_jobs(all_job_ids)

        self.log.debug("Active Workers: %s", describe_job_response)

        for job in describe_job_response:
            # snapshot the key before handling the job: if the error strikes after
            # pop_by_id() already removed it, the collection can no longer tell us
            # whose workload it was, and the workload would be left with no terminal state
            workload_key = self.active_workers.id_to_key.get(job.job_id)
            try:
                if job.get_job_state() == State.FAILED:
                    self._handle_failed_job(job)
                elif job.get_job_state() == State.SUCCESS:
                    self.success(self.active_workers.pop_by_id(job.job_id))
            except (ClientError, NoCredentialsError):
                # credential problems are executor-wide, not job-specific: let sync() handle them
                raise
            except Exception:
                self.log.exception(
                    "Evicting Batch job %s after an unexpected error while syncing it.", job.job_id
                )
                self._evict_job(job.job_id, workload_key)

    def _evict_job(self, job_id: str, workload_key: BatchJobWorkloadKey | None = None) -> None:
        """
        Remove a job from the collection and fail its workload, tolerating corrupted bookkeeping.

        workload_key is the caller's snapshot of the mapping taken before the error;
        it is the fallback when the job was already removed from the collection.
        """
        workload_key = self.active_workers.remove_job(job_id) or workload_key
        if workload_key is None:
            return
        try:
            self.fail(workload_key)
        except Exception:
            self.log.exception("Failed to fail workload %s of evicted Batch job %s", workload_key, job_id)

    def _handle_failed_job(self, job):
        """
        Handle a failed AWS Batch job.

        If an API failure occurs when running a Batch job, the job is rescheduled.
        """
        # A failed job here refers to a job that has been marked Failed by AWS Batch, which is not
        # necessarily the same as being marked Failed by Airflow. AWS Batch will mark a job Failed
        # if the job fails before the Airflow process on the container has started. These failures
        # can be caused by a Batch API failure, container misconfiguration etc.
        # If the container is able to start up and run the Airflow process, any failures after that
        # (i.e. Dag failures) will not be marked as Failed by AWS Batch, because Batch on assumes
        # responsibility for ensuring the process started. Failures in the Dag will be caught by
        # Airflow, which will be handled separately.
        job_info = self.active_workers.id_to_job_info[job.job_id]
        workload_key = self.active_workers.id_to_key[job.job_id]
        if (
            hasattr(BaseExecutor, "supports_routed_callbacks")
            and isinstance(workload_key, CallbackKey)
            and job.exit_code == os.EX_TEMPFAIL
        ):
            # Keep the logical slot until the admitted callback reports or its lease expires.
            self.active_workers.pop_by_id(job.job_id)
            return
        workload_cmd = job_info.cmd
        queue = job_info.queue
        exec_info = job_info.config
        failure_count = self.active_workers.failure_count_by_id(job_id=job.job_id)
        if workload_key in self._routed_callback_keys:
            # A worker may have started it, so submitting it again would only be refused by ``/run``.
            self.log.error(
                "Airflow callback %s failed due to %s on %s", workload_key, job.status_reason, job.job_id
            )
            self.active_workers.pop_by_id(job.job_id)
            self.fail(workload_key)
        elif int(failure_count) < int(self.max_submit_job_attempts):
            self.log.warning(
                "Airflow workload %s failed due to %s. Failure %s out of %s occurred on %s. Rescheduling.",
                workload_key,
                job.status_reason,
                failure_count,
                self.max_submit_job_attempts,
                job.job_id,
            )
            self.active_workers.increment_failure_count(job_id=job.job_id)
            self.active_workers.pop_by_id(job.job_id)
            self.pending_jobs.append(
                BatchQueuedJob(
                    workload_key,
                    workload_cmd,
                    queue,
                    exec_info,
                    failure_count + 1,
                    timezone.utcnow() + calculate_next_attempt_delay(failure_count),
                )
            )
        else:
            self.log.error(
                "Airflow workload %s has failed a maximum of %s times. Marking as failed",
                workload_key,
                failure_count,
            )
            self.active_workers.pop_by_id(job.job_id)
            self.fail(workload_key)

    def attempt_submit_jobs(self):
        """
        Attempt to submit all jobs submitted to the Executor.

        For each iteration of the sync() method, every pending job is submitted to Batch.
        If a job fails validation, it will be put at the back of the queue to be reattempted
        in the next iteration of the sync() method, unless it has exceeded the maximum number of
        attempts. If a job exceeds the maximum number of attempts, it is removed from the queue.
        """
        for _ in range(len(self.pending_jobs)):
            batch_job = self.pending_jobs.popleft()
            workload_key = batch_job.key
            workload_cmd = batch_job.command
            queue = batch_job.queue
            exec_config = batch_job.executor_config
            attempt_number = batch_job.attempt_number
            failure_reason: str | None = None
            if timezone.utcnow() < batch_job.next_attempt_time:
                self.pending_jobs.append(batch_job)
                continue
            try:
                submit_job_response = self._submit_job(workload_key, workload_cmd, queue, exec_config or {})
            except NoCredentialsError:
                self.pending_jobs.append(batch_job)
                raise
            except ClientError as e:
                error_code = e.response["Error"]["Code"]
                if error_code in INVALID_CREDENTIALS_EXCEPTIONS:
                    self.pending_jobs.append(batch_job)
                    raise
                failure_reason = str(e)
            except Exception as e:
                failure_reason = str(e)

            if failure_reason:
                if workload_key in self._routed_callback_keys:
                    self.log.error(
                        "Batch could not submit callback %s. Reason: %s", workload_key, failure_reason
                    )
                    # A failed SubmitJob call may still have queued a job, so a worker may report the callback.
                    self.change_state(
                        workload_key,
                        CallbackState.FAILED,
                        info=CallbackLaunchUnconfirmed(failure_reason),
                        remove_running=False,
                    )
                elif attempt_number >= int(self.max_submit_job_attempts):
                    self.log.error(
                        (
                            "This job has been unsuccessfully attempted too many times (%s). "
                            "Dropping the workload. Reason: %s"
                        ),
                        attempt_number,
                        failure_reason,
                    )
                    self.log_task_event(
                        event="batch job submit failure",
                        extra=f"This job has been unsuccessfully attempted too many times ({attempt_number}). "
                        f"Dropping the workload. Reason: {failure_reason}",
                        ti_key=workload_key,
                    )
                    if hasattr(BaseExecutor, "supports_routed_callbacks") and isinstance(
                        workload_key, CallbackKey
                    ):
                        self.change_state(
                            workload_key,
                            CallbackState.FAILED,
                            info=CallbackLaunchUnconfirmed(failure_reason),
                            remove_running=False,
                        )
                    else:
                        self.fail(key=workload_key)
                else:
                    batch_job.next_attempt_time = timezone.utcnow() + calculate_next_attempt_delay(
                        attempt_number
                    )
                    batch_job.attempt_number += 1
                    self.pending_jobs.append(batch_job)
            else:
                # Success case
                job_id = submit_job_response["job_id"]
                self.active_workers.add_job(
                    job_id=job_id,
                    airflow_workload_key=workload_key,
                    airflow_cmd=workload_cmd,
                    queue=queue,
                    exec_config=exec_config,
                    attempt_number=attempt_number,
                )
                self.running_state(workload_key, job_id)

    def _describe_jobs(self, job_ids) -> list[BatchJob]:
        all_jobs = []
        for i in range(0, len(job_ids), self.__class__.DESCRIBE_JOBS_BATCH_SIZE):
            batched_job_ids = job_ids[i : i + self.__class__.DESCRIBE_JOBS_BATCH_SIZE]
            if not batched_job_ids:
                continue
            boto_describe_workloads = self.batch.describe_jobs(jobs=batched_job_ids)

            describe_workloads_response = BatchDescribeJobsResponseSchema().load(boto_describe_workloads)
            all_jobs.extend(describe_workloads_response["jobs"])
        return all_jobs

    def execute_async(self, key: BatchJobWorkloadKey, command: CommandType, queue=None, executor_config=None):
        """Save the workload to be executed in the next sync using Boto3's RunTask API."""
        if executor_config and "command" in executor_config:
            raise ValueError('Executor Config should never override "command"')

        if len(command) == 1:
            from airflow.executors import workloads

            if isinstance(command[0], workloads.ExecuteTask) or (
                AIRFLOW_V_3_3_PLUS
                and isinstance(command[0], (workloads.ExecuteCallback, workloads.TestConnection))
            ):
                command = self._serialize_workload_to_command(command[0])
            else:
                raise ValueError(
                    f"BatchExecutor doesn't know how to handle workload of type: {type(command[0])}"
                )

        self.pending_jobs.append(
            BatchQueuedJob(
                key=key,
                command=list(command),
                queue=queue,
                executor_config=executor_config or {},
                attempt_number=1,
                next_attempt_time=timezone.utcnow(),
            )
        )

    def _submit_job(
        self, key: BatchJobWorkloadKey, cmd: CommandType, queue: str, exec_config: ExecutorConfigType
    ) -> str:
        """
        Override the submit_job_kwargs, and calls the boto3 API submit_job endpoint.

        The command and executor config will be placed in the container-override section of the JSON request,
        before calling Boto3's "submit_job" function.
        """
        submit_job_api = self._submit_job_kwargs(key, cmd, queue, exec_config)

        boto_submit_job = self.batch.submit_job(**submit_job_api)
        submit_job_response = BatchSubmitJobResponseSchema().load(boto_submit_job)
        return submit_job_response

    def _submit_job_kwargs(
        self, key: BatchJobWorkloadKey, cmd: CommandType, queue: str, exec_config: ExecutorConfigType
    ) -> dict:
        """
        Override the Airflow command to update the container overrides so kwargs are specific to this workload.

        One last chance to modify Boto3's "submit_job" kwarg params before it gets passed into the Boto3
        client. For the latest kwarg parameters:
        .. seealso:: https://docs.aws.amazon.com/batch/latest/APIReference/API_SubmitJob.html
        """
        submit_job_api = deepcopy(self.submit_job_kwargs)
        submit_job_api = merge_dicts(submit_job_api, exec_config)
        submit_job_api["containerOverrides"]["command"] = cmd
        if "environment" not in submit_job_api["containerOverrides"]:
            submit_job_api["containerOverrides"]["environment"] = []
        submit_job_api["containerOverrides"]["environment"].append(
            {"name": "AIRFLOW_IS_EXECUTOR_CONTAINER", "value": "true"}
        )
        return submit_job_api

    def end(self, heartbeat_interval=10):
        """Wait for all currently running workloads to end and prevent any new jobs from running."""
        try:
            while True:
                self.sync()
                if not self.active_workers:
                    break
                time.sleep(heartbeat_interval)
        except Exception:
            # This should never happen because sync() should never raise an exception.
            self.log.exception("Failed to end %s", self.__class__.__name__)

    def terminate(self):
        """Kill all Batch Jobs by calling Boto3's TerminateJob API."""
        try:
            for job_id in self.active_workers.get_all_jobs():
                self.batch.terminate_job(jobId=job_id, reason="Airflow Executor received a SIGTERM")
            self.end()
        except Exception:
            # We catch any and all exceptions because otherwise they would bubble
            # up and kill the scheduler process.
            self.log.exception("Failed to terminate %s", self.__class__.__name__)

    def _load_submit_kwargs(self) -> dict:
        from airflow.providers.amazon.aws.executors.batch.batch_executor_config import build_submit_kwargs

        submit_kwargs = build_submit_kwargs(self.conf)

        if "containerOverrides" not in submit_kwargs or "command" not in submit_kwargs["containerOverrides"]:
            raise KeyError(
                'SubmitJob API needs kwargs["containerOverrides"]["command"] field,'
                " and value should be NULL or empty."
            )
        return submit_kwargs

    @staticmethod
    def _serialize_workload_to_command(workload) -> CommandType:
        """
        Serialize a workload into a command for the Task SDK.

        :param workload: ExecuteTask or ExecuteCallback workload to serialize
        :return: Command as list of strings for Task SDK execution
        """
        return [
            "python",
            "-m",
            "airflow.sdk.execution_time.execute_workload",
            "--json-string",
            workload.model_dump_json(),
        ]

    def _build_task_command(self, ti: TaskInstance) -> CommandType:
        """
        Build task command for execution based on Airflow version.

        For Airflow 3.x+, generates an ExecuteTask workload with JSON serialization.
        For Airflow 2.x, uses the legacy command_as_list() method.

        :param ti: TaskInstance to build command for
        :return: Command as list of strings
        """
        if AIRFLOW_V_3_0_PLUS:
            from airflow.executors.workloads import ExecuteTask

            workload = ExecuteTask.make(ti)
            return self._serialize_workload_to_command(workload)
        return ti.command_as_list()

    def try_adopt_task_instances(self, tis: Sequence[TaskInstance]) -> Sequence[TaskInstance]:
        """
        Adopt task instances which have an external_executor_id (the Batch job ID).

        Anything that is not adopted will be cleared by the scheduler and becomes eligible for re-scheduling.
        """
        with Stats.timer(
            "batch_executor.adopt_task_instances.duration", tags=prune_dict({"team_name": self.team_name})
        ):
            adopted_tis: list[TaskInstance] = []

            if job_ids := [ti.external_executor_id for ti in tis if ti.external_executor_id]:
                batch_jobs = self._describe_jobs(job_ids)

                for batch_job in batch_jobs:
                    ti = next(ti for ti in tis if ti.external_executor_id == batch_job.job_id)
                    command = self._build_task_command(ti)

                    self.active_workers.add_job(
                        job_id=batch_job.job_id,
                        airflow_workload_key=self.get_task_key(ti)
                        if self.supports_task_instance_uuid
                        else ti.key,
                        airflow_cmd=command,
                        queue=ti.queue,
                        exec_config=ti.executor_config,
                        attempt_number=ti.try_number,
                    )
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

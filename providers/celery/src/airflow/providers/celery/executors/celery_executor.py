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
"""
CeleryExecutor.

.. seealso::
    For more information on how the CeleryExecutor works, take a look at the guide:
    :doc:`/celery_executor`
"""

from __future__ import annotations

import logging
import math
import operator
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import cpu_count
from typing import TYPE_CHECKING, Any, ClassVar

from celery import states as celery_states

from airflow.executors.base_executor import BaseExecutor
from airflow.providers.celery.executors import (
    celery_executor_utils as _celery_executor_utils,  # noqa: F401 # Needed to register Celery tasks at worker startup, see #63043.
)
from airflow.providers.celery.version_compat import AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_3_PLUS, AIRFLOW_V_3_4_PLUS
from airflow.providers.common.compat.sdk import AirflowTaskTimeout, Stats
from airflow.utils.helpers import prune_dict
from airflow.utils.state import TaskInstanceState

if AIRFLOW_V_3_4_PLUS:
    from airflow.executors.workloads.base import WorkloadType

    _SUPPORTED_WORKLOAD_TYPES = frozenset(
        {WorkloadType.EXECUTE_TASK, WorkloadType.EXECUTE_CALLBACK, WorkloadType.TEST_CONNECTION}
    )

log = logging.getLogger(__name__)


CELERY_SEND_ERR_MSG_HEADER = "Error sending Celery workload"


if TYPE_CHECKING:
    from collections.abc import Sequence

    from celery.result import AsyncResult

    from airflow.cli.cli_config import GroupCommand
    from airflow.executors import workloads
    from airflow.executors.workloads.types import WorkloadKey, WorkloadState
    from airflow.models.callback import CallbackKey, ExecutorCallback
    from airflow.models.taskinstance import TaskInstance
    from airflow.providers.celery.executors.celery_executor_utils import TaskTuple, WorkloadInCelery


# PEP562
def __getattr__(name):
    # This allows us to make the Celery app accessible through the
    # celery_executor module without the time cost of its import and
    # construction
    if name == "app":
        from airflow.providers.celery.executors.celery_executor_utils import app

        return app
    raise AttributeError(f"module '{__name__}' has no attribute '{name}'")


"""
To start the celery worker, run the command:
airflow celery worker
"""


class CeleryExecutor(BaseExecutor):
    """
    CeleryExecutor is recommended for production use of Airflow.

    It allows distributing the execution of workloads (task instances, callbacks and connection tests) to
    multiple worker nodes.

    Celery is a simple, flexible and reliable distributed system to process
    vast amounts of messages, while providing operations with the tools
    required to maintain such a system.
    """

    supports_ad_hoc_ti_run: bool = True
    supports_task_instance_uuid = hasattr(BaseExecutor, "get_task_key")
    if AIRFLOW_V_3_4_PLUS:
        supported_workload_types: frozenset[WorkloadType] = _SUPPORTED_WORKLOAD_TYPES
    else:
        supports_callbacks: bool = True
        supports_connection_test: bool = True
    sentry_integration: str = "sentry_sdk.integrations.celery.CeleryIntegration"
    pre_assigns_external_executor_id: ClassVar[bool] = True

    # TODO: Remove this flag once providers depend on Airflow 3.2.
    supports_sentry: bool = True
    supports_multi_team: bool = True
    # Read only by Airflow versions that route Dag processor callbacks to executors.
    supports_routed_callbacks = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        # Check if self has the ExecutorConf set on the self.conf attribute with all required methods.
        # In Airflow 2.x, ExecutorConf exists but lacks methods like getint, getboolean, getsection, etc.
        # In such cases, fall back to the global configuration object.
        # This allows the changes to be backwards compatible with older versions of Airflow.
        # Can be removed when minimum supported provider version is equal to the version of core airflow
        # which introduces multi-team configuration (3.2+).
        if not hasattr(self, "conf") or not hasattr(self.conf, "getint"):
            from airflow.providers.common.compat.sdk import conf as global_conf

            self.conf = global_conf
        # Also set team_name to None if it doesn't exist, since the Celery app creation expects it to be
        # there (even if it's None)
        if not hasattr(self, "team_name"):
            self.team_name = None

        # Create Celery app, it will be team specific if the configuration has been set for that.
        from airflow.providers.celery.executors.celery_executor_utils import create_celery_app

        self.celery_app = create_celery_app(self.conf)

        # Celery doesn't support bulk sending the workloads (which can become a bottleneck on bigger clusters)
        # so we use a multiprocessing pool to speed this up.
        # How many worker processes are created for checking celery task state.
        self._sync_parallelism = self.conf.getint("celery", "SYNC_PARALLELISM", fallback=0)
        if self._sync_parallelism == 0:
            self._sync_parallelism = max(1, cpu_count() - 1)
        from airflow.providers.celery.executors.celery_executor_utils import BulkStateFetcher

        self.bulk_state_fetcher = BulkStateFetcher(self._sync_parallelism, celery_app=self.celery_app)
        self.workloads: dict[WorkloadKey, AsyncResult] = {}
        # time.monotonic() value after which a sent connection test is dropped, see _expire_connection_tests.
        self.connection_test_deadlines: dict[WorkloadKey, float] = {}
        self.workload_publish_retries: Counter[WorkloadKey] = Counter()
        self.workload_publish_max_retries = self.conf.getint("celery", "task_publish_max_retries", fallback=3)

    def start(self) -> None:
        self.log.debug("Starting Celery Executor using %s processes for syncing", self._sync_parallelism)

    def _num_workloads_per_send_process(self, to_send_count: int) -> int:
        """
        How many Celery workloads should each worker process send.

        :return: Number of workloads that should be sent per process
        """
        return max(1, math.ceil(to_send_count / self._sync_parallelism))

    def _process_tasks(self, task_tuples: Sequence[TaskTuple]) -> None:
        # Airflow V2 compatibility path — converts task tuples into workload-compatible tuples.

        task_tuples_to_send = [task_tuple[:3] + (self.team_name,) for task_tuple in task_tuples]

        self._send_workloads(task_tuples_to_send)

    def _process_workloads(self, workload_items: Sequence[workloads.All]) -> None:
        # Airflow V3 version -- have to delay imports until we know we are on v3.
        from airflow.executors.workloads import ExecuteTask

        if AIRFLOW_V_3_2_PLUS:
            from airflow.executors.workloads import ExecuteCallback
        if AIRFLOW_V_3_3_PLUS:
            from airflow.executors.workloads import TestConnection

        workloads_to_be_sent: list[WorkloadInCelery] = []
        for workload in workload_items:
            if isinstance(workload, ExecuteTask):
                key = self.get_task_key(workload.ti) if self.supports_task_instance_uuid else workload.ti.key
                workloads_to_be_sent.append((key, workload, workload.ti.queue, self.team_name))
            elif AIRFLOW_V_3_2_PLUS and isinstance(workload, ExecuteCallback):
                # Use the configured default queue for callbacks, or extract from callback data if available.
                queue = self.conf.get_mandatory_value("operators", "default_queue")
                if isinstance(workload.callback.data, dict) and "queue" in workload.callback.data:
                    queue = workload.callback.data["queue"]
                workloads_to_be_sent.append((workload.callback.key, workload, queue, self.team_name))
            elif AIRFLOW_V_3_3_PLUS and isinstance(workload, TestConnection):
                queue = workload.queue or self.conf.get_mandatory_value("operators", "default_queue")
                workloads_to_be_sent.append((workload.key, workload, queue, self.team_name))
            else:
                raise ValueError(f"{type(self)}._process_workloads cannot handle {type(workload)}")

        self._send_workloads(workloads_to_be_sent)

        if AIRFLOW_V_3_3_PLUS:
            for workload in workload_items:
                if isinstance(workload, TestConnection) and workload.key in self.workloads:
                    self.connection_test_deadlines[workload.key] = (
                        time.monotonic() + self._connection_test_max_lifetime(workload.timeout)
                    )

    @staticmethod
    def _connection_test_max_lifetime(timeout: int) -> int:
        """
        Return how many seconds after sending it a connection test can still be active.

        The scheduler reaps a test that stays in one state for the timeout plus a grace period. That clock
        restarts when the test goes from queued to running, so a healthy test can take up to twice as long.
        """
        return 2 * (timeout + max(30, timeout // 2))

    def _send_workloads(self, workload_tuples_to_send: Sequence[WorkloadInCelery]):
        # Celery state queries will be stuck if we do not use one same backend
        # for all workloads.
        cached_celery_backend = self.celery_app.backend

        key_and_async_results = self._send_workloads_to_celery(workload_tuples_to_send)
        self.log.debug("Sent all workloads.")
        from airflow.providers.celery.executors.celery_executor_utils import ExceptionWithTraceback

        for key, _, result in key_and_async_results:
            if isinstance(result, ExceptionWithTraceback) and isinstance(
                result.exception, AirflowTaskTimeout
            ):
                retries = self.workload_publish_retries[key]
                if retries < self.workload_publish_max_retries:
                    Stats.incr("celery.task_timeout_error", tags=prune_dict({"team_name": self.team_name}))
                    self.log.info(
                        "[Try %s of %s] Celery Task Timeout Error for Workload: (%s).",
                        self.workload_publish_retries[key] + 1,
                        self.workload_publish_max_retries,
                        key,
                    )
                    self.workload_publish_retries[key] = retries + 1
                    continue
            if AIRFLOW_V_3_4_PLUS:
                for queue in self.executor_queues.values():
                    if queue.pop(key, None) is not None:
                        break
            else:
                if key in self.queued_tasks:
                    self.queued_tasks.pop(key)
                elif key in self.queued_callbacks:
                    self.queued_callbacks.pop(key)
                elif AIRFLOW_V_3_3_PLUS and key in self.queued_connection_tests:  # type: ignore[attr-defined]
                    self.queued_connection_tests.pop(key)  # type: ignore[attr-defined]
            self.workload_publish_retries.pop(key, None)
            if isinstance(result, ExceptionWithTraceback):
                self.log.error("%s: %s\n%s\n", CELERY_SEND_ERR_MSG_HEADER, result.exception, result.traceback)
                self.event_buffer[key] = (TaskInstanceState.FAILED, None)
            elif result is not None:
                result.backend = cached_celery_backend
                self.running.add(key)
                self.workloads[key] = result

                # Store the Celery task_id (workload execution ID) in the event buffer. This will get "overwritten" if the task
                # has another event, but that is fine, because the only other events are success/failed at
                # which point we don't need the ID anymore anyway.
                self.event_buffer[key] = (TaskInstanceState.QUEUED, result.task_id)

    def _send_workloads_to_celery(self, workload_tuples_to_send: Sequence[WorkloadInCelery]):
        from airflow.providers.celery.executors.celery_executor_utils import send_workload_to_executor

        if len(workload_tuples_to_send) == 1 or self._sync_parallelism == 1:
            # One tuple, or max one process -> send it in the main thread.
            return list(map(send_workload_to_executor, workload_tuples_to_send))

        # Use chunks instead of a work queue to reduce context switching
        # since workloads are roughly uniform in size.
        chunksize = self._num_workloads_per_send_process(len(workload_tuples_to_send))
        num_processes = min(len(workload_tuples_to_send), self._sync_parallelism)

        # Use ProcessPoolExecutor with team_name instead of workload objects to avoid pickling issues.
        # Subprocesses reconstruct the team-specific Celery app from the team name and existing config.
        with ProcessPoolExecutor(max_workers=num_processes) as send_pool:
            key_and_async_results = list(
                send_pool.map(send_workload_to_executor, workload_tuples_to_send, chunksize=chunksize)
            )
        return key_and_async_results

    def sync(self) -> None:
        if not self.workloads:
            self.log.debug("No workload to query celery, skipping sync")
            return
        self.update_all_workload_states()
        self._expire_connection_tests()

    def _expire_connection_tests(self) -> None:
        """
        Drop connection tests that no worker finished in time.

        Any scheduler can reap a stale connection test, but it only cleans up its own executor. Celery
        reports a message that is never consumed as PENDING forever, so without this the executor that sent
        the test would keep its slot occupied until the scheduler restarts.
        """
        now = time.monotonic()
        for key, deadline in list(self.connection_test_deadlines.items()):
            if now >= deadline:
                self.log.warning("Connection test %s did not finish in time, revoking it", key)
                self.fail_connection_test(key)

    def debug_dump(self) -> None:
        """Debug dump; called in response to SIGUSR2 by the scheduler."""
        super().debug_dump()
        self.log.info(
            "executor.workloads (%d)\n\t%s",
            len(self.workloads),
            "\n\t".join(map(repr, self.workloads.items())),
        )

    def update_all_workload_states(self) -> None:
        """Update states of the workloads."""
        self.log.debug("Inquiring about %s celery workload(s)", len(self.workloads))
        state_and_info_by_celery_task_id = self.bulk_state_fetcher.get_many(self.workloads.values())

        self.log.debug("Inquiries completed.")
        for key, async_result in list(self.workloads.items()):
            state, info = state_and_info_by_celery_task_id.get(async_result.task_id)
            if state:
                self.update_task_state(key, state, info)

    def change_state(self, key: WorkloadKey, state: WorkloadState, info=None, remove_running=True) -> None:
        super().change_state(key, state, info, remove_running=remove_running)
        self.workloads.pop(key, None)
        self.connection_test_deadlines.pop(key, None)

    def release_callback(self, key: CallbackKey) -> None:
        """Stop tracking a callback settled by the scheduler, including its Celery result."""
        self.workloads.pop(key, None)
        self.workload_publish_retries.pop(key, None)
        super().release_callback(key)

    def update_task_state(self, key: WorkloadKey, state: str, info: Any) -> None:
        """Update state of a single workload."""
        try:
            if state == celery_states.SUCCESS:
                self.success(key, info)
            elif state in (celery_states.FAILURE, celery_states.REVOKED):
                self.fail(key, info)
            elif state in (celery_states.STARTED, celery_states.PENDING, celery_states.RETRY):
                pass
            else:
                self.log.info("Unexpected state for %s: %s", key, state)
        except Exception:
            self.log.exception("Error syncing the Celery executor, ignoring it.")

    def end(self, synchronous: bool = False) -> None:
        if synchronous:
            # Stop polling a workload once it has reached a ready state, so a result that expires
            # later cannot turn it back into PENDING. A workload missing from the fetched states
            # (a failed fetch) is still waited for.
            pending = list(self.workloads.values())
            while pending:
                states = self.bulk_state_fetcher.get_many(pending)
                pending = [
                    result
                    for result in pending
                    if states.get(result.task_id, (None, None))[0] not in celery_states.READY_STATES
                ]
                if pending:
                    time.sleep(5)
        self.sync()

    def terminate(self):
        pass

    def try_adopt_task_instances(self, tis: Sequence[TaskInstance]) -> Sequence[TaskInstance]:
        # The scheduler pre-assigns external_executor_id at queuing time (committed to DB
        # atomically with the QUEUED state), and the same ID is used as the Celery task_id
        # in apply_async(). This means external_executor_id is always set for tasks queued
        # by current code, and always matches the Celery task.
        #
        # A narrow window remains: the scheduler could die after committing the QUEUED
        # state (with the pre-assigned ID) but before executor.heartbeat() calls
        # apply_async(). In that case the ID is in the DB but the Celery task was never
        # submitted. AsyncResult returns PENDING and the task is adopted and monitored
        # until task_queued_timeout fires. This is an acceptable trade-off: the window is
        # small (within a single scheduler loop iteration) and the task is eventually
        # recovered, whereas the pre-fix behaviour caused duplicate execution.
        #
        # Tasks with external_executor_id=None were queued by older scheduler code.
        # We cannot adopt these — there is no Celery task_id to look up — so they go to
        # not_adopted_tis and get reset by the caller.
        from celery.result import AsyncResult

        celery_tasks = {}
        not_adopted_tis = []
        for ti in tis:
            if ti.external_executor_id is not None:
                celery_tasks[ti.external_executor_id] = (AsyncResult(ti.external_executor_id), ti)
            else:
                not_adopted_tis.append(ti)

        if not celery_tasks:
            # Nothing to adopt.
            return tis

        states_by_celery_task_id = self.bulk_state_fetcher.get_many(
            list(map(operator.itemgetter(0), celery_tasks.values()))
        )

        adopted = []
        cached_celery_backend = next(iter(celery_tasks.values()))[0].backend

        for celery_task_id, (state, info) in states_by_celery_task_id.items():
            result, ti = celery_tasks[celery_task_id]
            result.backend = cached_celery_backend

            # Set the correct elements of the state dicts, then update this
            # like we just queried it.
            key = self.get_task_key(ti) if self.supports_task_instance_uuid else ti.key
            self.workloads[key] = result
            self.running.add(key)
            self.update_task_state(key, state, info)
            adopted.append(f"{ti} in state {state}")

        if adopted:
            task_instance_str = "\n\t".join(adopted)
            self.log.info(
                "Adopted the following %d tasks from a dead executor\n\t%s", len(adopted), task_instance_str
            )

        return not_adopted_tis

    def fail_connection_test(self, key) -> None:
        self.connection_test_deadlines.pop(key, None)
        self._revoke_celery_result(key, f"connection test {key}")
        super().fail_connection_test(key)

    def revoke_task(self, *, ti: TaskInstance):
        key = self.get_task_key(ti) if self.supports_task_instance_uuid else ti.key
        self._revoke_celery_result(key, f"task instance {ti.key}")
        if AIRFLOW_V_3_4_PLUS:
            self.executor_queues[WorkloadType.EXECUTE_TASK].pop(key, None)
        else:
            self.queued_tasks.pop(key, None)

    def revoke_callback(self, *, callback: ExecutorCallback):
        key = callback.key
        self._revoke_celery_result(key, f"callback {key}")
        self.workload_publish_retries.pop(key, None)
        self.executor_queues[WorkloadType.EXECUTE_CALLBACK].pop(key, None)

    def _revoke_celery_result(self, key: WorkloadKey, description: str) -> None:
        celery_async_result = self.workloads.pop(key, None)
        if celery_async_result:
            try:
                self.celery_app.control.revoke(celery_async_result.task_id)
            except Exception:
                self.log.exception("Error revoking %s from celery", description)
        self.running.discard(key)

    @staticmethod
    def get_cli_commands() -> list[GroupCommand]:
        from airflow.providers.celery.cli.definition import get_celery_cli_commands

        return get_celery_cli_commands()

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
Run a local Dag run's task tries as a worker does: each in a process of its own, under the task supervisor.

The supervisor talks to the run's in-process Execution API and writes the attempt's log itself. Module state
therefore starts fresh for every try, a crash ends only its own try, and the log is the one a worker writes.
"""

from __future__ import annotations

import os
import signal
import threading
import warnings
from contextlib import nullcontext, suppress
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import psutil

from airflow._shared.module_loading import import_string
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.executors.workloads import ExecuteTask
from airflow.local_run.fork_server import ForkServer, ForkServerError
from airflow.local_run.logs import capture_task_log
from airflow.models.trigger import TRIGGER_FAIL_REPR, Trigger, TriggerFailureReason
from airflow.sdk.api.datamodels._generated import TaskInstance as TaskInstanceSDK
from airflow.sdk.coordinators.python import PythonCoordinator  # noqa: SDK001
from airflow.sdk.definitions.dag import FINISHED_STATES
from airflow.sdk.exceptions import TaskDeferralTimeout
from airflow.sdk.execution_time.coordinator import (  # noqa: SDK001
    BaseCoordinator,
    InvalidCoordinatorError,
    TaskLaunchError,
    get_coordinator_manager,
)
from airflow.sdk.execution_time.supervisor import (
    ActivitySubprocess,
    InProcessTestSupervisor,
    _configure_logging,
    _fail_task_before_runtime,
    run_task_in_process,
)
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.orm import Session
    from structlog.typing import FilteringBoundLogger

    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.api.client import Client  # noqa: SDK001
    from airflow.sdk.types import Operator
    from airflow.serialization.definitions.mappedoperator import Operator as SerializedOperator

_T = TypeVar("_T")

# How long a stopped try gets to clean up after SIGTERM, e.g. in its operator's on_kill, before it is interrupted.
INTERRUPT_DELAY = 1.0
# How long a stopped try's processes get to exit before they are killed, as in the supervisor's own kill.
KILL_DELAY = 5.0


class SupervisedTries:
    """
    Run task tries one at a time, each in a process of its own, using the run loop's session.

    With a ``fork_server``, it forks each try's process. Without one, or once it is gone, the supervisor starts
    them, which on macOS means a new interpreter for each. A task whose queue ``[sdk] queue_to_coordinator``
    routes to another runtime, such as TypeScript's, runs in a process that runtime's coordinator starts.
    """

    def __init__(self, *, session: Session, fork_server: ForkServer | None = None) -> None:
        self._session = session
        self._fork_server = fork_server
        # Returns the process groups of the running try; a new callable for each try.
        self._running: Callable[[], list[int]] | None = None
        self._left_behind: list[psutil.Process] = []

    def run(
        self, ti: TaskInstance, task: Operator | SerializedOperator, *, debug: bool = False
    ) -> tuple[str, Path]:
        """
        Run a try of ``ti`` and return the state its supervisor reported, and the try's log file.

        A try that defers waits here for its trigger, then resumes in a new process, as it would once the
        triggerer fired.
        """
        try:
            while True:
                ti.set_state(TaskInstanceState.QUEUED, session=self._session)
                self._session.commit()
                workload = ExecuteTask.make(ti)
                if TYPE_CHECKING:
                    assert workload.log_path is not None
                if debug:
                    # Debug mode is unavailable for native Dag files, which use serialized operators.
                    sdk_ti = TaskInstanceSDK.model_validate(workload.ti, from_attributes=True)
                    state = run_task_in_process(ti=sdk_ti, task=cast("Operator", task)).state
                else:
                    state = self._supervise(workload, workload.log_path, task)
                # The Execution API updated the row through a session of its own.
                self._session.refresh(ti)
                log_path = Path(conf.get("logging", "base_log_folder"), workload.log_path)
                if state is None:
                    # As below, failing a try that is to be retried archives it.
                    if ti.working_set is None:
                        return TaskInstanceState.UP_FOR_RETRY, log_path
                    if TYPE_CHECKING:
                        assert ti.state is not None
                    return ti.state, log_path
                if state != TaskInstanceState.DEFERRED:
                    return state, log_path
                self._resume_after_trigger(ti, workload, None if debug else log_path)
                if ti.working_set is None:
                    # A failed terminal event archives this attempt and creates its retry's row.
                    return TaskInstanceState.UP_FOR_RETRY, log_path
                if ti.state != TaskInstanceState.SCHEDULED:
                    if TYPE_CHECKING:
                        assert ti.state is not None
                    return ti.state, log_path
        except Exception:
            # Otherwise the run loop would wait forever for a task left queued.
            self._session.rollback()
            self._session.refresh(ti)
            if ti.state not in FINISHED_STATES:
                ti.set_state(TaskInstanceState.FAILED, session=self._session)
                self._session.commit()
            raise

    def stop(self) -> bool:
        """
        Interrupt the running try, if any, and return whether there was one.

        The try runs in a process group of its own, so the terminal's Ctrl-C does not reach it. It gets
        SIGTERM here, so that its operator stops what it started, as on a worker (``on_kill``), such as a
        ``BashOperator``'s command in a session of its own. If it is still running after ``INTERRUPT_DELAY`` it
        gets the terminal's interrupt, which stops plain Python code, and after ``KILL_DELAY`` it is killed,
        with whatever it started outside its group.
        """
        if (running := self._running) is None:
            return False
        groups = running()
        self._left_behind = [process for group in groups for process in find_descendants(group)]
        _signal_groups(groups, signal.SIGTERM)
        # SIGINT sent with SIGTERM would be handled first, and end the task before its operator cleans up.
        _call_later(INTERRUPT_DELAY, self._interrupt_if_running, running)
        _call_later(KILL_DELAY, self._kill_if_running, running)
        return True

    def _interrupt_if_running(self, running: Callable[[], list[int]]) -> None:
        if self._running is running:
            _signal_groups(running(), signal.SIGINT)

    def _kill_if_running(self, running: Callable[[], list[int]]) -> None:
        if self._running is running:
            _signal_groups(running(), signal.SIGKILL)
            # They can hold the try's sockets, which the supervisor waits on.
            for left_behind in self._left_behind:
                with suppress(psutil.NoSuchProcess):
                    left_behind.kill()

    def _supervise(
        self, workload: ExecuteTask, relative_log_path: str, task: Operator | SerializedOperator
    ) -> str | None:
        """
        Run the workload as ``supervise_task`` does, but keep this process's Ctrl-C handler installed.

        Return the state the supervisor reported, or None when the task's runtime could not be launched. The
        try is then failed with the reason, as on a worker, and its row holds the outcome.
        """
        client = InProcessTestSupervisor._api_client(task.dag, workload.ti.id)
        logger, log_file = _configure_logging(relative_log_path, client)
        logger = logger.bind(ti_id=str(workload.ti.id))
        try:
            try:
                coordinator = get_coordinator(workload.ti.queue)
                if isinstance(coordinator, PythonCoordinator):
                    return self._run_python_try(workload, client, logger)
                return self._run_coordinator_try(coordinator, workload, client, logger)
            except TaskLaunchError as e:
                _fail_task_before_runtime(
                    ti=workload.ti,  # type: ignore[arg-type]  # duck-types as the SDK's TaskInstance
                    client=client,
                    logger=logger,
                    error=e,
                )
                return None
        finally:
            log_file.close()

    def _run_python_try(self, workload: ExecuteTask, client: Client, logger: FilteringBoundLogger) -> str:
        with warnings.catch_warnings():
            # The Execution API's thread is idle while this thread forks, as in the Dag processor, which
            # forks the same way.
            warnings.filterwarnings("ignore", message=r".* is multi-threaded, use of fork\(\)")
            start = partial(
                ActivitySubprocess.start,
                what=workload.ti,  # type: ignore[arg-type]  # duck-types as the SDK's TaskInstance
                dag_rel_path=workload.dag_rel_path,
                bundle_info=workload.bundle_info,
                client=client,
                logger=logger,
                subprocess_logs_to_stdout=True,
                tee_stdio=True,
            )
            try:
                process = start(launcher=self._fork_server)
            except ForkServerError:
                self._fork_server = None
                process = start()
        self._wait_for_try(lambda: [process.pid], process.wait)
        return process.final_state

    def _run_coordinator_try(
        self,
        coordinator: BaseCoordinator,
        workload: ExecuteTask,
        client: Client,
        logger: FilteringBoundLogger,
    ) -> str:
        result = self._wait_for_try(
            lambda: self._find_runtime_groups(),
            partial(
                coordinator.execute_task,
                what=workload.ti,  # type: ignore[arg-type]  # duck-types as the SDK's TaskInstance
                dag_rel_path=workload.dag_rel_path,
                bundle_info=workload.bundle_info,
                client=client,
                logger=logger,
                subprocess_logs_to_stdout=True,
            ),
        )
        return result.final_state

    def _wait_for_try(self, running: Callable[[], list[int]], wait: Callable[[], _T]) -> _T:
        self._running = running
        try:
            return wait()
        finally:
            self._running = None
            stop_processes(self._left_behind)
            self._left_behind = []

    def _find_runtime_groups(self) -> list[int]:
        """
        Return the process group of the runtime a coordinator started for the running try, once it started.

        The coordinator does not hand out the runtime's process, but starts it from this process as the leader
        of a group of its own. This process's other children are the fork server, and helpers that lead no
        group, which signalling the groups skips.
        """
        fork_server_pid = self._fork_server.pid if self._fork_server is not None else None
        return [child.pid for child in psutil.Process().children() if child.pid != fork_server_pid]

    def _resume_after_trigger(self, ti: TaskInstance, workload: ExecuteTask, log_path: Path | None) -> None:
        """Run the deferred try's trigger here, then schedule the task to resume, as the triggerer would."""
        trigger_row = self._session.get_one(Trigger, ti.trigger_id)
        timeout = (
            max(0, (ti.trigger_timeout - timezone.utcnow()).total_seconds())
            if ti.trigger_timeout is not None
            else None
        )
        try:
            trigger = import_string(trigger_row.classpath)(**trigger_row.kwargs)
            with capture_task_log(log_path) if log_path is not None else nullcontext():
                event = InProcessTestSupervisor.run_trigger_in_process(
                    trigger=trigger, ti=workload.ti, timeout=timeout
                )
        except TaskDeferralTimeout:
            ti.state = TaskInstanceState.SCHEDULED
            ti.next_method = TRIGGER_FAIL_REPR
            ti.next_kwargs = {"error": TriggerFailureReason.TRIGGER_TIMEOUT}
            ti.scheduled_dttm = timezone.utcnow()
            ti.trigger_id = None
        except Exception as error:
            Trigger.submit_failure(trigger_row.id, exc=error, session=self._session)
        else:
            if event is None:
                Trigger.submit_failure(trigger_row.id, session=self._session)
            else:
                Trigger.submit_event(trigger_row.id, event, session=self._session)
        self._session.commit()
        self._session.refresh(ti)


def get_coordinator(queue: str | None) -> BaseCoordinator:
    """
    Return the coordinator that ``[sdk] queue_to_coordinator`` routes ``queue`` to, as a worker picks it.

    :raises TaskLaunchError: when the coordinator cannot be built, which retrying cannot fix.
    """
    try:
        return get_coordinator_manager().for_queue(queue or conf.get("operators", "default_queue"))
    except InvalidCoordinatorError as e:
        raise TaskLaunchError(str(e), retryable=False) from e


def _call_later(delay: float, func: Callable[..., None], *args: Any) -> None:
    timer = threading.Timer(delay, func, args=args)
    timer.daemon = True
    timer.start()


def _signal_groups(pids: list[int], signum: signal.Signals) -> None:
    # The supervisor and the coordinators start each try as the leader of its own process group.
    for pid in pids:
        with suppress(ProcessLookupError):
            os.killpg(pid, signum)


def find_descendants(pid: int) -> list[psutil.Process]:
    try:
        return psutil.Process(pid).children(recursive=True)
    except psutil.NoSuchProcess:
        return []


def stop_processes(processes: list[psutil.Process]) -> None:
    """Terminate ``processes`` that are still running, and kill any still running after ``KILL_DELAY``."""
    for process in processes:
        with suppress(psutil.NoSuchProcess):
            process.terminate()
    _, still_running = psutil.wait_procs(processes, timeout=KILL_DELAY)
    for process in still_running:
        with suppress(psutil.NoSuchProcess):
            process.kill()

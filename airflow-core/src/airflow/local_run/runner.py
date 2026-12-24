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
Run one Dag from a file in a process whose environment already selects the project's home.

Started as ``python -m airflow.local_run REQUEST_FILE`` by :func:`airflow.sdk.definitions.local_run.run_dag_file`,
which set ``AIRFLOW_HOME`` and the database before this interpreter imported Airflow.
"""

from __future__ import annotations

import asyncio
import difflib
import errno
import fcntl
import getpass
import json
import logging
import math
import os
import pickle
import re
import reprlib
import shlex
import shutil
import signal
import sys
import threading
import time
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from types import FrameType
from typing import TYPE_CHECKING, Any, NoReturn, TextIO, TypeVar

import structlog
import tenacity
from jsonschema.exceptions import SchemaError
from packaging.version import Version
from sqlalchemy import event, inspect, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError, PendingRollbackError
from sqlalchemy.orm import joinedload
from sqlalchemy.orm.exc import StaleDataError

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.api.common.mark_tasks import set_dag_run_state_to_failed
from airflow.configuration import conf, ensure_secrets_loaded
from airflow.dag_processing.bundles.manager import DagBundlesManager
from airflow.dag_processing.collection import update_dag_parsing_results_in_db
from airflow.dag_processing.dagbag import BundleDagBag, sync_bag_to_db
from airflow.jobs.job import Job, JobState
from airflow.local_run import BUNDLE_NAME
from airflow.local_run.fork_server import ForkServer
from airflow.local_run.logs import (
    TaskFailure,
    capture_task_log,
    configure_local_run_logging,
    get_task_label,
    read_attempt_failure,
    record_startup_events,
)
from airflow.local_run.ownership import LOCAL_RUN_JOB_TYPE, assign_local_trigger_queue
from airflow.local_run.runtimes import (
    check_native_task_routes,
    check_project_coordinators,
    find_native_dag_importer,
    get_runtime_name,
    iter_bound_outputs,
    parse_native_dag_file,
    warn_if_built_before_its_sources,
)
from airflow.local_run.secrets_backend import LocalRunSecretsBackend
from airflow.local_run.supervised import SupervisedTries, find_descendants, stop_processes
from airflow.local_run.ui import build_run_url, read_live_ui_url
from airflow.models.dag import DagModel
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun
from airflow.models.dynamic_region import load_region_ancestry
from airflow.models.task_coordinates import enclosing_loop
from airflow.models.taskinstance import TaskInstance, TaskInstanceNote, find_task_markers_to_clear
from airflow.models.trigger import Trigger, resolve_input_timeout
from airflow.models.xcom import XCOM_RETURN_KEY, XComModel
from airflow.sdk import DAG
from airflow.sdk._shared.secrets_masker import redact
from airflow.sdk.definitions._internal.loop import get_enclosing_loop
from airflow.sdk.definitions.dag import _run_dag_run_to_completion
from airflow.sdk.definitions.local_run import (
    LAUNCHER_DIRECTORY_PREFIX,
    LOCAL_RUN_ENV,
    PROJECT_HOME_NAME,
    allow_classes_defined_in,
    find_loaded_module,
    find_project_root,
    get_setup_error_kind,
    is_ide_debugger_attached,
    refuse_breakpoint,
)
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.xcom_arg import XComArg
from airflow.sdk.exceptions import LocalRunError  # noqa: SDK001
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import CLASSNAME
from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.definitions.mappedoperator import SerializedMappedOperator
from airflow.serialization.definitions.notset import is_arg_set
from airflow.serialization.encoders import coerce_to_core_timetable
from airflow.serialization.serialized_objects import DagSerialization
from airflow.state import TaskScope, get_state_backend
from airflow.ti_deps.deps.prev_dagrun_dep import PrevDagrunDep
from airflow.utils.db import _REVISION_HEADS_MAP, _get_script_object, initdb, upgradedb
from airflow.utils.log.task_log_address import prepare_task_log_contexts, render_task_log_filename
from airflow.utils.retries import run_with_db_retries
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from uuid import UUID

    from sqlalchemy.orm import Session

    from airflow.dag_processing.processor import DagFileParsingResult
    from airflow.sdk.definitions.local_run import TaskIndex
    from airflow.sdk.types import Operator
    from airflow.serialization.definitions.mappedoperator import Operator as SerializedOperator

# The installed SDK may speak a different protocol. Check its request before running any user code.
PROTOCOL_VERSION = 2
RUN_CREATION_ATTEMPTS = 5
# How often the run's process checks that the process that started it is still there.
PARENT_POLL_SECONDS = 1.0
# What stops a run: Ctrl-C, and the SIGTERM and SIGHUP that reach its process group when the launcher is
# terminated or its terminal closes. Left to their defaults they would end this process, not its tries.
INTERRUPT_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
# How the note of a task instance that a selection left out, or stood in for with inputs, begins. A later
# rerun reads from the note that the task did not run: nothing else records it.
NOT_SELECTED_NOTE = "Not selected: "
NOT_RUN_NOTE = "Not run: "
_DagT = TypeVar("_DagT")

# The locks this process holds on the runs it executes, by lock file; the operating system releases them
# however the process ends.
_run_locks: dict[Path, TextIO] = {}


class MaskedOutputRepr(reprlib.Repr):
    """
    A ``Repr`` that masks secrets in each string before it is escaped and shortened.

    Masking the finished repr would miss a secret that holds a quote or a backslash, which the repr escapes,
    or one longer than the repr's limit, which it cuts out of the middle. An object's own repr escapes a
    secret before this sees it, as it does in a log line, so only the second is avoided there.
    """

    def __init__(self) -> None:
        super().__init__()
        self.maxstring = 80
        self.maxother = 80
        self.maxlist = 10
        self.maxdict = 10

    def repr_str(self, x: str, level: int) -> str:
        return super().repr_str(str(redact(x)), level)

    def repr_instance(self, x: Any, level: int) -> str:
        if isinstance(x, str):
            # A subclass of str, which reprlib does not send to repr_str.
            return self.repr_str(x, level)
        try:
            text = repr(x)
        except Exception:
            return f"<{type(x).__name__} instance at {id(x):#x}>"
        text = str(redact(text))
        if len(text) > self.maxother:
            head = max(0, (self.maxother - 3) // 2)
            tail = max(0, self.maxother - 3 - head)
            text = f"{text[:head]}...{text[len(text) - tail :]}"
        return text


OUTPUT_REPR = MaskedOutputRepr()


class LocalRunSetupError(Exception):
    """The run could not start; the message is shown to the user as is."""

    # What the user has to fix, if the cause is theirs; the caller raises an exception for it, and ``airflow run``
    # exits with a code for it.
    kind: str | None = None


class UsageSetupError(LocalRunSetupError):
    """The run cannot start as asked, e.g. the Dag lacks a selected task."""

    kind = "usage"


class DagFileSetupError(LocalRunSetupError):
    """The Dag file does not give the run a Dag it can run, e.g. it fails to import."""

    kind = "dag_file"


class ConfigSetupError(LocalRunSetupError):
    """The project or this environment is not set up for the run, e.g. its secrets backend."""

    kind = "config"


def main(argv: list[str]) -> int:
    request = json.loads(Path(argv[0]).read_text())
    result_path = Path(request["result_path"])
    watch = LauncherWatch(request.get("parent_pid"))
    try:
        if request.get("version") != PROTOCOL_VERSION:
            raise ConfigSetupError(f"Unsupported local run request version {request.get('version')!r}")
        payload = execute(request, watch)
    except LocalRunSetupError as e:
        payload = {"version": PROTOCOL_VERSION, "error": str(e), "error_kind": e.kind}
    except LocalRunError as e:
        # Raised by the checks a run without a database shares.
        payload = {"version": PROTOCOL_VERSION, "error": str(e), "error_kind": get_setup_error_kind(e)}
    except KeyboardInterrupt:
        payload = {"version": PROTOCOL_VERSION, "cancelled": True}
    watch.stop()
    write_result(result_path, payload)
    if watch.is_orphaned() and result_path.parent.name.startswith(LAUNCHER_DIRECTORY_PREFIX):
        # No one is left to read the result or to remove what the launcher made for this run.
        shutil.rmtree(result_path.parent, ignore_errors=True)
    if payload.get("cancelled"):
        return 130
    if payload.get("error"):
        return 2
    return 0 if payload["state"] == DagRunState.SUCCESS else 1


class LauncherWatch:
    """
    Interrupts this process as Ctrl-C does once the process that started it is gone.

    The launcher stops the run when it is interrupted. Killed, it cannot, and the run's tasks would go on.
    """

    def __init__(self, parent_pid: int | None) -> None:
        self.orphaned = threading.Event()
        self._parent_pid = parent_pid
        self._stopped = threading.Event()

    def start(self) -> None:
        if self._parent_pid:
            threading.Thread(
                target=interrupt_when_orphaned,
                args=(self._parent_pid, self.orphaned, self._stopped),
                daemon=True,
            ).start()

    def stop(self) -> None:
        self._stopped.set()

    def is_orphaned(self) -> bool:
        """Whether the launcher is gone, also if it went after the last check."""
        return self.orphaned.is_set() or (self._parent_pid is not None and os.getppid() != self._parent_pid)


def interrupt_when_orphaned(parent_pid: int, orphaned: threading.Event, stop: threading.Event) -> None:
    """Send this process the interrupt of Ctrl-C once ``parent_pid`` is no longer its parent."""
    while not stop.wait(PARENT_POLL_SECONDS):
        if os.getppid() != parent_pid:
            orphaned.set()
            os.kill(os.getpid(), signal.SIGINT)
            return


def execute(request: dict[str, Any], watch: LauncherWatch | None = None) -> dict[str, Any]:
    warn_if_debugger_not_followed(request)
    os.environ[LOCAL_RUN_ENV] = "1"
    # Debug runs each task try in this process, so that a terminal debugger such as pdb reads the terminal.
    fork_server = None if request.get("debug") else prepare_supervised_tries()
    if watch is not None:
        # After the fork server, which is only forked from a process with no other thread.
        watch.start()
    configure_local_run_logging()
    try:
        return run_requested_dag(request, fork_server=fork_server)
    finally:
        if fork_server is not None:
            fork_server.close()
        # Otherwise dispose_orm() at exit closes the async engine's aiosqlite connections outside an
        # event loop, and SQLAlchemy reports each one as a MissingGreenlet error.
        asyncio.run(settings.dispose_async_engine())


def prepare_supervised_tries() -> ForkServer | None:
    """
    Set up the environment each try's process inherits, and fork the server that starts those processes.

    Called first: a try's process gets this process's state as of now, before logging is routed, the database
    opened or the Dag file imported. A deployment that asked for a new interpreter for each task gets that.
    """
    # The hook explains the debug mode instead of failing to read input. An IDE's debugger follows this
    # process's children, so it takes breakpoint() in a try's own process.
    if not is_ide_debugger_attached():
        os.environ.setdefault(
            "PYTHONBREAKPOINT", f"{refuse_breakpoint.__module__}.{refuse_breakpoint.__qualname__}"
        )
    if conf.getboolean("core", "execute_tasks_new_python_interpreter", fallback=False):
        return None
    return ForkServer.start()


def warn_if_debugger_not_followed(request: dict[str, Any]) -> None:
    """Say why tasks will not stop when the caller runs under an IDE's debugger that did not follow it here."""
    if request.get("ide_debugger") and not is_ide_debugger_attached():
        report(
            "The debugger is attached to this script but not to the run's processes, so it will not stop in "
            'tasks.\nLet it follow subprocesses: "subProcess": true in VS Code\'s launch.json; in PyCharm, '
            '"Attach to subprocess automatically while debugging".'
        )


def run_requested_dag(request: dict[str, Any], *, fork_server: ForkServer | None = None) -> dict[str, Any]:
    source = Path(request["source"])
    root = Path(settings.DAGS_FOLDER)
    home = Path(os.environ["AIRFLOW_HOME"])
    debug = bool(request.get("debug"))
    keep_history = request.get("keep_history", True)
    retries = request.get("retries", True)
    check_project_secrets_backend()
    check_project_coordinators()
    importer = find_native_dag_importer(source, root)
    if importer is not None and debug:
        raise UsageSetupError(
            f"--debug runs each task in this Python process, and the tasks of {source.name} run in the "
            f"runtime of a {get_runtime_name(importer)}"
        )
    if keep_history:
        with explain_history_errors(home):
            ensure_database(home)
    else:
        # The caller made this home for the run alone, so the database is always new.
        initdb()
    parsed: BundleDagBag | DagFileParsingResult
    dag: DAG | SerializedDAG
    if importer is None:
        with record_startup_events():
            bundles = DagBundlesManager()
            parsed = import_dag_file(source, root)
        # A bag can also hold serialized Dags from other language importers; only SDK Dags run in-process.
        dag = select_dag(
            {found_id: found for found_id, found in parsed.dags.items() if isinstance(found, DAG)},
            request.get("dag_id"),
            source,
        )
    else:
        warn_if_built_before_its_sources(source, root, importer)
        with record_startup_events():
            bundles = DagBundlesManager()
            parsed = parse_native_dag_file(source, root)
        selected = select_dag(
            {found.dag_id: found for found in parsed.serialized_dags}, request.get("dag_id"), source
        )
        dag = DagSerialization.from_dict(selected.data)
        check_native_task_routes(dag, importer)
    triggered_by = DagRunTriggeredByType(request["triggered_by"])

    # The thread-local scoped session, as in dag.test(): helpers inside the run loop open
    # ``create_session()`` and must get this same session, or SQLite's write lock deadlocks the thread.
    if settings.Session is None:
        raise RuntimeError("Session not configured. Call configure_orm() first.")
    session = settings.Session()
    selection = read_task_selection(request)
    try:
        with explain_history_errors(home):
            if selection is None:
                scheduler_dag, dag_run = start_run(
                    parsed,
                    dag,
                    source=source,
                    root=root,
                    home=home,
                    bundles=bundles,
                    run_conf=request.get("run_conf"),
                    triggered_by=triggered_by,
                )
                heading = f"Running Dag {dag.dag_id!r} from {source.name} (run {dag_run.run_id})"
            else:
                scheduler_dag, dag_run, heading = start_selected_run(
                    parsed,
                    dag,
                    selection,
                    source=source,
                    root=root,
                    home=home,
                    bundles=bundles,
                    run_conf=request.get("run_conf"),
                    triggered_by=triggered_by,
                )
        # From here on every trigger this process creates is for one of its tries; those created while storing
        # the Dags, for asset watchers, are the project triggerer's.
        event.listen(Trigger, "before_insert", assign_local_trigger_queue)
        interrupted = threading.Event()
        tries = SupervisedTries(session=session, fork_server=fork_server)

        def handle_interrupt(signum, frame):
            interrupted.set()
            # Further Ctrl-C presses would interrupt recording the cancellation.
            for interrupt in INTERRUPT_SIGNALS:
                signal.signal(interrupt, signal.SIG_IGN)
            # A try in a process of its own is interrupted instead; once it ended, the run loop stops.
            if not tries.stop():
                raise KeyboardInterrupt

        def resolve_waits(instances: Collection[TaskInstance]) -> bool:
            expired = []
            now = timezone.utcnow()
            for ti in instances:
                if ti.state == TaskInstanceState.AWAITING_INPUT:
                    if ti.trigger_timeout is None:
                        if keep_history:
                            # The project UI can still supply an answer, even if it starts later.
                            continue
                        raise UsageSetupError(
                            f"Task {ti.task_id!r} needs human input. Set a response timeout for a local run."
                        )
                    if ti.trigger_timeout <= now:
                        expired.append(ti.id)
                elif ti.state is None and scheduler_dag.get_task(ti.task_id).depends_on_past:
                    ti.task = scheduler_dag.get_task(ti.task_id)
                    if PrevDagrunDep().is_met(ti, session=session):
                        continue
                    previous = (
                        DagRun.get_previous_scheduled_dagrun(dag_run.id, session=session)
                        if scheduler_dag.catchup
                        else DagRun.get_previous_dagrun(dag_run, session=session)
                    )
                    if previous is not None and previous.state in (DagRunState.SUCCESS, DagRunState.FAILED):
                        raise UsageSetupError(
                            f"Task {ti.task_id!r} cannot run because depends_on_past is unmet in "
                            f"{previous.run_id}. Fix that run or try again with keep_history=False."
                        )
            if not expired:
                return False
            query = (
                select(TaskInstance)
                .where(TaskInstance.id.in_(expired), TaskInstance.state == TaskInstanceState.AWAITING_INPUT)
                .options(joinedload(TaskInstance.hitl_detail))
            )
            for waiting in session.scalars(query):
                resolve_input_timeout(waiting, now=now, session=session)
            return True

        # Why each task that failed for good failed, for the caller.
        failures: dict[UUID, str] = {}
        ran: set[UUID] = set()

        def report_attempt(ti: TaskInstance, state: str, log_path: Path) -> None:
            ran.add(ti.id)
            failure = None
            if state in (TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY):
                failure = read_attempt_failure(log_path, log_kept=keep_history)
            retry_in = (
                get_retry_delay(ti, session=session) if state == TaskInstanceState.UP_FOR_RETRY else None
            )
            report_task(ti, state, failure, cancelled=interrupted.is_set(), retry_in=retry_in)
            if state == TaskInstanceState.FAILED and failure is not None:
                failures[ti.id] = failure.summary

        @contextmanager
        def capture_try_in_process(ti: TaskInstance) -> Iterator[None]:
            log_path = get_task_log_path(ti, session=session)
            try:
                with capture_task_log(log_path):
                    yield
            except OSError as error:
                raise ConfigSetupError(f"Cannot write task log {log_path}: {error}") from error
            report_attempt(ti, _state_name(ti.state), log_path)

        # Given to the run loop rather than left to it, so that a failing drop_retries is handled as a failed try.
        def run_try_in_process(ti: TaskInstance, task: Operator | SerializedOperator) -> None:
            if not retries:
                drop_retries(ti, session=session)
            tries.run(ti, task, debug=True)

        def run_supervised_try(ti: TaskInstance, task: Operator | SerializedOperator) -> None:
            if not retries:
                drop_retries(ti, session=session)
            outcome, log_path = tries.run(ti, task)
            report_attempt(ti, _state_name(outcome), log_path)

        def announce_input_wait(tis: list[TaskInstance]) -> None:
            ui_url = read_live_ui_url(home)
            report(
                describe_input_wait(
                    [get_task_label(ti.task_id, ti.map_index) for ti in tis],
                    run_url=build_run_url(ui_url, dag_run.dag_id, dag_run.run_id) if ui_url else None,
                    root=root,
                    cwd=Path.cwd(),
                )
            )

        install_interrupt_handlers(handle_interrupt)
        report(heading)
        started = time.monotonic()
        cancelled = False
        try:
            _run_dag_run_to_completion(
                dag,
                dag_run,
                session=session,
                should_stop=interrupted.is_set,
                on_idle=resolve_waits,
                task_context=capture_try_in_process if debug else None,
                execute_try=run_try_in_process if debug else run_supervised_try,
                # A run without history has no project UI to answer in.
                on_awaiting_input=announce_input_wait if keep_history else None,
            )
        except (KeyboardInterrupt, Exception) as error:
            # A task interrupted in this process, in debug mode, leaves what it started running, such as a
            # BashOperator's command in a session of its own.
            stop_processes(find_descendants(os.getpid()))
            session.rollback()
            set_dag_run_state_to_failed(
                dag=scheduler_dag, run_id=dag_run.run_id, commit=True, session=session
            )
            session.commit()
            # The state helper leaves a run active when its teardown tasks still need a scheduler.
            session.refresh(dag_run)
            if dag_run.state == DagRunState.RUNNING:
                _run_dag_run_to_completion(
                    dag, dag_run, session=session, on_idle=resolve_waits, execute_try=run_supervised_try
                )
                dag_run.state = DagRunState.FAILED
            if not isinstance(error, KeyboardInterrupt):
                job = session.get_one(Job, dag_run.creating_job_id)
                job.state = JobState.FAILED
                job.complete_execution(session=session)
                raise
            cancelled = True
        if selection is not None and not cancelled:
            fail_selection_run(dag_run, ran, session=session)
        # While its job runs, the run belongs to this process; once ended, it is an ordinary manual run again.
        # Ending the job commits the run's outcome too.
        job = session.get_one(Job, dag_run.creating_job_id)
        job.state = JobState.SUCCESS
        job.complete_execution(session=session)
        payload = collect_result(
            dag_run.dag_id,
            dag_run.run_id,
            source=source,
            failures=failures,
            ran=ran,
            cancelled=cancelled,
            session=session,
        )
        # The run is read, so the lock that tells its process is alive is not needed any more. Removed under
        # the project lock, which every start takes, so that none sees it half-way.
        with project_lock(home):
            get_run_lock_path(home, dag_run.id).unlink(missing_ok=True)
        ui_url = read_live_ui_url(home) if keep_history else None
        run_url = build_run_url(ui_url, dag_run.dag_id, dag_run.run_id) if ui_url else None
        total = time.monotonic() - request["started_at"]
        report(
            summarize_run(
                payload, time.monotonic() - started, total, home if keep_history else None, run_url=run_url
            )
        )
        return payload
    finally:
        session.close()


def install_interrupt_handlers(handler: Callable[[int, FrameType | None], None]) -> None:
    for interrupt in INTERRUPT_SIGNALS:
        # A hangup that was ignored on purpose, as nohup does, stays ignored.
        if interrupt != signal.SIGHUP or signal.getsignal(interrupt) != signal.SIG_IGN:
            signal.signal(interrupt, handler)


def get_start_attempts() -> tenacity.Retrying:
    """
    Return the retries of a start: those of ``run_with_db_retries``, and of a ``PendingRollbackError`` too.

    The project's Dag processor stores the Dags of a new file in the moment a start does. The one that
    inserts a Dag second fails with an ``IntegrityError``, which storing the Dags retries without rolling
    back, so it ends in a ``PendingRollbackError``. A second attempt sees the Dag.
    """
    return run_with_db_retries().copy(
        retry=tenacity.retry_if_exception_type((DBAPIError, StaleDataError, PendingRollbackError))
    )


def start_run(
    parsed: BundleDagBag | DagFileParsingResult,
    dag: DAG | SerializedDAG,
    *,
    source: Path,
    root: Path,
    home: Path,
    bundles: DagBundlesManager,
    run_conf: dict | None,
    triggered_by: DagRunTriggeredByType,
) -> tuple[SerializedDAG, DagRun]:
    """
    Store the file's Dags and create the run, committed in the thread's session, which the run loop uses.

    Starts in one project take turns. A run that is already executing can still commit between this step's
    reads and its writes, which SQLite in WAL mode reports at once as a locked database instead of waiting;
    only a new transaction gets past it. The new run's lock is taken before the project lock is released, so
    a later start never mistakes this run for an abandoned one.
    """
    if TYPE_CHECKING:
        assert settings.Session is not None
    session = settings.Session()
    # Kept across attempts: an attempt that failed the runs has committed that, so the next finds none.
    abandoned: list[DagRun] = []
    for attempt in get_start_attempts():
        with attempt, project_lock(home):
            try:
                abandoned.extend(fail_abandoned_runs(home, session=session))
                register_dags(parsed, source, root, bundles, session=session)
                session.commit()
                scheduler_dag, dag_run = create_dag_run(dag, run_conf, triggered_by, session=session)
                session.commit()
            except (DBAPIError, PendingRollbackError):
                session.rollback()
                raise
            lock_run(home, dag_run)
    report_abandoned_runs(abandoned)
    return scheduler_dag, dag_run


@dataclass(frozen=True)
class TaskSelection:
    """The tasks a request reruns in an earlier run, and how the run to rerun them in is chosen."""

    task_ids: tuple[str | tuple[str, int], ...]
    task_group_ids: tuple[str, ...]
    include_upstream: bool
    include_downstream: bool
    run_id: str | None
    # Serialized as XCom values are, by task ID; the selected tasks then run alone in a new run.
    inputs: Mapping[str, Any] | None = None
    keep_task_state: bool = False


def read_task_selection(request: dict[str, Any]) -> TaskSelection | None:
    if not request.get("task_ids") and not request.get("task_group_ids"):
        return None
    return TaskSelection(
        # JSON has no tuples; a map index arrives as a [task_id, map_index] list.
        task_ids=tuple(
            marker if isinstance(marker, str) else (marker[0], marker[1])
            for marker in request.get("task_ids") or ()
        ),
        task_group_ids=tuple(request.get("task_group_ids") or ()),
        include_upstream=bool(request.get("include_upstream")),
        include_downstream=bool(request.get("include_downstream")),
        run_id=request.get("run_id"),
        inputs=request.get("inputs"),
        keep_task_state=bool(request.get("keep_task_state")),
    )


def start_selected_run(
    parsed: BundleDagBag | DagFileParsingResult,
    dag: DAG | SerializedDAG,
    selection: TaskSelection,
    *,
    source: Path,
    root: Path,
    home: Path,
    bundles: DagBundlesManager,
    run_conf: dict | None,
    triggered_by: DagRunTriggeredByType,
) -> tuple[SerializedDAG, DagRun, str]:
    """
    Set up the run of the selected tasks, committed in the thread's session; return it and how it was chosen.

    The selected tasks rerun in the run that has their inputs, as Clear does, unless a new conf is given or
    no earlier run has those inputs: a new run then runs them and the tasks they need. Inputs given with the
    request run them alone in a new run. Takes turns with other starts in the project, and records the runs
    whose process ended, as :func:`start_run` does.
    """
    if TYPE_CHECKING:
        assert settings.Session is not None
    session = settings.Session()
    # Kept across attempts: an attempt that failed the runs has committed that, so the next finds none.
    abandoned: list[DagRun] = []
    for attempt in get_start_attempts():
        with attempt, project_lock(home):
            try:
                abandoned.extend(fail_abandoned_runs(home, session=session))
                register_dags(parsed, source, root, bundles, session=session)
                session.commit()
                scheduler_dag = build_scheduler_dag(dag)
                markers = expand_task_selection(scheduler_dag, selection)
                selected = {get_task_id(marker) for marker in markers}
                reused = find_reused_upstream(
                    scheduler_dag, selected, include_upstream=selection.include_upstream
                )
                # A rerun keeps its run's conf, and a new conf can change what the upstream tasks produce.
                in_use: list[str] = []
                earlier = (
                    find_rerun_target(
                        scheduler_dag, selection, selected, reused, home=home, in_use=in_use, session=session
                    )
                    if run_conf is None and selection.inputs is None
                    else None
                )
                if earlier is not None:
                    dag_run = earlier
                    rerun_selection(scheduler_dag, dag_run, markers, selection, session=session)
                    heading = describe_rerun(selection, dag_run.run_id, sorted(reused))
                elif selection.keep_task_state:
                    raise UsageSetupError(describe_missing_task_state(selection, reused, in_use))
                elif selection.inputs is not None:
                    scheduler_dag, dag_run = start_run_with_inputs(
                        dag, markers, selected, selection, run_conf, triggered_by, session=session
                    )
                    heading = (
                        f"Running {describe_selection(selection)} in run {dag_run.run_id}, "
                        f"{describe_inputs(selection)}"
                    )
                else:
                    scheduler_dag, dag_run, first = start_run_for_selection(
                        dag, markers, selected, selection, run_conf, triggered_by, session=session
                    )
                    heading = describe_new_run(
                        selection, dag_run.run_id, first, new_conf=run_conf is not None, in_use=in_use
                    )
                session.commit()
            except Exception:
                session.rollback()
                raise
            lock_run(home, dag_run)
    report_abandoned_runs(abandoned)
    # Clearing gives a run the latest Dag version from the database, which lacks the callbacks.
    dag_run.dag = scheduler_dag
    return scheduler_dag, dag_run, heading


def rerun_selection(
    dag: SerializedDAG,
    dag_run: DagRun,
    markers: list[str | tuple[str, int]],
    selection: TaskSelection,
    *,
    session: Session,
) -> None:
    """
    Clear the selected tasks in ``dag_run`` and take the run over.

    The cleared tries run the file as it is now, and move the run to the file's Dag version. The run is taken
    over by pointing its ``creating_job_id`` at this process's job in the transaction that clears the tasks,
    so that it belongs to this process, as a run it created does, while the cleared tries run.

    The cleared task instances start with no task state unless the selection keeps it, as the UI's Clear
    does: their retries then resume from what their new tries store.
    """
    check_map_indexes(markers, dag_run, session=session)
    dag_run.creating_job_id = start_local_run_job(session=session).id
    task_ids = find_task_markers_to_clear(
        markers,
        dag=dag,
        run_id=dag_run.run_id,
        include_upstream=selection.include_upstream,
        include_downstream=selection.include_downstream,
        session=session,
    )
    # Found before the clear, which can archive these rows, and discarded after it, so a failed clear keeps it.
    discarded: list[TaskScope] = []
    if not selection.keep_task_state:
        for ti in dag.clear(task_ids=task_ids, run_id=dag_run.run_id, dry_run=True, session=session):
            discarded.append(
                TaskScope(
                    dag_id=ti.dag_id,
                    run_id=ti.run_id,
                    task_id=ti.task_id,
                    region_id=ti.region_id,
                    region_index=ti.region_index,
                )
            )
    dag.clear(
        task_ids=task_ids,
        run_id=dag_run.run_id,
        dag_run_state=DagRunState.RUNNING,
        run_on_latest_version=True,
        keep_task_state=selection.keep_task_state,
        session=session,
    )
    for scope in discarded:
        get_state_backend().clear(scope, session=session)


def start_run_for_selection(
    dag: DAG | SerializedDAG,
    markers: list[str | tuple[str, int]],
    selected: set[str],
    selection: TaskSelection,
    run_conf: dict | None,
    triggered_by: DagRunTriggeredByType,
    *,
    session: Session,
) -> tuple[SerializedDAG, DagRun, list[str]]:
    """
    Create a run of the selected tasks and the tasks they need, and record the others as skipped, with a note.

    Returns the run and the upstream tasks that run before the selected ones.
    """
    refuse_map_index_in_new_run(markers)
    scheduler_dag, dag_run = create_dag_run(dag, run_conf, triggered_by, session=session)
    wanted = find_tasks_to_run(scheduler_dag, selected, selection)
    # The upstream tasks come with the teardowns of their setups.
    needed = set(
        scheduler_dag.partial_subset(
            task_ids=wanted, include_upstream=True, include_downstream=False
        ).task_dict
    )
    labels = describe_selection(selection)
    dag_run.note = f"Selected: {labels}"
    for ti in dag_run.get_task_instances(session=session):
        if ti.task_id not in needed:
            # Not set_state(), which gives the task a start date: with the note, that tells a later rerun
            # that the task was left out, not skipped by the Dag, so it has no outputs to reuse.
            ti.state = TaskInstanceState.SKIPPED
            ti.note = f"{NOT_SELECTED_NOTE}{labels} did not need it"
    session.flush()
    first = (task_id for task_id in needed - wanted if not scheduler_dag.task_dict[task_id].is_teardown)
    return scheduler_dag, dag_run, sorted(first)


def start_run_with_inputs(
    dag: DAG | SerializedDAG,
    markers: list[str | tuple[str, int]],
    selected: set[str],
    selection: TaskSelection,
    run_conf: dict | None,
    triggered_by: DagRunTriggeredByType,
    *,
    session: Session,
) -> tuple[SerializedDAG, DagRun]:
    """
    Create a run of the selected tasks alone, in which the inputs are the outputs of the tasks they read.

    The tasks directly upstream of them do not run. They are recorded as succeeded, so that the trigger rules
    let the selected tasks run, but without a start date, like the tasks a selection leaves out, so that a
    later rerun never takes their outputs. The other tasks are skipped, as in :func:`start_run_for_selection`.
    """
    if TYPE_CHECKING:
        assert selection.inputs is not None
    refuse_map_index_in_new_run(markers)
    scheduler_dag, dag_run = create_dag_run(dag, run_conf, triggered_by, session=session)
    wanted = find_tasks_to_run(scheduler_dag, selected, selection)
    before = check_inputs(dag, wanted, selection)
    labels = describe_selection(selection)
    dag_run.note = f"Selected: {labels}, {describe_inputs(selection)}"
    for ti in dag_run.get_task_instances(session=session):
        if ti.task_id in wanted:
            continue
        if ti.task_id in selection.inputs:
            ti.task = scheduler_dag.get_task(ti.task_id)
            give_output(
                ti,
                get_input_task(dag, ti.task_id),
                selection.inputs[ti.task_id],
                note=f"{NOT_RUN_NOTE}its output was given as an input of {labels}",
                session=session,
            )
        elif ti.task_id in before:
            ti.state = TaskInstanceState.SUCCESS
            ti.note = f"{NOT_RUN_NOTE}{labels} ran with inputs instead"
        else:
            ti.state = TaskInstanceState.SKIPPED
            ti.note = f"{NOT_SELECTED_NOTE}{labels} did not need it"
    session.flush()
    return scheduler_dag, dag_run


def fail_selection_run(dag_run: DagRun, ran: set[UUID], *, session: Session) -> None:
    """
    Record a finished run of selected tasks as failed when a task instance in ``ran`` ended failed.

    Airflow judges a run by its leaf tasks, which a selection mostly leaves out: they keep the states of the
    earlier run the selection reruns in, or a new run records them as skipped, so the run would succeed
    whatever the selected tasks did. A run of the whole Dag keeps Airflow's verdict, under which a failure
    that an ``all_done`` leaf follows still succeeds.
    """
    # A try run in this process, in debug mode, commits and closes the thread's session, detaching ``dag_run``.
    dag_run = session.get_one(DagRun, dag_run.id)
    if dag_run.state != DagRunState.SUCCESS:
        return
    failed = dag_run.get_task_instances(state=[TaskInstanceState.FAILED], session=session)
    if any(ti.id in ran for ti in failed):
        dag_run.set_state(DagRunState.FAILED)


def refuse_map_index_in_new_run(markers: list[str | tuple[str, int]]) -> None:
    if mapped := next((marker for marker in markers if isinstance(marker, tuple)), None):
        raise UsageSetupError(
            f"{get_task_label(*mapped)} can be rerun only in a run where {mapped[0]} has expanded; select "
            f"{mapped[0]} to run all of its map indexes"
        )


def find_tasks_to_run(dag: SerializedDAG, selected: set[str], selection: TaskSelection) -> set[str]:
    """Return the selected tasks, and the tasks downstream of them when the selection includes those."""
    wanted = set(selected)
    if selection.include_downstream:
        wanted.update(
            dag.partial_subset(task_ids=selected, include_upstream=False, include_downstream=True).task_dict
        )
    return wanted


def check_inputs(dag: DAG | SerializedDAG, wanted: set[str], selection: TaskSelection) -> set[str]:
    """
    Refuse inputs the tasks in ``wanted`` cannot run alone with; return the tasks directly upstream of them.

    The outputs those tasks read through their arguments must each be given. A task's own code can also pull
    an output, with ``xcom_pull``, so an input for any task directly upstream of them is taken.
    """
    if TYPE_CHECKING:
        assert selection.inputs is not None
    labels = describe_selection(selection)
    before = {
        upstream for task_id in wanted for upstream in dag.task_dict[task_id].upstream_task_ids
    } - wanted
    for task_id, value in selection.inputs.items():
        if not dag.has_task(task_id):
            raise UsageSetupError(
                f"Dag {dag.dag_id!r} has no task {task_id!r}.{suggest_ids(task_id, dag.task_ids)}"
            )
        if task_id not in before:
            allowed = (
                f"Inputs are for {', '.join(sorted(before))}" if before else f"{labels} has no upstream tasks"
            )
            raise UsageSetupError(f"{task_id} is not directly upstream of {labels}. {allowed}.")
        check_input(get_input_task(dag, task_id), value)
    readers: dict[str, set[str]] = {}
    for task_id in wanted:
        for upstream_id, key in iter_read_outputs(get_input_task(dag, task_id)):
            if upstream_id in wanted:
                continue
            if key != XCOM_RETURN_KEY and not has_multiple_outputs(get_input_task(dag, upstream_id)):
                raise UsageSetupError(
                    f"{task_id} reads the XCom {key!r} of {upstream_id}, which no input can give: an input "
                    "is a task's return value"
                )
            readers.setdefault(upstream_id, set()).add(task_id)
    if missing := sorted(readers.keys() - selection.inputs.keys()):
        read_by = sorted({reader for task_id in missing for reader in readers[task_id]})
        raise UsageSetupError(f"No input given for {', '.join(missing)}, read by {', '.join(read_by)}")
    return before


def check_input(task: Operator | SerializedBaseOperator, value: Any) -> None:
    """Refuse a serialized input that ``task`` could not have returned, or that cannot stand in for its output."""
    if task.get_closest_mapped_task_group() is not None or is_in_loop(task):
        raise UsageSetupError(
            f"{task.task_id} is in a mapped task group or a loop, where no input can stand in for its output"
        )
    if isinstance(task, MappedOperator):
        if not isinstance(value, list):
            raise UsageSetupError(
                f"{task.task_id} is mapped, so its input is a list of the outputs of its map indexes"
            )
        outputs = value
    else:
        outputs = [value]
        if has_mapped_dependants(task) and not (isinstance(value, list) or is_plain_dict(value)):
            raise UsageSetupError(
                f"{task.task_id} feeds a mapped task, so its input must be a list or a dict"
            )
    if has_multiple_outputs(task) and not all(output is None or is_plain_dict(output) for output in outputs):
        raise UsageSetupError(f"{task.task_id} has multiple_outputs, so its input must be a dict")


def is_in_loop(task: Operator | SerializedBaseOperator) -> bool:
    # The SDK's helper walks SDK task groups only; the groups of a native Dag's tasks are serialized ones.
    if isinstance(task, SerializedBaseOperator):
        return enclosing_loop(task) is not None
    return get_enclosing_loop(task) is not None


def get_input_task(dag: DAG | SerializedDAG, task_id: str) -> Operator | SerializedBaseOperator:
    """Return the task ``task_id`` of ``dag``, which runs with inputs, or whose output is one."""
    task = dag.task_dict[task_id]
    if isinstance(task, SerializedMappedOperator):
        # No runtime of another language maps a task yet.
        raise UsageSetupError(f"{task_id} is a mapped task of a native Dag, which --input does not support")
    return task


def iter_read_outputs(task: Operator | SerializedBaseOperator) -> Iterator[tuple[str, str]]:
    """Yield the ID of each task whose XCom ``task``'s arguments read, with the XCom's key."""
    if isinstance(task, SerializedBaseOperator):
        for upstream_id in iter_bound_outputs(task):
            yield upstream_id, XCOM_RETURN_KEY
        return
    if isinstance(task, MappedOperator):
        arguments: tuple[Any, ...] = (task.partial_kwargs, task._get_specified_expand_input())
    else:
        arguments = (task,)
    for argument in arguments:
        for upstream, key in XComArg.iter_xcom_references(argument):
            yield upstream.task_id, key


def has_mapped_dependants(task: Operator | SerializedBaseOperator) -> bool:
    return next(task.iter_mapped_dependants(), None) is not None


def has_multiple_outputs(task: Operator | SerializedBaseOperator) -> bool:
    if isinstance(task, MappedOperator):
        # A decorated task has the attribute; another operator keeps it with the arguments of its partial().
        return bool(getattr(task, "multiple_outputs", task.partial_kwargs.get("multiple_outputs")))
    return task.multiple_outputs


def is_plain_dict(value: Any) -> bool:
    """Whether ``value`` is a serialized dict, rather than an object serialized as one."""
    return isinstance(value, dict) and CLASSNAME not in value


def give_output(
    ti: TaskInstance, task: Operator | SerializedBaseOperator, value: Any, *, note: str, session: Session
) -> None:
    """
    Record ``ti`` as succeeded with ``value``, a serialized input, as its output, pushed as a try pushes it.

    A mapped task's input holds the output of each map index, so ``ti`` is first expanded to one instance each.
    """
    tis: Sequence[TaskInstance]
    if isinstance(task, MappedOperator):
        tis, _ = ti.expand_mapped_task(session=session, length=len(value))
        outputs, mapped_length = value, None
    else:
        tis, outputs = [ti], [value]
        mapped_length = len(value) if has_mapped_dependants(task) else None
    for each in tis:
        each.note = note
    # An empty expansion leaves the task skipped, as it would in any run.
    for each, output in zip(tis, outputs):
        each.state = TaskInstanceState.SUCCESS
        if output is None:
            continue
        if has_multiple_outputs(task):
            for key, item in output.items():
                XComModel.set_for_attempt(
                    task_instance_id=each.id, key=key, value=item, serialize=False, session=session
                )
        XComModel.set_for_attempt(
            task_instance_id=each.id,
            key=XCOM_RETURN_KEY,
            value=output,
            serialize=False,
            mapped_length=mapped_length,
            session=session,
        )


def expand_task_selection(dag: SerializedDAG, selection: TaskSelection) -> list[str | tuple[str, int]]:
    """Return the selected tasks, with every task of each selected task group; an unknown ID is refused."""
    markers: list[str | tuple[str, int]] = []
    for marker in selection.task_ids:
        task_id = get_task_id(marker)
        if not dag.has_task(task_id):
            raise UsageSetupError(
                f"Dag {dag.dag_id!r} has no task {task_id!r}.{suggest_ids(task_id, dag.task_ids)}"
            )
        markers.append(marker)
    group_ids = [group_id for group_id in dag.task_group_dict if group_id]
    for group_id in selection.task_group_ids:
        if group_id not in group_ids:
            raise UsageSetupError(
                f"Dag {dag.dag_id!r} has no task group {group_id!r}.{suggest_ids(group_id, group_ids)}"
            )
        markers.extend(task.task_id for task in dag.task_group_dict[group_id].iter_tasks())
    return list(dict.fromkeys(markers))


def get_task_id(marker: str | tuple[str, int]) -> str:
    return marker[0] if isinstance(marker, tuple) else marker


def suggest_ids(given: str, known: list[str]) -> str:
    close = difflib.get_close_matches(given, known, n=3)
    return f" Did you mean {' or '.join(repr(match) for match in close)}?" if close else ""


def find_reused_upstream(dag: SerializedDAG, selected: set[str], *, include_upstream: bool) -> set[str]:
    """Return the tasks upstream of the selected ones whose outputs the rerun reads from its run."""
    if include_upstream:
        return set()
    return set(
        dag.partial_subset(
            task_ids=selected, include_upstream=True, include_downstream=False, exclude_original=True
        ).task_dict
    )


def find_rerun_target(
    dag: SerializedDAG,
    selection: TaskSelection,
    selected: set[str],
    reused: set[str],
    *,
    home: Path,
    in_use: list[str],
    session: Session,
) -> DagRun | None:
    """
    Return the run to rerun the selection in: the one asked for, else the latest finished run that has its inputs.

    A run has the inputs when every task whose outputs the rerun reads succeeded or was skipped by the Dag,
    and every selected task has an instance in it. Returns None when no earlier run has them.

    The run returned is locked. A finished run can still be locked: the process that ran it holds its lock
    until it exits, and a run that another start has taken over holds it while the run goes on. Such a run is
    not taken, which would make that process's run fail when its tasks are cleared under it. The IDs of the
    runs that were skipped for it are added to ``in_use``.
    """
    if selection.run_id is not None:
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag.dag_id, DagRun.run_id == selection.run_id)
        )
        if dag_run is None:
            raise UsageSetupError(f"Dag {dag.dag_id!r} has no run {selection.run_id!r} in this project")
        if dag_run.state not in State.finished_dr_states:
            raise UsageSetupError(
                f"Run {dag_run.run_id} is still {dag_run.state}; rerun its tasks once it has finished"
            )
        if missing := find_missing_tasks(dag_run, selected, session=session):
            raise UsageSetupError(
                f"Run {dag_run.run_id} has no {', '.join(missing)}: the Dag gained "
                f"{'it' if len(missing) == 1 else 'them'} after that run. Run the whole Dag instead."
            )
        if lacking := find_missing_inputs(dag_run, reused, session=session):
            raise UsageSetupError(
                f"Run {dag_run.run_id} lacks the outputs {describe_selection(selection)} needs: "
                f"{', '.join(lacking)} did not run successfully"
            )
        if not try_lock_run(home, dag_run):
            raise UsageSetupError(
                f"Run {dag_run.run_id} is in use by another airflow run; rerun its tasks once that ends"
            )
        return dag_run
    finished = session.scalars(
        select(DagRun)
        .where(DagRun.dag_id == dag.dag_id, DagRun.state.in_(State.finished_dr_states))
        .order_by(DagRun.run_after.desc(), DagRun.id.desc())
    )
    for dag_run in finished:
        if not find_missing_tasks(dag_run, selected, session=session) and not find_missing_inputs(
            dag_run, reused, session=session
        ):
            if try_lock_run(home, dag_run):
                return dag_run
            in_use.append(dag_run.run_id)
    return None


def find_missing_tasks(dag_run: DagRun, task_ids: set[str], *, session: Session) -> list[str]:
    """Return the tasks among ``task_ids`` that have no instance in ``dag_run``, e.g. added to the Dag since."""
    present = set(
        session.scalars(
            select(TaskInstance.task_id).where(
                TaskInstance.dag_id == dag_run.dag_id,
                TaskInstance.run_id == dag_run.run_id,
                TaskInstance.task_id.in_(task_ids),
                TaskInstance.working_set.is_(True),
            )
        )
    )
    return sorted(task_ids - present)


def find_missing_inputs(dag_run: DagRun, task_ids: set[str], *, session: Session) -> list[str]:
    """
    Return the tasks among ``task_ids`` that did not succeed in ``dag_run``, nor were skipped by the Dag.

    A run of selected tasks skips the ones it does not need, and records the ones that inputs stood in for as
    succeeded, without a start date and with a note that says so. They have no outputs to reuse, unlike the
    tasks the Dag skips, such as a mapped task with nothing to map over: those have no start date either.
    """
    done: dict[str, bool] = {}
    for task_id, state, start_date, note in session.execute(
        select(TaskInstance.task_id, TaskInstance.state, TaskInstance.start_date, TaskInstanceNote.content)
        .outerjoin(TaskInstanceNote, TaskInstanceNote.ti_id == TaskInstance.id)
        .where(
            TaskInstance.dag_id == dag_run.dag_id,
            TaskInstance.run_id == dag_run.run_id,
            TaskInstance.task_id.in_(task_ids),
            TaskInstance.working_set.is_(True),
        )
    ):
        left_out = (
            start_date is None and note is not None and note.startswith((NOT_SELECTED_NOTE, NOT_RUN_NOTE))
        )
        # Every map index of a mapped task has to have finished.
        done[task_id] = (
            done.get(task_id, True)
            and not left_out
            and state in (TaskInstanceState.SUCCESS, TaskInstanceState.SKIPPED)
        )
    return sorted(task_id for task_id in task_ids if not done.get(task_id, False))


def check_map_indexes(markers: list[str | tuple[str, int]], dag_run: DagRun, *, session: Session) -> None:
    for task_id, map_index in (marker for marker in markers if isinstance(marker, tuple)):
        indexes = sorted(
            session.scalars(
                select(TaskInstance.map_index).where(
                    TaskInstance.dag_id == dag_run.dag_id,
                    TaskInstance.run_id == dag_run.run_id,
                    TaskInstance.task_id == task_id,
                    TaskInstance.working_set.is_(True),
                )
            )
        )
        if map_index in indexes:
            continue
        if indexes == [-1]:
            raise UsageSetupError(f"Task {task_id!r} is not mapped; select it as {task_id}")
        raise UsageSetupError(
            f"Task {task_id!r} has no map index {map_index} in run {dag_run.run_id}; "
            f"it has {', '.join(map(str, indexes))}"
        )


def describe_selection(selection: TaskSelection) -> str:
    labels = [
        get_task_label(*marker) if isinstance(marker, tuple) else marker for marker in selection.task_ids
    ]
    labels += [f"task group {group_id}" for group_id in selection.task_group_ids]
    return ", ".join(labels)


def describe_rerun(selection: TaskSelection, run_id: str, reused: list[str]) -> str:
    message = f"Rerunning {describe_selection(selection)} in run {run_id}"
    message += f", with the outputs of {', '.join(reused)}" if reused else ""
    return message + (", keeping task state" if selection.keep_task_state else "")


def describe_missing_task_state(selection: TaskSelection, reused: set[str], in_use: list[str]) -> str:
    labels = describe_selection(selection)
    if in_use:
        return (
            f"Run {in_use[0]} has what {labels} needs but is in use by another airflow run, so there is no "
            "task state to keep yet. Rerun once that ends."
        )
    reason = (
        f"No earlier run has the outputs {labels} needs" if reused else f"No earlier run to rerun {labels} in"
    )
    return (
        f"{reason}, so there is no task state to keep. Without keeping task state, {labels} runs in a new "
        "run, which starts with none."
    )


def describe_new_run(
    selection: TaskSelection, run_id: str, first: list[str], *, new_conf: bool, in_use: list[str]
) -> str:
    labels = describe_selection(selection)
    if new_conf:
        reason = "A new conf needs a new run"
    elif in_use:
        reason = f"Run {in_use[0]} has what {labels} needs but is in use by another airflow run"
    elif first:
        reason = f"No earlier run has the outputs {labels} needs"
    else:
        reason = f"No earlier run to rerun {labels} in"
    if first:
        return f"{reason}; running {', '.join(first)} first, in run {run_id}"
    return f"{reason}; running {labels} in run {run_id}"


def describe_inputs(selection: TaskSelection) -> str:
    return f"with inputs for {', '.join(sorted(selection.inputs or ()))}"


def get_run_lock_path(home: Path, dag_run_id: int) -> Path:
    return home / "runs" / f"{dag_run_id}.lock"


def try_lock_run(home: Path, dag_run: DagRun) -> bool:
    """Hold ``dag_run``'s lock until this process ends, however it ends; return False if another holds it."""
    path = get_run_lock_path(home, dag_run.id)
    if path in _run_locks:
        return True
    path.parent.mkdir(exist_ok=True)
    lock_file = path.open("w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.close()
        return False
    _run_locks[path] = lock_file
    return True


def lock_run(home: Path, dag_run: DagRun) -> None:
    """Hold the lock of a run this process created, or already took, until it ends."""
    if not try_lock_run(home, dag_run):
        raise BlockingIOError(f"The lock of run {dag_run.run_id} is held by another process")


def is_run_lock_held(path: Path) -> bool:
    """Whether a process holds the run lock at ``path``: the process that drives the run is still there."""
    try:
        lock_file = path.open("r")
    except FileNotFoundError:
        return False
    with lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def fail_abandoned_runs(home: Path, *, session: Session) -> list[DagRun]:
    """
    Record as failed, and return, each run whose process ended before the run did; fail that process's job.

    A run's process holds the run's lock until it ends, and the operating system releases the lock however it
    ends. The process can end before recording the run's outcome when it is killed, or in debug mode when a
    task ends it, e.g. with ``os._exit``. It can also end after recording the outcome but before ending its
    job, which would keep the project's scheduler away from the run for good; that job is failed too. A run
    whose process still holds its lock is left alone. Call under the project lock, which every start and the
    process that drives a run's end take, so that none is seen half-way, and which a start holds until it has
    taken the lock of a run it reruns, so that removing a lock file here cannot remove that one's.

    Failing a run commits the session, as ``set_dag_run_state_to_failed`` changes nothing otherwise; the
    caller commits the rest.
    """
    candidates = list(
        session.execute(
            select(Job, DagRun)
            .join(DagRun, DagRun.creating_job_id == Job.id)
            .where(Job.job_type == LOCAL_RUN_JOB_TYPE, Job.state == JobState.RUNNING)
        )
    )
    abandoned = []
    dag_bag = DBDagBag()
    for job, dag_run in candidates:
        if is_run_lock_held(get_run_lock_path(home, dag_run.id)):
            continue
        if dag_run.state not in State.finished_dr_states:
            if (scheduler_dag := dag_bag.get_dag_for_run(dag_run, session=session)) is not None:
                set_dag_run_state_to_failed(
                    dag=scheduler_dag, run_id=dag_run.run_id, commit=True, session=session
                )
            else:
                # The API's way of ending a run's tries needs the run's Dag, so without it they stay as they were.
                dag_run.set_state(DagRunState.FAILED)
            abandoned.append(dag_run)
        # The file is free, so no process holds it; one that takes it next creates it again.
        get_run_lock_path(home, dag_run.id).unlink(missing_ok=True)
        job.state = JobState.FAILED
        job.end_date = timezone.utcnow()
    return abandoned


def report_abandoned_runs(dag_runs: list[DagRun]) -> None:
    """Say which runs ``fail_abandoned_runs`` recorded as failed, once that is committed."""
    for dag_run in dag_runs:
        report(
            f"Recorded run {dag_run.run_id} of Dag {dag_run.dag_id!r} as failed: its process ended before "
            "the run finished"
        )


def drop_retries(ti: TaskInstance, *, session: Session) -> None:
    """
    Make the attempt about to start the task instance's last, whatever its ``retries`` say.

    The Execution API retries an attempt while ``try_number <= max_tries``. An attempt's ``try_number`` is set when
    its row is created, as a clear or a mapped task's expansion creates them, except a first attempt's: that is 0
    until it starts. The attempt's start commits the change.
    """
    ti.max_tries = max(ti.try_number - 1, 0)
    # A try run in this process commits and closes the thread's session, detaching the run loop's other task
    # instances, so a change to the object alone could be lost.
    session.execute(update(TaskInstance).where(TaskInstance.id == ti.id).values(max_tries=ti.max_tries))


def get_task_log_path(ti: TaskInstance, *, session: Session) -> Path:
    """Return the file the UI reads for this attempt: its run's log template under ``base_log_folder``."""
    context = prepare_task_log_contexts([ti], session=session)[ti.id]
    relative = render_task_log_filename(ti, ti.try_number, context=context)
    return Path(conf.get("logging", "base_log_folder")) / relative


def get_retry_delay(ti: TaskInstance, *, session: Session) -> timedelta | None:
    """Return how long the retry of ``ti``'s failed attempt waits, as the run loop will work it out."""
    # The failed attempt's row is archived; its successor waits for the retry.
    next_try = DagRun.fetch_task_instance(
        dag_id=ti.dag_id, dag_run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index, session=session
    )
    if next_try is None or next_try.state != TaskInstanceState.UP_FOR_RETRY:
        return None
    # Rows read from the database have no task, which the delay is computed from.
    next_try.task = ti.task
    return max(next_try.next_retry_datetime(session=session) - timezone.utcnow(), timedelta(0))


def report(message: str) -> None:
    """Show progress on stderr, keeping the user's stdout for their own output."""
    print(message, file=sys.stderr, flush=True)


def report_task(
    ti: TaskInstance,
    state: str,
    failure: TaskFailure | None,
    *,
    cancelled: bool,
    retry_in: timedelta | None = None,
) -> None:
    """Report a finished attempt in ``state``; ``failure`` is why it failed, held back from the terminal."""
    label = get_task_label(ti.task_id, ti.map_index)
    if ti.try_number > 1 and state != "up_for_retry":
        # A rerun's try, or one after retries; the retry line already numbers its attempt.
        label += f" (try {ti.try_number})"
    if state == "success":
        report(f"  ✓ {label}")
    elif cancelled and state in ("failed", "up_for_retry"):
        report(f"  ✗ {label} cancelled")
    elif state == "up_for_retry":
        when = f" in {_describe_delay(retry_in)}" if retry_in else ""
        reason = f": {failure.summary}" if failure is not None else ""
        report(f"  ↻ {label} failed attempt {ti.try_number} of {ti.max_tries + 1}, retrying{when}{reason}")
    elif state == "failed":
        report(f"  ✗ {label} failed")
        if failure is not None:
            report(failure.details)
            if hint := suggest_allowed_class(failure.summary):
                report(hint)
    else:
        report(f"  · {label} {state}")


def describe_input_wait(labels: Sequence[str], *, run_url: str | None, root: Path, cwd: Path) -> str:
    """Say which tasks wait for a response, and how to give it in the project's UI, which may not be running."""
    waiting = (
        f"Waiting for a response to {labels[0]}."
        if len(labels) == 1
        else f"Waiting for responses to {', '.join(labels)}."
    )
    if run_url is not None:
        return f"{waiting} Respond in the project UI: {run_url}"
    command = "airflow standalone --project"
    # The command finds its project from the folder it runs in.
    if find_project_root(cwd / PROJECT_HOME_NAME) != root:
        command = f"cd {shlex.quote(str(root))} && {command}"
    return f"{waiting} To respond, start the project UI in another terminal: {command}"


def suggest_allowed_class(failure: str) -> str | None:
    """Say how the project allows a class that a task failed to deserialize, given the task's error."""
    match = re.match(r"ImportError: (\S+) was not found in allow list for deserialization imports", failure)
    if match is None:
        return None
    # Airflow imports a Dag file under a name made from the file's path, which differs from one machine to another.
    pattern = re.sub(r"^unusual_prefix_[0-9a-f]+_", "unusual_prefix_*_", match[1])
    return f'To allow it, add it to pyproject.toml: [tool.airflow] allowed_deserialization_classes = ["{pattern}"]'


def summarize_run(
    payload: dict[str, Any], elapsed: float, total: float, home: Path | None, *, run_url: str | None = None
) -> str:
    """
    Say how the run ended, and where its history is.

    ``elapsed`` is the time its tasks took, and ``total`` that of the whole run, from the call that started it.
    ``home`` is None for a run that kept no history, and ``run_url`` is the run's page in the project's UI when
    its server is running. Under an IDE's debugger, a run whose tasks failed also says how to have the debugger
    stop where they failed.
    """
    times = f"{elapsed:.1f}s ({total:.1f}s total)"
    hint = ""
    if payload["cancelled"]:
        outcome = f"Cancelled after {times}"
    elif payload["state"] == DagRunState.SUCCESS:
        outcome = f"Succeeded in {times}"
    else:
        failed = sorted(
            get_task_label(task_id, map_index)
            for (task_id, map_index), state in payload["task_states"].items()
            if state == "failed"
        )
        outcome = f"Failed in {times}" + (f": {', '.join(failed)}" if failed else "")
        # The task's error is handled, and recorded, so a debugger stops on it only when told to.
        if failed and is_ide_debugger_attached():
            hint = (
                "\nTo stop where a task fails, turn on User Uncaught Exceptions in VS Code's Breakpoints view, "
                "or On raise and Ignore library files on PyCharm's Python exception breakpoint."
            )
    if run_url:
        where = f"View it at {run_url}"
    elif home:
        where = f"History: {home}"
    else:
        where = "No history kept"
    return f"{outcome}. {where}{hint}"


@contextmanager
def project_lock(home: Path) -> Iterator[None]:
    with open(home / ".lock", "w") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        yield


def check_project_secrets_backend() -> None:
    """Create the secrets backend ``pyproject.toml`` names now, so a mistake in it stops the run before it starts."""
    for backend in ensure_secrets_loaded():
        if isinstance(backend, LocalRunSecretsBackend) and backend.backend_path:
            try:
                backend.get_backends()
            except Exception as e:
                raise ConfigSetupError(
                    f"The secrets backend {backend.backend_path} that pyproject.toml names could not be set up: "
                    f"{type(e).__name__}: {e}"
                ) from None


# The errors of a project directory that cannot be written to, as opposed to the errors of whatever else a start does.
HISTORY_ERRNOS = frozenset({errno.EACCES, errno.EPERM, errno.EROFS, errno.ENOSPC, errno.EDQUOT, errno.ENOENT})


@contextmanager
def explain_history_errors(home: Path) -> Iterator[None]:
    """Turn what keeps the project's history from being used into a setup error that says what and where."""
    try:
        yield
    except DBAPIError as e:
        message = f"The project database in {home} cannot be used: {e.orig}."
        if "locked" in str(e.orig):
            message += " Another airflow run is writing to it; run again when that ends."
        elif any(cause in str(e.orig) for cause in ("readonly", "unable to open", "disk is full")):
            message += f" Check the permissions and the free space of {home}."
        else:
            message += f" If it is damaged, delete {home} to start a new history."
        raise ConfigSetupError(message) from None
    except OSError as e:
        if e.errno not in HISTORY_ERRNOS:
            raise
        raise ConfigSetupError(f"The project directory {home} cannot be used: {e}") from None


def ensure_database(home: Path) -> None:
    """Create the project database, or migrate it to this Airflow version; refuse one it cannot use."""
    with project_lock(home):
        with create_session() as session:
            current = read_schema_revision(session)
        if current is None:
            report(f"Creating the project database in {home} (first run only)")
            initdb()
            return
        if current == get_newest_revision():
            return
        # Imported only when the schema may need migrating: importing Alembic is a noticeable part of a rerun.
        from alembic.util import CommandError

        script = _get_script_object()
        if current in script.get_heads():
            return
        try:
            script.get_revision(current)
        except CommandError:
            raise ConfigSetupError(
                f"The project database in {home} was created by a newer Airflow version (schema {current}). "
                f"Upgrade Airflow, or delete {home} to start a new history."
            ) from None
        report(f"Upgrading the project database in {home} to this Airflow version")
        upgradedb()


def read_schema_revision(session: Session) -> str | None:
    """Return the schema revision Alembic recorded in the database, None for a new database."""
    if not inspect(session.connection()).has_table("alembic_version"):
        return None
    return session.scalar(text("SELECT version_num FROM alembic_version"))


def get_newest_revision() -> str:
    """Return the newest migration's revision, which a prek hook keeps in ``_REVISION_HEADS_MAP``."""
    return _REVISION_HEADS_MAP[max(_REVISION_HEADS_MAP, key=Version)]


def import_dag_file(source: Path, root: Path) -> BundleDagBag:
    """
    Import ``source`` the way Airflow discovers Dags; its ``__main__`` block does not run.

    Imports in the file resolve from the project root, as they do in each task's process and when deployed,
    not from the file's own directory as under ``python file.py``.
    """
    started = time.monotonic()
    bag = BundleDagBag(dag_folder=source, bundle_path=root, bundle_name=BUNDLE_NAME, collect_dags=False)
    bag.collect_dags(dag_folder=source, only_if_updated=False, safe_mode=False)
    if bag.import_errors:
        details = "\n".join(error.rstrip() for error in bag.import_errors.values())
        hint = suggest_project_root_import(details, source, root)
        raise DagFileSetupError(f"Importing {source} failed:\n{details}" + (f"\n{hint}" if hint else ""))
    structlog.get_logger(logger_name="task").info(
        "Local run startup parse complete",
        bundle_name=BUNDLE_NAME,
        bundle_version=None,
        dag_file=source.relative_to(root).as_posix(),
        dag_file_parse_ms=int((time.monotonic() - started) * 1000),
        parsed_at=timezone.utcnow().isoformat(),
    )
    return bag


def suggest_project_root_import(import_error: str, source: Path, root: Path) -> str | None:
    """Name the import that works for a missing module that is next to a Dag file below the project root."""
    if source.parent == root or not (match := re.search(r"No module named '([^'.]+)", import_error)):
        return None
    name = match.group(1)
    if not ((source.parent / f"{name}.py").is_file() or (source.parent / name).is_dir()):
        return None
    package = ".".join(source.parent.relative_to(root).parts)
    # ``python sub/pipeline.py`` puts sub/, not the project root, on the path of the caller's own process.
    return (
        f"{name!r} is next to {source.name}, but Dag files import from the project root, as when deployed: "
        f"import it as {package}.{name}, and run the file as `python -m {package}.{source.stem}` from the "
        f"project root, or with `airflow run`."
    )


def select_dag(dags: Mapping[str, _DagT], dag_id: str | None, source: Path) -> _DagT:
    """Return the Dag of ``dags``, those ``source`` defines, that ``dag_id`` names, or the only one."""
    if dag_id is None:
        if len(dags) == 1:
            return next(iter(dags.values()))
        if not dags:
            raise DagFileSetupError(
                f"No Dags found in {source}. Create the Dag at module level, for example `workflow = example()`."
            )
        raise UsageSetupError(
            f"{source} defines several Dags ({', '.join(sorted(dags))}); choose one with --dag-id."
        )
    if dag_id not in dags:
        defined = f" It defines: {', '.join(sorted(dags))}." if dags else ""
        # A file that defines other Dags was most likely given the wrong Dag ID.
        error = UsageSetupError if dags else DagFileSetupError
        if source.suffix != ".py":
            raise error(f"{source} does not define Dag {dag_id!r}.{defined}")
        raise error(
            f"{source} does not define Dag {dag_id!r} at module level.{defined} A local run imports the file "
            "the way Airflow discovers Dags, so the Dag must be created at module level."
        )
    return dags[dag_id]


def register_dags(
    parsed: BundleDagBag | DagFileParsingResult,
    source: Path,
    root: Path,
    bundles: DagBundlesManager,
    *,
    session: Session,
) -> None:
    """Store the file's Dags; a Dag ID still defined by another existing file in the project is refused."""
    bundles.sync_bundles_to_db(session=session)
    # The Dag rows reference the bundle row; without a flush SQLAlchemy may insert them first.
    session.flush()
    relative = source.relative_to(root).as_posix()
    if isinstance(parsed, BundleDagBag):
        dag_ids = list(parsed.dags)
    else:
        dag_ids = [dag.dag_id for dag in parsed.serialized_dags]
    for dag_model in session.scalars(select(DagModel).where(DagModel.dag_id.in_(dag_ids))):
        other = dag_model.relative_fileloc
        if other and other != relative and (root / other).exists():
            raise DagFileSetupError(
                f"Dag ID {dag_model.dag_id!r} is already used by {other} in this project; "
                "rename one of the Dags so their histories stay separate."
            )
    if isinstance(parsed, BundleDagBag):
        sync_bag_to_db(parsed, BUNDLE_NAME, None, session=session)
        return
    # sync_bag_to_db leaves out what a runtime parsed; stored as the Dag processor stores it, with the Dag's own
    # source for the Code page.
    update_dag_parsing_results_in_db(
        BUNDLE_NAME,
        None,
        parsed.serialized_dags,
        {},
        None,
        set(),
        session=session,
        files_parsed={(BUNDLE_NAME, relative)},
        dag_source_codes=parsed.dag_source_codes,
    )


def build_scheduler_dag(dag: DAG | SerializedDAG) -> SerializedDAG:
    if isinstance(dag, SerializedDAG):
        # A native Dag file's runtime serialized the Dag, and it has no callbacks to copy.
        return dag
    dag.validate()
    scheduler_dag = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(dag))
    # Serialization drops callbacks; the run loop finds them on the scheduler Dag, as in dag.test().
    scheduler_dag.on_success_callback = dag.on_success_callback  # type: ignore[attr-defined]
    scheduler_dag.on_failure_callback = dag.on_failure_callback  # type: ignore[attr-defined]
    return scheduler_dag


def find_login_name() -> str | None:
    """Return the name of the user running, or None where the system has no name for their ID, as a container can."""
    try:
        return getpass.getuser()
    except (KeyError, OSError):
        return None


def start_local_run_job(*, session: Session) -> Job:
    """Add the running job of this process, which the run it drives names as its ``creating_job_id``."""
    job = Job(job_type=LOCAL_RUN_JOB_TYPE, state=JobState.RUNNING)
    session.add(job)
    session.flush()
    return job


def create_dag_run(
    dag: DAG | SerializedDAG, run_conf: dict | None, triggered_by: DagRunTriggeredByType, *, session: Session
) -> tuple[SerializedDAG, DagRun]:
    """
    Create a new run with its own logical date.

    ``get_or_create_dagrun`` (used by ``dag.test()``) deletes a run sharing the logical date, which a
    concurrent local run of the same Dag could hit; here a collision retries with a fresh timestamp.
    """
    scheduler_dag = build_scheduler_dag(dag)
    check_params(scheduler_dag, run_conf)
    timetable = coerce_to_core_timetable(dag.timetable)
    # Committed with the run, so that the run never exists without the job that drives it.
    job = start_local_run_job(session=session)
    for _ in range(RUN_CREATION_ATTEMPTS):
        now = timezone.coerce_datetime(timezone.utcnow())
        try:
            with session.begin_nested():
                dag_run = scheduler_dag.create_dagrun(
                    run_id=DagRun.generate_run_id(
                        run_type=DagRunType.MANUAL, logical_date=now, run_after=now
                    ),
                    logical_date=now,
                    data_interval=timetable.infer_manual_data_interval(run_after=now),
                    run_after=now,
                    conf=run_conf,
                    run_type=DagRunType.MANUAL,
                    state=DagRunState.RUNNING,
                    triggered_by=triggered_by,
                    triggering_user_name=find_login_name(),
                    start_date=now,
                    creating_job_id=job.id,
                    session=session,
                )
        except IntegrityError:
            continue
        return scheduler_dag, dag_run
    raise LocalRunSetupError(f"Could not create a unique run for Dag {dag.dag_id!r}; run it again")


def check_params(dag: SerializedDAG, run_conf: dict | None) -> None:
    """
    Refuse a run whose params do not validate, as creating it would, but say whether the Dag or the conf is wrong.

    A Dag only validates its params' defaults when it has a schedule, so a default can be wrong until a run.
    """
    for name, param in dag.params.deep_merge(run_conf).items():
        if not is_arg_set(param.value):
            raise UsageSetupError(f"Dag {dag.dag_id!r} needs a value for param {name!r} in the run's conf")
        try:
            param.resolve(raises=True)
        except SchemaError as e:
            raise DagFileSetupError(
                f"Dag {dag.dag_id!r} gives param {name!r} an invalid schema: {str(e).splitlines()[0]}"
            ) from None
        except Exception as e:
            reason = str(e).splitlines()[0]
            if name in (run_conf or {}):
                raise UsageSetupError(
                    f"The run's conf gives Dag {dag.dag_id!r} an invalid {name!r}: {reason}"
                ) from None
            raise DagFileSetupError(
                f"Dag {dag.dag_id!r} gives param {name!r} an invalid default: {reason}"
            ) from None


def collect_result(
    dag_id: str,
    run_id: str,
    *,
    source: Path,
    failures: dict[UUID, str],
    ran: set[UUID],
    cancelled: bool,
    session: Session,
) -> dict[str, Any]:
    """
    Read the run's outcome; each output is pickled on its own, so one the caller cannot load spares the rest.

    Outputs are read the way a downstream task reads them, and each comes with a short repr made here, where
    the Dag file is imported. ``ran`` holds the task instances this process ran.
    """
    session.expire_all()
    dag_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id)).one()
    task_instances = session.scalars(
        select(TaskInstance).where(TaskInstance.dag_id == dag_id, TaskInstance.run_id == run_id)
    ).all()
    regions = load_region_ancestry(
        {ti.region_id for ti in task_instances}, dag_id=dag_id, run_id=run_id, session=session
    )

    def get_index(ti: TaskInstance) -> TaskIndex:
        # Mapped positions start over in each iteration of the enclosing loop.
        indexes = [ti.region_index]
        region = regions.get(ti.region_id)
        while (
            region is not None
            and region.parent_region_id is not None
            and region.parent_region_index is not None
        ):
            indexes.append(region.parent_region_index)
            region = regions[region.parent_region_id]
        return indexes[0] if len(indexes) == 1 else tuple(reversed(indexes))

    indexes = {ti.id: get_index(ti) for ti in task_instances}
    task_states = {(ti.task_id, indexes[ti.id]): _state_name(ti.state) for ti in task_instances}
    dag_module = find_loaded_module(source)
    if dag_module is not None:
        allow_classes_defined_in(dag_module)
    outputs: dict[tuple[str, TaskIndex, str], bytes] = {}
    output_reprs: dict[tuple[str, TaskIndex, str], str] = {}
    output_errors: dict[tuple[str, TaskIndex, str], str] = {}
    for row in session.scalars(XComModel.get_many(run_id=run_id, dag_ids=dag_id, region_id=None)):
        key = (row.task_id, indexes[row.task_instance_id], row.key)
        try:
            value = XCom.deserialize_value(row)
            output_reprs[key] = str(redact(OUTPUT_REPR.repr(value)))
            outputs[key] = pickle.dumps(value)
        except Exception as e:
            output_errors[key] = f"{type(e).__name__}: {e}"
    return {
        "version": PROTOCOL_VERSION,
        "dag_id": dag_id,
        "run_id": run_id,
        "state": _state_name(dag_run.state),
        "task_states": task_states,
        "outputs": outputs,
        "output_reprs": output_reprs,
        "output_errors": output_errors,
        "dag_module": dag_module,
        "failures": {
            (ti.task_id, indexes[ti.id]): failures[ti.id] for ti in task_instances if ti.id in failures
        },
        "ran": frozenset((ti.task_id, indexes[ti.id]) for ti in task_instances if ti.id in ran),
        "cancelled": cancelled,
    }


def exit_without_teardown(code: int) -> NoReturn:
    """
    End the process once the result is written, without the interpreter's teardown.

    Tearing down Airflow's import graph takes about half a second, which every run would pay. The run is
    committed and the result file and task logs are closed by now; what remains is closing the database
    connections and flushing output.
    """
    settings.dispose_orm()
    logging.shutdown()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def write_result(path: Path, payload: dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(pickle.dumps(payload))
    os.replace(tmp, path)


def _state_name(state: Any) -> str:
    return "none" if state is None else str(getattr(state, "value", state))


def _describe_delay(delay: timedelta) -> str:
    minutes, seconds = divmod(math.ceil(delay.total_seconds()), 60)
    hours, minutes = divmod(minutes, 60)
    return " ".join(
        f"{value}{unit}" for value, unit in ((hours, "h"), (minutes, "m"), (seconds, "s")) if value
    )

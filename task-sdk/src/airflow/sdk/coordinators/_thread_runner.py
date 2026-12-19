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
"""Child process for one Dag bundle version. No Execution API client lives here."""

from __future__ import annotations

import socket
import sys
import threading
from contextlib import ExitStack, suppress
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, BinaryIO, cast

import structlog
from structlog.contextvars import bind_contextvars

from airflow.dag_processing.bundles.base import BundleVersionLock  # noqa: SDK002
from airflow.sdk._shared.secrets_masker import isolated_secrets_masker
from airflow.sdk.configuration import conf
from airflow.sdk.definitions._internal.contextmanager import _thread_context
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.exceptions import AirflowRescheduleException, AirflowTaskTerminated
from airflow.sdk.execution_time import task_runner
from airflow.sdk.execution_time.comms import CommsDecoder, RescheduleTask, StartupDetails
from airflow.sdk.execution_time.supervisor import _make_process_nondumpable, block_orm_access
from airflow.sdk.log import configure_logging

if TYPE_CHECKING:
    from airflow.sdk.execution_time.comms import ToSupervisor, ToTask

_parse_lock = threading.Lock()
_log = structlog.get_logger(logger_name="task")


class _TaskStream:
    """Route cached loggers and Python streams to the calling task's socket."""

    def __init__(self, default: Any) -> None:
        self.target: ContextVar[Any] = ContextVar("stream", default=default)

    # BytesLogger caches both bound methods when it is constructed.
    def write(self, data: Any) -> int:
        return self.target.get().write(data)

    def flush(self) -> None:
        self.target.get().flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.target.get(), name)


_stdout = _TaskStream(sys.stdout)
_stderr = _TaskStream(sys.stderr)
_logs = _TaskStream(sys.stderr.buffer)
_comms: ContextVar[CommsDecoder[ToTask, ToSupervisor]] = ContextVar("comms")
_status: ContextVar[socket.socket] = ContextVar("status")


def _is_stopped() -> bool:
    # The supervisor closes the write side to cancel just this task.
    try:
        return not _status.get().recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT)
    except BlockingIOError:
        return False
    except ConnectionResetError:
        return True


class _ThreadComms:
    """Resolve SDK calls made through the module global in the current task context."""

    def __bool__(self) -> bool:
        return _comms.get(None) is not None

    def __getattr__(self, name: str) -> Any:
        if _is_stopped():
            raise AirflowTaskTerminated("Task supervisor closed the channel")
        return getattr(_comms.get(), name)


def _execute(msg: StartupDetails) -> int:
    what = msg.ti
    bind_contextvars(
        ti_id=str(what.id),
        dag_id=what.dag_id,
        task_id=what.task_id,
        run_id=what.run_id,
        try_number=what.try_number,
        map_index=what.map_index,
    )
    if msg.ti_context.dag_run.team_name or conf.get("core", "default_impersonation", fallback=None):
        raise ValueError("Route tasks with a team or default impersonation to a process worker")
    with (
        task_runner._make_task_span(msg),
        BundleVersionLock(bundle_name=msg.bundle_info.name, bundle_version=msg.bundle_info.version),
    ):
        # Dag construction uses process-wide stacks. Parse a fresh operator for every run.
        try:
            with _parse_lock:
                ti = task_runner.parse(msg, _log)
        except AirflowRescheduleException as exc:
            task_runner.SUPERVISOR_COMMS.send(
                RescheduleTask(reschedule_date=exc.reschedule_date, end_date=datetime.now(tz=UTC))
            )
            return 0
        if (
            isinstance(ti.task, MappedOperator)
            or ti.task.run_as_user
            or ti.task.execution_timeout is not None
        ):
            raise ValueError(
                "Route mapped tasks and tasks with run_as_user or execution_timeout to a process worker"
            )
        context = ti.get_template_context()
        if _is_stopped():
            return 1
        try:
            state, _, error = task_runner.run(ti, context, _log)
            if not _is_stopped():
                context["exception"] = error
                task_runner.finalize(ti, state, context, _log, error)
        finally:
            if _is_stopped():
                ti.task.on_kill()
        return int(ti._terminal_state_send_failed)


def _run_task(channels: list[socket.socket]) -> None:
    stdout, stderr, requests, logs, status = channels
    with stdout, stderr, requests, logs, status, ExitStack() as stack, isolated_secrets_masker():
        _stdout.target.set(stack.enter_context(stdout.makefile("w", encoding="utf-8", buffering=1)))
        _stderr.target.set(stack.enter_context(stderr.makefile("w", encoding="utf-8", buffering=1)))
        _logs.target.set(stack.enter_context(logs.makefile("wb", buffering=0)))
        _thread_context.set([])
        _status.set(status)
        comms: CommsDecoder[ToTask, ToSupervisor] = CommsDecoder(socket=requests, log=_log)
        _comms.set(comms)
        code = 1
        try:
            status.sendall(b"R")
            msg = comms._get_response()
            if not isinstance(msg, StartupDetails):
                raise TypeError("Expected task startup details")
            code = _execute(msg)
        except BaseException:
            if not _is_stopped():
                _log.exception("Threaded task failed")
        finally:
            with suppress(OSError):
                status.sendall(bytes([code]))


def _serve(control: socket.socket) -> None:
    control.set_inheritable(False)
    _make_process_nondumpable()
    block_orm_access()
    configure_logging(json_output=True, output=cast("BinaryIO", _logs), sending_to_supervisor=True)
    sys.stdout, sys.stderr = _stdout, _stderr
    task_runner.SUPERVISOR_COMMS = cast("CommsDecoder[ToTask, ToSupervisor]", _ThreadComms())
    task_runner.stats.initialize(
        factory=task_runner.stats_utils.get_stats_factory(),
        export_legacy_names=conf.getboolean("metrics", "legacy_names_on"),
    )
    while True:
        data, fds, _, _ = socket.recv_fds(control, 1, 5)
        if not data:
            return
        with ExitStack() as stack:
            channels = [stack.enter_context(socket.socket(fileno=fd)) for fd in fds]
            if len(channels) != 5:
                raise ValueError("Incomplete set of task channels")
            for channel in channels:
                channel.set_inheritable(False)
            threading.Thread(target=_run_task, args=(channels,), daemon=True).start()
            stack.pop_all()


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as control:
        _serve(control)

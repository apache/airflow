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
The Python sidecar process of the tasks of a language SDK runtime, and the supervisor's handle on it.

Each job is a module of ``jobs``, listed in ``_JOBS``, that names its calls and the functions that run them.
The supervisor services the sidecar from the task's selector, so a sidecar call never blocks the task's
request loop.
"""

from __future__ import annotations

import contextlib
import selectors
import signal
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Generic, Protocol, cast
from uuid import UUID

import attrs
import structlog
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from airflow.sdk.coordinators._sidecar.comms import (
    AwaitSidecarCall,
    ReplyT,
    SidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
    SidecarExit,
)
from airflow.sdk.coordinators._sidecar.context import SidecarCallHandler, SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import xcom
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    ConnectionResult,
    ErrorResponse,
    GetConnection,
    GetVariable,
    MaskSecret,
    VariableResult,
)
from airflow.sdk.execution_time.supervisor import (
    ResponseSent,
    WatchedSubprocess,
    register_request_method,
    task_process_uses_exec,
)
from airflow.sdk.execution_time.timeout import TimeoutPosix

if TYPE_CHECKING:
    from socket import socket
    from typing import Self

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client

log: FilteringBoundLogger = structlog.get_logger(logger_name="python_sidecar")

EXIT_TIMEOUT = 10.0
"""Seconds that a process gets to exit after it is told to, before it is killed."""
STOPPED_ERROR = "The Python sidecar was stopped"


class SidecarJob(Protocol):
    """What a module of ``jobs`` provides."""

    CALL_TYPES: tuple[type[SidecarCall[Any]], ...]

    def build_handlers(self, ctx: SidecarContext) -> dict[type[SidecarCall[Any]], SidecarCallHandler]:
        """Map each call of the job to the function that runs it."""


_JOBS: tuple[SidecarJob, ...] = (xcom,)

SIDECAR_CALL_TYPES: tuple[type[SidecarCall[Any]], ...] = tuple(
    call_type for job in _JOBS for call_type in job.CALL_TYPES
)
"""The calls that the sidecar takes, which are the calls of all its jobs."""

SIDECAR_REQUESTS: tuple[type[BaseModel], ...] = (GetConnection, GetVariable, MaskSecret)
"""The requests that the sidecar sends the supervisor while it runs a call, such as secrets lookups."""

# Written out, since mypy cannot read a union built at run time. A test checks them against the tuples above.
_ToSidecar = Annotated[
    xcom.XComBackendCall | SidecarExit | ConnectionResult | VariableResult | ErrorResponse,
    Field(discriminator="type"),
]
_FromSidecar = Annotated[
    AwaitSidecarCall | SidecarCallDone | SidecarCallFailed | GetConnection | GetVariable | MaskSecret,
    Field(discriminator="type"),
]


def send_unless_exited(
    process: WatchedSubprocess,
    msg: BaseModel | None,
    request_id: int,
    error: ErrorResponse | None = None,
    **dump_opts: bool,
) -> bool:
    """Send ``msg`` to ``process``, and return False instead once the process has exited."""
    if process.stdin not in process._open_sockets:
        return False
    try:
        process.send_msg(msg, request_id=request_id, error=error, **dump_opts)
    except (BrokenPipeError, ConnectionResetError):
        return False
    return True


def read_reply(call: SidecarCall[ReplyT], done: SidecarCallDone) -> ReplyT | SidecarCallFailed:
    """Return the reply in ``done`` as the reply type of ``call``, or a failure if it is not one."""
    try:
        return cast("ReplyT", call.get_reply_adapter().validate_python(done.reply))
    except ValidationError as e:
        # Leave out the input, which may hold an XCom value.
        errors = e.errors(include_url=False, include_input=False)
        return SidecarCallFailed(
            error=f"The Python sidecar answered {type(call).__name__} with an invalid reply: {errors}"
        )


@attrs.frozen
class PendingCall(Generic[ReplyT]):
    """A call that the process has not answered, and what to do with its outcome."""

    call: SidecarCall[ReplyT]
    finish: Callable[[ReplyT | SidecarCallFailed], None]

    def fail(self, error: str) -> None:
        self.finish(SidecarCallFailed(error=error))


@attrs.define(kw_only=True)
class PythonSidecar(WatchedSubprocess):
    """
    The process that runs the Python jobs of the task of a language SDK runtime.

    The process asks for a call, runs it, and answers with its reply, which is also how it asks for the
    next call. The requests that a call sends reach the API server through ``client``.
    """

    client: Client
    decoder: ClassVar[TypeAdapter[_FromSidecar]] = TypeAdapter(_FromSidecar)

    _call_request_id: int | None = attrs.field(default=None, init=False)
    _queued_calls: deque[PendingCall[Any]] = attrs.field(factory=deque, init=False)
    _running_call: PendingCall[Any] | None = attrs.field(default=None, init=False)
    _running_since: float | None = attrs.field(default=None, init=False)
    _stopping: bool = attrs.field(default=False, init=False)

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        id: UUID,
        client: Client,
        logger: FilteringBoundLogger,
        selector: selectors.BaseSelector,
    ) -> Self:
        return super().start(
            id=id,
            client=client,
            # The selector of the task this process serves, so that the task's request loop services both.
            selector=selector,
            logger=logger,
            target=run_sidecar,
            use_exec=task_process_uses_exec(),
        )

    @property
    def can_run_a_call(self) -> bool:
        """Whether the process can still be sent a call, which a process that has exited cannot."""
        return self.stdin in self._open_sockets

    @property
    def running_call(self) -> SidecarCall[Any] | None:
        """The call that the process has been sent and has not answered."""
        return None if self._running_call is None else self._running_call.call

    @property
    def running_since(self) -> float | None:
        """The ``time.monotonic()`` at which the running call was sent."""
        return self._running_since

    def send_call(
        self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]
    ) -> None:
        """
        Send ``call`` to the process, which answers it by calling ``finish`` with its reply.

        The process runs one call at a time, so a call waits its turn. ``finish`` takes ``SidecarCallFailed``
        for a call that fails, or that the process never answers, such as when it exits while the call waits.

        :raises ValueError: when the sidecar takes no call of this type.
        """
        self.check_call_type(call)
        self._queued_calls.append(PendingCall(call, finish))
        self._send_next_call()

    @staticmethod
    def check_call_type(call: SidecarCall[Any]) -> None:
        """
        Check that the sidecar takes calls of the type of ``call``.

        :raises ValueError: when the sidecar takes no call of this type.
        """
        if type(call) not in SIDECAR_CALL_TYPES:
            raise ValueError(f"The Python sidecar takes no {type(call).__name__}")

    def _send_next_call(self) -> None:
        """Hand the process its oldest waiting call, or ``SidecarExit`` once stopping, if it asks and runs none."""
        if self._call_request_id is None or self._running_call is not None:
            return
        if self._stopping:
            request_id, self._call_request_id = self._call_request_id, None
            send_unless_exited(self, SidecarExit(), request_id)
            return
        if not self._queued_calls:
            return
        self._running_call = self._queued_calls.popleft()
        self._running_since = time.monotonic()
        request_id, self._call_request_id = self._call_request_id, None
        if not send_unless_exited(self, self._running_call.call, request_id):
            self._fail_waiting_calls("The Python sidecar exited before it was sent a call")

    def _fail_waiting_calls(self, error: str) -> None:
        """Answer every call the process has not answered with ``error``."""
        running = self._take_running()
        if running is not None:
            running.fail(error)
        self._fail_queued_calls(error)

    def _take_running(self) -> PendingCall[Any] | None:
        running, self._running_call = self._running_call, None
        self._running_since = None
        return running

    def _fail_queued_calls(self, error: str) -> None:
        """Answer every call that has not been sent to the process with ``error``."""
        for pending in self.take_queued_calls():
            pending.fail(error)

    def take_queued_calls(self) -> list[PendingCall[Any]]:
        """
        Take the calls that were not sent to the process, which stay unanswered.

        The caller must answer each, or send it to another process. It was never sent here, so it cannot run twice.
        """
        queued = list(self._queued_calls)
        self._queued_calls.clear()
        return queued

    def kill_now(self) -> PendingCall[Any] | None:
        """
        Kill the process without letting it finish, for a call that does not return.

        Returns the call that the process was running, which stays unanswered for the caller to answer.
        The calls still queued fail, so take them first to keep them.
        """
        self._stopping = True
        running = self._take_running()
        if self._exit_code is None:
            try:
                self._signal_subprocess(signal.SIGKILL)
            except self._process.ProcessNotFound:
                self._exit_code = -1
            else:
                # Not serviced through the selector, which is shared with the task and so with its requests.
                with contextlib.suppress(self._process.TimeoutExpired):
                    self._exit_code = self._process.wait(timeout=EXIT_TIMEOUT)
        self._close_sockets()
        self._fail_queued_calls(STOPPED_ERROR)
        return running

    def stop(self, error: str = STOPPED_ERROR) -> None:
        """Let the sidecar exit, and kill it if it does not exit in time, failing the calls it did not answer with ``error``."""
        self._stopping = True
        # A queued call must not run after its task is over.
        self._fail_queued_calls(error)
        deadline = time.monotonic() + EXIT_TIMEOUT
        if self.can_run_a_call:
            if self._exit_code is None:
                self._send_next_call()
            # The selector is shared with the task, so it is serviced only while this process is alive.
            while self._open_sockets and (now := time.monotonic()) < deadline:
                self._service_subprocess(max_wait_time=deadline - now)
        if self._exit_code is None:
            with contextlib.suppress(self._process.TimeoutExpired):
                self._exit_code = self._process.wait(timeout=max(0.0, deadline - time.monotonic()))
        # Before the kill, which would fail the calls as if the process had crashed.
        self._fail_waiting_calls(error)
        if self._exit_code is None:
            self.kill(signal.SIGTERM, force=True)
        self._close_sockets()

    def _close_sockets(self) -> None:
        # The selector belongs to the task.
        for sock in list(self._open_sockets):
            self._on_socket_closed(sock)
            sock.close()

    def _on_socket_closed(self, sock: socket) -> None:
        super()._on_socket_closed(sock)
        if sock is self.stdin:
            # The process has exited, or is exiting.
            self._fail_waiting_calls("The Python sidecar exited before it answered")

    def _take_running_call(self, req_id: int) -> PendingCall[Any] | None:
        """Take the call that request ``req_id`` answers, which also asks for the next call."""
        self._call_request_id = req_id
        running = self._take_running()
        self._send_next_call()
        return running

    def _handle_await_call(
        self, msg: AwaitSidecarCall, log: FilteringBoundLogger, req_id: int
    ) -> ResponseSent:
        self._call_request_id = req_id
        self._send_next_call()
        return ResponseSent.ALREADY_SENT

    def _handle_call_done(self, msg: SidecarCallDone, log: FilteringBoundLogger, req_id: int) -> ResponseSent:
        if (running := self._take_running_call(req_id)) is not None:
            running.finish(read_reply(running.call, msg))
        return ResponseSent.ALREADY_SENT

    def _handle_call_failed(
        self, msg: SidecarCallFailed, log: FilteringBoundLogger, req_id: int
    ) -> ResponseSent:
        if (running := self._take_running_call(req_id)) is not None:
            running.finish(msg)
        return ResponseSent.ALREADY_SENT

    _request_handlers = {
        **WatchedSubprocess._get_shared_request_handlers(*SIDECAR_REQUESTS),
        **dict(
            [
                register_request_method(AwaitSidecarCall, _handle_await_call),
                register_request_method(SidecarCallDone, _handle_call_done),
                register_request_method(SidecarCallFailed, _handle_call_failed),
            ]
        ),
    }


def _build_call_handlers(ctx: SidecarContext) -> dict[type[SidecarCall[Any]], SidecarCallHandler]:
    """Map each call that the sidecar takes to the function that runs it, as its job builds it with ``ctx``."""
    handlers: dict[type[SidecarCall[Any]], SidecarCallHandler] = {}
    for job in _JOBS:
        for call_type, handler in job.build_handlers(ctx).items():
            if call_type in handlers:
                raise ValueError(f"Two Python sidecar jobs take {call_type.__name__}")
            handlers[call_type] = handler
    return handlers


class _SidecarComms(CommsDecoder[_ToSidecar, _FromSidecar]):
    """The sidecar's channel to the supervisor, whose requests a call's timeout does not interrupt."""

    def send(self, msg: _FromSidecar) -> _ToSidecar | None:
        # Signal handlers run only in the main thread, so only its requests can be interrupted.
        if threading.current_thread() is not threading.main_thread():
            return super().send(msg)
        # A timeout raised between a request and its response would leave the response on the socket, to be
        # read as the next call, so an alarm is held until the response is read. Masking SIGALRM is not
        # enough, since another thread can take the signal and its handler then still runs mid-request.
        alarms: list[int] = []
        handler = signal.signal(signal.SIGALRM, lambda signum, frame: alarms.append(signum))
        try:
            return super().send(msg)
        finally:
            signal.signal(signal.SIGALRM, handler)
            if alarms:
                signal.raise_signal(signal.SIGALRM)


class _CallTimedOut(AirflowTaskTimeout):
    """A call ran past its ``timeout``, unlike an ``AirflowTaskTimeout`` that its job raises."""


class _CallTimeout(TimeoutPosix):
    """The ``timeout`` of a call, which ``answer_call`` logs as the call's, not as the task's."""

    def handle_timeout(self, signum, frame):
        raise _CallTimedOut(self.error_message)


def run_sidecar() -> None:
    """Run the calls that the supervisor sends, until it sends ``SidecarExit``."""
    from airflow.sdk.execution_time import task_runner
    from airflow.sdk.execution_time.xcom import XCom

    comms = _SidecarComms(log=log, body_decoder=TypeAdapter(_ToSidecar))
    # The secrets backends of a task process look up Connections and Variables through SUPERVISOR_COMMS.
    task_runner.SUPERVISOR_COMMS = comms  # type: ignore[assignment]
    _serve_calls(comms, _build_call_handlers(SidecarContext(xcom=XCom)))


def answer_call(handle: SidecarCallHandler, call: SidecarCall[Any]) -> SidecarCallDone | SidecarCallFailed:
    """
    Run ``call`` with ``handle``, and return its reply, or its failure if it raises or runs past its timeout.

    A call that times out fails, and the process keeps serving, with the state of its jobs.
    """
    limit = call.timeout
    try:
        if limit is None:
            reply = handle(call)
        else:
            with _CallTimeout(limit, f"{type(call).__name__} timed out"):
                reply = handle(call)
        return SidecarCallDone(reply=call.get_reply_adapter().dump_python(reply, mode="json"))
    except (AirflowTaskTimeout, Exception) as e:
        # Any other AirflowTaskTimeout was raised by the job, so it is the call's error.
        if isinstance(e, _CallTimedOut):
            log.error("Python sidecar call timed out", call=type(call).__name__, timeout=limit)
            return SidecarCallFailed(
                error=f"{type(call).__name__} did not finish within its timeout of {limit}s"
            )
        log.exception("Python sidecar call failed", call=repr(call))
        return SidecarCallFailed(error=f"{type(e).__name__}: {e}")


def _serve_calls(
    comms: CommsDecoder[Any, Any], handlers: Mapping[type[SidecarCall[Any]], SidecarCallHandler]
) -> None:
    call = comms.send(AwaitSidecarCall())
    while isinstance(call, SidecarCall):
        if (handle := handlers.get(type(call))) is None:
            log.error("No Python sidecar handler takes this call", call=type(call).__name__)
            answer: SidecarCallDone | SidecarCallFailed = SidecarCallFailed(
                error=f"The Python sidecar takes no {type(call).__name__}"
            )
        else:
            answer = answer_call(handle, call)
        call = comms.send(answer)
    if call is not None and not isinstance(call, SidecarExit):
        # Answering it would put the sidecar's answers out of step with the supervisor's calls.
        log.error(
            "The Python sidecar received a message that is not a call; exiting", message=type(call).__name__
        )

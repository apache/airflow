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

``PythonSidecar`` only carries calls to one process, one at a time. The ``SidecarClient`` queues the calls,
and replaces a process that exits or gets stuck. The supervisor services the sidecar from the task's
selector, so a sidecar call never blocks the task's request loop.
"""

from __future__ import annotations

import contextlib
import functools
import operator
import signal
import threading
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Generic, cast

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
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    ConnectionResult,
    DagRunStateResult,
    DRCount,
    ErrorResponse,
    GetConnection,
    GetDagRunState,
    GetDRCount,
    GetPreviousDagRun,
    GetPrevSuccessfulDagRun,
    GetTICount,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    MaskSecret,
    PreviousDagRunResult,
    PrevSuccessfulDagRunResult,
    TICount,
    VariableKeysResult,
    VariableResult,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.supervisor import (
    ResponseSent,
    WatchedSubprocess,
    register_request_method,
    task_process_uses_exec,
)
from airflow.sdk.execution_time.timeout import TimeoutPosix

if TYPE_CHECKING:
    import selectors
    from socket import socket
    from typing import Self
    from uuid import UUID

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client
    from airflow.sdk.coordinators._sidecar.app import SidecarApp, SidecarCallHandler
    from airflow.sdk.coordinators._sidecar.context import SidecarContext

log: FilteringBoundLogger = structlog.get_logger(logger_name="python_sidecar")

EXIT_TIMEOUT = 10.0
"""Seconds that a process gets to exit after it is told to, before it is killed."""
STOPPED_ERROR = "The Python sidecar was stopped"
EXITED_ERROR = "The Python sidecar exited before it answered"

SIDECAR_REQUESTS: tuple[type[BaseModel], ...] = (
    GetConnection,
    GetDagRunState,
    GetDRCount,
    GetPreviousDagRun,
    GetPrevSuccessfulDagRun,
    GetTICount,
    GetVariable,
    GetVariableKeys,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    MaskSecret,
)
"""
The requests that the sidecar sends the supervisor while it runs a call, such as secrets lookups.

The XCom requests answer with the stored row, which the sidecar reads through its own XCom backend, so
the supervisor never calls back into a sidecar that is busy.
"""

_SIDECAR_REQUEST_ANSWERS: tuple[type[BaseModel], ...] = (
    ConnectionResult,
    DagRunStateResult,
    DRCount,
    ErrorResponse,
    PreviousDagRunResult,
    PrevSuccessfulDagRunResult,
    TICount,
    VariableKeysResult,
    VariableResult,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
"""What the supervisor answers ``SIDECAR_REQUESTS`` with. ``MaskSecret`` is not answered."""

_SIDECAR_MESSAGES: tuple[type[BaseModel], ...] = (
    AwaitSidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
    *SIDECAR_REQUESTS,
)

_FromSidecar = Annotated[
    AwaitSidecarCall
    | SidecarCallDone
    | SidecarCallFailed
    | GetConnection
    | GetDagRunState
    | GetDRCount
    | GetPreviousDagRun
    | GetPrevSuccessfulDagRun
    | GetTICount
    | GetVariable
    | GetVariableKeys
    | GetXCom
    | GetXComCount
    | GetXComSequenceItem
    | GetXComSequenceSlice
    | MaskSecret,
    Field(discriminator="type"),
]


def build_decoder(app: SidecarApp) -> TypeAdapter[Any]:
    """Return the decoder of what the supervisor sends a sidecar that runs ``app``."""
    union: Any = functools.reduce(operator.or_, (*app.call_types, SidecarExit, *_SIDECAR_REQUEST_ANSWERS))
    return TypeAdapter(Annotated[union, Field(discriminator="type")])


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
        return cast("ReplyT", call.reply_adapter.validate_python(done.reply))
    except ValidationError as e:
        # Leave out the input, which may hold an XCom value.
        errors = e.errors(include_url=False, include_input=False)
        return SidecarCallFailed(
            error=f"The Python sidecar answered {type(call).__name__} with an invalid reply: {errors}"
        )


# TODO: Other process watchers that fork while another process's channels are open may need this too. If so,
#  move it to a module every WatchedSubprocess can use.
def close_inherited_sockets(
    selector: selectors.BaseSelector, target: Callable[[], None]
) -> Callable[[], None]:
    """
    Return a ``target`` that first closes the sockets that a forked process inherits from ``selector``.

    They are the supervisor's ends of the task's channels. A copy kept in the sidecar stops the kernel from
    closing one when the supervisor does, so the runtime would never see the end of its stream. Only the
    copies are closed: unregistering them would change the epoll set that the supervisor shares.
    """

    def run() -> None:
        for key in list((selector.get_map() or {}).values()):
            with contextlib.suppress(Exception):
                cast("socket", key.fileobj).close()
        target()

    return run


@attrs.frozen
class PendingCall(Generic[ReplyT]):
    """A call that has not been answered, and what to do with its outcome."""

    call: SidecarCall[ReplyT]
    finish: Callable[[ReplyT | SidecarCallFailed], None]
    queued_at: float = attrs.field(factory=time.monotonic)
    """The ``time.monotonic()`` at which the call started to wait for a process."""

    def fail(self, error: str) -> None:
        self.finish(SidecarCallFailed(error=error))


@attrs.define(kw_only=True)
class PythonSidecar(WatchedSubprocess):
    """
    One process of the Python sidecar, which runs one call at a time.

    The process asks for a call, runs it, and answers with its reply, which also asks for the next call.
    ``on_ready`` runs each time the process waits for a call, and ``on_exit`` once it has exited or is
    exiting, after its running call fails. The requests that a call sends reach the API server through
    ``client``.
    """

    client: Client
    on_ready: Callable[[PythonSidecar], None]
    on_exit: Callable[[PythonSidecar], None]
    started_at: float = attrs.field(factory=time.monotonic)
    """The ``time.monotonic()`` at which the process was started."""
    kill_at: float | None = attrs.field(default=None, init=False)
    """The ``time.monotonic()`` after which ``reap`` kills the process if it has not exited."""
    decoder: ClassVar[TypeAdapter[_FromSidecar]] = TypeAdapter(_FromSidecar)

    _call_request_id: int | None = attrs.field(default=None, init=False)
    _running_call: PendingCall[Any] | None = attrs.field(default=None, init=False)
    _running_since: float | None = attrs.field(default=None, init=False)
    _has_started: bool = attrs.field(default=False, init=False)
    _has_answered: bool = attrs.field(default=False, init=False)
    _exiting: bool = attrs.field(default=False, init=False)
    _killed: bool = attrs.field(default=False, init=False)

    @classmethod
    def start(  # type: ignore[override]
        cls,
        *,
        id: UUID,
        client: Client,
        logger: FilteringBoundLogger,
        selector: selectors.BaseSelector,
        target: Callable[[], None],
        on_ready: Callable[[PythonSidecar], None],
        on_exit: Callable[[PythonSidecar], None],
    ) -> Self:
        use_exec = task_process_uses_exec()
        return super().start(
            id=id,
            client=client,
            # The selector of the task this process serves, so that the task's request loop services both.
            selector=selector,
            logger=logger,
            # A fresh interpreter inherits no socket, but a forked process does.
            target=target if use_exec else close_inherited_sockets(selector, target),
            use_exec=use_exec,
            # Its own process group, as a task process has, so stopping it also stops what a map() callable
            # started.
            new_process_group=True,
            on_ready=on_ready,
            on_exit=on_exit,
        )

    @property
    def has_started(self) -> bool:
        """Whether the process has asked for its first call, which it does once it can run one."""
        return self._has_started

    @property
    def has_answered(self) -> bool:
        """Whether the process has answered a call, which shows that it can run one."""
        return self._has_answered

    @property
    def is_idle(self) -> bool:
        """Whether the process waits for a call, so that ``send_call`` sends it at once."""
        return self._call_request_id is not None and self._running_call is None and not self._exiting

    @property
    def running_call(self) -> SidecarCall[Any] | None:
        """The call that the process has been sent and has not answered."""
        return None if self._running_call is None else self._running_call.call

    @property
    def running_since(self) -> float | None:
        """The ``time.monotonic()`` at which the running call was sent."""
        return self._running_since

    def send_call(self, pending: PendingCall[Any]) -> bool:
        """
        Send the call of ``pending`` to the process, which answers it through ``pending.finish``.

        Returns False, leaving ``pending`` unanswered, when the process is not idle or has exited. Raises
        when the call cannot be encoded, and the process stays idle, since nothing of it was written.
        """
        if (request_id := self._call_request_id) is None or not self.is_idle:
            return False
        sent = send_unless_exited(self, pending.call, request_id)
        self._call_request_id = None
        if not sent:
            return False
        self._running_call = pending
        self._running_since = time.monotonic()
        return True

    def take_running_call(self) -> PendingCall[Any] | None:
        """Take the call that the process runs, which stays unanswered for the caller to answer."""
        running, self._running_call = self._running_call, None
        self._running_since = None
        return running

    def request_exit(self) -> None:
        """Have the process exit once it answers its running call, if it runs one."""
        self._exiting = True
        self._send_exit_if_waiting()

    def kill_now(self) -> None:
        """Send the process SIGKILL without waiting for it to exit, which ``reap`` checks."""
        self._exiting = True
        self._killed = True
        self.kill_at = None
        if self._exit_code is None:
            try:
                self._signal_subprocess(signal.SIGKILL)
            except self._process.ProcessNotFound:
                self._exit_code = -1

    def reap(self) -> bool:
        """
        Return whether the process has exited and its last logs are read.

        A process that has not exited by ``kill_at`` is killed.
        """
        if self._check_subprocess_exit() is None:
            if self.kill_at is not None and time.monotonic() >= self.kill_at:
                self.process_log.warning("The Python sidecar did not exit; killing it", pid=self.pid)
                self.kill_now()
            return False
        return not self._open_sockets

    def close_now(self) -> None:
        """Kill the process if it is still alive, wait for it to exit, and close its sockets."""
        if self._exit_code is None:
            self.kill_now()
        if self._exit_code is None:
            with contextlib.suppress(self._process.TimeoutExpired):
                self._exit_code = self._process.wait(timeout=EXIT_TIMEOUT)
        # The selector belongs to the task.
        for sock in list(self._open_sockets):
            self._on_socket_closed(sock)
            sock.close()

    def service(self, max_wait_time: float) -> None:
        """Service the selector of the process for up to ``max_wait_time`` seconds."""
        if self._open_sockets:
            self._service_subprocess(max_wait_time=max_wait_time)
            return
        # No socket of the process is left to wake the selector, so wait for the process itself.
        with contextlib.suppress(self._process.TimeoutExpired):
            self._process.wait(timeout=max(0.0, max_wait_time))
        self._check_subprocess_exit()

    def _check_subprocess_exit(
        self, raise_on_timeout: bool = False, expect_signal: None | int = None
    ) -> int | None:
        # Not an out-of-memory kill worth logging, since the supervisor sent it.
        if expect_signal is None and self._killed:
            expect_signal = signal.SIGKILL
        return super()._check_subprocess_exit(raise_on_timeout=raise_on_timeout, expect_signal=expect_signal)

    def _send_exit_if_waiting(self) -> None:
        if (request_id := self._call_request_id) is not None:
            self._call_request_id = None
            send_unless_exited(self, SidecarExit(), request_id)

    def _wait_for_a_call(self, req_id: int) -> None:
        """Hold request ``req_id``, which asks for the next call, until there is one."""
        self._call_request_id = req_id
        if self._exiting:
            self._send_exit_if_waiting()
        else:
            self.on_ready(self)

    def _on_socket_closed(self, sock: socket) -> None:
        super()._on_socket_closed(sock)
        if sock is self.stdin:
            # The process has exited, or is exiting.
            self._call_request_id = None
            running = self.take_running_call()
            try:
                if running is not None:
                    running.fail(EXITED_ERROR)
            finally:
                self.on_exit(self)

    def _handle_await_call(
        self, msg: AwaitSidecarCall, log: FilteringBoundLogger, req_id: int
    ) -> ResponseSent:
        self._has_started = True
        self._wait_for_a_call(req_id)
        return ResponseSent.ALREADY_SENT

    def _handle_call_done(self, msg: SidecarCallDone, log: FilteringBoundLogger, req_id: int) -> ResponseSent:
        self._has_answered = True
        running = self.take_running_call()
        self._wait_for_a_call(req_id)
        if running is not None:
            running.finish(read_reply(running.call, msg))
        return ResponseSent.ALREADY_SENT

    def _handle_call_failed(
        self, msg: SidecarCallFailed, log: FilteringBoundLogger, req_id: int
    ) -> ResponseSent:
        self._has_answered = True
        running = self.take_running_call()
        self._wait_for_a_call(req_id)
        if running is not None:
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


class _SidecarComms(CommsDecoder[Any, _FromSidecar]):
    """The sidecar's channel to the supervisor, whose requests a call's timeout does not interrupt."""

    def send(self, msg: _FromSidecar) -> Any:
        if not isinstance(msg, _SIDECAR_MESSAGES):
            raise RuntimeError(
                "The Python sidecar only reads Connections, Variables, XComs and earlier Dag runs, "
                f"so it cannot send {type(msg).__name__}"
            )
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
    """A call ran past its timeout, unlike an ``AirflowTaskTimeout`` that its job raises."""


class _CallTimeout(TimeoutPosix):
    """The timeout of a call, which ``answer_call`` logs as the call's, not as the task's."""

    def handle_timeout(self, signum, frame):
        raise _CallTimedOut(self.error_message)


def serve(app: SidecarApp, ctx: SidecarContext) -> None:
    """Run the calls that the supervisor sends with the handlers of ``app``, until it sends ``SidecarExit``."""
    from airflow.sdk.execution_time import task_runner

    comms = _SidecarComms(log=log, body_decoder=build_decoder(app))
    # The secrets backends of a task process look up Connections and Variables through SUPERVISOR_COMMS.
    task_runner.SUPERVISOR_COMMS = comms  # type: ignore[assignment]
    _serve_calls(comms, app, ctx)


def answer_call(
    handle: SidecarCallHandler, call: SidecarCall[Any], ctx: SidecarContext
) -> SidecarCallDone | SidecarCallFailed:
    """
    Run ``call`` with ``handle``, and return its reply, or its failure if it raises or runs past its timeout.

    A call that times out fails, and the process keeps serving, with the state of its jobs.
    """
    limit = call.get_timeout()
    try:
        if limit is None:
            reply = handle(call, ctx)
        else:
            with _CallTimeout(limit, f"{type(call).__name__} timed out"):
                reply = handle(call, ctx)
        return SidecarCallDone(reply=call.reply_adapter.dump_python(reply, mode="json"))
    except (AirflowTaskTimeout, Exception) as e:
        # Any other AirflowTaskTimeout was raised by the job, so it is the call's error.
        if isinstance(e, _CallTimedOut):
            log.error("Python sidecar call timed out", call=type(call).__name__, timeout=limit)
            return SidecarCallFailed(
                error=f"{type(call).__name__} did not finish within its timeout of {limit}s", kind="timed_out"
            )
        log.exception("Python sidecar call failed", call=repr(call))
        return SidecarCallFailed(error=f"{type(e).__name__}: {e}")


def _serve_calls(comms: CommsDecoder[Any, Any], app: SidecarApp, ctx: SidecarContext) -> None:
    call = comms.send(AwaitSidecarCall())
    while isinstance(call, SidecarCall):
        if (handle := app.handlers.get(type(call))) is None:
            log.error("No Python sidecar handler takes this call", call=type(call).__name__)
            answer: SidecarCallDone | SidecarCallFailed = SidecarCallFailed(
                error=f"The Python sidecar takes no {type(call).__name__}"
            )
        else:
            answer = answer_call(handle, call, ctx)
        call = comms.send(answer)
    if call is not None and not isinstance(call, SidecarExit):
        # Answering it would put the sidecar's answers out of step with the supervisor's calls.
        log.error(
            "The Python sidecar received a message that is not a call; exiting", message=type(call).__name__
        )

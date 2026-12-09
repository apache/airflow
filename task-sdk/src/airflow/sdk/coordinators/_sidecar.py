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
The Python sidecar of the tasks of a language SDK runtime.

Some jobs of a language SDK task need Python code that the runtime cannot run, such as the configured XCom
backend. The supervisor runs them in a sidecar process of the task, so the long-lived supervisor process
keeps none of their state. Each job is a set of calls, listed in ``SIDECAR_CALL_TYPES``, and the sidecar runs
each call with the function that ``_build_call_handlers`` maps it to. The supervisor services the sidecar from
the task's selector, so a sidecar call never blocks the task's request loop.
"""

from __future__ import annotations

import contextlib
import selectors
import signal
import time
from collections import deque
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Generic, cast, get_args
from uuid import UUID

import attrs
import structlog
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from airflow.sdk.coordinators._sidecar_comms import (
    AwaitSidecarCall,
    ReplyT,
    SidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
    SidecarExit,
)
from airflow.sdk.coordinators._xcom_backend import (
    LoadManyXCom,
    LoadXCom,
    PurgeXCom,
    StoreXCom,
    XComBackend,
    XComBackendCall,
)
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

if TYPE_CHECKING:
    from socket import socket
    from typing import Self

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client
    from airflow.sdk.bases.xcom import BaseXCom

log: FilteringBoundLogger = structlog.get_logger(logger_name="python_sidecar")

_EXIT_TIMEOUT = 10.0


SIDECAR_CALL_TYPES: tuple[type[SidecarCall[Any]], ...] = get_args(XComBackendCall)
"""The calls that the sidecar takes."""

SIDECAR_REQUESTS: tuple[type[BaseModel], ...] = (GetConnection, GetVariable, MaskSecret)
"""The requests that the sidecar sends the supervisor while it runs a call, such as secrets lookups."""

# Written out, since mypy cannot read a union built at run time. A test checks them against the tuples above.
_ToSidecar = Annotated[
    XComBackendCall | SidecarExit | ConnectionResult | VariableResult | ErrorResponse,
    Field(discriminator="type"),
]
_FromSidecar = Annotated[
    AwaitSidecarCall | SidecarCallDone | SidecarCallFailed | GetConnection | GetVariable | MaskSecret,
    Field(discriminator="type"),
]

SidecarCallHandler = Callable[[Any], BaseModel]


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
        return cast("ReplyT", call.reply_type.model_validate(done.reply))
    except ValidationError as e:
        # Leave out the input, which may hold an XCom value.
        errors = e.errors(include_url=False, include_input=False)
        return SidecarCallFailed(
            error=f"The Python sidecar answered {type(call).__name__} with an invalid reply: {errors}"
        )


@attrs.frozen
class _PendingCall(Generic[ReplyT]):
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
    _queued_calls: deque[_PendingCall[Any]] = attrs.field(factory=deque, init=False)
    _running_call: _PendingCall[Any] | None = attrs.field(default=None, init=False)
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

    def send_call(
        self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]
    ) -> None:
        """
        Send ``call`` to the process, which answers it by calling ``finish`` with its reply.

        The process runs one call at a time, so a call waits its turn. ``finish`` takes ``SidecarCallFailed``
        for a call that fails, or that the process never answers, such as when it exits while the call waits.

        :raises ValueError: when the sidecar takes no call of this type.
        """
        if type(call) not in SIDECAR_CALL_TYPES:
            raise ValueError(f"The Python sidecar takes no {type(call).__name__}")
        self._queued_calls.append(_PendingCall(call, finish))
        self._send_next_call()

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
        request_id, self._call_request_id = self._call_request_id, None
        if not send_unless_exited(self, self._running_call.call, request_id):
            self._fail_waiting_calls("The Python sidecar exited before it was sent a call")

    def _fail_waiting_calls(self, error: str) -> None:
        """Answer every call the process has not answered with ``error``."""
        running, self._running_call = self._running_call, None
        if running is not None:
            running.fail(error)
        self._fail_queued_calls(error)

    def _fail_queued_calls(self, error: str) -> None:
        """Answer every call that has not been sent to the process with ``error``."""
        queued = list(self._queued_calls)
        self._queued_calls.clear()
        for pending in queued:
            pending.fail(error)

    def stop(self) -> None:
        """Let the sidecar exit, and kill it if it does not exit in time."""
        self._stopping = True
        # A queued call must not run after its task is over.
        self._fail_queued_calls("The Python sidecar was stopped")
        deadline = time.monotonic() + _EXIT_TIMEOUT
        if self.can_run_a_call:
            if self._exit_code is None:
                self._send_next_call()
            # The selector is shared with the task, so it is serviced only while this process is alive.
            while self._open_sockets and (now := time.monotonic()) < deadline:
                self._service_subprocess(max_wait_time=deadline - now)
        if self._exit_code is None:
            with contextlib.suppress(self._process.TimeoutExpired):
                self._exit_code = self._process.wait(timeout=max(0.0, deadline - time.monotonic()))
        if self._exit_code is None:
            self.kill(signal.SIGTERM, force=True)
        # The selector belongs to the task.
        for sock in list(self._open_sockets):
            self._on_socket_closed(sock)
            sock.close()
        self._fail_waiting_calls("The Python sidecar was stopped")

    def _on_socket_closed(self, sock: socket) -> None:
        super()._on_socket_closed(sock)
        if sock is self.stdin:
            # The process has exited, or is exiting.
            self._fail_waiting_calls("The Python sidecar exited before it answered")

    def _take_running_call(self, req_id: int) -> _PendingCall[Any] | None:
        """Take the call that request ``req_id`` answers, which also asks for the next call."""
        self._call_request_id = req_id
        running, self._running_call = self._running_call, None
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


def _build_call_handlers(xcom: type[BaseXCom]) -> dict[type[BaseModel], SidecarCallHandler]:
    """Map each call that the sidecar takes to the function that runs it, with ``xcom`` as the XCom backend."""
    backend = XComBackend(xcom)
    return {
        StoreXCom: backend.store,
        LoadXCom: backend.load,
        LoadManyXCom: backend.load_many,
        PurgeXCom: backend.purge,
    }


def run_sidecar() -> None:
    """Run the calls that the supervisor sends, until it sends ``SidecarExit``."""
    from airflow.sdk.execution_time import task_runner
    from airflow.sdk.execution_time.xcom import XCom

    comms = CommsDecoder[_ToSidecar, _FromSidecar](log=log, body_decoder=TypeAdapter(_ToSidecar))
    # The secrets backends of a task process look up Connections and Variables through SUPERVISOR_COMMS.
    task_runner.SUPERVISOR_COMMS = comms  # type: ignore[assignment]
    _serve_calls(comms, _build_call_handlers(XCom))


def answer_call(handle: SidecarCallHandler, call: BaseModel) -> SidecarCallDone | SidecarCallFailed:
    """Run ``call`` with ``handle``, and return its reply, or its failure if it raises."""
    try:
        return SidecarCallDone(reply=handle(call).model_dump(mode="json"))
    except Exception as e:
        log.exception("Python sidecar call failed", call=repr(call))
        return SidecarCallFailed(error=f"{type(e).__name__}: {e}")


def _serve_calls(
    comms: CommsDecoder[Any, Any], handlers: Mapping[type[BaseModel], SidecarCallHandler]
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

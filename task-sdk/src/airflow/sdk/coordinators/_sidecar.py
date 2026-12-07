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
keeps none of their state. Each job is a :class:`SidecarHandler`, and ``SIDECAR_HANDLERS`` lists them all.
The supervisor services the sidecar from the task's selector, so a sidecar call never blocks the task's
request loop.
"""

from __future__ import annotations

import contextlib
import selectors
import signal
import time
from collections import deque
from collections.abc import Callable, Mapping
from functools import partial
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Literal, Protocol
from uuid import UUID

import attrs
import structlog
from pydantic import BaseModel, Field, TypeAdapter

from airflow.sdk.coordinators._xcom_backend import XComBackendCall, XComBackendHandler, XComBackendResult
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

log: FilteringBoundLogger = structlog.get_logger(logger_name="python_sidecar")

_EXIT_TIMEOUT = 10.0


class AwaitSidecarCall(BaseModel):
    """Sent by the sidecar when it is ready for its first call."""

    type: Literal["AwaitSidecarCall"] = "AwaitSidecarCall"


class SidecarExit(BaseModel):
    """Sent by the supervisor to make the sidecar exit."""

    type: Literal["SidecarExit"] = "SidecarExit"


class SidecarHandler(Protocol):
    """One job of the Python sidecar."""

    calls: ClassVar[tuple[type[BaseModel], ...]]
    """The messages the supervisor sends the handler."""

    replies: ClassVar[tuple[type[BaseModel], ...]]
    """The messages the handler answers with."""

    requests: ClassVar[tuple[type[BaseModel], ...]]
    """The requests the job may send the supervisor, which the shared request handlers answer."""

    def handle(self, call: Any) -> BaseModel:
        """Run ``call`` in the sidecar, and return its reply."""

    @classmethod
    def build_failure(cls, call: Any, error: str) -> BaseModel:
        """Return the reply for a ``call`` that failed with ``error``, or that was never answered."""


SIDECAR_HANDLERS: tuple[type[SidecarHandler], ...] = (XComBackendHandler,)

# Written out, since mypy cannot read a union built at run time. A test checks them against SIDECAR_HANDLERS.
_ToSidecar = Annotated[
    XComBackendCall | SidecarExit | ConnectionResult | VariableResult | ErrorResponse,
    Field(discriminator="type"),
]
_FromSidecar = Annotated[
    AwaitSidecarCall | XComBackendResult | GetConnection | GetVariable | MaskSecret,
    Field(discriminator="type"),
]

_HANDLER_OF_CALL: dict[type[BaseModel], type[SidecarHandler]] = {
    call_type: handler for handler in SIDECAR_HANDLERS for call_type in handler.calls
}

_PendingCall = tuple[BaseModel, Callable[[Any], None]]


def _find_handler(call: BaseModel) -> type[SidecarHandler]:
    try:
        return _HANDLER_OF_CALL[type(call)]
    except KeyError:
        raise ValueError(f"No Python sidecar handler takes {type(call).__name__}") from None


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


@attrs.define(kw_only=True)
class PythonSidecar(WatchedSubprocess):
    """
    The process that runs the Python jobs of the task of a language SDK runtime.

    The process asks for a call, runs it, and answers with its reply, which is also how it asks for the
    next call. The requests of a job reach the API server through ``client``.
    """

    client: Client
    decoder: ClassVar[TypeAdapter[_FromSidecar]] = TypeAdapter(_FromSidecar)

    _call_request_id: int | None = attrs.field(default=None, init=False)
    _queued_calls: deque[_PendingCall] = attrs.field(factory=deque, init=False)
    _running_call: _PendingCall | None = attrs.field(default=None, init=False)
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
            selector=selector,
            logger=logger,
            target=run_sidecar,
            use_exec=task_process_uses_exec(),
        )

    @property
    def can_run_a_call(self) -> bool:
        """Whether the process can still be sent a call."""
        return self.stdin in self._open_sockets

    def send_call(self, call: BaseModel, finish: Callable[[Any], None]) -> None:
        """
        Send ``call`` to the process, which answers it by calling ``finish`` with its reply.

        The process runs one call at a time, so a call waits its turn. ``finish`` also takes the failure reply
        of a call the process never answers, such as when it exits while the call is waiting.

        :raises ValueError: when no handler takes ``call``.
        """
        _find_handler(call)
        self._queued_calls.append((call, finish))
        self._send_next_call()

    def _send_next_call(self) -> None:
        if self._call_request_id is None or self._running_call is not None:
            return
        if self._stopping:
            request_id, self._call_request_id = self._call_request_id, None
            send_unless_exited(self, SidecarExit(), request_id)
            return
        if not self._queued_calls:
            return
        self._running_call = self._queued_calls.popleft()
        call, _ = self._running_call
        request_id, self._call_request_id = self._call_request_id, None
        if not send_unless_exited(self, call, request_id):
            self._fail_waiting_calls("The Python sidecar exited before it was sent a call")

    def _fail_waiting_calls(self, error: str) -> None:
        running, self._running_call = self._running_call, None
        if running is not None:
            call, finish = running
            finish(_find_handler(call).build_failure(call, error))
        self._fail_queued_calls(error)

    def _fail_queued_calls(self, error: str) -> None:
        queued = list(self._queued_calls)
        self._queued_calls.clear()
        for call, finish in queued:
            finish(_find_handler(call).build_failure(call, error))

    def stop(self) -> None:
        """Let the sidecar exit, and kill it if it does not exit in time."""
        self._stopping = True
        self._fail_queued_calls("The Python sidecar was stopped")
        deadline = time.monotonic() + _EXIT_TIMEOUT
        if self.can_run_a_call:
            if self._exit_code is None:
                self._send_next_call()
            while self._open_sockets and (now := time.monotonic()) < deadline:
                self._service_subprocess(max_wait_time=deadline - now)
        if self._exit_code is None:
            with contextlib.suppress(self._process.TimeoutExpired):
                self._exit_code = self._process.wait(timeout=max(0.0, deadline - time.monotonic()))
        if self._exit_code is None:
            self.kill(signal.SIGTERM, force=True)
        for sock in list(self._open_sockets):
            self._on_socket_closed(sock)
            sock.close()
        self._fail_waiting_calls("The Python sidecar was stopped")

    def _on_socket_closed(self, sock: socket) -> None:
        super()._on_socket_closed(sock)
        if sock is self.stdin:
            self._fail_waiting_calls("The Python sidecar exited before it answered")

    def _handle_await_call(
        self, msg: AwaitSidecarCall, log: FilteringBoundLogger, req_id: int
    ) -> ResponseSent:
        self._call_request_id = req_id
        self._send_next_call()
        return ResponseSent.ALREADY_SENT

    def _handle_result(self, msg: BaseModel, log: FilteringBoundLogger, req_id: int) -> ResponseSent:
        self._call_request_id = req_id
        running, self._running_call = self._running_call, None
        self._send_next_call()
        if running is not None:
            _, finish = running
            finish(msg)
        return ResponseSent.ALREADY_SENT

    _request_handlers = {
        **WatchedSubprocess._get_shared_request_handlers(
            *(request for handler in SIDECAR_HANDLERS for request in handler.requests)
        ),
        **dict(
            [
                register_request_method(AwaitSidecarCall, _handle_await_call),
                # A comprehension cannot see _handle_result, which is a name of this class body.
                *map(
                    partial(register_request_method, method=_handle_result),
                    (reply for handler in SIDECAR_HANDLERS for reply in handler.replies),
                ),
            ]
        ),
    }


def run_sidecar() -> None:
    """Run the calls that the supervisor sends, until it sends ``SidecarExit``."""
    from airflow.sdk.execution_time import task_runner

    comms = CommsDecoder[_ToSidecar, _FromSidecar](log=log, body_decoder=TypeAdapter(_ToSidecar))
    task_runner.SUPERVISOR_COMMS = comms  # type: ignore[assignment]
    handlers: dict[type[BaseModel], SidecarHandler] = {}
    for handler_class in SIDECAR_HANDLERS:
        handlers.update(dict.fromkeys(handler_class.calls, handler_class()))
    _serve_calls(comms, handlers)


def answer_call(handler: SidecarHandler, call: BaseModel) -> BaseModel:
    """Return the reply of ``handler`` to ``call``, or the handler's failure reply if ``call`` raises."""
    try:
        return handler.handle(call)
    except Exception as e:
        log.exception("Python sidecar call failed", call=type(call).__name__)
        return type(handler).build_failure(call, f"{type(e).__name__}: {e}")


def _serve_calls(comms: CommsDecoder[Any, Any], handlers: Mapping[type[BaseModel], SidecarHandler]) -> None:
    call = comms.send(AwaitSidecarCall())
    while call is not None and (handler := handlers.get(type(call))) is not None:
        call = comms.send(answer_call(handler, call))

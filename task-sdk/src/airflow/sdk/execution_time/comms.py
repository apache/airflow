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
r"""
Communication protocol between the Supervisor and the task process
==================================================================

* All communication is done over the subprocesses stdin in the form of a binary length-prefixed msgpack frame
  (4 byte, big-endian length, followed by the msgpack-encoded _RequestFrame.) Each side uses this same
  encoding
* Log Messages from the subprocess are sent over the dedicated logs socket (which is line-based JSON)
* No messages are sent to task process except in response to a request. (This is because the task process will
  be running user's code, so we can't read from stdin until we enter our code, such as when requesting an XCom
  value etc.)
* Every request returns a response, even if the frame is otherwise empty.
* Requests are written by the subprocess to fd0/stdin. This is making use of the fact that stdin is a
  bi-directional socket, and thus we can write to it and don't need a dedicated extra socket for sending
  requests.

The reason this communication protocol exists, rather than the task process speaking directly to the Task
Execution API server is because:

1. To reduce the number of concurrent HTTP connections on the API server.

   The supervisor already has to speak to that to heartbeat the running Task, so having the task speak to its
   parent process and having all API traffic go through that means that the number of HTTP connections is
   "halved". (Not every task will make API calls, so it's not always halved, but it is reduced.)

2. This means that the user Task code doesn't ever directly see the task identity JWT token.

   This is a short lived token tied to one specific task instance try, so it being leaked/exfiltrated is not a
   large risk, but it's easy to not give it to the user code, so lets do that.
"""  # noqa: D400, D205

from __future__ import annotations

import asyncio
import itertools
import os
import tempfile
import threading
import traceback
import weakref
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from functools import cached_property
from pathlib import Path
from socket import socket
from typing import IO, TYPE_CHECKING, Annotated, Any, ClassVar, Generic, Literal, TypeVar, overload
from uuid import UUID

import attrs
import msgspec
import structlog
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    SerializerFunctionWrapHandler,
    TypeAdapter,
    model_serializer,
    model_validator,
)

from airflow.sdk.api.datamodels._generated import (
    AssetEventDagRunReference,
    AssetEventResponse,
    AssetEventsResponse,
    AssetResponse,
    AssetStateStoreResponse,
    BundleInfo,
    ConnectionResponse,
    DagResponse,
    DagRun,
    DagRunStateResponse,
    HITLDetailRequest,
    HITLDetailResponse,
    InactiveAssetsResponse,
    LiteralArgBinding,
    LoopDecisionPayload,
    PreviousTIResponse,
    PrevSuccessfulDagRunResponse,
    TaskBreadcrumbsResponse,
    TaskInstance,
    TaskInstanceState,
    TaskStatesResponse,
    TaskStateStoreResponse,
    TIAwaitingInputStatePayload,
    TIDeferredStatePayload,
    TIRescheduleStatePayload,
    TIRetryStatePayload,
    TIRunContext,
    TISkippedDownstreamTasksStatePayload,
    TISuccessStatePayload,
    TriggerDAGRunPayload,
    UpdateHITLDetailPayload,
    VariableResponse,
    XComResponse,
    XComSequenceArgBinding,
    XComSequenceIndexResponse,
    XComSequenceSliceResponse,
)
from airflow.sdk.definitions.retry_policy import RetryAction
from airflow.sdk.exceptions import ErrorType

try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]

try:
    from socket import recv_fds
except ImportError:
    # Available on Unix and Windows (so "everywhere") but lets be safe
    recv_fds = None  # type: ignore[assignment]

from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_trace_propagator = TraceContextTextMapPropagator()


if TYPE_CHECKING:
    from structlog.typing import FilteringBoundLogger as Logger

    from airflow.sdk.api.client import ServerResponseError

SendMsgType = TypeVar("SendMsgType", bound=BaseModel)
ReceiveMsgType = TypeVar("ReceiveMsgType", bound=BaseModel)


class DeadlockImminentError(BaseException):
    """
    Raised when ``send()`` is called on a thread that is itself in the middle of a request.

    That thread holds the supervisor channel, and its request can only finish once the new call
    returns, so waiting would freeze it: typically a signal handler, such as the one that runs an
    operator's ``on_kill``, making a synchronous SDK call while the code it interrupted was making
    one. Any other caller waits for the channel instead: the request in flight finishes on its own
    thread, ``asend()``'s included, which needs no event loop to do so.

    Inherits from :class:`BaseException` so it escapes ``contextlib.suppress(Exception)``
    and always surfaces to the caller.
    """

    def __init__(self, msg: object) -> None:
        self.msg_type = type(msg).__name__
        self.stack = "".join(traceback.format_stack())
        super().__init__()

    def __str__(self) -> str:
        return (
            f"comms.send() called for message '{self.msg_type}' on a thread that is already in the "
            "middle of a request to the supervisor — deadlock is imminent (that request can only "
            "finish once this call returns). Likely cause: a synchronous SDK call from a signal "
            "handler, such as an operator's on_kill(), interrupting another SDK call on the same "
            "thread."
            f"\nOffending call stack:\n{self.stack}"
        )


def _msgpack_enc_hook(obj: Any) -> Any:
    import pendulum

    if isinstance(obj, pendulum.DateTime):
        # convert the pendulm Datetime subclass into a raw datetime so that msgspec can use it's native
        # encoding
        return datetime(
            obj.year, obj.month, obj.day, obj.hour, obj.minute, obj.second, obj.microsecond, tzinfo=obj.tzinfo
        )
    if isinstance(obj, Path):
        return str(obj)
    if isinstance(obj, BaseModel):
        return obj.model_dump(exclude_unset=True)

    # Raise a NotImplementedError for other types
    raise NotImplementedError(f"Objects of type {type(obj)} are not supported")


def _new_encoder() -> msgspec.msgpack.Encoder:
    return msgspec.msgpack.Encoder(enc_hook=_msgpack_enc_hook)


class _FrameMixin:
    _encoder: ClassVar[msgspec.msgpack.Encoder] = _new_encoder()

    def as_bytes(self) -> bytearray:
        # https://jcristharif.com/msgspec/perf-tips.html#length-prefix-framing for inspiration
        buffer = bytearray(256)

        self._encoder.encode_into(self, buffer, 4)  # type: ignore[arg-type]

        n = len(buffer) - 4
        if n >= 2**32:
            raise OverflowError(f"Cannot send messages larger than 4GiB {n=}")
        buffer[:4] = n.to_bytes(4, byteorder="big")

        return buffer


class _RequestFrame(_FrameMixin, msgspec.Struct, array_like=True, frozen=True, omit_defaults=True):  # type: ignore[call-arg]
    id: int
    """
    The request id, set by the sender.

    This is used to allow "pipeling" of requests and to be able to tie response to requests, which is
    particularly useful in the Triggerer where multiple async tasks can send a requests concurrently.
    """
    body: dict[str, Any] | None
    context_carrier: dict[str, str] | None = None
    """W3C trace context carrier (traceparent + tracestate) of the task runner's active span.

    The supervisor extracts this to restore the task runner's trace context before making outbound HTTP
    calls, so that server-side spans (e.g. POST /xcoms/…) appear as children of the correct task span
    rather than under the supervisor's own span.
    """
    ti_id: UUID | None = None
    """Id of the task instance whose trigger made this request, set only by the triggerer's trigger runner.

    The supervisor forwards it so the API can act as that task instance.
    """


class _ResponseFrame(_FrameMixin, msgspec.Struct, array_like=True, frozen=True, omit_defaults=True):  # type: ignore[call-arg]
    id: int
    """
    The id of the request this is a response to
    """
    body: dict[str, Any] | None = None
    error: dict[str, Any] | None = None


class _RequestWorker:
    """
    The one thread that makes a decoder's ``asend()`` requests, whichever event loop they come from.

    Requests queue for it in the order they were made, and it needs no loop to finish one. The
    first request of a process starts it: threads do not survive a fork, so a forked child gets
    a thread of its own.
    """

    __slots__ = ("_executor", "_lock", "_pid")

    def __init__(self) -> None:
        self._executor: ThreadPoolExecutor | None = None
        self._pid: int | None = None
        self._lock = threading.Lock()

    def get_executor(self) -> ThreadPoolExecutor:
        """Return this process's single-thread executor, for ``loop.run_in_executor``."""
        if self._pid != (pid := os.getpid()):
            with self._lock:
                if self._pid != pid:
                    self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="supervisor-comms")
                    self._pid = pid
        if TYPE_CHECKING:
            assert self._executor is not None
        return self._executor


# Keyed by id(): attrs compares decoders by value, which leaves them unhashable.
_live_decoders: weakref.WeakValueDictionary[int, CommsDecoder] = weakref.WeakValueDictionary()


def _open_exchange_lock_file() -> IO[bytes] | None:
    if fcntl is None:
        return None
    return tempfile.TemporaryFile()


def _reset_decoders_after_fork() -> None:
    # Threads do not survive a fork, so a lock held by another thread in the parent would stay
    # locked forever in the child. The POSIX record lock on _exchange_lock_file is per-process and
    # is not inherited, so the child still waits behind any exchange the parent has in flight.
    for decoder in list(_live_decoders.values()):
        decoder._thread_lock = threading.RLock()
        decoder._worker = _RequestWorker()
        decoder._is_exchanging = False
        decoder._pending_request_ids.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_decoders_after_fork)


@attrs.define()
class CommsDecoder(Generic[ReceiveMsgType, SendMsgType]):
    """Handle communication between the task in this process and the supervisor parent process."""

    log: Logger = attrs.field(repr=False, factory=structlog.get_logger)
    socket: socket = attrs.field(factory=lambda: socket(fileno=0))

    resp_decoder: msgspec.msgpack.Decoder[_ResponseFrame] = attrs.field(
        factory=lambda: msgspec.msgpack.Decoder(_ResponseFrame), repr=False
    )

    id_counter: Iterator[int] = attrs.field(factory=itertools.count)

    # We could be "clever" here and set the default to this based type parameters and a custom
    # `__class_getitem__`, but that's a lot of code the one subclass we've got currently. So we'll just use a
    # "sort of wrong default"
    body_decoder: TypeAdapter[ReceiveMsgType] = attrs.field(factory=lambda: TypeAdapter(ToTask), repr=False)

    err_decoder: TypeAdapter[ErrorResponse] = attrs.field(factory=lambda: TypeAdapter(ToTask), repr=False)

    # Reentrant, so that a send() which interrupts its own thread's (a signal handler on the main
    # thread) is let in instead of waiting for itself, and can tell from _is_exchanging whether that
    # thread was in the middle of a request. The RLock records its owner when it is taken, so no
    # moment is left where the thread holds the lock but is not yet known as its holder.
    _thread_lock: threading.RLock = attrs.field(factory=threading.RLock, repr=False)
    _worker: _RequestWorker = attrs.field(factory=_RequestWorker, repr=False, init=False)
    # Whether the thread holding _thread_lock is between writing a request and reading its
    # response. Only that thread can read it as True once it holds the lock itself.
    _is_exchanging: bool = attrs.field(default=False, repr=False, init=False)
    _pending_request_ids: set[int] = attrs.field(factory=set, repr=False, init=False)
    _received_api_error: bool = attrs.field(default=False, repr=False, init=False)
    # Private unlinked file for POSIX record locking (fcntl.lockf) across parent and forked children.
    _exchange_lock_file: IO[bytes] | None = attrs.field(
        factory=_open_exchange_lock_file, repr=False, init=False
    )

    def __attrs_post_init__(self) -> None:
        _live_decoders[id(self)] = self
        if self._exchange_lock_file is not None:
            weakref.finalize(self, self._exchange_lock_file.close)

    @property
    def has_pending_requests(self) -> bool:
        """Whether requests await matching responses, including requests interrupted while waiting."""
        return bool(self._pending_request_ids)

    @property
    def has_api_errors(self) -> bool:
        """Whether this decoder has received an API_SERVER_ERROR, even if later requests succeed."""
        return self._received_api_error

    def _make_frame(self, msg: SendMsgType) -> _RequestFrame:
        carrier: dict[str, str] = {}
        _trace_propagator.inject(carrier)
        return _RequestFrame(id=next(self.id_counter), body=msg.model_dump(), context_carrier=carrier or None)

    def send(self, msg: SendMsgType) -> ReceiveMsgType | None:
        """
        Send a request to the parent and block until the response is received.

        Called on an event loop's thread while an ``asend()`` is in flight, this waits for that
        request's round trip: ``asend()`` runs on a worker thread that needs no loop to finish, so
        the wait ends, but it stalls every coroutine on the loop meanwhile. Async code should
        prefer ``asend()`` and the async SDK calls built on it. Only a call on a thread that is
        itself in the middle of a request raises :class:`DeadlockImminentError`, as waiting there
        would never end.
        """
        request_frame = self._make_frame(msg)
        frame_bytes = request_frame.as_bytes()
        with self._thread_lock:
            # Another thread's request makes the acquire above wait for it. This thread's own lets
            # it in again: in the middle of that request, the call would wait for its own response,
            # so it raises; before the request is written or after its response is read, the
            # channel is free and this call is exchanged whole in between.
            if self._is_exchanging:
                raise DeadlockImminentError(msg)
            return self._exchange(msg, request_frame.id, frame_bytes)

    def _exchange(
        self, msg: SendMsgType, request_id: int, frame_bytes: bytes | bytearray
    ) -> ReceiveMsgType | None:
        """
        Write one request and read its response; the caller holds ``_thread_lock``.

        An exception raised between the write and the read leaves the response on the socket for
        the next request: https://github.com/apache/airflow/issues/77240.
        """
        self._is_exchanging = True
        locked = False
        try:
            if fcntl is not None and self._exchange_lock_file is not None:
                fcntl.lockf(self._exchange_lock_file, fcntl.LOCK_EX)
                locked = True
            self._pending_request_ids.add(request_id)
            self.socket.sendall(frame_bytes)
            if isinstance(msg, ResendLoggingFD):
                if recv_fds is None:
                    return None
                # We need special handling here! The server can't send us the fd number, as the number on the
                # supervisor will be different to in this process, so we have to mutate the message ourselves here.
                frame, fds = self._read_frame(maxfds=1)
                resp = self._from_frame(frame)
                if TYPE_CHECKING:
                    assert isinstance(resp, SentFDs)
                resp.fds = fds
                # Since we know this is an explicit ResendLoggingFD, and since this class is generic SentFDs might not
                # always be in the return type union
                return resp  # type: ignore[return-value]

            return self._get_response()
        finally:
            if locked and fcntl is not None and self._exchange_lock_file is not None:
                fcntl.lockf(self._exchange_lock_file, fcntl.LOCK_UN)
            self._is_exchanging = False

    def _acquire_and_exchange(
        self, msg: SendMsgType, request_id: int, frame_bytes: bytes | bytearray, abandoned: threading.Event
    ) -> ReceiveMsgType | None:
        """
        Take ``_thread_lock``, exchange one request and its response, and release it.

        A request whose caller gave up while this thread waited for the lock (a ``send()`` on
        another thread held the channel) is not sent: nothing reached the parent yet, and its side
        effects (an XCom push, a state update) belong to a coroutine that was cancelled. Once sent,
        its response is always read, so the next request never reads it as its own.
        """
        with self._thread_lock:
            if abandoned.is_set():
                return None
            return self._exchange(msg, request_id, frame_bytes)

    async def asend(self, msg: SendMsgType) -> ReceiveMsgType | None:
        """
        Send a request to the parent without blocking.

        The request runs on the decoder's own worker thread, which takes ``_thread_lock``, writes
        the request, reads its response and releases the lock. Requests of every event loop queue
        for that one thread. Cancelling the await drops a request that was not sent yet; one already
        sent has its response drained before the thread lets go of the channel, so the next request
        never reads a response that was not its own.
        """
        request_frame = self._make_frame(msg)
        frame_bytes = request_frame.as_bytes()
        abandoned = threading.Event()
        try:
            return await asyncio.get_running_loop().run_in_executor(
                self._worker.get_executor(),
                self._acquire_and_exchange,
                msg,
                request_frame.id,
                frame_bytes,
                abandoned,
            )
        except BaseException:
            abandoned.set()
            raise

    @overload
    def _read_frame(self, maxfds: None = None) -> _ResponseFrame: ...

    @overload
    def _read_frame(self, maxfds: int) -> tuple[_ResponseFrame, list[int]]: ...

    def _read_frame(self, maxfds: int | None = None) -> tuple[_ResponseFrame, list[int]] | _ResponseFrame:
        """
        Get a message from the parent.

        This will block until the message has been received.
        """
        if self.socket:
            self.socket.setblocking(True)
        fds = None
        if maxfds:
            len_bytes, fds, flag, address = recv_fds(self.socket, 4, maxfds)
        else:
            len_bytes = self.socket.recv(4)

        if not len_bytes:
            raise EOFError("Request socket closed before length")

        # Stream sockets may return fewer bytes than requested; accumulate the header.
        len_buf = bytearray(len_bytes)
        while len(len_buf) < 4:
            chunk = self.socket.recv(4 - len(len_buf))
            if not chunk:
                raise EOFError(f"Request socket closed mid-length after {len(len_buf)} of 4 bytes")
            len_buf.extend(chunk)

        length = int.from_bytes(len_buf, byteorder="big")

        buffer = bytearray(length)
        mv = memoryview(buffer)

        pos = 0
        while pos < length:
            nread = self.socket.recv_into(mv[pos:])
            if nread == 0:
                raise EOFError(f"Request socket closed before response was complete ({self.id_counter=})")
            pos += nread

        resp = self.resp_decoder.decode(mv)
        if maxfds:
            return resp, fds or []
        return resp

    def _from_frame(self, frame) -> ReceiveMsgType | None:
        from airflow.sdk.exceptions import AirflowRuntimeError

        # Another response must not hide a request interrupted while waiting for its own response.
        self._pending_request_ids.discard(frame.id)
        if frame.error is not None:
            err = self.err_decoder.validate_python(frame.error)
            if err.error == ErrorType.API_SERVER_ERROR:
                self._received_api_error = True
            raise AirflowRuntimeError(error=err)

        if frame.body is None:
            return None

        try:
            return self.body_decoder.validate_python(frame.body)
        except Exception:
            self.log.exception("Unable to decode message")
            raise

    def _get_response(self) -> ReceiveMsgType | None:
        frame = self._read_frame()
        return self._from_frame(frame)


class StartupDetails(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    ti: TaskInstance
    dag_rel_path: str
    bundle_info: BundleInfo
    start_date: datetime
    ti_context: TIRunContext
    sentry_integration: str
    type: Literal["StartupDetails"] = "StartupDetails"


class AssetResult(AssetResponse):
    """Response to ReadXCom request."""

    type: Literal["AssetResult"] = "AssetResult"

    @classmethod
    def from_asset_response(cls, asset_response: AssetResponse) -> AssetResult:
        """
        Get AssetResult from AssetResponse.

        AssetResponse is autogenerated from the API schema, so we need to convert it to AssetResult
        for communication between the Supervisor and the task process.
        """
        # Exclude defaults to avoid sending unnecessary data
        # Pass the type as AssetResult explicitly so we can then call model_dump_json with exclude_unset=True
        # to avoid sending unset fields (which are defaults in our case).
        return cls(**asset_response.model_dump(exclude_defaults=True), type="AssetResult")


@attrs.define(kw_only=True)
class AssetEventSourceTaskInstance:
    """Used in AssetEventResult."""

    dag_run: DagRun
    task_id: str
    map_index: int

    @property
    def dag_id(self) -> str:
        return self.dag_run.dag_id

    @property
    def run_id(self) -> str:
        return self.dag_run.run_id

    def xcom_pull(self, *, key: str = "return_value", default: Any = None) -> Any:
        from airflow.sdk.execution_time.xcom import XCom

        if (value := XCom.get_value(ti_key=self, key=key)) is None:
            return default
        return value


def _fetch_dag_run(*, dag_id: str, run_id: str) -> DagRun:
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    response = SUPERVISOR_COMMS.send(GetDagRun(dag_id=dag_id, run_id=run_id))
    if TYPE_CHECKING:
        assert isinstance(response, DagRunResult)
    return response


class AssetEventResult(AssetEventResponse):
    """Used in AssetEventsResult."""

    @classmethod
    def from_asset_event_response(cls, asset_event_response: AssetEventResponse) -> AssetEventResult:
        return cls(**asset_event_response.model_dump(exclude_defaults=True))

    @cached_property
    def source_dag_run(self) -> DagRun | None:
        if not self.source_dag_id or not self.source_run_id:
            return None
        return _fetch_dag_run(dag_id=self.source_dag_id, run_id=self.source_run_id)

    @cached_property
    def source_task_instance(self) -> AssetEventSourceTaskInstance | None:
        if self.source_task_id is None or self.source_map_index is None:
            return None
        if (dag_run := self.source_dag_run) is None:
            return None
        return AssetEventSourceTaskInstance(
            dag_run=dag_run,
            task_id=self.source_task_id,
            map_index=self.source_map_index,
        )


class AssetEventsResult(AssetEventsResponse):
    """Response to GetAssetEvent request."""

    type: Literal["AssetEventsResult"] = "AssetEventsResult"

    @classmethod
    def from_asset_events_response(cls, asset_events_response: AssetEventsResponse) -> AssetEventsResult:
        """
        Get AssetEventsResult from AssetEventsResponse.

        AssetEventsResponse is autogenerated from the API schema, so we need to convert it to AssetEventsResponse
        for communication between the Supervisor and the task process.
        """
        # Exclude defaults to avoid sending unnecessary data
        # Pass the type as AssetEventsResult explicitly so we can then call model_dump_json with exclude_unset=True
        # to avoid sending unset fields (which are defaults in our case).
        return cls(
            **asset_events_response.model_dump(exclude_defaults=True),
            type="AssetEventsResult",
        )

    def iter_asset_event_results(self) -> Iterator[AssetEventResult]:
        return (AssetEventResult.from_asset_event_response(event) for event in self.asset_events)


class AssetEventDagRunReferenceResult(AssetEventDagRunReference):
    @classmethod
    def from_asset_event_dag_run_reference(
        cls,
        asset_event_dag_run_reference: AssetEventDagRunReference,
    ) -> AssetEventDagRunReferenceResult:
        return cls(**asset_event_dag_run_reference.model_dump(exclude_defaults=True))

    @cached_property
    def source_dag_run(self) -> DagRun | None:
        if not self.source_dag_id or not self.source_run_id:
            return None
        return _fetch_dag_run(dag_id=self.source_dag_id, run_id=self.source_run_id)

    @cached_property
    def source_task_instance(self) -> AssetEventSourceTaskInstance | None:
        if self.source_task_id is None or self.source_map_index is None:
            return None
        if (dag_run := self.source_dag_run) is None:
            return None
        return AssetEventSourceTaskInstance(
            dag_run=dag_run,
            task_id=self.source_task_id,
            map_index=self.source_map_index,
        )


class InactiveAssetsResult(InactiveAssetsResponse):
    """Response of InactiveAssets requests."""

    type: Literal["InactiveAssetsResult"] = "InactiveAssetsResult"

    @classmethod
    def from_inactive_assets_response(
        cls, inactive_assets_response: InactiveAssetsResponse
    ) -> InactiveAssetsResult:
        """
        Get InactiveAssetsResponse from InactiveAssetsResult.

        InactiveAssetsResponse is autogenerated from the API schema, so we need to convert it to InactiveAssetsResult
        for communication between the Supervisor and the task process.
        """
        return cls(**inactive_assets_response.model_dump(exclude_defaults=True), type="InactiveAssetsResult")


class XComResult(XComResponse):
    """Response to ReadXCom request."""

    type: Literal["XComResult"] = "XComResult"

    @classmethod
    def from_xcom_response(cls, xcom_response: XComResponse) -> XComResult:
        """
        Get XComResult from XComResponse.

        XComResponse is autogenerated from the API schema, so we need to convert it to XComResult
        for communication between the Supervisor and the task process.
        """
        return cls(**xcom_response.model_dump(exclude_defaults=True), type="XComResult")


class ResolvedLiteralArgBinding(LiteralArgBinding):
    """A task argument at one map index, with what the runtime still has to do to it."""

    apply_map: bool = False
    """Run this argument's ``map()`` callables on the value, which are the Dag definition's own."""

    kwarg: str | None = None
    """
    ``expand_kwargs()`` only: take this key of the value, after any ``map()`` callables.

    Set for a parameter ``partial()`` does not set, and with ``strict=False`` for one it does too.
    """

    fallback: JsonValue | None = None
    """
    The value when the dict has no ``kwarg`` key.

    The signature default, or with ``strict=False`` the ``partial()`` value. Present exactly when
    there is one, so ``null`` is a fallback of ``None``.
    """

    spread: bool = False
    """
    ``expand_kwargs()`` on a Dag definition's own task only: spread the value into the arguments.

    The value, after any ``map()`` callables, is a dict the runtime spreads into the handler's
    arguments. ``name`` is then ``**``.
    """

    # No return annotation: with one, the generated schema of this model would be that type instead.
    @model_serializer(mode="wrap")
    def _keep_fallback_presence(self, handler: SerializerFunctionWrapHandler):
        # Here rather than in a message's dump, so every dump path keeps it, a nesting model included.
        data = handler(self)
        if "fallback" not in self.model_fields_set:
            data.pop("fallback", None)
        return data


class ArgBindingsResult(BaseModel):
    """A mapped task's arguments at this map index, as the Python sidecar resolved them."""

    type: Literal["ArgBindingsResult"] = "ArgBindingsResult"
    bindings: list[Annotated[ResolvedLiteralArgBinding | XComSequenceArgBinding, Field(discriminator="kind")]]


class ArgBindingsFailed(BaseModel):
    """The Python sidecar could not resolve a mapped task's arguments, and what to do about it."""

    type: Literal["ArgBindingsFailed"] = "ArgBindingsFailed"
    outcome: Literal["skip", "fail", "fail_without_retry"]
    """
    How to end the task.

    ``skip`` when a ``map()`` callable skipped the instance, ``fail_without_retry`` when the task's
    parameters disagree with its stored bindings, and ``fail`` for any other error.
    """

    error: str


class RetryDecisionResult(BaseModel):
    """
    The supervisor's reply to ``EvaluateRetryPolicy``: what to do with the failed task.

    It checks the reschedule bounds as ``RetryDecision`` does, and is stricter about the delay: a delay is only
    for ``retry`` and ``reschedule``, and has to be finite and at least 0.
    """

    type: Literal["RetryDecisionResult"] = "RetryDecisionResult"
    action: RetryAction
    retry_delay_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    """Seconds to wait before the next try, instead of the task's ``retry_delay``."""
    reason: str | None = None
    """Why, for any action. For a ``default`` it only explains the decision."""
    max_reschedules: int | None = Field(default=None, ge=1)
    """For ``reschedule``: how many reschedules of this try are allowed, at least 1."""
    reschedule_timeout_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    """For ``reschedule``: seconds after the try's first reschedule when the bound is reached, above 0."""

    @model_validator(mode="after")
    def _check_decision(self) -> RetryDecisionResult:
        if self.retry_delay_seconds is not None and self.action not in (
            RetryAction.RETRY,
            RetryAction.RESCHEDULE,
        ):
            raise ValueError(f"retry_delay_seconds only applies to retry and reschedule, not {self.action}")
        if self.action is not RetryAction.RESCHEDULE:
            if self.max_reschedules is not None or self.reschedule_timeout_seconds is not None:
                raise ValueError(
                    f"max_reschedules and reschedule_timeout_seconds only apply to reschedule, not {self.action}"
                )
            return self
        if self.max_reschedules is None and self.reschedule_timeout_seconds is None:
            raise ValueError("reschedule needs max_reschedules, reschedule_timeout_seconds, or both")
        return self


class XComCountResponse(BaseModel):
    len: int
    type: Literal["XComCountResponse"] = "XComCountResponse"


class XComSequenceIndexResult(BaseModel):
    root: JsonValue
    type: Literal["XComSequenceIndexResult"] = "XComSequenceIndexResult"

    @classmethod
    def from_response(cls, response: XComSequenceIndexResponse) -> XComSequenceIndexResult:
        return cls(root=response.root, type="XComSequenceIndexResult")


class XComSequenceSliceResult(BaseModel):
    root: list[JsonValue]
    type: Literal["XComSequenceSliceResult"] = "XComSequenceSliceResult"

    @classmethod
    def from_response(cls, response: XComSequenceSliceResponse) -> XComSequenceSliceResult:
        return cls(root=response.root, type="XComSequenceSliceResult")


class ConnectionResult(ConnectionResponse):
    type: Literal["ConnectionResult"] = "ConnectionResult"

    @classmethod
    def from_conn_response(cls, connection_response: ConnectionResponse) -> ConnectionResult:
        """
        Get ConnectionResult from ConnectionResponse.

        ConnectionResponse is autogenerated from the API schema, so we need to convert it to ConnectionResult
        for communication between the Supervisor and the task process.
        """
        # Exclude defaults to avoid sending unnecessary data
        # Pass the type as ConnectionResult explicitly so we can then call model_dump_json with exclude_unset=True
        # to avoid sending unset fields (which are defaults in our case).
        return cls(
            **connection_response.model_dump(exclude_defaults=True, by_alias=True), type="ConnectionResult"
        )


class VariableResult(VariableResponse):
    type: Literal["VariableResult"] = "VariableResult"

    @classmethod
    def from_variable_response(cls, variable_response: VariableResponse) -> VariableResult:
        """
        Get VariableResult from VariableResponse.

        VariableResponse is autogenerated from the API schema, so we need to convert it to VariableResult
        for communication between the Supervisor and the task process.
        """
        return cls(**variable_response.model_dump(exclude_defaults=True), type="VariableResult")


class TaskStateStoreResult(TaskStateStoreResponse):
    """Response to GetTaskStateStore; wraps the generated API response for supervisor to worker comms."""

    type: Literal["TaskStateStoreResult"] = "TaskStateStoreResult"

    @classmethod
    def from_task_state_store_response(cls, resp: TaskStateStoreResponse) -> TaskStateStoreResult:
        return cls(**resp.model_dump(exclude_defaults=True), type="TaskStateStoreResult")


class AssetStateStoreResult(AssetStateStoreResponse):
    """Response to GetAssetStateStore; wraps the generated API response for supervisor to worker comms."""

    type: Literal["AssetStateStoreResult"] = "AssetStateStoreResult"

    @classmethod
    def from_asset_state_store_response(cls, resp: AssetStateStoreResponse) -> AssetStateStoreResult:
        return cls(**resp.model_dump(exclude_defaults=True), type="AssetStateStoreResult")


class AssetsByAliasResult(BaseModel):
    """Response to GetAssetsByAlias; list of concrete assets resolved from an alias."""

    assets: list[AssetResult]
    type: Literal["AssetsByAliasResult"] = "AssetsByAliasResult"

    @classmethod
    def from_asset_responses(cls, asset_responses: list[AssetResponse]) -> AssetsByAliasResult:
        return cls(
            assets=[AssetResult.from_asset_response(a) for a in asset_responses],
            type="AssetsByAliasResult",
        )


class VariableKeysResult(BaseModel):
    keys: list[str]
    total_entries: int
    type: Literal["VariableKeysResult"] = "VariableKeysResult"


class DagRunResult(DagRun):
    type: Literal["DagRunResult"] = "DagRunResult"

    @classmethod
    def from_api_response(cls, dr_response: DagRun) -> DagRunResult:
        """
        Create result class from API Response.

        API Response is autogenerated from the API schema, so we need to convert it to Result
        for communication between the Supervisor and the task process since it needs a
        discriminator field.
        """
        return cls(**dr_response.model_dump(exclude_defaults=True), type="DagRunResult")


class DagRunStateResult(DagRunStateResponse):
    type: Literal["DagRunStateResult"] = "DagRunStateResult"

    # TODO: Create a convert api_response to result classes so we don't need to do this
    #   for all the classes above
    @classmethod
    def from_api_response(cls, dr_state_response: DagRunStateResponse) -> DagRunStateResult:
        """
        Create result class from API Response.

        API Response is autogenerated from the API schema, so we need to convert it to Result
        for communication between the Supervisor and the task process since it needs a
        discriminator field.
        """
        return cls(**dr_state_response.model_dump(exclude_defaults=True), type="DagRunStateResult")


class PreviousDagRunResult(BaseModel):
    """Response containing previous Dag run information."""

    dag_run: DagRun | None = None
    type: Literal["PreviousDagRunResult"] = "PreviousDagRunResult"


class PreviousTIResult(BaseModel):
    """Response containing previous task instance data."""

    task_instance: PreviousTIResponse | None = None
    type: Literal["PreviousTIResult"] = "PreviousTIResult"


class PrevSuccessfulDagRunResult(PrevSuccessfulDagRunResponse):
    type: Literal["PrevSuccessfulDagRunResult"] = "PrevSuccessfulDagRunResult"

    @classmethod
    def from_dagrun_response(cls, prev_dag_run: PrevSuccessfulDagRunResponse) -> PrevSuccessfulDagRunResult:
        """
        Get a result object from response object.

        PrevSuccessfulDagRunResponse is autogenerated from the API schema, so we need to convert it to
        PrevSuccessfulDagRunResult for communication between the Supervisor and the task process.
        """
        return cls(**prev_dag_run.model_dump(exclude_defaults=True), type="PrevSuccessfulDagRunResult")


class TaskRescheduleStartDate(BaseModel):
    """Response containing the first reschedule date for a task instance."""

    start_date: AwareDatetime | None
    type: Literal["TaskRescheduleStartDate"] = "TaskRescheduleStartDate"


class TICount(BaseModel):
    """Response containing count of Task Instances matching certain filters."""

    count: int
    type: Literal["TICount"] = "TICount"


class TaskStatesResult(TaskStatesResponse):
    type: Literal["TaskStatesResult"] = "TaskStatesResult"

    @classmethod
    def from_api_response(cls, task_states_response: TaskStatesResponse) -> TaskStatesResult:
        """
        Create result class from API Response.

        API Response is autogenerated from the API schema, so we need to convert it to Result
        for communication between the Supervisor and the task process since it needs a
        discriminator field.
        """
        return cls(**task_states_response.model_dump(exclude_defaults=True), type="TaskStatesResult")


class TaskBreadcrumbsResult(TaskBreadcrumbsResponse):
    type: Literal["TaskBreadcrumbsResult"] = "TaskBreadcrumbsResult"

    @classmethod
    def from_api_response(cls, response: TaskBreadcrumbsResponse) -> TaskBreadcrumbsResult:
        """
        Create result class from API Response.

        API Response is autogenerated from the API schema, so we need to convert
        it to Result for communication between the Supervisor and the task
        process since it needs a discriminator field.
        """
        return cls(**response.model_dump(exclude_defaults=True), type="TaskBreadcrumbsResult")


class DRCount(BaseModel):
    """Response containing count of Dag Runs matching certain filters."""

    count: int
    type: Literal["DRCount"] = "DRCount"


class ErrorResponse(BaseModel):
    error: ErrorType = ErrorType.GENERIC_ERROR
    detail: dict | None = None
    type: Literal["ErrorResponse"] = "ErrorResponse"

    @classmethod
    def from_server_error(cls, error: ServerResponseError) -> ErrorResponse:
        """Build the response that tells a task the API server rejected its request."""
        return cls(
            error=ErrorType.API_SERVER_ERROR,
            detail={
                "status_code": error.response.status_code,
                "message": str(error),
                "detail": error.response.json(),
            },
        )


class OKResponse(BaseModel):
    ok: bool
    type: Literal["OKResponse"] = "OKResponse"


class SentFDs(BaseModel):
    type: Literal["SentFDs"] = "SentFDs"
    fds: list[int]


class CreateHITLDetailPayload(HITLDetailRequest):
    """Add the input request part of a Human-in-the-loop response."""

    type: Literal["CreateHITLDetailPayload"] = "CreateHITLDetailPayload"


class HITLDetailRequestResult(HITLDetailRequest):
    """Response to CreateHITLDetailPayload request."""

    type: Literal["HITLDetailRequestResult"] = "HITLDetailRequestResult"

    @classmethod
    def from_api_response(cls, hitl_request: HITLDetailRequest) -> HITLDetailRequestResult:
        """
        Get HITLDetailRequestResult from HITLDetailRequest (API response).

        HITLDetailRequest is the API response model. We convert it to HITLDetailRequestResult
        for communication between the Supervisor and task process, adding the discriminator field
        required for the tagged union deserialization.
        """
        return cls(**hitl_request.model_dump(exclude_defaults=True), type="HITLDetailRequestResult")


class HITLDetailResponseResult(HITLDetailResponse):
    """Response to GetHITLDetailResponse request."""

    type: Literal["HITLDetailResponseResult"] = "HITLDetailResponseResult"

    @classmethod
    def from_api_response(cls, response: HITLDetailResponse) -> HITLDetailResponseResult:
        """Add the discriminator field the tagged union needs to the HITLDetailResponse API response."""
        return cls(**response.model_dump(exclude_defaults=True), type="HITLDetailResponseResult")


class DagResult(DagResponse):
    type: Literal["DagResult"] = "DagResult"

    @classmethod
    def from_api_response(cls, dag_response: DagResponse) -> DagResult:
        """
        Create result class from API Response.

        API Response is autogenerated from the API schema, so we need to convert it to Result
        for communication between the Supervisor and the task process since it needs a
        discriminator field.
        """
        return cls(**dag_response.model_dump(exclude_defaults=True), type="DagResult")


ToTask = Annotated[
    ArgBindingsFailed
    | ArgBindingsResult
    | AssetResult
    | AssetsByAliasResult
    | AssetEventsResult
    | AssetStateStoreResult
    | ConnectionResult
    | DagRunResult
    | DagRunStateResult
    | DRCount
    | DagResult
    | ErrorResponse
    | PrevSuccessfulDagRunResult
    | PreviousTIResult
    | RetryDecisionResult
    | SentFDs
    | StartupDetails
    | TaskRescheduleStartDate
    | TaskStateStoreResult
    | TICount
    | TaskBreadcrumbsResult
    | TaskStatesResult
    | VariableResult
    | VariableKeysResult
    | XComCountResponse
    | XComResult
    | XComSequenceIndexResult
    | XComSequenceSliceResult
    | InactiveAssetsResult
    | CreateHITLDetailPayload
    | HITLDetailRequestResult
    | HITLDetailResponseResult
    | OKResponse
    | PreviousDagRunResult,
    Field(discriminator="type"),
]


class TaskState(BaseModel):
    """
    Update a task's state.

    If a process exits without sending one of these the state will be derived from the exit code:
    - 0 = SUCCESS
    - anything else = FAILED
    """

    state: Literal[
        TaskInstanceState.FAILED,
        TaskInstanceState.SKIPPED,
        TaskInstanceState.REMOVED,
    ]
    end_date: datetime | None = None
    type: Literal["TaskState"] = "TaskState"
    rendered_map_index: str | None = None
    retry_reason: str | None = None
    loop_decision: LoopDecisionPayload | None = None


class SucceedTask(TISuccessStatePayload):
    """Update a task's state to success. Includes task_outlets and outlet_events for registering asset events."""

    type: Literal["SucceedTask"] = "SucceedTask"


class DeferTask(TIDeferredStatePayload):
    """Update a task instance state to deferred."""

    type: Literal["DeferTask"] = "DeferTask"


class AwaitInputTask(TIAwaitingInputStatePayload):
    """Park a task instance awaiting human input (Human-in-the-loop), without a trigger."""

    type: Literal["AwaitInputTask"] = "AwaitInputTask"


class RetryTask(TIRetryStatePayload):
    """Update a task instance state to up_for_retry."""

    type: Literal["RetryTask"] = "RetryTask"


class RescheduleTask(TIRescheduleStatePayload):
    """Update a task instance state to reschedule/up_for_reschedule."""

    type: Literal["RescheduleTask"] = "RescheduleTask"


class SkipDownstreamTasks(TISkippedDownstreamTasksStatePayload):
    """Update state of downstream tasks within a task instance to 'skipped', while updating current task to success state."""

    type: Literal["SkipDownstreamTasks"] = "SkipDownstreamTasks"


class GetXCom(BaseModel):
    previous_iteration: bool = False
    key: str
    dag_id: str
    run_id: str
    task_id: str
    map_index: int | None = None
    include_prior_dates: bool = False
    # The producer's region and pass, named explicitly instead of resolved from the reader's.
    region_id: UUID | None = None
    region_index: int | None = None
    type: Literal["GetXCom"] = "GetXCom"


class ResolveArgBindings(BaseModel):
    """Have the Python sidecar resolve a Dag definition's task arguments at this map index."""

    type: Literal["ResolveArgBindings"] = "ResolveArgBindings"

    dag: dict[str, JsonValue] = Field(repr=False)
    """
    The serialized Dag document as the runtime writes it for the Dag processor: ``{"__version": ..., "dag": {...}}``.
    """


class LangSdkError(BaseModel):
    """An error a Lang SDK runtime caught, as much of it as a Python retry policy may see."""

    language: str = Field(min_length=1)
    """The runtime's own name for its language. The comms layer does not limit the names."""
    error_types: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)
    """The error's own type first, then what the language's matching would also accept, such as base classes."""
    message: str = Field(repr=False)
    stack: str | None = Field(None, repr=False)


class PythonRetryPolicyRef(BaseModel):
    """A Python retry policy the Dag names by import path."""

    path: str
    """Import path of a ``RetryPolicy`` instance or subclass, or of a function that returns a policy."""
    kwargs: dict[str, JsonValue] = {}
    """Keyword arguments for the class or function. A policy instance takes none."""


class EvaluateRetryPolicy(BaseModel):
    """Ask a Python retry policy what to do with a failed task. The reply is ``RetryDecisionResult``."""

    type: Literal["EvaluateRetryPolicy"] = "EvaluateRetryPolicy"
    error: LangSdkError
    ref: PythonRetryPolicyRef


class GetXComCount(BaseModel):
    """Get the number of (mapped) XCom values available."""

    previous_iteration: bool = False
    key: str
    dag_id: str
    run_id: str
    task_id: str
    type: Literal["GetXComCount"] = "GetXComCount"


class GetXComSequenceItem(BaseModel):
    previous_iteration: bool = False
    key: str
    dag_id: str
    run_id: str
    task_id: str
    offset: int
    type: Literal["GetXComSequenceItem"] = "GetXComSequenceItem"


class GetXComSequenceSlice(BaseModel):
    previous_iteration: bool = False
    key: str
    dag_id: str
    run_id: str
    task_id: str
    start: int | None
    stop: int | None
    step: int | None
    include_prior_dates: bool = False
    type: Literal["GetXComSequenceSlice"] = "GetXComSequenceSlice"


class SetXCom(BaseModel):
    key: str
    value: JsonValue
    dag_id: str
    run_id: str
    task_id: str
    map_index: int | None = None
    dag_result: bool = False
    mapped_length: int | None = None
    type: Literal["SetXCom"] = "SetXCom"

    @property
    def resolved_map_index(self) -> int:
        """The map index, or -1 when the task is not mapped."""
        return -1 if self.map_index is None else self.map_index


class DeleteXCom(BaseModel):
    key: str
    dag_id: str
    run_id: str
    task_id: str
    map_index: int | None = None
    type: Literal["DeleteXCom"] = "DeleteXCom"


class GetTaskStateStore(BaseModel):
    ti_id: UUID
    key: str
    type: Literal["GetTaskStateStore"] = "GetTaskStateStore"


class SetTaskStateStore(BaseModel):
    ti_id: UUID
    key: str
    value: JsonValue
    expires_at: AwareDatetime | None
    type: Literal["SetTaskStateStore"] = "SetTaskStateStore"


class DeleteTaskStateStore(BaseModel):
    ti_id: UUID
    key: str
    type: Literal["DeleteTaskStateStore"] = "DeleteTaskStateStore"


class ClearTaskStateStore(BaseModel):
    ti_id: UUID
    type: Literal["ClearTaskStateStore"] = "ClearTaskStateStore"


class GetAssetStateStoreByName(BaseModel):
    name: str
    key: str
    type: Literal["GetAssetStateStoreByName"] = "GetAssetStateStoreByName"


class GetAssetStateStoreByUri(BaseModel):
    uri: str
    key: str
    type: Literal["GetAssetStateStoreByUri"] = "GetAssetStateStoreByUri"


class SetAssetStateStoreByName(BaseModel):
    name: str
    key: str
    value: JsonValue
    type: Literal["SetAssetStateStoreByName"] = "SetAssetStateStoreByName"


class SetAssetStateStoreByUri(BaseModel):
    uri: str
    key: str
    value: JsonValue
    type: Literal["SetAssetStateStoreByUri"] = "SetAssetStateStoreByUri"


class DeleteAssetStateStoreByName(BaseModel):
    name: str
    key: str
    type: Literal["DeleteAssetStateStoreByName"] = "DeleteAssetStateStoreByName"


class DeleteAssetStateStoreByUri(BaseModel):
    uri: str
    key: str
    type: Literal["DeleteAssetStateStoreByUri"] = "DeleteAssetStateStoreByUri"


class ClearAssetStateStoreByName(BaseModel):
    name: str
    type: Literal["ClearAssetStateStoreByName"] = "ClearAssetStateStoreByName"


class ClearAssetStateStoreByUri(BaseModel):
    uri: str
    type: Literal["ClearAssetStateStoreByUri"] = "ClearAssetStateStoreByUri"


class GetConnection(BaseModel):
    conn_id: str
    type: Literal["GetConnection"] = "GetConnection"


class GetVariable(BaseModel):
    key: str
    type: Literal["GetVariable"] = "GetVariable"


class GetVariableKeys(BaseModel):
    prefix: str | None = None
    limit: int = 1000
    offset: int = 0
    type: Literal["GetVariableKeys"] = "GetVariableKeys"


class PutVariable(BaseModel):
    key: str
    value: str
    description: str | None
    type: Literal["PutVariable"] = "PutVariable"


class DeleteVariable(BaseModel):
    key: str
    type: Literal["DeleteVariable"] = "DeleteVariable"


class ResendLoggingFD(BaseModel):
    type: Literal["ResendLoggingFD"] = "ResendLoggingFD"


class SetRenderedFields(BaseModel):
    """Payload for setting RTIF for a task instance."""

    # We are using a BaseModel here compared to server using RootModel because we
    # have a discriminator running with "type", and RootModel doesn't support type

    rendered_fields: dict[str, JsonValue]
    type: Literal["SetRenderedFields"] = "SetRenderedFields"


class SetRenderedMapIndex(BaseModel):
    """Payload for setting rendered_map_index for a task instance."""

    rendered_map_index: str
    type: Literal["SetRenderedMapIndex"] = "SetRenderedMapIndex"


class SetExecutionTimeout(BaseModel):
    """Tell the supervisor the task's ``execution_timeout`` so it can enforce it from outside the task process."""

    timeout_seconds: Annotated[float, Field(gt=0)]
    type: Literal["SetExecutionTimeout"] = "SetExecutionTimeout"


class TriggerDagRun(TriggerDAGRunPayload):
    dag_id: str
    run_id: Annotated[str, Field(title="Dag Run Id")]
    type: Literal["TriggerDagRun"] = "TriggerDagRun"


class GetDagRun(BaseModel):
    dag_id: str
    run_id: str
    type: Literal["GetDagRun"] = "GetDagRun"


class GetDagRunState(BaseModel):
    dag_id: str
    run_id: str
    type: Literal["GetDagRunState"] = "GetDagRunState"


class UpdateDagRunNote(BaseModel):
    ti_id: UUID
    note: str | None
    type: Literal["UpdateDagRunNote"] = "UpdateDagRunNote"


class GetPreviousDagRun(BaseModel):
    dag_id: str
    logical_date: AwareDatetime
    state: str | None = None
    type: Literal["GetPreviousDagRun"] = "GetPreviousDagRun"


class GetPreviousTI(BaseModel):
    """Request to get previous task instance."""

    dag_id: str
    task_id: str
    logical_date: AwareDatetime | None = None
    map_index: int = -1
    state: TaskInstanceState | None = None
    type: Literal["GetPreviousTI"] = "GetPreviousTI"


class GetAssetByName(BaseModel):
    name: str
    type: Literal["GetAssetByName"] = "GetAssetByName"


class GetAssetByUri(BaseModel):
    uri: str
    type: Literal["GetAssetByUri"] = "GetAssetByUri"


class GetAssetsByAlias(BaseModel):
    alias_name: str
    type: Literal["GetAssetsByAlias"] = "GetAssetsByAlias"


class GetAssetEventByAsset(BaseModel):
    name: str | None
    uri: str | None
    after: AwareDatetime | None = None
    before: AwareDatetime | None = None
    limit: int | None = None
    ascending: bool = True
    partition_key: str | None = None
    partition_key_regexp_pattern: str | None = None
    extra: dict[str, str] | None = None
    type: Literal["GetAssetEventByAsset"] = "GetAssetEventByAsset"


class GetAssetEventByAssetAlias(BaseModel):
    alias_name: str
    after: AwareDatetime | None = None
    before: AwareDatetime | None = None
    limit: int | None = None
    ascending: bool = True
    partition_key: str | None = None
    partition_key_regexp_pattern: str | None = None
    extra: dict[str, str] | None = None
    type: Literal["GetAssetEventByAssetAlias"] = "GetAssetEventByAssetAlias"


class ValidateInletsAndOutlets(BaseModel):
    ti_id: UUID
    type: Literal["ValidateInletsAndOutlets"] = "ValidateInletsAndOutlets"


class GetPrevSuccessfulDagRun(BaseModel):
    ti_id: UUID
    type: Literal["GetPrevSuccessfulDagRun"] = "GetPrevSuccessfulDagRun"


class GetTaskRescheduleStartDate(BaseModel):
    ti_id: UUID
    try_number: int = 1
    type: Literal["GetTaskRescheduleStartDate"] = "GetTaskRescheduleStartDate"


class GetTICount(BaseModel):
    dag_id: str
    map_index: int | None = None
    task_ids: list[str] | None = None
    task_group_id: str | None = None
    logical_dates: list[AwareDatetime] | None = None
    run_ids: list[str] | None = None
    states: list[str] | None = None
    type: Literal["GetTICount"] = "GetTICount"


class GetTaskStates(BaseModel):
    dag_id: str
    map_index: int | None = None
    task_ids: list[str] | None = None
    task_group_id: str | None = None
    logical_dates: list[AwareDatetime] | None = None
    run_ids: list[str] | None = None
    type: Literal["GetTaskStates"] = "GetTaskStates"


class GetTaskBreadcrumbs(BaseModel):
    dag_id: str
    run_id: str
    type: Literal["GetTaskBreadcrumbs"] = "GetTaskBreadcrumbs"


class GetDRCount(BaseModel):
    dag_id: str
    logical_dates: list[AwareDatetime] | None = None
    run_ids: list[str] | None = None
    states: list[str] | None = None
    type: Literal["GetDRCount"] = "GetDRCount"


class GetHITLDetailResponse(BaseModel):
    """Get the response content part of a Human-in-the-loop response."""

    ti_id: UUID
    type: Literal["GetHITLDetailResponse"] = "GetHITLDetailResponse"


class UpdateHITLDetail(UpdateHITLDetailPayload):
    """Update the response content part of an existing Human-in-the-loop response."""

    type: Literal["UpdateHITLDetail"] = "UpdateHITLDetail"


class MaskSecret(BaseModel):
    """Add a new value to be redacted in task logs."""

    # This is needed since calls to `mask_secret` in the Task process will otherwise only add the mask value
    # to the child process, but the redaction happens in the parent.
    # We cannot use `string | Iterable | dict here` (would be more intuitive) because bug in Pydantic
    # https://github.com/pydantic/pydantic/issues/9541 turns iterable into a ValidatorIterator
    value: JsonValue
    name: str | None = None
    type: Literal["MaskSecret"] = "MaskSecret"


class GetDag(BaseModel):
    dag_id: str
    type: Literal["GetDag"] = "GetDag"


ToSupervisor = Annotated[
    AwaitInputTask
    | ResolveArgBindings
    | ClearAssetStateStoreByName
    | ClearAssetStateStoreByUri
    | ClearTaskStateStore
    | DeferTask
    | DeleteAssetStateStoreByName
    | DeleteAssetStateStoreByUri
    | DeleteTaskStateStore
    | DeleteXCom
    | EvaluateRetryPolicy
    | GetAssetByName
    | GetAssetByUri
    | GetAssetsByAlias
    | GetAssetEventByAsset
    | GetAssetEventByAssetAlias
    | GetAssetStateStoreByName
    | GetAssetStateStoreByUri
    | GetConnection
    | GetDagRun
    | GetDagRunState
    | GetDRCount
    | GetDag
    | GetPrevSuccessfulDagRun
    | GetPreviousDagRun
    | GetPreviousTI
    | GetTaskRescheduleStartDate
    | GetTaskStateStore
    | GetTICount
    | GetTaskBreadcrumbs
    | GetTaskStates
    | GetVariable
    | GetVariableKeys
    | GetXCom
    | GetXComCount
    | GetXComSequenceItem
    | GetXComSequenceSlice
    | PutVariable
    | RescheduleTask
    | RetryTask
    | SetAssetStateStoreByName
    | SetAssetStateStoreByUri
    | SetRenderedFields
    | SetRenderedMapIndex
    | SetTaskStateStore
    | SetXCom
    | SkipDownstreamTasks
    | SetExecutionTimeout
    | SucceedTask
    | ValidateInletsAndOutlets
    | TaskState
    | TriggerDagRun
    | UpdateDagRunNote
    | DeleteVariable
    | ResendLoggingFD
    | CreateHITLDetailPayload
    | UpdateHITLDetail
    | GetHITLDetailResponse
    | MaskSecret,
    Field(discriminator="type"),
]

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
from __future__ import annotations

import asyncio
import collections
import itertools
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, TypeVar, overload

import attrs
import structlog

from airflow.sdk.bases.xcom import configured_chunk_size
from airflow.sdk.definitions._internal.expandinput import SharedReads, own_copy

if TYPE_CHECKING:
    from airflow.sdk.definitions.xcom_arg import PlainXComArg
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

T = TypeVar("T")

# This is used to wrap values from the API so the structure is compatible with
# ``XCom.deserialize_value``. We don't want to wrap the API values in a nested
# {"value": value} dict since it wastes bandwidth.
_XComWrapper = collections.namedtuple("_XComWrapper", "value")

log = structlog.get_logger(logger_name=__name__)


@attrs.define
class AsyncLazyXComIterator(AsyncIterator[T]):
    """
    Async iterator of :class:`LazyXComSequence`, one ``aget`` per index in order.

    An iterated task consumes a mapped task's results as its input on the event loop; reading
    them synchronously there would block the loop thread on the supervisor channel while the
    indexed tasks' own ``asend`` calls are in flight (see ``AsyncAwareExecutor.imap_unordered``).
    """

    seq: LazyXComSequence[T]
    index: int = 0

    def __aiter__(self) -> AsyncIterator[T]:
        return self

    async def __anext__(self) -> T:
        try:
            val = await self.seq.aget(self.index)
        except IndexError:
            raise StopAsyncIteration from None
        self.index += 1
        return val


@attrs.define
class LazyXComSequence(Sequence[T]):
    """
    A mapped upstream's return values, read from the API server on demand.

    A single index is one ``GetXComSequenceItem`` request for that value alone: a mapped task instance
    reads only its own item of a mapped upstream. Iterating fetches ``chunk_size`` values (``[core]
    xcom_sequence_chunk_size``) per ``GetXComSequenceSlice`` request, the next chunk when the reader
    reaches it. Each iteration holds one chunk of its own, so a second loop reads the values again.

    The async reads of an iterated task (:meth:`aget`) run concurrently, one per indexed task in
    flight, so they fetch the chunk an index is in and share that read: the indexed tasks asking for
    the same chunk send one request between them (see
    :class:`~airflow.sdk.definitions._internal.expandinput.SharedReads`). The last
    ``MAX_CHUNK_READS`` chunk reads are held, in flight or done.
    """

    #: Chunk reads held for the async reads: the chunk the indexed tasks use now and the one they
    #: move on to, since their indices straddle a chunk boundary part of the time.
    MAX_CHUNK_READS: ClassVar[int] = 2

    _len: int | None = attrs.field(init=False, default=None)
    _xcom_arg: PlainXComArg = attrs.field(alias="xcom_arg")
    _ti: RuntimeTaskInstance = attrs.field(alias="ti")
    _previous_iteration: bool = attrs.field(default=False, alias="previous_iteration", kw_only=True)
    chunk_size: int = attrs.field(init=False, factory=configured_chunk_size)
    _chunk_reads: SharedReads[list[T]] = attrs.field(
        init=False,
        default=attrs.Factory(
            lambda self: SharedReads(self._read_chunk, self.MAX_CHUNK_READS), takes_self=True
        ),
    )

    def __repr__(self) -> str:
        if self._len is not None:
            counter = "item" if (length := len(self)) == 1 else "items"
            return f"LazyXComSequence([{length} {counter}])"
        return "LazyXComSequence(<unevaluated length>)"

    def __str__(self) -> str:
        return repr(self)

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, Sequence):
            return NotImplemented
        z = itertools.zip_longest(iter(self), iter(other), fillvalue=object())
        return all(x == y for x, y in z)

    def __hash__(self):
        return hash((*[item for item in iter(self)],))

    def __iter__(self) -> Iterator[T]:
        """Fetch the values a chunk at a time, each chunk when the reader reaches it."""
        start = 0
        while True:
            chunk = self[start : start + self.chunk_size]
            yield from chunk
            if len(chunk) < self.chunk_size:
                return
            start += self.chunk_size

    def __aiter__(self) -> AsyncIterator[T]:
        return AsyncLazyXComIterator(seq=self)

    async def aget(self, index: int) -> T:
        """
        Async counterpart of ``self[index]``: chunked reads sent with ``asend``, shared between callers.

        The chunk holding ``index`` starts at a multiple of ``chunk_size``, so the indexed tasks
        reading at the same time ask for the same chunks and share their reads (see the class). A
        list, dict or set is handed as the reader's own copy, one level, as a read of its own would
        give it: a cross product hands the same index to several indexed tasks.
        """
        if index < 0:
            # range() maps a negative index from the end and raises IndexError past the front;
            # only a negative one needs the length, so a forward read sends no count request.
            index = range(await self.alen())[index]
        start = index - index % self.chunk_size
        chunk = await self._chunk_reads.read(start)
        if index - start >= len(chunk):
            raise IndexError(index)
        return own_copy(chunk[index - start])

    async def _read_chunk(self, start: int) -> list[T]:
        """Read the chunk that starts at ``start``; shared between the indexed tasks by ``_chunk_reads``."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = await SUPERVISOR_COMMS.asend(self._slice_request(start, start + self.chunk_size))
        # The backend may download the values (object storage), and the loop serves the other
        # indexed tasks in flight: load in a thread, as XCom.aget_one does.
        return await asyncio.to_thread(_load_slice, msg)

    def _slice_request(self, start: int | None, stop: int | None, step: int | None = None) -> Any:
        from airflow.sdk.execution_time.comms import GetXComSequenceSlice

        source = (xcom_arg := self._xcom_arg).operator
        return GetXComSequenceSlice(
            previous_iteration=self._previous_iteration,
            key=xcom_arg.key,
            dag_id=source.dag_id,
            task_id=source.task_id,
            run_id=self._ti.run_id,
            start=start,
            stop=stop,
            step=step,
        )

    def __len__(self) -> int:
        if self._len is None:
            from airflow.sdk.execution_time.comms import ErrorResponse, GetXComCount, XComCountResponse
            from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

            task = self._xcom_arg.operator

            msg = SUPERVISOR_COMMS.send(
                GetXComCount(
                    previous_iteration=self._previous_iteration,
                    key=self._xcom_arg.key,
                    dag_id=task.dag_id,
                    run_id=self._ti.run_id,
                    task_id=task.task_id,
                ),
            )
            if isinstance(msg, ErrorResponse):
                raise RuntimeError(msg)
            if not isinstance(msg, XComCountResponse):
                raise TypeError(f"Got unexpected response to GetXComCount: {msg!r}")
            self._len = msg.len
        return self._len

    async def alen(self) -> int:
        """Async twin of ``len(self)``: the same ``GetXComCount`` request, sent with ``asend``."""
        if self._len is None:
            from airflow.sdk.execution_time.comms import ErrorResponse, GetXComCount, XComCountResponse
            from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

            task = self._xcom_arg.operator

            msg = await SUPERVISOR_COMMS.asend(
                GetXComCount(
                    previous_iteration=self._previous_iteration,
                    key=self._xcom_arg.key,
                    dag_id=task.dag_id,
                    run_id=self._ti.run_id,
                    task_id=task.task_id,
                ),
            )
            if isinstance(msg, ErrorResponse):
                raise RuntimeError(msg)
            if not isinstance(msg, XComCountResponse):
                raise TypeError(f"Got unexpected response to GetXComCount: {msg!r}")
            self._len = msg.len
        return self._len

    @overload
    def __getitem__(self, key: int) -> T: ...

    @overload
    def __getitem__(self, key: slice) -> Sequence[T]: ...

    def __getitem__(self, key: int | slice) -> T | Sequence[T]:
        from airflow.sdk.execution_time.comms import (
            ErrorResponse,
            GetXComSequenceItem,
            XComSequenceIndexResult,
        )
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS
        from airflow.sdk.execution_time.xcom import XCom

        if isinstance(key, slice):
            return _load_slice(SUPERVISOR_COMMS.send(self._slice_request(*_coerce_slice(key))))

        if not isinstance(key, int):
            if (index := getattr(key, "__index__", None)) is not None:
                key = index()
            raise TypeError(f"Sequence indices must be integers or slices not {type(key).__name__}")

        source = (xcom_arg := self._xcom_arg).operator
        msg = SUPERVISOR_COMMS.send(
            GetXComSequenceItem(
                previous_iteration=self._previous_iteration,
                key=xcom_arg.key,
                dag_id=source.dag_id,
                task_id=source.task_id,
                run_id=self._ti.run_id,
                offset=key,
            ),
        )
        if isinstance(msg, ErrorResponse):
            raise IndexError(key)
        if not isinstance(msg, XComSequenceIndexResult):
            raise TypeError(f"Got unexpected response to GetXComSequenceItem: {msg!r}")
        return XCom._load(_XComWrapper(msg.root))


def _load_slice(msg: Any) -> list[Any]:
    """Load the values of the response to a ``GetXComSequenceSlice`` through the XCom backend."""
    from airflow.sdk.execution_time.comms import XComSequenceSliceResult
    from airflow.sdk.execution_time.xcom import XCom

    if not isinstance(msg, XComSequenceSliceResult):
        raise TypeError(f"Got unexpected response to GetXComSequenceSlice: {msg!r}")
    return [XCom._load(_XComWrapper(value)) for value in msg.root]


def _coerce_slice_index(value: Any) -> int | None:
    """
    Check slice attribute's type and convert it to int.

    See CPython documentation on this:
    https://docs.python.org/3/reference/datamodel.html#object.__index__
    """
    if value is None or isinstance(value, int):
        return value
    if (index := getattr(value, "__index__", None)) is not None:
        return index()
    raise TypeError("slice indices must be integers or None or have an __index__ method")


def _coerce_slice(key: slice) -> tuple[int | None, int | None, int | None]:
    """
    Check slice content and convert it for SQL.

    See CPython documentation on this:
    https://docs.python.org/3/reference/datamodel.html#slice-objects
    """
    if (step := _coerce_slice_index(key.step)) == 0:
        raise ValueError("slice step cannot be zero")
    return _coerce_slice_index(key.start), _coerce_slice_index(key.stop), step

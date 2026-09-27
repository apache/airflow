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
import copy
import threading
from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

import airflow
from airflow.sdk.bases.xcom import XCOM_SEQUENCE_CHUNK_SIZE, BaseXCom
from airflow.sdk.definitions._internal.expandinput import DictOfListsExpandInput
from airflow.sdk.definitions.xcom_arg import XComArg
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import (
    ErrorResponse,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    XComCountResponse,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.execution_time.xcom import resolve_xcom_backend

from tests_common.test_utils.config import conf_vars


@pytest.fixture
def mock_operator():
    return Mock(spec=["dag_id", "task_id"], dag_id="dag", task_id="task")


@pytest.fixture
def mock_xcom_arg(mock_operator):
    return Mock(spec=["operator", "key"], operator=mock_operator, key=BaseXCom.XCOM_RETURN_KEY)


@pytest.fixture
def mock_ti():
    return Mock(spec=["run_id"], run_id="run")


@pytest.fixture
def lazy_sequence(mock_xcom_arg, mock_ti):
    return LazyXComSequence(mock_xcom_arg, mock_ti)


@pytest.fixture
def sequence(mock_xcom_arg, mock_ti):
    """A sequence that reads four values per chunk."""
    with conf_vars({("core", "xcom_sequence_chunk_size"): "4"}):
        return LazyXComSequence(mock_xcom_arg, mock_ti)


def _slice(start: int, stop: int | None = None) -> GetXComSequenceSlice:
    """The chunk request a read at ``start`` sends: ``XCOM_SEQUENCE_CHUNK_SIZE`` items from there."""
    return GetXComSequenceSlice(
        key=BaseXCom.XCOM_RETURN_KEY,
        dag_id="dag",
        task_id="task",
        run_id="run",
        start=start,
        stop=start + XCOM_SEQUENCE_CHUNK_SIZE if stop is None else stop,
        step=None,
    )


def _answering(values: list, *, failures: list[Exception] | None = None) -> Callable[[Any], Awaitable[Any]]:
    """
    An ``asend`` side effect that answers slice requests from ``values``.

    It answers after one loop turn, so the reads of the other indexed tasks start while it is in
    flight, as under ``imap_unordered``; ``failures`` are raised first, one per request.
    """
    pending = list(failures or [])

    async def asend(msg):
        await asyncio.sleep(0)
        if pending:
            raise pending.pop()
        return XComSequenceSliceResult(root=values[msg.start : msg.stop])

    return asend


def _reply_from(values: list) -> Callable[[GetXComSequenceSlice], XComSequenceSliceResult]:
    """A ``send`` side effect that answers slice requests from ``values``."""
    return lambda msg: XComSequenceSliceResult(root=values[msg.start : msg.stop])


def _requested_starts(mock_supervisor_comms) -> list[int]:
    return [call.args[0].start for call in mock_supervisor_comms.asend.await_args_list]


@pytest.mark.asyncio
async def test_aget(mock_supervisor_comms, lazy_sequence):
    """An index is read with the chunk that holds it, chunks starting at multiples of the chunk size."""
    mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=["e", "f"])

    assert await lazy_sequence.aget(1) == "f"

    mock_supervisor_comms.asend.assert_awaited_once_with(_slice(0))
    mock_supervisor_comms.send.assert_not_called()


@pytest.mark.asyncio
async def test_aget_from_indexed_tasks_at_the_same_time_answers_each_with_its_own_index(
    mock_supervisor_comms, sequence
):
    """Three reads in flight over two chunks: one request per chunk, and each read gets its own item."""
    mock_supervisor_comms.asend.side_effect = _answering(list(range(10)))

    assert await asyncio.gather(sequence.aget(1), sequence.aget(5), sequence.aget(6)) == [1, 5, 6]

    assert _requested_starts(mock_supervisor_comms) == [0, 4]


@pytest.mark.asyncio
async def test_aget_from_the_indexed_tasks_of_one_chunk_sends_its_request_once(
    mock_supervisor_comms, sequence
):
    mock_supervisor_comms.asend.side_effect = _answering(list(range(10)))

    assert await asyncio.gather(*(sequence.aget(index) for index in range(4))) == [0, 1, 2, 3]

    assert _requested_starts(mock_supervisor_comms) == [0]


@pytest.mark.asyncio
async def test_aget_lets_the_chunk_reads_go_as_the_indexed_tasks_move_on(mock_supervisor_comms, sequence):
    """The chunk the indexed tasks use now and the next one are held; an older one is read again."""
    mock_supervisor_comms.asend.side_effect = _answering(list(range(12)))

    assert [await sequence.aget(index) for index in (0, 4, 5, 8, 0)] == [0, 4, 5, 8, 0]

    assert _requested_starts(mock_supervisor_comms) == [0, 4, 8, 0]


@pytest.mark.asyncio
async def test_aget_reads_a_chunk_again_after_its_read_failed(mock_supervisor_comms, sequence):
    mock_supervisor_comms.asend.side_effect = _answering(
        [0, 1], failures=[RuntimeError("supervisor went away")]
    )

    with pytest.raises(RuntimeError):
        await sequence.aget(0)
    assert await sequence.aget(0) == 0

    assert _requested_starts(mock_supervisor_comms) == [0, 0]


@pytest.mark.asyncio
async def test_aget_cancelled_does_not_cancel_the_read_others_share(mock_supervisor_comms, sequence):
    mock_supervisor_comms.asend.side_effect = _answering([0, 1])

    first = asyncio.ensure_future(sequence.aget(0))
    second = asyncio.ensure_future(sequence.aget(1))
    await asyncio.sleep(0)
    first.cancel()

    assert await second == 1
    assert _requested_starts(mock_supervisor_comms) == [0]


@pytest.mark.asyncio
async def test_aget_past_a_short_chunk_raises_index_error_without_a_request(mock_supervisor_comms, sequence):
    """A chunk shorter than the chunk size is the last one: the sequence ends there."""
    mock_supervisor_comms.asend.side_effect = _answering([0, 1])

    assert await sequence.aget(1) == 1
    with pytest.raises(IndexError):
        await sequence.aget(2)

    assert _requested_starts(mock_supervisor_comms) == [0]


@pytest.mark.asyncio
async def test_aget_out_of_range_raises_index_error(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=[])

    with pytest.raises(IndexError):
        await lazy_sequence.aget(3)


@pytest.mark.asyncio
async def test_a_cross_product_hands_each_indexed_task_its_own_item(mock_supervisor_comms, lazy_sequence):
    """The last source comes back to an item once per element of the sources before it."""
    mock_supervisor_comms.asend.side_effect = [
        XComCountResponse(len=1),
        XComSequenceSliceResult(root=[{"id": 0}]),
    ]
    upstream = Mock(spec=XComArg, aresolve=AsyncMock(spec=XComArg.aresolve, return_value=lazy_sequence))
    _, aget = await DictOfListsExpandInput({"a": [1, 2], "b": upstream}).aresolve({})

    (await aget(0))["b"]["seen"] = True

    assert await aget(1) == {"a": 2, "b": {"id": 0}}


@pytest.mark.asyncio
async def test_deepcopy_after_an_async_read_starts_its_own_reads(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.asend.side_effect = _answering(["a", "b"])
    assert await lazy_sequence.aget(0) == "a"

    copied = copy.deepcopy(lazy_sequence)

    assert await copied.aget(1) == "b"
    assert _requested_starts(mock_supervisor_comms) == [0, 0]


@pytest.mark.asyncio
async def test_aget_serves_the_held_chunk_without_a_request(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=["a", "b", "c"])

    assert [await lazy_sequence.aget(index) for index in (0, 2, 1)] == ["a", "c", "b"]

    mock_supervisor_comms.asend.assert_awaited_once_with(_slice(0))


@pytest.mark.asyncio
async def test_aget_negative_index_counts_from_the_cached_length(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.asend.side_effect = [
        XComCountResponse(len=3),
        XComSequenceSliceResult(root=["f", "g", "h"]),
    ]

    assert await lazy_sequence.aget(-1) == "h"
    with pytest.raises(IndexError):
        await lazy_sequence.aget(-4)

    assert mock_supervisor_comms.asend.await_args_list[1].args[0] == _slice(0)
    assert mock_supervisor_comms.asend.await_count == 2  # the length is cached
    mock_supervisor_comms.send.assert_not_called()


@pytest.mark.asyncio
async def test_aiter(mock_supervisor_comms, lazy_sequence):
    """``async for`` reads chunk by chunk through ``asend`` and never through the blocking ``send``."""
    mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=["f", "g"])

    assert [item async for item in lazy_sequence] == ["f", "g"]

    # the chunk is shorter than the chunk size, so the end needs no further request
    assert _requested_starts(mock_supervisor_comms) == [0]
    mock_supervisor_comms.send.assert_not_called()


@pytest.mark.asyncio
async def test_async_reads_ask_for_the_previous_iteration(mock_supervisor_comms, mock_xcom_arg, mock_ti):
    """Inside a loop, the async reads ask for the previous iteration's values, as the sync ones do."""
    sequence = LazyXComSequence(mock_xcom_arg, mock_ti, previous_iteration=True)
    mock_supervisor_comms.asend.side_effect = [
        XComCountResponse(len=2),
        XComSequenceSliceResult(root=["f", "g"]),
    ]

    assert await sequence.alen() == 2
    assert await sequence.aget(0) == "f"

    assert [request.previous_iteration for (request,), _ in mock_supervisor_comms.asend.await_args_list] == [
        True,
        True,
    ]


class CustomXCom(BaseXCom):
    @classmethod
    def deserialize_value(cls, xcom):
        return f"Made with CustomXCom: {xcom.value}"


def test_len(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.send.return_value = XComCountResponse(len=3)
    assert len(lazy_sequence) == 3
    mock_supervisor_comms.send.assert_called_once_with(
        msg=GetXComCount(key=BaseXCom.XCOM_RETURN_KEY, dag_id="dag", task_id="task", run_id="run"),
    )


def test_iter(mock_supervisor_comms, lazy_sequence):
    it = iter(lazy_sequence)
    mock_supervisor_comms.send.assert_not_called()

    mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=["f", "g"])
    assert [item for item in it] == ["f", "g"]
    # the chunk is shorter than the chunk size, so the end needs no further request
    mock_supervisor_comms.send.assert_called_once_with(_slice(0))


@conf_vars({("core", "xcom_sequence_chunk_size"): "2"})
@pytest.mark.parametrize(
    ("count", "starts"),
    [
        pytest.param(0, [0], id="empty"),
        pytest.param(3, [0, 2], id="short last chunk"),
        pytest.param(4, [0, 2, 4], id="full last chunk"),
    ],
)
def test_iter_reads_one_request_per_chunk(mock_supervisor_comms, mock_xcom_arg, mock_ti, count, starts):
    """A full chunk means there may be more; a short one is the last."""
    mock_supervisor_comms.send.side_effect = _reply_from(list(range(count)))

    # a for loop, not list(): list() asks __len__ for a size hint first, which is a count request
    assert [item for item in LazyXComSequence(mock_xcom_arg, mock_ti)] == list(range(count))

    assert [c.args[0] for c in mock_supervisor_comms.send.call_args_list] == [
        _slice(start, stop=start + 2) for start in starts
    ]


@conf_vars({("core", "xcom_sequence_chunk_size"): "2"})
def test_iter_fetches_a_chunk_when_the_reader_reaches_it(mock_supervisor_comms, mock_xcom_arg, mock_ti):
    mock_supervisor_comms.send.side_effect = _reply_from(list(range(6)))
    it = iter(LazyXComSequence(mock_xcom_arg, mock_ti))

    assert [next(it), next(it)] == [0, 1]
    assert mock_supervisor_comms.send.call_count == 1
    assert next(it) == 2
    assert mock_supervisor_comms.send.call_count == 2


def test_iter_again_reads_the_values_again(mock_supervisor_comms, lazy_sequence):
    """What one loop changes in the values it got is not seen by the next loop."""
    mock_supervisor_comms.send.side_effect = lambda msg: XComSequenceSliceResult(root=[{"id": 0}, {"id": 1}])

    for item in lazy_sequence:
        item.pop("id")

    assert [item for item in lazy_sequence] == [{"id": 0}, {"id": 1}]


@conf_vars({("core", "xcom_sequence_chunk_size"): "2"})
def test_iterations_at_the_same_time_do_not_share_a_chunk(mock_supervisor_comms, mock_xcom_arg, mock_ti):
    sequence = LazyXComSequence(mock_xcom_arg, mock_ti)
    mock_supervisor_comms.send.side_effect = _reply_from(list(range(5)))
    ahead = iter(sequence)
    next(ahead), next(ahead), next(ahead)

    assert [item for item in sequence] == [0, 1, 2, 3, 4]
    assert [item for item in ahead] == [3, 4]


def test_getitem_index(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.send.return_value = XComSequenceIndexResult(root="f")
    assert lazy_sequence[4] == "f"
    mock_supervisor_comms.send.assert_called_once_with(
        GetXComSequenceItem(
            key=BaseXCom.XCOM_RETURN_KEY,
            dag_id="dag",
            task_id="task",
            run_id="run",
            offset=4,
        ),
    )


@conf_vars({("core", "xcom_backend"): "task_sdk.execution_time.test_lazy_sequence.CustomXCom"})
def test_getitem_calls_correct_deserialise(monkeypatch, mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.send.return_value = XComSequenceIndexResult(root="some-value")

    xcom = resolve_xcom_backend()
    assert xcom.__name__ == "CustomXCom"
    monkeypatch.setattr(airflow.sdk.execution_time.xcom, "XCom", xcom)

    assert lazy_sequence[4] == "Made with CustomXCom: some-value"
    mock_supervisor_comms.send.assert_called_once_with(
        GetXComSequenceItem(
            key=BaseXCom.XCOM_RETURN_KEY,
            dag_id="dag",
            task_id="task",
            run_id="run",
            offset=4,
        ),
    )


class LoadValueXCom(BaseXCom):
    @classmethod
    def load_value(cls, stored):
        return f"loaded {stored}"


@pytest.mark.parametrize(
    ("index", "response", "expected"),
    [
        pytest.param(4, XComSequenceIndexResult(root="ref-4"), "loaded ref-4", id="index"),
        pytest.param(
            slice(0, 2),
            XComSequenceSliceResult(root=["ref-0", "ref-1"]),
            ["loaded ref-0", "loaded ref-1"],
            id="slice",
        ),
    ],
)
def test_getitem_loads_through_load_value(
    index, response, expected, monkeypatch, mock_supervisor_comms, lazy_sequence
):
    mock_supervisor_comms.send.return_value = response
    monkeypatch.setattr(airflow.sdk.execution_time.xcom, "XCom", LoadValueXCom)

    assert lazy_sequence[index] == expected


@pytest.mark.asyncio
async def test_aget_loads_through_load_value(monkeypatch, mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=["ref-0"])
    monkeypatch.setattr(airflow.sdk.execution_time.xcom, "XCom", LoadValueXCom)

    assert await lazy_sequence.aget(0) == "loaded ref-0"


@pytest.mark.asyncio
async def test_aget_loads_off_the_event_loop_thread(monkeypatch, mock_supervisor_comms, lazy_sequence):
    """The backend may download the value, so the load must not hold the loop the other reads share."""
    loaded_on = []

    class RecordingXCom(BaseXCom):
        @classmethod
        def load_value(cls, stored):
            loaded_on.append(threading.current_thread())
            return stored

    mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=["ref-0"])
    monkeypatch.setattr(airflow.sdk.execution_time.xcom, "XCom", RecordingXCom)

    assert await lazy_sequence.aget(0) == "ref-0"
    assert loaded_on
    assert loaded_on[0] is not threading.current_thread()


def test_getitem_indexerror(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.send.return_value = ErrorResponse(
        error=ErrorType.XCOM_NOT_FOUND,
        detail={"oops": "sorry!"},
    )
    with pytest.raises(IndexError) as ctx:
        lazy_sequence[4]
    assert ctx.value.args == (4,)
    mock_supervisor_comms.send.assert_called_once_with(
        GetXComSequenceItem(
            key=BaseXCom.XCOM_RETURN_KEY,
            dag_id="dag",
            task_id="task",
            run_id="run",
            offset=4,
        ),
    )


def test_getitem_slice(mock_supervisor_comms, lazy_sequence):
    mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=[6, 4, 1])
    assert lazy_sequence[:5] == [6, 4, 1]
    mock_supervisor_comms.send.assert_called_once_with(
        GetXComSequenceSlice(
            key=BaseXCom.XCOM_RETURN_KEY,
            dag_id="dag",
            task_id="task",
            run_id="run",
            start=None,
            stop=5,
            step=None,
        ),
    )


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        pytest.param("2", 2, id="as set"),
        pytest.param("0", 1, id="too small"),
        pytest.param("5000", 1024, id="too large"),
    ],
)
def test_chunk_size_comes_from_config(mock_xcom_arg, mock_ti, configured, expected):
    with conf_vars({("core", "xcom_sequence_chunk_size"): configured}):
        assert LazyXComSequence(mock_xcom_arg, mock_ti).chunk_size == expected

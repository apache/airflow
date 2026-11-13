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
import hashlib
import random
import threading
import uuid
from types import SimpleNamespace
from typing import Any
from unittest import mock
from unittest.mock import patch

import pytest

from airflow.sdk import BaseOperator
from airflow.sdk.bases.xcom import (
    MAX_XCOM_KEYS_PER_REQUEST,
    BaseXCom,
    FlattenedXComIterable,
    IndexRanges,
    XComCoordinate,
    XComIterable,
    _current_trigger_ti,
    flattened_count,
    is_legacy_xcom_backend,
    is_stored_through_backend,
)
from airflow.sdk.exceptions import XComNotFound
from airflow.sdk.execution_time.comms import (
    DeleteXCom,
    GetXCom,
    GetXComByKeys,
    GetXComSequenceSlice,
    SetXCom,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.task_runner import _xcom_push
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize, serialize
from airflow.sdk.types import TaskInstanceKey

from tests_common.test_utils.config import conf_vars


class TestBaseXCom:
    @pytest.mark.parametrize(
        "map_index",
        [
            pytest.param(None, id="map_index_none"),
            pytest.param(-1, id="map_index_negative_one"),
            pytest.param(0, id="map_index_zero"),
            pytest.param(5, id="map_index_positive"),
        ],
    )
    def test_delete_includes_map_index_in_delete_xcom_message(self, map_index, mock_supervisor_comms):
        """Test that BaseXCom.delete properly passes map_index to the DeleteXCom message."""
        with mock.patch.object(
            BaseXCom, "_get_xcom_db_ref", return_value=XComResult(key="test_key", value="test_value")
        ) as mock_get_ref:
            with mock.patch.object(BaseXCom, "purge") as mock_purge:
                BaseXCom.delete(
                    key="test_key",
                    task_id="test_task",
                    dag_id="test_dag",
                    run_id="test_run",
                    map_index=map_index,
                )

            mock_get_ref.assert_called_once_with(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
                map_index=map_index,
            )

            # Verify purge was called
            mock_purge.assert_called_once()

            # Verify DeleteXCom message was sent with map_index
            mock_supervisor_comms.send.assert_called_once()
            sent_message = mock_supervisor_comms.send.call_args[0][0]

            assert isinstance(sent_message, DeleteXCom)
            assert sent_message.key == "test_key"
            assert sent_message.dag_id == "test_dag"
            assert sent_message.task_id == "test_task"
            assert sent_message.run_id == "test_run"
            assert sent_message.map_index == map_index

    def test_delete_does_not_purge_when_delete_is_rejected(self, mock_supervisor_comms):
        mock_supervisor_comms.send.side_effect = [
            XComResult(key="key", value="remote://original"),
            RuntimeError("DELETE rejected: 410"),
        ]

        with mock.patch.object(BaseXCom, "purge", autospec=True) as purge:
            with pytest.raises(RuntimeError, match="DELETE rejected: 410"):
                BaseXCom.delete(key="key", task_id="task", dag_id="dag", run_id="run")

        purge.assert_not_called()
        assert mock_supervisor_comms.send.call_args_list == [
            mock.call(GetXCom(key="key", task_id="task", dag_id="dag", run_id="run", map_index=-1)),
            mock.call(DeleteXCom(key="key", task_id="task", dag_id="dag", run_id="run")),
        ]

    def test_get_one_without_map_index_loads_each_of_a_mapped_tasks_values(self, mock_supervisor_comms):
        """A mapped task's values are answered as a slice, and loaded one by one."""
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=["a", "b"])

        result = StoreXCom.get_one(key="key", task_id="task", dag_id="dag", run_id="run")

        assert result == ["loaded a", "loaded b"]
        mock_supervisor_comms.send.assert_called_once_with(
            GetXCom(key="key", task_id="task", dag_id="dag", run_id="run", map_index=None)
        )

    @pytest.mark.asyncio
    async def test_aget_one_without_map_index_loads_each_of_a_mapped_tasks_values(
        self, mock_supervisor_comms
    ):
        mock_supervisor_comms.asend = mock.AsyncMock(return_value=XComSequenceSliceResult(root=["a", "b"]))

        result = await StoreXCom.aget_one(key="key", task_id="task", dag_id="dag", run_id="run")

        assert result == ["loaded a", "loaded b"]

    @pytest.mark.asyncio
    async def test_aget_one_returns_value(self, mock_supervisor_comms):
        """aget_one awaits asend and returns the deserialized value."""
        mock_supervisor_comms.asend = mock.AsyncMock(
            return_value=XComResult(key="test_key", value="test_value")
        )

        result = await BaseXCom.aget_one(
            key="test_key",
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=0,
        )

        assert result == "test_value"
        mock_supervisor_comms.asend.assert_called_once_with(
            GetXCom(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
                map_index=0,
                include_prior_dates=False,
            )
        )
        mock_supervisor_comms.send.assert_not_called()

    @pytest.mark.asyncio
    async def test_aget_one_returns_none_when_not_found(self, mock_supervisor_comms):
        """aget_one returns None when XCom value is not found."""
        mock_supervisor_comms.asend = mock.AsyncMock(return_value=XComResult(key="test_key", value=None))

        result = await BaseXCom.aget_one(
            key="test_key",
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
        )

        assert result is None

    @pytest.mark.asyncio
    async def test_aget_one_with_include_prior_dates(self, mock_supervisor_comms):
        """aget_one passes include_prior_dates parameter correctly."""
        mock_supervisor_comms.asend = mock.AsyncMock(
            return_value=XComResult(key="test_key", value="prior_value")
        )

        result = await BaseXCom.aget_one(
            key="test_key",
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            include_prior_dates=True,
        )

        assert result == "prior_value"
        mock_supervisor_comms.asend.assert_called_once_with(
            GetXCom(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
                map_index=None,
                include_prior_dates=True,
            )
        )

    @pytest.mark.asyncio
    async def test_aget_one_raises_on_invalid_response(self, mock_supervisor_comms):
        """aget_one raises TypeError when receiving unexpected response type."""
        mock_supervisor_comms.asend = mock.AsyncMock(return_value="invalid_response")

        with pytest.raises(TypeError, match="Expected XComResult"):
            await BaseXCom.aget_one(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
            )

    @pytest.mark.asyncio
    async def test_aget_all_returns_values(self, mock_supervisor_comms):
        """aget_all awaits asend and returns deserialized values from all map indexes."""
        mock_supervisor_comms.asend = mock.AsyncMock(
            return_value=XComSequenceSliceResult(root=["value1", "value2", "value3"])
        )

        result = await BaseXCom.aget_all(
            key="test_key",
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
        )

        assert result == ["value1", "value2", "value3"]
        mock_supervisor_comms.asend.assert_called_once_with(
            msg=GetXComSequenceSlice(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
                start=None,
                stop=None,
                step=None,
                include_prior_dates=False,
            )
        )
        mock_supervisor_comms.send.assert_not_called()

    @pytest.mark.asyncio
    async def test_aget_all_returns_none_when_empty(self, mock_supervisor_comms):
        """aget_all returns None when no XCom values are found."""
        mock_supervisor_comms.asend = mock.AsyncMock(return_value=XComSequenceSliceResult(root=[]))

        result = await BaseXCom.aget_all(
            key="test_key",
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
        )

        assert result is None

    @pytest.mark.asyncio
    async def test_aget_all_with_include_prior_dates(self, mock_supervisor_comms):
        """aget_all passes include_prior_dates parameter correctly."""
        mock_supervisor_comms.asend = mock.AsyncMock(
            return_value=XComSequenceSliceResult(root=["prior_value"])
        )

        result = await BaseXCom.aget_all(
            key="test_key",
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            include_prior_dates=True,
        )

        assert result == ["prior_value"]
        mock_supervisor_comms.asend.assert_called_once_with(
            msg=GetXComSequenceSlice(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
                start=None,
                stop=None,
                step=None,
                include_prior_dates=True,
            )
        )

    @pytest.mark.asyncio
    async def test_aget_all_raises_on_invalid_response(self, mock_supervisor_comms):
        """aget_all raises TypeError when receiving unexpected response type."""
        mock_supervisor_comms.asend = mock.AsyncMock(return_value="invalid_response")

        with pytest.raises(TypeError, match="Expected XComSequenceSliceResult"):
            await BaseXCom.aget_all(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
            )

    @pytest.mark.asyncio
    async def test_aget_value_calls_aget_one(self, mock_supervisor_comms):
        """aget_value delegates to aget_one with ti_key fields."""
        mock_supervisor_comms.asend = mock.AsyncMock(
            return_value=XComResult(key="test_key", value="test_value")
        )

        ti_key = TaskInstanceKey(
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=2,
        )

        result = await BaseXCom.aget_value(ti_key=ti_key, key="test_key")

        assert result == "test_value"
        mock_supervisor_comms.asend.assert_called_once_with(
            GetXCom(
                key="test_key",
                dag_id="test_dag",
                task_id="test_task",
                run_id="test_run",
                map_index=2,
                include_prior_dates=False,
            )
        )


class TestXComIterable:
    def make_iterable(
        self, length: int = 0, map_index: int | None = None, flattened_length: int | None = None
    ) -> XComIterable:
        return XComIterable(
            task_id="task",
            dag_id="dag",
            run_id="run",
            map_index=map_index,
            length=length,
            flattened_length=flattened_length,
        )

    def test_iter_fetches_every_value_with_one_request(self, mock_supervisor_comms):
        iterable = self.make_iterable(length=3, map_index=5)
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=["a", "b", "c"])

        assert list(iterable) == ["a", "b", "c"]

        mock_supervisor_comms.send.assert_called_once_with(
            GetXComByKeys(
                keys=[f"{BaseXCom.XCOM_RETURN_KEY}_{i}" for i in range(3)],
                dag_id="dag",
                run_id="run",
                task_id="task",
                map_index=5,
            )
        )

    def test_iter_on_an_unmapped_producer_asks_for_map_index_minus_one(self, mock_supervisor_comms):
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=["a"])
        assert list(self.make_iterable(length=1)) == ["a"]
        assert mock_supervisor_comms.send.call_args.args[0].map_index == -1

    def test_iter_on_an_empty_iterable_sends_nothing(self, mock_supervisor_comms):
        assert list(self.make_iterable(length=0)) == []
        mock_supervisor_comms.send.assert_not_called()

    @staticmethod
    def _answer_with_the_keys(mock_supervisor_comms) -> None:
        mock_supervisor_comms.send.side_effect = lambda msg: XComSequenceSliceResult(root=list(msg.keys))

    @staticmethod
    def _requested_indices(mock_supervisor_comms) -> list[list[int]]:
        """The input indices each request asked for, one list per request."""
        return [
            [int(key.rpartition("_")[2]) for key in call.args[0].keys]
            for call in mock_supervisor_comms.send.call_args_list
        ]

    @conf_vars({("core", "xcom_sequence_chunk_size"): "2"})
    def test_iter_fetches_a_chunk_only_when_the_reader_reaches_it(self, mock_supervisor_comms):
        """One chunk is held: a reader that stops early has not fetched the rest."""
        self._answer_with_the_keys(mock_supervisor_comms)
        it = iter(self.make_iterable(length=5))

        mock_supervisor_comms.send.assert_not_called()
        next(it)
        next(it)
        assert self._requested_indices(mock_supervisor_comms) == [[0, 1]]
        next(it)
        assert self._requested_indices(mock_supervisor_comms) == [[0, 1], [2, 3]]

    @conf_vars({("core", "xcom_sequence_chunk_size"): "2"})
    def test_iter_fetches_every_value_in_chunks(self, mock_supervisor_comms):
        self._answer_with_the_keys(mock_supervisor_comms)

        assert list(self.make_iterable(length=5)) == [f"{BaseXCom.XCOM_RETURN_KEY}_{i}" for i in range(5)]
        assert self._requested_indices(mock_supervisor_comms) == [[0, 1], [2, 3], [4]]

    @conf_vars({("core", "xcom_sequence_chunk_size"): "2"})
    def test_getitem_slice_fetches_the_wanted_values_in_chunks(self, mock_supervisor_comms):
        self._answer_with_the_keys(mock_supervisor_comms)

        assert self.make_iterable(length=6)[::-1] == [
            f"{BaseXCom.XCOM_RETURN_KEY}_{i}" for i in (5, 4, 3, 2, 1, 0)
        ]
        assert self._requested_indices(mock_supervisor_comms) == [[5, 4], [3, 2], [1, 0]]

    @pytest.mark.parametrize(
        ("configured", "expected"),
        [("0", 1), ("-3", 1), ("5", 5), ("100000", MAX_XCOM_KEYS_PER_REQUEST)],
        ids=["zero", "negative", "as-configured", "above-what-the-api-server-answers"],
    )
    def test_chunk_size_stays_within_what_one_request_can_read(self, configured, expected):
        with conf_vars({("core", "xcom_sequence_chunk_size"): configured}):
            chunks = list(XComIterable._chunked(range(2 * MAX_XCOM_KEYS_PER_REQUEST)))

        assert len(chunks[0]) == expected

    def test_iter_rejects_an_unexpected_response(self, mock_supervisor_comms):
        mock_supervisor_comms.send.return_value = XComSequenceIndexResult(root="oops")
        with pytest.raises(TypeError, match="Expected XComSequenceSliceResult"):
            list(self.make_iterable(length=2))

    def test_getitem_slice_fetches_the_wanted_values_with_one_request(self, mock_supervisor_comms):
        iterable = self.make_iterable(length=3)
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=["a", "c"])

        assert iterable[::2] == ["a", "c"]

        assert mock_supervisor_comms.send.call_args.args[0].keys == [
            f"{BaseXCom.XCOM_RETURN_KEY}_0",
            f"{BaseXCom.XCOM_RETURN_KEY}_2",
        ]

    def test_getitem_empty_slice_sends_nothing(self, mock_supervisor_comms):
        assert self.make_iterable(length=3)[5:2] == []
        mock_supervisor_comms.send.assert_not_called()

    @patch.object(XCom, "get_one", autospec=True, return_value="val")
    def test_getitem_single_index_is_one_read(self, mock_get_one, mock_supervisor_comms):
        assert self.make_iterable(length=3)[1] == "val"
        mock_get_one.assert_called_once_with(
            key=f"{BaseXCom.XCOM_RETURN_KEY}_1", dag_id="dag", task_id="task", run_id="run", map_index=None
        )
        mock_supervisor_comms.send.assert_not_called()

    def test_has_no_append(self):
        """The consumer-facing Sequence is read-only: nothing on it mutates the underlying XComs."""
        iterable = self.make_iterable(length=1)
        assert not hasattr(iterable, "append")
        assert not hasattr(iterable, "aappend")

    def test_serialize_returns_expected_dict(self):
        iterable = self.make_iterable(length=3, map_index=1)
        assert iterable.serialize() == {
            "task_id": "task",
            "dag_id": "dag",
            "run_id": "run",
            "map_index": 1,
            "length": 3,
            "skipped": [],
            "returned_none": [],
            "flattened_length": None,
        }

    def test_an_iterable_in_a_loop_keeps_the_pass_it_was_pushed_in_through_serialization(self):
        """A reader outside the loop, or in a later pass, gets the pointer with the producer's pass."""
        region_id = uuid.UUID(int=3)
        iterable = XComIterable(
            task_id="task", dag_id="dag", run_id="run", length=2, region_id=region_id, region_index=1
        )

        restored = XComIterable.deserialize(iterable.serialize(), version=1)

        assert (restored.region_id, restored.region_index) == (region_id, 1)
        assert self.make_iterable(length=2).serialize().keys() == {
            "task_id",
            "dag_id",
            "run_id",
            "map_index",
            "length",
            "skipped",
            "returned_none",
            "flattened_length",
        }

    @pytest.mark.parametrize("in_a_loop", [False, True])
    @pytest.mark.asyncio
    @patch.object(XCom, "get_one", autospec=True)
    @patch.object(XCom, "aget_by_keys", autospec=True, return_value=["a", "b"])
    async def test_item_reads_name_the_pass_the_items_were_pushed_in(
        self, mock_aget_by_keys, mock_get_one, in_a_loop
    ):
        """Only an iterable pushed in a loop scopes its reads, so a backend outside one gets the old arguments."""
        region = {"region_id": uuid.UUID(int=3), "region_index": 1} if in_a_loop else {}
        iterable = XComIterable(task_id="task", dag_id="dag", run_id="run", length=2, **region)

        iterable[0]
        await iterable.aget(1)

        scope = {f"_{name}": value for name, value in region.items()}
        assert mock_get_one.call_args.kwargs == {
            "key": "return_value_0",
            "dag_id": "dag",
            "task_id": "task",
            "run_id": "run",
            "map_index": None,
            **scope,
        }
        assert mock_aget_by_keys.call_args.kwargs == {
            "keys": ["return_value_0", "return_value_1"],
            "dag_id": "dag",
            "task_id": "task",
            "run_id": "run",
            "map_index": None,
            **scope,
        }

    def test_a_value_written_by_a_newer_version_is_refused_by_name(self):
        """A later release may change what the stored value means: misreading it gives wrong items."""
        data = XComIterable(task_id="t", dag_id="d", run_id="r", length=2).serialize()

        with pytest.raises(TypeError, match="XComIterable is newer than this worker's"):
            XComIterable.deserialize(data, version=XComIterable.__version__ + 1)

    def test_a_field_this_version_does_not_know_is_left_out(self):
        data = XComIterable(task_id="t", dag_id="d", run_id="r", length=2).serialize()

        restored = XComIterable.deserialize({**data, "added_later": True}, version=XComIterable.__version__)

        assert (restored.task_id, restored.length) == ("t", 2)

    def test_the_version_travels_with_the_stored_value(self):
        stored = serialize(XComIterable(task_id="t", dag_id="d", run_id="r", length=2))

        assert stored["__version__"] == XComIterable.__version__ == 1
        assert len(deserialize(stored)) == 2

    @pytest.mark.parametrize(
        ("pusher", "pushed"),
        [
            pytest.param({"task_id": "producer"}, XComIterable, id="its-producer-stores-the-reference"),
            pytest.param({"task_id": "downstream"}, list, id="another-task-stores-the-values"),
            pytest.param({"task_id": "producer", "map_index": 3}, list, id="another-instance-too"),
        ],
    )
    def test_only_its_producer_pushes_the_iterable_as_a_reference(self, pusher, pushed):
        """
        The producer's XComs are deleted before its next attempt: a task that passes the result on
        must store the values, as it does after a mapped task, or its own XCom would read nothing.
        """
        iterable = XComIterable(task_id="producer", dag_id="d", run_id="r", length=2, map_index=-1)
        ti = SimpleNamespace(
            **{"task_id": "producer", "dag_id": "d", "run_id": "r", "map_index": -1, **pusher},
            task=SimpleNamespace(returns_dag_result=False),
        )

        with (
            mock.patch.object(XComIterable, "__iter__", autospec=True, return_value=iter(["a", "b"])),
            mock.patch.object(XCom, "_push", autospec=True) as push,
        ):
            _xcom_push(ti, "return_value", iterable)

        value = push.call_args.args[2]
        assert type(value) is pushed
        assert value == (["a", "b"] if pushed is list else iterable)

    def test_deserialize_restores_fields(self):
        data = {"task_id": "task", "dag_id": "dag", "run_id": "run", "map_index": 2, "length": 5}
        iterable = XComIterable.deserialize(data, version=1)
        assert iterable.task_id == "task"
        assert iterable.dag_id == "dag"
        assert iterable.run_id == "run"
        assert iterable.map_index == 2
        assert iterable.length == 5
        assert list(iterable.skipped) == []
        assert len(iterable) == 5

    def test_skipped_indices_round_trip(self):
        iterable = XComIterable(task_id="task", dag_id="dag", run_id="run", length=4, skipped=[3, 1])
        restored = XComIterable.deserialize(iterable.serialize(), version=1)
        assert list(restored.skipped) == [1, 3]
        assert len(restored) == 2
        assert iterable.flattened_length is None  # pushed by a producer that did not tally it

    @pytest.fixture
    def one_page_per_request(self):
        """Chunks of one page, so that a test can tell which page each request read."""
        with conf_vars({("core", "xcom_sequence_chunk_size"): "1"}):
            yield

    @staticmethod
    def _by_keys(get_one):
        """An ``aget_by_keys`` side_effect that answers each key as the ``get_one`` side_effect would."""

        async def aget_by_keys(*args, keys, **kwargs):
            return [get_one(*args, key=key, **kwargs) for key in keys]

        return aget_by_keys

    @staticmethod
    def _answering_pages(pages: list, *, failures: list[Exception] | None = None):
        """
        An ``aget_by_keys`` that answers page reads from ``pages``.

        It answers after one loop turn, so the reads of the other indexed tasks start while it is
        in flight, as under ``imap_unordered``; ``failures`` are raised first, one per request.
        """
        pending = list(failures or [])

        async def aget_by_keys(*args, keys, **kwargs):
            await asyncio.sleep(0)
            if pending:
                raise pending.pop()
            return [pages[int(key.rsplit("_", 1)[-1])] for key in keys]

        return aget_by_keys

    @staticmethod
    def _requested_pages(mock_aget_by_keys) -> list[int]:
        return [
            int(key.rsplit("_", 1)[-1])
            for call in mock_aget_by_keys.await_args_list
            for key in call.kwargs["keys"]
        ]

    THREE_PAGES = [[f"p{page}-{item}" for item in range(10)] for page in range(3)]

    @pytest.mark.parametrize(
        "indexes",
        [
            pytest.param([0, 15], id="two_pages"),
            pytest.param([0, 10, 20, 5, 15, 25], id="three_pages_out_of_order"),
            pytest.param(list(range(30)), id="every_position"),
        ],
    )
    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_from_indexed_tasks_at_the_same_time_answers_each_with_its_own_item(
        self, mock_aget_by_keys, indexes
    ):
        """
        The flattened view used to hold one page window, set across the page read, so readers in
        flight held the same page several times, each hold shifting the offset by a page: wrong
        items, IndexErrors, and one request per reader for the first page.
        """
        mock_aget_by_keys.side_effect = self._answering_pages(self.THREE_PAGES)
        flattened = self.make_iterable(length=3, flattened_length=30).flatten()

        got = await asyncio.gather(*(flattened.aget(index) for index in indexes))

        assert got == [self.THREE_PAGES[index // 10][index % 10] for index in indexes]
        walked = {index // 10 for index in indexes} | set(range(max(indexes) // 10))
        assert sorted(self._requested_pages(mock_aget_by_keys)) == sorted(walked)

    @pytest.mark.parametrize("concurrency", [1, 4, 16])
    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_a_few_at_a_time_in_any_order_answers_each_with_its_own_item(
        self, mock_aget_by_keys, concurrency
    ):
        """Reads that run a few at a time, finishing in any order, as ``imap_unordered`` runs them."""

        mock_aget_by_keys.side_effect = self._answering_pages(self.THREE_PAGES)
        flattened = self.make_iterable(length=3, flattened_length=30).flatten()
        order = list(range(30))
        random.Random(concurrency).shuffle(order)
        limit = asyncio.Semaphore(concurrency)

        async def read(index):
            async with limit:
                return index, await flattened.aget(index)

        got = dict(await asyncio.gather(*(read(index) for index in order)))

        assert [got[index] for index in range(30)] == [item for page in self.THREE_PAGES for item in page]

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_behind_the_recorded_pages_starts_from_them(self, mock_aget_by_keys):
        """The pages a read walked are recorded; the two last ones are held, an earlier one is read again."""
        mock_aget_by_keys.side_effect = self._answering_pages(self.THREE_PAGES)
        flattened = self.make_iterable(length=3, flattened_length=30).flatten()

        assert [await flattened.aget(index) for index in (25, 15, 5)] == ["p2-5", "p1-5", "p0-5"]
        assert self._requested_pages(mock_aget_by_keys) == [0, 1, 2, 0]

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_counting_the_pages_records_where_they_start(self, mock_aget_by_keys):
        """An iterable pushed without a tally is counted by reading its pages, through the same shared reads."""
        mock_aget_by_keys.side_effect = self._answering_pages([["a", "b"], [], ["c"]])
        flattened = self.make_iterable(length=3).flatten()

        assert (await flattened.alen(), await flattened.aget(2), await flattened.aget(0)) == (3, "c", "a")
        assert self._requested_pages(mock_aget_by_keys) == [0, 1, 2, 0]  # page 2 still held, page 0 let go

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_reads_a_page_again_after_its_read_failed(self, mock_aget_by_keys):
        mock_aget_by_keys.side_effect = self._answering_pages(
            self.THREE_PAGES, failures=[RuntimeError("supervisor went away")]
        )
        flattened = self.make_iterable(length=3, flattened_length=30).flatten()

        with pytest.raises(RuntimeError):
            await flattened.aget(0)
        assert await flattened.aget(0) == "p0-0"
        assert self._requested_pages(mock_aget_by_keys) == [0, 0]

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_cancelled_does_not_cancel_the_page_read_others_share(self, mock_aget_by_keys):
        mock_aget_by_keys.side_effect = self._answering_pages(self.THREE_PAGES)
        flattened = self.make_iterable(length=3, flattened_length=30).flatten()

        first = asyncio.ensure_future(flattened.aget(0))
        second = asyncio.ensure_future(flattened.aget(1))
        await asyncio.sleep(0)
        first.cancel()

        assert await second == "p0-1"
        assert self._requested_pages(mock_aget_by_keys) == [0]

    @pytest.mark.parametrize(
        ("chunk_size", "pages", "flattened_length", "requests"),
        [
            pytest.param(20, THREE_PAGES, 30, [[0, 1], [2]], id="two-pages-hold-a-chunk-of-items"),
            pytest.param(2, THREE_PAGES, 30, [[0], [1], [2]], id="a-page-larger-than-a-chunk"),
            pytest.param(20, THREE_PAGES, None, [[0], [1], [2]], id="no-tally"),
            pytest.param(
                2, [[], [], [], [], [], ["a"]], 1, [[0, 1], [2, 3], [4, 5]], id="at-most-a-chunk-of-pages"
            ),
        ],
    )
    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_fetches_the_pages_that_hold_a_chunk_of_items_per_request(
        self, mock_aget_by_keys, chunk_size, pages, flattened_length, requests
    ):
        """The chunk size counts items: large pages come one at a time, small ones several per request."""
        mock_aget_by_keys.side_effect = self._answering_pages(pages)
        flattened = self.make_iterable(length=len(pages), flattened_length=flattened_length).flatten()
        items = [item for page in pages for item in page]

        with conf_vars({("core", "xcom_sequence_chunk_size"): str(chunk_size)}):
            got = [await flattened.aget(index) for index in range(await flattened.alen())]

        assert got == items
        assert self._awaited_indices(mock_aget_by_keys)[-len(requests) :] == requests

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_a_copy_of_a_flattened_iterable_starts_its_own_page_reads(self, mock_aget_by_keys):
        """As for the chunk reads: a read in flight belongs to an event loop and cannot be copied."""
        mock_aget_by_keys.side_effect = self._answering_pages(self.THREE_PAGES)
        flattened = self.make_iterable(length=3, flattened_length=30).flatten()
        assert await flattened.aget(0) == "p0-0"

        copied = copy.deepcopy(flattened)

        assert await copied.aget(0) == "p0-0"
        assert mock_aget_by_keys.await_count == 2

    def test_flattened_length_round_trips_and_reaches_the_flattened_view(self):
        iterable = self.make_iterable(length=2, flattened_length=7)
        restored = XComIterable.deserialize(iterable.serialize(), version=1)
        assert restored.flattened_length == 7
        assert len(restored.flatten()) == 7  # no page read needed

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (["a", "b"], 2),
            ([], 0),
            ("str", 1),
            (b"raw", 1),
            (7, 1),
            # One level: a list inside the value is one item, however many elements it has.
            ([["x", "y"], ("z",)], 2),
            ({"k": 1}, 1),
            # A mapping is one item however many keys it has, inside a list too.
            ({"id": 1, "value": "a"}, 1),
            ([{"id": 1, "value": "a"}, {"id": 2, "value": "b"}], 2),
            ([[{"id": 1, "value": "a"}], [{"id": 2, "value": "b"}]], 2),
        ],
    )
    def test_flattened_count_matches_what_flatten_yields(self, value, expected):
        assert flattened_count(value) == expected

    def test_flatten_keeps_mapping_rows_whole(self):
        """A dict is iterable over its keys; as the item of a page it must come out as the dict.

        Page 0 is a list of one row (an instance of a spread iteration hands on its rows as a
        list), page 1 is a row itself (a plain iteration hands on one row per index).
        """
        rows = {0: [{"id": 1, "value": "a"}], 1: {"id": 2, "value": "b"}}
        with mock.patch.object(
            XCom,
            "get_one",
            autospec=True,
            side_effect=lambda *args, **kwargs: rows[int(kwargs["key"].rsplit("_", 1)[-1])],
        ):
            flattened = self.make_iterable(length=2).flatten()
            assert list(flattened) == [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
            assert len(flattened) == 2

    @staticmethod
    def _answer_by_index(values: dict[int, Any]) -> object:
        """An aget_by_keys side_effect that answers each index-suffixed key with its value, None when it has none."""
        return lambda *args, keys, **kwargs: [values.get(int(key.rpartition("_")[2])) for key in keys]

    @staticmethod
    def _awaited_indices(mock_aget_by_keys) -> list[list[int]]:
        """The input indices each async request asked for, one list per request."""
        return [
            [int(key.rpartition("_")[2]) for key in call.kwargs["keys"]]
            for call in mock_aget_by_keys.await_args_list
        ]

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True, return_value=["value-2", "value-3"])
    async def test_aget_fetches_the_chunk_the_value_is_in(self, mock_aget_by_keys):
        """Chunks start at multiples of the chunk size, so the readers of one chunk ask for the same read."""
        with conf_vars({("core", "xcom_sequence_chunk_size"): "2"}):
            iterable = self.make_iterable(length=5, map_index=3)

            assert await iterable.aget(3) == "value-3"

            mock_aget_by_keys.assert_awaited_once_with(
                keys=[f"{BaseXCom.XCOM_RETURN_KEY}_2", f"{BaseXCom.XCOM_RETURN_KEY}_3"],
                dag_id="dag",
                task_id="task",
                run_id="run",
                map_index=3,
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("index", [-3, 2])
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_aget_out_of_range_raises_index_error_without_fetching(self, mock_aget_by_keys, index):
        iterable = self.make_iterable(length=2)
        with pytest.raises(IndexError):
            await iterable.aget(index)
        mock_aget_by_keys.assert_not_awaited()

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True, return_value=["last"])
    async def test_aget_negative_index_counts_from_the_end(self, mock_aget_by_keys):
        with conf_vars({("core", "xcom_sequence_chunk_size"): "2"}):
            iterable = self.make_iterable(length=3)

            assert await iterable.aget(-1) == "last"
            assert self._awaited_indices(mock_aget_by_keys) == [[2]]

    @pytest.mark.asyncio
    @patch.object(XCom, "get_by_keys", autospec=True)
    @patch.object(XCom, "get_one", autospec=True)
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_async_iteration_reads_every_item_in_order_a_chunk_at_a_time(
        self, mock_aget_by_keys, mock_get_one, mock_get_by_keys
    ):
        """``async for`` never touches a synchronous read, so it is safe on the task's event loop."""
        with conf_vars({("core", "xcom_sequence_chunk_size"): "2"}):
            mock_aget_by_keys.side_effect = self._answer_by_index({0: "a", 1: "b", 2: "c"})
            iterable = self.make_iterable(length=3)

            assert [item async for item in iterable] == ["a", "b", "c"]
            assert self._awaited_indices(mock_aget_by_keys) == [[0, 1], [2]]
            mock_get_one.assert_not_called()
            mock_get_by_keys.assert_not_called()

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_async_iteration_on_empty_iterable_yields_nothing(self, mock_aget_by_keys):
        iterable = self.make_iterable(length=0)
        assert [item async for item in iterable] == []
        mock_aget_by_keys.assert_not_awaited()

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_readers_of_the_same_chunk_at_the_same_time_share_one_request(self, mock_aget_by_keys):
        """The indexed tasks of an iterated task read one position each: a request per chunk, not per task."""
        with conf_vars({("core", "xcom_sequence_chunk_size"): "2"}):
            mock_aget_by_keys.side_effect = self._answer_by_index({0: "a", 1: "b", 2: "c", 3: "d"})
            iterable = self.make_iterable(length=4)

            assert await asyncio.gather(*(iterable.aget(index) for index in range(4))) == ["a", "b", "c", "d"]
            assert self._awaited_indices(mock_aget_by_keys) == [[0, 1], [2, 3]]

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_the_last_two_chunks_are_kept_and_an_older_one_is_read_again(self, mock_aget_by_keys):
        with conf_vars({("core", "xcom_sequence_chunk_size"): "1"}):
            mock_aget_by_keys.side_effect = self._answer_by_index({0: "a", 1: "b", 2: "c"})
            iterable = self.make_iterable(length=3)

            for index in (0, 1, 2, 1, 2):
                await iterable.aget(index)
            assert self._awaited_indices(mock_aget_by_keys) == [[0], [1], [2]]

            await iterable.aget(0)
            assert self._awaited_indices(mock_aget_by_keys) == [[0], [1], [2], [0]]

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_a_chunk_read_that_failed_is_started_again_by_the_next_reader(self, mock_aget_by_keys):
        mock_aget_by_keys.side_effect = [RuntimeError("supervisor gone"), ["a", "b"]]
        iterable = self.make_iterable(length=2)

        with pytest.raises(RuntimeError, match="supervisor gone"):
            await iterable.aget(0)

        assert await iterable.aget(1) == "b"
        assert mock_aget_by_keys.await_count == 2

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_a_cancelled_reader_does_not_cancel_the_read_the_others_wait_for(self, mock_aget_by_keys):
        answer = asyncio.Event()

        async def answer_when_told(*args, keys, **kwargs):
            await answer.wait()
            return ["a", "b"]

        mock_aget_by_keys.side_effect = answer_when_told
        iterable = self.make_iterable(length=2)
        cancelled = asyncio.ensure_future(iterable.aget(0))
        waiting = asyncio.ensure_future(iterable.aget(1))
        await asyncio.sleep(0)

        cancelled.cancel()
        answer.set()

        assert await waiting == "b"
        assert cancelled.cancelled()
        mock_aget_by_keys.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [[1, 2], {"a": 1}, {1, 2}], ids=["list", "dict", "set"])
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_each_reader_of_a_shared_chunk_gets_its_own_copy_of_a_container(
        self, mock_aget_by_keys, value
    ):
        """A change a reader makes in place stays its own, as when it had read the value itself."""
        mock_aget_by_keys.return_value = [value]
        iterable = self.make_iterable(length=1)

        first, second = await iterable.aget(0), await iterable.aget(0)

        assert first == second == value
        assert first is not second
        mock_aget_by_keys.assert_awaited_once()

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True, return_value=["a"])
    async def test_a_copy_made_after_an_async_read_starts_its_own_reads(self, mock_aget_by_keys):
        """Reads in flight belong to an event loop: a copy that took them along could not be made."""
        iterable = self.make_iterable(length=1)
        await iterable.aget(0)

        copied = copy.deepcopy(iterable)

        assert await copied.aget(0) == "a"
        assert mock_aget_by_keys.await_count == 2

    @pytest.mark.asyncio
    @patch.object(XCom, "get_one", autospec=True)
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_async_iteration_expands_pages_through_async_reads(
        self, mock_aget_by_keys, mock_get_one
    ):
        mock_aget_by_keys.side_effect = self._by_keys(self._pages_by_key([["a", "b"], "c", ("d",), [["e"]]]))
        flattened = self.make_iterable(length=4).flatten()
        assert [item async for item in flattened] == ["a", "b", "c", "d", ["e"]]
        assert len(flattened) == 5  # counted on the loop through the async reads, then cached
        # the counting pass holds its last two pages, but the reading pass starts from page 0 and lets
        # them go before it reaches them: one counting pass and one reading pass over 4 pages
        assert mock_aget_by_keys.await_count == 8
        mock_get_one.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_with_a_tallied_length_reads_each_page_once(self, mock_aget_by_keys):
        """The producer's tally spares the counting pass: a sequential read fetches every page exactly once."""
        mock_aget_by_keys.side_effect = self._by_keys(self._pages_by_key([["a", "b"], [], ["c"]]))
        flattened = self.make_iterable(length=3, flattened_length=3).flatten()
        assert [item async for item in flattened] == ["a", "b", "c"]
        assert mock_aget_by_keys.await_count == 3
        assert [await flattened.aget(index) for index in range(3)] == ["a", "b", "c"]
        # the jump back re-reads page 0, let go as the reads moved on; the recorded starts route
        # index 2 to page 2, still held, and index 1 to page 0, held again
        assert mock_aget_by_keys.await_count == 4

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_aget_indexes_flattened_items_not_pages(self, mock_aget_by_keys):
        mock_aget_by_keys.side_effect = self._by_keys(self._pages_by_key([["a", "b"], ["c"]]))
        flattened = self.make_iterable(length=2).flatten()
        assert await flattened.aget(2) == "c"
        assert await flattened.aget(-1) == "c"
        with pytest.raises(IndexError):
            await flattened.aget(3)

    def test_a_flattened_iterable_keeps_the_pass_it_was_pushed_in_through_serialization(self):
        """Flattening keeps the producer's loop pass, so the view can be pushed on and read from it."""
        region_id = uuid.UUID(int=3)
        iterable = XComIterable(
            task_id="task", dag_id="dag", run_id="run", length=2, region_id=region_id, region_index=1
        )

        restored = deserialize(serialize(iterable.flatten()))

        assert isinstance(restored, FlattenedXComIterable)
        assert (restored.region_id, restored.region_index) == (region_id, 1)

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_reads_its_pages_from_the_pass_they_were_pushed_in(self, mock_aget_by_keys):
        """The flattened view reads every page with the producer's region and pass, as the iterable does."""
        mock_aget_by_keys.side_effect = self._by_keys(self._pages_by_key([["a", "b"], ["c"]]))
        region_id = uuid.UUID(int=3)
        iterable = self.make_iterable(length=2, flattened_length=3)
        iterable.region_id, iterable.region_index = region_id, 1

        assert [item async for item in iterable.flatten()] == ["a", "b", "c"]
        assert {
            (call.kwargs["_region_id"], call.kwargs["_region_index"])
            for call in mock_aget_by_keys.await_args_list
        } == {(region_id, 1)}

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_expands_list_items(self, mock_get_one):
        """Items that are lists are expanded into individual elements."""
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d"]])
        iterable = self.make_iterable(length=2)
        assert list(iterable.flatten()) == ["a", "b", "c", "d"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_keeps_rows_that_are_lists_or_tuples_whole(self, mock_get_one):
        """A page of rows gives its rows: a row for an insert is a list or a tuple of cells."""
        mock_get_one.side_effect = self._pages_by_key([[["a", 1, None], ["b", 2, None]], [("c", 3, None)]])
        flattened = self.make_iterable(length=2).flatten()
        assert list(flattened) == [["a", 1, None], ["b", 2, None], ("c", 3, None)]
        assert len(flattened) == 3
        assert flattened[1] == ["b", 2, None]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_expands_tuple_items(self, mock_get_one):
        """Items that are tuples are expanded into individual elements."""
        mock_get_one.side_effect = self._pages_by_key([("a", "b"), ("c",)])
        iterable = self.make_iterable(length=2)
        assert list(iterable.flatten()) == ["a", "b", "c"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_expands_set_items(self, mock_get_one):
        """Items that are sets are expanded into individual elements."""
        mock_get_one.side_effect = self._pages_by_key([{42}])
        iterable = self.make_iterable(length=1)
        assert list(iterable.flatten()) == [42]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_expands_generator_items(self, mock_get_one):
        """Items that are generators are expanded into individual elements."""
        mock_get_one.side_effect = self._pages_by_key([lambda: iter([1, 2, 3])])
        iterable = self.make_iterable(length=1)
        assert list(iterable.flatten()) == [1, 2, 3]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_passes_through_string_items(self, mock_get_one):
        """Strings are not iterated — they are yielded as a single item."""
        mock_get_one.side_effect = self._pages_by_key(["hello", "world"])
        iterable = self.make_iterable(length=2)
        assert list(iterable.flatten()) == ["hello", "world"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_passes_through_bytes_items(self, mock_get_one):
        """Bytes are not iterated — they are yielded as a single item."""
        mock_get_one.side_effect = self._pages_by_key([b"hello"])
        iterable = self.make_iterable(length=1)
        assert list(iterable.flatten()) == [b"hello"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_passes_through_non_iterable_items(self, mock_get_one):
        """Scalar (non-iterable) items are yielded unchanged."""
        mock_get_one.side_effect = self._pages_by_key([1, 2.0, True])
        iterable = self.make_iterable(length=3)
        assert list(iterable.flatten()) == [1, 2.0, True]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_handles_mixed_items(self, mock_get_one):
        """Mixed collection and scalar items are each handled correctly."""
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], "c", ("d",), 5])
        iterable = self.make_iterable(length=4)
        assert list(iterable.flatten()) == ["a", "b", "c", "d", 5]

    def test_flatten_on_empty_iterable_yields_nothing(self):
        iterable = self.make_iterable(length=0)
        assert list(iterable.flatten()) == []

    @staticmethod
    def _pages_by_key(pages: list) -> object:
        """Build a get_one side_effect that maps each page's index-suffixed key to its page.

        Unlike a plain list side_effect (consumed once and then exhausted), this can be called
        any number of times for the same key — mirroring how a real XCom backend is queried by
        key and does not get "used up". This is required because ``list()``/``tuple()`` call
        ``__len__`` as a size hint before calling ``__iter__``, and since FlattenedXComIterable's
        ``__len__`` walks the stream to discover the count when it is not yet cached, any bulk
        consumer ends up walking (and re-fetching) pages twice — once for the hint, once for the
        real iteration — even though a plain ``for`` loop only walks once.

        A page may be a zero-arg callable instead of a plain value, in which case it is invoked
        fresh on every access — required for one-shot values like generators, which would
        otherwise appear exhausted on the second (real) walk after already being drained by the
        first (size-hint) walk.
        """

        def _get_one(*args, **kwargs):
            index = int(kwargs["key"].rsplit("_", 1)[-1])
            page = pages[index]
            return page() if callable(page) else page

        return _get_one

    @patch.object(XCom, "get_one", autospec=True)
    def test_negative_indices_count_from_the_end_on_both_iterables(self, mock_get_one):
        """Both classes honour the Sequence contract: ``[-1]`` is the last element of each view."""
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c"]])
        iterable = self.make_iterable(length=2)

        assert iterable[-1] == ["c"]
        assert iterable[-2] == ["a", "b"]
        assert iterable.flatten()[-1] == "c"
        assert iterable.flatten()[-3] == "a"

    @patch.object(XCom, "get_one", autospec=True)
    def test_negative_indices_out_of_range_raise_on_both_iterables(self, mock_get_one):
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c"]])
        iterable = self.make_iterable(length=2)

        with pytest.raises(IndexError):
            iterable[-3]

    @staticmethod
    def _values_by_index(values: dict[int, str]) -> object:
        """A get_one/aget_one side_effect that returns the value pushed under each index-suffixed key."""

        def _get_one(*args, **kwargs):
            return values[int(kwargs["key"].rsplit("_", 1)[-1])]

        return _get_one

    def make_skipping_iterable(self) -> XComIterable:
        """Five input items, of which indices 0, 2 and 3 were skipped: only 1 and 4 hold a value."""
        return XComIterable(task_id="task", dag_id="dag", run_id="run", length=5, skipped=[0, 2, 3])

    @patch.object(XCom, "get_by_keys", autospec=True)
    @patch.object(XCom, "get_one", autospec=True)
    def test_skipped_indices_are_left_out(self, mock_get_one, mock_get_by_keys):
        values = {1: "one", 4: "four"}
        mock_get_one.side_effect = self._values_by_index(values)
        mock_get_by_keys.side_effect = lambda *args, keys, **kwargs: [
            values[int(key.rsplit("_", 1)[-1])] for key in keys
        ]
        iterable = self.make_skipping_iterable()

        assert len(iterable) == 2
        assert list(iterable) == ["one", "four"]
        assert iterable[0] == "one"
        assert iterable[1] == "four"
        assert iterable[-1] == "four"
        assert iterable[-2] == "one"
        assert iterable[::-1] == ["four", "one"]
        with pytest.raises(IndexError):
            iterable[2]
        with pytest.raises(IndexError):
            iterable[-3]
        requested = {call.kwargs["key"] for call in mock_get_one.call_args_list} | {
            key for call in mock_get_by_keys.call_args_list for key in call.kwargs["keys"]
        }
        assert sorted(requested) == [f"{BaseXCom.XCOM_RETURN_KEY}_1", f"{BaseXCom.XCOM_RETURN_KEY}_4"]

    @pytest.mark.parametrize("in_a_loop", [False, True])
    @patch.object(XCom, "get_by_keys", autospec=True)
    def test_batched_reads_name_the_pass_the_items_were_pushed_in(self, mock_get_by_keys, in_a_loop):
        """Iterating and slicing send the producer's region and pass with the batched read, as single reads do."""
        mock_get_by_keys.side_effect = lambda *args, keys, **kwargs: list(keys)
        region_id = uuid.UUID(int=3)
        iterable = XComIterable(
            task_id="task",
            dag_id="dag",
            run_id="run",
            length=2,
            region_id=region_id if in_a_loop else None,
            region_index=1 if in_a_loop else None,
        )

        assert list(iterable) == [f"{BaseXCom.XCOM_RETURN_KEY}_0", f"{BaseXCom.XCOM_RETURN_KEY}_1"]
        assert iterable[1:] == [f"{BaseXCom.XCOM_RETURN_KEY}_1"]
        for call in mock_get_by_keys.call_args_list:
            if in_a_loop:
                assert (call.kwargs["_region_id"], call.kwargs["_region_index"]) == (region_id, 1)
            else:
                # Outside a loop the backend's get_by_keys gets the same arguments as before.
                assert "_region_id" not in call.kwargs
                assert "_region_index" not in call.kwargs

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_skipped_indices_are_left_out_when_read_asynchronously(self, mock_aget_by_keys):
        mock_aget_by_keys.side_effect = self._answer_by_index({1: "one", 4: "four"})
        iterable = self.make_skipping_iterable()

        assert await iterable.alen() == 2
        assert [item async for item in iterable] == ["one", "four"]
        assert await iterable.aget(-1) == "four"
        assert self._awaited_indices(mock_aget_by_keys) == [[1, 4]]

    def test_every_index_skipped_is_empty(self):
        iterable = XComIterable(task_id="task", dag_id="dag", run_id="run", length=2, skipped=[0, 1])
        assert len(iterable) == 0
        assert list(iterable) == []
        with pytest.raises(IndexError):
            iterable.flatten()[-4]

    @pytest.mark.asyncio
    @patch.object(XCom, "get_one", autospec=True)
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flattened_aget_negative_index_counts_from_the_end_without_sync_reads(
        self, mock_aget_by_keys, mock_get_one
    ):
        mock_aget_by_keys.side_effect = self._by_keys(self._pages_by_key([["a", "b"], ["c"]]))
        flattened = self.make_iterable(length=2).flatten()

        assert await flattened.aget(-1) == "c"
        assert await flattened.aget(-3) == "a"
        with pytest.raises(IndexError):
            await flattened.aget(-4)
        mock_get_one.assert_not_called()

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_len_counts_flattened_items_not_pages(self, mock_get_one):
        """len() of a flattened iterable must count individual flattened items, not the raw
        pages XComIterable stores — a page can expand to any number of items."""
        mock_get_one.side_effect = [["a", "b"], ["c", "d", "e"]]
        flattened = self.make_iterable(length=2).flatten()
        assert len(flattened) == 5

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_getitem_indexes_flattened_items_not_pages(self, mock_get_one):
        """Indexing a flattened iterable must address individual flattened items, not the raw
        pages XComIterable stores."""
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d", "e"]])
        flattened = self.make_iterable(length=2).flatten()
        assert [flattened[i] for i in range(len(flattened))] == ["a", "b", "c", "d", "e"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_getitem_slice_returns_flattened_items(self, mock_get_one):
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d", "e"]])
        flattened = self.make_iterable(length=2).flatten()
        assert flattened[1:4] == ["b", "c", "d"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_getitem_out_of_range_raises_index_error(self, mock_get_one):
        mock_get_one.side_effect = [["a", "b"]]
        flattened = self.make_iterable(length=1).flatten()
        with pytest.raises(IndexError):
            flattened[5]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_len_caches_total_length_without_materializing_items(self, mock_get_one):
        """len() walks the flattened stream once and caches only the resulting integer, so a
        repeated len() call does not re-fetch every page from XCom."""
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d", "e"]])
        flattened = self.make_iterable(length=2).flatten()
        assert len(flattened) == 5
        assert len(flattened) == 5
        assert mock_get_one.call_count == 2
        assert flattened.flattened_length == 5

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_getitem_holds_one_page_at_a_time(self, mock_get_one):
        """
        Reads keep only the last page fetched, so a sequential read fetches each page once, a read
        within the held page costs nothing, and a jump backwards restarts from the first page.
        Memory stays bounded by one page instead of the whole iterable.
        """
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d", "e"]])
        flattened = self.make_iterable(length=2, flattened_length=5).flatten()
        assert flattened[0] == "a"
        assert flattened[1] == "b"
        assert mock_get_one.call_count == 1
        assert flattened[4] == "e"
        assert mock_get_one.call_count == 2
        assert flattened[2] == "c"
        assert mock_get_one.call_count == 2
        assert flattened[0] == "a"
        assert mock_get_one.call_count == 3
        assert flattened._items == ["a", "b"]

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_len_before_iteration_does_not_retain_items(self, mock_get_one):
        """Calling len() before any iteration must not keep yielded items in memory — only the
        resulting count is cached, so repeated flattening of a large iterable stays bounded."""
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d", "e"]])
        flattened = self.make_iterable(length=2).flatten()
        assert flattened.flattened_length is None
        assert len(flattened) == 5
        # Only the integer count is cached; no page is held after counting.
        assert flattened.flattened_length == 5
        assert flattened._items == []

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_list_of_an_untallied_iterable_counts_then_reads(self, mock_get_one):
        """
        ``list()`` calls ``__len__`` as a size hint *before* iterating (a CPython optimization for
        any sized+iterable object), so an iterable without a tallied length is read twice here:
        once to count, once for the items — 4 fetches for 2 pages. A producer's tally, or a plain
        ``for`` loop, reads each page once.
        """
        mock_get_one.side_effect = self._pages_by_key([["a", "b"], ["c", "d", "e"]])
        flattened = self.make_iterable(length=2).flatten()
        assert list(flattened) == ["a", "b", "c", "d", "e"]
        assert flattened.flattened_length == 5
        assert len(flattened) == 5
        # len() must not trigger another full walk since the length is already cached.
        assert mock_get_one.call_count == 4

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_reads_only_the_pages_that_exist(self, mock_get_one):
        """A flattened view of an iterable with skipped iterations expands the other pages only."""
        mock_get_one.side_effect = self._values_by_index({1: ["a", "b"], 4: ["c"]})
        flattened = self.make_skipping_iterable().flatten()

        assert len(flattened) == 3
        assert list(flattened) == ["a", "b", "c"]
        assert flattened.skipped == IndexRanges.of([0, 2, 3])

    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_iterates_its_items_however_the_iterable_reads_its_pages(self, mock_get_one):
        """The view goes over its own positions: a batched read of the iterable's pages must not reach it."""
        mock_get_one.side_effect = self._values_by_index({0: ["a", "b"], 1: ["c"]})
        flattened = self.make_iterable(length=2, flattened_length=3).flatten()

        with patch.object(XComIterable, "__iter__", autospec=True, return_value=iter([["a", "b"], ["c"]])):
            assert list(flattened) == ["a", "b", "c"]

    def make_iterable_with_a_none(self) -> XComIterable:
        """Four input items: 1 was skipped, 2 returned None; only 0 and 3 pushed a value."""
        return XComIterable(
            task_id="task", dag_id="dag", run_id="run", length=4, skipped=[1], returned_none=[2]
        )

    @patch.object(XCom, "get_one", autospec=True)
    def test_an_iteration_that_returned_none_reads_none_without_a_fetch(self, mock_get_one):
        """It keeps its position, as the item is None, and nothing was pushed to read."""
        iterable = self.make_iterable_with_a_none()

        assert len(iterable) == 3
        assert iterable[-2] is None
        mock_get_one.assert_not_called()

    @pytest.mark.parametrize("flattened_length", [5, None], ids=["tallied", "counted-by-reading"])
    @patch.object(XCom, "get_one", autospec=True)
    def test_flatten_keeps_the_position_of_an_iteration_that_returned_none(
        self, mock_get_one, flattened_length
    ):
        """As the iterable does: the skipped iteration is left out, the one that returned None is one item."""
        mock_get_one.side_effect = self._values_by_index({0: ["a", "b"], 3: ["c", "d"]})
        iterable = self.make_iterable_with_a_none()
        iterable.flattened_length = flattened_length
        flattened = iterable.flatten()

        assert len(flattened) == 5
        assert list(flattened) == ["a", "b", None, "c", "d"]
        assert flattened[2] is None
        assert {call.kwargs["key"] for call in mock_get_one.call_args_list} == {
            f"{BaseXCom.XCOM_RETURN_KEY}_0",
            f"{BaseXCom.XCOM_RETURN_KEY}_3",
        }

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("one_page_per_request")
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_flatten_keeps_the_position_of_an_iteration_that_returned_none_asynchronously(
        self, mock_aget_by_keys
    ):
        mock_aget_by_keys.side_effect = self._by_keys(self._values_by_index({0: ["a", "b"], 3: ["c", "d"]}))
        iterable = self.make_iterable_with_a_none()
        iterable.flattened_length = 5
        flattened = iterable.flatten()

        assert [await flattened.aget(index) for index in range(await flattened.alen())] == [
            "a",
            "b",
            None,
            "c",
            "d",
        ]

    @pytest.mark.parametrize("read", [list, lambda iterable: iterable[:]], ids=["iterated", "sliced"])
    @patch.object(XCom, "get_by_keys", autospec=True)
    def test_a_batched_read_leaves_out_the_iterations_that_returned_none(self, mock_get_by_keys, read):
        """One request for the values that were pushed, None in the positions that pushed nothing."""
        mock_get_by_keys.return_value = ["zero", "three"]
        iterable = self.make_iterable_with_a_none()

        assert read(iterable) == ["zero", None, "three"]
        assert [call.kwargs["keys"] for call in mock_get_by_keys.call_args_list] == [
            [f"{BaseXCom.XCOM_RETURN_KEY}_0", f"{BaseXCom.XCOM_RETURN_KEY}_3"]
        ]

    @patch.object(XCom, "get_by_keys", autospec=True)
    def test_a_batched_read_of_only_iterations_that_returned_none_sends_no_request(self, mock_get_by_keys):
        iterable = self.make_iterable_with_a_none()

        assert iterable[1:2] == [None]
        mock_get_by_keys.assert_not_called()

    @patch.object(XCom, "get_by_keys", autospec=True, return_value=["zero", None])
    def test_a_missing_value_in_a_batched_read_raises(self, mock_get_by_keys):
        """As a single index does: its iteration pushed a value, so None would be wrong data."""
        iterable = self.make_iterable_with_a_none()

        with pytest.raises(XComNotFound, match=f"{BaseXCom.XCOM_RETURN_KEY}_3"):
            list(iterable)

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True)
    async def test_an_iteration_that_returned_none_reads_none_without_a_fetch_asynchronously(
        self, mock_aget_by_keys
    ):
        mock_aget_by_keys.side_effect = self._answer_by_index({0: "zero", 3: "three"})
        iterable = self.make_iterable_with_a_none()

        assert await iterable.aget(1) is None
        mock_aget_by_keys.assert_not_awaited()
        assert [item async for item in iterable] == ["zero", None, "three"]
        assert self._awaited_indices(mock_aget_by_keys) == [[0, 3]]

    @patch.object(XCom, "get_one", autospec=True, return_value=None)
    def test_a_missing_value_of_an_iteration_that_pushed_one_raises(self, mock_get_one):
        """Its iteration pushed a value: reading it as None would hand the reader wrong data."""
        iterable = self.make_iterable_with_a_none()

        with pytest.raises(XComNotFound, match=f"{BaseXCom.XCOM_RETURN_KEY}_3"):
            iterable[2]

    @pytest.mark.asyncio
    @patch.object(XCom, "aget_by_keys", autospec=True, return_value=[None, "three"])
    async def test_a_missing_value_of_an_iteration_that_pushed_one_raises_asynchronously(
        self, mock_aget_by_keys
    ):
        """For the reader of its position only: the values the same request did find are still read."""
        iterable = self.make_iterable_with_a_none()

        with pytest.raises(XComNotFound, match=f"{BaseXCom.XCOM_RETURN_KEY}_0"):
            await iterable.aget(0)
        assert await iterable.aget(2) == "three"

    def test_the_attempt_that_pushed_the_items_round_trips(self):
        """Only an iterable that records it stores it, so one that does not keeps its stored form."""
        iterable = XComIterable(task_id="task", dag_id="dag", run_id="run", length=2, try_number=3)

        assert XComIterable.deserialize(iterable.serialize(), version=1).try_number == 3
        assert "try_number" not in self.make_iterable(length=2).serialize()

    def test_returned_none_indices_round_trip(self):
        iterable = XComIterable(task_id="task", dag_id="dag", run_id="run", length=4, returned_none=[3, 0])

        restored = XComIterable.deserialize(iterable.serialize(), version=1)

        assert list(restored.returned_none) == [0, 3]
        assert len(restored) == 4

    def test_indices_that_follow_each_other_are_stored_as_one_range(self):
        """100,000 iterations that return nothing store one pair, not 100,000 numbers."""
        iterable = XComIterable(
            task_id="task",
            dag_id="dag",
            run_id="run",
            length=100_002,
            skipped=[0, 100_001],
            returned_none=range(1, 100_001),
        )

        data = iterable.serialize()

        assert data["returned_none"] == [[1, 100_001]]
        assert data["skipped"] == [[0, 1], [100_001, 100_002]]
        restored = XComIterable.deserialize(data, version=1)
        assert restored.returned_none == iterable.returned_none
        assert len(restored) == 100_000


class TestIndexRanges:
    def test_indices_in_any_order_and_with_repeats_make_sorted_disjoint_ranges(self):
        ranges = IndexRanges.of([7, 3, 4, 3, 0, 5, 9])

        assert ranges.serialize() == [[0, 1], [3, 6], [7, 8], [9, 10]]
        assert list(ranges) == [0, 3, 4, 5, 7, 9]
        assert len(ranges) == 6

    @pytest.mark.parametrize(
        ("index", "expected"),
        [
            (-1, False),
            (0, True),
            (1, False),
            (2, False),
            (3, True),
            (5, True),
            (6, False),
            (9, True),
            (10, False),
        ],
    )
    def test_membership_at_every_boundary(self, index, expected):
        assert (index in IndexRanges.of([0, 3, 4, 5, 9])) is expected

    def test_nothing_is_held_by_empty_ranges(self):
        ranges = IndexRanges.of([])

        assert ranges.serialize() == []
        assert len(ranges) == 0
        assert 0 not in ranges

    def test_ranges_round_trip_through_their_pairs(self):
        ranges = IndexRanges.of([1, 2, 5])

        restored = IndexRanges.from_pairs(ranges.serialize())

        assert restored == ranges
        assert hash(restored) == hash(ranges)

    def test_ranges_are_taken_as_they_are(self):
        ranges = IndexRanges.of([1])

        assert IndexRanges.of(ranges) is ranges

    @pytest.mark.parametrize(
        ("left_out", "positions"),
        [
            ([], [0, 1, 2, 3]),
            ([0], [1, 2, 3, 4]),
            ([1, 2], [0, 3, 4, 5]),
            ([1, 3], [0, 2, 4, 5]),
            ([0, 1, 3, 4], [2, 5, 6, 7]),
        ],
    )
    def test_index_of_steps_over_every_index_left_out(self, left_out, positions):
        """Two ranges with one index between them are the case a single pass over them can get wrong."""
        ranges = IndexRanges.of(left_out)

        assert [ranges.index_of(position) for position in range(4)] == positions


class LegacyXCom(BaseXCom):
    @staticmethod
    def serialize_value(value, *, key=None, task_id=None, dag_id=None, run_id=None, map_index=None):
        return f"legacy://{dag_id}/{run_id}/{task_id}/{map_index}/{key}"

    @staticmethod
    def deserialize_value(result):
        return f"deserialized {result.value}"


class StoreXCom(BaseXCom):
    @classmethod
    def store_value(cls, coordinate, key, value):
        return f"store://{coordinate.ti_id}/{key}"

    @classmethod
    def load_value(cls, stored):
        return f"loaded {stored}"


class CompatXCom(BaseXCom):
    store_value = StoreXCom.__dict__["store_value"]
    load_value = StoreXCom.__dict__["load_value"]
    serialize_value = LegacyXCom.__dict__["serialize_value"]
    deserialize_value = LegacyXCom.__dict__["deserialize_value"]


class SubclassOverridingOldHooks(StoreXCom):
    serialize_value = LegacyXCom.__dict__["serialize_value"]
    deserialize_value = LegacyXCom.__dict__["deserialize_value"]


class StoreMixin:
    @classmethod
    def store_value(cls, coordinate, key, value):
        return "mixin"


@pytest.mark.parametrize(
    ("backend", "expected"),
    [
        pytest.param(BaseXCom, False, id="base"),
        pytest.param(
            type("ReadOnly", (BaseXCom,), {"deserialize_value": staticmethod(str)}), False, id="read-only"
        ),
        pytest.param(LegacyXCom, True, id="serialize-only"),
        pytest.param(type("LegacySubclass", (LegacyXCom,), {}), True, id="inherits-serialize-only"),
        pytest.param(StoreXCom, False, id="store"),
        pytest.param(CompatXCom, False, id="store-and-serialize-in-one-class"),
        pytest.param(SubclassOverridingOldHooks, True, id="serialize-overridden-below-store"),
        pytest.param(
            type("StoreBelowLegacy", (LegacyXCom,), {"store_value": StoreXCom.__dict__["store_value"]}),
            False,
            id="store-overridden-below-serialize",
        ),
        pytest.param(type("MixinStore", (StoreMixin, LegacyXCom), {}), False, id="store-from-mixin"),
    ],
)
def test_is_legacy_xcom_backend(backend, expected):
    assert is_legacy_xcom_backend(backend) is expected


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        pytest.param("return_value", True, id="task-value"),
        pytest.param("skipmixin_key", False, id="skipmixin-key"),
        pytest.param("my_link_key", True, id="link-not-at-the-start"),
    ],
)
def test_is_stored_through_backend(key, expected):
    assert is_stored_through_backend(key) is expected


class TestStoreAndLoadValue:
    @pytest.mark.parametrize(
        ("backend", "expected_value"),
        [
            pytest.param(StoreXCom, "store://{ti_id}/key", id="store"),
            pytest.param(CompatXCom, "store://{ti_id}/key", id="store-and-serialize-in-one-class"),
            pytest.param(LegacyXCom, "legacy://test_dag/test_run/task/-1/key", id="legacy"),
            pytest.param(
                SubclassOverridingOldHooks,
                "legacy://test_dag/test_run/task/-1/key",
                id="serialize-overridden-below-store",
            ),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_push_stores_value_for_the_task_instance(
        self, backend, expected_value, use_async, create_runtime_ti, mock_supervisor_comms
    ):
        ti = create_runtime_ti(task=BaseOperator(task_id="task"))
        mock_supervisor_comms.asend = mock.AsyncMock()

        if use_async:
            await backend._apush(ti, "key", 1, dag_result=True)
            sent = mock_supervisor_comms.asend.call_args.args[0]
        else:
            backend._push(ti, "key", 1, dag_result=True)
            sent = mock_supervisor_comms.send.call_args.args[0]

        assert sent == SetXCom(
            key="key",
            value=expected_value.format(ti_id=ti.id),
            dag_id="test_dag",
            task_id="task",
            run_id="test_run",
            map_index=-1,
            dag_result=True,
        )

    @pytest.mark.parametrize(
        ("region_id", "region_index"),
        [
            pytest.param(None, None, id="no-region"),
            pytest.param(uuid.UUID(int=0), 2, id="top-level-region"),
            pytest.param(uuid.uuid4(), 3, id="loop-region"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_push_passes_the_task_instance_and_its_region_to_store_value(
        self, region_id, region_index, use_async, create_runtime_ti, mock_supervisor_comms
    ):
        ti = create_runtime_ti(task=BaseOperator(task_id="task"), map_index=2)
        ti.region_id, ti.region_index = region_id, region_index
        mock_supervisor_comms.asend = mock.AsyncMock()

        with mock.patch.object(StoreXCom, "store_value", autospec=True, return_value="stored") as store_value:
            if use_async:
                await StoreXCom._apush(ti, "key", 1)
            else:
                StoreXCom._push(ti, "key", 1)

        in_region = region_id not in (None, uuid.UUID(int=0))
        store_value.assert_called_once_with(
            XComCoordinate(
                "test_dag",
                "test_run",
                "task",
                ti.id,
                region_id if in_region else None,
                region_index if in_region else None,
            ),
            "key",
            1,
        )
        sent = (mock_supervisor_comms.asend if use_async else mock_supervisor_comms.send).call_args.args[0]
        assert sent.map_index == 2

    @pytest.mark.parametrize("operation", ["aset", "apush", "aget_one", "aget_all", "aget_by_keys"])
    @pytest.mark.asyncio
    async def test_async_paths_call_the_backend_hooks_off_the_calling_thread(
        self, operation, create_runtime_ti, mock_supervisor_comms
    ):
        threads: list[int] = []

        class RecordingXCom(BaseXCom):
            @classmethod
            def store_value(cls, coordinate, key, value):
                threads.append(threading.get_ident())
                return "stored"

            @classmethod
            def load_value(cls, stored):
                threads.append(threading.get_ident())
                return stored

        ti = create_runtime_ti(task=BaseOperator(task_id="task"))
        coordinates = {"key": "key", "dag_id": "dag", "task_id": "task", "run_id": "run"}
        reply = (
            XComSequenceSliceResult(root=["ref"])
            if operation in ("aget_all", "aget_by_keys")
            else XComResult(key="key", value="ref")
        )
        mock_supervisor_comms.asend.return_value = reply

        match operation:
            case "aset":
                await RecordingXCom.aset(value=1, **coordinates)
            case "apush":
                await RecordingXCom._apush(ti, "key", 1)
            case "aget_one":
                await RecordingXCom.aget_one(**coordinates)
            case "aget_all":
                await RecordingXCom.aget_all(**coordinates)
            case "aget_by_keys":
                await RecordingXCom.aget_by_keys(keys=["key"], dag_id="dag", task_id="task", run_id="run")

        assert threads
        assert threading.get_ident() not in threads

    def test_super_store_value_keeps_the_value_in_the_metadata_database(self):
        coordinate = XComCoordinate("dag", "run", "task")

        assert BaseXCom.store_value(coordinate, "key", {"a": 1}) == {"a": 1}

    @pytest.mark.parametrize(
        ("backend", "expected_value"),
        [
            pytest.param(StoreXCom, "store://None/key", id="store_value"),
            pytest.param(CompatXCom, "store://None/key", id="store-and-serialize-in-one-class"),
            pytest.param(LegacyXCom, "legacy://dag/run/task/3/key", id="serialize_value"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_set_by_coordinates_goes_through_the_backend_without_a_task_instance_id(
        self, backend, expected_value, use_async, mock_supervisor_comms
    ):
        mock_supervisor_comms.asend = mock.AsyncMock()
        coordinates = dict(key="key", value=1, dag_id="dag", task_id="task", run_id="run", map_index=3)

        if use_async:
            await backend.aset(**coordinates)
            sent = mock_supervisor_comms.asend.call_args.args[0]
        else:
            backend.set(**coordinates)
            sent = mock_supervisor_comms.send.call_args.args[0]

        assert sent == SetXCom(
            key="key", value=expected_value, dag_id="dag", task_id="task", run_id="run", map_index=3
        )

    @pytest.mark.parametrize(
        ("owner", "overrides", "expected_id"),
        [
            pytest.param("task", {}, "{ti_id}", id="running-task-own-coordinates"),
            pytest.param("task", {"task_id": "other"}, "None", id="running-task-another-task"),
            pytest.param("task", {"map_index": 2}, "None", id="running-task-another-map-index"),
            pytest.param("task", {"dag_id": "other_dag"}, "None", id="running-task-another-dag"),
            pytest.param("task", {"run_id": "other_run"}, "None", id="running-task-another-run"),
            pytest.param("trigger", {}, "{ti_id}", id="trigger-own-coordinates"),
            pytest.param("trigger", {"task_id": "other"}, "None", id="trigger-another-task"),
            pytest.param(None, {}, "None", id="no-owner"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_set_passes_the_task_instance_id_only_for_the_writers_own_coordinates(
        self, owner, overrides, expected_id, use_async, create_runtime_ti, mock_supervisor_comms
    ):
        ti = create_runtime_ti(task=BaseOperator(task_id="task"))
        mock_supervisor_comms.asend = mock.AsyncMock()
        context = [{"ti": ti}] if owner == "task" else []
        coordinates: dict[str, Any] = {
            "dag_id": "test_dag",
            "run_id": "test_run",
            "task_id": "task",
            "map_index": -1,
            **overrides,
        }
        token = _current_trigger_ti.set(ti if owner == "trigger" else None)
        try:
            with mock.patch("airflow.sdk.definitions._internal.contextmanager._CURRENT_CONTEXT", context):
                if use_async:
                    await StoreXCom.aset(key="key", value=1, **coordinates)
                    sent = mock_supervisor_comms.asend.call_args.args[0]
                else:
                    StoreXCom.set(key="key", value=1, **coordinates)
                    sent = mock_supervisor_comms.send.call_args.args[0]
        finally:
            _current_trigger_ti.reset(token)

        assert sent.value == f"store://{expected_id.format(ti_id=ti.id)}/key"

    @pytest.mark.parametrize(
        ("backend", "prefix"),
        [
            pytest.param(StoreXCom, "loaded", id="load_value"),
            pytest.param(SubclassOverridingOldHooks, "deserialized", id="deserialize-overridden-below-load"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_get_one_loads_the_stored_value(self, backend, prefix, use_async, mock_supervisor_comms):
        response = XComResult(key="key", value="ref")
        coordinates = dict(key="key", dag_id="dag", task_id="task", run_id="run")

        if use_async:
            mock_supervisor_comms.asend = mock.AsyncMock(return_value=response)
            result = await backend.aget_one(**coordinates)
        else:
            mock_supervisor_comms.send.return_value = response
            result = backend.get_one(**coordinates)

        assert result == f"{prefix} ref"

    @pytest.mark.parametrize(
        ("backend", "prefix"),
        [
            pytest.param(StoreXCom, "loaded", id="load_value"),
            pytest.param(SubclassOverridingOldHooks, "deserialized", id="deserialize-overridden-below-load"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_get_all_loads_each_stored_value(self, backend, prefix, use_async, mock_supervisor_comms):
        response = XComSequenceSliceResult(root=["a", "b"])
        coordinates = dict(key="key", dag_id="dag", task_id="task", run_id="run")

        if use_async:
            mock_supervisor_comms.asend = mock.AsyncMock(return_value=response)
            result = await backend.aget_all(**coordinates)
        else:
            mock_supervisor_comms.send.return_value = response
            result = backend.get_all(**coordinates)

        assert result == [f"{prefix} a", f"{prefix} b"]

    @pytest.mark.parametrize(
        ("backend", "prefix"),
        [
            pytest.param(StoreXCom, "loaded", id="load_value"),
            pytest.param(SubclassOverridingOldHooks, "deserialized", id="deserialize-overridden-below-load"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_get_by_keys_loads_each_stored_value(
        self, backend, prefix, use_async, mock_supervisor_comms
    ):
        reply = XComSequenceSliceResult(root=["a", "b"])
        coordinates = {"keys": ["k0", "k1"], "dag_id": "dag", "task_id": "task", "run_id": "run"}

        if use_async:
            mock_supervisor_comms.asend.return_value = reply
            result = await backend.aget_by_keys(**coordinates)
        else:
            mock_supervisor_comms.send.return_value = reply
            result = backend.get_by_keys(**coordinates)

        assert result == [f"{prefix} a", f"{prefix} b"]

    @pytest.mark.parametrize(
        ("backend", "prefix"),
        [
            pytest.param(StoreXCom, "loaded", id="load_value"),
            pytest.param(LegacyXCom, "deserialized", id="deserialize_value"),
        ],
    )
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_reading_an_iterated_result_loads_each_value_through_the_configured_backend(
        self, backend, prefix, use_async, mock_supervisor_comms
    ):
        """A backend customises these reads with load_value: they are batched, so get_one is not called."""
        reply = XComSequenceSliceResult(root=["a", "b"])
        iterable = XComIterable(task_id="task", dag_id="dag", run_id="run", length=2)

        with (
            mock.patch("airflow.sdk.execution_time.xcom.XCom", backend),
            mock.patch.object(backend, "get_one", autospec=True) as get_one,
            mock.patch.object(backend, "aget_one", autospec=True) as aget_one,
        ):
            if use_async:
                mock_supervisor_comms.asend.return_value = reply
                reads = [[value async for value in iterable]]
            else:
                mock_supervisor_comms.send.return_value = reply
                reads = [list(iterable), iterable[:]]

        assert all(read == [f"{prefix} a", f"{prefix} b"] for read in reads)
        get_one.assert_not_called()
        aget_one.assert_not_called()

    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.asyncio
    async def test_get_by_keys_sends_the_producers_region_and_pass(self, use_async, mock_supervisor_comms):
        region_id = uuid.UUID(int=3)
        reply = XComSequenceSliceResult(root=["a"])
        coordinates = {"keys": ["k0"], "dag_id": "dag", "task_id": "task", "run_id": "run"}

        if use_async:
            mock_supervisor_comms.asend.return_value = reply
            await XCom.aget_by_keys(**coordinates, _region_id=region_id, _region_index=1)
            (request,) = mock_supervisor_comms.asend.await_args.args
        else:
            mock_supervisor_comms.send.return_value = reply
            XCom.get_by_keys(**coordinates, _region_id=region_id, _region_index=1)
            (request,) = mock_supervisor_comms.send.call_args.args

        assert request == GetXComByKeys(
            keys=["k0"],
            dag_id="dag",
            task_id="task",
            run_id="run",
            map_index=-1,
            region_id=region_id,
            region_index=1,
        )

    @pytest.mark.asyncio
    async def test_aget_by_keys_refuses_an_answer_that_is_not_a_list_of_values(self, mock_supervisor_comms):
        mock_supervisor_comms.asend.return_value = XComResult(key="k0", value="a")

        with pytest.raises(TypeError, match="Expected XComSequenceSliceResult"):
            await XCom.aget_by_keys(keys=["k0"], dag_id="dag", task_id="task", run_id="run")


class TestXComCoordinate:
    def test_build_path_for_a_task_instance_reuses_its_path_for_a_key(self):
        ti_id = uuid.uuid4()
        coordinate = XComCoordinate("dag", "run", "task", ti_id)

        path = coordinate.build_path("s3://bucket/xcom", "key", suffix=".gz")

        assert path == f"s3://bucket/xcom/dag/run/task/ti-{ti_id}/key.gz"
        assert coordinate.build_path("s3://bucket/xcom/", "key", suffix=".gz") == path

    def test_build_path_without_a_task_instance_is_unique_per_write(self):
        coordinate = XComCoordinate("dag", "run", "task")

        first = coordinate.build_path("p", "key")
        second = coordinate.build_path("p", "key")

        head, instance, name = first.rsplit("/", 2)
        assert (head, name) == ("p/dag/run/task", "key")
        assert uuid.UUID(instance.removeprefix("write-"))
        assert first != second

    @pytest.mark.parametrize(
        ("key", "expected"),
        [
            pytest.param("a/key", "a%2Fkey", id="quoted"),
            pytest.param(".", "%2E", id="dot"),
            pytest.param("..", "%2E%2E", id="dots"),
            pytest.param("k" * 300, hashlib.sha256(b"k" * 300).hexdigest(), id="too-long-to-quote"),
            pytest.param("/" * 100, hashlib.sha256(b"/" * 100).hexdigest(), id="quoting-makes-it-too-long"),
            pytest.param("a" * 200, "a" * 200, id="at-the-limit"),
            pytest.param("a" * 201, hashlib.sha256(b"a" * 201).hexdigest(), id="just-over-the-limit"),
        ],
    )
    def test_build_path_names_the_key_safely(self, key, expected):
        path = XComCoordinate("dag", "run", "task", uuid.uuid4()).build_path("p", key)

        assert path.rsplit("/", 1)[1] == expected

    @pytest.mark.parametrize("dag_id", ["d" * 100, "é" * 100])
    def test_build_path_shortens_the_readable_parts_only_when_it_must(self, dag_id):
        ti_id = uuid.uuid4()
        coordinate = XComCoordinate(dag_id, "r" * 100, "t" * 100, ti_id)
        whole = coordinate.build_path("prefix", "key")

        shortened = coordinate.build_path("prefix", "key", max_length=len(whole.encode()) - 20)

        assert len(shortened.encode()) <= len(whole.encode()) - 20
        assert shortened.startswith("prefix/")
        assert shortened.endswith(f"/ti-{ti_id}/key")
        assert coordinate.build_path("prefix", "key", max_length=len(whole.encode())) == whole

    def test_build_path_shortens_the_longest_part_first(self):
        ti_id = uuid.uuid4()
        coordinate = XComCoordinate("d" * 10, "r" * 100, "t" * 10, ti_id)
        whole = coordinate.build_path("p", "key")

        shortened = coordinate.build_path("p", "key", max_length=len(whole) - 20)

        assert shortened == f"p/{'d' * 10}/{'r' * 80}/{'t' * 10}/ti-{ti_id}/key"

    def test_build_path_raises_when_the_fixed_parts_do_not_fit(self):
        coordinate = XComCoordinate("dag", "run", "task", uuid.uuid4())

        with pytest.raises(ValueError, match="Cannot fit"):
            coordinate.build_path("p" * 300, "key", max_length=100)

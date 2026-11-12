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
import threading
from collections.abc import Callable
from typing import Any
from unittest import mock

import pytest
import structlog
from task_sdk import model_spec
from task_sdk.definitions.conftest import make_xcom_arg

from airflow.sdk import BaseOperator, TaskInstanceState, task_group
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions._internal.templater import LiteralValue
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.definitions.xcom_arg import LiteralKeysXComArg, PlainXComArg, XComArg, serialize_xcom_arg
from airflow.sdk.exceptions import AirflowSkipException, XComNotFound
from airflow.sdk.execution_time.comms import (
    GetXCom,
    GetXComCount,
    XComCountResponse,
    XComResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.sdk.serde import deserialize, serialize

log = structlog.get_logger(__name__)

RunTI = Callable[[DAG, str, int], TaskInstanceState]


def test_xcom_map(run_ti: RunTI, mock_supervisor_comms):
    results = set()
    with DAG("test") as dag:

        @dag.task
        def push():
            return ["a", "b", "c"]

        @dag.task
        def pull(value):
            results.add(value)

        pull.expand_kwargs(push().map(lambda v: {"value": v * 2}))

    # The function passed to "map" is *NOT* a task.
    assert set(dag.task_dict) == {"push", "pull"}

    # Mock xcom result from push task
    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["a", "b", "c"])

    for map_index in range(3):
        assert run_ti(dag, "pull", map_index) == TaskInstanceState.SUCCESS

    assert results == {"aa", "bb", "cc"}


def test_xcom_map_transform_to_none(run_ti: RunTI, mock_supervisor_comms):
    results = set()

    with DAG("test") as dag:

        @dag.task()
        def push():
            return ["a", "b", "c"]

        @dag.task()
        def pull(value):
            results.add(value)

        def c_to_none(v):
            if v == "c":
                return None
            return v

        pull.expand(value=push().map(c_to_none))

    # Mock xcom result from push task
    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["a", "b", "c"])

    # Run "pull". This should automatically convert "c" to None.
    for map_index in range(3):
        assert run_ti(dag, "pull", map_index) == TaskInstanceState.SUCCESS

    assert results == {"a", "b", None}


def test_xcom_convert_to_kwargs_fails_task(run_ti: RunTI, mock_supervisor_comms, caplog):
    results = set()

    with DAG("test") as dag:

        @dag.task()
        def push():
            return ["a", "b", "c"]

        @dag.task()
        def pull(value):
            results.add(value)

        def c_to_none(v):
            if v == "c":
                return None
            return {"value": v}

        pull.expand_kwargs(push().map(c_to_none))

    # Mock xcom result from push task
    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["a", "b", "c"])

    # The first two "pull" tis should succeed.
    for map_index in range(2):
        assert run_ti(dag, "pull", map_index) == TaskInstanceState.SUCCESS

    # Clear captured logs from the above
    caplog.clear()

    # But the third one fails because the map() result cannot be used as kwargs.
    assert run_ti(dag, "pull", 2) == TaskInstanceState.FAILED

    assert {
        "event": "Task failed with exception",
        "log_level": "error",
        "exception": [
            {
                "exc_notes": [],
                "exc_type": "ValueError",
                "exc_value": "expand_kwargs() expects a list[dict], not list[None]",
                "frames": mock.ANY,
                "is_cause": False,
                "is_group": False,
                "exceptions": [],
                "syntax_error": None,
            }
        ],
    } in caplog


def test_xcom_map_error_fails_task(mock_supervisor_comms, run_ti, caplog):
    with DAG("test") as dag:

        @dag.task()
        def push():
            return ["a", "b", "c"]

        @dag.task()
        def pull(value):
            print(value)

        def does_not_work_with_c(v):
            if v == "c":
                raise RuntimeError("nope")
            return {"value": v * 2}

        pull.expand_kwargs(push().map(does_not_work_with_c))

    # Mock xcom result from push task
    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["a", "b", "c"])
    # The third one (for "c") will fail.
    assert run_ti(dag, "pull", 2) == TaskInstanceState.FAILED

    assert {
        "event": "Task failed with exception",
        "log_level": "error",
        "timestamp": mock.ANY,
        "exception": [
            {
                "exc_notes": [],
                "exc_type": "RuntimeError",
                "exc_value": "nope",
                "frames": mock.ANY,
                "is_cause": False,
                "is_group": False,
                "exceptions": [],
                "syntax_error": None,
            }
        ],
    } in caplog


def test_xcom_map_nest(mock_supervisor_comms, run_ti):
    results = set()

    with DAG("test") as dag:

        @dag.task()
        def push():
            return ["a", "b", "c"]

        @dag.task()
        def pull(value):
            results.add(value)

        converted = push().map(lambda v: v * 2).map(lambda v: {"value": v})
        pull.expand_kwargs(converted)

    # Mock xcom result from push task
    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["a", "b", "c"])

    # Now "pull" should apply the mapping functions in order.
    for map_index in range(3):
        assert run_ti(dag, "pull", map_index) == TaskInstanceState.SUCCESS
    assert results == {"aa", "bb", "cc"}


def test_xcom_map_zip_nest(mock_supervisor_comms, run_ti):
    results = set()

    with DAG("test") as dag:

        @dag.task
        def push_letters():
            return ["a", "b", "c", "d"]

        @dag.task
        def push_numbers():
            return [1, 2, 3, 4]

        @dag.task
        def pull(value):
            results.add(value)

        doubled = push_numbers().map(lambda v: v * 2)
        combined = doubled.zip(push_letters())

        def convert_zipped(zipped):
            letter, number = zipped
            return letter * number

        pull.expand(value=combined.map(convert_zipped))

    def xcom_get(msg):
        if not isinstance(msg, GetXCom):
            return mock.DEFAULT
        if msg.task_id == "push_letters":
            value = push_letters.function()
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=value)
        if msg.task_id == "push_numbers":
            value = push_numbers.function()
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=value)
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = xcom_get

    # Run "pull".
    for map_index in range(4):
        assert run_ti(dag, "pull", map_index) == TaskInstanceState.SUCCESS

    assert results == {"aa", "bbbb", "cccccc", "dddddddd"}


def test_xcom_map_raise_to_skip(run_ti, mock_supervisor_comms):
    result = []

    with DAG("test") as dag:

        @dag.task()
        def push():
            return ["a", "b", "c"]

        @dag.task()
        def forward(value):
            result.append(value)

        def skip_c(v):
            if v == "c":
                raise AirflowSkipException()
            return {"value": v}

        forward.expand_kwargs(push().map(skip_c))

    # Mock xcom result from push task
    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["a", "b", "c"])

    # Run "forward". This should automatically skip "c".
    states = [run_ti(dag, "forward", map_index) for map_index in range(3)]

    assert states == [TaskInstanceState.SUCCESS, TaskInstanceState.SUCCESS, TaskInstanceState.SKIPPED]

    assert result == ["a", "b"]


def test_xcom_map_dict(run_ti, mock_supervisor_comms):
    result = set()
    with DAG("test") as dag:

        @dag.task
        def push():
            return {"a": 1, "b": 2}

        @dag.task
        def pull(value):
            result.add(value)

        pull.expand(value=push().map(lambda kv: f"{kv[0]}={kv[1]}"))

    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value={"a": 1, "b": 2})

    for map_index in range(2):
        assert run_ti(dag, "pull", map_index) == TaskInstanceState.SUCCESS

    assert result == {"a=1", "b=2"}


def test_xcom_concat(run_ti, mock_supervisor_comms):
    from airflow.sdk.definitions.xcom_arg import _ConcatResult

    agg_results = set()
    all_results = None

    with DAG("test") as dag:

        @dag.task
        def push_letters():
            return ["a", "b", "c"]

        @dag.task
        def push_numbers():
            return [1, 2]

        @dag.task
        def pull_one(value):
            agg_results.add(value)

        @dag.task
        def pull_all(value):
            assert isinstance(value, _ConcatResult)
            assert value[0] == "a"
            assert value[1] == "b"
            assert value[2] == "c"
            assert value[3] == 1
            assert value[4] == 2
            with pytest.raises(IndexError):
                value[5]
            assert value[-5] == "a"
            assert value[-4] == "b"
            assert value[-3] == "c"
            assert value[-2] == 1
            assert value[-1] == 2
            with pytest.raises(IndexError):
                value[-6]
            nonlocal all_results
            all_results = list(value)

        pushed_values = push_letters().concat(push_numbers())

        pull_one.expand(value=pushed_values)
        pull_all(pushed_values)

    def xcom_get(msg):
        if not isinstance(msg, GetXCom):
            return mock.DEFAULT
        if msg.task_id == "push_letters":
            value = push_letters.function()
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=value)
        if msg.task_id == "push_numbers":
            value = push_numbers.function()
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=value)
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = xcom_get

    # Run "pull_one" and "pull_all".
    assert run_ti(dag, "pull_all", -1) == TaskInstanceState.SUCCESS
    assert all_results == ["a", "b", "c", 1, 2]

    states = [run_ti(dag, "pull_one", map_index) for map_index in range(5)]
    assert states == [TaskInstanceState.SUCCESS] * 5
    assert agg_results == {"a", "b", "c", 1, 2}


def test_xcom_concat_expand_with_other_argument(run_ti, mock_supervisor_comms):
    results = set()

    with DAG("test") as dag:

        @dag.task
        def push_letters():
            return ["a", "b", "c"]

        @dag.task
        def push_numbers():
            return [1, 2]

        @dag.task
        def pull(x, y):
            results.add((x, y))

        # The concat argument is declared last, so it is the first to divide map_index.
        pull.expand(x=[10, 20], y=push_letters().concat(push_numbers()))

    def xcom_get(msg):
        if not isinstance(msg, GetXCom):
            return mock.DEFAULT
        if msg.task_id == "push_letters":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=push_letters.function())
        if msg.task_id == "push_numbers":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=push_numbers.function())
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = xcom_get

    states = [run_ti(dag, "pull", map_index) for map_index in range(10)]
    assert states == [TaskInstanceState.SUCCESS] * 10
    assert results == {(x, y) for x in (10, 20) for y in ("a", "b", "c", 1, 2)}


def _axcom_pull(**kwargs: Any) -> mock.AsyncMock:
    """An instance's ``axcom_pull``: autospecced from the class method, its signature would expect ``self``."""
    pull = mock.create_autospec(RuntimeTaskInstance, instance=True).axcom_pull
    pull.configure_mock(**kwargs)
    return pull


def test_xcom_zip_dict(run_ti, mock_supervisor_comms):
    from airflow.sdk.definitions.xcom_arg import _ZipResult

    all_results = None

    with DAG("test") as dag:

        @dag.task
        def push_dict():
            return {"a": 1, "b": 2}

        @dag.task
        def pull_all(value):
            assert isinstance(value, _ZipResult)
            nonlocal all_results
            all_results = list(value)

        pull_all(push_dict().zip())

    mock_supervisor_comms.send.return_value = XComResult(key=BaseXCom.XCOM_RETURN_KEY, value={"a": 1, "b": 2})

    assert run_ti(dag, "pull_all", -1) == TaskInstanceState.SUCCESS
    # dict upstreams follow the same (key, value) convention as map()
    assert all_results == [(("a", 1),), (("b", 2),)]


def test_xcom_zip_dict_with_fillvalue(run_ti, mock_supervisor_comms):
    from airflow.sdk.definitions.xcom_arg import _ZipResult

    all_results = None

    with DAG("test") as dag:

        @dag.task
        def push_dict():
            return {"a": 1}

        @dag.task
        def push_letters():
            return ["x", "y", "z"]

        @dag.task
        def pull_all(value):
            assert isinstance(value, _ZipResult)
            nonlocal all_results
            all_results = list(value)

        pull_all(push_dict().zip(push_letters(), fillvalue="-"))

    def xcom_get(msg):
        if not isinstance(msg, GetXCom):
            return mock.DEFAULT
        if msg.task_id == "push_dict":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value={"a": 1})
        if msg.task_id == "push_letters":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["x", "y", "z"])
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = xcom_get

    assert run_ti(dag, "pull_all", -1) == TaskInstanceState.SUCCESS
    assert all_results == [(("a", 1), "x"), ("-", "y"), ("-", "z")]


def test_xcom_concat_dict(run_ti, mock_supervisor_comms):
    from airflow.sdk.definitions.xcom_arg import _ConcatResult

    all_results = None

    with DAG("test") as dag:

        @dag.task
        def push_dict():
            return {"a": 1, "b": 2}

        @dag.task
        def push_letters():
            return ["x", "y"]

        @dag.task
        def pull_all(value):
            assert isinstance(value, _ConcatResult)
            assert value[0] == ("a", 1)
            assert value[1] == ("b", 2)
            assert value[2] == "x"
            assert value[3] == "y"
            with pytest.raises(IndexError):
                value[4]
            assert value[-1] == "y"
            assert value[-4] == ("a", 1)
            nonlocal all_results
            all_results = list(value)

        pull_all(push_dict().concat(push_letters()))

    def xcom_get(msg):
        if not isinstance(msg, GetXCom):
            return mock.DEFAULT
        if msg.task_id == "push_dict":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value={"a": 1, "b": 2})
        if msg.task_id == "push_letters":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["x", "y"])
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = xcom_get

    assert run_ti(dag, "pull_all", -1) == TaskInstanceState.SUCCESS
    # dict upstreams follow the same (key, value) convention as map()
    assert all_results == [("a", 1), ("b", 2), "x", "y"]


def test_xcom_concat_dict_after_sequence(run_ti, mock_supervisor_comms):
    from airflow.sdk.definitions.xcom_arg import _ConcatResult

    all_results = None

    with DAG("test") as dag:

        @dag.task
        def push_letters():
            return ["x", "y"]

        @dag.task
        def push_dict():
            return {"a": 1, "b": 2}

        @dag.task
        def pull_all(value):
            assert isinstance(value, _ConcatResult)
            assert value[0] == "x"
            assert value[1] == "y"
            assert value[2] == ("a", 1)
            assert value[3] == ("b", 2)
            assert value[-1] == ("b", 2)
            assert value[-3] == "y"
            nonlocal all_results
            all_results = list(value)

        pull_all(push_letters().concat(push_dict()))

    def xcom_get(msg):
        if not isinstance(msg, GetXCom):
            return mock.DEFAULT
        if msg.task_id == "push_letters":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value=["x", "y"])
        if msg.task_id == "push_dict":
            return XComResult(key=BaseXCom.XCOM_RETURN_KEY, value={"a": 1, "b": 2})
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = xcom_get

    assert run_ti(dag, "pull_all", -1) == TaskInstanceState.SUCCESS
    assert all_results == ["x", "y", ("a", 1), ("b", 2)]


class TestPlainXComArgResolveMappedGroup:
    """Resolving a task inside a mapped task group from a task outside that group.

    Regression tests for #69036 and #48005: the combined return value of a
    mapped task group must always serialize to a list (one element per
    expansion), even when the group expanded only once or every expansion
    returned ``None``. Previously this case was routed through ``xcom_pull``
    pulling all map indexes, which collapsed a single value to a bare scalar
    and an empty set of values to ``None``. ``resolve`` stays lazy and serde
    materialises the sequence only when the value is actually returned.
    """

    @staticmethod
    def _make_ti(*, computed):
        # A spec by name: one from the unbound methods would make assert_awaited_with bind ``self``.
        ti = mock.MagicMock(spec=model_spec(RuntimeTaskInstance))
        ti._cached_template_context = {"expanded_ti_count": 1}
        ti.run_id = "run-1"
        ti.get_relevant_upstream_map_indexes.return_value = computed
        return ti

    @staticmethod
    def _make_arg():
        operator = mock.MagicMock()
        operator.is_mapped = False
        operator.task_id = "do_something"
        operator.dag_id = "test_dag"
        operator.get_closest_mapped_task_group.return_value = mock.MagicMock()
        return PlainXComArg(operator=operator, key="test")

    @pytest.mark.parametrize(
        ("root", "expected"),
        [
            pytest.param(["14"], ["14"], id="single-expansion-stays-a-list"),
            pytest.param([], [], id="all-none-expansions-give-empty-list"),
            pytest.param(["a", "b"], ["a", "b"], id="multiple-expansions"),
        ],
    )
    def test_resolve_stays_lazy_and_serializes_as_list(self, root, expected, mock_supervisor_comms):
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=root)

        arg = self._make_arg()
        ti = self._make_ti(computed=None)

        resolved = arg.resolve({"ti": ti})

        assert isinstance(resolved, LazyXComSequence)
        ti.xcom_pull.assert_not_called()
        # The lazy sequence materializes to a plain list only when actually serialized.
        assert deserialize(serialize(resolved)) == expected

    def test_resolve_uses_xcom_pull_for_specific_index(self):
        arg = self._make_arg()
        ti = self._make_ti(computed=0)
        ti.xcom_pull.return_value = "value-0"

        resolved = arg.resolve({"ti": ti})

        assert resolved == "value-0"
        ti.xcom_pull.assert_called_once()
        assert ti.xcom_pull.call_args.kwargs["map_indexes"] == 0

    @pytest.mark.asyncio
    async def test_aresolve_stays_lazy_without_pulling(self):
        arg = self._make_arg()
        ti = self._make_ti(computed=None)
        ti.axcom_pull = _axcom_pull()

        resolved = await arg.aresolve({"ti": ti})

        assert isinstance(resolved, LazyXComSequence)
        ti.axcom_pull.assert_not_awaited()
        ti.xcom_pull.assert_not_called()

    @pytest.mark.asyncio
    async def test_aresolve_uses_axcom_pull_for_specific_index(self):
        arg = self._make_arg()
        ti = self._make_ti(computed=0)
        ti.axcom_pull = _axcom_pull(return_value="value-0")

        resolved = await arg.aresolve({"ti": ti})

        assert resolved == "value-0"
        ti.axcom_pull.assert_awaited_once_with(
            task_ids="do_something", key="test", default=NOTSET, map_indexes=0
        )
        ti.xcom_pull.assert_not_called()

    @pytest.mark.asyncio
    async def test_aresolve_computes_map_indexes_off_the_loop_thread(self):
        """
        Counting upstream task instances is a blocking supervisor call; on the loop thread it would
        deadlock with the ``asend`` calls of the iterated tasks in flight, so it must run in a worker.
        """
        arg = self._make_arg()
        ti = self._make_ti(computed=0)
        ti.axcom_pull = _axcom_pull(return_value="value-0")
        threads: list[threading.Thread] = []

        def compute(**kwargs):
            threads.append(threading.current_thread())
            return 0

        ti.get_relevant_upstream_map_indexes.side_effect = compute

        await arg.aresolve({"ti": ti})

        assert threads
        assert threads[0] is not threading.current_thread()


class TestPlainXComArgAresolve:
    """``aresolve`` on an unmapped upstream pulls through ``ti.axcom_pull`` and never ``ti.xcom_pull``."""

    @staticmethod
    def _make_arg(key: str = BaseXCom.XCOM_RETURN_KEY, multiple_outputs: bool = False):
        operator = mock.MagicMock(spec=BaseOperator)
        operator.is_mapped = False
        operator.task_id = "do_something"
        operator.dag_id = "test_dag"
        operator.multiple_outputs = multiple_outputs
        operator.get_closest_mapped_task_group.return_value = None
        return PlainXComArg(operator=operator, key=key)

    @staticmethod
    def _make_ti(pulled):
        ti = mock.MagicMock(spec=model_spec(RuntimeTaskInstance))
        ti.dag_id = "test_dag"
        ti.xcom_pull.return_value = pulled
        ti.axcom_pull = _axcom_pull(return_value=pulled)
        return ti

    @pytest.mark.asyncio
    async def test_aresolve_pulls_unmapped_instance(self):
        arg = self._make_arg()
        ti = self._make_ti(pulled=[1, 2, 3])

        assert await arg.aresolve({"ti": ti}) == [1, 2, 3]

        ti.axcom_pull.assert_awaited_once_with(
            task_ids="do_something", key=BaseXCom.XCOM_RETURN_KEY, default=NOTSET, map_indexes=-1
        )
        ti.xcom_pull.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("key", "multiple_outputs"),
        [
            pytest.param(BaseXCom.XCOM_RETURN_KEY, False, id="return-value"),
            pytest.param("other", True, id="multiple-outputs"),
        ],
    )
    async def test_aresolve_missing_xcom_gives_none_like_resolve(self, key, multiple_outputs):
        arg = self._make_arg(key=key, multiple_outputs=multiple_outputs)
        ti = self._make_ti(pulled=NOTSET)

        assert await arg.aresolve({"ti": ti}) is None
        assert arg.resolve({"ti": ti}) is None

    @pytest.mark.asyncio
    async def test_aresolve_missing_custom_key_raises_like_resolve(self):
        arg = self._make_arg(key="other")
        ti = self._make_ti(pulled=NOTSET)

        with pytest.raises(XComNotFound):
            await arg.aresolve({"ti": ti})
        with pytest.raises(XComNotFound):
            arg.resolve({"ti": ti})


def _fail_sync_resolve(*args, **kwargs):
    pytest.fail("synchronous resolve() must not be used on the async path")


class AsyncOnlyValues:
    """A resolved value that can only be iterated asynchronously, like an XComIterable on the loop."""

    def __init__(self, values):
        self.values = values

    async def __aiter__(self):
        for value in self.values:
            yield value


class CustomXComArg(XComArg):
    """A third-party subclass that only implements the two required methods."""

    def __init__(self, values):
        self.values = values
        self.threads: list[threading.Thread] = []

    def iter_references(self):
        yield from ()

    def resolve(self, context):
        self.threads.append(threading.current_thread())
        return self.values


class TestXComArgSubclassDefaults:
    """A subclass implementing only ``iter_references`` and ``resolve`` works on the iterated path."""

    @pytest.mark.asyncio
    async def test_aresolve_defaults_to_resolve_off_the_loop_thread(self):
        arg = CustomXComArg([1, 2, 3])

        assert await arg.aresolve({}) == [1, 2, 3]
        assert arg.threads
        assert all(thread is not threading.current_thread() for thread in arg.threads)


class TestXComArg:
    @pytest.mark.asyncio
    async def test_map_xcomarg_aresolve(self):
        base = make_xcom_arg([1, 2, 3])
        base.resolve = _fail_sync_resolve
        mapped = base.map(lambda x: x * 10)
        assert list(await mapped.aresolve({})) == [10, 20, 30]

    @pytest.mark.asyncio
    async def test_zip_xcomarg_aresolve(self):
        a = make_xcom_arg([1, 2])
        b = make_xcom_arg([10, 20])
        a.resolve = b.resolve = _fail_sync_resolve
        zipped = a.zip(b)
        assert list(await zipped.aresolve({})) == [(1, 10), (2, 20)]

    @pytest.mark.asyncio
    async def test_concat_xcomarg_aresolve(self):
        a = make_xcom_arg([1, 2])
        b = make_xcom_arg([10, 20])
        a.resolve = b.resolve = _fail_sync_resolve
        concatenated = a.concat(b)
        assert list(await concatenated.aresolve({})) == [1, 2, 10, 20]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "build", [lambda a: a.map(lambda x: x), lambda a: a.zip(a), lambda a: a.concat(a)]
    )
    async def test_composite_xcomarg_aresolve_rejects_non_sequence_like_resolve(self, build):
        base = make_xcom_arg(42)
        composite = build(base)
        with pytest.raises(ValueError, match="expects sequence or dict"):
            await composite.aresolve({})
        with pytest.raises(ValueError, match="expects sequence or dict"):
            composite.resolve({})

    def test_base_aresolve_falls_back_to_resolve(self):
        """The base default is resolve() in a worker thread; PlainXComArg's axcom_pull override is an optimisation."""
        assert asyncio.run(super(PlainXComArg, make_xcom_arg([1, 2])).aresolve({})) == [1, 2]


class TestPlainXComArgResolveUnmapped:
    """An unmapped upstream is pulled at map index -1, sparing the server a lookup of how it is defined."""

    def test_resolve_outside_a_mapped_task_group_pulls_minus_one(self):
        operator = mock.MagicMock()
        operator.is_mapped = False
        operator.task_id = "upstream"
        operator.dag_id = "test_dag"
        operator.get_closest_mapped_task_group.return_value = None
        ti = mock.MagicMock()
        ti.xcom_pull.return_value = "value"

        assert PlainXComArg(operator=operator, key="test").resolve({"ti": ti}) == "value"
        assert ti.xcom_pull.call_args.kwargs["map_indexes"] == -1


class TestPlainXComArgResolveLoopTask:
    @pytest.fixture
    def dag(self):
        @task_group
        def body():
            BaseOperator(task_id="first") >> BaseOperator(task_id="second")

        with DAG("loop_dag", schedule=None) as dag:
            create_loop(body, max_iterations=3) >> BaseOperator(task_id="after")
        return dag

    def test_resolve_from_outside_the_loop_returns_a_sequence_of_every_iteration(
        self, dag, create_runtime_ti, mock_supervisor_comms
    ):
        ti = create_runtime_ti(task=dag.get_task("after"))
        mock_supervisor_comms.send.return_value = XComCountResponse(len=3)

        resolved = PlainXComArg(dag.get_task("body.first")).resolve({"ti": ti})

        assert isinstance(resolved, LazyXComSequence)
        mock_supervisor_comms.send.assert_not_called()
        assert len(resolved) == 3
        sent = mock_supervisor_comms.send.call_args.args[0]
        assert sent == GetXComCount(
            key="return_value", dag_id=ti.dag_id, run_id=ti.run_id, task_id="body.first"
        )
        assert set(sent.model_dump()) == {"type", "previous_iteration", "key", "dag_id", "run_id", "task_id"}

    def test_resolve_from_inside_the_loop_pulls_the_value_of_the_same_iteration(
        self, dag, create_runtime_ti, mock_supervisor_comms
    ):
        ti = create_runtime_ti(task=dag.get_task("body.second"))
        mock_supervisor_comms.send.return_value = XComResult(key="return_value", value="value")

        resolved = PlainXComArg(dag.get_task("body.first")).resolve({"ti": ti})

        assert resolved == "value"
        assert isinstance(mock_supervisor_comms.send.call_args.args[0], GetXCom)


class TestLiteralKeysXComArg:
    @staticmethod
    def _make():
        with DAG("test"):
            source = BaseOperator(task_id="source")
        return LiteralKeysXComArg(source, litkeys={"a"}), PlainXComArg(source)

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param({"a": "{{ ds }}", "b": 1}, {"a": LiteralValue("{{ ds }}"), "b": 1}, id="mapping"),
            pytest.param("not a row", "not a row", id="string"),
            pytest.param(3, 3, id="scalar"),
        ],
    )
    def test_resolve_one(self, value, expected):
        arg, _ = self._make()
        with mock.patch.object(PlainXComArg, "resolve", autospec=True, return_value=value):
            assert arg.resolve({}) == expected

    def test_resolve_sequence_lazily(self):
        arg, _ = self._make()
        rows = [{"a": "x"}, ("not", "a", "row")]
        with mock.patch.object(PlainXComArg, "resolve", autospec=True, return_value=rows):
            resolved = arg.resolve({})
        assert len(resolved) == 2
        assert resolved[0] == {"a": LiteralValue("x")}
        assert resolved[1] == ("not", "a", "row")

    @pytest.mark.asyncio
    async def test_aresolve_wraps_as_resolve_does(self):
        """``.iterate()`` resolves through ``aresolve``, which keeps the same values literal."""
        arg, _ = self._make()
        rows = [{"a": "x", "b": "y"}, ("not", "a", "row")]
        with mock.patch.object(PlainXComArg, "aresolve", autospec=True, return_value=rows):
            resolved = await arg.aresolve({})
        assert list(resolved) == [{"a": LiteralValue("x"), "b": "y"}, ("not", "a", "row")]
        with mock.patch.object(PlainXComArg, "aresolve", autospec=True, return_value={"a": "{{ ds }}"}):
            assert await arg.aresolve({}) == {"a": LiteralValue("{{ ds }}")}

    def test_repr(self):
        arg, plain = self._make()
        assert repr(arg) == f"{repr(plain)[:-1]}, litkeys=['a'])"

    def test_serializes_as_plain_reference(self):
        arg, plain = self._make()
        assert serialize_xcom_arg(arg) == serialize_xcom_arg(plain)
        assert list(arg.iter_references()) == list(plain.iter_references())

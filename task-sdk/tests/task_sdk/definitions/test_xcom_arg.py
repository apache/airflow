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
from collections.abc import Callable, Mapping
from typing import Any
from unittest import mock

import attrs
import pytest
import structlog
from task_sdk import model_spec
from task_sdk.definitions.conftest import make_xcom_arg

from airflow.sdk import BaseOperator, TaskInstanceState, task_group
from airflow.sdk.bases.xcom import BaseXCom, FlattenedChunks, XComIterable
from airflow.sdk.definitions._internal.expandinput import Source
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions._internal.templater import LiteralValue
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.definitions.xcom_arg import (
    FlattenXComArg,
    LiteralKeysXComArg,
    PlainXComArg,
    XComArg,
    serialize_xcom_arg,
)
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
from airflow.sdk.execution_time.xcom import XCom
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


@attrs.define
class _Resolved(XComArg):
    """An XComArg that resolves to a value held in memory."""

    value: Any

    def resolve(self, context: Mapping[str, Any]) -> Any:
        return self.value


def _flattened(value: Any, depth: int = 1) -> Any:
    return _Resolved(value).flatten(depth=depth).resolve({})


class _ChunkSource:
    """The chunks of a spread task as a lazy XCom sequence hands them out: built on read, counted."""

    def __init__(self, *chunks: list) -> None:
        self._chunks = chunks
        self.reads = 0

    def __iter__(self):
        for chunk in self._chunks:
            self.reads += 1
            yield list(chunk)


def _iterated(results_per_map_index: dict[int | None, list]) -> tuple[dict, Callable]:
    """
    Build the XComIterable of each task instance of an iterated task, and the read that serves them.

    A task instance pushes one result per index (``return_value_<index>``) and tallies their items
    as it pushes; ``None`` is the map index of a task that was not spread.
    """

    def get_one(*, key: str, map_index: int | None, **kwargs: Any) -> Any:
        return results_per_map_index[map_index][int(key.rsplit("_", 1)[-1])]

    iterables = {
        map_index: XComIterable(
            task_id="task",
            dag_id="dag",
            run_id="run",
            map_index=map_index,
            length=len(results),
            flattened_length=sum(len(result) for result in results),
        )
        for map_index, results in results_per_map_index.items()
    }
    return iterables, get_one


class TestFlattenXComArg:
    # The same pages of rows from a task that was not spread and from one spread over two.
    PAGES = [[["a", 1], ["b", 2]], [["c", 3]]]
    ROWS = [["a", 1], ["b", 2], ["c", 3]]
    CELLS = ["a", 1, "b", 2, "c", 3]

    @pytest.fixture(params=["not spread", "spread"])
    def pages_of_rows(self, request):
        """Yield the value ``PAGES`` resolves to and its XCom reads, for both ways of producing it."""
        spread = (
            {None: self.PAGES} if request.param == "not spread" else {0: self.PAGES[:1], 1: self.PAGES[1:]}
        )
        iterables, get_one = _iterated(spread)
        value = iterables[None] if request.param == "not spread" else list(iterables.values())
        with mock.patch.object(XCom, "get_one", autospec=True, side_effect=get_one) as mock_get_one:
            yield value, mock_get_one

    def test_flatten_on_a_task_output_is_a_flatten_xcom_arg(self):
        with DAG("test"):
            pages = BaseOperator(task_id="pages").output

        assert pages.flatten() == FlattenXComArg(pages)
        assert repr(pages.flatten().flatten()) == f"{pages!r}.flatten().flatten()"
        assert list(pages.flatten().iter_references()) == list(pages.iter_references())

    def test_flatten_is_refused_on_a_non_return_xcom(self):
        with DAG("test"):
            pages = BaseOperator(task_id="pages").output

        with pytest.raises(ValueError, match="cannot flatten non-return XCom"):
            pages["other"].flatten()

    def test_depth_is_shorthand_for_chained_calls(self):
        arg = _Resolved(None)

        assert arg.flatten(depth=1) == FlattenXComArg(arg)
        assert arg.flatten(depth=3) == arg.flatten().flatten().flatten()

    @pytest.mark.parametrize("depth", [0, -1])
    def test_a_depth_below_one_is_refused(self, depth):
        with pytest.raises(ValueError, match="depth must be at least 1"):
            _Resolved(None).flatten(depth=depth)

    def test_serialization_nests_one_flatten_per_level(self):
        with DAG("test"):
            pages = BaseOperator(task_id="pages").output

        plain = serialize_xcom_arg(pages)
        assert serialize_xcom_arg(pages.flatten(depth=2)) == {
            "type": "flatten",
            "arg": {"type": "flatten", "arg": plain},
        }

    def test_a_row_that_is_a_list_stays_a_row_however_the_task_was_spread(self, pages_of_rows):
        value, _ = pages_of_rows

        rows = _flattened(value)

        assert list(rows) == self.ROWS
        assert len(rows) == 3
        assert rows[1] == ["b", 2]
        assert rows[-1] == ["c", 3]

    def test_a_second_flatten_expands_one_level_more(self, pages_of_rows):
        value, _ = pages_of_rows

        cells = _flattened(value, depth=2)

        assert list(cells) == self.CELLS
        assert len(cells) == 6
        assert cells[3] == 2
        assert cells[-1] == 3
        assert cells[1:4] == [1, "b", 2]
        with pytest.raises(IndexError):
            cells[6]

    @pytest.mark.parametrize(("depth", "expected"), [(1, ROWS), (2, CELLS)])
    def test_the_output_of_a_spread_task_flattens_as_the_supervisor_serves_it(
        self, mock_supervisor_comms, depth, expected
    ):
        # A spread task has one task instance per chunk, each pushing its own XComIterable; the
        # consumer pulls them as a lazy sequence, a slice of serialized chunks per request.
        spread = {0: self.PAGES[:1], 1: self.PAGES[1:]}
        iterables, get_one = _iterated(spread)
        chunks = [serialize(iterable) for iterable in iterables.values()]
        mock_supervisor_comms.send.side_effect = lambda message: XComSequenceSliceResult(
            root=chunks[message.start : message.stop]
        )
        operator = mock.MagicMock(spec=BaseOperator, is_mapped=True, task_id="task", dag_id="dag")
        ti = mock.MagicMock(spec=RuntimeTaskInstance, run_id="run")
        ti.get_relevant_upstream_map_indexes.return_value = None

        with mock.patch.object(XCom, "get_one", autospec=True, side_effect=get_one):
            flattened = PlainXComArg(operator=operator).flatten(depth=depth).resolve({"ti": ti})

            assert list(flattened) == expected

    def test_every_flatten_expands_exactly_one_level(self):
        results = [[[1, [2, [3]]]], [[4]]]

        assert list(_flattened(results, depth=1)) == [[1, [2, [3]]], [4]]
        assert list(_flattened(results, depth=2)) == [1, [2, [3]], 4]
        assert list(_flattened(results, depth=3)) == [1, 2, [3], 4]

    def test_flatten_keeps_mappings_strings_bytes_and_none_whole_at_every_level(self):
        rows = [[{"k": 1}, "ab"], [b"cd", None], 5]

        assert list(_flattened([rows])) == rows
        assert list(_flattened([rows], depth=2)) == [{"k": 1}, "ab", b"cd", None, 5]

    def test_a_task_instance_that_returned_nothing_adds_nothing(self):
        assert list(_flattened([[1, 2], None, [3], 4])) == [1, 2, 3, 4]

    @pytest.mark.parametrize("value", [None, 3, "abc", b"abc", {"a": 1}])
    def test_a_value_that_is_no_sequence_of_results_is_returned_as_it_is(self, value):
        assert _flattened(value) == value

    def test_resolve_reads_no_chunk(self):
        source = _ChunkSource([1, 2], [3])

        flattened = _flattened(source)

        assert isinstance(flattened, FlattenedChunks)
        assert source.reads == 0

    @pytest.mark.parametrize("depth", [1, 2])
    def test_iteration_reads_one_chunk_at_a_time(self, depth):
        source = _ChunkSource([[1], [2]], [[3]]) if depth == 2 else _ChunkSource([1, 2], [3])
        items = iter(_flattened(source, depth=depth))

        assert [next(items), next(items)] == [1, 2]
        assert source.reads == 1
        assert next(items) == 3
        assert source.reads == 2

    def test_len_of_the_first_level_reads_no_page(self, pages_of_rows):
        value, mock_get_one = pages_of_rows

        assert len(_flattened(value)) == 3
        mock_get_one.assert_not_called()

    def test_len_of_a_second_level_reads_every_page_once(self, pages_of_rows):
        value, mock_get_one = pages_of_rows
        cells = _flattened(value, depth=2)

        assert len(cells) == 6
        assert len(cells) == 6
        assert mock_get_one.call_count == len(self.PAGES)

    @pytest.mark.parametrize(("depth", "expected"), [(1, ROWS), (2, CELLS)])
    def test_the_indexed_tasks_of_an_iterated_task_read_every_item(self, pages_of_rows, depth, expected):
        value, mock_get_one = pages_of_rows

        async def get_by_keys(*args: Any, keys: list[str], **kwargs: Any) -> list[Any]:
            return [mock_get_one.side_effect(key=key, **kwargs) for key in keys]

        async def read_all() -> list:
            flattened = await _Resolved(value).flatten(depth=depth).aresolve({})
            return await asyncio.gather(*(flattened.aget(index) for index in range(await flattened.alen())))

        with mock.patch.object(XCom, "aget_by_keys", autospec=True, side_effect=get_by_keys):
            assert asyncio.run(read_all()) == expected

    def test_aget_lists_the_chunks_once_and_uses_a_thread_for_that_only(self):
        source = _ChunkSource(["a", "b"], ["c"], ["d"])
        flattened = _flattened(source)
        threads = []

        async def to_thread(function, *args):
            threads.append(function)
            return function(*args)

        async def read_all() -> list:
            return await asyncio.gather(*(flattened.aget(index) for index in range(4)))

        with mock.patch("airflow.sdk.bases.xcom.asyncio.to_thread", autospec=True, side_effect=to_thread):
            assert asyncio.run(read_all()) == ["a", "b", "c", "d"]
            assert asyncio.run(flattened.aget(-1)) == "d"

        assert source.reads == 3
        assert len(threads) == 1

    @pytest.mark.parametrize(
        ("wrap", "expected"),
        [
            pytest.param(lambda rows: rows.map(len).map(str), ["2", "2", "2"], id="map"),
            pytest.param(
                lambda rows: rows.zip(_Resolved(["x", "y"])), [(["a", 1], "x"), (["b", 2], "y")], id="zip"
            ),
            pytest.param(
                lambda rows: rows.zip(_Resolved(["x"]), fillvalue=None),
                [(["a", 1], "x"), (["b", 2], None), (["c", 3], None)],
                id="zip with a fillvalue",
            ),
            pytest.param(
                lambda rows: _Resolved(["x"]).concat(rows, _Resolved({"key": 1})),
                ["x", *ROWS, "key"],
                id="concat",
            ),
            pytest.param(
                lambda rows: rows.zip(rows).map(lambda pair: pair[0] == pair[1]),
                [True, True, True],
                id="map over zip",
            ),
        ],
    )
    def test_the_indexed_tasks_read_wrapped_items_without_a_synchronous_read(
        self, pages_of_rows, wrap, expected
    ):
        """
        The synchronous reads of a flattened result keep the page they are at between two reads.

        Indexed tasks that read in threads of their own at the same time got each other's items.
        """
        value, mock_get_one = pages_of_rows
        arg = wrap(_Resolved(value).flatten())

        async def get_by_keys(*args: Any, keys: list[str], **kwargs: Any) -> list[Any]:
            return [mock_get_one.side_effect(key=key, **kwargs) for key in keys]

        async def read_all() -> list:
            source = await Source.from_argument(arg, {})
            return await asyncio.gather(*(source.aget(index) for index in range(await source.alen())))

        with mock.patch.object(XCom, "aget_by_keys", autospec=True, side_effect=get_by_keys):
            assert asyncio.run(read_all()) == expected
        mock_get_one.assert_not_called()
        assert list(arg.resolve({})) == expected


class TestAsyncReadsOfWrappedValues:
    """``aget()`` and ``alen()`` of what ``map()``, ``zip()`` and ``concat()`` resolve to."""

    @pytest.mark.parametrize(
        "arg",
        [
            pytest.param(_Resolved({"a": 1, "b": 2}).map(lambda pair: pair), id="map"),
            pytest.param(_Resolved([1, 2]).zip(_Resolved([3, 4, 5])), id="zip"),
            pytest.param(_Resolved([1, 2]).zip(_Resolved([3, 4, 5]), fillvalue=0), id="zip with a fillvalue"),
            pytest.param(_Resolved([1, 2]).concat(_Resolved([]), _Resolved({"a": 3})), id="concat"),
        ],
    )
    def test_they_give_what_the_synchronous_reads_give(self, arg):
        values = arg.resolve({})

        assert asyncio.run(values.alen()) == len(values)
        for index in (*range(len(values)), -1):
            assert asyncio.run(values.aget(index)) == values[index]
        with pytest.raises(IndexError):
            asyncio.run(values.aget(len(values)))

    def test_concat_refuses_an_index_before_its_start(self):
        with pytest.raises(IndexError):
            asyncio.run(_Resolved([1]).concat(_Resolved([2])).resolve({}).aget(-3))

    def test_the_map_callables_run_off_the_event_loop(self):
        mapped = _Resolved([1]).map(lambda _: threading.current_thread()).resolve({})

        assert asyncio.run(mapped.aget(0)) is not threading.current_thread()

    def test_a_stop_iteration_of_a_map_callable_is_raised_as_a_runtime_error(self):
        mapped = _Resolved([1]).map(lambda _: next(iter(()))).resolve({})

        with pytest.raises(RuntimeError) as raised:
            asyncio.run(mapped.aget(0))
        assert isinstance(raised.value.__cause__, StopIteration)

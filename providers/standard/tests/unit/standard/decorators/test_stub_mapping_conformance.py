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
Conformance of mapped stub-task resolution (ADR-0016).

Every mapping form is resolved with the same supervisor responses three ways, and each map index must
get the same arguments, or the same skip, from all of them:

1. Python's own resolution of the task, as the reference.
2. The supervisor's sidecar, from the Python Dag's own stub task.
3. The supervisor's sidecar, from the serialized Dag, as a Dag definition's runtime sends it, followed
   by the runtime's own steps such as applying ``map()`` callables.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable, Mapping, Sequence
from typing import Any
from unittest import mock

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_5_PLUS

if not AIRFLOW_V_3_5_PLUS:
    pytest.skip("Mapped stub-task resolution needs Airflow 3.5+", allow_module_level=True)

from airflow.providers.standard.decorators.stub import stub
from airflow.sdk import DAG, task, task_group
from airflow.sdk.api.datamodels._generated import TaskArgBinding, TaskInstance, TIRunContext
from airflow.sdk.coordinators._dag_definition_mapping import resolve_dag_definition_bindings
from airflow.sdk.coordinators._sidecar.jobs.mapping import (
    resolve_python_dag_bindings,
    should_resolve_mapped_bindings,
)
from airflow.sdk.definitions.xcom_arg import MapXComArg, ZipXComArg
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk.execution_time.comms import (
    ErrorResponse,
    GetTICount,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    TICount,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import DagSerialization

SKIPPED = "skipped"
SPREAD_NAME = "**"


def inc(x):
    return x + 1


def skip_two(x):
    if x == 2:
        raise AirflowSkipException("two is not wanted")
    return x


def to_kwargs(pair):
    return {"x": pair[0], "y": pair[1]}


def as_list(pair):
    return list(pair)


def append_z(items):
    return items + ["z"]


@task
def nums():
    return [1, 2]


@task
def letters():
    return ["a", "b", "c"]


@task
def produce(v):
    return v


@task
def dicts():
    return [{"x": 1, "y": "a"}, {"x": 2}]


def fn_xy(x: Any, y: Any = "dflt"): ...


def fn_xyz(x: Any, y: Any, z: int = 3): ...


def fn_v(v: int): ...


def fn_wv(w: int, v: int): ...


def fn_all(values: list): ...


def fn_pair(pair: Any): ...


def fn_none(x: Any, y: Any = None): ...


def cross_product():
    with DAG("d") as dag:
        stub(fn_xyz).partial(z=5).expand(x=nums(), y=["a", "b"])
    return dag, "fn_xyz", {("nums", -1): [1, 2]}, {"fn_xyz": 4}


def literal_with_default():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=[10, 20, 30])
    return dag, "fn_xy", {}, {"fn_xy": 3}


def literal_dict():
    with DAG("d") as dag:
        stub(fn_pair).expand(pair={"env": "prod", "team": "data"})
    return dag, "fn_pair", {}, {"fn_pair": 2}


def mapped_upstream():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=produce.expand(v=[1, 2, 3]))
    xcoms = {("produce", 0): 1, ("produce", 1): 2, ("produce", 2): 3}
    return dag, "fn_xy", xcoms, {"fn_xy": 3, "produce": 3}


def partial_mapped_upstream():
    with DAG("d") as dag:
        stub(fn_xy).partial(y=produce.expand(v=[1, 2])).expand(x=[10, 20])
    xcoms = {("produce", 0): 1, ("produce", 1): 2}
    return dag, "fn_xy", xcoms, {"fn_xy": 2, "produce": 2}


def zip_concat_map():
    with DAG("d") as dag:
        n = nums()
        stub(fn_xyz).expand(x=n.zip(letters(), fillvalue="?"), y=n.concat(n), z=n.map(inc))
    return dag, "fn_xyz", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xyz": 24}


def map_over_an_upstream():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=nums().map(inc))
    return dag, "fn_xy", {("nums", -1): [1, 2]}, {"fn_xy": 2}


def zip_under_map():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=nums().zip(letters()).map(to_kwargs))
    return dag, "fn_xy", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xy": 2}


def chained_maps_over_a_zip():
    with DAG("d") as dag:
        stub(fn_pair).expand(pair=nums().zip(letters()).map(as_list).map(append_z))
    return dag, "fn_pair", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_pair": 2}


def map_skips_an_instance():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=nums().map(skip_two))
    return dag, "fn_xy", {("nums", -1): [1, 2]}, {"fn_xy": 2}


def expand_kwargs_literal():
    with DAG("d") as dag:
        stub(fn_xy).expand_kwargs([{"x": 1}, {"x": 7, "y": "own"}])
    return dag, "fn_xy", {}, {"fn_xy": 2}


def expand_kwargs_replacing_partial():
    with DAG("d") as dag:
        stub(fn_xy).partial(y="part").expand_kwargs([{"x": 1}, {"x": 7, "y": "own"}], strict=False)
    return dag, "fn_xy", {}, {"fn_xy": 2}


def expand_kwargs_upstream():
    with DAG("d") as dag:
        stub(fn_xy).expand_kwargs(dicts())
    return dag, "fn_xy", {("dicts", -1): [{"x": 1, "y": "a"}, {"x": 2}]}, {"fn_xy": 2}


def expand_kwargs_map():
    with DAG("d") as dag:
        stub(fn_xy).expand_kwargs(nums().zip(letters()).map(to_kwargs))
    return dag, "fn_xy", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xy": 2}


def _group_dag():
    with DAG("d") as dag:

        @task_group
        def tg(v):
            return stub(fn_wv)(w=stub(fn_v)(v), v=v)

        stub(fn_all)(tg.expand(v=nums().map(inc)))
    xcoms = {
        ("nums", -1): [1, 2, 3],
        ("tg.fn_v", 0): 20,
        ("tg.fn_v", 1): 30,
        ("tg.fn_v", 2): 40,
        ("tg.fn_wv", 0): 200,
        ("tg.fn_wv", 1): 300,
        ("tg.fn_wv", 2): 400,
    }
    return dag, xcoms, {"tg.fn_v": 3, "tg.fn_wv": 3, "tg": 3}


def group_arg():
    dag, xcoms, counts = _group_dag()
    return dag, "tg.fn_v", xcoms, counts


def group_same_group_upstream():
    dag, xcoms, counts = _group_dag()
    return dag, "tg.fn_wv", xcoms, counts


def group_reduce():
    dag, xcoms, counts = _group_dag()
    return dag, "fn_all", xcoms, counts


def reduce():
    with DAG("d") as dag:
        stub(fn_all)(produce.expand(v=[1, 2]))
    return dag, "fn_all", {("produce", 0): 1, ("produce", 1): 2}, {"produce": 2}


def cross_product_in_reverse_key_order():
    with DAG("d") as dag:
        stub(fn_xyz).expand(z=[7, 8], y=["a", "b"], x=nums())
    return dag, "fn_xyz", {("nums", -1): [1, 2]}, {"fn_xyz": 8}


def default_of_none():
    with DAG("d") as dag:
        stub(fn_none).expand(x=[1, 2])
    return dag, "fn_none", {}, {"fn_none": 2}


def null_element():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=nums())
    return dag, "fn_xy", {("nums", -1): [1, None, 3]}, {"fn_xy": 3}


def null_row_of_a_mapped_upstream():
    with DAG("d") as dag:
        stub(fn_xy).expand(x=produce.expand(v=[1, 2, 3]))
    xcoms = {("produce", 0): 1, ("produce", 1): None, ("produce", 2): 3}
    return dag, "fn_xy", xcoms, {"fn_xy": 3, "produce": 3}


def group_arg_under_another_name():
    with DAG("d") as dag:

        @task_group
        def tg(v):
            stub(fn_wv)(w=v, v=1)

        tg.expand(v=nums().map(inc))
    return dag, "tg.fn_wv", {("nums", -1): [1, 2, 3]}, {"tg.fn_wv": 3, "tg": 3}


def group_upstream_without_a_row():
    dag, xcoms, counts = _group_dag()
    del xcoms[("tg.fn_v", 1)]
    return dag, "tg.fn_wv", xcoms, counts


def to_x(n):
    return {"x": n}


def to_y(letter):
    return {"y": letter}


def nested_groups_build_their_own_dicts():
    with DAG("d") as dag:
        listed = letters()

        @task_group
        def outer(x):
            @task_group
            def inner(y):
                stub(fn_xy)(x=x, y=y)

            inner.expand_kwargs(listed.map(to_y))

        outer.expand_kwargs(nums().map(to_x))
    # The scheduler makes 2 x 2 = 4 instances here, but a Python task fails past index 1 with IndexError,
    # since each group reads its own input at the task's map index. So the scenario checks 2.
    xcoms = {("nums", -1): [1, 2], ("letters", -1): ["a", "b"]}
    return dag, "outer.inner.fn_xy", xcoms, {"outer.inner.fn_xy": 2, "outer.inner": 2, "outer": 2}


SCENARIOS = [
    cross_product,
    cross_product_in_reverse_key_order,
    literal_with_default,
    default_of_none,
    literal_dict,
    null_element,
    mapped_upstream,
    null_row_of_a_mapped_upstream,
    partial_mapped_upstream,
    zip_concat_map,
    map_over_an_upstream,
    zip_under_map,
    chained_maps_over_a_zip,
    map_skips_an_instance,
    expand_kwargs_literal,
    expand_kwargs_replacing_partial,
    expand_kwargs_upstream,
    expand_kwargs_map,
    group_arg,
    group_arg_under_another_name,
    group_same_group_upstream,
    group_upstream_without_a_row,
    nested_groups_build_their_own_dicts,
    group_reduce,
    reduce,
]

# Where a ``strict`` expand_kwargs() has no key a partial() sets, a Dag definition writes a ``kwargs``
# binding for it and a runtime spreads the dict into the handler's arguments.
SPREAD_SCENARIOS = [expand_kwargs_literal, expand_kwargs_upstream, expand_kwargs_map]


def _make_responder(xcoms: dict[tuple[str, int], Any], counts: dict[str, int]):
    def rows(task_id):
        return [v for (t, i), v in sorted(xcoms.items(), key=lambda kv: kv[0][1]) if t == task_id and i >= 0]

    def respond(msg):
        if isinstance(msg, GetXCom):
            return XComResult(
                key=msg.key, value=xcoms.get((msg.task_id, -1 if msg.map_index is None else msg.map_index))
            )
        if isinstance(msg, GetXComCount):
            return XComCountResponse(len=len(rows(msg.task_id)))
        if isinstance(msg, GetXComSequenceItem):
            values = rows(msg.task_id)
            if -len(values) <= msg.offset < len(values):
                return XComSequenceIndexResult(root=values[msg.offset])
            return ErrorResponse()
        if isinstance(msg, GetXComSequenceSlice):
            return XComSequenceSliceResult(root=rows(msg.task_id)[msg.start : msg.stop : msg.step])
        if isinstance(msg, GetTICount):
            if msg.task_group_id:
                return TICount(count=counts.get(msg.task_group_id, 0))
            return TICount(count=counts.get(msg.task_ids[0], 1))
        return mock.DEFAULT

    return respond


def _normalize(value: Any) -> Any:
    if isinstance(value, LazyXComSequence):
        return ("sequence", value._xcom_arg.operator.task_id)
    if isinstance(value, Mapping):
        return {k: _normalize(v) for k, v in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str):
        return [_normalize(v) for v in value]
    return value


def _capture(resolve: Callable[[], Any]) -> Any:
    """Get what *resolve* gives, or ``SKIPPED`` if it skips the instance."""
    try:
        return resolve()
    except AirflowSkipException:
        return SKIPPED


def _resolve_in_python(create_runtime_ti, op, map_index: int) -> dict[str, Any]:
    ti = create_runtime_ti(
        task=op if op.is_mapped else op.prepare_for_execution(), dag_id="d", map_index=map_index
    )
    ti.task.render_template_fields(context=ti.get_template_context())
    bound = inspect.signature(ti.task.python_callable).bind(*ti.task.op_args, **ti.task.op_kwargs)
    bound.apply_defaults()
    return _normalize(dict(bound.arguments))


def _receive(bindings: list[dict]) -> dict[str, Any]:
    """What the runtime binds from resolved bindings: each literal's value, or a reduce's lazy sequence."""
    return {
        binding["name"]: ("sequence", binding["task_id"])
        if binding["kind"] == "sequence"
        else _normalize(binding["value"])
        for binding in bindings
    }


def _find_map(op, key: str, group_id: str | None) -> MapXComArg | None:
    """
    Find the map() under *key* of the expand input of the mapped task group *group_id*, or of the task.

    A Dag definition's runtime finds it the same way: by a group member's stored ``group_arg``, and by the
    binding's name otherwise.
    """
    if group_id is not None:
        value = op.dag.task_group_dict[group_id]._expand_input.value
    else:
        value = op._get_specified_expand_input().value
    source = value.get(key) if isinstance(value, Mapping) else value
    return source if isinstance(source, MapXComArg) else None


def _apply_callables(op, key: str, group_id: str | None, value: Any) -> Any:
    if (source := _find_map(op, key, group_id)) is None:
        return value
    if isinstance(source.arg, ZipXComArg):
        # JSON has no tuple, so a zip() element reaches a runtime as a list.
        value = tuple(value)
    for fn in source.callables:
        value = fn(value)
    return value


def _apply_runtime_steps(bindings: list[dict], op, stored: Sequence[TaskArgBinding]) -> dict[str, Any]:
    """
    Do what ADR-0016's runtime steps do with the bindings.

    For each binding in order: apply its map() callables, take its ``kwarg``, and spread a ``spread``
    dict into the arguments. A spread dict leaves the arguments it does not hold to the handler's own
    defaults. A task's own built dict fails on a key no ``kwarg`` binding takes; a group member's does
    not, since it reads only the keys it uses.

    :param stored: The task's stored bindings, whose ``group_arg`` names the group key a member reads.
    """
    group_args = {
        entry["name"]: entry["group_arg"]
        for entry in (binding.model_dump(exclude_none=True) for binding in stored)
        if "group_arg" in entry
    }
    args: dict[str, Any] = {}
    spread: dict[str, Any] | None = None
    # A dict that map() builds is built once per instance and per expand_kwargs() input, the task's or a
    # group's, and each kwarg binding takes its key from the dict of its own input.
    built: dict[str | None, Any] = {}
    for binding in bindings:
        if binding["kind"] == "sequence":
            args[binding["name"]] = ("sequence", binding["task_id"])
            continue
        value: Any = binding["value"]
        if binding.get("apply_map"):
            group_arg = group_args.get(binding["name"])
            key = group_arg["key"] if group_arg else binding["name"]
            group_id = group_arg["group_id"] if group_arg else None
            if binding.get("kwarg") is None:
                value = _apply_callables(op, key, group_id, value)
            else:
                if group_id not in built:
                    built[group_id] = _apply_callables(op, key, group_id, value)
                value = built[group_id]
        if (kwarg := binding.get("kwarg")) is not None:
            value = value[kwarg] if kwarg in value else binding["fallback"]
        if binding.get("spread"):
            spread = value
        else:
            args[binding["name"]] = _normalize(value)
    if (made := built.get(None)) is not None and spread is None:
        named = {binding["kwarg"] for binding in bindings if binding.get("kwarg") is not None}
        if unknown := sorted(made.keys() - named):
            raise TypeError(f"The dict map() built has {unknown}, which no parameter takes")
    if spread is not None:
        clashes = args.keys() & spread.keys()
        assert not clashes, f"partial() sets {sorted(clashes)}, which the dict sets too"
        bound = inspect.signature(op.python_callable).bind(**args, **_normalize(spread))
        bound.apply_defaults()
        args = dict(bound.arguments)
    return args


def _get_encoded_task(dag_data: dict, task_id: str) -> dict:
    return {t[Encoding.VAR]["task_id"]: t[Encoding.VAR] for t in dag_data["tasks"]}[task_id]


def _build_spread_bindings(op) -> list[dict]:
    """The bindings a Dag definition writes for ``expand_kwargs()``: a ``param`` per partial() key, then ``kwargs``."""
    return [{"name": name, "kind": "param"} for name in op.partial_kwargs.get("op_kwargs", {})] + [
        {"kind": "kwargs"}
    ]


class _Case:
    """A scenario with its Dag serialized and the supervisor's answers in place, ready to resolve at any map index."""

    def __init__(self, scenario, create_runtime_ti, mock_supervisor_comms, *, spread: bool = False):
        """
        :param spread: Replace the Dag's bindings with the ones a Dag definition writes for
            ``expand_kwargs()``.
        """
        dag, self.task_id, xcoms, self.counts = scenario()
        self.op = dag.task_dict[self.task_id]
        # A Dag definition's runtime sends the same JSON Python serializes for the Dag processor.
        self.dag_data = DagSerialization.to_dict(dag)
        encoded = _get_encoded_task(self.dag_data["dag"], self.task_id)
        if spread:
            encoded["_arg_bindings"] = _build_spread_bindings(self.op)
        self.arg_bindings = [TaskArgBinding.model_validate(entry) for entry in encoded["_arg_bindings"]]
        self._create_runtime_ti = create_runtime_ti
        mock_supervisor_comms.send.side_effect = _make_responder(xcoms, self.counts)

    @property
    def map_indexes(self) -> Sequence[int]:
        return range(self.counts[self.task_id]) if self.op.get_needs_expansion() else [-1]

    def in_python(self, map_index: int) -> Any:
        """What Python's own resolution gives this map index, or ``SKIPPED``."""
        return _capture(lambda: _resolve_in_python(self._create_runtime_ti, self.op, map_index))

    def get_context(self, map_index: int) -> tuple[TaskInstance, TIRunContext]:
        """The task instance and run context the supervisor holds for this map index."""
        runtime_ti = self._create_runtime_ti(task=self.op, dag_id="d", map_index=map_index)
        ti = TaskInstance.model_validate(
            {field: getattr(runtime_ti, field) for field in TaskInstance.model_fields}
        )
        ti_context = runtime_ti._ti_context_from_server.model_copy(
            update={
                "arg_bindings": self.arg_bindings,
                "expanded_ti_count": self.counts.get(self.task_id),
            }
        )
        return ti, ti_context

    def compare(self, resolve) -> list[Any]:
        """
        Check that ``resolve`` gives every map index what Python gives it, and return what that is.

        :param resolve: Called as ``resolve(case, ti, ti_context)``, and returns the arguments the
            runtime ends up with.
        """
        outcomes = []
        for map_index in self.map_indexes:
            expected = self.in_python(map_index)
            ti, ti_context = self.get_context(map_index)
            actual = _capture(functools.partial(resolve, self, ti, ti_context))
            assert actual == expected, f"map_index={map_index}"
            outcomes.append(expected)
        return outcomes


def _resolve_from_stub_task(case, ti, ti_context):
    if not should_resolve_mapped_bindings(ti, ti_context.arg_bindings):
        # Nothing varies per map index, so the supervisor passes the bindings on as they are.
        return _receive([binding.model_dump(exclude_unset=True) for binding in ti_context.arg_bindings])
    return _receive(resolve_python_dag_bindings(ti, ti_context, case.op))


def _resolve_from_dag_definition(case, ti, ti_context):
    if not should_resolve_mapped_bindings(ti, ti_context.arg_bindings):
        return _receive([binding.model_dump(exclude_unset=True) for binding in ti_context.arg_bindings])
    resolved = resolve_dag_definition_bindings(ti, ti_context, case.dag_data)
    return _apply_runtime_steps(resolved, case.op, ti_context.arg_bindings or ())


RESOLVERS = [
    pytest.param(_resolve_from_stub_task, id="stub-task"),
    pytest.param(_resolve_from_dag_definition, id="dag-definition"),
]


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.__name__)
def test_sidecar_resolves_a_stub_task_like_python(scenario, create_runtime_ti, mock_supervisor_comms):
    _Case(scenario, create_runtime_ti, mock_supervisor_comms).compare(_resolve_from_stub_task)


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.__name__)
def test_sidecar_resolves_a_dag_definition_like_python(scenario, create_runtime_ti, mock_supervisor_comms):
    _Case(scenario, create_runtime_ti, mock_supervisor_comms).compare(_resolve_from_dag_definition)


@pytest.mark.parametrize("scenario", SPREAD_SCENARIOS, ids=lambda s: s.__name__)
def test_sidecar_resolves_a_kwargs_binding_like_python(scenario, create_runtime_ti, mock_supervisor_comms):
    case = _Case(scenario, create_runtime_ti, mock_supervisor_comms, spread=True)

    case.compare(_resolve_from_dag_definition)


# What each map index gets, in the order Python numbers them: the first key of an expand() varies slowest,
# and the last varies fastest. A reader of the table can tell the order of a cross product from it.
OUTCOMES = [
    pytest.param(
        cross_product,
        [
            {"x": 1, "y": "a", "z": 5},
            {"x": 1, "y": "b", "z": 5},
            {"x": 2, "y": "a", "z": 5},
            {"x": 2, "y": "b", "z": 5},
        ],
        id="cross-product",
    ),
    pytest.param(
        cross_product_in_reverse_key_order,
        [{"x": x, "y": y, "z": z} for z in (7, 8) for y in ("a", "b") for x in (1, 2)],
        id="cross-product-written-in-reverse-key-order",
    ),
    pytest.param(
        literal_with_default,
        [{"x": 10, "y": "dflt"}, {"x": 20, "y": "dflt"}, {"x": 30, "y": "dflt"}],
        id="stub-default",
    ),
    pytest.param(default_of_none, [{"x": 1, "y": None}, {"x": 2, "y": None}], id="default-of-none"),
    pytest.param(
        literal_dict,
        [{"pair": ["env", "prod"]}, {"pair": ["team", "data"]}],
        id="dict-expansion-gives-key-and-value",
    ),
    pytest.param(
        null_element,
        [{"x": 1, "y": "dflt"}, {"x": None, "y": "dflt"}, {"x": 3, "y": "dflt"}],
        id="null-element",
    ),
    pytest.param(
        null_row_of_a_mapped_upstream,
        [{"x": 1, "y": "dflt"}, {"x": None, "y": "dflt"}, {"x": 3, "y": "dflt"}],
        id="null-row-of-a-mapped-upstream",
    ),
    pytest.param(
        group_upstream_without_a_row,
        [{"w": 20, "v": 2}, {"w": None, "v": 3}, {"w": 40, "v": 4}],
        id="group-upstream-without-a-row",
    ),
    pytest.param(
        partial_mapped_upstream,
        [{"x": 10, "y": ("sequence", "produce")}, {"x": 20, "y": ("sequence", "produce")}],
        id="partial-mapped-upstream-stays-a-sequence",
    ),
    pytest.param(map_skips_an_instance, [{"x": 1, "y": "dflt"}, SKIPPED], id="map-callable-skips"),
    pytest.param(
        expand_kwargs_replacing_partial,
        [{"x": 1, "y": "part"}, {"x": 7, "y": "own"}],
        id="expand-kwargs-replaces-partial",
    ),
]


@pytest.mark.parametrize("resolve", RESOLVERS)
@pytest.mark.parametrize(("scenario", "expected"), OUTCOMES)
def test_each_map_index_gets_the_arguments_python_numbers_it_with(
    scenario, expected, resolve, create_runtime_ti, mock_supervisor_comms
):
    case = _Case(scenario, create_runtime_ti, mock_supervisor_comms)

    assert case.compare(resolve) == expected


@pytest.mark.parametrize("scenario", [null_element, null_row_of_a_mapped_upstream], ids=lambda s: s.__name__)
@pytest.mark.parametrize("resolve", [resolve_python_dag_bindings, resolve_dag_definition_bindings])
def test_a_stored_null_is_bound_as_a_literal_and_not_as_a_default(
    scenario, resolve, create_runtime_ti, mock_supervisor_comms
):
    case = _Case(scenario, create_runtime_ti, mock_supervisor_comms)
    ti, ti_context = case.get_context(1)
    source = case.op if resolve is resolve_python_dag_bindings else case.dag_data

    assert resolve(ti, ti_context, source) == [
        {"name": "x", "kind": "literal", "value": None},
        {"name": "y", "kind": "literal", "value": "dflt", "from_default": True},
    ]


def test_a_map_callable_runs_in_python_and_is_left_to_a_dag_definitions_runtime(
    create_runtime_ti, mock_supervisor_comms
):
    case = _Case(map_over_an_upstream, create_runtime_ti, mock_supervisor_comms)
    ti, ti_context = case.get_context(0)
    default = {"name": "y", "kind": "literal", "value": "dflt", "from_default": True}

    assert resolve_python_dag_bindings(ti, ti_context, case.op) == [
        {"name": "x", "kind": "literal", "value": 2},
        default,
    ]
    assert resolve_dag_definition_bindings(ti, ti_context, case.dag_data) == [
        {"name": "x", "kind": "literal", "value": 1, "apply_map": True},
        default,
    ]


def test_a_runtime_builds_a_dict_that_map_builds_once_per_instance(create_runtime_ti, mock_supervisor_comms):
    built = []

    def build_kwargs(pair):
        built.append(pair)
        return to_kwargs(pair)

    def scenario():
        with DAG("d") as dag:
            stub(fn_xy).expand_kwargs(nums().zip(letters()).map(build_kwargs))
        return dag, "fn_xy", {("nums", -1): [1, 2], ("letters", -1): ["a", "b", "c"]}, {"fn_xy": 2}

    case = _Case(scenario, create_runtime_ti, mock_supervisor_comms)
    ti, ti_context = case.get_context(0)

    assert _resolve_from_dag_definition(case, ti, ti_context) == {"x": 1, "y": "a"}
    assert built == [(1, "a")]


def test_a_runtime_fails_a_built_dict_with_a_key_no_parameter_takes(create_runtime_ti, mock_supervisor_comms):
    def with_another_key(pair):
        return {**to_kwargs(pair), "other": 1}

    def scenario():
        with DAG("d") as dag:
            stub(fn_xy).expand_kwargs(nums().zip(letters()).map(with_another_key))
        return dag, "fn_xy", {("nums", -1): [1, 2], ("letters", -1): ["a", "b"]}, {"fn_xy": 2}

    case = _Case(scenario, create_runtime_ti, mock_supervisor_comms)
    ti, ti_context = case.get_context(0)

    with pytest.raises(TypeError, match="other"):
        case.in_python(0)
    with pytest.raises(TypeError, match="other"):
        _resolve_from_stub_task(case, ti, ti_context)
    with pytest.raises(TypeError, match="other"):
        _resolve_from_dag_definition(case, ti, ti_context)

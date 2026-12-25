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

from unittest import mock

import pytest

from airflow.dag_processing.mapped_task_checks import check_mapped_tasks
from airflow.sdk import DAG, XComArg, task, task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import DagSerialization


def inc(x):
    return x + 1


@task
def nums():
    return [1, 2]


@task
def letters():
    return ["a", "b"]


@task
def show(x, y=None):
    return x


def _check(dag: DAG) -> None:
    data = DagSerialization.to_dict(dag)
    check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_every_deliverable_shape_passes():
    with DAG("d") as dag:
        n = nums()
        show.partial(y=n).expand(x=n.zip(letters()).map(inc))
        show.override(task_id="concat").expand(x=n.concat(letters()), y=["a"])
        show.override(task_id="kwargs").expand_kwargs([{"x": 1}, {"x": 2, "y": [3]}])
        show.override(task_id="kwargs_upstream").expand_kwargs(n.map(inc))
        show.override(task_id="literal_dict").expand(x={"b": 1, "a": 2})

    _check(dag)


def test_a_kwargs_binding_has_no_name_or_task_to_check():
    with DAG("d") as dag:
        show.partial(y=1).expand_kwargs(nums().map(inc))

    data = DagSerialization.to_dict(dag)
    for encoded in data["dag"]["tasks"]:
        if encoded[Encoding.VAR]["task_id"] == "show":
            encoded[Encoding.VAR]["_arg_bindings"] = [{"name": "y", "kind": "param"}, {"kind": "kwargs"}]

    check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    ("build", "error"),
    [
        pytest.param(
            lambda n, s: show.expand(x=n.map(inc).zip(s)), "map\\(\\) inside a zip\\(\\)", id="map-in-zip"
        ),
        pytest.param(
            lambda n, s: show.expand(x=n.map(inc).concat(s)),
            "map\\(\\) inside a zip\\(\\) or concat",
            id="map-in-concat",
        ),
        pytest.param(
            lambda n, s: show.expand(x=n.zip(s.zip(n))), "zip\\(\\) inside a zip\\(\\)", id="zip-in-zip"
        ),
        pytest.param(
            lambda n, s: show.partial(y=n.map(inc)).expand(x=s),
            "'y' receives a whole map",
            id="whole-partial",
        ),
        pytest.param(
            lambda n, s: show.expand_kwargs([n.zip(s)]), "item receives a whole map", id="whole-kwargs-item"
        ),
        pytest.param(
            lambda n, s: show.expand_kwargs([show.override(task_id="m").expand(x=s)]),
            "whole output of the mapped task 'm', a list rather than a dict",
            id="mapped-kwargs-item",
        ),
        pytest.param(
            lambda n, s: show.expand_kwargs([{"x": n}]),
            "literal dict cannot hold one",
            id="ref-in-literal-dict",
        ),
    ],
)
def test_undeliverable_shape_is_rejected(build, error):
    with DAG("d") as dag:
        build(nums(), letters())

    with pytest.raises(ValueError, match=error):
        _check(dag)


def test_mapped_task_group_expand_input_is_checked():
    with DAG("d") as dag:

        @task_group
        def tg(v):
            show(v)

        tg.expand(v=nums().map(inc).zip(letters()))

    with pytest.raises(ValueError, match="Mapped task group 'tg' expand argument 'v' has a map"):
        _check(dag)


def test_reading_a_task_mapped_again_inside_a_shared_group_is_rejected():
    with DAG("d") as dag:

        @task_group
        def outer(v):
            @task_group
            def inner(w):
                return show.override(task_id="producer")(w)

            show.override(task_id="consumer")(inner.expand(w=[v]))

        outer.expand(v=[1, 2])

    data = DagSerialization.to_dict(dag)
    for encoded in data["dag"]["tasks"]:
        if encoded[Encoding.VAR]["task_id"] == "outer.consumer":
            encoded[Encoding.VAR]["_arg_bindings"] = [
                {"name": "x", "kind": "sequence", "task_id": "outer.inner.producer"}
            ]

    with pytest.raises(ValueError, match="'outer.inner.producer', which is mapped again"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def _get_encoded_task(data: dict, task_id: str) -> dict:
    return next(t[Encoding.VAR] for t in data["dag"]["tasks"] if t[Encoding.VAR]["task_id"] == task_id)


def test_partial_and_expand_sharing_an_argument_is_rejected():
    with DAG("d") as dag:
        show.expand(x=nums())

    data = DagSerialization.to_dict(dag)
    _get_encoded_task(data, "show")["partial_kwargs"]["op_kwargs"] = {"x": 1}

    with pytest.raises(TypeError, match="mapping already partial argument: x"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_mapping_over_upstream_with_trigger_rule_always_is_rejected():
    with DAG("d") as dag:
        show.expand(x=nums())

    data = DagSerialization.to_dict(dag)
    _get_encoded_task(data, "show")["partial_kwargs"]["trigger_rule"] = "always"

    with pytest.raises(
        ValueError, match="within a task using 'expand' is not allowed with trigger rule 'always'"
    ):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_expand_kwargs_dict_holding_an_upstream_with_trigger_rule_always_is_rejected():
    with DAG("d") as dag:
        show.expand_kwargs([{"x": nums()}])

    data = DagSerialization.to_dict(dag)
    _get_encoded_task(data, "show")["partial_kwargs"]["trigger_rule"] = "always"

    with pytest.raises(
        ValueError, match="within a task using 'expand_kwargs' is not allowed with trigger rule 'always'"
    ):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda n: show.override(trigger_rule="always").expand_kwargs(n), id="whole-upstream"),
        pytest.param(
            lambda n: show.override(trigger_rule="always").expand_kwargs(n.map(inc)), id="mapped-upstream"
        ),
        pytest.param(
            lambda n: show.override(trigger_rule="always").expand_kwargs([n, {"x": 1}]), id="upstream-item"
        ),
    ],
)
def test_expand_kwargs_over_an_upstream_with_trigger_rule_always_passes_as_in_a_python_dag(build):
    with DAG("d") as dag:
        build(nums())

    _check(dag)


def test_trigger_rule_always_is_allowed_when_nothing_is_expanded_over_an_upstream():
    with DAG("d") as dag:
        show.override(task_id="literal", trigger_rule="always").expand(x=[1, 2])
        show.override(task_id="kwargs", trigger_rule="always").expand_kwargs([{"x": 1}])

    _check(dag)


@pytest.mark.parametrize(
    ("build", "error"),
    [
        pytest.param(
            lambda n: show.partial(y=XComArg(n.operator, key="rows")).expand(x=[1]),
            "'y' references the XCom key 'rows'",
            id="custom-key",
        ),
        pytest.param(
            lambda n: show.partial(y=show.override(task_id="m").expand(x=[1])).expand_kwargs(n, strict=False),
            "'y' falls back to the whole output of the mapped task 'm'",
            id="mapped-fallback",
        ),
    ],
)
def test_undeliverable_partial_argument_is_rejected(build, error):
    with DAG("d") as dag:
        build(nums())

    with pytest.raises(ValueError, match=error):
        _check(dag)


def test_undeliverable_literal_binding_of_an_unmapped_task_is_rejected():
    with DAG("d") as dag:
        show(1)

    data = DagSerialization.to_dict(dag)
    _get_encoded_task(data, "show")["_arg_bindings"] = [
        {"name": "x", "kind": "literal", "value": float("nan")}
    ]

    with pytest.raises(ValueError, match="Task 'show' argument 'x' received a literal of type float"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    ("encoded", "type_name"),
    [
        pytest.param({Encoding.TYPE: "datetime", Encoding.VAR: 1767225600.0}, "DateTime", id="datetime"),
        pytest.param({Encoding.TYPE: "set", Encoding.VAR: [1]}, "set", id="set"),
    ],
)
def test_an_encoded_literal_that_json_cannot_carry_is_rejected(encoded, type_name):
    data = _serialize_mapped(lambda n: show.partial(y=1).expand(x=[1, 2]))
    _get_encoded_task(data, "show")["partial_kwargs"]["op_kwargs"][Encoding.VAR]["y"] = encoded

    with pytest.raises(ValueError, match=f"'y' received a literal of type {type_name} that is not JSON"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_mapped_task_group_argument_inside_a_literal_expand_value_is_rejected_as_in_a_python_dag():
    with DAG("d") as dag:

        @task_group
        def outer(v):
            @task_group
            def inner(w):
                show(w)

            inner.expand(w=[v])

        outer.expand(v=[1, 2])

    with pytest.raises(ValueError, match="'outer.inner' expand argument 'w' received a literal of type list"):
        _check(dag)


def test_trigger_rule_always_inside_a_mapped_task_group_is_rejected():
    with DAG("d") as dag:

        @task_group
        def tg(v):
            show(v)

        tg.expand(v=[1, 2])

    data = DagSerialization.to_dict(dag)
    _get_encoded_task(data, "tg.show")["trigger_rule"] = "always"

    with pytest.raises(
        ValueError, match="within the mapped task group 'tg' is not allowed with trigger rule 'always'"
    ):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_mapped_group_expand_kwargs_reading_a_task_mapped_again_inside_a_shared_group_is_rejected():
    with DAG("d") as dag:

        @task_group
        def outer(v):
            @task_group
            def inner(w):
                return show.override(task_id="producer")(w)

            @task_group
            def reader(x):
                show.override(task_id="consumer")(x)

            reader.expand_kwargs([inner.expand(w=[1, 2])])

        outer.expand(v=[1, 2])

    with pytest.raises(
        ValueError, match="'outer.reader' expand_kwargs\\(\\) item reads task 'outer.inner.producer'"
    ):
        _check(dag)


def _set_arg_bindings(data: dict, task_id: str, entries: list[dict]) -> None:
    _get_encoded_task(data, task_id)["_arg_bindings"] = entries


def _serialize_mapped(build) -> dict:
    with DAG("d") as dag:
        build(nums())
    return DagSerialization.to_dict(dag)


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda n: show.partial(y=1).expand(x=n), id="partial-and-expand"),
        pytest.param(lambda n: show.expand(x=n, y=[1]), id="expand-keys"),
        pytest.param(
            lambda n: show.expand_kwargs([{"x": 1, "y": 2}, {"x": 3, "y": 4}]),
            id="expand-kwargs-literal-keys",
        ),
    ],
)
def test_a_param_binding_that_partial_or_expand_gives_passes(build):
    data = _serialize_mapped(build)
    _set_arg_bindings(data, "show", [{"name": "x", "kind": "param"}, {"name": "y", "kind": "param"}])

    check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    "entries",
    [
        pytest.param(
            [{"name": "x", "kind": "param"}, {"name": "z", "kind": "param", "default": None}],
            id="default",
        ),
        pytest.param(
            [{"name": "x", "kind": "param"}, {"name": "z", "kind": "literal", "value": 1}], id="literal"
        ),
        pytest.param(
            [{"name": "x", "kind": "param"}, {"name": "z", "kind": "param"}, {"kind": "kwargs"}], id="kwargs"
        ),
    ],
)
def test_a_param_binding_that_gets_its_value_elsewhere_passes(entries):
    data = _serialize_mapped(lambda n: show.expand(x=n))
    _set_arg_bindings(data, "show", entries)

    check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda n: show.partial(y=1).expand(x=n), id="expand"),
        pytest.param(lambda n: show.expand_kwargs([{"x": 1}, {"x": 2}]), id="expand-kwargs-literal-keys"),
        pytest.param(
            lambda n: show.expand_kwargs([{"x": 1, "z": 2}, {"x": 3}]), id="expand-kwargs-one-dict-lacks-it"
        ),
    ],
)
def test_a_param_binding_that_neither_partial_nor_expand_gives_is_rejected(build):
    data = _serialize_mapped(build)
    _set_arg_bindings(data, "show", [{"name": "x", "kind": "param"}, {"name": "z", "kind": "param"}])

    with pytest.raises(ValueError, match=r"Task 'show' .*gives no value for parameters \['z'\]"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    ("build", "error"),
    [
        pytest.param(
            lambda n: show.expand_kwargs([{"x": 1, "w": 2}]), r"unknown parameters \['w'\]", id="unknown-key"
        ),
        pytest.param(
            lambda n: show.partial(y=1).expand_kwargs([{"x": 1, "y": 2}]),
            r"passes \['y'\], which partial\(\) already sets",
            id="strict-overlap",
        ),
    ],
)
def test_a_literal_expand_kwargs_dict_is_checked_against_the_signature(build, error):
    data = _serialize_mapped(build)
    _set_arg_bindings(data, "show", [{"name": "x", "kind": "param"}, {"name": "y", "kind": "param"}])

    with pytest.raises(ValueError, match=error):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_kwargs_binding_takes_any_expand_kwargs_key():
    data = _serialize_mapped(lambda n: show.expand_kwargs([{"x": 1, "w": 2}]))
    _set_arg_bindings(data, "show", [{"name": "x", "kind": "param"}, {"kind": "kwargs"}])

    check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_literal_expand_value_that_is_not_a_list_or_dict_is_rejected():
    data = _serialize_mapped(lambda n: show.expand(x=[1, 2]))
    for encoded in data["dag"]["tasks"]:
        if encoded[Encoding.VAR]["task_id"] == "show":
            encoded[Encoding.VAR]["op_kwargs_expand_input"]["value"][Encoding.VAR]["x"] = 5

    with pytest.raises(ValueError, match="expand argument 'x' is a literal of type int"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_mapped_task_inside_a_mapped_task_group_is_rejected():
    """A Python Dag cannot build this, since the Task SDK refuses it when the task is created."""

    @task_group
    def group(n):
        show.expand(x=[1, 2])

    with mock.patch.object(MappedOperator, "get_closest_mapped_task_group", autospec=True, return_value=None):
        with DAG("d") as dag:
            group.expand(n=[1, 2])

    with pytest.raises(ValueError, match="'group.show' is mapped inside the mapped task group 'group'"):
        _check(dag)


def test_param_names_are_not_checked_when_an_upstream_output_decides_the_expand_kwargs_keys():
    data = _serialize_mapped(lambda n: show.partial(y=1).expand_kwargs(n.map(inc)))
    _set_arg_bindings(data, "show", [{"name": "x", "kind": "param"}, {"name": "z", "kind": "param"}])

    check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_mapped_task_can_expand_over_a_task_of_its_own_loop():
    @task_group
    def body():
        show.expand(x=nums())

    with DAG("d") as dag:
        create_loop(body, max_iterations=2)

    _check(dag)


def _serialize_group_reader(expand) -> dict:
    with DAG("d") as dag:

        @task_group
        def tg(country, city=None):
            show(country)

        expand(tg)
    return DagSerialization.to_dict(dag)


def _read_group_arg(group_id: str, key: str) -> list[dict]:
    return [{"name": "x", "kind": "param", "group_arg": {"group_id": group_id, "key": key}}]


@pytest.mark.parametrize(
    ("expand", "entries", "error"),
    [
        pytest.param(
            lambda tg: tg.expand(country=[1, 2]),
            _read_group_arg("other", "country"),
            "'tg.show' parameter 'x' reads an argument of a mapped task group the task is not inside",
            id="unknown-group",
        ),
        pytest.param(
            lambda tg: tg.expand(country=[1, 2]),
            _read_group_arg("tg", "city"),
            "'tg' expand\\(\\) gives no value for 'city', which Task 'tg.show' parameter 'x' reads",
            id="expand-lacks-key",
        ),
        pytest.param(
            lambda tg: tg.expand_kwargs([{"country": 1, "city": "a"}, {"country": 2}]),
            _read_group_arg("tg", "city"),
            "'tg' expand_kwargs\\(\\) dict gives no value for 'city'",
            id="expand-kwargs-dict-lacks-key",
        ),
        pytest.param(
            lambda tg: tg.expand(country=[1, 2]),
            [{"name": "x", "kind": "param"}],
            "'tg.show' parameter 'x' is a param binding of an unmapped task",
            id="no-group-arg",
        ),
        pytest.param(
            lambda tg: tg.expand(country=[1, 2]),
            [{"name": "x", "kind": "param", "default": 1}],
            "'tg.show' parameter 'x' is a param binding of an unmapped task",
            id="default-only",
        ),
    ],
)
def test_a_param_binding_of_an_unmapped_task_that_no_group_gives_is_rejected(expand, entries, error):
    data = _serialize_group_reader(expand)
    _set_arg_bindings(data, "tg.show", entries)

    with pytest.raises(ValueError, match=error):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_group_arg_of_a_mapped_task_is_rejected():
    data = _serialize_mapped(lambda n: show.expand(x=n))
    _set_arg_bindings(data, "show", [{"name": "x", "kind": "param"}, *_read_group_arg("tg", "z")])

    with pytest.raises(ValueError, match="reads an argument of a mapped task group the task is not inside"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


def test_a_group_member_that_does_not_read_a_map_built_argument_is_rejected():
    data = _serialize_group_reader(lambda tg: tg.expand(country=nums().map(inc), city=["a", "b"]))
    _set_arg_bindings(data, "tg.show", _read_group_arg("tg", "city"))

    with pytest.raises(ValueError, match="'tg.show' must also read 'country' of the mapped task group 'tg'"):
        check_mapped_tasks(data, DagSerialization.from_dict(data))


@pytest.mark.parametrize(
    "entries",
    [
        pytest.param(_read_group_arg("tg", "country"), id="reads-the-map-built-argument"),
        pytest.param([], id="reads-no-group-argument"),
    ],
)
def test_a_group_member_that_reads_every_map_built_argument_or_none_passes(entries):
    data = _serialize_group_reader(lambda tg: tg.expand(country=nums().map(inc), city=["a", "b"]))
    _set_arg_bindings(data, "tg.show", entries)

    check_mapped_tasks(data, DagSerialization.from_dict(data))

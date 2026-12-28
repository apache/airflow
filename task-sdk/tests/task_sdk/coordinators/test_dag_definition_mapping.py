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
"""How the sidecar resolves a Dag definition's mapped task from the Dag its runtime sends."""

from __future__ import annotations

from unittest import mock

import pytest
from uuid6 import uuid7

from airflow.sdk.api.datamodels._generated import TaskArgBinding, TaskInstance
from airflow.sdk.coordinators._dag_definition_mapping import (
    SerializedDagError,
    _reject_map_callable_call,
    resolve_dag_definition_bindings,
)
from airflow.sdk.coordinators._sidecar.jobs.mapping import ArgResolutionError, BindingsMismatchError
from airflow.sdk.execution_time.comms import (
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
)
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

ROWS = {"__type": "xcomref", "__var": {"task_id": "rows", "key": "return_value"}}
MAPPED_ROWS = {
    "__type": "xcomref",
    "__var": {"type": "map", "arg": ROWS["__var"], "callables": ["(r) => r"]},
}


def _build_ti(map_index: int, task_id: str = "load") -> TaskInstance:
    return TaskInstance(
        id=uuid7(),
        task_id=task_id,
        dag_id="d",
        run_id="r",
        try_number=1,
        dag_version_id=uuid7(),
        map_index=map_index,
    )


def _build_dict_of_lists(**arguments) -> dict:
    return {"type": "dict-of-lists", "value": {"__type": "dict", "__var": arguments}}


def _build_list_of_dicts(value) -> dict:
    return {"type": "list-of-dicts", "value": value}


def _build_partial(**values) -> dict:
    return {"op_kwargs": {"__type": "dict", "__var": values}, "op_args": []}


def _build_dag(expand_input: dict, bindings: list[dict], **task) -> dict:
    """A serialized Dag whose task ``load`` expands over *expand_input*, as a Dag definition writes it."""
    load = {
        "task_id": "load",
        "_is_mapped": True,
        "_expand_input_attr": "op_kwargs_expand_input",
        "op_kwargs_expand_input": expand_input,
        "_arg_bindings": bindings,
        **task,
    }
    return {
        "tasks": [
            {"__type": "operator", "__var": {"task_id": "rows"}},
            {"__type": "operator", "__var": load},
        ],
        "task_group": {
            "_group_id": None,
            "children": {"rows": ["operator", "rows"], "load": ["operator", "load"]},
        },
    }


@pytest.fixture
def rows(mock_supervisor_comms):
    """Answer the reads of the ``rows`` task, which holds one dict or value per map index."""
    values = {"rows": [{"path": "a.csv"}, {"path": "b.csv", "min": 10}]}

    def respond(msg):
        match msg:
            case GetXCom(task_id=task_id) if task_id in values:
                return XComResult(key=msg.key, value=values[task_id])
            case GetXComCount(task_id=task_id) if task_id in values:
                return XComCountResponse(len=len(values[task_id]))
            case GetXComSequenceItem(task_id=task_id, offset=offset) if task_id in values:
                return XComSequenceIndexResult(root=values[task_id][offset])
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = respond
    return values


def _resolve(make_ti_context, map_index: int, bindings: list[dict], dag: dict, task_id: str = "load"):
    ti_context = make_ti_context(dag_id="d", run_id="r").model_copy(
        update={
            "arg_bindings": [TaskArgBinding.model_validate(b) for b in bindings],
            "expanded_ti_count": 2,
        }
    )
    return resolve_dag_definition_bindings(
        _build_ti(map_index, task_id), ti_context, {"__version": 3, "dag": dag}
    )


def test_a_kwargs_entry_spreads_this_indexs_dict(rows, make_ti_context):
    bindings = [{"name": "bucket", "kind": "param"}, {"kind": "kwargs"}]
    dag = _build_dag(
        _build_list_of_dicts(ROWS),
        bindings,
        partial_kwargs=_build_partial(bucket="raw"),
        _disallow_kwargs_override=True,
    )

    assert _resolve(make_ti_context, 1, bindings, dag) == [
        {"name": "bucket", "kind": "literal", "value": "raw"},
        {"name": "**", "kind": "literal", "value": {"path": "b.csv", "min": 10}, "spread": True},
    ]


def test_a_spread_dict_may_hold_a_key_partial_sets_for_the_runtime_to_reject(rows, make_ti_context):
    rows["rows"] = [{"path": "a.csv", "bucket": "other"}]
    bindings = [{"name": "bucket", "kind": "param"}, {"kind": "kwargs"}]
    dag = _build_dag(
        _build_list_of_dicts(ROWS),
        bindings,
        partial_kwargs=_build_partial(bucket="raw"),
        _disallow_kwargs_override=True,
    )

    resolved = _resolve(make_ti_context, 0, bindings, dag)

    assert resolved[1]["value"] == {"path": "a.csv", "bucket": "other"}


def test_a_kwargs_entry_over_map_leaves_the_callables_to_the_runtime(rows, make_ti_context):
    bindings = [{"kind": "kwargs"}]
    dag = _build_dag(_build_list_of_dicts(MAPPED_ROWS), bindings)

    assert _resolve(make_ti_context, 0, bindings, dag) == [
        {"name": "**", "kind": "literal", "value": {"path": "a.csv"}, "spread": True, "apply_map": True}
    ]


_PATH = {"name": "path", "kind": "param"}
_MINIMUM = {"name": "minimum", "kind": "param", "default": 0}
_NO_MINIMUM = {"name": "minimum", "kind": "param", "default": None}
_BUCKET = {"name": "bucket", "kind": "param"}


@pytest.mark.parametrize(
    ("bindings", "strict", "expected"),
    [
        pytest.param(
            [_PATH, _MINIMUM, _BUCKET],
            True,
            [
                {
                    "name": "path",
                    "kind": "literal",
                    "value": {"path": "a.csv"},
                    "apply_map": True,
                    "kwarg": "path",
                },
                {
                    "name": "minimum",
                    "kind": "literal",
                    "value": {"path": "a.csv"},
                    "apply_map": True,
                    "kwarg": "minimum",
                    "fallback": 0,
                },
                {"name": "bucket", "kind": "literal", "value": "raw"},
            ],
            id="a-default-and-a-partial-value-under-strict",
        ),
        pytest.param(
            [_PATH, _NO_MINIMUM, _BUCKET],
            False,
            [
                {
                    "name": "path",
                    "kind": "literal",
                    "value": {"path": "a.csv"},
                    "apply_map": True,
                    "kwarg": "path",
                },
                {
                    "name": "minimum",
                    "kind": "literal",
                    "value": {"path": "a.csv"},
                    "apply_map": True,
                    "kwarg": "minimum",
                    "fallback": None,
                },
                {
                    "name": "bucket",
                    "kind": "literal",
                    "value": {"path": "a.csv"},
                    "apply_map": True,
                    "kwarg": "bucket",
                    "fallback": "raw",
                },
            ],
            id="a-null-default-and-a-replaceable-partial-value",
        ),
    ],
)
def test_a_dict_that_map_builds_is_picked_apart_by_the_runtime(
    rows, make_ti_context, bindings, strict, expected
):
    dag = _build_dag(
        _build_list_of_dicts(MAPPED_ROWS),
        bindings,
        partial_kwargs=_build_partial(bucket="raw"),
        _disallow_kwargs_override=strict,
    )

    assert _resolve(make_ti_context, 0, bindings, dag) == expected


def test_a_dict_over_a_dict_expansion_gives_its_pair_to_the_runtime(rows, make_ti_context):
    rows["rows"] = {"k1": "v1", "k2": "v2"}
    bindings = [{"name": "entry", "kind": "param"}]
    dag = _build_dag(_build_dict_of_lists(entry=MAPPED_ROWS), bindings)

    assert _resolve(make_ti_context, 1, bindings, dag) == [
        {"name": "entry", "kind": "literal", "value": ["k2", "v2"], "apply_map": True}
    ]


def test_an_argument_under_an_outermost_map_is_left_to_the_runtime(rows, make_ti_context):
    rows["rows"] = ["a.csv", "b.csv"]
    bindings = [{"name": "path", "kind": "param"}, {"name": "bucket", "kind": "param"}]
    dag = _build_dag(
        _build_dict_of_lists(path=MAPPED_ROWS, bucket=ROWS),
        bindings,
        partial_kwargs=_build_partial(),
    )

    assert _resolve(make_ti_context, 1, bindings, dag) == [
        {"name": "path", "kind": "literal", "value": "a.csv", "apply_map": True},
        {"name": "bucket", "kind": "literal", "value": "b.csv"},
    ]


def test_a_partial_template_stays_literal(rows, make_ti_context):
    rows["rows"] = ["a.csv", "b.csv"]
    bindings = [{"name": "path", "kind": "param"}, {"name": "pattern", "kind": "param"}]
    dag = _build_dag(
        _build_dict_of_lists(path=ROWS),
        bindings,
        partial_kwargs=_build_partial(pattern="{{ ds }}/*.csv"),
    )

    assert _resolve(make_ti_context, 0, bindings, dag)[1] == {
        "name": "pattern",
        "kind": "literal",
        "value": "{{ ds }}/*.csv",
    }


def test_a_mapped_producer_given_to_partial_is_a_sequence(rows, make_ti_context):
    rows["rows"] = [1, 2]
    bindings = [{"name": "path", "kind": "param"}, {"name": "totals", "kind": "param"}]
    dag = _build_dag(
        _build_dict_of_lists(path=["a.csv", "b.csv"]), bindings, partial_kwargs=_build_partial(totals=ROWS)
    )
    dag["tasks"][0]["__var"]["_is_mapped"] = True

    assert _resolve(make_ti_context, 1, bindings, dag) == [
        {"name": "path", "kind": "literal", "value": "b.csv"},
        {"name": "totals", "kind": "sequence", "task_id": "rows"},
    ]


def _build_group_dag(expand_input: dict) -> dict:
    """A serialized Dag with a mapped task group ``group`` around the unmapped task ``group.load``."""
    group = {
        "_group_id": "group",
        "is_mapped": True,
        "expand_input": expand_input,
        "children": {"group.load": ["operator", "group.load"]},
    }
    return {
        "tasks": [
            {"__type": "operator", "__var": {"task_id": "rows"}},
            {"__type": "operator", "__var": {"task_id": "group.load"}},
        ],
        "task_group": {
            "_group_id": None,
            "children": {"rows": ["operator", "rows"], "group": ["taskgroup", group]},
        },
    }


_GROUP_ARG = {"name": "x", "kind": "param", "group_arg": {"group_id": "group", "key": "x"}}
_SCALE = {"name": "scale", "kind": "literal", "value": 3, "from_default": True}


@pytest.mark.parametrize(
    ("argument", "value", "extra"),
    [
        pytest.param(ROWS, "b", {}, id="plain"),
        pytest.param(MAPPED_ROWS, "b", {"apply_map": True}, id="under-an-outermost-map"),
    ],
)
def test_a_task_group_member_takes_its_groups_argument(rows, make_ti_context, argument, value, extra):
    rows["rows"] = ["a", "b"]
    bindings = [_GROUP_ARG, _SCALE]
    dag = _build_group_dag(_build_dict_of_lists(x=argument))
    dag["tasks"][1]["__var"]["_arg_bindings"] = bindings

    assert _resolve(make_ti_context, 1, bindings, dag, "group.load") == [
        {"name": "x", "kind": "literal", "value": value, **extra},
        _SCALE,
    ]


def test_a_task_group_member_takes_a_key_of_the_dict_that_map_builds(rows, make_ti_context):
    bindings = [_GROUP_ARG, _SCALE]
    dag = _build_group_dag(_build_list_of_dicts(MAPPED_ROWS))
    dag["tasks"][1]["__var"]["_arg_bindings"] = bindings

    assert _resolve(make_ti_context, 1, bindings, dag, "group.load") == [
        {
            "name": "x",
            "kind": "literal",
            "value": {"path": "b.csv", "min": 10},
            "apply_map": True,
            "kwarg": "x",
        },
        _SCALE,
    ]


def test_a_serialized_dag_without_its_document_fails(rows, make_ti_context):
    bindings = [{"name": "path", "kind": "param"}]
    ti_context = make_ti_context(dag_id="d", run_id="r").model_copy(
        update={"arg_bindings": [TaskArgBinding.model_validate(b) for b in bindings]}
    )
    dag = _build_dag(_build_dict_of_lists(path=ROWS), bindings)

    with pytest.raises(SerializedDagError, match="no serialized Dag document"):
        resolve_dag_definition_bindings(_build_ti(0), ti_context, dag)


@pytest.mark.parametrize(
    ("change", "error"),
    [
        pytest.param(
            lambda dag: dag.pop("tasks"), "cannot be rebuilt into the task: KeyError", id="no-tasks"
        ),
        pytest.param(
            lambda dag: dag["tasks"][1]["__var"].pop("op_kwargs_expand_input"),
            "cannot be rebuilt into the task: KeyError",
            id="no-expand-input",
        ),
        pytest.param(
            lambda dag: dag.update(task_group=[]),
            "cannot be rebuilt into the task: TypeError",
            id="task-group-not-a-dict",
        ),
        pytest.param(lambda dag: dag["tasks"].pop(), "Task 'load' is not in the Dag", id="no-task"),
        pytest.param(
            lambda dag: dag["tasks"][1]["__var"].update(
                op_kwargs_expand_input=_build_dict_of_lists(path={"__type": "set", "__var": []})
            ),
            "unsupported type 'set'",
            id="unsupported-value",
        ),
    ],
)
def test_a_serialized_dag_that_cannot_be_rebuilt_is_a_mismatch(rows, make_ti_context, change, error):
    bindings = [{"name": "path", "kind": "param"}]
    dag = _build_dag(_build_dict_of_lists(path=ROWS), bindings)
    change(dag)

    with pytest.raises(BindingsMismatchError, match=error):
        _resolve(make_ti_context, 0, bindings, dag)


@pytest.mark.parametrize("name", ["from", "x-y", "ds", "ti", "params", "task_id"])
def test_a_parameter_name_python_cannot_declare_resolves(rows, make_ti_context, name):
    bindings = [{"name": name, "kind": "param"}]
    dag = _build_dag(_build_dict_of_lists(**{name: ["a.csv", "b.csv"]}), bindings)

    assert _resolve(make_ti_context, 1, bindings, dag) == [
        {"name": name, "kind": "literal", "value": "b.csv"}
    ]


def test_a_parameter_name_python_cannot_declare_resolves_from_an_upstream_dict(rows, make_ti_context):
    rows["rows"] = [{"from": "a.csv"}]
    bindings = [{"name": "from", "kind": "param"}]
    dag = _build_dag(_build_list_of_dicts(ROWS), bindings)

    assert _resolve(make_ti_context, 0, bindings, dag) == [
        {"name": "from", "kind": "literal", "value": "a.csv"}
    ]


@pytest.mark.parametrize("index", [1, 10])
def test_a_strict_dict_key_partial_sets_fails_naming_the_stored_parameter(rows, make_ti_context, index):
    names = [f"from_{chr(ord('a') + i)}" for i in range(11)]
    rows["rows"] = [dict.fromkeys(names, "a.csv")]
    bindings = [{"name": name, "kind": "param"} for name in names]
    partial = _build_partial(**{names[index]: "x"})
    dag = _build_dag(_build_list_of_dicts(ROWS), bindings, partial_kwargs=partial)

    with pytest.raises(TypeError, match=f"mapping already partial argument: {names[index]}$"):
        _resolve(make_ti_context, 0, bindings, dag)


def test_an_expand_kwargs_task_without_its_strict_flag_is_strict(rows, make_ti_context):
    bindings = [{"name": "bucket", "kind": "param"}]
    dag = _build_dag(_build_list_of_dicts(MAPPED_ROWS), bindings, partial_kwargs=_build_partial(bucket="raw"))

    assert _resolve(make_ti_context, 0, bindings, dag) == [
        {"name": "bucket", "kind": "literal", "value": "raw"}
    ]


def test_a_spread_dict_that_is_not_json_fails(rows, make_ti_context):
    rows["rows"] = [{"path": float("nan")}]
    bindings = [{"kind": "kwargs"}]
    dag = _build_dag(_build_list_of_dicts(ROWS), bindings)

    with pytest.raises(ArgResolutionError, match="'\\*\\*' is not JSON-serializable"):
        _resolve(make_ti_context, 0, bindings, dag)


@pytest.mark.parametrize(
    ("stored", "declared"),
    [
        pytest.param(_PATH, {"name": "other", "kind": "param"}, id="another-name"),
        pytest.param(_MINIMUM, _NO_MINIMUM, id="another-default"),
        pytest.param(_MINIMUM, {"name": "minimum", "kind": "param"}, id="no-default"),
        pytest.param(
            _PATH, {**_PATH, "group_arg": {"group_id": "group", "key": "path"}}, id="another-group-key"
        ),
    ],
)
def test_bindings_the_serialized_task_does_not_declare_are_a_mismatch(
    rows, make_ti_context, stored, declared
):
    dag = _build_dag(_build_dict_of_lists(path=ROWS), [declared])

    with pytest.raises(BindingsMismatchError, match="do not match"):
        _resolve(make_ti_context, 0, [stored], dag)


_Z = {"name": "z", "kind": "literal", "value": 3}


@pytest.mark.parametrize(
    ("stored", "declared"),
    [
        pytest.param(_Z, {**_Z, "value": 4}, id="another-literal"),
        pytest.param({**_Z, "value": 1}, {**_Z, "value": True}, id="a-bool-for-a-number"),
        pytest.param(
            {"name": "z", "kind": "xcom", "task_id": "a"},
            {"name": "z", "kind": "xcom", "task_id": "b"},
            id="another-upstream",
        ),
    ],
)
def test_an_argument_that_changed_since_parsing_is_a_mismatch(rows, make_ti_context, stored, declared):
    dag = _build_dag(_build_dict_of_lists(path=ROWS), [_PATH, declared])

    with pytest.raises(BindingsMismatchError, match="do not match") as error:
        _resolve(make_ti_context, 0, [_PATH, stored], dag)

    assert "as a string" not in str(error.value)


def test_a_binding_field_this_task_sdk_does_not_know_is_not_a_mismatch(rows, make_ti_context):
    """The Execution API drops the field from the stored bindings, so it is dropped from the declared ones."""
    dag = _build_dag(
        _build_dict_of_lists(path=ROWS),
        [_PATH, {**_Z, "added_later": 1}],
        partial_kwargs=_build_partial(z=3),
    )

    resolved = _resolve(make_ti_context, 0, [_PATH, _Z], dag)

    assert resolved[1] == _Z


def test_a_large_float_the_database_stored_as_an_integer_asks_for_a_string(rows, make_ti_context):
    dag = _build_dag(_build_dict_of_lists(path=ROWS), [_PATH, {**_Z, "value": 1.7234381234567892e18}])

    with pytest.raises(BindingsMismatchError, match="pass that value as a string"):
        _resolve(make_ti_context, 0, [_PATH, {**_Z, "value": 1723438123456789200}], dag)


def test_a_dag_definition_is_resolved_without_the_template_context(rows, make_ti_context):
    dag = _build_dag(_build_dict_of_lists(path=ROWS), [_PATH])

    with mock.patch.object(RuntimeTaskInstance, "get_template_context", autospec=True) as get_context:
        _resolve(make_ti_context, 0, [_PATH], dag)

    get_context.assert_not_called()


def test_a_kwargs_entry_needs_an_expand_kwargs_input(rows, make_ti_context):
    bindings = [_PATH, {"kind": "kwargs"}]

    with pytest.raises(ArgResolutionError, match="needs an expand_kwargs"):
        _resolve(make_ti_context, 0, bindings, _build_dag(_build_dict_of_lists(path=ROWS), bindings))


@pytest.mark.parametrize(
    ("map_index", "bindings", "expand_input", "error"),
    [
        pytest.param(
            5,
            [{"kind": "kwargs"}],
            _build_list_of_dicts(MAPPED_ROWS),
            "has no item at map index 5",
            id="index-past-the-end",
        ),
        pytest.param(
            0,
            [{"name": "x", "kind": "param"}],
            _build_dict_of_lists(
                x={
                    "__type": "xcomref",
                    "__var": {
                        "type": "zip",
                        "args": [{"type": "map", "arg": ROWS["__var"], "callables": ["f"]}],
                    },
                }
            ),
            "'map' that is not outermost",
            id="inner-map",
        ),
        pytest.param(
            0,
            [{"name": "x", "kind": "param"}],
            _build_dict_of_lists(
                x={"__type": "xcomref", "__var": {"task_id": "gone", "key": "return_value"}}
            ),
            "Task 'gone' is not in the Dag",
            id="missing-upstream",
        ),
    ],
)
def test_an_argument_with_no_value_fails(rows, make_ti_context, map_index, bindings, expand_input, error):
    with pytest.raises(ArgResolutionError, match=error):
        _resolve(make_ti_context, map_index, bindings, _build_dag(expand_input, bindings))


def _add_other_task(dag: dict) -> dict:
    """Add the unmapped task ``other`` beside ``rows`` and ``load``."""
    dag["tasks"].append({"__type": "operator", "__var": {"task_id": "other"}})
    dag["task_group"]["children"]["other"] = ["operator", "other"]
    return dag


OTHER = {"__type": "xcomref", "__var": {"task_id": "other", "key": "return_value"}}


def _build_source(kind: str, *args: dict, **extra) -> dict:
    return {
        "__type": "xcomref",
        "__var": {"type": kind, "args": [arg["__var"] for arg in args], **extra},
    }


@pytest.mark.parametrize(
    ("keys", "expected"),
    [
        pytest.param(("a", "b"), {"a": "y", "b": 1}, id="a-then-b"),
        pytest.param(("b", "a"), {"a": "x", "b": 2}, id="b-then-a"),
    ],
)
def test_a_cross_product_follows_the_key_order_the_dag_was_written_in(rows, make_ti_context, keys, expected):
    sources = {"a": ["x", "y"], "b": [1, 2]}
    bindings = [{"name": "a", "kind": "param"}, {"name": "b", "kind": "param"}]
    dag = _build_dag(_build_dict_of_lists(**{key: sources[key] for key in keys}), bindings)

    resolved = _resolve(make_ti_context, 2, bindings, dag)

    assert {binding["name"]: binding["value"] for binding in resolved} == expected


@pytest.mark.parametrize(
    ("source", "map_index", "expected"),
    [
        pytest.param(_build_source("zip", ROWS, OTHER), 1, ["b", "q"], id="zip"),
        pytest.param(_build_source("concat", ROWS, OTHER), 2, "p", id="concat"),
    ],
)
def test_a_zip_and_a_concat_of_upstream_tasks_resolve_as_python_does(
    rows, make_ti_context, source, map_index, expected
):
    rows["rows"], rows["other"] = ["a", "b"], ["p", "q"]
    bindings = [{"name": "item", "kind": "param"}]
    dag = _add_other_task(_build_dag(_build_dict_of_lists(item=source), bindings))

    assert _resolve(make_ti_context, map_index, bindings, dag) == [
        {"name": "item", "kind": "literal", "value": expected}
    ]


def test_a_zip_pads_its_shorter_source_with_the_fill_value(rows, make_ti_context):
    rows["rows"], rows["other"] = ["a", "b"], ["p"]
    bindings = [{"name": "pair", "kind": "param"}]
    dag = _add_other_task(
        _build_dag(_build_dict_of_lists(pair=_build_source("zip", ROWS, OTHER, fillvalue="-")), bindings)
    )

    assert _resolve(make_ti_context, 1, bindings, dag) == [
        {"name": "pair", "kind": "literal", "value": ["b", "-"]}
    ]


def test_a_map_callable_is_never_run_in_the_sidecar():
    with pytest.raises(ArgResolutionError, match="runs in the runtime"):
        _reject_map_callable_call("a")


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(MAPPED_ROWS, id="map"),
        pytest.param(_build_source("zip", ROWS, ROWS), id="zip"),
        pytest.param(_build_source("concat", ROWS, ROWS), id="concat"),
    ],
)
def test_a_whole_map_zip_or_concat_result_in_partial_is_a_mismatch(rows, make_ti_context, value):
    """The Dag processor refuses it, so only a Dag document it never checked gets here."""
    bindings = [_PATH, {"name": "extra", "kind": "param"}]
    dag = _build_dag(_build_dict_of_lists(path=ROWS), bindings, partial_kwargs=_build_partial(extra=value))

    with pytest.raises(SerializedDagError, match="'extra' receives a whole map\\(\\), zip\\(\\) or concat"):
        _resolve(make_ti_context, 0, bindings, dag)


_LOOP_ROWS = {"__type": "xcomref", "__var": {"task_id": "loop.rows", "key": "return_value"}}


def _put_rows_in_a_loop(dag: dict) -> dict:
    """Move the task ``rows`` of *dag* into the loop ``loop``, as ``loop.rows``."""
    dag["tasks"][0]["__var"]["task_id"] = "loop.rows"
    children = dag["task_group"]["children"]
    del children["rows"]
    children["loop"] = [
        "taskgroup",
        {
            "_group_id": "loop",
            "loop": {
                "max_iterations": 3,
                "has_until": False,
                "terminal_task_id": "loop.rows",
                "gate_task_id": "loop.gate",
            },
            "children": {"loop.rows": ["operator", "loop.rows"]},
        },
    ]
    return dag


def test_a_loop_task_given_to_partial_is_a_sequence(rows, make_ti_context):
    bindings = [{"name": "path", "kind": "param"}, {"name": "totals", "kind": "param"}]
    dag = _build_dag(
        _build_dict_of_lists(path=["a.csv", "b.csv"]),
        bindings,
        partial_kwargs=_build_partial(totals=_LOOP_ROWS),
    )

    assert _resolve(make_ti_context, 1, bindings, _put_rows_in_a_loop(dag)) == [
        {"name": "path", "kind": "literal", "value": "b.csv"},
        {"name": "totals", "kind": "sequence", "task_id": "loop.rows"},
    ]


def test_a_task_group_member_reading_a_loop_task_gets_a_sequence(rows, make_ti_context):
    totals = {"name": "totals", "kind": "xcom", "task_id": "loop.rows"}
    bindings = [_GROUP_ARG, totals]
    dag = _build_group_dag(_build_dict_of_lists(x=["a", "b"]))
    dag["tasks"][1]["__var"]["_arg_bindings"] = bindings

    assert _resolve(make_ti_context, 1, bindings, _put_rows_in_a_loop(dag), "group.load") == [
        {"name": "x", "kind": "literal", "value": "b"},
        {"name": "totals", "kind": "sequence", "task_id": "loop.rows"},
    ]

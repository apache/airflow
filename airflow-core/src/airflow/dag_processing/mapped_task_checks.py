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
Check the mapped tasks of a Dag a language SDK serialized.

The Dag processor reads the serialized Dag into the shared mapped task nodes and applies the same rules a
Python Dag gets, so every language gets the same errors (ADR-0016, decision 4).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any

from airflow._shared.dagnode.mapping.nodes import (
    REF_TYPES,
    Concat,
    ExpandValue,
    ForeignTask,
    Map,
    NestedRefs,
    Node,
    Ref,
    Value,
    XComRef,
    Zip,
)
from airflow._shared.dagnode.mapping.rules import (
    build_group_arg_outside_error,
    check_expand_kwargs_dict,
    check_expand_trigger_rule,
    check_foreign_expand,
    check_foreign_task,
    check_group_arg_key,
    check_mapped_parameters,
    check_trigger_rule,
    prevent_duplicates,
)
from airflow.serialization.definitions.mappedoperator import is_mapped
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import BaseSerialization

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.serialized_objects import SerializedOperator


def check_mapped_tasks(data: dict[str, Any], dag: SerializedDAG) -> None:
    """
    Raise ``ValueError`` or ``TypeError`` for a task argument no binding can deliver to a language SDK runtime.

    *dag* is *data* deserialized.
    """
    group_inputs = {
        group_id: _read_expand_input(expand_input, dag)
        for group_id, expand_input in _iter_mapped_group_inputs(data["dag"]["task_group"])
    }
    for encoded in data["dag"]["tasks"]:
        task = encoded[Encoding.VAR]
        op = dag.get_task(task["task_id"])
        _check_group_trigger_rule(op)
        _check_not_mapped_in_mapped_group(task, op)
        _check_param_sources(task, op, group_inputs)
        _check_group_map_reads(task, op, group_inputs)
        if (foreign := _read_foreign_task(task, op, dag)) is None:
            continue
        _check_partial_overlap(task, foreign)
        _check_upstream_trigger_rule(op, foreign)
        _check_param_bindings(task, foreign)
        check_foreign_task(foreign)
    for group_id, expand in group_inputs.items():
        check_foreign_expand(
            expand, f"Mapped task group {group_id!r}", _get_group_ids(dag.task_group_dict[group_id])
        )


def _read_foreign_task(
    task: dict[str, Any], op: SerializedOperator, dag: SerializedDAG
) -> ForeignTask | None:
    """Return ``None`` for an unmapped task with no arg bindings, which has nothing to check."""
    label = f"Task {op.task_id!r}"
    group_ids = _get_group_ids(op)
    if not task.get("_is_mapped"):
        if args := _read_binding_args(task, dag):
            return ForeignTask(label, args, group_ids=group_ids)
        return None
    expand = _read_expand_input(task[task.get("_expand_input_attr", "expand_input")], dag)
    partial = {
        name: _read_node(value, dag)
        for name, value in _iter_dict_items((task.get("partial_kwargs") or {}).get("op_kwargs"))
    }
    strict = task.get("_disallow_kwargs_override", True)
    return ForeignTask(label, partial, expand, strict=strict, group_ids=group_ids)


def _check_group_trigger_rule(op: SerializedOperator) -> None:
    if op.task_group is not None and is_mapped(op.task_group):
        check_trigger_rule(op.trigger_rule, where=f"the mapped task group {op.task_group.group_id!r}")


def _check_not_mapped_in_mapped_group(task: dict[str, Any], op: SerializedOperator) -> None:
    if task.get("_is_mapped") and (group := next(op.iter_mapped_task_groups(), None)) is not None:
        raise ValueError(
            f"Task {op.task_id!r} is mapped inside the mapped task group {group.group_id!r}; a task "
            "inside a mapped task group cannot be mapped again"
        )


def _check_partial_overlap(task: dict[str, Any], foreign: ForeignTask) -> None:
    if task.get("_expand_input_attr") == "op_kwargs_expand_input" and isinstance(foreign.expand, Mapping):
        prevent_duplicates(foreign.args, foreign.expand, fail_reason="mapping already partial")


def _check_upstream_trigger_rule(op: SerializedOperator, foreign: ForeignTask) -> None:
    if foreign.expand is not None:
        method = "expand" if isinstance(foreign.expand, Mapping) else "expand_kwargs"
        check_expand_trigger_rule(op.trigger_rule, foreign.expand, where=f"a task using {method!r}")


def _check_param_sources(
    task: dict[str, Any], op: SerializedOperator, group_inputs: Mapping[str, ExpandValue]
) -> None:
    """
    Raise ``ValueError`` for a ``param`` binding that reads a mapped task group argument it cannot get.

    An unmapped task has no expand input, so each of its ``param`` bindings must read such an argument.
    """
    enclosing = {group.group_id for group in op.iter_mapped_task_groups()}
    for entry in task.get("_arg_bindings") or ():
        if entry.get("kind") != "param":
            continue
        reader = f"Task {op.task_id!r} parameter {entry['name']!r}"
        if (group_arg := entry.get("group_arg")) is None:
            if not task.get("_is_mapped"):
                raise ValueError(
                    f"{reader} is a param binding of an unmapped task, but reads no mapped task group "
                    "argument; bind it as a literal or an xcom instead"
                )
            continue
        group_id = group_arg["group_id"]
        if group_id not in enclosing or group_id not in group_inputs:
            raise build_group_arg_outside_error(reader)
        check_group_arg_key(reader, group_id, group_arg["key"], group_inputs[group_id])


def _check_group_map_reads(
    task: dict[str, Any], op: SerializedOperator, group_inputs: Mapping[str, ExpandValue]
) -> None:
    """
    Raise ``ValueError`` for a task that reads a mapped task group, but not every argument ``map()`` builds.

    Python resolves every argument of the group first, so a ``map()`` callable that skips an instance skips
    the task. A runtime runs only the ``map()`` callables of the arguments the task reads.
    """
    read: dict[str, set[str]] = {}
    for entry in task.get("_arg_bindings") or ():
        if (group_arg := entry.get("group_arg")) is not None:
            read.setdefault(group_arg["group_id"], set()).add(group_arg["key"])
    for group_id, keys in read.items():
        if not isinstance(expand := group_inputs.get(group_id), Mapping):
            continue
        for key, node in expand.items():
            if isinstance(node, Map) and key not in keys:
                raise ValueError(
                    f"Task {op.task_id!r} must also read {key!r} of the mapped task group {group_id!r}, "
                    "because map() builds it and may skip an instance"
                )


def _check_param_bindings(task: dict[str, Any], foreign: ForeignTask) -> None:
    """
    Raise ``ValueError`` for a ``param`` binding whose value neither ``partial()`` nor ``expand()`` gives.

    A ``param`` with a ``default`` gets its value elsewhere. A task with a ``kwargs`` binding may get any
    parameter from its dict. Each literal ``expand_kwargs()`` dict is checked on its own, since it
    creates its own task instance. A dict that an upstream output gives is not known until run time.
    """
    if foreign.expand is None:
        return
    entries = task.get("_arg_bindings") or ()
    takes_kwargs = any(entry.get("kind") == "kwargs" for entry in entries)
    required = (
        []
        if takes_kwargs
        else [entry["name"] for entry in entries if entry.get("kind") == "param" and "default" not in entry]
    )
    if isinstance(foreign.expand, Mapping):
        check_mapped_parameters(foreign.label, required, {*foreign.expand, *foreign.args})
        return
    if isinstance(foreign.expand, REF_TYPES):
        return
    parameters = None if takes_kwargs or not entries else [entry["name"] for entry in entries]
    for item in foreign.expand:
        if isinstance(item, Mapping):
            check_expand_kwargs_dict(
                foreign.label,
                item,
                parameters=parameters,
                required=required,
                partial=foreign.args,
                strict=foreign.strict,
            )


def _read_binding_args(task: dict[str, Any], dag: SerializedDAG) -> dict[str, Node]:
    args: dict[str, Node] = {}
    for entry in task.get("_arg_bindings") or ():
        match entry.get("kind"):
            case "xcom" | "sequence":
                args[entry["name"]] = _read_plain_ref(entry["task_id"], "return_value", dag)
            case "literal":
                args[entry["name"]] = Value(entry.get("value"))
    return args


def _read_expand_input(expand_input: dict[str, Any], dag: SerializedDAG) -> ExpandValue:
    value = expand_input["value"]
    if expand_input["type"] == "dict-of-lists":
        return {name: _read_node(item, dag) for name, item in _iter_dict_items(value)}
    if _is_xcom_ref(value):
        return _read_ref(value[Encoding.VAR], dag)
    return [
        _read_ref(item[Encoding.VAR], dag)
        if _is_xcom_ref(item)
        else {name: _read_node(entry, dag) for name, entry in _iter_dict_items(item)}
        for item in value
    ]


def _read_node(value: Any, dag: SerializedDAG) -> Node:
    return _find_refs(value, dag) or Value(BaseSerialization.deserialize(value))


def _find_refs(value: Any, dag: SerializedDAG) -> Node | None:
    if _is_xcom_ref(value):
        return _read_ref(value[Encoding.VAR], dag)
    if isinstance(value, dict):
        items = list(dict(_iter_dict_items(value)).values())
    elif isinstance(value, list):
        items = value
    else:
        return None
    refs = tuple(ref for ref in (_find_refs(item, dag) for item in items) if ref is not None)
    return NestedRefs(refs) if refs else None


def _read_ref(ref: dict[str, Any], dag: SerializedDAG) -> Ref:
    match ref.get("type"):
        case "map":
            return Map(_read_ref(ref["arg"], dag))
        case "zip":
            fillvalue = _read_node(ref["fillvalue"], dag) if "fillvalue" in ref else None
            return Zip(tuple(_read_ref(arg, dag) for arg in ref["args"]), fillvalue)
        case "concat":
            return Concat(tuple(_read_ref(arg, dag) for arg in ref["args"]))
    return _read_plain_ref(ref["task_id"], ref["key"], dag)


def _read_plain_ref(task_id: str, key: str, dag: SerializedDAG) -> XComRef:
    producer = dag.get_task(task_id)
    return XComRef(
        task_id,
        key,
        needs_expansion=producer.get_needs_expansion(),
        is_mapped=producer.is_mapped,
        group_ids=_get_group_ids(producer),
    )


def _get_group_ids(op: Any) -> tuple[str | None, ...]:
    return tuple(group.group_id for group in op.iter_mapped_task_groups())


def _iter_mapped_group_inputs(group: dict[str, Any]) -> Iterator[tuple[str, dict[str, Any]]]:
    for child_id, (kind, child) in group["children"].items():
        if kind != "taskgroup":
            continue
        if child.get("is_mapped") and (expand_input := child.get("expand_input")) is not None:
            yield child_id, expand_input
        yield from _iter_mapped_group_inputs(child)


def _iter_dict_items(value: Any) -> Iterator[tuple[str, Any]]:
    if isinstance(value, dict) and value.get(Encoding.TYPE) == "dict":
        value = value[Encoding.VAR]
    if isinstance(value, dict):
        yield from value.items()


def _is_xcom_ref(value: Any) -> bool:
    return isinstance(value, dict) and value.get(Encoding.TYPE) == "xcomref"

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
The rules a mapped task's arguments must follow.

The general rules hold for every mapped task. The foreign rules hold only for a task that runs in a
language SDK runtime, which receives its arguments as bindings rather than as Python objects
(ADR-0016, decision 4).
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Iterator, Mapping
from typing import Any, Literal, TypeGuard

from .nodes import (
    REF_TYPES,
    RETURN_VALUE_KEY,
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


def is_ref(value: Any) -> TypeGuard[Ref]:
    return isinstance(value, REF_TYPES)


def iter_xcom_refs(node: Node | ExpandValue) -> Iterator[XComRef]:
    """Yield every upstream output that *node* reads, at any depth."""
    match node:
        case XComRef():
            yield node
        case Map():
            yield from iter_xcom_refs(node.arg)
        case Zip() | Concat():
            for arg in node.args:
                yield from iter_xcom_refs(arg)
        case NestedRefs():
            for ref in node.refs:
                yield from iter_xcom_refs(ref)
        case Value():
            return
        case Mapping():
            for value in node.values():
                yield from iter_xcom_refs(value)
        case _:
            for item in node:
                yield from iter_xcom_refs(item)


def check_return_value_keys(value: Node | ExpandValue) -> None:
    """Raise ``ValueError`` if *value* maps over an upstream output read by a custom XCom key."""
    for ref in iter_xcom_refs(value):
        if ref.key != RETURN_VALUE_KEY:
            raise ValueError(f"cannot map over XCom with custom key {ref.key!r} from {ref.name}")


def prevent_duplicates(kwargs1: Collection[str], kwargs2: Collection[str], *, fail_reason: str) -> None:
    """
    Ensure *kwargs1* and *kwargs2* do not share a key.

    :raises TypeError: If they do.
    """
    duplicated_keys = set(kwargs1).intersection(kwargs2)
    if not duplicated_keys:
        return
    if len(duplicated_keys) == 1:
        raise TypeError(f"{fail_reason} argument: {duplicated_keys.pop()}")
    raise TypeError(f"{fail_reason} arguments: {', '.join(sorted(duplicated_keys))}")


def is_task_generated_mapping_refused(trigger_rule: str | None) -> bool:
    """Whether a task with *trigger_rule* cannot take its mapping or iteration from an upstream output."""
    return trigger_rule == "always"


def check_trigger_rule(trigger_rule: str | None, *, where: str, noun: str = "mapping") -> None:
    """Raise ``ValueError`` if a task with *trigger_rule* takes its *noun* from an upstream output in *where*."""
    if is_task_generated_mapping_refused(trigger_rule):
        raise ValueError(f"Task-generated {noun} within {where} is not allowed with trigger rule 'always'.")


def check_expand_trigger_rule(
    trigger_rule: str | None, value: ExpandValue, *, where: str, noun: str = "mapping"
) -> None:
    """
    Raise ``ValueError`` if a task with *trigger_rule* takes its *noun* from an upstream output in *value*.

    For ``expand()`` that is an argument that is an upstream output. For ``expand_kwargs()`` only a literal
    dict holding one counts, not an upstream output in place of the list or of one of its dicts.
    """
    if isinstance(value, Mapping):
        takes_upstream = any(is_ref(node) for node in value.values())
    elif isinstance(value, REF_TYPES):
        takes_upstream = False
    else:
        takes_upstream = any(
            isinstance(item, Mapping) and any(is_ref(node) for node in item.values()) for item in value
        )
    if takes_upstream:
        check_trigger_rule(trigger_rule, where=where, noun=noun)


def check_mapped_parameters(label: str, required: Iterable[str], given: Collection[str]) -> None:
    """Raise ``ValueError`` for a parameter in *required*, which has no default, that *given* lacks."""
    if missing := [name for name in required if name not in given]:
        raise ValueError(
            f"{label} mapping gives no value for parameters {missing}, which have no default; "
            "set them in partial() or expand()"
        )


def check_expand_kwargs_dict(
    label: str,
    keys: Collection[str],
    *,
    parameters: Collection[str] | None,
    required: Iterable[str],
    partial: Collection[str],
    strict: bool,
) -> None:
    """
    Raise ``ValueError`` for a literal ``expand_kwargs()`` dict that cannot create a task instance.

    Each dict creates its own task instance, so each one must give every required parameter that
    ``partial()`` does not. *parameters* is ``None`` when the task takes any keyword.
    """
    if parameters is not None and (unknown := set(keys).difference(parameters)):
        raise ValueError(f"{label} expand_kwargs() dict passes unknown parameters {sorted(unknown)}")
    if strict and (overridden := set(keys).intersection(partial)):
        raise ValueError(
            f"{label} expand_kwargs() dict passes {sorted(overridden)}, which partial() already sets; "
            "pass strict=False to let the dict override them"
        )
    check_mapped_parameters(f"{label} expand_kwargs() dict", required, {*keys, *partial})


def build_group_arg_outside_error(reader: str) -> ValueError:
    """Return the error for *reader*, which reads an argument of a mapped task group the task is not inside."""
    return ValueError(
        f"{reader} reads an argument of a mapped task group the task is not inside; only a task in that "
        "group can read it"
    )


def check_group_arg_key(reader: str, group_id: str, key: str, expand: ExpandValue) -> None:
    """
    Raise ``ValueError`` if *expand*, the expand input of mapped task group *group_id*, may lack *key*.

    A key that an upstream output gives is not known until run time.
    """
    if isinstance(expand, Mapping):
        if key not in expand:
            raise ValueError(
                f"Mapped task group {group_id!r} expand() gives no value for {key!r}, which {reader} reads"
            )
        return
    if isinstance(expand, REF_TYPES):
        return
    if any(isinstance(item, Mapping) and key not in item for item in expand):
        raise ValueError(
            f"Mapped task group {group_id!r} expand_kwargs() dict gives no value for {key!r}, which {reader} reads"
        )


def check_foreign_task(task: ForeignTask) -> None:
    """Raise ``ValueError`` for an argument of *task* that no binding can deliver to a language SDK runtime."""
    for name, node in task.args.items():
        _check_whole(node, f"{task.label} argument {name!r}", task.group_ids)
    if task.expand is None:
        return
    check_foreign_expand(task.expand, task.label, task.group_ids)
    if task.strict or not _expands_kwargs_over_upstream(task.expand):
        return
    for name, node in task.args.items():
        if isinstance(node, XComRef) and node.needs_expansion:
            raise ValueError(
                f"{task.label} argument {name!r} falls back to the whole output of the mapped task "
                f"{node.task_id!r} when an expand_kwargs() mapping lacks it, which no binding can carry; "
                "use strict=True or read it from an unmapped task"
            )


def check_foreign_expand(value: ExpandValue, label: str, group_ids: tuple[str | None, ...] = ()) -> None:
    """Raise ``ValueError`` for an expand input of *label* that no binding can deliver to a language SDK runtime."""
    if isinstance(value, Mapping):
        for name, node in value.items():
            item_label = f"{label} expand argument {name!r}"
            if isinstance(node, Value) and not isinstance(node.value, (list, tuple, dict)):
                raise ValueError(
                    f"{item_label} is a literal of type {type(node.value).__name__}; expand() takes a "
                    "list, a dict, or an upstream output"
                )
            _check_expand_value(node, item_label)
        return
    if isinstance(value, REF_TYPES):
        _check_expand_value(value, f"{label} expand_kwargs() input")
        return
    for item in value:
        if isinstance(item, REF_TYPES):
            item_label = f"{label} expand_kwargs() item"
            _check_whole(item, item_label, group_ids)
            if isinstance(item, XComRef) and item.needs_expansion:
                raise ValueError(
                    f"{item_label} is the whole output of the mapped task {item.task_id!r}, "
                    "a list rather than a dict"
                )
            continue
        for name, node in item.items():
            if not isinstance(node, Value):
                raise ValueError(
                    f"{label} expand_kwargs() dict passes an upstream output as {name!r}; a literal "
                    "dict cannot hold one, so expand_kwargs() over that upstream's output instead"
                )
            check_json_value(node, f"{label} expand_kwargs() dict value {name!r}")


def check_json_value(node: Node, label: str) -> None:
    """Raise ``ValueError`` unless *node* is a value written in the Dag file that JSON can carry."""
    if isinstance(node, NestedRefs):
        raise ValueError(
            f"{label} received a collection with an upstream task output nested inside it; only a "
            "direct upstream output can cross the language boundary, so pass it as its own argument"
        )
    if not isinstance(node, Value):
        raise ValueError(
            f"{label} received an upstream task output; only a value written in the Dag file is allowed here"
        )
    try:
        json.dumps(node.value, allow_nan=False)
    except (TypeError, ValueError):
        raise ValueError(
            f"{label} received a literal of type {type(node.value).__name__} that is not "
            "JSON-serializable, so it cannot be passed to the foreign runtime; pass it in its JSON form instead"
        )


def _check_whole(node: Node, label: str, group_ids: tuple[str | None, ...]) -> None:
    if not is_ref(node):
        check_json_value(node, label)
        return
    _check_foreign_keys(node, label)
    if not isinstance(node, XComRef):
        raise ValueError(
            f"{label} receives a whole map(), zip() or concat() result; only an expand argument can "
            "use one, so expand over it instead"
        )
    if _is_read_inside_shared_group(group_ids, node.group_ids, producer_is_mapped=node.is_mapped):
        raise ValueError(
            f"{label} reads task {node.task_id!r}, which is mapped again inside the mapped task group "
            "they share; read it from outside that group"
        )


def _check_expand_value(node: Node, label: str) -> None:
    if not is_ref(node):
        check_json_value(node, label)
        return
    _check_foreign_keys(node, label)
    match _find_shape_violation(node):
        case "map":
            raise ValueError(
                f"{label} has a map() inside a zip() or concat(); call map() last, on the zip() or "
                "concat() result"
            )
        case "zip":
            raise ValueError(f"{label} has a zip() inside a zip(); zip every argument in one call")
    for fillvalue in _iter_fillvalues(node):
        check_json_value(fillvalue, f"{label} zip() fillvalue")


def _check_foreign_keys(node: Ref, label: str) -> None:
    for ref in iter_xcom_refs(node):
        if ref.key != RETURN_VALUE_KEY:
            raise ValueError(
                f"{label} references the XCom key {ref.key!r} of task {ref.task_id!r}; only an upstream "
                "task's return value can cross the language boundary, so indexing an output by a custom "
                "key is not supported"
            )


def _find_shape_violation(
    node: Ref, *, outermost: bool = True, in_zip: bool = False
) -> Literal["map", "zip"] | None:
    match node:
        case Map():
            if not outermost:
                return "map"
            operands: tuple[Ref, ...] = (node.arg,)
        case Zip():
            if in_zip:
                return "zip"
            operands = node.args
        case Concat():
            operands = node.args
        case _:
            return None
    in_zip = in_zip or isinstance(node, Zip)
    for operand in operands:
        if violation := _find_shape_violation(operand, outermost=False, in_zip=in_zip):
            return violation
    return None


def _iter_fillvalues(node: Ref) -> Iterator[Node]:
    match node:
        case Map():
            yield from _iter_fillvalues(node.arg)
        case Zip() | Concat():
            if isinstance(node, Zip) and node.fillvalue is not None:
                yield node.fillvalue
            for arg in node.args:
                yield from _iter_fillvalues(arg)


def _is_read_inside_shared_group(
    group_ids: Collection[str | None], producer_group_ids: tuple[str | None, ...], *, producer_is_mapped: bool
) -> bool:
    common = next((i for i, group_id in enumerate(producer_group_ids) if group_id in group_ids), None)
    return common is not None and (common > 0 or producer_is_mapped)


def _expands_kwargs_over_upstream(value: ExpandValue) -> bool:
    if isinstance(value, Mapping):
        return False
    if isinstance(value, REF_TYPES):
        return True
    return any(is_ref(item) for item in value)

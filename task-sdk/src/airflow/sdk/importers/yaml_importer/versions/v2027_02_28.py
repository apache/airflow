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
"""YAML Dag format version 2027-02-28."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from cadwyn_core import RequestInfo, VersionChange, convert_request_to_next_version_for, schema
from pydantic import BaseModel, ConfigDict, model_validator

from airflow.sdk.importers.yaml_importer.models import (
    ARG_KEY,
    CONST_KEY,
    DAG_CALLBACK_KEYS,
    ENVSUB_KEY,
    EXPAND_KEY,
    IMPORT_KEY,
    KEYWORD_KEY,
    TASK_ASSET_IO_KEYS,
    TASK_CALLBACK_KEYS,
    XCOM_KEYS,
    DagDocument,
    Task,
    XComRef,
    is_marker_key,
)

if TYPE_CHECKING:
    from collections.abc import Iterator


class _KeyedXComOperand(BaseModel):
    """The operand of the removed ``{$x: {task: t, key: k}}`` form."""

    model_config = ConfigDict(extra="forbid")

    task: str
    key: str | None = None


def _flatten_task_values(task: Any) -> Any:
    """Flatten XCom references in ``with:`` and ``run:``."""
    if not isinstance(task, dict):
        return task
    return {k: _flatten_xcom_refs(v) if k in ("with", "run") else v for k, v in task.items()}


def _flatten_xcom_refs(value: Any) -> Any:
    """
    Recursively rewrite old XCom ref syntax with new in *value*.

    New containers are built instead of mutating *value*, since YAML anchors can
    share one object between several places in a document.
    """
    if isinstance(value, list):
        return [_flatten_xcom_refs(item) for item in value]
    if not isinstance(value, dict):
        return value
    if len(value) != 1:
        return {k: _flatten_xcom_refs(v) for k, v in value.items()}
    ((marker, operand),) = value.items()
    if marker == CONST_KEY:
        return value
    if marker not in XCOM_KEYS or not isinstance(operand, dict):
        return {marker: _flatten_xcom_refs(operand)}
    if "task" not in operand or not operand.keys() <= {"task", "key"}:
        return value  # Invalid; leave for validation to report.
    if operand.get("key") is None:  # A null key meant the return value.
        return {marker: operand["task"]}
    return {marker: operand["task"], "key": operand["key"]}


class FlattenKeyedXComReference(VersionChange):
    """
    Write a keyed XCom reference as ``{$x: task, key: k}``.

    The key was nested inside the operand as ``{$x: {task: task, key: k}}``
    before. Now it is an option beside the ``$x`` key, as for other markers.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(XComRef).field("target").had(type=str | _KeyedXComOperand),
        schema(XComRef).validator("_reject_nested_target").didnt_exist,
        # It reads XCom targets as task IDs, which the operand above is not. HEAD checks the
        # references after migration.
        schema(DagDocument).validator("_check_refs").didnt_exist,
    )

    @convert_request_to_next_version_for(DagDocument)  # type: ignore[arg-type]
    def flatten_keyed_xcom_reference(request: RequestInfo) -> None:
        body = request.body
        if isinstance(tasks := body.get("tasks"), list):
            body["tasks"] = [_flatten_task_values(task) for task in tasks]
        if isinstance(templates := body.get("templates"), dict):
            body["templates"] = {name: _flatten_task_values(spec) for name, spec in templates.items()}


def _has_arg_marker(value: Any) -> bool:
    """Whether raw *value* uses ``$arg`` at any depth."""
    if isinstance(value, list):
        return any(_has_arg_marker(item) for item in value)
    if not isinstance(value, dict) or CONST_KEY in value:
        return False
    return ARG_KEY in value or any(_has_arg_marker(item) for item in value.values())


def _has_group_item(items: Any) -> bool:
    """Whether raw *items*, a ``tasks:`` list, holds a ``group:`` item."""
    return isinstance(items, list) and any(
        isinstance(item, dict) and "group" in item and "id" not in item for item in items
    )


@model_validator(mode="before")
def _reject_task_groups(cls: type[DagDocument], data: Any) -> Any:
    """Reject ``group:`` items and ``$arg``, which this version does not have."""
    if not isinstance(data, dict):
        return data
    templates = data.get("templates")
    specs = templates.values() if isinstance(templates, dict) else ()
    item_lists = [data.get("tasks"), *(spec.get("tasks") for spec in specs if isinstance(spec, dict))]
    if any(_has_group_item(items) for items in item_lists):
        raise ValueError("task groups need $schema version 2027-02-28 or later")
    if _has_arg_marker(data.get("tasks")) or _has_arg_marker(templates):
        raise ValueError("$arg needs $schema version 2027-02-28 or later")
    return data


class AddTaskGroups(VersionChange):
    """
    Group tasks with ``group:`` items, and read a group's arguments with ``$arg``.

    A document of an older version that uses either is rejected, instead of
    failing with an error that describes a syntax its version never had.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(DagDocument).validator(_reject_task_groups).existed,
    )


def _is_mapping_value(value: Any) -> bool:
    return isinstance(value, dict) and (EXPAND_KEY in value or KEYWORD_KEY in value)


@model_validator(mode="before")
def _reject_task_mapping(cls: type[Task], data: Any) -> Any:
    """Reject ``$expand`` and ``{$: expand}``, which this version does not have."""
    if not isinstance(data, dict):
        return data
    # Head's own validator may already have moved the $expand key to the task.
    if EXPAND_KEY in data or any(
        isinstance(args := data.get(name), dict)
        and (EXPAND_KEY in args or any(_is_mapping_value(v) for v in args.values()))
        for name in ("with", "run")
    ):
        raise ValueError("task mapping ($expand) needs $schema version 2027-02-28 or later")
    return data


class AddTaskMapping(VersionChange):
    """
    Map a task over a source with ``$expand``.

    A document of an older version that uses ``$expand`` or ``{$: expand}`` is
    rejected, instead of being mapped as if it were of this version.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (schema(Task).validator(_reject_task_mapping).existed,)


def _contains_import_marker(value: Any) -> bool:
    if isinstance(value, list):
        return any(_contains_import_marker(item) for item in value)
    if not isinstance(value, dict) or CONST_KEY in value:
        return False
    return IMPORT_KEY in value or any(_contains_import_marker(v) for v in value.values())


def _task_uses_import_marker(task: Any) -> bool:
    return isinstance(task, dict) and any(
        _contains_import_marker(task.get(k)) for k in ("with", *TASK_CALLBACK_KEYS, *TASK_ASSET_IO_KEYS)
    )


@model_validator(mode="before")
def _reject_import_marker(cls: type[DagDocument], data: Any) -> Any:
    """
    Reject ``$import``, which this version does not have.

    Only keys where it now has a meaning are checked. Elsewhere, such as in
    ``params``, it is still a literal mapping, as it was in this version.
    """
    if not isinstance(data, dict):
        return data
    tasks = data.get("tasks")
    templates = data.get("templates")
    if (
        any(_contains_import_marker(data.get(k)) for k in DAG_CALLBACK_KEYS)
        or (isinstance(tasks, list) and any(_task_uses_import_marker(t) for t in tasks))
        or (isinstance(templates, dict) and any(_task_uses_import_marker(t) for t in templates.values()))
    ):
        raise ValueError("$import needs $schema version 2027-02-28 or later")
    return data


class AddImportMarker(VersionChange):
    """
    Refer to a Python object with ``$import``.

    A document of an older version that uses ``$import`` is rejected, instead
    of having Python objects imported as if it were of this version.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(DagDocument).validator(_reject_import_marker).existed,
    )


def _uses_colon_path(spec: Any) -> bool:
    return isinstance(spec, dict) and isinstance(uses := spec.get("uses"), str) and ":" in uses


@model_validator(mode="before")
def _reject_nested_import_path(cls: type[DagDocument], data: Any) -> Any:
    """
    Reject ``module:attr`` in ``uses:``, which this version does not have.

    ``$import`` needs no check, since this version does not have it at all.
    """
    if not isinstance(data, dict):
        return data
    tasks = data.get("tasks")
    templates = data.get("templates")
    if (
        _uses_colon_path(data.get("schedule"))
        or (isinstance(tasks, list) and any(_uses_colon_path(t) for t in tasks))
        or (isinstance(templates, dict) and any(_uses_colon_path(t) for t in templates.values()))
    ):
        raise ValueError("a 'module:attr' import path needs $schema version 2027-02-28 or later")
    return data


class AddNestedImportPaths(VersionChange):
    """
    Name a nested attribute in an import path with ``module:attr.path``.

    A document of an older version that uses one in ``uses:`` is rejected,
    instead of having it imported as if it were of this version.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(DagDocument).validator(_reject_nested_import_path).existed,
    )


@model_validator(mode="before")
def _reject_dag_doc_md_marker(cls: type[DagDocument], data: Any) -> Any:
    """Reject a marker as the Dag's ``doc_md`` with the error this version gave for one."""
    if isinstance(data, dict) and isinstance(doc_md := data.get("doc_md"), dict):
        if marker := next((k for k in doc_md if is_marker_key(k)), None):
            raise ValueError(f"marker key {marker!r} may only be used in 'with:' or 'run:'")
    return data


class AddDagDocMdFile(VersionChange):
    """
    Read the Dag's ``doc_md`` from a file with ``$f``.

    The Dag's ``doc_md`` was passed to the Dag as-is before, and a marker in it
    was rejected when the Dag was built. A document of an older version that
    uses one is rejected with the same error.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(DagDocument).validator(_reject_dag_doc_md_marker).existed,
    )


def _get_declared_keys(model: type[BaseModel]) -> set[str]:
    """Get the document keys *model* declares; any other is an untyped argument."""
    return {field.alias or field.serialization_alias or name for name, field in model.model_fields.items()}


_DAG_KEYS = _get_declared_keys(DagDocument)
_TASK_KEYS = _get_declared_keys(Task)


def _iter_markers(value: Any) -> Iterator[str]:
    """Yield each ``$envsub`` and ``$const`` key in *value*, except inside a ``$const``."""
    if isinstance(value, list):
        for item in value:
            yield from _iter_markers(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            if key in (CONST_KEY, ENVSUB_KEY):
                yield key
            if key != CONST_KEY:
                yield from _iter_markers(item)


def _check_new_markers(data: dict[str, Any], declared: set[str], string_keys: tuple[str, ...]) -> None:
    """Reject ``$envsub`` and ``$const`` on the keys of *data* where this version had no such marker."""
    if any(ENVSUB_KEY in _iter_markers(data.get(key)) for key in (*string_keys, "with", "run")):
        raise ValueError("$envsub needs $schema version 2027-02-28 or later")
    # An $envsub mapping on an undeclared key was a literal; the converter below keeps it one.
    if key := next(
        (
            k
            for k, v in data.items()
            if k in string_keys or k not in declared
            if CONST_KEY in _iter_markers(v)
        ),
        None,
    ):
        raise ValueError(f"$const in {key!r} needs $schema version 2027-02-28 or later")


@model_validator(mode="before")
def _reject_envsub_marker(cls: type[DagDocument], data: Any) -> Any:
    """Reject ``$envsub``, and ``$const`` on Dag- and task-level keys, which this version does not have."""
    if not isinstance(data, dict):
        return data
    _check_new_markers(data, _DAG_KEYS, ("dag_id",))
    if isinstance(schedule := data.get("schedule"), dict):
        # A timetable's arguments were literal, whatever they held.
        if marker := next(_iter_markers({k: v for k, v in schedule.items() if k != "with"}), None):
            raise ValueError(f"{marker} in 'schedule' needs $schema version 2027-02-28 or later")
    tasks = data.get("tasks")
    templates = data.get("templates")
    for task in (
        *(tasks if isinstance(tasks, list) else ()),
        *(templates.values() if isinstance(templates, dict) else ()),
    ):
        if isinstance(task, dict):
            _check_new_markers(task, _TASK_KEYS, ("id", "needs", "extends", "uses"))
    return data


def _keep_literal(value: Any, *markers: str) -> Any:
    """
    Wrap each mapping in *value* that has one of *markers* as a key in ``$const``.

    New containers are built instead of mutating *value*, since YAML anchors can
    share one object between several places in a document.
    """
    if isinstance(value, list):
        return [_keep_literal(item, *markers) for item in value]
    if not isinstance(value, dict):
        return value
    if any(marker in value for marker in markers):
        return {CONST_KEY: value}
    return {k: _keep_literal(v, *markers) for k, v in value.items()}


def _keep_untyped_literal(data: Any, declared: set[str]) -> Any:
    """Keep ``$envsub`` mappings literal on each key of *data* not in *declared*."""
    if not isinstance(data, dict):
        return data
    return {k: v if k in declared else _keep_literal(v, ENVSUB_KEY) for k, v in data.items()}


class AddEnvsubMarker(VersionChange):
    """
    Substitute environment variables with ``$envsub``.

    It and ``$const`` are also recognized in Dag- and task-level keys and in a
    timetable's arguments. A mapping with such a key that was a literal there
    is wrapped in ``$const``, so it stays one. Anywhere else, a document of an
    older version that uses them is rejected.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(DagDocument).validator(_reject_envsub_marker).existed,
    )

    @convert_request_to_next_version_for(DagDocument)  # type: ignore[arg-type]
    def keep_envsub_mappings_literal(request: RequestInfo) -> None:
        body = request.body
        body.update(_keep_untyped_literal(body, _DAG_KEYS))
        if isinstance(tasks := body.get("tasks"), list):
            body["tasks"] = [_keep_untyped_literal(task, _TASK_KEYS) for task in tasks]
        if isinstance(templates := body.get("templates"), dict):
            body["templates"] = {k: _keep_untyped_literal(v, _TASK_KEYS) for k, v in templates.items()}
        if isinstance(schedule := body.get("schedule"), dict) and "with" in schedule:
            arguments = {k: _keep_literal(v, ENVSUB_KEY, CONST_KEY) for k, v in schedule["with"].items()}
            body["schedule"] = {**schedule, "with": arguments}

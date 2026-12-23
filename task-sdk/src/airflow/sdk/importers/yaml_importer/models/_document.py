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
"""The YAML Dag document: the Dag, its tasks, and their templates."""

from __future__ import annotations

import collections
import itertools
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import (
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    StrictStr,
    Tag,
    ValidationInfo,
    model_validator,
)

from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.importers.yaml_importer.models._mapping import (
    ExpandPlaceholder,
    ExpandRef,
    KwargsListSource,
    KwargsSource,
)
from airflow.sdk.importers.yaml_importer.models._values import (
    _LITERAL_TAG,
    _MISPLACED_TAG,
    EXPAND_KEY,
    EXPAND_KEYWORD,
    IMPORT_KEY,
    KEYWORD_KEY,
    ConstRef,
    FileRef,
    ImportRef,
    Literal,
    TemplateRef,
    Value,
    XComRef,
    _as_exclusive_union,
    _get_marker_key,
    _get_marker_tag,
    _is_reserved_key,
    _iter_value_xcom_refs,
    _Misplaced,
    _value_discriminator,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from pydantic import GetJsonSchemaHandler
    from pydantic.json_schema import JsonSchemaValue
    from pydantic_core import CoreSchema

DAG_CALLBACK_KEYS = {"on_success_callback", "on_failure_callback"}
TASK_CALLBACK_KEYS = {
    "on_success_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_execute_callback",
    "on_skipped_callback",
}
TASK_ASSET_IO_KEYS = {"inlets", "outlets"}


def _operator_argument_discriminator(v: Any) -> str:
    """Route an operator argument's whole value; it may also be ``$expand``."""
    return _get_marker_tag(v, (ExpandRef,)) or _value_discriminator(v)


def _handler_argument_discriminator(v: Any) -> str:
    """
    Route a handler argument's whole value; it may also be ``$expand`` or ``{$: expand}``.

    A template or an ``$import`` here is considered misplaced since a handler
    may receive neither a rendered value nor a Python object, so the schema
    does not offer one. One nested in a literal is rejected by ``Task``'s check
    of what a handler binds instead, as nested values share ``Value``.
    """
    if tag := _get_marker_tag(v, (ExpandPlaceholder,)):
        return tag
    if (tag := _operator_argument_discriminator(v)) in (
        ImportRef._marker_keys[0],
        TemplateRef._marker_keys[0],
    ):
        return _MISPLACED_TAG
    return tag


OperatorArgumentValue = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[TemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[ImportRef, Tag(ImportRef._marker_keys[0])]
    | Annotated[ExpandRef, Tag(ExpandRef._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_operator_argument_discriminator),
]
"""An argument's whole value in ``with:``."""

HandlerArgumentValue = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[ExpandRef, Tag(ExpandRef._marker_keys[0])]
    | Annotated[ExpandPlaceholder, Tag(ExpandPlaceholder._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_handler_argument_discriminator),
]
"""An argument's whole value in ``run:``."""


def _get_arguments_key(task: Mapping[str, Any]) -> str:
    """Which of ``with:`` and ``run:`` holds *task*'s arguments: ``run:`` on a ``run:`` task."""
    return "run" if task.get("run") is not None else "with"


def _extract_expand_kwargs(data: dict[str, Any]) -> dict[str, Any]:
    """Move the ``$expand`` key out of ``with:`` or ``run:``, and reject any other ``$`` key there."""
    if EXPAND_KEY in data:
        raise ValueError("$expand goes under 'with:' or 'run:', not at task level")
    data = dict(data)
    arguments_key = _get_arguments_key(data)
    for name in ("with", "run"):
        if not isinstance(args := data.get(name), dict):
            continue
        if misplaced := sorted(k for k in args if _is_reserved_key(k) and k != EXPAND_KEY):
            raise ValueError(f"unexpected key {misplaced[0]!r} in {name!r}; only $expand may start with '$'")
        if EXPAND_KEY in args:
            if name != arguments_key:
                raise ValueError("a 'run:' task takes $expand under 'run:', not 'with:'")
            if args[EXPAND_KEY] is None:
                raise ValueError(f"$expand in {name!r} needs a source to expand over")
            args = dict(args)
            data[EXPAND_KEY] = args.pop(EXPAND_KEY)
            data[name] = args
    return data


def _get_placeholder_names(args: dict[str, Any]) -> set[str]:
    """
    Get the arguments of a raw ``run:`` that are $expand placeholders.

    This does not check for ``{$: expand}`` exactly, but looks up the key-value
    pair ("$", "expand"), since the placeholder may contain additional options.
    """
    return {
        name
        for name, value in args.items()
        if isinstance(value, dict) and value.get(KEYWORD_KEY) == EXPAND_KEYWORD
    }


def _check_python_objects(value: Any, info: ValidationInfo) -> Any:
    """Reject anything on the key but ``$import``, or a list of it."""
    if value is None:
        return value
    items = value if isinstance(value, list) else [value]
    if not all(isinstance(item, ImportRef) or _get_marker_key(item) == IMPORT_KEY for item in items):
        raise ValueError(f"{info.field_name!r} takes an $import, or a list of $import")
    return value


PythonObjects = Annotated[ImportRef | list[ImportRef] | None, BeforeValidator(_check_python_objects)]
"""
What a callback key, ``inlets`` and ``outlets`` take.

Nothing else is accepted, so another form can be added later, such as a
language-neutral spelling of an asset.
"""


class Task(BaseModel):
    """
    A ready-made operator (``uses``) or task with custom code (``run``).

    At most one of ``uses`` or ``run`` may carry a body; ``null`` or omission
    means no body. A task with neither will be turned by the importer into an
    ``EmptyOperator``. Unknown keys pass through untyped as operator arguments.
    """

    id_: str = Field(alias="id", min_length=1, title="Task ID")
    needs: list[str] = Field(default_factory=list)
    extends: list[str] = Field(default_factory=list, title="Template names")
    with_: dict[str, OperatorArgumentValue] = Field(
        default_factory=dict, alias="with", title="Operator arguments"
    )
    uses: str | None = Field(default=None, min_length=1, title="Operator class")
    run: dict[str, HandlerArgumentValue] | None = Field(default=None, title="Task handler arguments")
    expand_kwargs: KwargsSource | None = Field(
        default=None,
        serialization_alias=EXPAND_KEY,
        validation_alias=AliasChoices(EXPAND_KEY),
        title="Keyword arguments to expand over",
    )
    """The ``$expand`` key of ``with:`` or ``run:``, moved here so those stay argument maps."""

    on_success_callback: PythonObjects = None
    on_failure_callback: PythonObjects = None
    on_retry_callback: PythonObjects = None
    on_execute_callback: PythonObjects = None
    on_skipped_callback: PythonObjects = None
    inlets: PythonObjects = None
    outlets: PythonObjects = None

    model_config = ConfigDict(
        extra="allow",
        json_schema_extra={"description": "A ready-made operator (uses) or task with custom code (run)."},
    )

    @model_validator(mode="before")
    @classmethod
    def _check_task(cls, data: Any) -> Any:
        if isinstance(data, dict):
            if sum(1 for k in ("uses", "run") if data.get(k) is not None) > 1:
                raise ValueError(f"task {data.get('id')!r} may not set both 'uses' and 'run'")
            if "map_index_template" in data:
                raise ValueError("'map_index_template' is not supported; YAML values are literal")
            data = _extract_expand_kwargs(data)
        return data

    @property
    def arguments(self) -> dict[str, OperatorArgumentValue] | dict[str, HandlerArgumentValue]:
        """The task's arguments: ``run:`` on a ``run:`` task, else ``with:``."""
        return self.run if self.run is not None else self.with_

    @model_validator(mode="after")
    def _check_mapping(self):
        args = self.arguments
        if self.run is not None:
            placeholders = [k for k, v in self.run.items() if isinstance(v, ExpandPlaceholder)]
            if placeholders and self.expand_kwargs is None:
                raise ValueError(f"{placeholders} are {{$: expand}}, but 'run:' has no $expand key")
            if self.expand_kwargs is not None and not placeholders:
                raise ValueError("a 'run:' task with an $expand key needs at least one {$: expand} argument")
        if self.expand_kwargs is not None and (
            expanded := [k for k, v in args.items() if isinstance(v, ExpandRef)]
        ):
            raise ValueError(f"a task may not use both the $expand key and $expand on arguments {expanded}")
        for ref in self._iter_expanded_xcom_refs():
            if ref.key != BaseXCom.XCOM_RETURN_KEY:
                raise ValueError(f"cannot expand over a non-return XCom ({ref.target!r}, key {ref.key!r})")
        return self

    @model_validator(mode="after")
    def _check_run_bindings(self):
        """Check every value a ``run:`` handler binds can cross the binding."""
        for value in self._iter_handler_bound_values():
            if error := value.get_run_binding_error():
                raise ValueError(f"task {self.id_!r}: {error}")
        return self

    @model_validator(mode="after")
    def _reject_run_python_objects(self):
        """
        Reject callbacks, ``inlets`` and ``outlets`` on a ``run:`` task.

        A stub task gets no task callbacks, and reports no outlets, yet (YAML
        ADR-0002).
        """
        if self.run is not None and (
            keys := [
                key
                for key in sorted(TASK_ASSET_IO_KEYS | TASK_CALLBACK_KEYS)
                if getattr(self, key) is not None
            ]
        ):
            raise ValueError(f"task {self.id_!r}: {keys} cannot be set on a 'run:' task yet")
        return self

    def _iter_handler_bound_values(self) -> Iterator[Value]:
        """Each value a ``run:`` handler binds as an argument: a plain one, or one in a literal ``$expand`` row."""
        if self.run is None:
            return
        for value in self.run.values():
            if not isinstance(value, (ExpandRef, ExpandPlaceholder)):
                yield value
        if isinstance(self.expand_kwargs, KwargsListSource):
            for row in self.expand_kwargs.root:
                if isinstance(row, Literal) and isinstance(row.root, dict):
                    yield from row.root.values()

    def _iter_expanded_xcom_refs(self) -> Iterator[XComRef]:
        if isinstance(source := self.expand_kwargs, KwargsListSource):
            for item in source.root:  # An $x row, or a literal row and the references inside it.
                yield from _iter_value_xcom_refs(item)
        elif source is not None:
            yield from source.iter_xcom_refs()
        for value in itertools.chain(self.with_.values(), (self.run or {}).values()):
            if isinstance(value, ExpandRef):
                yield from value.iter_xcom_refs()

    def get_dependency_ids(self) -> set[str]:
        """Ids of the tasks this task depends on: explicit ``needs`` plus any XCom references."""
        ids = set(self.needs)
        for value in itertools.chain(self.with_.values(), (self.run or {}).values()):
            ids.update(value.iter_dependency_task_ids())
        if self.expand_kwargs is not None:
            ids.update(self.expand_kwargs.iter_dependency_task_ids())
        return ids

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = handler(core_schema)
        schema["not"] = {
            "allOf": [
                {"required": ["uses"], "properties": {"uses": {"type": "string"}}},
                {"required": ["run"], "properties": {"run": {"type": "object"}}},
            ]
        }

        properties = schema["properties"]
        # The $expand key sits beside the arguments of both with: and run:.
        expand_kwargs = {EXPAND_KEY: properties.pop(EXPAND_KEY)["anyOf"][0]}  # Drop the null branch.
        argument_names = {"anyOf": [{"const": EXPAND_KEY}, {"not": {"pattern": r"^\$"}}]}
        properties["with"] = {
            "additionalProperties": properties["with"]["additionalProperties"],
            "properties": expand_kwargs,
            "propertyNames": argument_names,
            "title": properties["with"]["title"],
            "type": "object",
        }
        properties["uses"] = {
            "title": properties["uses"]["title"],
            "type": ["string", "null"],
            "minLength": 1,
        }
        properties["run"] = {
            "additionalProperties": properties["run"]["anyOf"][0]["additionalProperties"],
            "properties": expand_kwargs,
            "propertyNames": argument_names,
            "title": properties["run"]["title"],
            "type": ["object", "null"],
        }
        properties["extends"] = {
            "title": properties["extends"]["title"],
            "oneOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}],
        }

        return schema


class TaskTemplate(BaseModel):
    """
    A reusable, partial task fragment merged into any task that ``extends`` it.

    This holds arbitrary keys as-is. All validation is done on the merged task.
    """

    model_config = ConfigDict(
        extra="allow",
        json_schema_extra={
            "description": (
                "A reusable, partial task fragment merged into any task that "
                "extends it.\n\nThis holds arbitrary keys as-is. All "
                "validation is done on the merged task."
            ),
        },
    )


class TimetableSchedule(BaseModel):
    """A constructed timetable."""

    uses: str = Field(min_length=1, title="Timetable class")
    with_: dict[str, Any] = Field(default_factory=dict, alias="with", title="Timetable arguments")

    model_config = ConfigDict(extra="forbid")


Schedule = str | None | TimetableSchedule


def _check_dag_doc_md(value: Any) -> Any:
    """Reject a marker other than ``$f`` as the Dag's ``doc_md``."""
    if (key := _get_marker_key(value)) is not None and key not in FileRef._marker_keys:
        raise ValueError(f"the Dag's doc_md is a string or a $f, not {key}")
    return value


def _dag_doc_md_discriminator(v: Any) -> str:
    """Route the Dag's ``doc_md``: a ``$f`` reads it from a file, anything else must be a string."""
    return _get_marker_tag(v, (FileRef,)) or _LITERAL_TAG


DagDocMd = Annotated[
    Annotated[FileRef, Tag(FileRef._marker_keys[0])] | Annotated[StrictStr, Tag(_LITERAL_TAG)],
    Discriminator(_dag_doc_md_discriminator),
    BeforeValidator(_check_dag_doc_md),
]
"""The Dag's ``doc_md``: the Markdown as written, or a ``$f`` that reads it from a file."""


def _merge_task(base: dict, over: dict) -> dict:
    """
    Shallow merge *over* onto *base*.

    Note that ``with`` and ``run`` need to merge one level deep. All other
    fields simply replace.
    """
    out = base.copy()
    for k, v in over.items():
        if k in ("with", "run") and isinstance(v, dict) and isinstance(out.get(k), dict):
            merged = dict(out[k])
            merged.update(v)
            out[k] = merged
        else:
            out[k] = v
    return out


def _validate_extends(value: Any, *, where: str) -> list[str]:
    """
    Return *value* as the list of template names it must be, or raise a clear ``ValueError``.

    A bare string is accepted as shorthand for a single-element list.
    """
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if not isinstance(value, list) or not all(isinstance(name, str) for name in value):
        raise ValueError(f"{where}: 'extends' must be a list of template names, got {value!r}")
    return value


def _expand_template(name: str, templates: dict[str, Any], _seen: tuple = ()) -> dict:
    if name in _seen:
        raise ValueError(f"template cycle via {name!r}")
    try:
        spec = templates[name]
    except KeyError:
        raise ValueError(f"unknown template {name!r}") from None
    if not isinstance(spec, dict):
        raise ValueError(f"template {name!r} must be a mapping")
    acc: dict = {}
    for parent in _validate_extends(spec.get("extends"), where=f"template {name!r}"):
        acc = _merge_task(acc, _expand_template(parent, templates, _seen + (name,)))
    own = {k: v for k, v in spec.items() if k != "extends"}
    return _merge_task(acc, own)


class DagDocument(BaseModel):
    """
    A Dag represented by one YAML document.

    Extra top-level keys are Dag-level arguments.
    """

    schema_: str = Field(alias="$schema", title="Dag format schema URL")
    dag_id: str = Field(min_length=1, title="Dag ID")
    schedule: Schedule = None
    templates: dict[str, TaskTemplate] = Field(default_factory=dict)
    tasks: list[Task] = Field(default_factory=list)
    on_success_callback: PythonObjects = None
    on_failure_callback: PythonObjects = None
    doc_md: DagDocMd | None = Field(default=None, title="Dag documentation")

    model_config = ConfigDict(extra="allow")

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = handler(core_schema)
        _as_exclusive_union(schema["properties"]["schedule"])
        return schema

    @model_validator(mode="before")
    @classmethod
    def _reject_deferred(cls, data: Any) -> Any:
        if isinstance(data, dict):
            if "default_args" in data:
                raise ValueError("default_args is not supported; use 'templates' with 'extends' instead")
            if "template_searchpath" in data:
                raise ValueError(
                    "template_searchpath is not supported; templates are looked up next to the document"
                )
        return data

    @model_validator(mode="before")
    @classmethod
    def _resolve_extends(cls, data: Any) -> Any:
        """Merge in each task's ``extends`` templates before task validation."""
        if not isinstance(data, dict):
            return data
        templates = data.get("templates")
        if templates is None:
            templates = {}
        tasks = data.get("tasks")
        # Only merge when the shapes are as expected. A malformed input is left
        # untouched, so normal field validation reports it as a ValidationError.
        if not isinstance(templates, dict) or not isinstance(tasks, list):
            return data
        for name, spec in templates.items():
            if not isinstance(spec, dict):
                continue  # Reported when a task extends it.
            for key in ("with", "run"):
                if not isinstance(args := spec.get(key), dict):
                    continue
                if EXPAND_KEY in args or any(_get_marker_key(v) == EXPAND_KEY for v in args.values()):
                    raise ValueError(f"only a task can use $expand, not template {name!r}")
        resolved = []
        for task in tasks:
            if not isinstance(task, dict) or "extends" not in task:
                resolved.append(task)
                continue
            if not (extends := _validate_extends(task["extends"], where=f"task {task.get('id')!r}")):
                resolved.append(task)
                continue
            merged: dict = {}
            for name in extends:
                merged = _merge_task(merged, _expand_template(name, templates))
            merged = _merge_task(merged, {k: v for k, v in task.items() if k != "extends"})
            if not isinstance(run := merged.get("run"), dict) or EXPAND_KEY in run:
                resolved.append(merged)
                continue
            if placeholders := _get_placeholder_names(run):
                template_runs = {name: _expand_template(name, templates).get("run") for name in extends}
                sources = [
                    name
                    for name, value in template_runs.items()
                    if isinstance(value, dict) and placeholders & _get_placeholder_names(value)
                ]
                if sources:
                    raise ValueError(
                        f"task {task.get('id')!r} inherits {{$: expand}} from template(s) {sources}, "
                        f"but its 'run:' has no $expand key"
                    )
            resolved.append(merged)
        return {**data, "tasks": resolved}

    @model_validator(mode="after")
    def _check_refs(self):
        """Check task ID uniqueness and ensure dependencies are internal."""
        task_id_counts = collections.Counter(t.id_ for t in self.tasks)
        if duplicates := sorted(i for i, n in task_id_counts.items() if n > 1):
            raise ValueError(f"duplicate task id(s): {duplicates}")
        validated_task_ids = set(task_id_counts)
        for t in self.tasks:
            if t.id_ in (refs := t.get_dependency_ids()):
                raise ValueError(f"task {t.id_!r} depends on itself")
            if missing := (refs - validated_task_ids):
                raise ValueError(f"task {t.id_!r} references unknown task(s): {sorted(missing)}")
        return self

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

import itertools
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import (
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    PrivateAttr,
    StrictBool,
    StrictStr,
    Tag,
    ValidationInfo,
    field_validator,
    model_validator,
)

from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.definitions.taskgroup import TaskGroup
from airflow.sdk.importers.yaml_importer.coercion import FieldCoercer
from airflow.sdk.importers.yaml_importer.models._expansion import Expansion, build_expansion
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
    IMPORT_KEY,
    ArgRef,
    ConstRef,
    DocumentString,
    EnvsubRef,
    FileRef,
    ImportRef,
    Literal,
    MappedArgRef,
    NonEmptyDocumentString,
    TemplateRef,
    Value,
    XComRef,
    _as_exclusive_union,
    _ExclusiveUnionSchema,
    _get_marker_key,
    _get_marker_tag,
    _is_reserved_key,
    _iter_value_xcom_refs,
    _Misplaced,
    _resolve_document_string,
    _value_discriminator,
    resolve_untyped_argument,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from pydantic import GetJsonSchemaHandler
    from pydantic.json_schema import JsonSchemaValue
    from pydantic_core import CoreSchema

    from airflow.sdk.importers.yaml_importer.models._structure import DocumentStructure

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
    return _get_marker_tag(v, (ArgRef, ExpandRef)) or _value_discriminator(v)


def _handler_argument_discriminator(v: Any) -> str:
    """
    Route a handler argument's whole value; it may also be ``$expand`` or ``{$: expand}``.

    A template or an ``$import`` here is considered misplaced since a handler
    may receive neither a rendered value nor a Python object, so the schema
    does not offer one. One nested in a literal is rejected by ``Task``'s check
    of what a handler binds instead, as nested values share ``Value``.
    """
    if tag := _get_marker_tag(v, (ArgRef, ExpandPlaceholder)):
        return tag
    if (tag := _operator_argument_discriminator(v)) in (
        ImportRef._marker_keys[0],
        TemplateRef._marker_keys[0],
    ):
        return _MISPLACED_TAG
    return tag


OperatorArgumentValue = Annotated[
    Annotated[ArgRef, Tag(ArgRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[EnvsubRef, Tag(EnvsubRef._marker_keys[0])]
    | Annotated[ExpandRef, Tag(ExpandRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ImportRef, Tag(ImportRef._marker_keys[0])]
    | Annotated[TemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_operator_argument_discriminator),
]
"""An argument's whole value in ``with:``."""

HandlerArgumentValue = Annotated[
    Annotated[ArgRef, Tag(ArgRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[EnvsubRef, Tag(EnvsubRef._marker_keys[0])]
    | Annotated[ExpandPlaceholder, Tag(ExpandPlaceholder._marker_keys[0])]
    | Annotated[ExpandRef, Tag(ExpandRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_handler_argument_discriminator),
]
"""An argument's whole value in ``run:``."""


def _group_argument_discriminator(v: Any) -> str:
    """
    Route a group argument's whole value.

    The value may also be ``$arg``, ``$expand`` or ``{$: expand}``.
    """
    return _get_marker_tag(v, (ArgRef, ExpandRef, ExpandPlaceholder)) or _value_discriminator(v)


GroupArgumentValue = Annotated[
    Annotated[ArgRef, Tag(ArgRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[EnvsubRef, Tag(EnvsubRef._marker_keys[0])]
    | Annotated[ExpandPlaceholder, Tag(ExpandPlaceholder._marker_keys[0])]
    | Annotated[ExpandRef, Tag(ExpandRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ImportRef, Tag(ImportRef._marker_keys[0])]
    | Annotated[TemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_group_argument_discriminator),
]
"""An argument's whole value in a group's ``with:``."""


def _get_arguments_key(task: Mapping[str, Any]) -> str:
    """Which of ``with:`` and ``run:`` holds *task*'s arguments: ``run:`` on a ``run:`` task."""
    return "run" if task.get("run") is not None else "with"


def _move_expand_key(data: dict[str, Any], name: str) -> dict[str, Any]:
    """Move the ``$expand`` key of *data*'s arguments under *name* to *data*."""
    args = dict(data[name])
    if (source := args.pop(EXPAND_KEY)) is None:
        raise ValueError(f"$expand in {name!r} needs a source to expand over")
    return {**data, EXPAND_KEY: source, name: args}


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
            data = _move_expand_key(data, name)
    return data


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

    id_: NonEmptyDocumentString = Field(alias="id", title="Task ID", json_schema_extra={"pattern": r"^[^.]"})
    needs: list[DocumentString] = Field(default_factory=list)
    extends: list[DocumentString] = Field(default_factory=list, title="Template names")
    with_: dict[str, OperatorArgumentValue] = Field(
        default_factory=dict, alias="with", title="Operator arguments"
    )
    uses: NonEmptyDocumentString | None = Field(default=None, title="Operator class")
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

    _dag_task_id: str | None = PrivateAttr(default=None)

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

    @field_validator("id_")
    @classmethod
    def _check_id(cls, v: str) -> str:
        if v.startswith("."):
            raise ValueError(f"task id {v!r} may not start with a dot, which makes a relative reference")
        return v

    @property
    def task_id(self) -> str:
        """The task's id in the Dag, prefixed by its groups'; ``id`` until the document is resolved."""
        return self._dag_task_id or self.id_

    def set_dag_id(self, dag_id: str) -> None:
        self._dag_task_id = dag_id

    @property
    def arguments(self) -> dict[str, OperatorArgumentValue] | dict[str, HandlerArgumentValue]:
        """The task's arguments: ``run:`` on a ``run:`` task, else ``with:``."""
        return self.run if self.run is not None else self.with_

    def get_expansion(self) -> Expansion | None:
        """Return what maps the task, or None if it is not mapped."""
        return build_expansion(self.arguments, self.expand_kwargs)

    @model_validator(mode="after")
    def _check_mapping(self):
        args = self.arguments
        if self.run is not None:
            placeholders = [k for k, v in self.run.items() if isinstance(v, ExpandPlaceholder)]
            if placeholders and self.expand_kwargs is None:
                raise ValueError(
                    f"{placeholders} are {{$: expand}}, but 'run:' has no $expand key; "
                    f"to read an argument of an enclosing group, use {{$arg: name}}"
                )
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
    def _validate_run_bindings(self):
        self.check_run_bindings()
        return self

    def check_run_bindings(self) -> None:
        """
        Check every value a ``run:`` handler binds can cross the binding.

        This runs again once each ``$arg`` is replaced by its bound value.
        """
        for value in self._iter_handler_bound_values():
            if error := value.get_run_binding_error():
                raise ValueError(f"task {self.task_id!r}: {error}")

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
            if not isinstance(value, (ExpandRef, ExpandPlaceholder, ArgRef)):  # $arg: its bound value is.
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

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        """Yield every XCom reference in the task's arguments, nested and expanded ones included."""
        for value in itertools.chain(self.with_.values(), (self.run or {}).values()):
            if isinstance(value, (ExpandRef, MappedArgRef)):
                yield from value.iter_xcom_refs()
            elif isinstance(value, (XComRef, Literal)):
                yield from _iter_value_xcom_refs(value)
        if isinstance(source := self.expand_kwargs, KwargsListSource):
            for item in source.root:
                yield from _iter_value_xcom_refs(item)
        elif source is not None:
            yield from source.iter_xcom_refs()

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
                {"required": ["uses"], "properties": {"uses": {"type": ["string", "object"]}}},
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
            "oneOf": _as_exclusive_union(properties["uses"])["oneOf"],
        }
        properties["run"] = {
            "additionalProperties": properties["run"]["anyOf"][0]["additionalProperties"],
            "properties": expand_kwargs,
            "propertyNames": argument_names,
            "title": properties["run"]["title"],
            "type": ["object", "null"],
        }
        _allow_single_extends(properties)
        properties["group"] = False  # An item with group: is a group, so the two are disjoint.

        return schema


def _allow_single_extends(properties: dict[str, JsonSchemaValue]) -> None:
    """Accept one bare template name as ``extends`` in *properties*, besides a list."""
    names = properties["extends"]["items"]
    properties["extends"] = {
        "title": properties["extends"]["title"],
        "oneOf": [*names["oneOf"], {"type": "array", "items": names}],
    }


GROUP_DISPLAY_ARGS = ("tooltip", "group_display_name", "doc_md", "ui_color", "ui_fgcolor", "prefix_group_id")

# Keys TaskGroup takes that a group may not set, and why.
_REJECTED_GROUP_KEYS = {
    "group_id": "the group id comes from 'group'",
    "parent_group": "the parent group comes from where the group is written",
    "dag": "the importer sets it",
    "default_args": "use a template with 'extends' on the group's tasks instead",
    "add_suffix_on_collision": "an id a suffix may change cannot be referenced",
}


def _check_doc_md(value: Any) -> Any:
    """Resolve ``$envsub`` and ``$const`` as a ``doc_md``, and reject another marker than ``$f``."""
    if (key := _get_marker_key(value)) in (*EnvsubRef._marker_keys, *ConstRef._marker_keys):
        return _resolve_document_string(value)
    if key is not None and key not in FileRef._marker_keys:
        raise ValueError(f"doc_md takes a string, $f, $envsub or $const, not {key}")
    return value


def _doc_md_discriminator(v: Any) -> str:
    """Route a ``doc_md``: a ``$f`` reads it from a file, anything else must be a string."""
    return _get_marker_tag(v, (FileRef,)) or _LITERAL_TAG


DocMd = Annotated[
    Annotated[FileRef, Tag(FileRef._marker_keys[0])] | Annotated[StrictStr, Tag(_LITERAL_TAG)],
    Discriminator(_doc_md_discriminator),
    BeforeValidator(
        _check_doc_md,
        json_schema_input_type=Annotated[DocumentString | FileRef, _ExclusiveUnionSchema],
    ),
]
"""The Dag's or a group's ``doc_md``: the Markdown as written, or a ``$f`` that reads it from a file."""

_GROUP_ID_PATTERN = r"^[\w-]+$"

GroupId = Annotated[
    str,
    Field(min_length=1, pattern=_GROUP_ID_PATTERN),
    BeforeValidator(
        _resolve_document_string,
        json_schema_input_type=Annotated[
            Annotated[str, Field(min_length=1, pattern=_GROUP_ID_PATTERN)] | EnvsubRef | ConstRef,
            _ExclusiveUnionSchema,
        ],
    ),
]


def _resolve_display_arg(value: Any, info: ValidationInfo) -> Any:
    """Resolve ``$envsub`` and ``$const`` in a display argument, as ``TaskGroup`` types it."""
    if info.field_name is None:  # Never: this only validates fields.
        raise TypeError("a display argument is a field of a group")
    return FieldCoercer.for_class(TaskGroup).coerce(
        info.field_name, resolve_untyped_argument(value, reject_others=True)
    )


DisplayString = Annotated[
    StrictStr,
    BeforeValidator(
        _resolve_display_arg,
        json_schema_input_type=Annotated[str | EnvsubRef | ConstRef, _ExclusiveUnionSchema],
    ),
]
DisplayBool = Annotated[
    StrictBool,
    BeforeValidator(
        _resolve_display_arg,
        json_schema_input_type=Annotated[bool | EnvsubRef | ConstRef, _ExclusiveUnionSchema],
    ),
]


class Group(BaseModel):
    """
    A task group, holding tasks and groups of its own.

    Besides its structure, a group takes only ``TaskGroup``'s display arguments.
    Unlike a task, a group passes nothing through, so any other key is an error.
    """

    group_id: GroupId = Field(alias="group", title="Group ID")
    tasks: list[TaskItem] = Field(default_factory=list, title="Tasks and groups")
    needs: list[DocumentString] = Field(default_factory=list)
    extends: list[DocumentString] = Field(default_factory=list, title="Template names")
    with_: dict[str, GroupArgumentValue] = Field(default_factory=dict, alias="with", title="Group arguments")
    expand_kwargs: KwargsSource | None = Field(
        default=None,
        serialization_alias=EXPAND_KEY,
        validation_alias=AliasChoices(EXPAND_KEY),
        title="Keyword arguments to expand over",
    )
    """The ``$expand`` key of ``with:``, so ``with:`` stays an argument map."""
    tooltip: DisplayString = ""
    group_display_name: DisplayString = ""
    doc_md: DocMd = ""
    ui_color: DisplayString = "CornflowerBlue"
    ui_fgcolor: DisplayString = "#000"
    prefix_group_id: DisplayBool = True

    _dag_group_id: str | None = PrivateAttr(default=None)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"description": "A task group, holding tasks and groups of its own."},
    )

    @model_validator(mode="before")
    @classmethod
    def _check_group(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        for key, why in _REJECTED_GROUP_KEYS.items():
            if key in data:
                raise ValueError(f"group {data.get('group')!r}: {key!r} is not supported; {why}")
        if callbacks := sorted(
            k for k in data if isinstance(k, str) and k.startswith("on_") and k.endswith("_callback")
        ):
            raise ValueError(
                f"group {data.get('group')!r}: {callbacks} are not supported; put callbacks on its tasks"
            )
        if EXPAND_KEY in data:
            raise ValueError(f"group {data.get('group')!r}: $expand goes under 'with:', not at group level")
        if not isinstance(args := data.get("with"), dict):
            return data
        if reserved := sorted(k for k in args if _is_reserved_key(k) and k != EXPAND_KEY):
            raise ValueError(f"group {data.get('group')!r}: unexpected key {reserved[0]!r} in 'with:'")
        if EXPAND_KEY in args:
            data = _move_expand_key(data, "with")
        return data

    @model_validator(mode="after")
    def _check_mapping(self):
        where = f"group {self.group_id!r}"
        expanded = [k for k, v in self.with_.items() if isinstance(v, ExpandRef)]
        placeholders = [k for k, v in self.with_.items() if isinstance(v, ExpandPlaceholder)]
        if self.expand_kwargs is not None and expanded:
            raise ValueError(f"{where} may not use both the $expand key and $expand on arguments {expanded}")
        if placeholders and self.expand_kwargs is None:
            raise ValueError(f"{where}: {placeholders} are {{$: expand}}, but 'with:' has no $expand key")
        if self.expand_kwargs is not None and not placeholders:
            raise ValueError(f"{where}: an $expand key needs at least one {{$: expand}} argument in 'with:'")
        if defaulted := [
            k for k, v in self.with_.items() if isinstance(v, ExpandPlaceholder) and v.has_default
        ]:
            raise ValueError(
                f"{where}: {defaulted} cannot have a default; "
                f"each element of the group's $expand fills every {{$: expand}} argument"
            )
        if isinstance(self.expand_kwargs, KwargsListSource):
            for row in self.expand_kwargs.root:
                # A task reads an element's value as it is, so nothing in a row is rendered or resolved.
                if isinstance(row, Literal) and any(
                    v.build_marker_flags().needs_render for v in row.root.values()
                ):
                    raise ValueError(
                        f"{where}: a literal $expand row of a group cannot hold $t or $x; "
                        f"expand over an $x that returns the rows instead"
                    )
        for ref in self.iter_expand_xcom_refs():
            if ref.key != BaseXCom.XCOM_RETURN_KEY:
                raise ValueError(f"cannot expand over a non-return XCom ({ref.target!r}, key {ref.key!r})")
        return self

    @model_validator(mode="after")
    def _check_not_empty(self):
        if not self.tasks:
            raise ValueError(f"group {self.group_id!r} has no tasks or groups")
        return self

    @property
    def dag_group_id(self) -> str:
        """The group's id in the Dag, prefixed by its parents'; ``group`` until the document is resolved."""
        return self._dag_group_id or self.group_id

    def set_dag_id(self, dag_id: str) -> None:
        self._dag_group_id = dag_id

    def get_expansion(self) -> Expansion | None:
        """Return what maps the group, or None if it is not mapped."""
        return build_expansion(self.with_, self.expand_kwargs)

    def iter_expand_xcom_refs(self) -> Iterator[XComRef]:
        """Yield every XCom reference the group expands over."""
        if (expansion := self.get_expansion()) is not None:
            yield from expansion.iter_xcom_refs()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        """Yield each XCom reference in the group's arguments, mapped or not."""
        for value in self.with_.values():
            if isinstance(value, (XComRef, Literal)):
                yield from _iter_value_xcom_refs(value)
        yield from self.iter_expand_xcom_refs()

    def get_display_args(self) -> dict[str, Any]:
        """Return the display arguments written on the group, to pass to ``TaskGroup``."""
        return {name: getattr(self, name) for name in GROUP_DISPLAY_ARGS if name in self.model_fields_set}

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = handler(core_schema)
        properties = schema["properties"]
        _allow_single_extends(properties)
        # The $expand key sits beside the arguments in with:.
        properties["with"]["properties"] = {EXPAND_KEY: properties.pop(EXPAND_KEY)["anyOf"][0]}
        properties["with"]["propertyNames"] = {"anyOf": [{"const": EXPAND_KEY}, {"not": {"pattern": r"^\$"}}]}
        _as_exclusive_union(properties["tasks"]["items"])
        return schema


def _task_item_discriminator(v: Any) -> str | None:
    """Route an item of ``tasks:`` by its ``id:`` or ``group:``; both, or neither, is an error."""
    if not isinstance(v, dict):  # An already-built instance; Cadwyn copies the models.
        return "group" if hasattr(v, "group_id") else "task"
    if ("id" in v) == ("group" in v):
        return None
    return "group" if "group" in v else "task"


TaskItem = Annotated[
    Annotated[Task, Tag("task")] | Annotated[Group, Tag("group")],
    Discriminator(
        _task_item_discriminator,
        custom_error_type="invalid_task_item",
        custom_error_message="an item of 'tasks:' needs exactly one of 'id' (a task) or 'group' (a group)",
    ),
]
"""An item of ``tasks:``, the Dag's or a group's."""

Group.model_rebuild()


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

    uses: NonEmptyDocumentString = Field(title="Timetable class")
    with_: dict[str, Any] = Field(default_factory=dict, alias="with", title="Timetable arguments")

    model_config = ConfigDict(extra="forbid")


Schedule = Annotated[DocumentString | None | TimetableSchedule, BeforeValidator(_resolve_document_string)]


class DagDocument(BaseModel):
    """
    A Dag represented by one YAML document.

    Extra top-level keys are Dag-level arguments.
    """

    schema_: str = Field(alias="$schema", title="Dag format schema URL")
    dag_id: NonEmptyDocumentString = Field(title="Dag ID")
    schedule: Schedule = None
    templates: dict[str, TaskTemplate] = Field(default_factory=dict)
    tasks: list[TaskItem] = Field(default_factory=list)
    on_success_callback: PythonObjects = None
    on_failure_callback: PythonObjects = None
    doc_md: DocMd | None = Field(default=None, title="Dag documentation")

    _structure: DocumentStructure | None = PrivateAttr(default=None)

    model_config = ConfigDict(extra="allow")

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = handler(core_schema)
        _as_exclusive_union(schema["properties"]["schedule"])
        _as_exclusive_union(schema["properties"]["tasks"]["items"])
        return schema

    @property
    def structure(self) -> DocumentStructure:
        """The document's tasks and groups, with their ids in the Dag, edges, and build order."""
        if self._structure is None:
            raise RuntimeError("the document's structure is only resolved by validating it at head")
        return self._structure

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
        """Merge each task's and group's ``extends`` templates in before validation."""
        # Imported here, since the module imports this one.
        from airflow.sdk.importers.yaml_importer.models._templates import TemplateResolver

        if not isinstance(data, dict):
            return data
        templates = data.get("templates")
        tasks = data.get("tasks")
        # Only merge when the shapes are as expected. A malformed input is left
        # untouched, so normal field validation reports it as a ValidationError.
        if not isinstance(templates, (dict, type(None))) or not isinstance(tasks, list):
            return data
        group_keys = {field.alias or name for name, field in Group.model_fields.items()}
        resolver = TemplateResolver.for_document(data, group_keys=group_keys)
        resolver.check_templates()
        return {**data, "tasks": resolver.resolve_items(tasks)}

    @model_validator(mode="after")
    def _check_refs(self):
        """Give each task and group its id in the Dag, and resolve references to them."""
        # Imported here, since the module imports this one.
        from airflow.sdk.importers.yaml_importer.models._structure import build_structure

        self._structure = build_structure(self)
        return self

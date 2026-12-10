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
Pydantic models for the YAML/JSON Dag format.

These are the single source of truth for the format; they validate an authored
document (rich Pydantic errors) and back the published JSON Schema. Only the
format skeleton and value grammar are described; operator ``with:`` args,
Dag- and task-level attributes pass through untyped because the Python
constructors validate those at import time.
"""

from __future__ import annotations

import collections
import contextlib
import copy
import datetime
import itertools
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, NamedTuple

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    PrivateAttr,
    RootModel,
    Tag,
    field_validator,
    model_validator,
)
from pydantic.json_schema import SkipJsonSchema

from airflow.sdk.bases.xcom import BaseXCom

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping
    from typing import Never, Self, TypeAlias

    from pydantic import GetJsonSchemaHandler, ModelWrapValidatorHandler
    from pydantic.json_schema import JsonSchemaValue
    from pydantic_core import CoreSchema

    from airflow.sdk import XComArg
    from airflow.sdk.definitions._internal.templater import LiteralValue
    from airflow.sdk.importers.yaml_importer.models._protocols import (
        ArgumentContext,
        ExpandArgument,
        OperatorArgument,
        SourceNode,
    )

XCOM_KEYS = ("$x", "$xcom")
TEMPLATE_KEYS = ("$t", "$template")
FILE_KEYS = ("$f", "$file")
CONST_KEY = "$const"
EXPAND_KEY = "$expand"
ZIP_KEY = "$zip"
CONCAT_KEY = "$concat"
MAP_KEY = "$map"
KEYWORD_KEY = "$"
EXPAND_KEYWORD = "expand"

# Why a marker that is valid somewhere is not valid where it was written.
_MISPLACED_MARKER_ERRORS = {
    EXPAND_KEY: "$expand is only valid as an argument's whole value, or as a key of 'with:' or 'run:'",
    KEYWORD_KEY: "{$: expand} is only valid as an argument's whole value in a 'run:' task",
    ZIP_KEY: "$zip is only valid inside $expand",
    CONCAT_KEY: "$concat is only valid inside $expand",
    MAP_KEY: "$map is not supported yet, since YAML cannot reference a callable",
    **{key: f"{key} is not supported in a 'run:' task" for key in TEMPLATE_KEYS},
}

# Every reserved marker key; each marker class adds its own when it is defined.
_registered_marker_keys: set[str] = set(_MISPLACED_MARKER_ERRORS)


def is_marker_key(key: object) -> bool:
    return key in _registered_marker_keys


# Keys deferred to a later edition...
DAG_CALLBACK_KEYS = {"on_success_callback", "on_failure_callback"}
TASK_CALLBACK_KEYS = {
    "on_success_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_execute_callback",
    "on_skipped_callback",
}
TASK_ASSET_IO_KEYS = {"inlets", "outlets"}


def _as_exclusive_union(schema: JsonSchemaValue) -> JsonSchemaValue:
    """
    Rewrite a disjoint ``anyOf`` union in place to ``oneOf``.

    Pydantic emits ``anyOf`` (one or more match) for ``X | Y`` unions, but when
    the branches are mutually exclusive, ``oneOf`` (exactly one match) accepts
    the same values but generates better client code.

    Only call this on unions whose branches are provably disjoint; on an
    overlapping union, ``oneOf`` incorrectly rejects valid values.

    This operation is performed in-place. The same modified object is returned.
    """
    with contextlib.suppress(KeyError):
        schema["oneOf"] = schema.pop("anyOf")
    return schema


class _MarkerFlags(NamedTuple):
    """Whether a value-grammar node needs rendering, and whether it carries a marker."""

    needs_render: bool  # carries $t or $x anywhere -- the field must render
    has_marker: bool  # carries $x/$t/$f -- only allowed on a templated field


class _MarkerRef(BaseModel):
    """
    Base for a reserved ``$``-marker object.

    A marker's operand is the value of its ``$`` key. Its options are plain keys
    beside the ``$`` key, e.g. ``{$x: task, key: k}``. Subclasses set
    ``_marker_keys`` and ``_operand_field``.
    """

    # The union tag already names the marker in an error's location; the
    # operand's alias would repeat it, e.g. ``$x.$x``.
    model_config = ConfigDict(extra="forbid", loc_by_alias=False)

    _marker_keys: ClassVar[tuple[str, ...]]
    """
    The ``$`` keys that spell this marker.

    The first is also this class's ``Tag`` in the unions it is a member of.
    Discriminators route instances by it, not ``isinstance``: Cadwyn validates
    older versions with copies of the models.
    """

    _operand_field: ClassVar[str]
    """Name of the field holding the operand; every other field is an option."""

    _unset_options: ClassVar[tuple[str, ...]] = ()
    """Options whose absence differs from any value, so the schema publishes no default for them."""

    _source_key: str = PrivateAttr()
    """Which of ``_marker_keys`` the source document used, for the error message."""

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        _registered_marker_keys.update(cls._marker_keys)

    @model_validator(mode="wrap")
    @classmethod
    def _record_source_key(cls, data: Any, handler: ModelWrapValidatorHandler[Self]) -> Self:
        instance = handler(data)
        if isinstance(data, dict):  # Not an already-built instance, which keeps its own.
            instance._source_key = next((k for k in data if k in cls._marker_keys), cls._marker_keys[0])
        return instance

    @model_validator(mode="before")
    @classmethod
    def _reject_unknown_options(cls, data: Any) -> Any:
        """Reject a key beside the ``$`` key that is not one of this marker's options."""
        if not isinstance(data, dict):
            return data
        if (marker := next((k for k in data if k in cls._marker_keys), None)) is None:
            return data  # Not this marker at all; let field validation report what is missing.
        options = {name for name in cls.model_fields if name != cls._operand_field}
        if not (unknown := [k for k in data if k not in options and k not in cls._marker_keys]):
            return data
        expected = f"expected one of {sorted(options)}" if options else "it takes no options"
        raise ValueError(f"{unknown[0]!r} is not an option of {marker}; {expected}")

    @classmethod
    def _process_value_schema(cls, field_schema: JsonSchemaValue) -> JsonSchemaValue:
        """
        Post-process the operand's published schema, once for each marker key.

        The default publishes the schema Pydantic generates as-is.
        """
        return field_schema

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = handler(core_schema)
        schema["additionalProperties"] = False

        # Pydantic lists the operand under one of its aliases; pop it, leaving only the options.
        options = schema["properties"]
        (operand,) = (options.pop(key) for key in cls._marker_keys if key in options)
        schema["properties"] = {
            **{key: cls._process_value_schema(copy.deepcopy(operand)) for key in cls._marker_keys},
            **options,
        }

        for name in cls._unset_options:
            options[name].pop("default", None)

        required_options = [k for k in schema.pop("required", ()) if k not in cls._marker_keys]
        if len(cls._marker_keys) == 1:
            schema["required"] = [*cls._marker_keys, *required_options]
        else:  # Exactly one spelling of the marker key.
            schema["oneOf"] = [{"required": [key]} for key in cls._marker_keys]
            if required_options:
                schema["required"] = required_options

        return schema


class XComRef(_MarkerRef):
    """An upstream task's XCom output."""

    _marker_keys = XCOM_KEYS
    _operand_field = "target"

    target: str = Field(
        serialization_alias="$x",
        validation_alias=AliasChoices(*XCOM_KEYS),
        title="XCom task ID",
    )
    key: str = Field(default=BaseXCom.XCOM_RETURN_KEY, title="XCom key")

    @model_validator(mode="before")
    @classmethod
    def _reject_nested_target(cls, data: Any) -> Any:
        """Point the removed ``{$x: {task: t, key: k}}`` form at its replacement."""
        if not isinstance(data, dict):
            return data
        for marker in cls._marker_keys:
            operand = data.get(marker)
            if not isinstance(operand, dict) or "task" not in operand:
                continue
            if not operand.keys() <= {"task", "key"}:
                continue  # Not the old form either; leave it to field validation.
            if (key := operand.get("key")) is None:
                fixed = f"{marker}: {operand['task']}"
            else:
                fixed = f"{marker}: {operand['task']}, key: {key}"
            raise ValueError(f"the key of an XCom reference goes beside {marker}; write {{{fixed}}}")
        return data

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=True, has_marker=True)

    def iter_dependency_task_ids(self) -> Iterator[str]:
        yield self.target

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        yield self

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        if self.key != BaseXCom.XCOM_RETURN_KEY:
            return "non-return-value XCom is not supported in a 'run:' task"
        if not top_level:
            return (
                "an XCom ($x) nested inside a run argument is not supported; "
                "pass the upstream output as its own top-level run argument"
            )
        return None

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> XComArg:
        return ctx.build_xcom_arg(self)

    def as_xcom_arg(self, ctx: ArgumentContext) -> XComArg:
        return ctx.build_xcom_arg(self)

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> XComArg:
        return ctx.build_xcom_arg(self)

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> XComArg:
        return ctx.build_xcom_arg(self)


class TemplateRef(_MarkerRef):
    """
    A Jinja template, rendered when the task runs.

    The template is a Jinja string, or a file reference (``$f``) to load a
    template file.
    """

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "description": (
                "A Jinja template, rendered when the task runs. This can be an "
                "inline string, or a file reference ($f) to load a template file."
            ),
        },
    )

    _marker_keys = TEMPLATE_KEYS
    _operand_field = "source"

    source: str | FileRef = Field(
        serialization_alias="$t",
        validation_alias=AliasChoices(*TEMPLATE_KEYS),
        title="Jinja template",
    )

    @classmethod
    def _process_value_schema(cls, field_schema: JsonSchemaValue) -> JsonSchemaValue:
        return _as_exclusive_union(field_schema)  # A string and an $f object are disjoint.

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=True, has_marker=True)

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        return f"{self._source_key} is not supported in a 'run:' task"

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> str:
        # $t over a string renders that string; $t over $f is a template file (read, then render).
        if isinstance(self.source, FileRef):
            return ctx.read_file(self.source.path)
        return self.source


class FileRef(_MarkerRef):
    """
    A file input (AIP-80 FileTemplate).

    The path is a static string. A templated filename (a ``$f`` wrapping a
    ``$t``) is reserved for a future release and rejected for now.
    """

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"description": "A file input."},
    )

    _marker_keys = FILE_KEYS
    _operand_field = "path"

    path: str = Field(
        serialization_alias="$f",
        validation_alias=AliasChoices(*FILE_KEYS),
        title="File path",
    )

    @field_validator("path", mode="before")
    @classmethod
    def _reject_templated_filename(cls, v: Any) -> Any:
        if _value_discriminator(v) == TemplateRef._marker_keys[0]:
            raise ValueError("templated filename ($f wrapping $t) is not supported yet")
        return v

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        return None

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=False, has_marker=True)

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> str | LiteralValue:
        return ctx.ensure_literal(ctx.read_file(self.path), rendered=rendered)


class ConstRef(_MarkerRef):
    """Force a literal; the value is taken verbatim."""

    _marker_keys = (CONST_KEY,)
    _operand_field = "value"

    value: Any = Field(
        serialization_alias="$const",
        validation_alias=AliasChoices(CONST_KEY),
        title="Literal value",
    )

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        return None

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=False, has_marker=False)

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> Any:
        return ctx.ensure_literal(self.value, rendered=rendered)


def _is_reserved_key(key: Any) -> bool:
    return isinstance(key, str) and key.startswith("$")


def _get_marker_key(v: Any) -> str | None:
    """Return the one ``$``-prefixed key of mapping *v*, or None."""
    if isinstance(v, dict) and len(dollar_keys := [k for k in v if _is_reserved_key(k)]) == 1:
        return dollar_keys[0]
    return None


def _get_marker_tag(v: Any, classes: Iterable[type[_MarkerRef]]) -> str | None:
    """
    Return the tag of the marker among *classes* that *v* is, or None.

    A raw mapping is matched by its marker key, and an instance by its class's
    marker keys; see :attr:`_MarkerRef._marker_keys`.
    """
    if (key := _get_marker_key(v)) is None and (marker_keys := getattr(type(v), "_marker_keys", ())):
        key = marker_keys[0]
    return next((cls._marker_keys[0] for cls in classes if key in cls._marker_keys), None)


_LITERAL_TAG = "literal"
_LIST_TAG = "list"
_MISPLACED_TAG = "misplaced"


class _MisplacedMarker(BaseModel):
    """A marker written where it is not valid; validation always fails with why."""

    @model_validator(mode="before")
    @classmethod
    def _reject(cls, data: Any) -> Any:
        raise ValueError(_MISPLACED_MARKER_ERRORS[str(_get_marker_key(data))])


if TYPE_CHECKING:
    _Misplaced: TypeAlias = Never  # Never constructed, so no union holds one for mypy.
else:
    _Misplaced = SkipJsonSchema[_MisplacedMarker]


def _iter_source_dependency_task_ids(sources: Iterable[SourceNode]) -> Iterator[str]:
    for source in sources:
        yield from source.iter_dependency_task_ids()


def _iter_source_xcom_refs(sources: Iterable[SourceNode]) -> Iterator[XComRef]:
    for source in sources:
        yield from source.iter_xcom_refs()


def _source_discriminator(v: Any) -> str | None:
    """Route a raw mapping source by its marker key; a list is a literal source."""
    # The list sources are the only root models among the sources, and
    # RootModel itself is not copied by Cadwyn.
    if isinstance(v, (list, RootModel)):
        return _LIST_TAG
    if tag := _get_marker_tag(v, (XComRef, ZipRef, ConcatRef)):
        return tag
    if _get_marker_key(v) == MAP_KEY:
        return _MISPLACED_TAG
    return None


class LiteralListSource(RootModel):
    """A literal list to expand over; its items are literal values."""

    root: list[Value]

    @model_validator(mode="after")
    def _reject_markers(self):
        if any(item.build_marker_flags().has_marker for item in self.root):
            raise ValueError("a literal list to expand over cannot contain a marker; expand over $x instead")
        return self

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return iter(())

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> list[Any]:
        """Return each item, coerced as the argument it is expanded into."""
        return [coerce(item.as_operator_argument(ctx, rendered=False)) for item in self.root]


class KwargsListSource(RootModel):
    """A literal list for ``expand_kwargs()``; each item is a mapping, or ``$x`` for a whole row."""

    root: list[Value]

    @model_validator(mode="after")
    def _check_items(self):
        for item in self.root:
            match item:
                case XComRef() | Literal(root=dict()):
                    pass
                case _:
                    raise ValueError("each item of a literal $expand list must be a mapping or $x")
        return self

    def iter_dependency_task_ids(self) -> Iterator[str]:
        for item in self.root:
            yield from item.iter_dependency_task_ids()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        for item in self.root:
            if isinstance(item, XComRef):
                yield item

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> list[Any]:
        """Return each row; *build_value* builds each value of a mapping from its key and value."""
        rows: list[Any] = []
        for item in self.root:
            match item:
                case Literal(root=dict() as row):
                    rows.append({key: build_value(key, value) for key, value in row.items()})
                case _:
                    rows.append(item.as_operator_argument(ctx, rendered=False))
        return rows


_SOURCE_DISCRIMINATOR = Discriminator(
    _source_discriminator,
    custom_error_type="invalid_expand_source",
    custom_error_message="expected a list, $x, $zip or $concat",
)


class ZipRef(_MarkerRef):
    """Python's ``zip()`` over several sources; ``default`` fills the shorter ones."""

    _marker_keys = (ZIP_KEY,)
    _operand_field = "sources"
    _unset_options = ("default",)

    sources: list[_SourceItem] = Field(
        serialization_alias=ZIP_KEY,
        validation_alias=AliasChoices(ZIP_KEY),
        min_length=1,
        title="Sources to zip",
    )
    default: Any = Field(default=None, title="Value for a missing item")

    @property
    def has_default(self) -> bool:
        """Whether ``default`` is set; ``default: null`` is a default of None."""
        return "default" in self.model_fields_set

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return _iter_source_dependency_task_ids(self.sources)

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return _iter_source_xcom_refs(self.sources)

    def as_xcom_arg(self, ctx: ArgumentContext) -> XComArg:
        first, *rest = (source.as_xcom_arg(ctx) for source in self.sources)
        if self.has_default:
            return first.zip(*rest, fillvalue=self.default)
        return first.zip(*rest)

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> XComArg:
        return self.as_xcom_arg(ctx)

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> XComArg:
        return self.as_xcom_arg(ctx)


class ConcatRef(_MarkerRef):
    """Python's ``concat()`` of several sources."""

    _marker_keys = (CONCAT_KEY,)
    _operand_field = "sources"

    sources: list[_SourceItem] = Field(
        serialization_alias=CONCAT_KEY,
        validation_alias=AliasChoices(CONCAT_KEY),
        min_length=1,
        title="Sources to concatenate",
    )

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return _iter_source_dependency_task_ids(self.sources)

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return _iter_source_xcom_refs(self.sources)

    def as_xcom_arg(self, ctx: ArgumentContext) -> XComArg:
        first, *rest = (source.as_xcom_arg(ctx) for source in self.sources)
        return first.concat(*rest)

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> XComArg:
        return self.as_xcom_arg(ctx)

    def as_expand_kwargs_argument(
        self, ctx: ArgumentContext, build_value: Callable[[str, Value], Any]
    ) -> XComArg:
        return self.as_xcom_arg(ctx)


_SourceItem = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[ZipRef, Tag(ZipRef._marker_keys[0])]
    | Annotated[ConcatRef, Tag(ConcatRef._marker_keys[0])]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(
        _source_discriminator,
        custom_error_type="invalid_combined_source",
        custom_error_message="expected $x, $zip or $concat",
    ),
]
"""What ``$zip`` and ``$concat`` combine: XCom references, as Python's ``zip()`` and ``concat()`` take."""


ExpandSource = Annotated[
    Annotated[LiteralListSource, Tag(_LIST_TAG)]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[ZipRef, Tag(ZipRef._marker_keys[0])]
    | Annotated[ConcatRef, Tag(ConcatRef._marker_keys[0])]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    _SOURCE_DISCRIMINATOR,
]
"""What an argument-level ``$expand`` expands over."""

KwargsSource = Annotated[
    Annotated[KwargsListSource, Tag(_LIST_TAG)]
    | Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[ZipRef, Tag(ZipRef._marker_keys[0])]
    | Annotated[ConcatRef, Tag(ConcatRef._marker_keys[0])]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    _SOURCE_DISCRIMINATOR,
]
"""What the ``$expand`` key of ``with:`` or ``run:`` expands over, as ``expand_kwargs()``."""


class ExpandRef(_MarkerRef):
    """An argument that takes one element of its source per instance, as Python's ``expand()``."""

    _marker_keys = (EXPAND_KEY,)
    _operand_field = "source"

    source: ExpandSource = Field(
        serialization_alias=EXPAND_KEY,
        validation_alias=AliasChoices(EXPAND_KEY),
        title="Source to expand over",
    )

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return self.source.iter_dependency_task_ids()

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return self.source.iter_xcom_refs()

    def as_expand_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any]) -> ExpandArgument:
        """Build what ``expand()`` takes for this argument; *coerce* converts one literal item."""
        return self.source.as_expand_argument(ctx, coerce)


class ExpandPlaceholder(_MarkerRef):
    """A ``run:`` argument that each ``$expand`` element sets, as ``expand_kwargs()`` does."""

    _marker_keys = (KEYWORD_KEY,)
    _operand_field = "keyword"
    _unset_options = ("default",)

    keyword: str = Field(
        serialization_alias=KEYWORD_KEY,
        validation_alias=AliasChoices(KEYWORD_KEY),
        title="Keyword",
        json_schema_extra={"enum": [EXPAND_KEYWORD]},
    )
    default: Any = Field(default=None, title="Value when an element leaves the argument out")

    @field_validator("keyword")
    @classmethod
    def _check_keyword(cls, v: str) -> str:
        if v != EXPAND_KEYWORD:
            raise ValueError(f"unknown keyword {v!r}; only {{$: expand}} is valid")
        return v

    @property
    def has_default(self) -> bool:
        """Whether ``default`` is set; ``default: null`` is a default of None."""
        return "default" in self.model_fields_set

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())


def _value_discriminator(v: Any) -> str:
    """
    Route a raw value to a marker branch, or to ``literal``.

    The prefix ``$`` is reserved to express Airflow constructs. To prevent
    typos, any unknown ``$``-prefixed strings are routed here and rejected.

    If such a key is needed, it can be wrapped in ``$const``, which would
    avoid this discriminator (only used by :class:`Literal`).

    A mapping is routed by its one ``$``-prefixed key; any other keys are that
    marker's options, validated by the marker. A mapping with more than one
    ``$`` key is routed to ``literal``, which rejects it.
    """
    if tag := _get_marker_tag(v, (XComRef, TemplateRef, FileRef, ConstRef)):
        return tag
    if _get_marker_key(v) in _MISPLACED_MARKER_ERRORS:
        return _MISPLACED_TAG
    return _LITERAL_TAG


class Literal(RootModel):
    """
    A literal value.

    Containers are validated recursively so nested markers resolve; scalars pass
    through. A ``$``-prefixed key here is a misused marker, so it is rejected.
    """

    root: dict[str, Value] | list[Value] | str | int | float | bool | datetime.datetime | datetime.date | None

    model_config = ConfigDict(
        json_schema_extra={
            "not": {"type": "object", "not": {"patternProperties": {r"^\$": False}}},
            "description": "A literal value.",
        }
    )

    @model_validator(mode="before")
    @classmethod
    def _reject_reserved_keys(cls, v: Any) -> Any:
        if isinstance(v, dict):
            if len(reserved := [k for k in v if _is_reserved_key(k)]) > 1:
                raise ValueError(f"a value may carry only one '$' marker, found {reserved}")
            if reserved:
                raise ValueError(
                    f"unexpected key {reserved[0]!r}: '$'-prefixed keys are reserved "
                    f"markers; wrap a literal '$' key in $const"
                )
        return v

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        # Pydantic generates a pretty messy schema from this. Clean it up since
        # essentially we accept "whatever the format can implicitly accept".
        schema = handler(core_schema)
        schema["oneOf"] = [
            *(b for b in schema.pop("anyOf") if b.get("type") in ("object", "array")),
            {"type": "boolean"},
            {"type": "null"},
            {"type": "number"},
            {"type": "string"},
        ]
        return schema

    def _iter_nested_values(self) -> Iterator[Value]:
        """Yield the nested values of a container literal; nothing for a scalar."""
        if isinstance(self.root, dict):
            yield from self.root.values()
        elif isinstance(self.root, list):
            yield from self.root

    def build_marker_flags(self) -> _MarkerFlags:
        child_flags = [child.build_marker_flags() for child in self._iter_nested_values()]
        return _MarkerFlags(
            needs_render=any(m.needs_render for m in child_flags),
            has_marker=any(m.has_marker for m in child_flags),
        )

    def iter_dependency_task_ids(self) -> Iterator[str]:
        for child in self._iter_nested_values():
            yield from child.iter_dependency_task_ids()

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        # Anything inside a literal container is nested, so a bindable top-level $x cannot live here.
        for child in self._iter_nested_values():
            if error := child.get_run_binding_error(top_level=False):
                return error
        return None

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> OperatorArgument:
        if isinstance(self.root, dict):
            return {k: v.as_operator_argument(ctx, rendered=rendered) for k, v in self.root.items()}
        if isinstance(self.root, list):
            return [v.as_operator_argument(ctx, rendered=rendered) for v in self.root]
        return ctx.ensure_literal(self.root, rendered=rendered)


def _iter_value_xcom_refs(value: Value) -> Iterator[XComRef]:
    """Yield the XCom references in *value*, nested ones included."""
    if isinstance(value, XComRef):
        yield value
    elif isinstance(value, Literal):
        for child in value._iter_nested_values():
            yield from _iter_value_xcom_refs(child)


Value = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[TemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_value_discriminator),
]
"""A value anywhere in ``with:`` or ``run:``, including nested in a literal."""


def _operator_argument_discriminator(v: Any) -> str:
    """Route an operator argument's whole value; it may also be ``$expand``."""
    return _get_marker_tag(v, (ExpandRef,)) or _value_discriminator(v)


def _handler_argument_discriminator(v: Any) -> str:
    """
    Route a handler argument's whole value; it may also be ``$expand`` or ``{$: expand}``.

    A template here is considered misplaced since a handler may not receive
    rendered values, so the schema does not offer one. One nested in a literal
    is rejected by ``Task``'s check of what a handler binds instead, as nested
    values share ``Value``.
    """
    if tag := _get_marker_tag(v, (ExpandPlaceholder,)):
        return tag
    if (tag := _operator_argument_discriminator(v)) == TemplateRef._marker_keys[0]:
        return _MISPLACED_TAG
    return tag


OperatorArgumentValue = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[TemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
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

TemplateRef.model_rebuild()
FileRef.model_rebuild()
Literal.model_rebuild()
LiteralListSource.model_rebuild()
KwargsListSource.model_rebuild()
ZipRef.model_rebuild()
ConcatRef.model_rebuild()
ExpandRef.model_rebuild()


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

    model_config = ConfigDict(
        extra="allow",
        json_schema_extra={"description": "A ready-made operator (uses) or task with custom code (run)."},
    )

    @model_validator(mode="before")
    @classmethod
    def _check_task(cls, data: Any) -> Any:
        if isinstance(data, dict):
            for k in TASK_ASSET_IO_KEYS:
                if k in data:
                    raise ValueError(f"{k!r} not yet implemented")
            for k in TASK_CALLBACK_KEYS:
                if k in data:
                    raise ValueError(f"{k!r} (callback) not yet implemented")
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

    def is_mapped(self) -> bool:
        """Whether the task uses any task mapping syntax."""
        return self.expand_kwargs is not None or any(
            isinstance(v, (ExpandRef, ExpandPlaceholder))
            for v in itertools.chain(self.with_.values(), (self.run or {}).values())
        )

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
            for k in DAG_CALLBACK_KEYS:
                if k in data:
                    raise ValueError(f"Dag-level {k!r} not yet implemented")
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

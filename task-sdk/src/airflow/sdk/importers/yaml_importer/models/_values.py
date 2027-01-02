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
"""The value grammar of the YAML Dag format: the ``$`` markers and literal values."""

from __future__ import annotations

import contextlib
import copy
import datetime
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, NamedTuple

import attrs
from pydantic import (
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    PrivateAttr,
    RootModel,
    StrictInt,
    StrictStr,
    Tag,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic.json_schema import SkipJsonSchema

from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.importers.yaml_importer.envsub import EnvsubValue, substitute_env

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator
    from typing import Never, Self, TypeAlias, TypeVar

    from pydantic import GetJsonSchemaHandler, ModelWrapValidatorHandler
    from pydantic.json_schema import JsonSchemaValue
    from pydantic_core import CoreSchema

    from airflow.sdk import XComArg
    from airflow.sdk.definitions._internal.templater import LiteralValue
    from airflow.sdk.importers.yaml_importer.models._protocols import (
        ArgumentContext,
        OperatorArgument,
        ValueNode,
    )

    _MarkerRefT = TypeVar("_MarkerRefT", bound="_MarkerRef")

XCOM_KEYS = ("$x", "$xcom")
TEMPLATE_KEYS = ("$t", "$template")
FILE_KEYS = ("$f", "$file")
CONST_KEY = "$const"
ENVSUB_KEY = "$envsub"
EXPAND_KEY = "$expand"
ZIP_KEY = "$zip"
CONCAT_KEY = "$concat"
MAP_KEY = "$map"
ARG_KEY = "$arg"
IMPORT_KEY = "$import"
KEYWORD_KEY = "$"
EXPAND_KEYWORD = "expand"

# Why a marker that is valid somewhere is not valid where it was written.
_MISPLACED_MARKER_ERRORS = {
    EXPAND_KEY: "$expand is only valid as an argument's whole value, or as a key of 'with:' or 'run:'",
    KEYWORD_KEY: "{$: expand} is only valid as an argument's whole value in a 'run:' task",
    ZIP_KEY: "$zip is only valid inside $expand",
    CONCAT_KEY: "$concat is only valid inside $expand",
    MAP_KEY: "$map is not supported yet; return the values you need from an upstream task, and expand over its $x",
    IMPORT_KEY: "$import cannot be expanded over or passed to a 'run:' task",
    ARG_KEY: "$arg is only valid as an argument's whole value in 'with:' or 'run:'",
    **{key: f"{key} is not supported in a 'run:' task" for key in TEMPLATE_KEYS},
}

_registered_marker_keys: set[str] = {MAP_KEY}


def is_marker_key(key: object) -> bool:
    return key in _registered_marker_keys


def _as_exclusive_union(schema: JsonSchemaValue) -> JsonSchemaValue:
    """
    Rewrite a disjoint ``anyOf`` union in place to ``oneOf``.

    Pydantic emits ``anyOf`` (one or more match) for ``X | Y`` unions, but when
    the branches are mutually exclusive, ``oneOf`` (exactly one match) accepts
    the same values but generates better client code.

    Only call this on unions whose branches are provably disjoint; on an
    overlapping union, ``oneOf`` incorrectly rejects valid values. A branch that
    is itself only a ``oneOf`` is inlined.

    This operation is performed in-place. The same modified object is returned.
    """
    with contextlib.suppress(KeyError):
        schema["oneOf"] = [
            branch
            for member in schema.pop("anyOf")
            for branch in (member["oneOf"] if member.keys() == {"oneOf"} else (member,))
        ]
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
        raise ValueError(cls._get_unknown_option_error(marker, unknown[0], options))

    @classmethod
    def _get_unknown_option_error(cls, marker: str, option: str, options: set[str]) -> str:
        """Explain that *option*, written beside *marker*, is not in *options*."""
        expected = f"expected one of {sorted(options)}" if options else "it takes no options"
        return f"{option!r} is not an option of {marker}; {expected}"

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


class _BuildsOwnFieldValue:
    """
    A value that builds itself as written.

    Its marker decides what it becomes, not the field's type, so it is not
    coerced. See :meth:`ValueNode.as_field_argument`.
    """

    def as_field_argument(
        self: ValueNode,
        ctx: ArgumentContext,
        coerce: Callable[[Any], Any],
        *,
        rendered: bool,
    ) -> OperatorArgument:
        return self.as_operator_argument(ctx, rendered=rendered)


class _CoercedToFieldType:
    """
    A plain YAML value, converted to the field's type.

    It is kept literal if the field renders. See
    :meth:`ValueNode.as_field_argument`.
    """

    def as_field_argument(
        self: ValueNode,
        ctx: ArgumentContext,
        coerce: Callable[[Any], Any],
        *,
        rendered: bool,
    ) -> OperatorArgument:
        value = coerce(self.as_operator_argument(ctx, rendered=False))
        return ctx.ensure_literal(value, rendered=rendered)


class EnvsubRef(_MarkerRef):
    """
    A string with environment variables substituted.

    The variables are read when the document is validated. The value is a
    literal: one that looks like a template is not rendered.
    """

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "description": (
                "A string with environment variables substituted when the Dag is parsed. "
                "${NAME} is the variable's value, and ${NAME:-default} is the default if "
                "the variable is unset or empty. The result can be stored in plain text "
                "with the Dag, so this must not be used for a secret."
            ),
        },
    )

    _marker_keys = (ENVSUB_KEY,)
    _operand_field = "template"

    template: StrictStr = Field(
        serialization_alias=ENVSUB_KEY,
        validation_alias=AliasChoices(ENVSUB_KEY),
        title="String with environment variable references",
    )

    _value: str = PrivateAttr()

    @model_validator(mode="after")
    def _substitute(self) -> Self:
        self._value = substitute_env(self.template)
        return self

    @property
    def value(self) -> str:
        """The string after substitution."""
        return self._value

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        return None

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=False, has_marker=False)

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> str | LiteralValue:
        return ctx.ensure_literal(self.value, rendered=rendered)

    def as_field_argument(
        self,
        ctx: ArgumentContext,
        coerce: Callable[[Any], Any],
        *,
        rendered: bool,
    ) -> OperatorArgument:
        return ctx.ensure_literal(coerce(EnvsubValue(self.value)), rendered=rendered)


def _validate_marker(cls: type[_MarkerRefT], v: Any) -> _MarkerRefT:
    """Validate *v* as the marker *cls* where no union does, keeping the reason of a failure."""
    try:
        return cls.model_validate(v)
    except ValidationError as exc:
        reasons = "; ".join(error["msg"].removeprefix("Value error, ") for error in exc.errors())
        raise ValueError(f"{cls._marker_keys[0]}: {reasons}") from None


def _resolve_envsub(v: Any) -> Any:
    """Replace *v* with its string if it is an ``$envsub``."""
    return _validate_marker(EnvsubRef, v).value if _get_marker_key(v) == ENVSUB_KEY else v


def _resolve_document_string(v: Any) -> Any:
    """Replace *v* with its string if it is an ``$envsub``, or a ``$const`` of a string."""
    if _get_marker_key(v) != CONST_KEY:
        return _resolve_envsub(v)
    if not isinstance(value := _validate_marker(ConstRef, v).value, str):
        raise ValueError(f"$const here takes a string, not {value!r}")
    return value


def resolve_untyped_markers(value: Any, *, reject_others: bool) -> Any:
    """
    Resolve each ``$envsub`` and ``$const`` in *value*, at any depth.

    This is for a value outside the value grammar, such as a Dag- or task-level
    argument. No other marker has a meaning there. One is an error if
    *reject_others* is set, and a literal mapping otherwise. A ``$`` key that is
    not a marker, such as a JSON Schema ``$ref`` in a param, is always kept.

    :raises ValueError: if a marker is invalid or rejected.
    """
    if isinstance(value, list):
        return [resolve_untyped_markers(item, reject_others=reject_others) for item in value]
    if not isinstance(value, dict):
        return value
    if ENVSUB_KEY in value or CONST_KEY in value:
        if len(reserved := [k for k in value if _is_reserved_key(k)]) > 1:
            raise ValueError(f"a value may carry only one '$' marker, found {reserved}")
        if ENVSUB_KEY in value:
            return _resolve_envsub(value)
        return _validate_marker(ConstRef, value).value
    # An $import mapping is a literal here. Rejecting it would change what an
    # existing document means, which needs a format version change (YAML ADR-0002).
    if reject_others and (marker := next((k for k in value if is_marker_key(k) and k != IMPORT_KEY), None)):
        raise ValueError(f"marker key {marker!r} may only be used in 'with:' or 'run:'")
    return {k: resolve_untyped_markers(v, reject_others=reject_others) for k, v in value.items()}


def resolve_untyped_argument(value: Any, *, reject_others: bool) -> Any:
    """
    Resolve the markers in the whole *value* of an argument.

    As :func:`resolve_untyped_markers`, but an ``$envsub`` gives an
    :class:`EnvsubValue`, to convert to the argument's type.
    """
    resolved = resolve_untyped_markers(value, reject_others=reject_others)
    return EnvsubValue(resolved) if _get_marker_key(value) == ENVSUB_KEY else resolved


class _ExclusiveUnionSchema:
    """Publish the annotated union as ``oneOf``; see :func:`_as_exclusive_union`."""

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        return _as_exclusive_union(handler(core_schema))


OperandString = Annotated[
    str,
    BeforeValidator(
        _resolve_envsub,
        json_schema_input_type=Annotated["str | EnvsubRef", _ExclusiveUnionSchema],
    ),
]
"""A string operand or option of a marker."""

DocumentString = Annotated[
    str,
    BeforeValidator(
        _resolve_document_string,
        json_schema_input_type=Annotated["str | EnvsubRef | ConstRef", _ExclusiveUnionSchema],
    ),
]
"""The string value of a key of the document, such as ``dag_id``."""

NonEmptyDocumentString = Annotated[
    str,
    Field(min_length=1),
    BeforeValidator(
        _resolve_document_string,
        json_schema_input_type=Annotated[
            "Annotated[str, Field(min_length=1)] | EnvsubRef | ConstRef", _ExclusiveUnionSchema
        ],
    ),
]
"""As ``DocumentString``, but it may not be empty, also after substitution."""


class XComRef(_BuildsOwnFieldValue, _MarkerRef):
    """An upstream task's XCom output."""

    _marker_keys = XCOM_KEYS
    _operand_field = "target"

    target: OperandString = Field(
        serialization_alias="$x",
        validation_alias=AliasChoices(*XCOM_KEYS),
        title="XCom task ID",
    )
    key: OperandString = Field(default=BaseXCom.XCOM_RETURN_KEY, title="XCom key")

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


class TemplateRef(_BuildsOwnFieldValue, _MarkerRef):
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

    source: OperandString | FileRef = Field(
        serialization_alias="$t",
        validation_alias=AliasChoices(*TEMPLATE_KEYS),
        title="Jinja template",
    )

    @classmethod
    def _process_value_schema(cls, field_schema: JsonSchemaValue) -> JsonSchemaValue:
        return _as_exclusive_union(field_schema)  # A string and an $f object are disjoint.

    @field_validator("source", mode="before")
    @classmethod
    def _resolve_source(cls, v: Any) -> Any:
        return _resolve_envsub(v)  # Before the union, so an error is reported once.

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


class TemplateSource(str):
    """The text of a ``$t`` in the arguments of an ``$import``."""


class ImportTemplateRef(TemplateRef):
    """
    A ``$t`` in the arguments of an ``$import``.

    Its text is a :class:`TemplateSource`, so the builder can tell it from a
    plain value after the call, once the callee has passed it on.
    """

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> str:
        return TemplateSource(super().as_operator_argument(ctx, rendered=rendered))


class FileRef(_BuildsOwnFieldValue, _MarkerRef):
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

    path: OperandString = Field(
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


class ConstRef(_CoercedToFieldType, _MarkerRef):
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


class ImportRef(_BuildsOwnFieldValue, _MarkerRef):
    """
    A Python object by import path, or the result of calling it.

    The object is called if ``args`` or ``kwargs`` is given, even as null.
    """

    _marker_keys = (IMPORT_KEY,)
    _operand_field = "target"
    _unset_options = ("args", "kwargs")

    target: OperandString | ImportRef = Field(
        serialization_alias=IMPORT_KEY,
        validation_alias=AliasChoices(IMPORT_KEY),
        title="Import path, or a nested $import",
    )
    args: list[ImportArgumentValue] | None = Field(default=None, title="Positional arguments")
    kwargs: dict[str, ImportArgumentValue] | None = Field(default=None, title="Keyword arguments")

    @classmethod
    def _process_value_schema(cls, field_schema: JsonSchemaValue) -> JsonSchemaValue:
        return _as_exclusive_union(field_schema)  # A string and an $import object are disjoint.

    @classmethod
    def _get_unknown_option_error(cls, marker: str, option: str, options: set[str]) -> str:
        # The likely mistake is an argument written beside the marker, as
        # {$import: f, x: 1}, so say where it goes.
        return f"{option!r} is not an option of {marker}; put it under 'kwargs:' to pass it as an argument"

    @field_validator("target", mode="before")
    @classmethod
    def _check_target(cls, v: Any) -> Any:
        match v := _resolve_envsub(v):
            case "":
                raise ValueError("$import needs an import path")
            case str():
                return v
            case ImportRef():
                return v
        if _get_marker_key(v) == IMPORT_KEY:
            return v
        raise ValueError(f"$import takes an import path or a nested $import, not {v!r}")

    @property
    def called(self) -> bool:
        """Whether to call the object; ``args`` or ``kwargs`` is set, even null."""
        return not self.model_fields_set.isdisjoint(("args", "kwargs"))

    @property
    def import_path(self) -> str:
        """The import path this resolves from, through any nesting."""
        target = self.target
        return target if isinstance(target, str) else target.import_path

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        return "$import is not supported in a 'run:' task"

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=False, has_marker=False)

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> Any:
        return ctx.ensure_literal(ctx.evaluate_import(self), rendered=rendered)


# Why a marker is not valid in the arguments of a called $import.
_IMPORT_ARGUMENT_ERRORS = {
    **{key: f"{key} cannot be passed to $import; the call runs when the Dag is parsed" for key in XCOM_KEYS},
    EXPAND_KEY: "$expand cannot be passed to $import; the call runs once, when the Dag is parsed",
}


class _MisplacedInImport(BaseModel):
    """
    A marker written in the arguments of a called ``$import``.

    Validation always fails, saying why.
    """

    @model_validator(mode="before")
    @classmethod
    def _reject(cls, data: Any) -> Any:
        key = str(_get_marker_key(data))
        raise ValueError(_IMPORT_ARGUMENT_ERRORS.get(key, f"{key} cannot be passed to $import"))


class ArgRef(_BuildsOwnFieldValue, _MarkerRef):
    """
    An argument of an enclosing group, as its ``with:`` binds it.

    This is replaced by the bound value once the document's structure is
    resolved, or by a reference to the argument if its group maps it, so it is
    never built.
    """

    _marker_keys = (ARG_KEY,)
    _operand_field = "name"
    _unset_options = ("at",)

    name: str = Field(
        serialization_alias=ARG_KEY,
        validation_alias=AliasChoices(ARG_KEY),
        min_length=1,
        title="Group argument name",
    )
    at: list[StrictStr | StrictInt] = Field(default_factory=list, title="Where to read in the argument")
    """Keys and indexes into the bound value, outermost first; empty reads the whole value."""

    @field_validator("at", mode="before")
    @classmethod
    def _normalize_at(cls, v: Any) -> Any:
        if isinstance(v, (str, int)) and not isinstance(v, bool):
            return [v]
        if v == []:
            raise ValueError("'at' needs at least one key or index")
        return v

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        schema = super().__get_pydantic_json_schema__(core_schema, handler)
        step = {"type": ["string", "integer"]}
        schema["properties"]["at"] = {
            "title": schema["properties"]["at"]["title"],
            "oneOf": [step, {"type": "array", "items": step, "minItems": 1}],
        }
        return schema

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return iter(())

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        return None  # Checked on the bound value instead.

    def build_marker_flags(self) -> _MarkerFlags:
        raise TypeError(f"$arg {self.name!r} was not replaced by its bound value")

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> Never:
        raise TypeError(f"$arg {self.name!r} was not replaced by its bound value")


@attrs.frozen
class MappedArgRef:
    """
    An argument of a mapped group, read by a task inside it.

    Each instance of the group has its own value, known only when a task
    reads it. A ``$arg`` to a mapped argument is replaced by this, which has
    no spelling of its own in a document.
    """

    group_id: str
    """The mapped group's id in the Dag."""
    name: str
    """The argument's name in the group's ``with:``."""
    source_refs: list[XComRef]
    """What the group expands over, which a task reading this depends on."""
    missing_from: list[int] = attrs.field(factory=list)
    """
    Indexes of the elements of the group's literal ``$expand`` list that
    lack this argument.
    """

    def build_marker_flags(self) -> _MarkerFlags:
        return _MarkerFlags(needs_render=True, has_marker=True)  # Resolved as a field renders, as $x is.

    def iter_dependency_task_ids(self) -> Iterator[str]:
        return (ref.target for ref in self.source_refs)

    def iter_xcom_refs(self) -> Iterator[XComRef]:
        return iter(self.source_refs)

    def get_run_binding_error(self, *, top_level: bool = True) -> str | None:
        # A stub's bindings are checked against every literal element when the Dag is serialized.
        if self.missing_from:
            return (
                f"$arg {self.name!r} of mapped group {self.group_id!r} is missing from literal $expand "
                f"element(s) {self.missing_from}; a 'run:' task needs every element to have it"
            )
        return None

    def as_operator_argument(self, ctx: ArgumentContext, *, rendered: bool) -> Any:
        return ctx.build_mapped_argument(self)

    def as_field_argument(self, ctx: ArgumentContext, coerce: Callable[[Any], Any], *, rendered: bool) -> Any:
        return ctx.build_mapped_argument(self)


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
    if tag := _get_marker_tag(v, (XComRef, TemplateRef, FileRef, ConstRef, EnvsubRef, ImportRef)):
        return tag
    if _get_marker_key(v) in _MISPLACED_MARKER_ERRORS:
        return _MISPLACED_TAG
    return _LITERAL_TAG


class Literal(_CoercedToFieldType, RootModel):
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

    def as_field_argument(
        self,
        ctx: ArgumentContext,
        coerce: Callable[[Any], Any],
        *,
        rendered: bool,
    ) -> OperatorArgument:
        if self.build_marker_flags().has_marker:
            return self.as_operator_argument(ctx, rendered=rendered)
        return super().as_field_argument(ctx, coerce, rendered=rendered)


def _iter_value_xcom_refs(value: Value) -> Iterator[XComRef]:
    """Yield the XCom references in *value*, nested ones included."""
    if isinstance(value, XComRef):
        yield value
    elif isinstance(value, Literal):
        for child in value._iter_nested_values():
            yield from _iter_value_xcom_refs(child)


def _contains_import(value: Value) -> bool:
    """Whether *value* is or holds an ``$import``."""
    match value:
        case ImportRef():
            return True
        case Literal():
            return any(_contains_import(c) for c in value._iter_nested_values())
    return False


Value = Annotated[
    Annotated[XComRef, Tag(XComRef._marker_keys[0])]
    | Annotated[TemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[EnvsubRef, Tag(EnvsubRef._marker_keys[0])]
    | Annotated[ImportRef, Tag(ImportRef._marker_keys[0])]
    | Annotated[Literal, Tag(_LITERAL_TAG)]
    | Annotated[_Misplaced, Tag(_MISPLACED_TAG)],
    Discriminator(_value_discriminator),
]
"""A value anywhere in ``with:`` or ``run:``, including nested in a literal."""


def _import_argument_discriminator(v: Any) -> str:
    """Route a value in the ``args`` or ``kwargs`` of an ``$import``."""
    if (tag := _value_discriminator(v)) in (
        TemplateRef._marker_keys[0],
        FileRef._marker_keys[0],
        ConstRef._marker_keys[0],
        EnvsubRef._marker_keys[0],
        ImportRef._marker_keys[0],
        _LITERAL_TAG,
    ):
        return tag
    return _MISPLACED_TAG


class ImportArgumentLiteral(Literal):
    """
    A literal value in the arguments of an ``$import``.

    A container may hold the markers allowed there.

    ``$t`` is only valid if the call returns a templated object, which the
    builder checks after the call.
    """

    # Narrows the item type, which mypy rejects since dict and list are
    # invariant; nothing mutates root after validation, so this is safe.
    root: (  # type: ignore[assignment]
        dict[str, ImportArgumentValue]
        | list[ImportArgumentValue]
        | str
        | int
        | float
        | bool
        | datetime.datetime
        | datetime.date
        | None
    )


if TYPE_CHECKING:
    _MisplacedImportArgument: TypeAlias = Never
else:
    _MisplacedImportArgument = SkipJsonSchema[_MisplacedInImport]

ImportArgumentValue = Annotated[
    Annotated[ImportTemplateRef, Tag(TemplateRef._marker_keys[0])]
    | Annotated[FileRef, Tag(FileRef._marker_keys[0])]
    | Annotated[ConstRef, Tag(ConstRef._marker_keys[0])]
    | Annotated[EnvsubRef, Tag(EnvsubRef._marker_keys[0])]
    | Annotated[ImportRef, Tag(ImportRef._marker_keys[0])]
    | Annotated[ImportArgumentLiteral, Tag(_LITERAL_TAG)]
    | Annotated[_MisplacedImportArgument, Tag(_MISPLACED_TAG)],
    Discriminator(_import_argument_discriminator),
]
"""A value in the ``args`` or ``kwargs`` of an ``$import``, at any depth."""

ArgRef.model_rebuild()
FileRef.model_rebuild()
ImportArgumentLiteral.model_rebuild()
ImportRef.model_rebuild()
Literal.model_rebuild()
TemplateRef.model_rebuild()
XComRef.model_rebuild()

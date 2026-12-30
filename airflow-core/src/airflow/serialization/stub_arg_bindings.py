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
Materialize the TaskFlow arg-binding spec for lang-SDK stub tasks, at Dag-serialization time.

Any operator flagged ``is_stub`` (currently only ``@task.stub``'s ``_StubOperator``) gets its
ordered positional-argument spec built here, from the live operator's already-bound
``python_callable``/``op_args``/``op_kwargs`` -- called from ``OperatorSerialization`` the same way
``is_stub`` itself is derived, so no provider needs to duplicate this against the execution API's
``TaskArgBinding`` schema.

The arguments are checked with the shared mapped task rules, so a Python Dag and a language SDK's Dag get
the same errors.
"""

from __future__ import annotations

import copy
import datetime
import types
import typing
from collections.abc import Iterable, Mapping
from functools import cache
from inspect import Parameter, Signature, signature
from typing import TYPE_CHECKING, Any, Literal, NotRequired, cast

from pydantic import PydanticUserError, TypeAdapter
from pydantic.json_schema import GenerateJsonSchema
from typing_extensions import TypedDict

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
    check_foreign_expand,
    check_foreign_task,
    check_group_arg_key,
    check_json_value,
    check_mapped_parameters,
    is_ref,
)
from airflow.sdk import XComArg
from airflow.sdk.definitions._internal.expandinput import DictOfListsExpandInput, MappedArgument
from airflow.sdk.definitions._internal.types import is_arg_set  # noqa: SDK001
from airflow.sdk.definitions.context import KNOWN_CONTEXT_KEYS
from airflow.sdk.definitions.xcom_arg import ConcatXComArg, MapXComArg, PlainXComArg, ZipXComArg

if TYPE_CHECKING:
    from airflow.sdk.bases.decorator import DecoratedMappedOperator, DecoratedOperator
    from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator
    from airflow.sdk.definitions._internal.expandinput import OperatorExpandKwargsArgument  # noqa: SDK001


class _BindingEntryBase(TypedDict):
    name: str
    value_schema: NotRequired[dict[str, Any]]


class XComBindingEntry(_BindingEntryBase):
    """The output of an unmapped upstream task."""

    kind: Literal["xcom"]
    task_id: str


class SequenceBindingEntry(_BindingEntryBase):
    """The output of every map index of a mapped upstream task, as one list."""

    kind: Literal["sequence"]
    task_id: str


class LiteralBindingEntry(_BindingEntryBase):
    """An inline JSON value from the Dag file, or the signature's default."""

    kind: Literal["literal"]
    value: Any
    from_default: NotRequired[bool]


class GroupArgEntry(TypedDict):
    """The enclosing mapped task group whose expand argument *key* a ``param`` binding reads."""

    group_id: str
    key: str


class ParamBindingEntry(_BindingEntryBase):
    """A parameter the sidecar resolves per map index, into a ``literal`` or ``sequence`` binding."""

    kind: Literal["param"]
    default: NotRequired[Any]
    group_arg: NotRequired[GroupArgEntry]


class KwargsBindingEntry(TypedDict):
    """This map index's ``expand_kwargs()`` dict, which a Dag definition's runtime spreads; it has no name."""

    kind: Literal["kwargs"]


NamedArgBindingEntry = XComBindingEntry | SequenceBindingEntry | LiteralBindingEntry | ParamBindingEntry
"""An ``_arg_bindings`` entry that fills one named stub parameter."""

ArgBindingEntry = NamedArgBindingEntry | KwargsBindingEntry
"""One serialized ``_arg_bindings`` entry, stored as plain JSON."""


class _ValueSchemaGenerator(GenerateJsonSchema):
    """
    Pydantic's stock JSON-schema generation plus OpenAPI's fixed-width numeric formats.

    A foreign runtime decodes numbers into machine types, which the bare
    ``integer``/``number`` type names cannot convey; ``format`` is an annotation per
    JSON schema, so runtimes that don't know these names simply skip them.
    """

    def int_schema(self, schema):
        return {**super().int_schema(schema), "format": "int64"}

    def float_schema(self, schema):
        return {**super().float_schema(schema), "format": "double"}


# Most-derived first: datetime subclasses date, so it must be matched before date.
_TEMPORAL_BASES = (datetime.datetime, datetime.date, datetime.time, datetime.timedelta)


def _normalize_temporal_annotation(annotation: Any) -> Any:
    """
    Map temporal subclasses (e.g. ``pendulum.DateTime``) to their stdlib base.

    Applied recursively through unions and containers, and only as a retry when direct
    schema generation fails, so temporal types carrying their own pydantic schema keep it.
    """
    origin = typing.get_origin(annotation)
    args = typing.get_args(annotation)
    if origin is not None and args:
        normalized = tuple(_normalize_temporal_annotation(arg) for arg in args)
        if normalized == args:
            return annotation
        if origin in (typing.Union, types.UnionType):
            return typing.Union[normalized]  # noqa: UP007 -- runtime construction from a tuple
        return origin[normalized]
    if isinstance(annotation, type):
        return next((base for base in _TEMPORAL_BASES if issubclass(annotation, base)), annotation)
    return annotation


def _infer_value_schema(annotation: Any) -> dict[str, Any] | None:
    """
    Build the JSON-schema fragment for one stub parameter annotation, via pydantic.

    The pydantic-generated schema ships verbatim, so runtimes must treat it as
    open-vocabulary JSON schema. Returns ``None`` when the annotation constrains nothing
    (missing, ``Any``, bare ``None``) or pydantic cannot generate a schema for it; the
    binding then omits ``value_schema`` and the foreign runtime falls back to a
    decode-only check.
    """
    if annotation is Parameter.empty or annotation is None or annotation is Any:
        return None
    if annotation is type(None):
        # get_type_hints normalizes a bare ``None`` annotation to NoneType; a parameter
        # that can only ever be None constrains nothing worth shipping.
        return None
    try:
        schema = _generate_value_schema(annotation)
    except TypeError:
        # Unhashable annotations cannot key the cache; generate directly. Any pydantic
        # failure inside the body degrades to None there, so this retry never re-raises.
        schema = _generate_value_schema.__wrapped__(annotation)
    # Deep-copy so callers embedding the fragment never alias the cached dict.
    return copy.deepcopy(schema) if schema else None


@cache
def _generate_value_schema(annotation: Any) -> dict[str, Any] | None:
    """
    Generate the schema for one annotation, cached for the process lifetime.

    TypeAdapter construction is one of pydantic's most expensive operations and
    annotations are static, so re-serializations of the same Dag must not re-pay it.
    """
    # PydanticUserError/TypeError cover annotations pydantic can't schema; either way,
    # that degrades to no schema rather than failing Dag serialization.
    try:
        return TypeAdapter(annotation).json_schema(schema_generator=_ValueSchemaGenerator)
    except (PydanticUserError, TypeError):
        normalized = _normalize_temporal_annotation(annotation)
        if normalized is annotation:
            return None
        try:
            return TypeAdapter(normalized).json_schema(schema_generator=_ValueSchemaGenerator)
        except (PydanticUserError, TypeError):
            return None


def _get_stub_signature(op: DecoratedOperator | DecoratedMappedOperator) -> Signature:
    """Return the signature of *op*'s stub function, raising ``ValueError`` for one no runtime can bind."""
    sig = signature(op.python_callable)
    task_id = op.task_id
    for param in sig.parameters.values():
        if param.kind in (Parameter.VAR_POSITIONAL, Parameter.VAR_KEYWORD):
            raise ValueError(
                f"@task.stub task {task_id!r} must declare a fixed number of parameters for the "
                f"foreign runtime to bind against; *{param.name} is not supported"
            )
        if param.name in KNOWN_CONTEXT_KEYS:
            raise ValueError(
                f"@task.stub task {task_id!r} parameter {param.name!r} is an Airflow context key; "
                "stub signatures declare only data parameters -- the lang-SDK runtime injects its "
                "own task context natively (e.g. the Go SDK's sdk.TIRunContext parameter)"
            )
    return sig


def _check_stub_args(
    op: AbstractOperator,
    args: Mapping[str, Node],
    expand: ExpandValue | None = None,
    *,
    strict: bool = True,
) -> None:
    check_foreign_task(ForeignTask(_label(op), args, expand, strict=strict, group_ids=_get_group_ids(op)))


def _add_value_schemas(
    op: DecoratedOperator | DecoratedMappedOperator, sig: Signature, spec: list[NamedArgBindingEntry]
) -> list[NamedArgBindingEntry]:
    """Set each entry's ``value_schema`` from its parameter's annotation, when the annotation constrains it."""
    annotations = _resolve_param_annotations(op.python_callable, sig)
    for entry in spec:
        if (value_schema := _infer_value_schema(annotations[entry["name"]])) is not None:
            # Key omission (never ``None``) is the wire contract for "unconstrained":
            # ti_run responds with ``exclude_unset``, so an absent key stays absent.
            entry["value_schema"] = value_schema
    return spec


def _resolve_param_annotations(python_callable: Any, sig: Signature) -> dict[str, Any]:
    """Map each parameter to its serialization-time-resolvable annotation (``Parameter.empty`` when not)."""
    try:
        hints = typing.get_type_hints(python_callable)
    except (NameError, TypeError):
        # Annotations that cannot be resolved (e.g. names behind TYPE_CHECKING with
        # ``from __future__ import annotations``) degrade to "any".
        hints = {}

    def _resolve(name: str, param: Parameter) -> Any:
        if name in hints:
            return hints[name]
        if isinstance(param.annotation, str):
            return Parameter.empty
        return param.annotation

    return {name: _resolve(name, param) for name, param in sig.parameters.items()}


def _build_node(value: Any) -> Node:
    return _find_refs(value) or Value(value)


def _find_refs(value: Any) -> Node | None:
    match value:
        case PlainXComArg():
            producer = value.operator
            return XComRef(
                producer.task_id,
                value.key,
                needs_expansion=producer.get_needs_expansion(),
                is_mapped=producer.is_mapped,
                group_ids=_get_group_ids(producer),
            )
        case MapXComArg():
            return Map(cast("Ref", _find_refs(value.arg)))
        case ZipXComArg():
            fillvalue = _build_node(value.fillvalue) if is_arg_set(value.fillvalue) else None
            return Zip(tuple(cast("Ref", _find_refs(arg)) for arg in value.args), fillvalue)
        case ConcatXComArg():
            return Concat(tuple(cast("Ref", _find_refs(arg)) for arg in value.args))
        case Mapping():
            items: Iterable[Any] = value.values()
        case list() | tuple() | set() | frozenset():
            items = value
        case _:
            return None
    refs = tuple(ref for ref in map(_find_refs, items) if ref is not None)
    return NestedRefs(refs) if refs else None


def _get_group_ids(op: AbstractOperator) -> tuple[str | None, ...]:
    return tuple(group.group_id for group in op.iter_mapped_task_groups())


def _label(op: AbstractOperator) -> str:
    return f"Task {op.task_id!r}"


def _build_xcom_binding(value: PlainXComArg, name: str) -> XComBindingEntry | SequenceBindingEntry:
    if value.operator.get_needs_expansion():
        return {"name": name, "kind": "sequence", "task_id": value.operator.task_id}
    return {"name": name, "kind": "xcom", "task_id": value.operator.task_id}


def _build_group_arg_binding(value: MappedArgument, op: DecoratedOperator, name: str) -> ParamBindingEntry:
    reader = f"{_label(op)} parameter {name!r}"
    group = next((g for g in op.iter_mapped_task_groups() if g._expand_input is value._input), None)
    if group is None:
        raise build_group_arg_outside_error(reader)
    group_id = cast("str", group.group_id)
    key = value._key
    expand_input = value._input
    expand: ExpandValue
    if isinstance(expand_input, DictOfListsExpandInput):
        expand = {item_key: _build_node(item) for item_key, item in expand_input.value.items()}
    else:
        expand = _build_expand_kwargs_node(expand_input.value)
    check_group_arg_key(reader, group_id, key, expand)
    check_foreign_expand(
        _select_group_arg(expand, key), f"Mapped task group {group_id!r}", _get_group_ids(op)
    )
    return {"name": name, "kind": "param", "group_arg": {"group_id": group_id, "key": key}}


def _select_group_arg(expand: ExpandValue, key: str) -> ExpandValue:
    """Keep only the argument *key* of a mapped task group's expand input, which is all a stub reads."""
    if isinstance(expand, Mapping):
        return {key: expand[key]}
    if isinstance(expand, REF_TYPES):
        return expand
    return [{key: item[key]} if isinstance(item, Mapping) else item for item in expand]


def _build_call_binding(
    value: Any, op: DecoratedOperator, name: str, *, from_default: bool
) -> NamedArgBindingEntry:
    if isinstance(value, MappedArgument):
        return _build_group_arg_binding(value, op, name)
    if isinstance(value, PlainXComArg):
        return _build_xcom_binding(value, name)
    entry: LiteralBindingEntry = {"name": name, "kind": "literal", "value": value}
    if from_default:
        entry["from_default"] = True
    return entry


def _check_defaults(op: AbstractOperator, defaults: Mapping[str, Any]) -> None:
    """Raise ``ValueError`` for a default the spec cannot store, since only a JSON value can cross."""
    for name, value in defaults.items():
        label = f"{_label(op)} parameter {name!r} default"
        node = _build_node(value)
        if is_ref(node):
            raise ValueError(
                f"{label} is an upstream output, which a mapped task cannot take as a default; "
                "pass it in partial() instead"
            )
        check_json_value(node, label)


def _build_param_binding(name: str, defaults: Mapping[str, Any]) -> ParamBindingEntry:
    entry: ParamBindingEntry = {"name": name, "kind": "param"}
    if name in defaults:
        entry["default"] = defaults[name]
    return entry


def build_arg_bindings(op: DecoratedOperator) -> list[NamedArgBindingEntry] | None:
    """
    Bind the TaskFlow call arguments to the stub signature and build the ordered arg spec.

    The caller owns the precondition: ``OperatorSerialization._serialize_node`` calls this only for
    a non-mapped ``DecoratedOperator`` flagged ``is_stub``, and nothing here re-checks it.

    Each entry is ``xcom`` for an unmapped upstream's output, ``sequence`` for a mapped upstream's
    whole output, ``param`` for an expand argument of an enclosing mapped task group, and ``literal``
    for everything else. ``name`` is always the stub function's parameter name, so a foreign runtime
    can bind by name in addition to the positional order.

    Returns ``None`` for argless calls: the binding contract (including the signature checks
    below) applies only once a TaskFlow call actually passes arguments, so pre-TaskFlow stub
    Dags whose call arguments were always ignored keep serializing.
    """
    if not op.op_args and not op.op_kwargs:
        return None

    op_signature = _get_stub_signature(op)
    bound = op_signature.bind(*op.op_args, **op.op_kwargs)
    explicitly_bound = set(bound.arguments)
    bound.apply_defaults()

    args = {
        name: _build_node(value)
        for name, value in bound.arguments.items()
        if not isinstance(value, MappedArgument)
    }
    _check_stub_args(op, args)

    spec = [
        _build_call_binding(bound.arguments[name], op, name, from_default=name not in explicitly_bound)
        for name in op_signature.parameters
    ]
    return _add_value_schemas(op, op_signature, spec)


def _check_expand_kwargs_signature(
    value: OperatorExpandKwargsArgument,
    op: AbstractOperator,
    parameters: Mapping[str, Parameter],
    partial_kwargs: Mapping[str, Any],
    *,
    strict: bool,
) -> None:
    if isinstance(value, XComArg):
        return
    required = [name for name, param in parameters.items() if param.default is Parameter.empty]
    for mapping in value:
        if isinstance(mapping, XComArg):
            continue
        check_expand_kwargs_dict(
            _label(op),
            mapping,
            parameters=parameters,
            required=required,
            partial=partial_kwargs,
            strict=strict,
        )


def _build_expand_kwargs_node(value: OperatorExpandKwargsArgument) -> ExpandValue:
    if isinstance(value, XComArg):
        return cast("Ref", _build_node(value))
    return [
        cast("Ref", _build_node(mapping))
        if isinstance(mapping, XComArg)
        else {name: _build_node(item) for name, item in mapping.items()}
        for mapping in value
    ]


def build_mapped_arg_bindings(op: DecoratedMappedOperator) -> list[NamedArgBindingEntry] | None:
    """
    Build the ordered ``param`` bindings of a mapped (``.expand()``/``.expand_kwargs()``) stub task.

    The caller owns the precondition: ``OperatorSerialization.serialize_mapped_operator`` calls
    this only for a decorated mapped operator flagged ``is_stub``, and nothing here re-checks it.

    Per-map-index values only resolve at run time, so unlike ``build_arg_bindings`` this captures
    what the sidecar cannot recover from the serialized Dag alone: the declaration order the wire
    contract promises, each parameter's default, and its value schema. Returns ``None`` for
    parameterless stubs (the legacy fan-out shape whose call args were always ignored keeps
    serializing).
    """
    partial_op_kwargs = op.partial_kwargs.get("op_kwargs") or {}
    expand_value = op._get_specified_expand_input().value

    op_signature = _get_stub_signature(op)
    if not op_signature.parameters:
        return None
    # The sidecar builds the unmapped stub to resolve its arguments, and the stub rejects a retry_policy.
    if op.retry_policy is not None:
        raise ValueError(
            f"{_label(op)}: @task.stub does not support `retry_policy`: stub tasks run on a Lang SDK "
            "runtime and never evaluate the policy. Use `retries` instead."
        )

    strict = True
    expand: ExpandValue
    if isinstance(expand_value, Mapping):
        call_kwargs = {**partial_op_kwargs, **expand_value}
        expand = {name: _build_node(value) for name, value in expand_value.items()}
    else:
        call_kwargs = partial_op_kwargs
        strict = op._disallow_kwargs_override
        _check_expand_kwargs_signature(
            expand_value, op, op_signature.parameters, partial_op_kwargs, strict=strict
        )
        expand = _build_expand_kwargs_node(expand_value)
    try:
        bound = op_signature.bind_partial(**call_kwargs)
    except TypeError as e:
        raise ValueError(f"{_label(op)} TaskFlow mapping does not bind to its signature: {e}")
    if isinstance(expand_value, Mapping):
        required = [
            name for name, param in op_signature.parameters.items() if param.default is Parameter.empty
        ]
        check_mapped_parameters(_label(op), required, bound.arguments)

    expanded = expand_value if isinstance(expand_value, Mapping) else {}
    defaults = {
        name: param.default
        for name, param in op_signature.parameters.items()
        if name not in partial_op_kwargs and name not in expanded and param.default is not Parameter.empty
    }
    _check_defaults(op, defaults)
    args = {name: _build_node(value) for name, value in {**partial_op_kwargs, **defaults}.items()}
    _check_stub_args(op, args, expand, strict=strict)

    spec: list[NamedArgBindingEntry] = [
        _build_param_binding(name, defaults) for name in op_signature.parameters
    ]
    return _add_value_schemas(op, op_signature, spec)

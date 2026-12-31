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
Construct the timetable of a Dag that a language SDK serialized, from the arguments that the SDK sends.

A language SDK writes an object of a Python class as ``{"__type": <import path>, "__kwargs": {...}}``, with the
arguments of its constructor. Airflow constructs the object from them, and :mod:`airflow.serialization.encoders`
then writes its stored form, as for a Python Dag.
"""

from __future__ import annotations

import datetime
import functools
import inspect
from collections.abc import Callable, Collection, Iterable
from typing import Annotated, Any

import attrs
import pendulum
from dateutil.relativedelta import relativedelta
from pendulum.tz.timezone import FixedTimezone, Timezone
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PlainValidator,
    PydanticSchemaGenerationError,
    TypeAdapter,
    ValidationError,
    WithJsonSchema,
    WrapValidator,
    create_model,
    model_validator,
)

from airflow._shared.module_loading import import_string
from airflow._shared.timezones.timezone import parse_timezone
from airflow.sdk import Asset, EventsTimetable, PartitionMapper, Window
from airflow.sdk.bases.timetable import BaseTimetable
from airflow.sdk.definitions.asset import BaseAsset
from airflow.sdk.definitions.partition_mappers.wait_policy import WaitPolicy
from airflow.sdk.definitions.timetables.assets import PartitionedAssetTimetable
from airflow.sdk.definitions.timetables.simple import NullTimetable
from airflow.serialization.decoders import (
    decode_asset_like,
    decode_partition_mapper,
    decode_timetable,
    decode_wait_policy,
    decode_window,
)
from airflow.serialization.definitions.assets import SerializedAssetBase
from airflow.serialization.encoders import (
    coerce_to_core_timetable,
    create_schedule_timetable,
    get_builtin_partition_mapper_classes,
    get_builtin_timetable_classes,
    get_builtin_wait_policy_classes,
    get_builtin_window_classes,
)
from airflow.serialization.enums import Encoding
from airflow.serialization.lang_sdk.helpers import describe_validation_error, is_stored_form
from airflow.timetables.base import Timetable as CoreTimetable


def _to_timedelta(seconds: float) -> datetime.timedelta:
    try:
        return datetime.timedelta(seconds=seconds)
    except OverflowError as e:
        raise ValueError("The duration is too long") from e


def _parse_datetime(text: str) -> datetime.datetime:
    # Pydantic reads a string of digits as a Unix timestamp, so "20250301" would be a day in 1970.
    parsed = datetime.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError("Input should have timezone info")
    return parsed


def _check_timezone(name: str) -> str:
    try:
        parse_timezone(name)
    except ValueError as e:
        raise ValueError(f"{name!r} is not a timezone") from e
    return name


def _takes_assets(cls: type) -> bool:
    """Whether *cls* is a timetable that schedules on assets, or waits for them."""
    return bool(getattr(cls, "asset_triggered", False) or getattr(cls, "asset_gated", False))


@attrs.frozen
class _Builtins:
    """
    The built-in classes of one kind that a language SDK can write as an envelope.

    Each is constructed as the class of ``airflow.sdk`` that a Python Dag uses. A timetable that takes assets is
    constructed as the class of core instead, since the assets of the Dag data are in the stored form, where a
    watcher has the trigger that the Python sidecar built.
    """

    kind: str
    classes: dict[str, type]
    """The classes by the import path that a serialized Dag stores."""
    decode: Callable[[dict[str, Any]], Any]
    """Decodes the stored form of an object of this kind."""

    def get_class(self, envelope: Any) -> type:
        """
        Return the built-in class that *envelope*, which is not in the stored form, names.

        :raises ValueError: when the envelope is not valid, or names no built-in class of this kind.
        """
        cls, _ = self._get_class_and_model(envelope)
        return cls

    def _get_class_and_model(self, envelope: Any) -> tuple[type, type[_ConstructorEnvelope]]:
        import_path = _ConstructorEnvelope.model_validate(envelope).import_path
        cls = self.classes.get(import_path)
        if cls is None or (model := _get_envelope_model(cls)) is None:
            raise ValueError(f"{import_path!r} is not a built-in {self.kind} that a language SDK can send")
        return cls, model

    def construct(self, envelope: Any) -> Any:
        """
        Construct the object that *envelope* describes, or decode it when it is in the stored form.

        :raises ValueError: when the envelope is not valid, or the constructor refuses its arguments.
        """
        if is_stored_form(envelope):
            try:
                return self.decode(envelope)
            except Exception as e:
                raise ValueError(f"{type(e).__name__}: {e}") from e
        cls, model = self._get_class_and_model(envelope)
        import_path = _ConstructorEnvelope.model_validate(envelope).import_path
        arguments = model.model_validate(envelope).arguments
        # Only what was sent, so that the constructor applies its own defaults.
        sent = {name: getattr(arguments, name) for name in arguments.model_fields_set}
        varargs = next(
            (p.name for p in inspect.signature(cls).parameters.values() if p.kind is p.VAR_POSITIONAL), ""
        )
        constructor = import_string(import_path) if _takes_assets(cls) else cls
        try:
            return constructor(*sent.pop(varargs, ()), **sent)
        except TypeError as e:
            raise ValueError(str(e)) from e


_TIMETABLES = _Builtins("timetable", get_builtin_timetable_classes(), decode_timetable)
_PARTITION_MAPPERS = _Builtins(
    "partition mapper", get_builtin_partition_mapper_classes(), decode_partition_mapper
)
_WINDOWS = _Builtins("window", get_builtin_window_classes(), decode_window)
_WAIT_POLICIES = _Builtins("wait policy", get_builtin_wait_policy_classes(), decode_wait_policy)


def _decode_asset_condition(condition: Any) -> SerializedAssetBase:
    if not isinstance(condition, dict):
        raise ValueError("Input should be an asset, an alias, a reference or a condition of them")
    try:
        return decode_asset_like(condition)
    except (AttributeError, KeyError, TypeError, ValueError) as e:
        raise ValueError(f"Input is not an asset condition: {e!r}") from e


def _construct_combined_timetable(envelope: Any) -> CoreTimetable:
    """Construct the timetable that another one combines with assets."""
    if not is_stored_form(envelope):
        cls = _TIMETABLES.get_class(envelope)
        if _takes_assets(cls):
            # Refused before its assets are read: only those of the outer timetable went to the Python sidecar.
            raise ValueError("A timetable that takes assets cannot be combined with assets")
    timetable = _TIMETABLES.construct(envelope)
    if isinstance(timetable, NullTimetable):
        raise ValueError("A timetable that never schedules cannot be combined with assets")
    return coerce_to_core_timetable(timetable)


_Seconds = Annotated[
    float, Field(allow_inf_nan=False, description="A duration in seconds"), AfterValidator(_to_timedelta)
]
_SentMapper = Annotated[
    PartitionMapper,
    PlainValidator(_PARTITION_MAPPERS.construct),
    WithJsonSchema({"type": "object", "description": "A partition mapper envelope"}),
]
_SentAssets = Annotated[
    SerializedAssetBase,
    PlainValidator(_decode_asset_condition),
    WithJsonSchema(
        {"type": "object", "description": "An asset, an alias, a reference or a condition of them"}
    ),
]

_SENT_AS: dict[Any, Any] = {
    str | Timezone | FixedTimezone: Annotated[
        str, Field(description="A timezone name"), AfterValidator(_check_timezone)
    ],
    datetime.timedelta | relativedelta: _Seconds,
    # A union would report an error for each of its members.
    bool | datetime.timedelta: Annotated[
        _Seconds,
        WrapValidator(lambda value, validate: value if isinstance(value, bool) else validate(value)),
        WithJsonSchema({"anyOf": [{"type": "boolean"}, TypeAdapter(_Seconds).json_schema()]}),
        Field(description="A boolean, or a duration in seconds"),
    ],
    int | datetime.timedelta | relativedelta | None: int,
    str | None: str,
    int | None: int,
    Iterable[pendulum.DateTime]: list[
        Annotated[str, Field(json_schema_extra={"format": "date-time"}), AfterValidator(_parse_datetime)]
    ],
    Iterable[str]: list[str],
    PartitionMapper: _SentMapper,
    PartitionMapper | None: _SentMapper,
    Window: Annotated[
        Window,
        PlainValidator(_WINDOWS.construct),
        WithJsonSchema({"type": "object", "description": "A window envelope"}),
    ],
    Window.Direction: Annotated[Window.Direction, Field(strict=False)],
    WaitPolicy: Annotated[
        WaitPolicy,
        PlainValidator(_WAIT_POLICIES.construct),
        WithJsonSchema({"type": "object", "description": "A wait policy envelope"}),
    ],
    BaseAsset: _SentAssets,
    Collection[Asset] | BaseAsset: _SentAssets,
    BaseTimetable: Annotated[
        CoreTimetable,
        PlainValidator(_construct_combined_timetable),
        WithJsonSchema({"type": "object", "description": "A timetable envelope"}),
    ],
    # JSON has no objects as keys, so the mapper of each asset is a pair.
    dict[BaseAsset, PartitionMapper]: Annotated[
        list[Annotated[tuple[_SentAssets, _SentMapper], Field(strict=False)]], AfterValidator(dict)
    ],
}
"""
What a language SDK sends for a constructor parameter, by the annotation of the parameter.

List an annotation here unless JSON can hold its values as they are, as for ``str``. No form allows null,
since a language SDK leaves out an argument it does not set. A null sent as an argument is read as left out.
"""

_ANNOTATION_NAMES: dict[str, Any] = {
    "Asset": Asset,
    "Collection": Collection,
    "DateTime": pendulum.DateTime,
    "FixedTimezone": FixedTimezone,
    "Iterable": Iterable,
    "PartitionMapper": PartitionMapper,
    "Timezone": Timezone,
    "WaitPolicy": WaitPolicy,
    "Window": Window,
    "datetime": datetime,
    "relativedelta": relativedelta,
}
"""The names in the annotations of the built-in constructors, most of which are imported for type checking only."""

_PARAMETERS_NOT_SENT: dict[type, frozenset[str]] = {EventsTimetable: frozenset({"presorted"})}
"""The constructor parameters that a language SDK must not send."""

PARAMETERS_RENAMED: dict[type, dict[str, str]] = {
    PartitionedAssetTimetable: {
        "default_partition_mapper": "default_mapper",
        "partition_mapper_config": "mappers",
    },
}
"""The constructor parameters that a language SDK sends under another name."""


class _ConstructorArguments(BaseModel):
    """The arguments a language SDK sends for a constructor, where a null is an argument that is left out."""

    model_config = ConfigDict(extra="forbid", strict=True)

    @model_validator(mode="before")
    @classmethod
    def _leave_out_nulls(cls, data: Any) -> Any:
        if isinstance(data, dict):
            return {key: value for key, value in data.items() if value is not None}
        return {} if data is None else data


class _ConstructorEnvelope(BaseModel):
    """``{"__type": <import path>, "__kwargs": {...}}``, how a language SDK writes an object of a Python class."""

    model_config = ConfigDict(extra="forbid", strict=True)

    import_path: str = Field(validation_alias=Encoding.TYPE.value)
    arguments: Any = Field(validation_alias=Encoding.KWARGS.value, default=None)


@functools.cache
def _get_envelope_model(cls: type) -> type[_ConstructorEnvelope] | None:
    """
    Return the model of the envelope that constructs *cls*, with the arguments that its constructor takes.

    The constructor is the only definition of them. A new parameter of a plain JSON type, such as ``str`` or
    ``list[str]``, needs no change here. Any other type may need an entry in ``_SENT_AS`` even though its model
    builds, because the model can still refuse the JSON value, as for ``timedelta | None`` or an enum.
    Positional varargs are sent as a list under the name of the ``*args`` parameter, which also holds the
    positional-only parameters before it. Return None when no model can be built, so a language SDK cannot
    send *cls*.
    """
    try:
        signature = inspect.signature(cls, locals=_ANNOTATION_NAMES, eval_str=True)
    except NameError:
        return None
    fields: dict[str, Any] = {}
    positional_only = 0
    for param in signature.parameters.values():
        if param.name in _PARAMETERS_NOT_SENT.get(cls, ()):
            continue
        if param.kind is param.VAR_KEYWORD:
            return None
        sent_as = _SENT_AS.get(param.annotation, param.annotation)
        sent_name = PARAMETERS_RENAMED.get(cls, {}).get(param.name)
        if param.kind is param.POSITIONAL_ONLY:
            positional_only += 1
        elif param.kind is param.VAR_POSITIONAL:
            fields[param.name] = (list[sent_as], Field(min_length=max(positional_only, 1)))  # type: ignore[valid-type]
        else:
            default = ... if param.default is param.empty else None
            fields[param.name] = (sent_as, Field(default, validation_alias=sent_name))
    try:
        arguments = create_model(f"{cls.__name__}Arguments", __base__=_ConstructorArguments, **fields)
    except PydanticSchemaGenerationError:
        return None
    return create_model(
        f"{cls.__name__}Envelope",
        __base__=_ConstructorEnvelope,
        arguments=(
            arguments,
            Field(validation_alias=Encoding.KWARGS.value, default=None, validate_default=True),
        ),
    )


def get_arguments_schemas() -> dict[str, dict[str, Any]]:
    """
    Return the JSON Schema of the ``__kwargs`` of each built-in class that a language SDK can send.

    The classes are the built-in timetables, partition mappers, windows and wait policies, keyed by import path
    and sorted by it.

    :meta private:
    """
    classes = {
        **_TIMETABLES.classes,
        **_PARTITION_MAPPERS.classes,
        **_WINDOWS.classes,
        **_WAIT_POLICIES.classes,
    }
    schemas = {}
    for import_path, cls in sorted(classes.items()):
        if (model := _get_envelope_model(cls)) is None:
            continue
        arguments = model.model_fields["arguments"].annotation
        schemas[import_path] = _strip_schema(arguments.model_json_schema())  # type: ignore[union-attr]
    return schemas


def _strip_schema(schema: Any) -> Any:
    """Drop what Pydantic adds: titles on models and fields, and null defaults on optional arguments."""
    if isinstance(schema, list):
        return [_strip_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    stripped: dict[str, Any] = {}
    for key, value in schema.items():
        if key == "properties":
            stripped[key] = {name: _strip_schema(sub) for name, sub in value.items()}
        elif key not in ("title", "default"):
            stripped[key] = _strip_schema(value)
    return stripped


def build_timetable(dag: dict[str, Any]) -> BaseTimetable | CoreTimetable:
    """
    Build the timetable of a Dag that a language SDK serialized, as a Python Dag gets it from ``schedule``.

    The ``timetable`` of *dag*, the ``dag`` object of the serialized data, is one of:

    - a cron expression or a preset such as ``@daily``, which runs in the timezone of the Dag;
    - null, for no schedule;
    - ``{"__type": <import path>, "__kwargs": {...}}``, a built-in timetable with the arguments of its constructor
      in ``airflow.sdk``. A duration is a number of seconds, and a datetime an ISO 8601 string with an offset. Its
      assets, and what a plugin registers, are in the stored form.

    :raises ValueError: when it is none of these, or the constructor refuses its arguments.

    :meta private:
    """
    schedule = dag["timetable"]
    if schedule is None or isinstance(schedule, str):
        return create_schedule_timetable(schedule, _get_dag_timezone(dag))
    try:
        return _TIMETABLES.construct(schedule)
    except ValidationError as e:
        raise ValueError(describe_validation_error(e, "timetable", "/timetable")) from e
    except ValueError as e:
        raise ValueError(f"Invalid timetable at /timetable: {e}") from e


def _get_dag_timezone(dag: dict[str, Any]) -> Timezone | FixedTimezone:
    from airflow import settings

    if (timezone := dag.get("timezone")) is None:
        return settings.TIMEZONE
    try:
        if isinstance(timezone, bool) or not isinstance(timezone, (str, int)):
            raise ValueError
        return parse_timezone(timezone)
    except ValueError:
        raise ValueError(f"Invalid timezone of the Dag: {timezone!r}") from None

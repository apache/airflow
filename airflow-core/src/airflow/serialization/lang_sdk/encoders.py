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
from collections.abc import Iterable
from typing import TYPE_CHECKING, Annotated, Any

import pendulum
from dateutil.relativedelta import relativedelta
from pendulum.tz.timezone import FixedTimezone, Timezone
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PydanticSchemaGenerationError,
    TypeAdapter,
    ValidationError,
    WithJsonSchema,
    WrapValidator,
    create_model,
    model_validator,
)

from airflow._shared.timezones.timezone import parse_timezone
from airflow.sdk import EventsTimetable
from airflow.serialization.encoders import create_schedule_timetable, get_builtin_timetable_classes
from airflow.serialization.enums import Encoding
from airflow.serialization.lang_sdk.helpers import describe_validation_error

if TYPE_CHECKING:
    from airflow.sdk.bases.timetable import BaseTimetable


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


_Seconds = Annotated[
    float, Field(allow_inf_nan=False, description="A duration in seconds"), AfterValidator(_to_timedelta)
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
    Iterable[pendulum.DateTime]: list[
        Annotated[str, Field(json_schema_extra={"format": "date-time"}), AfterValidator(_parse_datetime)]
    ],
}
"""
What a language SDK sends for a constructor parameter, by the annotation of the parameter.

An annotation that is not listed, such as ``str``, is one that JSON can hold as it is. No form allows null, since
a language SDK leaves out an argument it does not set.
"""

_ANNOTATION_NAMES: dict[str, Any] = {
    "DateTime": pendulum.DateTime,
    "FixedTimezone": FixedTimezone,
    "Iterable": Iterable,
    "Timezone": Timezone,
    "datetime": datetime,
    "relativedelta": relativedelta,
}
"""The names in the annotations of the built-in constructors, most of which are imported for type checking only."""

_PARAMETERS_NOT_SENT: dict[type, frozenset[str]] = {EventsTimetable: frozenset({"presorted"})}
"""The constructor parameters that a language SDK must not send."""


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
    Positional varargs are sent as a list under the name of the ``*args`` parameter. Return None when no model
    can be built, such as for a class that takes assets, so a language SDK cannot send *cls*.
    """
    try:
        signature = inspect.signature(cls, locals=_ANNOTATION_NAMES, eval_str=True)
    except NameError:
        # The annotation uses a name that is not in _ANNOTATION_NAMES.
        return None
    fields: dict[str, Any] = {}
    for param in signature.parameters.values():
        if param.name in _PARAMETERS_NOT_SENT.get(cls, ()):
            continue
        if param.kind is param.VAR_KEYWORD:
            return None
        sent_as = _SENT_AS.get(param.annotation, param.annotation)
        if param.kind is param.VAR_POSITIONAL:
            fields[param.name] = (list[sent_as], Field(min_length=1))  # type: ignore[valid-type]
        else:
            fields[param.name] = (sent_as, ... if param.default is param.empty else None)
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


def _construct_timetable(envelope: Any) -> BaseTimetable:
    """
    Construct the built-in timetable that *envelope* describes.

    :raises ValueError: when the envelope is not valid, or the constructor refuses its arguments.
    """
    import_path = _ConstructorEnvelope.model_validate(envelope).import_path
    cls = get_builtin_timetable_classes().get(import_path)
    if cls is None or (model := _get_envelope_model(cls)) is None:
        raise ValueError(f"{import_path!r} is not a built-in timetable that a language SDK can send")
    arguments = model.model_validate(envelope).arguments
    # Only what was sent, so that the constructor applies its own defaults.
    sent = {name: getattr(arguments, name) for name in arguments.model_fields_set}
    varargs = next(
        (p.name for p in inspect.signature(cls).parameters.values() if p.kind is p.VAR_POSITIONAL), ""
    )
    return cls(*sent.pop(varargs, ()), **sent)


def get_timetable_arguments_schemas() -> dict[str, dict[str, Any]]:
    """
    Return the JSON Schema of the ``__kwargs`` a language SDK can send, for each built-in timetable it can send.

    The schemas are keyed by import path, in order.

    :meta private:
    """
    schemas = {}
    for import_path, cls in sorted(get_builtin_timetable_classes().items()):
        if (model := _get_envelope_model(cls)) is None:
            continue
        arguments = model.model_fields["arguments"].annotation
        schemas[import_path] = _strip_schema(arguments.model_json_schema())  # type: ignore[union-attr]
    return schemas


def _strip_schema(schema: Any) -> Any:
    # Drop what Pydantic adds: a title on every model and field, and a null default on every optional argument.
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


def build_timetable(dag: dict[str, Any]) -> BaseTimetable:
    """
    Build the timetable of a Dag that a language SDK serialized, as a Python Dag gets it from ``schedule``.

    The ``timetable`` of *dag*, the ``dag`` object of the serialized data, is one of:

    - a cron expression or a preset such as ``@daily``, which runs in the timezone of the Dag;
    - null, for no schedule;
    - ``{"__type": <import path>, "__kwargs": {...}}``, a built-in timetable with the arguments of its constructor
      in ``airflow.sdk``. A duration is a number of seconds, and a datetime an ISO 8601 string with an offset.

    :raises ValueError: when it is none of these, or the constructor refuses its arguments.

    :meta private:
    """
    schedule = dag["timetable"]
    if schedule is None or isinstance(schedule, str):
        return create_schedule_timetable(schedule, _get_dag_timezone(dag))
    try:
        return _construct_timetable(schedule)
    except ValidationError as e:
        raise ValueError(describe_validation_error(e, "timetable", "/timetable")) from e
    except (TypeError, ValueError) as e:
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

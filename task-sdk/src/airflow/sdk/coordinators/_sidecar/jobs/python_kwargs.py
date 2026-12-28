#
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
Decode the constructor arguments of a Python reference that a language SDK wrote in a Dag.

A language SDK has no Python objects, so it sends only the values that have a Python counterpart:

- a string, number, boolean or null as the same JSON value, and a list element by element;
- a map as ``{"__type": "dict", "__var": {...}}``, a datetime as ``{"__type": "datetime", "__var": <epoch
  seconds>}`` and a duration as ``{"__type": "timedelta", "__var": <seconds>}``, the tags
  ``BaseSerialization`` writes, at any depth;
- an asset with its watchers, a reference, an alias or an ``all``/``any`` condition in the stored form of
  ``encode_asset_like``, with or without the ``__var`` wrapper.

Any other value is an error, so a reference never builds an object that a Dag author could not write in Python.
"""

from __future__ import annotations

import datetime
import re
import warnings
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    FiniteFloat,
    PlainValidator,
    TypeAdapter,
    ValidationError,
)

from airflow.sdk._shared.module_loading import import_string
from airflow.sdk._shared.serialization import OLD_DATA, OLD_DICT, OLD_TYPE
from airflow.sdk.coordinators._sidecar.jobs.parse import TriggerReference  # noqa: TC001
from airflow.sdk.definitions.asset import (
    Asset,
    AssetAccessControl,
    AssetAlias,
    AssetAll,
    AssetAny,
    AssetWatcher,
)
from airflow.sdk.timezone import from_timestamp

if TYPE_CHECKING:
    from airflow.triggers.base import BaseEventTrigger  # noqa: SDK002


def decode_python_kwargs(kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """
    Decode the constructor arguments of a Python reference into the objects Python would pass.

    :raises ValueError: naming each value that is not one an SDK may send, and where it sits in *kwargs*.
    """
    try:
        return _ARGUMENTS.validate_python(kwargs)
    except ValidationError as e:
        raise ValueError(
            "\n".join(
                f"{'/'.join(map(str, item['loc']))}: {item['msg'].removeprefix('Value error, ')}"
                for item in e.errors(include_url=False, include_input=False)
            )
        ) from e


def construct_event_trigger(reference: TriggerReference) -> BaseEventTrigger:
    """
    Construct the trigger of an asset watcher.

    The class must be a ``BaseEventTrigger``, which is checked before it is constructed. The constructor may
    not warn that an argument the Dag author passed is deprecated. The queue of the trigger is the one of the
    reference, or its own when the reference has none, and the two may not differ.
    """
    # The parse sidecar runs in the Dag processor, which has airflow-core installed.
    from airflow.triggers.base import BaseEventTrigger  # noqa: SDK002

    trigger_class = import_string(reference.classpath)
    if not (isinstance(trigger_class, type) and issubclass(trigger_class, BaseEventTrigger)):
        raise TypeError(f"{reference.classpath} is not a BaseEventTrigger, which an asset watcher needs")
    kwargs = decode_python_kwargs(reference.kwargs or {})
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        trigger = trigger_class(**kwargs)
    if deprecation := _find_deprecated_argument(caught, kwargs):
        raise ValueError(deprecation)
    if reference.queue is not None:
        if trigger.queue not in (None, reference.queue):
            raise ValueError(
                f"The reference has the queue {reference.queue!r} but its trigger has {trigger.queue!r}"
            )
        trigger.queue = reference.queue
    return trigger


def _find_deprecated_argument(caught: list[warnings.WarningMessage], kwargs: dict[str, Any]) -> str | None:
    """Return the text of a warning that says an argument the author passed is deprecated."""
    for item in caught:
        text = str(item.message)
        if (
            issubclass(item.category, (DeprecationWarning, UserWarning))
            and "deprecated" in text.lower()
            and any(re.search(rf"\b{re.escape(name)}\b", text) for name in kwargs)
        ):
            return text
    return None


def _decode_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int)):
        return value
    if isinstance(value, float):
        return _NUMBER.validate_python(value)
    if isinstance(value, list):
        return _LIST.validate_python(value)
    if not isinstance(value, dict):
        raise ValueError(f"A value of type {type(value).__name__} is not supported")
    tag = value.get(OLD_TYPE)
    if not isinstance(tag, str):
        raise ValueError(f"A map must be wrapped as {{'{OLD_TYPE}': '{OLD_DICT}', '{OLD_DATA}': {{...}}}}")
    if (asset_like := _ASSET_LIKES.get(tag)) is not None:
        flat = {key: item for key, item in value.items() if key != OLD_TYPE}
        return asset_like.validate_python(value.get(OLD_DATA, flat))
    if (wrapped := _WRAPPED_VALUES.get(tag)) is not None:
        return wrapped.validate_python(value.get(OLD_DATA))
    raise ValueError(f"The value type {tag!r} is not supported")


def _construct(build: Callable[..., Any], *, positional: bool = False) -> AfterValidator:
    """
    Return a validator that calls *build*, a constructor of Python, with the fields that an SDK sent.

    The constructor checks the fields, and what it refuses is an error of the value that holds them.
    """

    def construct(sent: Any) -> Any:
        try:
            if positional:
                return build(sent)
            return build(**{name: value for name, value in dict(sent).items() if value is not None})
        except ValueError:
            raise
        except Exception as e:
            raise ValueError(f"{type(e).__name__}: {e}") from e

    return AfterValidator(construct)


PythonValue = Annotated[Any, PlainValidator(_decode_value)]
"""A value that an SDK sent, which validates to the object Python would pass."""


class _WatcherFields(BaseModel):
    name: str
    trigger: Annotated[TriggerReference, _construct(construct_event_trigger, positional=True)]


class _AssetFields(BaseModel):
    """The fields of an asset that hold more than JSON, beside the others for ``Asset`` to check."""

    model_config = ConfigDict(extra="allow")

    watchers: list[Annotated[_WatcherFields, _construct(AssetWatcher)]] | None = None
    access_control: Annotated[dict[str, Any], _construct(AssetAccessControl)] | None = None


class _ConditionFields(BaseModel):
    objects: list[PythonValue]


_ARGUMENTS = TypeAdapter(dict[str, PythonValue])
_LIST = TypeAdapter(list[PythonValue])
_NUMBER = TypeAdapter(FiniteFloat, config=ConfigDict(strict=True))
_WRAPPED_VALUES: dict[str, TypeAdapter[Any]] = {
    OLD_DICT: _ARGUMENTS,
    "datetime": TypeAdapter(
        Annotated[FiniteFloat, _construct(from_timestamp, positional=True)], config=ConfigDict(strict=True)
    ),
    "timedelta": TypeAdapter(
        Annotated[
            FiniteFloat, _construct(lambda seconds: datetime.timedelta(seconds=seconds), positional=True)
        ],
        config=ConfigDict(strict=True),
    ),
}
_ASSET_LIKES: dict[str, TypeAdapter[Any]] = {
    "asset": TypeAdapter(Annotated[_AssetFields, _construct(Asset)]),
    "asset_alias": TypeAdapter(Annotated[dict[str, Any], _construct(AssetAlias)]),
    "asset_ref": TypeAdapter(Annotated[dict[str, Any], _construct(Asset.ref)]),
    "asset_all": TypeAdapter(Annotated[_ConditionFields, _construct(lambda objects: AssetAll(*objects))]),
    "asset_any": TypeAdapter(Annotated[_ConditionFields, _construct(lambda objects: AssetAny(*objects))]),
}

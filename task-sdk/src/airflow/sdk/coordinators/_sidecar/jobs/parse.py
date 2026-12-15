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
The parse job of the Python sidecar that the Dag processor runs while it parses a Dag file of a language SDK.

A language SDK writes values that only Python can resolve, such as an asset whose URI a provider's handler
normalizes. The Dag processor collects these requests from every Dag of a file, and sends them in one
``ResolvePythonValues`` call. The sidecar answers each request on its own, so a failing request does not fail
the others. The reply lists one result per request, in the order of the requests.

A request names where its value sits in the Dag with ``location``, a JSON pointer that the Dag processor uses
to put the answer back. The sidecar does not read it.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Literal

from pydantic import AfterValidator, AliasChoices, BaseModel, ConfigDict, Field, JsonValue

from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError

# The parse sidecar runs in the Dag processor, which has airflow-core installed.
from airflow.serialization.enums import Encoding  # noqa: SDK002

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext


def _to_json(value: dict[str, Any]) -> dict[str, Any]:
    """Return *value* as the database stores it, or raise for what the JSON of a Python Dag cannot hold."""
    return json.loads(json.dumps(value))


StoredForm = Annotated[dict[str, Any], AfterValidator(_to_json)]
"""A value as a Python Dag stores it. One that is not JSON fails its own request, not the reply for the file."""


class AccessControl(BaseModel):
    """The arguments of an ``AssetAccessControl``, where None is one that is left out."""

    model_config = ConfigDict(extra="forbid", strict=True)

    producer_teams: list[str] | None = None
    consumer_teams: list[str] | None = None
    allow_global: bool | None = None


class NormalizeAsset(BaseModel):
    """Construct the ``Asset`` with these arguments, where None is one that is left out."""

    model_config = ConfigDict(extra="forbid")

    subject: ClassVar[str] = "asset"

    name: str | None = None
    uri: str | None = Field(default=None, repr=False)
    group: str | None = None
    extra: dict[str, JsonValue] | None = Field(default=None, repr=False)
    description: str | None = None
    access_control: AccessControl | None = None
    location: str
    type: Literal["NormalizeAsset"] = "NormalizeAsset"


class _ConstructorRequest(BaseModel):
    """The class at ``import_path`` to construct with ``kwargs``, in the envelope that a language SDK writes."""

    model_config = ConfigDict(extra="forbid")

    import_path: str = Field(validation_alias=AliasChoices(Encoding.TYPE.value, "import_path"))
    kwargs: dict[str, JsonValue] | None = Field(
        default=None, repr=False, validation_alias=AliasChoices(Encoding.KWARGS.value, "kwargs")
    )
    location: str


class BuildTimetableRef(_ConstructorRequest):
    """Construct a timetable class."""

    subject: ClassVar[str] = "timetable"

    type: Literal["BuildTimetableRef"] = "BuildTimetableRef"


class BuildPartitionMapperRef(_ConstructorRequest):
    """Construct a partition mapper class."""

    subject: ClassVar[str] = "partition mapper"

    type: Literal["BuildPartitionMapperRef"] = "BuildPartitionMapperRef"


class TriggerReference(BaseModel):
    """The trigger that ``classpath`` constructs with ``kwargs``, for the triggerer ``queue``."""

    model_config = ConfigDict(extra="forbid")

    classpath: str
    kwargs: dict[str, JsonValue] | None = Field(default=None, repr=False)
    queue: str | None = None


class BuildWatcherTrigger(BaseModel):
    """Construct the trigger of the asset watcher ``name``."""

    model_config = ConfigDict(extra="forbid")

    subject: ClassVar[str] = "asset watcher"

    name: str = Field(min_length=1)
    trigger: TriggerReference
    location: str
    type: Literal["BuildWatcherTrigger"] = "BuildWatcherTrigger"


SidecarRequest = NormalizeAsset | BuildTimetableRef | BuildPartitionMapperRef | BuildWatcherTrigger
"""What the sidecar resolves. ``subject`` is what the request is about, for the error of one that fails."""


class NormalizedAsset(BaseModel):
    """The answer to ``NormalizeAsset``: the stored form of the asset."""

    asset: StoredForm = Field(repr=False)
    type: Literal["NormalizedAsset"] = "NormalizedAsset"


class BuiltTimetable(BaseModel):
    """The answer to ``BuildTimetableRef``: the stored form of the timetable."""

    envelope: StoredForm = Field(repr=False)
    type: Literal["BuiltTimetable"] = "BuiltTimetable"


class BuiltPartitionMapper(BaseModel):
    """The answer to ``BuildPartitionMapperRef``: the stored form of the partition mapper."""

    envelope: StoredForm = Field(repr=False)
    type: Literal["BuiltPartitionMapper"] = "BuiltPartitionMapper"


class BuiltWatcherTrigger(BaseModel):
    """The answer to ``BuildWatcherTrigger``: the stored form of the trigger."""

    trigger: StoredForm = Field(repr=False)
    type: Literal["BuiltWatcherTrigger"] = "BuiltWatcherTrigger"


class RequestError(BaseModel):
    """The answer to a request that failed, which fails only the Dag that asked for it."""

    error: str
    type: Literal["RequestError"] = "RequestError"


SidecarReply = NormalizedAsset | BuiltTimetable | BuiltPartitionMapper | BuiltWatcherTrigger
"""What the sidecar answers a request with, when the request succeeds."""


class ResolvedPythonValues(BaseModel):
    """The reply to a ``ResolvePythonValues`` call."""

    results: list[Annotated[SidecarReply | RequestError, Field(discriminator="type")]] = Field(repr=False)
    """One result per request, in the order of the requests."""


class ParseSidecarError(SidecarCallError):
    """A parse call failed in the Python sidecar, or was never answered."""


class ResolvePythonValues(SidecarCall[ResolvedPythonValues]):
    """Answer every request of one Dag file, within ``timeout`` seconds when it is set."""

    requests: list[Annotated[SidecarRequest, Field(discriminator="type")]] = Field(repr=False)
    timeout: float | None = None
    type: Literal["ResolvePythonValues"] = "ResolvePythonValues"
    error_type = ParseSidecarError

    def get_timeout(self) -> float | None:
        return self.timeout


def _normalize_asset(request: NormalizeAsset) -> NormalizedAsset:
    from airflow.sdk.definitions.asset import Asset, AssetAccessControl

    # The parse sidecar runs in the Dag processor, which has airflow-core installed.
    from airflow.serialization.encoders import encode_asset_like  # noqa: SDK002

    arguments = request.model_dump(exclude={"location", "type"}, exclude_none=True)
    if "access_control" in arguments:
        arguments["access_control"] = AssetAccessControl(**arguments["access_control"])
    return NormalizedAsset(asset=encode_asset_like(Asset(**arguments)))


def _build_watcher_trigger(request: BuildWatcherTrigger) -> BuiltWatcherTrigger:
    """Construct the trigger of an asset watcher and return the form a Python Dag stores for it."""
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import construct_event_trigger

    # The parse sidecar runs in the Dag processor, which has airflow-core installed.
    from airflow.serialization.encoders import encode_trigger  # noqa: SDK002

    return BuiltWatcherTrigger(trigger=encode_trigger(construct_event_trigger(request.trigger)))


def _build_timetable(request: BuildTimetableRef) -> BuiltTimetable:
    """
    Construct a timetable class and return the form a Python Dag stores for it.

    The class is one of core or one that a plugin registers, and any other path is refused before it is
    imported. It must be a timetable, which is checked before it is constructed.
    """
    # The parse sidecar runs in the Dag processor, which has airflow-core installed.
    from airflow.sdk._shared.module_loading import import_string
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.serialization.encoders import encode_timetable  # noqa: SDK002
    from airflow.serialization.helpers import (  # noqa: SDK002
        find_registered_custom_timetable,
        is_core_timetable_import_path,
    )
    from airflow.timetables.base import Timetable  # noqa: SDK002

    if is_core_timetable_import_path(request.import_path):
        timetable_class = import_string(request.import_path)
    else:
        timetable_class = find_registered_custom_timetable(request.import_path)
    # Timetable is a protocol with attributes, which issubclass does not take, and a plugin subclasses it.
    if not (isinstance(timetable_class, type) and Timetable in timetable_class.__mro__):
        raise TypeError(f"{request.import_path} is not a Timetable")
    timetable = timetable_class(**decode_python_kwargs(request.kwargs or {}))
    return BuiltTimetable(envelope=encode_timetable(timetable))


def _build_partition_mapper(request: BuildPartitionMapperRef) -> BuiltPartitionMapper:
    """
    Construct a partition mapper class and return the form a Python Dag stores for it.

    The class is one of core or one that a plugin registers, and any other path is refused before it is
    imported. It must be a partition mapper, which is checked before it is constructed.
    """
    # The parse sidecar runs in the Dag processor, which has airflow-core installed.
    from airflow.partition_mappers.base import PartitionMapper  # noqa: SDK002
    from airflow.sdk._shared.module_loading import import_string
    from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
    from airflow.serialization.encoders import encode_partition_mapper  # noqa: SDK002
    from airflow.serialization.helpers import (  # noqa: SDK002
        find_registered_custom_partition_mapper,
        is_core_partition_mapper_import_path,
    )

    if is_core_partition_mapper_import_path(request.import_path):
        mapper_class = import_string(request.import_path)
    else:
        mapper_class = find_registered_custom_partition_mapper(request.import_path)
    if not (isinstance(mapper_class, type) and issubclass(mapper_class, PartitionMapper)):
        raise TypeError(f"{request.import_path} is not a PartitionMapper")
    mapper = mapper_class(**decode_python_kwargs(request.kwargs or {}))
    return BuiltPartitionMapper(envelope=encode_partition_mapper(mapper))


_REQUEST_HANDLERS: dict[type[Any], Callable[[Any], SidecarReply]] = {
    NormalizeAsset: _normalize_asset,
    BuildTimetableRef: _build_timetable,
    BuildPartitionMapperRef: _build_partition_mapper,
    BuildWatcherTrigger: _build_watcher_trigger,
}
"""The function that answers each request type."""

router = SidecarRouter()
"""Answers the requests of a Dag file."""


@router.handles(ResolvePythonValues)
def resolve(call: ResolvePythonValues, ctx: SidecarContext) -> ResolvedPythonValues:
    return ResolvedPythonValues(results=[_resolve_one(request) for request in call.requests])


def _resolve_one(request: SidecarRequest) -> SidecarReply | RequestError:
    try:
        return _REQUEST_HANDLERS[type(request)](request)
    except Exception as e:
        return RequestError(error=f"{type(e).__name__}: {e}")

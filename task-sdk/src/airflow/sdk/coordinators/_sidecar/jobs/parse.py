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

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, JsonValue

from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError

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


SidecarRequest = NormalizeAsset
"""What the sidecar resolves. ``subject`` is what the request is about, for the error of one that fails."""


class NormalizedAsset(BaseModel):
    """The answer to ``NormalizeAsset``: the stored form of the asset."""

    asset: StoredForm = Field(repr=False)
    type: Literal["NormalizedAsset"] = "NormalizedAsset"


class RequestError(BaseModel):
    """The answer to a request that failed, which fails only the Dag that asked for it."""

    error: str
    type: Literal["RequestError"] = "RequestError"


SidecarReply = NormalizedAsset
"""What the sidecar answers a request with, when the request succeeds."""


class ResolvedPythonValues(BaseModel):
    """The reply to a ``ResolvePythonValues`` call."""

    results: list[Annotated[SidecarReply | RequestError, Field(discriminator="type")]] = Field(repr=False)
    """One result per request, in the order of the requests."""


class ParseSidecarError(SidecarCallError):
    """A parse call failed in the Python sidecar, or was never answered."""


class ResolvePythonValues(SidecarCall[ResolvedPythonValues]):
    """Answer every request of one Dag file, within ``timeout`` seconds when it is set."""

    requests: list[SidecarRequest] = Field(repr=False)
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


_REQUEST_HANDLERS: dict[type[Any], Callable[[Any], SidecarReply]] = {
    NormalizeAsset: _normalize_asset,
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

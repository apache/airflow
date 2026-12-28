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
The asset job of the Python sidecar, for the tasks of a language SDK runtime.

A runtime cannot run the URI handlers of providers, so it sends the asset URIs it builds at run time, such as
the destination of an alias. The sidecar gives each URI the form that a Python ``Asset`` stores, with the same
checks, so one asset has one key in every language.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, Field

from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext


class AssetUriError(SidecarCallError):
    """An asset URI is not valid, or the call to normalize it failed in the Python sidecar."""


class NormalizedUris(BaseModel):
    """The reply to a ``NormalizeAssetUriCall``: the normalized form of each URI."""

    uris: dict[str, str] = Field(repr=False)
    """The normalized URI, by the URI as it was sent."""


class NormalizeAssetUriCall(SidecarCall[NormalizedUris]):
    """Normalize ``uris`` as ``Asset`` does. A URI that is not valid fails the call."""

    uris: list[str] = Field(repr=False)
    type: Literal["NormalizeAssetUriCall"] = "NormalizeAssetUriCall"
    error_type = AssetUriError

    def get_timeout(self) -> float | None:
        # A Python task constructs its assets while its Dag file is imported, so the same limit applies.
        timeout = conf.getfloat("core", "dagbag_import_timeout", fallback=30.0)
        return timeout if timeout > 0 else None


router = SidecarRouter()
"""Normalizes the asset URIs that a runtime builds."""


@router.handles(NormalizeAssetUriCall)
def normalize(call: NormalizeAssetUriCall, ctx: SidecarContext) -> NormalizedUris:
    normalized: dict[str, str] = {}
    for position, uri in enumerate(call.uris):
        if uri in normalized:
            continue
        try:
            normalized[uri] = _normalize_uri(uri)
        except Exception as e:
            raise AssetUriError(f"Invalid asset URI at position {position}: {type(e).__name__}: {e}") from e
    return NormalizedUris(uris=normalized)


def _normalize_uri(uri: str) -> str:
    """Return ``uri`` as the ``uri`` of a Python ``Asset`` stores it, or raise as ``Asset`` does."""
    from airflow.sdk.definitions.asset import Asset

    return Asset(name="uri", uri=uri).uri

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
The asset state store backend job of the Python sidecar, for the tasks of a language SDK runtime.

A Python task runs ``[workers] state_store_backend`` in its own process, around its asset state calls. A
runtime cannot load a Python backend, so the supervisor has the task's sidecar run the methods of
``BaseStoreBackend`` that ``AssetStateStoreAccessor`` calls. Each call is one method, with its arguments. The
supervisor makes the Execution API call itself, and orders the methods around it as the accessor does.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Literal

from pydantic import BaseModel, Field, JsonValue

from airflow.sdk._shared.state import AssetScope  # noqa: TC001
from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError
from airflow.sdk.execution_time.comms import OKResponse
from airflow.sdk.execution_time.context import _get_worker_state_store_backend

if TYPE_CHECKING:
    from airflow.sdk._shared.state import BaseStoreBackend
    from airflow.sdk.coordinators._sidecar.context import SidecarContext


class AssetStateStoreBackendError(SidecarCallError):
    """An asset state store backend call failed in the Python sidecar, or was never answered."""


class AssetStateStoreRef(BaseModel):
    """The reference that the backend returned for a value, or None to keep the value inline."""

    ref: str | None = Field(repr=False)


class AssetStateStoreValue(BaseModel):
    """The value that the backend returned for a reference."""

    value: JsonValue = Field(repr=False)


class _BackendCall:
    error_type: ClassVar[type[SidecarCallError]] = AssetStateStoreBackendError


class SerializeAssetStateStoreToRef(_BackendCall, SidecarCall[AssetStateStoreRef]):
    """Call ``serialize_asset_state_store_to_ref`` of the backend."""

    value: JsonValue = Field(repr=False)
    key: str
    scope: AssetScope
    type: Literal["SerializeAssetStateStoreToRef"] = "SerializeAssetStateStoreToRef"


class DeserializeAssetStateStoreFromRef(_BackendCall, SidecarCall[AssetStateStoreValue]):
    """Call ``deserialize_asset_state_store_from_ref`` of the backend."""

    stored: str = Field(repr=False)
    type: Literal["DeserializeAssetStateStoreFromRef"] = "DeserializeAssetStateStoreFromRef"


class DeleteAssetStateStore(_BackendCall, SidecarCall[OKResponse]):
    """Call ``delete`` of the backend."""

    scope: AssetScope
    key: str
    type: Literal["DeleteAssetStateStore"] = "DeleteAssetStateStore"


class ClearAssetStateStore(_BackendCall, SidecarCall[OKResponse]):
    """Call ``clear`` of the backend."""

    scope: AssetScope
    type: Literal["ClearAssetStateStore"] = "ClearAssetStateStore"


def uses_state_store_backend() -> bool:
    """Whether asset state goes through ``[workers] state_store_backend``, which only the sidecar runs."""
    return bool(conf.get("workers", "state_store_backend", fallback=""))


router = SidecarRouter()
"""Runs the worker state store backend for the asset state of a task, one handler per method."""


@router.handles(SerializeAssetStateStoreToRef)
def serialize_to_ref(call: SerializeAssetStateStoreToRef, ctx: SidecarContext) -> AssetStateStoreRef:
    return AssetStateStoreRef(
        ref=_get_backend().serialize_asset_state_store_to_ref(
            value=call.value, key=call.key, scope=call.scope
        )
    )


@router.handles(DeserializeAssetStateStoreFromRef)
def deserialize_from_ref(
    call: DeserializeAssetStateStoreFromRef, ctx: SidecarContext
) -> AssetStateStoreValue:
    return AssetStateStoreValue(value=_get_backend().deserialize_asset_state_store_from_ref(call.stored))


@router.handles(DeleteAssetStateStore)
def delete(call: DeleteAssetStateStore, ctx: SidecarContext) -> OKResponse:
    _get_backend().delete(call.scope, call.key)
    return OKResponse(ok=True)


@router.handles(ClearAssetStateStore)
def clear(call: ClearAssetStateStore, ctx: SidecarContext) -> OKResponse:
    _get_backend().clear(call.scope)
    return OKResponse(ok=True)


def _get_backend() -> BaseStoreBackend:
    if (backend := _get_worker_state_store_backend()) is None:
        raise AssetStateStoreBackendError("[workers] state_store_backend is not set")
    return backend

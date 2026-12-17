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
The XCom backend job of the Python sidecar, for the tasks of a language SDK runtime.

The supervisor runs the configured XCom backend on a runtime's XCom requests, in the task's Python sidecar,
so the long-lived supervisor process keeps none of the backend's state.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Literal
from uuid import UUID

import attrs
from pydantic import BaseModel, Field, JsonValue

from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import XComResult

if TYPE_CHECKING:
    from typing import Self

    from airflow.sdk.coordinators._sidecar.context import SidecarContext


class _Coordinate(BaseModel):
    dag_id: str
    run_id: str
    task_id: str
    ti_id: UUID | None = None
    region_id: UUID | None = None
    region_index: int | None = None


class XComValue(BaseModel):
    """The reply to an XCom backend call: what the backend returned, or None for a purge."""

    value: JsonValue = None


class XComValues(BaseModel):
    """The reply to a ``LoadManyXCom`` call: the loaded values, one per row."""

    values: list[JsonValue]


class XComBackendError(SidecarCallError):
    """An XCom backend call failed in the Python sidecar, or was never answered."""


class _XComCall:
    error_type: ClassVar[type[SidecarCallError]] = XComBackendError
    error_code: ClassVar[ErrorType] = ErrorType.XCOM_BACKEND_ERROR


class StoreXCom(_XComCall, SidecarCall[XComValue]):
    """Store ``value`` with the XCom backend, and reply with what to keep in the XCom row."""

    coordinate: _Coordinate
    map_index: int
    key: str
    value: JsonValue = Field(repr=False)
    type: Literal["StoreXCom"] = "StoreXCom"

    @classmethod
    def build(cls, coordinate: XComCoordinate, map_index: int, key: str, value: JsonValue) -> Self:
        return cls(
            coordinate=_Coordinate.model_validate(attrs.asdict(coordinate)),
            map_index=map_index,
            key=key,
            value=value,
        )


class LoadXCom(_XComCall, SidecarCall[XComValue]):
    """Load the value that the XCom backend keeps for the XCom ``row``."""

    key: str
    row: JsonValue = Field(repr=False)
    type: Literal["LoadXCom"] = "LoadXCom"


class LoadManyXCom(_XComCall, SidecarCall[XComValues]):
    """Load the values that the XCom backend keeps for the XCom ``rows``, and reply with them as a list."""

    key: str
    rows: list[JsonValue] = Field(repr=False)
    type: Literal["LoadManyXCom"] = "LoadManyXCom"


class PurgeXCom(_XComCall, SidecarCall[XComValue]):
    """Purge what the XCom backend keeps for the deleted XCom ``row``."""

    key: str
    row: JsonValue = Field(repr=False)
    type: Literal["PurgeXCom"] = "PurgeXCom"


def runs_in_sidecar(xcom: type[BaseXCom]) -> bool:
    """Whether task XComs go through the Python sidecar, which runs every backend but the default one."""
    return xcom is not BaseXCom


router = SidecarRouter()
"""Runs the hooks of the task's XCom backend, one handler per call."""


@router.handles(StoreXCom)
def store(call: StoreXCom, ctx: SidecarContext) -> XComValue:
    from airflow.sdk.serde import deserialize

    # No fallback to the XCom row, which would put the payload in the database.
    value = deserialize(call.value)  # type: ignore[type-var]
    coordinate = XComCoordinate(**call.coordinate.model_dump())
    return XComValue(value=ctx.xcom._store(coordinate, call.map_index, call.key, value))


@router.handles(LoadXCom)
def load(call: LoadXCom, ctx: SidecarContext) -> XComValue:
    return XComValue(value=_load_row(ctx.xcom, call.key, call.row))


@router.handles(LoadManyXCom)
def load_many(call: LoadManyXCom, ctx: SidecarContext) -> XComValues:
    return XComValues(values=[_load_row(ctx.xcom, call.key, row) for row in call.rows])


@router.handles(PurgeXCom)
def purge(call: PurgeXCom, ctx: SidecarContext) -> XComValue:
    ctx.xcom.purge(XComResult(key=call.key, value=call.row))
    return XComValue()


def _load_row(xcom: type[BaseXCom], key: str, row: JsonValue) -> JsonValue:
    """Return what the runtime receives for ``row``: what the default backend would keep in the row."""
    from airflow.sdk.serde import serialize

    # No fallback to the raw row, which would hide that the backend is unusable.
    return serialize(xcom._load(XComResult(key=key, value=row)))  # type: ignore[return-value]

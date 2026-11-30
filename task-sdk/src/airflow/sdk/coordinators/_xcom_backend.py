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

from functools import singledispatchmethod
from typing import TYPE_CHECKING, ClassVar, Literal, get_args
from uuid import UUID

import attrs
from pydantic import BaseModel, JsonValue

from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.execution_time.comms import GetConnection, GetVariable, MaskSecret, XComResult

if TYPE_CHECKING:
    from typing import Self


class XComBackendError(RuntimeError):
    """
    An XCom backend call failed.

    For an exception raised in the Python sidecar, the message holds its type and message, since the
    exception itself does not cross the process boundary.
    """


class _Coordinate(BaseModel):
    dag_id: str
    run_id: str
    task_id: str
    ti_id: UUID | None = None
    region_id: UUID | None = None
    region_index: int | None = None


class StoreXCom(BaseModel):
    """Store ``value`` with the XCom backend."""

    coordinate: _Coordinate
    map_index: int
    key: str
    value: JsonValue
    type: Literal["StoreXCom"] = "StoreXCom"

    @classmethod
    def build(cls, coordinate: XComCoordinate, map_index: int, key: str, value: JsonValue) -> Self:
        return cls(
            coordinate=_Coordinate.model_validate(attrs.asdict(coordinate)),
            map_index=map_index,
            key=key,
            value=value,
        )


class LoadXCom(BaseModel):
    """Load the value that the XCom backend keeps for the XCom ``row``."""

    key: str
    row: JsonValue
    type: Literal["LoadXCom"] = "LoadXCom"


class LoadManyXCom(BaseModel):
    """Load the values that the XCom backend keeps for the XCom ``rows``."""

    key: str
    rows: list[JsonValue]
    type: Literal["LoadManyXCom"] = "LoadManyXCom"


class PurgeXCom(BaseModel):
    """Purge what the XCom backend keeps for the deleted XCom ``row``."""

    key: str
    row: JsonValue
    type: Literal["PurgeXCom"] = "PurgeXCom"


XComBackendCall = StoreXCom | LoadXCom | LoadManyXCom | PurgeXCom


class XComBackendResult(BaseModel):
    """The outcome of an XCom backend call, sent by the Python sidecar."""

    value: JsonValue = None
    error: str | None = None
    type: Literal["XComBackendResult"] = "XComBackendResult"


def runs_in_sidecar(xcom: type[BaseXCom]) -> bool:
    """Whether task XComs go through the Python sidecar."""
    return xcom is not BaseXCom


def _get_configured_xcom() -> type[BaseXCom]:
    from airflow.sdk.execution_time.xcom import XCom

    return XCom


@attrs.define
class XComBackendHandler:
    """Runs the XCom backend for the calls that the supervisor sends."""

    calls: ClassVar[tuple[type[BaseModel], ...]] = get_args(XComBackendCall)
    replies: ClassVar[tuple[type[BaseModel], ...]] = (XComBackendResult,)
    requests: ClassVar[tuple[type[BaseModel], ...]] = (GetConnection, GetVariable, MaskSecret)

    xcom: type[BaseXCom] = attrs.field(factory=_get_configured_xcom)

    @classmethod
    def build_failure(cls, call: BaseModel, error: str) -> XComBackendResult:
        return XComBackendResult(error=error)

    @singledispatchmethod
    def handle(self, call: BaseModel) -> XComBackendResult:
        raise ValueError(f"Unknown XCom backend call {type(call).__name__}")

    @handle.register(StoreXCom)
    def _handle_store(self, call: StoreXCom) -> XComBackendResult:
        from airflow.sdk.serde import deserialize

        # No fallback to the XCom row, which would put the payload in the database.
        value = deserialize(call.value)  # type: ignore[type-var]
        coordinate = XComCoordinate(**call.coordinate.model_dump())
        return XComBackendResult(value=self.xcom._store(coordinate, call.map_index, call.key, value))

    @handle.register(LoadXCom)
    def _handle_load(self, call: LoadXCom) -> XComBackendResult:
        return XComBackendResult(value=self._load_row(call.key, call.row))

    @handle.register(LoadManyXCom)
    def _handle_load_many(self, call: LoadManyXCom) -> XComBackendResult:
        return XComBackendResult(value=[self._load_row(call.key, row) for row in call.rows])

    @handle.register(PurgeXCom)
    def _handle_purge(self, call: PurgeXCom) -> XComBackendResult:
        self.xcom.purge(XComResult(key=call.key, value=call.row))
        return XComBackendResult()

    def _load_row(self, key: str, row: JsonValue) -> JsonValue:
        """Return what the runtime receives for ``row``: what the default backend would keep in the row."""
        from airflow.sdk.serde import serialize

        # No fallback to the raw row, which would hide that the backend is unusable.
        return serialize(self.xcom._load(XComResult(key=key, value=row)))  # type: ignore[return-value]

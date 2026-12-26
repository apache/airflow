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

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import AliasPath, Field, field_validator

from airflow.api_fastapi.core_api.base import BaseModel
from airflow.utils.state import CallbackState


class DeadlineResponse(BaseModel):
    """Deadline serializer for responses."""

    id: UUID
    deadline_time: datetime
    missed: bool
    created_at: datetime
    dag_id: str = Field(validation_alias=AliasPath("dagrun", "dag_id"))
    dag_run_id: str = Field(validation_alias=AliasPath("dagrun", "run_id"))
    task_id: str | None = Field(
        default=None, description="The task of a task deadline; null for a Dag run deadline."
    )
    map_index: int | None = Field(
        default=None,
        description="The mapped task instance of a task deadline; null when it covers every instance of the task.",
    )
    task_is_mapped: bool | None = Field(
        default=None,
        description="Whether the task of a task deadline was expanded into mapped instances in this Dag run.",
    )
    task_end_date: datetime | None = Field(
        default=None,
        description="When the task of a task deadline finished: the end date of the last instance it covers "
        "to finish, once all of them have finished. Null while any of them is still running.",
    )
    alert_id: UUID | None = Field(validation_alias="deadline_alert_id", default=None)
    alert_name: str | None = Field(validation_alias=AliasPath("deadline_alert", "name"), default=None)
    team_name: str | None = Field(validation_alias=AliasPath("dagrun", "team_name"), default=None)
    callback_id: UUID
    callback_type: str = Field(validation_alias=AliasPath("callback", "type"))
    callback_state: CallbackState | None = Field(
        validation_alias=AliasPath("callback", "state"), default=None
    )
    callback_path: str | None = Field(validation_alias=AliasPath("callback", "data", "path"), default=None)
    callback_trigger_id: int | None = Field(
        validation_alias=AliasPath("callback", "trigger_id"),
        default=None,
        description="The trigger running a triggerer callback, while it runs; see `GET /api/v2/triggers`.",
    )


class DeadlineCollectionResponse(BaseModel):
    """Deadline Collection serializer for responses."""

    deadlines: list[DeadlineResponse]
    total_entries: int


class DeadlineAlertResponse(BaseModel):
    """DeadlineAlert serializer for responses."""

    id: UUID
    name: str | None = None
    reference_type: str = Field(validation_alias=AliasPath("reference", "reference_type"))
    interval: float | None = Field(
        default=None,
        description=(
            "Interval in seconds between the reference time and the deadline. "
            "Null for a dynamic interval (e.g. a VariableInterval) whose value is "
            "only resolved at scheduler evaluation time."
        ),
    )
    created_at: datetime
    is_task_alert: bool = Field(description="Whether the alert is for tasks rather than for the Dag run.")

    @field_validator("interval", mode="before")
    @classmethod
    def coerce_interval_to_seconds(cls, value: Any) -> float | None:
        """
        Coerce the stored ``interval`` into seconds.

        ``interval`` is the Airflow-serialized SDK interval: a dict
        ``{"__classname__": ..., "__data__": <seconds|dict>}``, not a plain number.
        Return the seconds for a fixed ``timedelta``, or ``None`` for a dynamic
        interval (resolved later by the scheduler). Without this, Pydantic 500s on the dict.
        """
        if value is None or isinstance(value, (int, float)):
            return value
        if isinstance(value, dict):
            data = value.get("__data__")
            if isinstance(data, (int, float)):
                return float(data)
        return None


class DeadlineAlertCollectionResponse(BaseModel):
    """DeadlineAlert Collection serializer for responses."""

    deadline_alerts: Iterable[DeadlineAlertResponse]
    total_entries: int

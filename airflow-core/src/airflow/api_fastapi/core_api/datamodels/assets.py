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
from typing import TYPE_CHECKING, Annotated, Any
from uuid import UUID

from pydantic import (
    AliasPath,
    AwareDatetime,
    ConfigDict,
    Field,
    JsonValue,
    NonNegativeInt,
    StringConstraints,
    field_validator,
)

from airflow._shared.secrets_masker import redact, should_hide_value_for_key
from airflow._shared.timezones import timezone
from airflow.api_fastapi.core_api.base import BaseModel, StrictBaseModel
from airflow.api_fastapi.core_api.datamodels.dag_run import TriggerDAGRunPostBody
from airflow.models.base import ID_LEN
from airflow.models.trigger import TriggerStatus
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from airflow.models.asset import AssetModel
    from airflow.serialization.definitions.dag import SerializedDAG


class DagScheduleAssetReference(BaseModel):
    """Dag schedule reference serializer for assets."""

    dag_id: str
    created_at: datetime
    updated_at: datetime
    team_name: str | None = None


class TaskInletAssetReference(BaseModel):
    """Task inlet reference serializer for assets."""

    dag_id: str
    task_id: str
    created_at: datetime
    updated_at: datetime


class TaskOutletAssetReference(BaseModel):
    """Task outlet reference serializer for assets."""

    dag_id: str
    task_id: str
    created_at: datetime
    updated_at: datetime
    team_name: str | None = None


class LastAssetEventResponse(BaseModel):
    """Last asset event response serializer."""

    id: NonNegativeInt | None = None
    timestamp: datetime | None = None


class AssetWatcherResponse(BaseModel):
    """Asset watcher serializer for responses."""

    name: str
    trigger_id: int = Field(description="The watcher's trigger; `GET /triggers/{trigger_id}` has its state.")
    created_date: datetime
    status: TriggerStatus = Field(description="Status of the watcher's trigger, as in `GET /triggers`.")
    is_paused: bool


class AssetWatcherPatchBody(BaseModel):
    """Payload for pausing or resuming an asset watcher."""

    is_paused: bool


class AssetResponse(BaseModel):
    """Asset serializer for responses."""

    id: int
    name: str
    uri: str
    group: str
    extra: dict[str, JsonValue] | None = None
    description: str | None = None
    created_at: datetime
    updated_at: datetime
    scheduled_dags: list[DagScheduleAssetReference]
    producing_tasks: list[TaskOutletAssetReference]
    consuming_tasks: list[TaskInletAssetReference]
    aliases: list[AssetAliasResponse]
    watchers: list[AssetWatcherResponse]
    last_asset_event: LastAssetEventResponse | None = None

    @field_validator("extra", mode="after")
    @classmethod
    def redact_extra(cls, v: dict):
        # Masked by key name only, like the asset event extra.
        return _redact_sensitive_keys(v)

    @classmethod
    def from_asset_row(
        cls,
        asset: AssetModel,
        last_asset_event_id: int | None,
        last_asset_event_timestamp: datetime | None,
        *,
        readable_dag_ids: set[str] | None,
    ) -> AssetResponse:
        """
        Build a response from an ``AssetModel`` row joined with its last AssetEvent id/timestamp.

        The scheduled Dag, producing task and consuming task references are narrowed to the Dags in
        ``readable_dag_ids``; ``None`` means the caller may read every Dag. It has no default so that
        a new caller has to decide, rather than return every reference by omission.
        """

        def _readable(refs):
            if readable_dag_ids is None:
                return refs
            return [ref for ref in refs if ref.dag_id in readable_dag_ids]

        watchers_data = [
            {
                "name": watcher.name,
                "trigger_id": watcher.trigger_id,
                "created_date": watcher.trigger.created_date,
                "status": watcher.trigger.status(),
                "is_paused": watcher.is_paused,
            }
            for watcher in asset.watchers
        ]
        return cls.model_validate(
            {
                **asset.__dict__,
                "scheduled_dags": _readable(asset.scheduled_dags),
                "producing_tasks": _readable(asset.producing_tasks),
                "consuming_tasks": _readable(asset.consuming_tasks),
                "aliases": asset.aliases,
                "watchers": watchers_data,
                "last_asset_event": {
                    "id": last_asset_event_id,
                    "timestamp": last_asset_event_timestamp,
                },
            }
        )


class AssetCollectionResponse(BaseModel):
    """Asset collection response."""

    assets: list[AssetResponse]
    total_entries: int


class AssetAliasResponse(BaseModel):
    """Asset alias serializer for responses."""

    id: int
    name: str
    group: str


class AssetAliasCollectionResponse(BaseModel):
    """Asset alias collection response."""

    asset_aliases: Iterable[AssetAliasResponse]
    total_entries: int


class DagRunAssetReference(BaseModel):
    """DagRun serializer for asset responses."""

    run_id: str
    dag_id: str
    logical_date: datetime | None
    start_date: datetime | None
    end_date: datetime | None
    state: str
    data_interval_start: datetime | None
    data_interval_end: datetime | None
    partition_key: str | None
    triggering: bool = Field(
        description=(
            "Whether this asset event triggered the referenced dag run. Only a run's most recent "
            "consumed asset event triggers it; earlier consumed events are included in the run but "
            "did not trigger it."
        ),
    )


def _redact_sensitive_keys(value: Any) -> Any:
    """Mask the values of sensitive keys, returning every other value as it was written."""
    if isinstance(value, dict):
        return {
            key: redact(item, key) if should_hide_value_for_key(key) else _redact_sensitive_keys(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact_sensitive_keys(item) for item in value]
    return value


class AssetEventResponse(BaseModel):
    """Asset event serializer for responses."""

    id: int
    asset_id: int
    uri: str | None = Field(alias="uri", default=None)
    name: str | None = Field(alias="name", default=None)
    group: str | None = Field(alias="group", default=None)
    extra: dict[str, JsonValue] | None = None
    source_task_id: str | None = None
    source_dag_id: str | None = None
    source_run_id: str | None = None
    source_map_index: int
    source_task_instance_id: UUID | None = None
    # The source task instance's coordinates, needed to address it when it ran inside a task loop or
    # a mapped expansion. None when the event has no source task instance or it no longer exists.
    source_region_id: UUID | None = Field(
        validation_alias=AliasPath("source_task_instance", "region_id"), default=None
    )
    source_region_index: int | None = Field(
        validation_alias=AliasPath("source_task_instance", "region_index"), default=None
    )
    created_dagruns: list[DagRunAssetReference]
    timestamp: datetime
    partition_key: str | None = None

    @field_validator("extra", mode="after")
    @classmethod
    def redact_extra(cls, v: dict):
        # Masked by key name only: the extra is written by API callers and tasks, so its values are
        # not matched against the secrets registered in this process.
        return _redact_sensitive_keys(v)


class AssetEventCollectionResponse(BaseModel):
    """Asset event collection response."""

    asset_events: Iterable[AssetEventResponse]
    total_entries: int


class QueuedEventResponse(BaseModel):
    """Queued Event serializer for responses.."""

    dag_id: str
    asset_id: int
    created_at: datetime
    dag_display_name: str = Field(validation_alias=AliasPath("dag_model", "dag_display_name"))


class QueuedEventCollectionResponse(BaseModel):
    """Queued Event Collection serializer for responses."""

    queued_events: list[QueuedEventResponse]
    total_entries: int


class AssetEventAccessControl(StrictBaseModel):
    """Access control settings for asset event consumer team filtering."""

    consumer_teams: list[str] | None = None
    allow_global: bool = True


class CreateAssetEventsBody(StrictBaseModel):
    """Create asset events request."""

    asset_id: int
    # pattern (not strip_whitespace) so the value isn't mutated — must stay byte-identical to what
    # `_validate_outlet_event_partition_keys` in the Execution API accepts for the same raw input.
    partition_key: Annotated[str, StringConstraints(pattern=r"\S", max_length=ID_LEN)] | None = None
    extra: dict = Field(default_factory=dict)
    access_control: AssetEventAccessControl | None = None

    @field_validator("extra", mode="after")
    def set_from_rest_api(cls, v: dict) -> dict:
        v["from_rest_api"] = True
        return v

    model_config = ConfigDict(extra="forbid")


class MaterializeAssetBody(TriggerDAGRunPostBody):
    """Materialize asset request."""

    logical_date: AwareDatetime | None = None

    def validate_context(self, dag: SerializedDAG) -> dict:
        params = super().validate_context(dag)
        if self.dag_run_id is None:
            params["run_id"] = dag.timetable.generate_run_id(
                run_type=DagRunType.ASSET_MATERIALIZATION,
                run_after=timezone.coerce_datetime(params["run_after"]),
                data_interval=params["data_interval"],
            )
        return params

    model_config = ConfigDict(extra="forbid")


class AssetDeadlineAlertResponse(BaseModel):
    """Configured AssetDeadline rule serializer for responses."""

    id: UUID
    name: str | None = None
    cron: str | None = None
    interval: dict | None = None
    is_producer: bool = False
    created_at: datetime


class AssetDeadlineInstanceResponse(BaseModel):
    """Scheduled, late, or resolved Asset Deadline instance serializer for responses."""

    id: UUID
    deadline_time: datetime
    missed: bool
    resolved_at: datetime | None = None
    is_late: bool = False
    partition_key: str | None = None
    deadline_alert_id: UUID | None = None
    created_at: datetime


class AssetDeadlinesResponse(BaseModel):
    """Combined AssetDeadline rules and scheduled/missed instances for an asset."""

    alerts: list[AssetDeadlineAlertResponse]
    deadlines: list[AssetDeadlineInstanceResponse]

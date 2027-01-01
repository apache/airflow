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

from datetime import datetime

from pydantic import ConfigDict, Field, computed_field

from airflow.api_fastapi.core_api.base import BaseModel
from airflow.models.trigger import TriggerKind, TriggerStatus
from airflow.utils.state import CallbackState, TaskInstanceState


class TriggerResponse(BaseModel):
    """Trigger serializer for responses."""

    model_config = ConfigDict(populate_by_name=True)

    id: int
    classpath: str
    created_date: datetime
    queue: str | None
    triggerer_id: int | None

    # Trigger ``kwargs`` may contain sensitive values (for example credentials a deferred operator
    # hands to its trigger -- an API key, a token), so they are never exposed through the REST API.
    # The field is kept for backwards compatibility but always returned as ``"{}"``. A computed
    # field, so building the response never reads ``Trigger.kwargs``, which decrypts and
    # deserializes them. Deprecated only in the schema: ``computed_field(deprecated=True)`` would
    # warn on every serialization of our own responses.
    @computed_field(json_schema_extra={"deprecated": True})  # type: ignore[prop-decorator]
    @property
    def kwargs(self) -> str:
        """Return empty trigger kwargs, kept for backwards compatibility."""
        return "{}"


class TriggerTaskInstanceReferenceResponse(BaseModel):
    """The task instance a trigger runs for."""

    dag_id: str
    dag_run_id: str
    task_id: str
    map_index: int
    try_number: int
    state: TaskInstanceState | None


class TriggerCallbackReferenceResponse(BaseModel):
    """The callback a trigger runs."""

    id: str
    dag_id: str | None
    dag_run_id: str | None
    state: CallbackState | None


class TriggerAssetWatcherReferenceResponse(BaseModel):
    """An asset watcher a trigger serves."""

    asset_id: int
    asset_name: str
    asset_uri: str
    watcher_name: str
    is_paused: bool
    scheduled_dag_ids: list[str] = Field(
        description="The Dags scheduled on the asset (directly or by an asset name or URI reference), which the "
        "watcher's events run; only those the caller can read."
    )


class TriggerDetailResponse(BaseModel):
    """A trigger, who it runs for, and how it is doing; never its kwargs."""

    id: int
    kind: TriggerKind = Field(
        description="What the trigger runs for: a deferred `task`, a `callback` or an `asset_watcher`."
    )
    classpath: str
    created_date: datetime
    queue: str | None
    team_name: str | None
    status: TriggerStatus = Field(
        description="`pending`: not picked up by a triggerer yet. `running`: on a live triggerer and not "
        "failed since it last recovered. `failing`: on a live triggerer and failed since it last recovered, "
        "that is `consecutive_failures` is above 0; it recovers when it fires an event or stays up for two "
        "minutes. `orphaned`: its triggerer stopped sending heartbeats; another triggerer will take it. "
        "`finished`: its owner let go, it is kept for the failure-retention window, it will never run again, "
        "and it is then deleted."
    )
    finished_at: datetime | None = Field(
        None, description="When it finished; set only for `finished` triggers."
    )
    triggerer_hostname: str | None = Field(
        description="Host of the triggerer the trigger is assigned to; whether it is alive is the `orphaned` "
        "status."
    )
    consecutive_failures: int = Field(description="Failures since the trigger last recovered.")
    first_failed_at: datetime | None = Field(description="When the current run of failures started.")
    last_failed_at: datetime | None
    last_error: str | None = Field(
        description="Exception type and message of the last failure, with secrets masked. It is kept after a "
        "recovery; the traceback is in the trigger's logs."
    )
    last_event_at: datetime | None = Field(description="When the trigger last fired an event.")
    dag_id: str | None = Field(description="The Dag of the task instance or callback the trigger runs for.")
    task_instance: TriggerTaskInstanceReferenceResponse | None
    callback: TriggerCallbackReferenceResponse | None
    asset_watchers: list[TriggerAssetWatcherReferenceResponse] = Field(
        description="The watchers the trigger serves, on the assets the caller can read."
    )


class TriggerCollectionResponse(BaseModel):
    """Trigger collection response."""

    triggers: list[TriggerDetailResponse]
    total_entries: int

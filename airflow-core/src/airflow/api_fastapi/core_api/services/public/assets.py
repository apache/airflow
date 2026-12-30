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

from collections.abc import Sequence
from typing import TYPE_CHECKING

from sqlalchemy.orm import joinedload

from airflow.api_fastapi.common.db.assets import resolve_triggering_event_refs
from airflow.api_fastapi.core_api.datamodels.assets import AssetEventResponse
from airflow.models.asset import AssetEvent
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.orm.strategy_options import _AbstractLoad


def load_source_details() -> tuple[_AbstractLoad, _AbstractLoad]:
    """Load the source task instance coordinates and Dag run that ``AssetEventResponse`` reports."""
    return (
        joinedload(AssetEvent.source_task_instance).load_only(
            TaskInstance.region_id, TaskInstance.region_index
        ),
        joinedload(AssetEvent.source_dag_run).load_only(
            DagRun.dag_id, DagRun.run_id, DagRun.logical_date, DagRun.run_after
        ),
    )


def serialize_asset_events(
    events: Sequence[AssetEvent], *, readable_dag_ids: set[str] | None, session: Session
) -> list[AssetEventResponse]:
    """
    Serialize asset events, flagging on each created dag run whether this event triggered it.

    Only a run's most recent consumed event triggers it; the rest were merely included. The flag is
    resolved per ``(event_id, dag_id, run_id)`` tuple and set on the run before validation so the response
    carries it.

    The created dag runs are narrowed to the Dags in ``readable_dag_ids``. ``None`` is treated as no
    readable Dag, as the asset events filter the ids come from does. The argument has no default so that a
    new caller has to decide, rather than return every run by omission. The narrowing is applied to the
    response, never to the ``created_dagruns`` relationship, so the session does not see a changed
    collection.
    """
    readable = readable_dag_ids or set()
    triggering_refs = resolve_triggering_event_refs(events, session=session)
    asset_events = []
    for event in events:
        for run in event.created_dagruns:
            run.triggering = (event.id, run.dag_id, run.run_id) in triggering_refs
        response = AssetEventResponse.model_validate(event)
        response = response.model_copy(
            update={"created_dagruns": [run for run in response.created_dagruns if run.dag_id in readable]}
        )
        asset_events.append(response)
    return asset_events

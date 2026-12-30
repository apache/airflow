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
from uuid import UUID

from airflow.api_fastapi.common.region import OmitsMissingRegion, RegionId, RegionIndex
from airflow.api_fastapi.core_api.base import BaseModel
from airflow.api_fastapi.core_api.datamodels.task_instances import LoopIterationResponse
from airflow.utils.state import TaskInstanceState


class GanttTaskInstance(OmitsMissingRegion, BaseModel):
    """Task instance data for Gantt chart."""

    id: UUID
    region_id: RegionId = None
    region_index: RegionIndex = None
    loop_iteration: LoopIterationResponse | None = None
    map_index: int
    task_id: str
    task_display_name: str
    try_number: int
    state: TaskInstanceState | None
    scheduled_dttm: datetime | None
    queued_dttm: datetime | None
    start_date: datetime | None
    end_date: datetime | None
    is_group: bool = False
    is_mapped: bool = False


class GanttResponse(BaseModel):
    """Response for Gantt chart endpoint."""

    dag_id: str
    run_id: str
    task_instances: list[GanttTaskInstance]


class GanttTaskForecast(BaseModel):
    """Task dependencies and expected execution time, excluding queue delays."""

    task_id: str
    upstream_task_ids: list[str]
    median_seconds: float | None


class GanttForecast(BaseModel):
    """Versioned task estimates in dependency order, independent of the visible Grid columns."""

    history_limit: int
    minimum_samples: int
    tasks: list[GanttTaskForecast]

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

from typing import Annotated

from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import and_, or_, select

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.dagbag import DagBagDep
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.common.db.dag_runs import is_filtered_existing_run
from airflow.api_fastapi.common.parameters import RangeFilter, datetime_range_filter_factory
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.task_instances import LoopIterationResponse
from airflow.api_fastapi.core_api.datamodels.ui.gantt import GanttForecast, GanttResponse, GanttTaskInstance
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import requires_access_dag
from airflow.api_fastapi.core_api.services.ui.gantt import build_gantt_forecast
from airflow.models.dagrun import DagRun
from airflow.models.task_coordinates import TaskCoordinateResolver, public_map_index_expression
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import TaskInstanceState

gantt_router = AirflowRouter(prefix="/gantt", tags=["Gantt"])


@gantt_router.get(
    "/{dag_id}/{run_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.TASK_INSTANCE,
            )
        ),
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.RUN,
            )
        ),
    ],
)
def get_gantt_data(
    dag_id: str,
    run_id: str,
    start_date_range: Annotated[
        RangeFilter, Depends(datetime_range_filter_factory("start_date", TaskInstance))
    ],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("end_date", TaskInstance))],
    session: SessionDep,
    dag_bag: DagBagDep,
    mapped_task_ids: Annotated[
        list[str] | None,
        Query(description="Also return every try of these mapped tasks' instances, one row per map index."),
    ] = None,
    map_index_gte: Annotated[
        int | None, Query(ge=0, description="Lowest map index returned for `mapped_task_ids`.")
    ] = None,
    map_index_lte: Annotated[
        int | None, Query(ge=0, description="Highest map index returned for `mapped_task_ids`.")
    ] = None,
) -> GanttResponse:
    """Get all task instance tries for Gantt chart."""
    map_index = public_map_index_expression(TaskInstance)
    mapped_filters = [TaskInstance.task_id.in_(mapped_task_ids or []), map_index >= 0]
    if map_index_gte is not None:
        mapped_filters.append(map_index >= map_index_gte)
    if map_index_lte is not None:
        mapped_filters.append(map_index <= map_index_lte)

    # Pending retries retain timing for backoff; only the archived attempt belongs on the chart.
    current_tis = select(
        TaskInstance.id,
        TaskInstance.dag_id,
        TaskInstance.run_id,
        TaskInstance.dag_version_id,
        TaskInstance.region_id,
        TaskInstance.region_index,
        public_map_index_expression(TaskInstance).label("map_index"),
        TaskInstance.task_id.label("task_id"),
        TaskInstance.task_display_name.label("task_display_name"),  # type: ignore[attr-defined]
        TaskInstance.try_number.label("try_number"),
        TaskInstance.state.label("state"),
        TaskInstance.scheduled_dttm.label("scheduled_dttm"),
        TaskInstance.queued_dttm.label("queued_dttm"),
        TaskInstance.start_date.label("start_date"),
        TaskInstance.end_date.label("end_date"),
    ).where(
        TaskInstance.dag_id == dag_id,
        TaskInstance.run_id == run_id,
        or_(map_index == -1, and_(*mapped_filters)),
        or_(TaskInstance.state != TaskInstanceState.UP_FOR_RETRY, TaskInstance.state.is_(None)),
    )

    query = current_tis.order_by(
        TaskInstance.task_id,
        TaskInstance.region_id,
        TaskInstance.region_index,
        map_index,
        TaskInstance.try_number,
        # Every attempt is its own row and only the newest stays live, so without this the chart
        # loses each earlier try the moment a clear archives it -- including the attempt the
        # filter above drops the pending retry in favour of.
    ).execution_options(include_all_attempts=True)
    query = start_date_range.to_orm(query)
    query = end_date_range.to_orm(query)

    results = session.execute(query).fetchall()

    if not results:
        if not is_filtered_existing_run(
            dag_id,
            run_id,
            # Mapped instances are left out unless asked for, so an existing run whose tasks are
            # all mapped has no rows to show without being missing.
            has_filter=True,
            session=session,
        ):
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                f"No task instances for dag_id={dag_id} run_id={run_id}",
            )

    resolver = TaskCoordinateResolver(dag_bag, session)
    resolver.prefetch_regions(results)
    task_instances = [
        GanttTaskInstance(
            id=row.id,
            region_id=row.region_id,
            region_index=row.region_index,
            loop_iteration=(
                None
                if (position := resolver.get_loop_iteration(row)) is None
                else LoopIterationResponse(loop_id=position[0], iteration=position[1])
            ),
            map_index=row.map_index,
            task_id=row.task_id,
            task_display_name=row.task_display_name,
            try_number=row.try_number,
            state=row.state,
            scheduled_dttm=row.scheduled_dttm,
            queued_dttm=row.queued_dttm,
            start_date=row.start_date,
            end_date=row.end_date,
        )
        for row in results
    ]

    return GanttResponse(dag_id=dag_id, run_id=run_id, task_instances=task_instances)


@gantt_router.get(
    "/{dag_id}/{run_id}/forecast",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
    ],
)
def get_gantt_forecast(dag_id: str, run_id: str, session: SessionDep, dag_bag: DagBagDep) -> GanttForecast:
    """Estimate task durations from earlier successful runs of the same Dag version."""
    run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id))
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Dag run {run_id} not found for Dag {dag_id}")
    return build_gantt_forecast(run, dag_bag=dag_bag, session=session)

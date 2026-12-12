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
from uuid import UUID

from fastapi import Depends, HTTPException, status
from fastapi.responses import StreamingResponse
from sqlalchemy import case, func, or_, select
from sqlalchemy.orm import contains_eager, noload

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.db.dags import eager_load_teams
from airflow.api_fastapi.common.headers import HeaderAcceptJsonOrNdjson
from airflow.api_fastapi.common.parameters import (
    FilterParam,
    QueryLimit,
    QueryOffset,
    RangeFilter,
    SortParam,
    _DagIdTeamsFilter,
    _SearchParam,
    datetime_range_filter_factory,
    filter_param_factory,
    search_param_factory,
    teams_filter_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.common.types import Mimetype
from airflow.api_fastapi.core_api.datamodels.log import TaskInstancesLogResponse
from airflow.api_fastapi.core_api.datamodels.ui.deadline import (
    DeadlineAlertCollectionResponse,
    DeadlineCollectionResponse,
    DeadlineResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.routes.public.log import (
    _buffered_ndjson_stream,
    ndjson_example_response_for_get_log,
)
from airflow.api_fastapi.core_api.security import ReadableDagRunsFilterDep, requires_access_dag
from airflow.models.callback import Callback, CallbackType
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_coordinates import public_map_index_expression
from airflow.models.taskinstance import TaskInstance
from airflow.utils.log.path_log_reader import read_logs_at_path, validate_log_path_component
from airflow.utils.log.trigger_log import get_callback_log_relative_path
from airflow.utils.state import State, TaskInstanceState

deadlines_router = AirflowRouter(prefix="/dags/{dag_id}", tags=["Deadlines"])


@deadlines_router.get(
    "/dagRuns/{dag_run_id}/deadlines",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.RUN,
            )
        ),
    ],
)
def get_deadlines(
    dag_id: str,
    dag_run_id: str,
    session: SessionDep,
    limit: QueryLimit,
    offset: QueryOffset,
    readable_dag_runs_filter: ReadableDagRunsFilterDep,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                ["id", "deadline_time", "created_at", "last_updated_at", "missed"],
                Deadline,
                to_replace={
                    "dag_id": DagRun.dag_id,
                    "dag_run_id": DagRun.run_id,
                    "alert_name": DeadlineAlert.name,
                    "callback_state": Callback.state,
                    "callback_type": Callback.type,
                },
            ).dynamic_depends(default="deadline_time")
        ),
    ],
    missed: Annotated[FilterParam[bool | None], Depends(filter_param_factory(Deadline.missed, bool | None))],
    deadline_time: Annotated[RangeFilter, Depends(datetime_range_filter_factory("deadline_time", Deadline))],
    last_updated_at: Annotated[
        RangeFilter, Depends(datetime_range_filter_factory("last_updated_at", Deadline))
    ],
    teams: Annotated[_DagIdTeamsFilter, Depends(teams_filter_factory(DagRun.dag_id))],
) -> DeadlineCollectionResponse:
    """
    Get deadlines for a Dag run.

    This endpoint allows specifying `~` as the dag_id and dag_run_id to retrieve Deadlines for all
    Dags and Dag runs.
    """
    query = (
        select(Deadline)
        .join(Deadline.dagrun)
        .join(Deadline.callback)
        .outerjoin(Deadline.deadline_alert)
        .options(
            contains_eager(Deadline.dagrun).options(
                noload(DagRun.deadlines), *eager_load_teams(DagRun.dag_model)
            ),
            contains_eager(Deadline.deadline_alert),
            contains_eager(Deadline.callback),
        )
    )

    if dag_run_id != "~":
        if dag_id == "~":
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "dag_id is required when dag_run_id is specified",
            )
        query = query.where(DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id)
    elif dag_id != "~":
        query = query.where(DagRun.dag_id == dag_id)

    deadlines_select, total_entries = paginated_select(
        statement=query,
        filters=[readable_dag_runs_filter, missed, deadline_time, last_updated_at, teams],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    # Whether each task deadline's task was expanded into mapped instances, so it can link to them.
    task_is_mapped = (
        select(TaskInstance.id)
        .where(
            TaskInstance.dag_id == DagRun.dag_id,
            TaskInstance.run_id == DagRun.run_id,
            TaskInstance.task_id == Deadline.task_id,
            public_map_index_expression(TaskInstance) >= 0,
        )
        .exists()
    )
    # When the instances a task deadline covers have all finished, the last of them to end.
    task_end_date = (
        select(
            case(
                (
                    func.count() == func.count(case((TaskInstance.state.in_(State.finished), 1))),
                    func.max(TaskInstance.end_date),
                )
            )
        )
        .where(
            TaskInstance.dag_id == DagRun.dag_id,
            TaskInstance.run_id == DagRun.run_id,
            TaskInstance.task_id == Deadline.task_id,
            or_(
                Deadline.map_index.is_(None), public_map_index_expression(TaskInstance) == Deadline.map_index
            ),
            or_(TaskInstance.state.is_(None), TaskInstance.state != TaskInstanceState.REMOVED),
        )
        .scalar_subquery()
    )
    deadlines = [
        DeadlineResponse.model_validate(deadline).model_copy(
            update={
                "task_is_mapped": is_mapped if deadline.task_id is not None else None,
                "task_end_date": end_date if deadline.task_id is not None else None,
            }
        )
        for deadline, is_mapped, end_date in session.execute(
            deadlines_select.add_columns(task_is_mapped, task_end_date)
        )
    ]

    if dag_run_id != "~" and total_entries == 0:
        dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id))
        if not dag_run:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                f"DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
            )

    return DeadlineCollectionResponse(deadlines=deadlines, total_entries=total_entries)


@deadlines_router.get(
    "/deadlineAlerts",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(
            requires_access_dag(
                method="GET",
            )
        ),
    ],
)
def get_dag_deadline_alerts(
    dag_id: str,
    session: SessionDep,
    limit: QueryLimit,
    name_pattern: Annotated[
        _SearchParam,
        Depends(search_param_factory(DeadlineAlert.name, "name_pattern")),
    ],
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                ["id", "created_at", "name"],
                DeadlineAlert,
            ).dynamic_depends(default="created_at")
        ),
    ],
    version_number: int | None = None,
) -> DeadlineAlertCollectionResponse:
    """Get deadline alerts defined on a Dag, optionally filtered by name pattern."""
    serialized_dag_select = (
        select(SerializedDagModel.id)
        .join(DagVersion, SerializedDagModel.dag_version_id == DagVersion.id)
        .where(SerializedDagModel.dag_id == dag_id)
    )
    if version_number is None:
        serialized_dag_select = serialized_dag_select.order_by(DagVersion.version_number.desc()).limit(1)
        not_found_detail = f"Dag with id {dag_id} was not found"
    else:
        serialized_dag_select = serialized_dag_select.where(DagVersion.version_number == version_number)
        not_found_detail = f"Dag with id {dag_id} and version number {version_number} was not found"

    serialized_dag_id = session.scalar(serialized_dag_select)

    if not serialized_dag_id:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            not_found_detail,
        )

    query = select(DeadlineAlert).where(
        DeadlineAlert.serialized_dag_id == serialized_dag_id,
    )

    alerts_select, total_entries = paginated_select(
        statement=query,
        filters=[name_pattern],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    alerts = session.scalars(alerts_select)

    return DeadlineAlertCollectionResponse(deadline_alerts=alerts, total_entries=total_entries)


@deadlines_router.get(
    "/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs",
    responses={
        **create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND]),
        status.HTTP_200_OK: {
            "description": "Successful Response",
            "content": ndjson_example_response_for_get_log,
        },
    },
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_LOGS))],
    response_model=TaskInstancesLogResponse,
    response_model_exclude_unset=True,
)
def get_callback_logs(
    dag_id: str,
    dag_run_id: str,
    callback_id: UUID,
    accept: HeaderAcceptJsonOrNdjson,
    session: SessionDep,
):
    """Get the execution logs of a deadline callback."""
    # Both are used as log path components, so reject anything that could escape the log folder.
    for param_name, param_value in (("dag_id", dag_id), ("dag_run_id", dag_run_id)):
        try:
            validate_log_path_component(param_value)
        except ValueError:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, f"Invalid characters in {param_name}")

    callback_type = session.scalar(
        select(Callback.type)
        .join(Deadline, Deadline.callback_id == Callback.id)
        .join(Deadline.dagrun)
        .where(Deadline.callback_id == callback_id, DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id)
        .limit(1)
    )
    if callback_type is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"Callback `{callback_id}` with a deadline for DagRun `{dag_run_id}` of Dag `{dag_id}` was not found",
        )

    # Executor callbacks log to ``executor_callbacks/...`` (see ``ExecuteCallback.make()``) and
    # triggerer callbacks to ``triggerer_callbacks/...`` (see ``TriggerLoggingFactory``). Read only the
    # path for this callback's type: CloudWatch reports a missing log stream as a log line, not as no logs.
    if callback_type == CallbackType.TRIGGERER:
        log_stream = read_logs_at_path(get_callback_log_relative_path(dag_id, dag_run_id, callback_id))
    else:
        log_stream = read_logs_at_path(f"executor_callbacks/{dag_id}/{dag_run_id}/{callback_id}")

    if accept == Mimetype.NDJSON:
        return StreamingResponse(
            media_type="application/x-ndjson",
            content=_buffered_ndjson_stream(f"{log.model_dump_json()}\n" for log in log_stream),
        )

    return TaskInstancesLogResponse.model_construct(content=list(log_stream), continuation_token=None)

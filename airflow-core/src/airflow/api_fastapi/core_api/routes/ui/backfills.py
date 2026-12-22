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

from fastapi import Depends, HTTPException, status
from pydantic import NonNegativeInt
from sqlalchemy import func, select
from sqlalchemy.orm import joinedload

from airflow.api_fastapi.common.dagbag import DagBagDep, get_latest_version_of_dag
from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    QueryLimit,
    QueryOffset,
    RangeFilter,
    SortParam,
    datetime_range_filter_factory,
    filter_param_factory,
    float_range_filter_factory,
    int_range_filter_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.backfills import BackfillCollectionResponse, BackfillResponse
from airflow.api_fastapi.core_api.datamodels.ui.backfills import BackfillProgressResponse
from airflow.api_fastapi.core_api.openapi.exceptions import (
    create_openapi_http_exception_doc,
)
from airflow.api_fastapi.core_api.security import (
    BACKFILL_NOT_FOUND,
    ReadableBackfillsFilterDep,
    requires_access_backfill,
)
from airflow.models.backfill import Backfill, BackfillDagRun, ReprocessBehavior
from airflow.models.dagrun import DagRun
from airflow.utils.state import DagRunState

backfills_router = AirflowRouter(tags=["Backfill"], prefix="/backfills")


@backfills_router.get(
    path="",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_backfill(method="GET")),
    ],
)
def list_backfills_ui(
    limit: QueryLimit,
    offset: QueryOffset,
    start_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("from_date", Backfill))],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("to_date", Backfill))],
    created_at: Annotated[RangeFilter, Depends(datetime_range_filter_factory("created_at", Backfill))],
    completed_at: Annotated[RangeFilter, Depends(datetime_range_filter_factory("completed_at", Backfill))],
    max_active_runs: Annotated[RangeFilter, Depends(int_range_filter_factory("max_active_runs", Backfill))],
    duration_range: Annotated[RangeFilter, Depends(float_range_filter_factory("duration", Backfill))],
    reprocess_behavior: Annotated[
        FilterParam, Depends(filter_param_factory(Backfill.reprocess_behavior, ReprocessBehavior | None))
    ],
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["id"], Backfill).dynamic_depends()),
    ],
    readable_backfills_filter: ReadableBackfillsFilterDep,
    session: SessionDep,
    dag_bag: DagBagDep,
    dag_id: Annotated[FilterParam[str | None], Depends(filter_param_factory(Backfill.dag_id, str | None))],
    active: Annotated[
        FilterParam[bool | None],
        Depends(filter_param_factory(Backfill.completed_at, bool | None, FilterOptionEnum.IS_NONE, "active")),
    ],
) -> BackfillCollectionResponse:
    select_stmt, total_entries = paginated_select(
        statement=select(Backfill).options(joinedload(Backfill.dag_model)),
        filters=[
            dag_id,
            active,
            readable_backfills_filter,
            start_date_range,
            end_date_range,
            created_at,
            completed_at,
            max_active_runs,
            duration_range,
            reprocess_behavior,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    backfills = []
    for row in session.scalars(select_stmt):
        backfill = row if isinstance(row, Backfill) else BackfillResponse(**row._mapping)
        if isinstance(backfill, Backfill) and backfill.dag_run_conf:
            backfill.dag = get_latest_version_of_dag(dag_bag, backfill.dag_id, session)
        backfills.append(backfill)
    return BackfillCollectionResponse(
        backfills=backfills,
        total_entries=total_entries,
    )


@backfills_router.get(
    path="/{backfill_id}/progress",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_backfill(method="GET")),
    ],
)
def get_backfill_progress(
    backfill_id: NonNegativeInt,
    session: SessionDep,
) -> BackfillProgressResponse:
    """Return Dag run progress counts for a backfill, excluding skipped slots."""
    if not session.get(Backfill, backfill_id):
        raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)

    rows = session.execute(
        select(DagRun.state, func.count())
        .select_from(BackfillDagRun)
        .join(BackfillDagRun.dag_run)
        .where(BackfillDagRun.backfill_id == backfill_id)
        .group_by(DagRun.state)
    ).all()
    counts: dict[str | None, int] = {state: count for state, count in rows}
    return BackfillProgressResponse(
        success=counts.get(DagRunState.SUCCESS, 0),
        failed=counts.get(DagRunState.FAILED, 0),
        total=sum(counts.values()),
    )

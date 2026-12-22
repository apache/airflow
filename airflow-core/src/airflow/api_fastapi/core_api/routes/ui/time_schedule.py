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

from collections.abc import Generator
from datetime import timedelta
from typing import Annotated

import structlog
from fastapi import Depends, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import false, func, select, true, tuple_
from sqlalchemy.orm import load_only
from sqlalchemy.sql import Select, Subquery

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep, apply_filters_to_select
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    QueryDagIdPatternSearch,
    QueryDagRunRunTypesFilter,
    QueryDagRunStateFilter,
    QueryPausedFilter,
    QueryTagsFilter,
    QueryTeamsFilter,
    RangeFilter,
    datetime_range_filter_factory,
    filter_param_factory,
    float_range_filter_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.ui.time_schedule import TimeScheduleBatch, TimeScheduleItem
from airflow.api_fastapi.core_api.security import ReadableDagsFilterDep, requires_access_dag
from airflow.models import DagModel, DagRun
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import get_dialect_name
from airflow.utils.state import DagRunState

time_schedule_router = AirflowRouter(prefix="/time-schedule", tags=["Time Schedule"])

log = structlog.get_logger(__name__)
_RUN_BATCH_SIZE = 200


def _build_run_item(dag_run: DagRun, *, dag_display_name: str) -> TimeScheduleItem:
    start_date = dag_run.start_date or dag_run.run_after
    duration_ms = (dag_run.duration or 0) * 1000
    end_date = dag_run.end_date or start_date + timedelta(milliseconds=duration_ms)
    return TimeScheduleItem(
        dag_id=dag_run.dag_id,
        dag_run_id=dag_run.run_id,
        duration_ms=duration_ms,
        end_date=end_date,
        dag_display_name=dag_display_name,
        start_date=start_date,
        state=dag_run.state or DagRunState.QUEUED,
    )


def _build_ranked_runs_query(dags: Subquery, runs: Select, *, limit: int, session: SessionDep) -> Subquery:
    """Rank matching runs within each Dag, with the latest run first."""
    if get_dialect_name(session) != "sqlite":
        # Bound the input to the window function using the (dag_id, run_after) index.
        recent = (
            runs.where(DagRun.dag_id == dags.c.dag_id)
            .order_by(DagRun.run_after.desc(), DagRun.id.desc())
            .limit(limit + 1)
            .lateral()
        )
        candidates = select(recent).select_from(dags).join(recent, true()).subquery()
    else:
        candidates = runs.join(dags, DagRun.dag_id == dags.c.dag_id).subquery()

    return select(
        candidates.c.id,
        func.row_number()
        .over(
            partition_by=candidates.c.dag_id,
            order_by=(candidates.c.run_after.desc(), candidates.c.id.desc()),
        )
        .label("run_rank"),
    ).subquery()


@time_schedule_router.get(
    "",
    response_class=StreamingResponse,
    response_model=TimeScheduleBatch,
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
    responses={
        200: {
            "content": {"application/x-ndjson": {"schema": {"type": "string"}}},
            "description": "NDJSON stream of Time Schedule runs",
        }
    },
)
def get_time_schedule_stream(
    session: SessionDep,
    tags: QueryTagsFilter,
    teams: QueryTeamsFilter,
    dag_id_pattern: QueryDagIdPatternSearch,
    run_type: QueryDagRunRunTypesFilter,
    state: QueryDagRunStateFilter,
    readable_dags_filter: ReadableDagsFilterDep,
    paused: QueryPausedFilter,
    run_after: Annotated[RangeFilter, Depends(datetime_range_filter_factory("run_after", DagRun))],
    start_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("start_date", DagRun))],
    duration_range: Annotated[RangeFilter, Depends(float_range_filter_factory("duration", DagRun))],
    timetable_type: Annotated[
        FilterParam[list[str] | None],
        Depends(filter_param_factory(DagModel.timetable_type, list[str], FilterOptionEnum.IN)),
    ],
    limit: Annotated[int, Query(ge=1, le=5000)] = 200,
) -> StreamingResponse:
    """Stream matching runs in rounds, starting with the latest run from each Dag."""
    dag_query = apply_filters_to_select(
        statement=select(DagModel).where(DagModel.is_stale == false()),
        filters=[dag_id_pattern, tags, teams, timetable_type, readable_dags_filter, paused],
    )
    dags = dag_query.with_only_columns(DagModel.dag_id).distinct().subquery()
    runs = apply_filters_to_select(
        statement=select(DagRun.id, DagRun.dag_id, DagRun.run_after),
        filters=[run_after, start_date_range, duration_range, run_type, state],
    )
    ranked = _build_ranked_runs_query(dags, runs, limit=limit, session=session)
    query = (
        select(DagRun, DagModel, ranked.c.run_rank)
        .options(
            load_only(
                DagRun.id,
                DagRun.dag_id,
                DagRun.run_id,
                DagRun.run_after,
                DagRun.start_date,
                DagRun.end_date,
                DagRun.state,
            ),
            load_only(DagModel.dag_id, DagModel._dag_display_property_value),
        )
        .join(DagModel, DagModel.dag_id == DagRun.dag_id)
        .join(ranked, ranked.c.id == DagRun.id)
        .order_by(ranked.c.run_rank, DagRun.run_after.desc(), DagRun.id.desc())
    )

    def _generate() -> Generator[str, None, None]:
        remaining = limit
        page = query
        try:
            while remaining:
                size = min(remaining, _RUN_BATCH_SIZE)
                # Read one extra row to detect truncation without counting the entire history.
                with create_session(scoped=False) as batch_session:
                    rows = batch_session.execute(page.limit(size + 1)).all()
                    items = [
                        _build_run_item(run, dag_display_name=dag.dag_display_name)
                        for run, dag, _ in rows[:size]
                    ]
                    has_more = len(rows) > size
                    if has_more and remaining > size:
                        last_run, _, last_rank = rows[size - 1]
                        # Negate the ascending rank so all three cursor fields compare in descending order.
                        page = query.where(
                            tuple_(-ranked.c.run_rank, DagRun.run_after, DagRun.id)
                            < tuple_(-last_rank, last_run.run_after, last_run.id)
                        )
                if items:
                    yield TimeScheduleBatch(type="batch", items=items).model_dump_json() + "\n"
                remaining -= len(items)
                if not has_more or not remaining:
                    yield TimeScheduleBatch(type="complete", is_truncated=has_more).model_dump_json() + "\n"
                    return
        except Exception:
            log.exception("Failed to stream Time Schedule runs")
            yield TimeScheduleBatch(type="error").model_dump_json() + "\n"

    return StreamingResponse(content=_generate(), media_type="application/x-ndjson")

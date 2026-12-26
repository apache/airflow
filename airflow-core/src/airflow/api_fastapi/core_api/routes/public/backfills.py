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

import sqlite3
from typing import Annotated, NoReturn

from fastapi import Depends, HTTPException, status
from fastapi.exceptions import RequestValidationError
from pydantic import NonNegativeInt
from sqlalchemy import select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import joinedload

from airflow._shared.timezones import timezone
from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagDetails
from airflow.api_fastapi.common.dagbag import (
    DagBagDep,
    get_latest_version_of_dag,
    resolve_run_on_latest_version,
)
from airflow.api_fastapi.common.db.common import (
    SessionDep,
    paginated_select,
)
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
from airflow.api_fastapi.core_api.datamodels.backfills import (
    BackfillCollectionResponse,
    BackfillDagRunCollectionResponse,
    BackfillPostBody,
    BackfillResponse,
    DryRunBackfillCollectionResponse,
    DryRunBackfillResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import (
    create_openapi_http_exception_doc,
)
from airflow.api_fastapi.core_api.security import (
    BACKFILL_NOT_FOUND,
    GetUserDep,
    ReadableBackfillsFilterDep,
    requires_access_backfill,
)
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.exceptions import DagNotFound, DagRunTypeNotAllowed
from airflow.models import DagModel, DagRun
from airflow.models.backfill import (
    AlreadyRunningBackfill,
    Backfill,
    BackfillDagRun,
    DagNonPeriodicScheduleException,
    InvalidBackfillConf,
    InvalidBackfillDate,
    InvalidBackfillDateRange,
    InvalidBackfillDirection,
    InvalidReprocessBehavior,
    NoBackfillRunsToCreate,
    ReprocessBehavior,
    _create_backfill,
    _do_dry_run,
)
from airflow.utils.sqlalchemy import is_lock_not_available_error
from airflow.utils.state import DagRunState

backfills_router = AirflowRouter(tags=["Backfill"], prefix="/backfills")


def _attach_dag_for_masking(
    backfill: Backfill, dag_bag: DagBagDep, session: SessionDep, dag_id: str | None = None
) -> None:
    if not backfill.dag_run_conf:
        return
    try:
        backfill.dag = get_latest_version_of_dag(dag_bag, dag_id or backfill.dag_id, session)
    except HTTPException as exc:
        if exc.status_code != status.HTTP_404_NOT_FOUND:
            raise
        backfill.dag = None


def _raise_locked_response_or_reraise(e: OperationalError, action: str) -> NoReturn:
    """Map a database lock OperationalError to HTTP 503, or re-raise if not a lock error."""
    if not is_lock_not_available_error(e):
        raise
    detail = (
        f"Backfill {action} could not acquire a database lock because another transaction holds it. "
        "Retry the request."
    )
    if isinstance(e.orig, sqlite3.OperationalError):
        detail += " SQLite does not support concurrent writers; use PostgreSQL or MySQL."
    raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=detail)


@backfills_router.get(
    path="",
    dependencies=[
        Depends(requires_access_backfill(method="GET")),
    ],
)
def list_backfills(
    dag_id: Annotated[FilterParam[str | None], Depends(filter_param_factory(Backfill.dag_id, str | None))],
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["id"], Backfill).dynamic_depends()),
    ],
    start_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("from_date", Backfill))],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("to_date", Backfill))],
    created_at: Annotated[RangeFilter, Depends(datetime_range_filter_factory("created_at", Backfill))],
    completed_at: Annotated[RangeFilter, Depends(datetime_range_filter_factory("completed_at", Backfill))],
    max_active_runs: Annotated[RangeFilter, Depends(int_range_filter_factory("max_active_runs", Backfill))],
    duration_range: Annotated[
        RangeFilter,
        Depends(
            float_range_filter_factory(
                "duration",
                Backfill,
                description="Seconds from creation to completion. Backfills that have not completed "
                "have no duration and never match.",
            )
        ),
    ],
    reprocess_behavior: Annotated[
        FilterParam, Depends(filter_param_factory(Backfill.reprocess_behavior, ReprocessBehavior | None))
    ],
    active: Annotated[
        FilterParam[bool | None],
        Depends(
            filter_param_factory(
                Backfill.completed_at,
                bool | None,
                FilterOptionEnum.IS_NONE,
                "active",
                description="`true` returns backfills that have not completed yet, "
                "`false` returns completed or cancelled ones.",
            )
        ),
    ],
    readable_backfills_filter: ReadableBackfillsFilterDep,
    session: SessionDep,
    dag_bag: DagBagDep,
) -> BackfillCollectionResponse:
    """
    List backfills.

    Leave out `dag_id` to list backfills across all Dags the user can read.
    """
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
    backfills = list(session.scalars(select_stmt))
    for backfill in backfills:
        _attach_dag_for_masking(backfill, dag_bag, session)

    return BackfillCollectionResponse(
        backfills=backfills,
        total_entries=total_entries,
    )


@backfills_router.get(
    path="/{backfill_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_backfill(method="GET")),
    ],
)
def get_backfill(
    backfill_id: NonNegativeInt,
    session: SessionDep,
    dag_bag: DagBagDep,
) -> BackfillResponse:
    backfill = session.scalars(
        select(Backfill).where(Backfill.id == backfill_id).options(joinedload(Backfill.dag_model))
    ).one_or_none()
    if backfill:
        _attach_dag_for_masking(backfill, dag_bag, session)
        return backfill
    raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)


@backfills_router.get(
    path="/{backfill_id}/dag_runs",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_backfill(method="GET")),
    ],
)
def list_backfill_dag_runs(
    backfill_id: NonNegativeInt,
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["id", "sort_ordinal"], BackfillDagRun).dynamic_depends(default="sort_ordinal")),
    ],
    session: SessionDep,
) -> BackfillDagRunCollectionResponse:
    """List Dag runs associated with a backfill, including skipped slots."""
    backfill = session.get(Backfill, backfill_id)
    if not backfill:
        raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)

    select_stmt, total_entries = paginated_select(
        statement=select(BackfillDagRun)
        .where(BackfillDagRun.backfill_id == backfill_id)
        # Load backfill for dag_id; dag_run may be null for skipped slots.
        .options(joinedload(BackfillDagRun.backfill), joinedload(BackfillDagRun.dag_run)),
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    return BackfillDagRunCollectionResponse(
        backfill_dag_runs=list(session.scalars(select_stmt).unique()),
        total_entries=total_entries,
    )


@backfills_router.put(
    path="/{backfill_id}/pause",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
        ]
    ),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_backfill(method="PUT")),
    ],
)
def pause_backfill(backfill_id: NonNegativeInt, session: SessionDep, dag_bag: DagBagDep) -> BackfillResponse:
    b = session.scalars(
        select(Backfill).where(Backfill.id == backfill_id).options(joinedload(Backfill.dag_model))
    ).one_or_none()
    if not b:
        raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)
    if b.completed_at:
        raise HTTPException(status.HTTP_409_CONFLICT, "Backfill is already completed.")
    if b.is_paused is False:
        b.is_paused = True
    _attach_dag_for_masking(b, dag_bag, session)
    return b


@backfills_router.put(
    path="/{backfill_id}/unpause",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
        ]
    ),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_backfill(method="PUT")),
    ],
)
def unpause_backfill(
    backfill_id: NonNegativeInt, session: SessionDep, dag_bag: DagBagDep
) -> BackfillResponse:
    b = session.scalars(
        select(Backfill).where(Backfill.id == backfill_id).options(joinedload(Backfill.dag_model))
    ).one_or_none()
    if not b:
        raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)
    if b.completed_at:
        raise HTTPException(status.HTTP_409_CONFLICT, "Backfill is already completed.")
    if b.is_paused:
        b.is_paused = False
    _attach_dag_for_masking(b, dag_bag, session)
    return b


@backfills_router.put(
    path="/{backfill_id}/cancel",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
        ]
    ),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_backfill(method="PUT")),
    ],
)
def cancel_backfill(backfill_id: NonNegativeInt, session: SessionDep, dag_bag: DagBagDep) -> BackfillResponse:
    b = session.scalars(
        select(Backfill).where(Backfill.id == backfill_id).options(joinedload(Backfill.dag_model))
    ).one_or_none()
    if not b:
        raise HTTPException(status.HTTP_404_NOT_FOUND, BACKFILL_NOT_FOUND)
    if b.completed_at is not None:
        raise HTTPException(status.HTTP_409_CONFLICT, "Backfill is already completed.")

    # first, pause, and commit immediately to ensure no other dag runs are started
    if not b.is_paused:
        b.is_paused = True
        session.commit()  # ensure no new runs started

    query = (
        update(DagRun)
        .where(
            DagRun.id.in_(
                select(
                    BackfillDagRun.dag_run_id,
                ).where(
                    BackfillDagRun.backfill_id == b.id,
                ),
            ),
            DagRun.state == DagRunState.QUEUED,
        )
        .values(state=DagRunState.FAILED)
        .execution_options(synchronize_session=False)
    )
    session.execute(query)
    session.commit()  # this will fail all the queued dag runs in this backfill

    # this is in separate transaction just to avoid potential conflicts
    session.refresh(b)
    b.completed_at = timezone.utcnow()
    _attach_dag_for_masking(b, dag_bag, session)
    return b


@backfills_router.post(
    path="",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
            status.HTTP_503_SERVICE_UNAVAILABLE,
        ]
    ),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_backfill(method="POST")),
    ],
)
def create_backfill(
    backfill_request: BackfillPostBody,
    user: GetUserDep,
    session: SessionDep,
    dag_bag: DagBagDep,
) -> BackfillResponse:
    from_date = timezone.coerce_datetime(backfill_request.from_date)
    to_date = timezone.coerce_datetime(backfill_request.to_date)
    resolved_run_on_latest = resolve_run_on_latest_version(
        backfill_request.run_on_latest_version,
        backfill_request.dag_id,
        session,
        fallback=True,
    )
    if backfill_request.drain_dag and not get_auth_manager().is_authorized_dag(
        method="PUT",
        details=DagDetails(
            id=backfill_request.dag_id,
            team_name=DagModel.get_team_name(backfill_request.dag_id, session=session),
        ),
        user=user,
    ):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            f"Draining requires permission to edit Dag: {backfill_request.dag_id}",
        )
    try:
        backfill_obj = _create_backfill(
            dag_id=backfill_request.dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=backfill_request.max_active_runs,
            reverse=backfill_request.run_backwards,
            dag_run_conf=backfill_request.dag_run_conf,
            triggering_user_name=user.get_display_name(),
            reprocess_behavior=backfill_request.reprocess_behavior,
            run_on_latest_version=resolved_run_on_latest,
            drain_dag=backfill_request.drain_dag,
        )
        _attach_dag_for_masking(backfill_obj, dag_bag, session, backfill_request.dag_id)
        return BackfillResponse.model_validate(backfill_obj)
    except OperationalError as e:
        _raise_locked_response_or_reraise(e, "creation")

    except AlreadyRunningBackfill:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"There is already a running backfill for dag {backfill_request.dag_id}",
        )

    except DagNotFound:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Could not find dag {backfill_request.dag_id}",
        )
    except DagRunTypeNotAllowed as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e),
        )
    except (
        InvalidReprocessBehavior,
        InvalidBackfillDirection,
        DagNonPeriodicScheduleException,
        InvalidBackfillDate,
        InvalidBackfillDateRange,
        InvalidBackfillConf,
        NoBackfillRunsToCreate,
    ) as e:
        raise RequestValidationError(str(e))


@backfills_router.post(
    path="/dry_run",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
            status.HTTP_503_SERVICE_UNAVAILABLE,
        ]
    ),
    dependencies=[
        Depends(requires_access_backfill(method="POST")),
    ],
)
def create_backfill_dry_run(
    body: BackfillPostBody,
    session: SessionDep,
) -> DryRunBackfillCollectionResponse:
    from_date = timezone.coerce_datetime(body.from_date)
    to_date = timezone.coerce_datetime(body.to_date)

    try:
        backfills_dry_run = _do_dry_run(
            dag_id=body.dag_id,
            from_date=from_date,
            to_date=to_date,
            reverse=body.run_backwards,
            reprocess_behavior=body.reprocess_behavior,
            dag_run_conf=body.dag_run_conf,
            session=session,
        )
        backfills = [
            DryRunBackfillResponse(
                logical_date=d.logical_date,
                partition_key=d.partition_key,
                partition_date=d.partition_date,
            )
            for d in backfills_dry_run
        ]
        return DryRunBackfillCollectionResponse(backfills=backfills, total_entries=len(backfills))
    except OperationalError as e:
        _raise_locked_response_or_reraise(e, "dry-run")
    except DagNotFound:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Could not find dag {body.dag_id}",
        )
    except DagRunTypeNotAllowed as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e),
        )

    except (
        InvalidReprocessBehavior,
        InvalidBackfillDirection,
        DagNonPeriodicScheduleException,
        InvalidBackfillDate,
        InvalidBackfillDateRange,
        InvalidBackfillConf,
    ) as e:
        raise RequestValidationError(str(e))

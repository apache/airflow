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

import json
import logging
from typing import Annotated

from anyio.to_thread import run_sync
from cadwyn import VersionedAPIRouter
from fastapi import HTTPException, Query, status
from sqlalchemy import String, cast, func, select
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import joinedload, selectinload

from airflow.api.common.trigger_dag import trigger_dag
from airflow.api_fastapi.common.dagbag import DagBagDep, get_dag_for_run, resolve_run_on_latest_version
from airflow.api_fastapi.common.db.common import AsyncSessionDep, SessionDep
from airflow.api_fastapi.common.types import UtcDateTime
from airflow.api_fastapi.compat import HTTP_422_UNPROCESSABLE_CONTENT
from airflow.api_fastapi.execution_api.datamodels.dagrun import DagRunStateResponse, TriggerDAGRunPayload
from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun
from airflow.api_fastapi.execution_api.datamodels.token import TIToken
from airflow.api_fastapi.execution_api.security import (
    CurrentTIToken,
    DagInGrantedBundle,
    ExecutionAPIRoute,
    ExecutionOrDagParseToken,
)
from airflow.configuration import conf
from airflow.exceptions import DagNotPartitionedError, DagRunAlreadyExists, InvalidPartitionKeyError
from airflow.models.asset import AssetEvent, association_table as dagrun_events
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun as DagRunModel, DagRunNote
from airflow.models.taskinstance import TaskInstance
from airflow.models.team import dag_bundle_team_association_table
from airflow.utils.session import create_session_async
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

router = VersionedAPIRouter(route_class=ExecutionAPIRoute)

log = logging.getLogger(__name__)


@router.only_exists_in_older_versions
@router.get("/{dag_id}/previous")
def get_previous_dagrun_compat(
    dag_id: str,
    logical_date: UtcDateTime,
    session: SessionDep,
    state: DagRunState | None = None,
):
    """
    Redirect old previous dag run request to the new endpoint.

    This endpoint must be put before ``get_dag_run`` so not to be shadowed.
    Newer client versions would not see this endpoint, and be routed to
    ``get_dag_run`` below instead.
    """
    return get_previous_dagrun(dag_id, logical_date, session, state)


@router.get(
    "/{dag_id}/{run_id}",
    responses={status.HTTP_404_NOT_FOUND: {"description": "Dag run not found"}},
)
async def get_dag_run(dag_id: str, run_id: str) -> DagRun:
    """Get detail of a Dag run."""
    statement = (
        select(
            DagRunModel.id,
            DagRunNote.content.label("note"),
            select(dagrun_events.c.event_id)
            .where(dagrun_events.c.dag_run_id == DagRunModel.id)
            .exists()
            .label("has_events"),
            DagRunModel.dag_id,
            DagRunModel.run_id,
            DagRunModel.logical_date,
            DagRunModel.data_interval_start,
            DagRunModel.data_interval_end,
            DagRunModel.run_after,
            DagRunModel.start_date,
            DagRunModel.end_date,
            DagRunModel.clear_number,
            DagRunModel.run_type,
            DagRunModel._state.label("state"),
            cast(DagRunModel.conf, String).label("conf"),
            DagRunModel.triggering_user_name,
            DagRunModel.partition_key,
            DagRunModel.partition_date,
        )
        .outerjoin(DagRunNote, DagRunNote.dag_run_id == DagRunModel.id)
        .where(DagRunModel.dag_id == dag_id, DagRunModel.run_id == run_id)
    )
    if conf.getboolean("core", "multi_team"):
        statement = (
            statement.add_columns(dag_bundle_team_association_table.c.team_name)
            .outerjoin(DagModel, DagModel.dag_id == DagRunModel.dag_id)
            .outerjoin(
                dag_bundle_team_association_table,
                dag_bundle_team_association_table.c.dag_bundle_name == DagModel.bundle_name,
            )
        )

    async with create_session_async() as session:
        row = (await session.execute(statement)).mappings().one_or_none()
        events = []
        if row is not None and row["has_events"]:
            events = (
                await session.scalars(
                    select(AssetEvent)
                    .join(dagrun_events, dagrun_events.c.event_id == AssetEvent.id)
                    .where(dagrun_events.c.dag_run_id == row["id"])
                    .options(joinedload(AssetEvent.asset), selectinload(AssetEvent.source_aliases))
                )
            ).all()
    if row is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Dag run with dag_id '{dag_id}' and run_id '{run_id}' was not found",
            },
        )
    values = dict(row, consumed_asset_events=events)
    del values["id"], values["has_events"]
    if (conf_text := values["conf"]) is not None:
        values["conf"] = await _decode_dag_run_conf(conf_text)
    return DagRun.model_validate(values)


async def _decode_dag_run_conf(conf_text: str) -> object:
    if len(conf_text) > 64 * 1024:
        return await run_sync(json.loads, conf_text)
    return json.loads(conf_text)


@router.post(
    "/{dag_id}/{run_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Dag has import errors or the run type is not allowed"},
        status.HTTP_404_NOT_FOUND: {"description": "Dag not found for the given dag_id"},
        status.HTTP_409_CONFLICT: {"description": "Dag run already exists for the given dag_id"},
        HTTP_422_UNPROCESSABLE_CONTENT: {"description": "Invalid payload"},
    },
)
def trigger_dag_run(
    dag_id: str,
    run_id: str,
    payload: TriggerDAGRunPayload,
    session: SessionDep,
    token: TIToken = CurrentTIToken,
) -> None:
    """Trigger a Dag run."""
    dm = session.scalar(select(DagModel).where(~DagModel.is_stale, DagModel.dag_id == dag_id).limit(1))
    if not dm:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={"reason": "not_found", "message": f"Dag with dag_id: '{dag_id}' not found"},
        )

    if dm.has_import_errors:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "import_errors",
                "message": f"Dag with dag_id '{dag_id}' has import errors and cannot be triggered",
            },
        )

    if dm.allowed_run_types is not None and DagRunType.OPERATOR_TRIGGERED not in dm.allowed_run_types:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "denied_run_type",
                "message": f"Dag with dag_id '{dag_id}' does not allow operator-triggered runs",
            },
        )

    # Inherit triggering_user_name from the calling task's DagRun so chains of
    # TriggerDagRunOperator preserve the original human user across child runs.
    parent_ti = session.get(TaskInstance, token.id)
    triggering_user_name = parent_ti.dag_run.triggering_user_name if parent_ti else None

    try:
        trigger_dag(
            dag_id=dag_id,
            run_id=run_id,
            run_type=DagRunType.OPERATOR_TRIGGERED,
            conf=payload.conf,
            logical_date=payload.logical_date,
            run_after=payload.run_after,
            triggered_by=DagRunTriggeredByType.OPERATOR,
            triggering_user_name=triggering_user_name,
            replace_microseconds=False,
            partition_key=payload.partition_key,
            note=payload.note,
            session=session,
        )
    except DagRunAlreadyExists:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            detail={
                "reason": "already_exists",
                "message": f"A run already exists for Dag '{dag_id}' with run_id '{run_id}'",
            },
        )
    except DagNotPartitionedError as e:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail={"reason": "not_partitioned", "message": str(e)},
        )
    except InvalidPartitionKeyError as e:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail={"reason": "invalid_partition_key", "message": str(e)},
        ) from e
    except ValueError as e:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "value_error",
                "message": str(e),
            },
        ) from e


@router.post(
    "/{dag_id}/{run_id}/clear",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Dag has import errors and cannot be triggered"},
        status.HTTP_404_NOT_FOUND: {"description": "Dag not found for the given dag_id"},
        HTTP_422_UNPROCESSABLE_CONTENT: {"description": "Invalid payload"},
    },
)
def clear_dag_run(
    dag_id: str,
    run_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
) -> None:
    """Clear a Dag run."""
    dm = session.scalar(select(DagModel).where(~DagModel.is_stale, DagModel.dag_id == dag_id).limit(1))
    if not dm:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={"reason": "not_found", "message": f"Dag with dag_id: '{dag_id}' not found"},
        )

    if dm.has_import_errors:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "import_errors",
                "message": f"Dag with dag_id '{dag_id}' has import errors and cannot be triggered",
            },
        )

    dag_run = session.scalar(
        select(DagRunModel).where(DagRunModel.dag_id == dag_id, DagRunModel.run_id == run_id)
    )
    if dag_run is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={"reason": "not_found", "message": f"Dag run with run_id: '{run_id}' not found"},
        )
    dag = get_dag_for_run(dag_bag, dag_run=dag_run, session=session)

    resolved_run_on_latest = resolve_run_on_latest_version(None, dag_id, session)
    dag.clear(run_id=run_id, run_on_latest_version=resolved_run_on_latest)


@router.get(
    "/{dag_id}/{run_id}/state",
    responses={status.HTTP_404_NOT_FOUND: {"description": "Dag run not found"}},
)
async def get_dagrun_state(
    dag_id: str,
    run_id: str,
    session: AsyncSessionDep,
) -> DagRunStateResponse:
    """Get a Dag run State."""
    try:
        state: DagRunState = (
            await session.scalars(
                select(DagRunModel.state).where(DagRunModel.dag_id == dag_id, DagRunModel.run_id == run_id)
            )
        ).one()
    except NoResultFound:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Dag run with dag_id '{dag_id}' and run_id '{run_id}' was not found",
            },
        )
    return DagRunStateResponse(state=state)


@router.get("/count", status_code=status.HTTP_200_OK)
async def get_dr_count(
    dag_id: str,
    session: AsyncSessionDep,
    logical_dates: Annotated[list[UtcDateTime] | None, Query()] = None,
    run_ids: Annotated[list[str] | None, Query()] = None,
    states: Annotated[list[str] | None, Query()] = None,
) -> int:
    """Get the count of Dag runs matching the given criteria."""
    stmt = select(func.count()).select_from(DagRunModel).where(DagRunModel.dag_id == dag_id)
    if logical_dates:
        stmt = stmt.where(DagRunModel.logical_date.in_(logical_dates))
    if run_ids:
        stmt = stmt.where(DagRunModel.run_id.in_(run_ids))
    if states:
        stmt = stmt.where(DagRunModel.state.in_(states))
    return (await session.scalar(stmt)) or 0


@router.get(
    "/previous",
    status_code=status.HTTP_200_OK,
    dependencies=[ExecutionOrDagParseToken, DagInGrantedBundle],
)
def get_previous_dagrun(
    dag_id: str,
    logical_date: UtcDateTime,
    session: SessionDep,
    state: Annotated[DagRunState | None, Query()] = None,
) -> DagRun | None:
    """Get the previous Dag run before the given logical date, optionally filtered by state."""
    stmt = (
        select(DagRunModel)
        .where(DagRunModel.dag_id == dag_id, DagRunModel.logical_date < logical_date)
        .order_by(DagRunModel.logical_date.desc())
        .limit(1)
    )
    if state:
        stmt = stmt.where(DagRunModel.state == state)
    if not (dag_run := session.scalar(stmt)):
        return None
    return DagRun.model_validate(dag_run)

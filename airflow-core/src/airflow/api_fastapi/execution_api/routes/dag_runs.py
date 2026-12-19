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

import hashlib
import json
import logging
import re
import sqlite3
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from cadwyn import VersionedAPIRouter
from fastapi import HTTPException, Query, status
from fastapi.responses import JSONResponse, Response
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, NoResultFound
from sqlalchemy.orm import Session, joinedload

from airflow._shared.timezones import timezone
from airflow.api.common.trigger_dag import trigger_dag
from airflow.api_fastapi.common.dagbag import DagBagDep, resolve_run_on_latest_version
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
from airflow.api_fastapi.execution_api.services.dag_runs import get_dag_run_for_context
from airflow.exceptions import DagNotPartitionedError, DagRunAlreadyExists, InvalidPartitionKeyError
from airflow.models.dag import DagModel
from airflow.models.dag_run_operation import DAG_RUN_OPERATION_RETENTION, DagRunOperation
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun as DagRunModel
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

router = VersionedAPIRouter(route_class=ExecutionAPIRoute)

log = logging.getLogger(__name__)


class _DagRunClearError(Exception):
    def __init__(
        self, reason: Literal["not_found", "import_errors", "serialized_not_found"], message: str
    ) -> None:
        super().__init__(message)
        self.reason = reason


def _build_clear_http_exception(error: _DagRunClearError) -> HTTPException:
    if error.reason == "serialized_not_found":
        return HTTPException(status.HTTP_404_NOT_FOUND, detail=str(error))
    return HTTPException(
        status.HTTP_400_BAD_REQUEST if error.reason == "import_errors" else status.HTTP_404_NOT_FOUND,
        detail={"reason": error.reason, "message": str(error)},
    )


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
def get_dag_run(dag_id: str, run_id: str, session: SessionDep) -> DagRun:
    """Get detail of a Dag run."""
    dr = get_dag_run_for_context(dag_id, run_id, joinedload(DagRunModel.dag_run_note), session=session)
    if dr is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Dag run with dag_id '{dag_id}' and run_id '{run_id}' was not found",
            },
        )
    return DagRun.model_validate(dr)


@router.post(
    "/{dag_id}/{run_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    response_model=None,
    responses={
        status.HTTP_400_BAD_REQUEST: {"description": "Dag has import errors or the run type is not allowed"},
        status.HTTP_404_NOT_FOUND: {"description": "Dag not found for the given dag_id"},
        status.HTTP_409_CONFLICT: {"description": "Dag run already exists for the given dag_id"},
        status.HTTP_410_GONE: {"description": "The operation ID has expired"},
        HTTP_422_UNPROCESSABLE_CONTENT: {"description": "Invalid payload"},
    },
)
def trigger_dag_run(
    dag_id: str,
    run_id: str,
    payload: TriggerDAGRunPayload,
    session: SessionDep,
    dag_bag: DagBagDep,
    token: TIToken = CurrentTIToken,
) -> Response:
    """Trigger a Dag run."""
    operation = None
    if payload.operation_id is not None:
        now = timezone.utcnow()
        if payload.operation_id.version != 7:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, detail="Operation ID must be a UUIDv7")
        issued_at = datetime.fromtimestamp((payload.operation_id.int >> 80) / 1000, tz=UTC)
        if issued_at > now + timedelta(minutes=5):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, detail="Operation ID timestamp is in the future")
        if issued_at + DAG_RUN_OPERATION_RETENTION <= now:
            raise HTTPException(status.HTTP_410_GONE, detail="Operation ID has expired")
        request_hash = hashlib.sha256(
            json.dumps(
                [str(token.id), dag_id, run_id, payload.model_dump(mode="json", exclude={"operation_id"})],
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        connection = session.connection()
        # SQLite otherwise releases an outermost SAVEPOINT as a commit before the Dag run is changed.
        if connection.dialect.name == "sqlite" and not getattr(
            connection.connection.driver_connection, "in_transaction", False
        ):
            connection.exec_driver_sql("BEGIN")
        try:
            with session.begin_nested():
                operation = DagRunOperation(
                    id=payload.operation_id,
                    request_hash=request_hash,
                    status_code=204,
                    created_at=max(now, issued_at),
                )
                session.add(operation)
                session.flush()
        except IntegrityError:
            operation = session.get(DagRunOperation, payload.operation_id)
            if operation is None:
                raise
            if operation.request_hash != request_hash:
                raise HTTPException(
                    status.HTTP_409_CONFLICT, detail="Operation ID was reused with a different request"
                )
            if operation.status_code != 204:
                return JSONResponse(
                    status_code=operation.status_code,
                    content={"detail": operation.response_detail},
                )
            return Response(status_code=204)
        if issued_at + DAG_RUN_OPERATION_RETENTION <= timezone.utcnow():
            raise HTTPException(status.HTTP_410_GONE, detail="Operation ID has expired")

    try:
        if operation is None:
            _execute_trigger(dag_id, run_id, payload, dag_bag, token, False, session=session)
        else:
            with session.begin_nested():
                _execute_trigger(dag_id, run_id, payload, dag_bag, token, True, session=session)
    except HTTPException as e:
        if operation is None or e.status_code >= 500:
            raise
        operation.status_code = e.status_code
        operation.response_detail = e.detail
        return JSONResponse(status_code=e.status_code, content={"detail": e.detail}, headers=e.headers)
    return Response(status_code=204)


def _execute_trigger(
    dag_id: str,
    run_id: str,
    payload: TriggerDAGRunPayload,
    dag_bag: DBDagBag,
    token: TIToken,
    idempotent: bool,
    *,
    session: Session,
) -> None:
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
        with session.begin_nested():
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
    except (DagRunAlreadyExists, IntegrityError) as e:
        if isinstance(e, IntegrityError) and not _is_dag_run_id_conflict(e):
            raise
        if idempotent and payload.reset_dag_run:
            try:
                _clear_dag_run(dag_id, run_id, dag_bag, session=session)
            except (_DagRunClearError, HTTPException) as e:
                error = _build_clear_http_exception(e) if isinstance(e, _DagRunClearError) else e
                raise HTTPException(
                    status_code=error.status_code,
                    detail={"reason": "dag_run_clear_failed", "server_detail": error.detail},
                ) from e
            return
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


def _is_dag_run_id_conflict(error: IntegrityError) -> bool:
    original = error.orig
    if original is None:
        return False
    if getattr(getattr(original, "diag", None), "constraint_name", None) == "dag_run_dag_id_run_id_key":
        return True
    if getattr(original, "sqlite_errorcode", None) == sqlite3.SQLITE_CONSTRAINT_UNIQUE:
        return str(original) == "UNIQUE constraint failed: dag_run.dag_id, dag_run.run_id"
    return bool(
        original.args
        and original.args[0] == 1062
        and re.search(r"(?:^|[.'])dag_run_dag_id_run_id_key'", str(original))
    )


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
    try:
        _clear_dag_run(dag_id, run_id, dag_bag, session=session)
    except _DagRunClearError as e:
        raise _build_clear_http_exception(e) from e


def _clear_dag_run(dag_id: str, run_id: str, dag_bag: DBDagBag, *, session: Session) -> None:
    dm = session.scalar(select(DagModel).where(~DagModel.is_stale, DagModel.dag_id == dag_id).limit(1))
    if not dm:
        raise _DagRunClearError("not_found", f"Dag with dag_id: '{dag_id}' not found")

    if dm.has_import_errors:
        raise _DagRunClearError(
            "import_errors", f"Dag with dag_id '{dag_id}' has import errors and cannot be triggered"
        )

    dag_run = session.scalar(
        select(DagRunModel).where(DagRunModel.dag_id == dag_id, DagRunModel.run_id == run_id)
    )
    if dag_run is None:
        raise _DagRunClearError("not_found", f"Dag run with run_id: '{run_id}' not found")
    dag = dag_bag.get_dag_for_run(dag_run, session=session)
    if not dag:
        raise _DagRunClearError("serialized_not_found", f"The Dag with ID: `{dag_id}` was not found")

    resolved_run_on_latest = resolve_run_on_latest_version(None, dag_id, session)
    dag.clear(run_id=run_id, run_on_latest_version=resolved_run_on_latest, session=session)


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

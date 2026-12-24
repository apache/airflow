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

from typing import TYPE_CHECKING, Annotated, Any, cast
from uuid import UUID

import uuid6
from cadwyn import VersionedAPIRouter
from fastapi import Body, HTTPException, Response, Security, status
from sqlalchemy import select, update

from airflow._shared.timezones import timezone
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.execution_api.datamodels.callback import (
    CallbackRunResponse,
    CallbackTerminalStatePayload,
)
from airflow.api_fastapi.execution_api.datamodels.token import ExecutionToken
from airflow.api_fastapi.execution_api.deps import DepContainer
from airflow.api_fastapi.execution_api.security import (
    CurrentExecutionToken,
    ExecutionAPIRoute,
    issue_execution_token,
    require_auth,
)
from airflow.api_fastapi.execution_api.versions.v2027_02_28 import AddCallbackAttemptTracking
from airflow.models.callback import Callback
from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from sqlalchemy.engine import CursorResult

router = VersionedAPIRouter(
    route_class=ExecutionAPIRoute,
    dependencies=[
        Security(require_auth, scopes=["cb:self"]),
    ],
)


def _callback_not_found(callback_id: UUID) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail={
            "reason": "not_found",
            "message": f"Callback {callback_id} not found",
        },
    )


def _parse_token_attempt_id(
    callback_id: UUID,
    token: ExecutionToken,
    *,
    required: bool,
) -> UUID | None:
    raw_attempt_id = getattr(token.claims, "attempt_id", None)
    if raw_attempt_id is None:
        if required:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "reason": "missing_attempt_id",
                    "message": f"Token for callback {callback_id} is missing an attempt_id claim.",
                },
            )
        return None
    try:
        return raw_attempt_id if isinstance(raw_attempt_id, UUID) else UUID(str(raw_attempt_id))
    except ValueError as err:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "invalid_attempt_id",
                "message": f"Token for callback {callback_id} carries an invalid attempt_id.",
            },
        ) from err


@router.patch(
    "/{callback_id}/run",
    status_code=status.HTTP_200_OK,
    response_model=CallbackRunResponse,
    dependencies=[Security(require_auth, scopes=["token:callback"])],
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_404_NOT_FOUND, "Callback not found"),
            (status.HTTP_409_CONFLICT, "The callback token was already exchanged"),
        ]
    ),
)
def run_callback(
    callback_id: UUID,
    response: Response,
    session: SessionDep,
    services=DepContainer,
) -> CallbackRunResponse:
    """Exchange a single-use callback token for a short-lived execution token."""
    attempt_id = uuid6.uuid7()
    now = timezone.utcnow()
    reports_start = AddCallbackAttemptTracking.is_applied

    result = cast(
        "CursorResult",
        session.execute(
            update(Callback)
            .where(Callback.id == callback_id, Callback.state == CallbackState.QUEUED)
            .values(
                state=CallbackState.RUNNING,
                attempt_id=attempt_id,
                attempt_number=Callback.attempt_number + 1,
                running_at=now,
                started_at=None,
                reports_start=reports_start,
            )
            .execution_options(synchronize_session=False)
        ),
    )
    if not result.rowcount:
        row = session.execute(select(Callback.state).where(Callback.id == callback_id)).one_or_none()
        if row is None:
            raise _callback_not_found(callback_id)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "invalid_state",
                "message": (
                    f"Callback {callback_id} is in state {row.state}; its token can only be "
                    "exchanged once while QUEUED."
                ),
                "previous_state": row.state,
            },
        )

    issue_execution_token(
        services,
        response,
        sub=str(callback_id),
        extra_claims={"attempt_id": str(attempt_id)},
    )
    return CallbackRunResponse(attempt_id=attempt_id)


@router.patch(
    "/{callback_id}/start",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_404_NOT_FOUND, "Callback not found"),
            (status.HTTP_409_CONFLICT, "The callback is not running for this attempt"),
        ]
    ),
)
def start_callback(
    callback_id: UUID,
    session: SessionDep,
    token: ExecutionToken = CurrentExecutionToken,
) -> None:
    """Record that the callback execution subprocess has started for this attempt."""
    token_attempt_id = _parse_token_attempt_id(callback_id, token, required=True)
    now = timezone.utcnow()

    result = cast(
        "CursorResult",
        session.execute(
            update(Callback)
            .where(
                Callback.id == callback_id,
                Callback.state == CallbackState.RUNNING,
                Callback.attempt_id == token_attempt_id,
                Callback.started_at.is_(None),
            )
            .values(started_at=now)
            .execution_options(synchronize_session=False)
        ),
    )
    if not result.rowcount:
        row = session.execute(
            select(Callback.state, Callback.attempt_id, Callback.started_at).where(Callback.id == callback_id)
        ).one_or_none()
        if row is None:
            raise _callback_not_found(callback_id)
        if (
            row.state == CallbackState.RUNNING
            and row.attempt_id == token_attempt_id
            and row.started_at is not None
        ):
            return
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "invalid_state",
                "message": (
                    f"Callback {callback_id} cannot record start in state {row.state} "
                    f"for attempt {token_attempt_id}."
                ),
                "previous_state": row.state,
            },
        )


@router.patch(
    "/{callback_id}/state",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_404_NOT_FOUND, "Callback not found"),
            (status.HTTP_409_CONFLICT, "The callback is not running and is not already in that state"),
        ]
    ),
)
def update_callback_state(
    callback_id: UUID,
    payload: Annotated[CallbackTerminalStatePayload, Body()],
    session: SessionDep,
    token: ExecutionToken = CurrentExecutionToken,
) -> None:
    """Report the final state of a callback that has finished running."""
    reported_state = CallbackState(payload.state)
    token_attempt_id = _parse_token_attempt_id(callback_id, token, required=False)

    values: dict[str, Any] = {"state": reported_state}
    # Written on the idempotent path too: the scheduler may have reached this same terminal state
    # first and stored its own placeholder output.
    if payload.output is not None:
        values["output"] = payload.output

    where_clauses = [
        Callback.id == callback_id,
        Callback.state.in_((CallbackState.RUNNING, reported_state)),
    ]
    if token_attempt_id is not None:
        where_clauses.append(Callback.attempt_id == token_attempt_id)

    result = cast(
        "CursorResult",
        session.execute(
            update(Callback)
            .where(*where_clauses)
            .values(**values)
            .execution_options(synchronize_session=False)
        ),
    )
    if not result.rowcount:
        row = session.execute(select(Callback.state).where(Callback.id == callback_id)).one_or_none()
        if row is None:
            raise _callback_not_found(callback_id)
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "invalid_state",
                "message": (
                    f"Callback {callback_id} is in state {row.state}; a terminal state can only "
                    f"be reported for a RUNNING callback, or for one already in {reported_state}."
                ),
                "previous_state": row.state,
            },
        )

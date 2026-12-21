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

from datetime import timedelta
from typing import TYPE_CHECKING, Annotated, cast
from uuid import UUID

from cadwyn import VersionedAPIRouter
from fastapi import Body, Header, HTTPException, Response, Security, status
from sqlalchemy import update

from airflow._shared.timezones import timezone
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.execution_api.datamodels.callback import (
    CallbackRunPayload,
    CallbackTerminalStatePayload,
)
from airflow.api_fastapi.execution_api.deps import DepContainer
from airflow.api_fastapi.execution_api.security import (
    ExecutionAPIRoute,
    issue_execution_token,
    require_auth,
)
from airflow.configuration import conf
from airflow.executors.workloads.callback import HEARTBEAT_SUPPORTED_KEY
from airflow.models.callback import Callback
from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from sqlalchemy import CursorResult

router = VersionedAPIRouter(
    route_class=ExecutionAPIRoute,
    dependencies=[
        Security(require_auth, scopes=["cb:self"]),
    ],
)


def _get_callback(callback_id: UUID, *, session: SessionDep, for_update: bool = False) -> Callback:
    callback = session.get(Callback, callback_id, with_for_update=for_update, populate_existing=for_update)
    if callback is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Callback {callback_id} not found",
            },
        )
    return callback


def _is_heartbeat_supported(callback: Callback) -> bool:
    """Return whether the scheduler that queued the callback reaps it when its worker goes silent."""
    if callback.heartbeat_supported is not None:
        return callback.heartbeat_supported
    return bool(callback.data.get(HEARTBEAT_SUPPORTED_KEY))


@router.patch(
    "/{callback_id}/run",
    status_code=status.HTTP_204_NO_CONTENT,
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
    body: CallbackRunPayload | None = None,
    prefer: Annotated[str | None, Header()] = None,
) -> None:
    """
    Exchange a single-use callback token for a short-lived execution token.

    An attempt that identifies itself can repeat its own exchange, as when it never got the response,
    and gets a new execution token. Any other exchange of a callback that already started is refused,
    including a second delivery of its workload.

    A worker can request heartbeats with ``Prefer: callback-heartbeat``. When enabled, the response
    returns its heartbeat timeout in seconds in ``Airflow-Callback-Heartbeat-Timeout``.
    """
    callback = _get_callback(callback_id, session=session, for_update=True)
    started_by = body.model_dump(mode="json") if body is not None else None
    heartbeat_timeout = (
        _get_callback_heartbeat_timeout()
        if started_by is not None and prefer == "callback-heartbeat" and _is_heartbeat_supported(callback)
        else None
    )
    if not callback.try_start(
        timezone.utcnow(), started_by=started_by, heartbeat_timeout=heartbeat_timeout, session=session
    ):
        callback = _get_callback(callback_id, session=session, for_update=True)
        if callback.state != CallbackState.RUNNING or started_by is None or callback.started_by != started_by:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "reason": "invalid_state",
                    "message": (
                        f"Callback {callback_id} is in state {callback.state}; its token can only be "
                        "exchanged once while QUEUED."
                    ),
                    "previous_state": callback.state,
                },
            )
        # A retry whose first response was lost repeats the original negotiation.
        if callback.state_deadline is not None:
            heartbeat_timeout = _get_callback_heartbeat_timeout()
            _renew_callback_heartbeat(callback_id, heartbeat_timeout, session=session)
        else:
            heartbeat_timeout = None

    if heartbeat_timeout is not None:
        response.headers["Airflow-Callback-Heartbeat-Timeout"] = str(int(heartbeat_timeout.total_seconds()))
    issue_execution_token(services, response, sub=str(callback_id))


def _get_callback_heartbeat_timeout() -> timedelta:
    return timedelta(seconds=max(1, conf.getint("scheduler", "task_instance_heartbeat_timeout")))


@router.put(
    "/{callback_id}/heartbeat",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Security(require_auth, scopes=["token:execution"])],
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_404_NOT_FOUND, "Callback not found"),
            (status.HTTP_409_CONFLICT, "Callback has no running heartbeat to renew"),
        ]
    ),
)
def heartbeat_callback(callback_id: UUID, session: SessionDep) -> None:
    """Renew the worker heartbeat of a running callback."""
    _renew_callback_heartbeat(callback_id, _get_callback_heartbeat_timeout(), session=session)


def _renew_callback_heartbeat(callback_id: UUID, timeout: timedelta, *, session: SessionDep) -> None:
    renewed = cast(
        "CursorResult",
        session.execute(
            update(Callback)
            .where(
                Callback.id == callback_id,
                Callback.state == CallbackState.RUNNING,
                Callback.state_deadline.is_not(None),
            )
            .values(state_deadline=timezone.utcnow() + timeout)
            .execution_options(synchronize_session=False)
        ),
    )
    if not renewed.rowcount:
        _get_callback(callback_id, session=session)
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail={"reason": "invalid_state"})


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
) -> None:
    """Report the final state of a callback that has finished running."""
    # Accepting the state the row already holds keeps the report idempotent: the SDK client retries
    # a lost response (Client.request defaults to retry=True), and a 409 there makes the supervisor
    # log a failure for an outcome that is correct. Safe to replay because this route issues no
    # token, unlike /run above. The update is conditional because the scheduler can fail a running
    # callback whose heartbeat lapsed at the same moment.
    reported_state = CallbackState(payload.state)
    stmt = (
        update(Callback)
        .where(Callback.id == callback_id, Callback.state.in_((CallbackState.RUNNING, reported_state)))
        .values(state=reported_state, state_deadline=None)
        .execution_options(synchronize_session=False)
    )
    # Written on the idempotent path too: the scheduler may have reached this same terminal state
    # first and stored its own placeholder output.
    if payload.output is not None:
        stmt = stmt.values(output=payload.output)
    if cast("CursorResult", session.execute(stmt)).rowcount:
        return
    callback = _get_callback(callback_id, session=session, for_update=True)
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={
            "reason": "invalid_state",
            "message": (
                f"Callback {callback_id} is in state {callback.state}; a terminal state can only "
                f"be reported for a RUNNING callback, or for one already in {reported_state}."
            ),
            "previous_state": callback.state,
        },
    )

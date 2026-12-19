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

from uuid import UUID

from cadwyn import VersionedAPIRouter
from fastapi import HTTPException, Security, status

from airflow.api_fastapi.common.db.common import AsyncSessionDep
from airflow.api_fastapi.execution_api.datamodels.connection_test import (
    ConnectionTestConnectionResponse,
    ConnectionTestResultBody,
)
from airflow.api_fastapi.execution_api.security import ExecutionAPIRoute, require_auth
from airflow.models.connection_test import (
    ACTIVE_STATES,
    TERMINAL_STATES,
    ConnectionTestRequest,
    ConnectionTestState,
)

router = VersionedAPIRouter(
    route_class=ExecutionAPIRoute,
    dependencies=[
        Security(require_auth, scopes=["ct:self", "token:workload"]),
    ],
)


@router.get(
    "/{connection_test_id}/connection",
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Connection test not found"},
        status.HTTP_409_CONFLICT: {
            "description": "Connection test already in RUNNING or terminal state",
        },
    },
)
async def get_connection_test_connection(
    connection_test_id: UUID,
    session: AsyncSessionDep,
) -> ConnectionTestConnectionResponse:
    """Return the test request's connection data and atomically mark it RUNNING (single-fetch)."""
    ct = await session.get(ConnectionTestRequest, connection_test_id, with_for_update=True)
    if ct is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Connection test {connection_test_id} not found",
            },
        )

    if ct.state not in (ConnectionTestState.PENDING, ConnectionTestState.QUEUED):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "conflict",
                "message": (
                    f"Connection test {connection_test_id} is in state {ct.state}; "
                    "credentials can only be fetched once while PENDING or QUEUED."
                ),
            },
        )

    ct.state = ConnectionTestState.RUNNING

    return ConnectionTestConnectionResponse(
        conn_id=ct.connection_id,
        conn_type=ct.conn_type,
        host=ct.host,
        login=ct.login,
        password=ct.password,
        schema=ct.schema,
        port=ct.port,
        extra=ct.extra,
    )


@router.patch(
    "/{connection_test_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Connection test not found"},
        status.HTTP_409_CONFLICT: {"description": "Connection test already in a terminal state"},
    },
)
async def patch_connection_test(
    connection_test_id: UUID,
    body: ConnectionTestResultBody,
    session: AsyncSessionDep,
) -> None:
    """Update the result of a connection test."""
    ct = await session.get(ConnectionTestRequest, connection_test_id, with_for_update=True)
    if ct is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Connection test {connection_test_id} not found",
            },
        )

    if ct.state in TERMINAL_STATES:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "conflict",
                "message": (f"Connection test {connection_test_id} is already in terminal state: {ct.state}"),
            },
        )
    if ct.state not in ACTIVE_STATES:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "conflict",
                "message": f"Connection test {connection_test_id} is not in an active state: {ct.state}",
            },
        )

    ct.state = body.state
    ct.result_message = body.result_message

    if body.state == ConnectionTestState.SUCCESS and ct.commit_on_success:
        committed = await session.run_sync(
            lambda sync_session: ct.commit_to_connection_table(session=sync_session)
        )
        if not committed:
            ct.state = ConnectionTestState.FAILED
            ct.result_message = (
                f"Connection test succeeded, but connection `{ct.connection_id}` was created or moved to "
                "another team after this test was queued, so the tested values were not saved."
            )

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

import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, status

from airflow.api_fastapi.common.db.common import AsyncSessionDep
from airflow.api_fastapi.common.types import KeyWithoutDotSegments
from airflow.api_fastapi.execution_api.datamodels.connection import ConnectionResponse
from airflow.api_fastapi.execution_api.security import (
    CurrentExecutionToken,
    ExecutionAPIRoute,
    ExecutionOrProcessorSecretsToken,
    get_team_name_dep,
)
from airflow.exceptions import AirflowNotFoundException
from airflow.secrets.resolver import resolve_connection


async def has_connection_access(
    connection_id: Annotated[str, Path(min_length=1)],
    token=CurrentExecutionToken,
) -> bool:
    """Check if the task has access to the connection."""
    log.debug(
        "Checking access for task instance with key '%s' to connection '%s'",
        token.id,
        connection_id,
    )

    # The current version of Airflow does not support true
    # multi-tenancy yet (this is well-documented at
    # https://airflow.apache.org/docs/apache-airflow/stable/security/security_model.html#future-multi-tenancy-isolation),
    # so for now we always return 'True' here.
    # When we introduce true multi-tenancy in the future
    # this would be the place to do add a check.
    return True


router = APIRouter(
    route_class=ExecutionAPIRoute,
    responses={status.HTTP_404_NOT_FOUND: {"description": "Connection not found"}},
    dependencies=[Depends(has_connection_access)],
)

log = logging.getLogger(__name__)


@router.get(
    "/{connection_id:path}",
    dependencies=[ExecutionOrProcessorSecretsToken],
    responses={
        status.HTTP_401_UNAUTHORIZED: {"description": "Unauthorized"},
        status.HTTP_400_BAD_REQUEST: {"description": "A Dag processor token did not name its Dag bundle"},
        status.HTTP_403_FORBIDDEN: {"description": "The caller does not have access to the connection"},
    },
)
async def get_connection(
    connection_id: Annotated[KeyWithoutDotSegments, Path(min_length=1)],
    *,
    session: AsyncSessionDep,
    team_name: Annotated[str | None, Depends(get_team_name_dep)],
) -> ConnectionResponse:
    """Get an Airflow connection."""
    try:
        connection = await resolve_connection(connection_id, team_name=team_name, session=session)
    except AirflowNotFoundException:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Connection with ID {connection_id} not found",
            },
        )
    return ConnectionResponse.model_validate(connection)

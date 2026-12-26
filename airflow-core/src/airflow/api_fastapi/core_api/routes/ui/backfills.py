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

from fastapi import Depends, HTTPException, status
from pydantic import NonNegativeInt
from sqlalchemy import func, select

from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.ui.backfills import BackfillProgressResponse
from airflow.api_fastapi.core_api.openapi.exceptions import (
    create_openapi_http_exception_doc,
)
from airflow.api_fastapi.core_api.security import (
    BACKFILL_NOT_FOUND,
    requires_access_backfill,
)
from airflow.models.backfill import Backfill, BackfillDagRun
from airflow.models.dagrun import DagRun
from airflow.utils.state import DagRunState

backfills_router = AirflowRouter(tags=["Backfill"], prefix="/backfills")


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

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

from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.responses import FileResponse

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep  # noqa: TC001
from airflow.api_fastapi.core_api.security import GetUserDep  # noqa: TC001
from airflow.providers.common.io.plugins._transfer_stats_store import read_entries
from airflow.providers.common.io.plugins._transfer_stats_summary import summarize

PAGE = Path(__file__).parent / "www" / "transfer_stats.html"

app = FastAPI(title="Transfer statistics")


def get_readable_dag_ids(user: GetUserDep) -> set[str]:
    """
    Return the Dags whose XComs the user may read.

    Airflow does not authorize the routes of a plugin app, and core's Dag-filter dependencies
    look up state of the parent app that a mounted app does not have, so the check is made here.
    """
    auth_manager = get_auth_manager()
    if not auth_manager.is_authorized_dag(method="GET", access_entity=DagAccessEntity.XCOM, user=user):
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Forbidden")
    return auth_manager.get_authorized_dag_ids(user=user, method="GET")


@app.get("/", include_in_schema=False)
def page() -> FileResponse:
    return FileResponse(PAGE, media_type="text/html")


@app.get("/api/streams")
def streams(
    readable: Annotated[set[str], Depends(get_readable_dag_ids)],
    session: SessionDep,
    dag_id: str | None = None,
    max_runs: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict[str, Any]:
    dag_ids = readable if dag_id is None else readable & {dag_id}
    entries, truncated = read_entries(session, dag_ids=dag_ids, max_runs=max_runs)
    result, unreadable = summarize(entries)
    return {"streams": result, "truncated": truncated, "unreadable": unreadable}

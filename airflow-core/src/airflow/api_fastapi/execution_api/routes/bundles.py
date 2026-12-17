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

from typing import TYPE_CHECKING, Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Security, status
from sqlalchemy import select

from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.execution_api.datamodels.bundle import BundleManifestResponse
from airflow.api_fastapi.execution_api.datamodels.token import ExecutionToken
from airflow.api_fastapi.execution_api.security import CurrentExecutionToken, require_auth
from airflow.models.callback import Callback
from airflow.models.dag import DagModel
from airflow.models.dag_bundle_manifest import get_bundle_manifests
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance

if TYPE_CHECKING:
    from uuid import UUID

    from sqlalchemy.orm import Session

router = APIRouter()


def _get_pinned_bundle_of_task(token_id: UUID, *, session: Session) -> tuple[str, str | None] | None:
    """Return the bundle name and pinned version of the Dag run of the task instance the token names."""
    row = session.execute(
        select(DagVersion.bundle_name, DagModel.bundle_name, DagRun.bundle_version)
        .select_from(TaskInstance)
        .join(DagRun, (DagRun.dag_id == TaskInstance.dag_id) & (DagRun.run_id == TaskInstance.run_id))
        .join(DagModel, DagModel.dag_id == TaskInstance.dag_id)
        .outerjoin(DagVersion, DagVersion.id == DagRun.created_dag_version_id)
        .where(TaskInstance.id == token_id)
        .execution_options(include_all_attempts=True)
    ).one_or_none()
    if row is None:
        return None
    run_bundle_name, current_bundle_name, bundle_version = row
    return run_bundle_name or current_bundle_name, bundle_version


def check_manifest_request(
    bundle_name: Annotated[str, Path(min_length=1)],
    version: Annotated[str, Path(min_length=1)],
    session: SessionDep,
    token: ExecutionToken = CurrentExecutionToken,
) -> None:
    """
    Admit a task that is pinned to this bundle and version, or a callback of this bundle.

    A callback has no Dag run of its own to pin it, so it is admitted for any version of its bundle.
    """
    pinned = _get_pinned_bundle_of_task(token.id, session=session)
    if pinned is None:
        callback_bundle_name = session.scalar(select(Callback.bundle_name).where(Callback.id == token.id))
        granted = callback_bundle_name is not None and callback_bundle_name == bundle_name
    else:
        granted = pinned == (bundle_name, version)
    if not granted:
        raise HTTPException(status.HTTP_403_FORBIDDEN, detail={"reason": "bundle_version_not_granted"})


def get_published_manifest(bundle_name: str, version: str, *, session: Session) -> BundleManifestResponse:
    """Return the stored manifest of a bundle version, or raise a 404 if it was never published."""
    manifest = get_bundle_manifests([(bundle_name, version)], session=session).get((bundle_name, version))
    if manifest is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": f"Bundle {bundle_name!r} has no published version {version!r}",
            },
        )
    return BundleManifestResponse(manifest=manifest)


@router.get(
    "/{bundle_name:path}/manifests/{version}",
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_403_FORBIDDEN, "The caller is not pinned to this bundle and version"),
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Security(require_auth, scopes=["token:execution"]), Depends(check_manifest_request)],
)
def get_manifest(
    bundle_name: Annotated[str, Path(min_length=1)],
    version: Annotated[str, Path(min_length=1)],
    session: SessionDep,
) -> BundleManifestResponse:
    """Get the manifest of the bundle version a task or callback runs from."""
    return get_published_manifest(bundle_name, version, session=session)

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

from typing import Annotated, Literal

from fastapi import Depends, Query, status
from fastapi.exceptions import HTTPException
from sqlalchemy import select

from airflow.api_fastapi.auth.managers.models.resource_details import AssetDetails, DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep, apply_filters_to_select
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.ui.common import AssetGroupGraphResponse, BaseGraphResponse
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    AuthManagerDep,
    GetUserDep,
    ReadableAssetsFilterDep,
    ReadableDagsFilterDep,
    requires_access_asset,
    requires_access_dag,
)
from airflow.api_fastapi.core_api.services.ui.dependencies import (
    add_asset_watcher_nodes,
    extract_connected_components_for_nodes,
    extract_single_connected_component,
    get_data_dependencies,
    get_scheduling_dependencies,
)
from airflow.models.asset import AssetModel

dependencies_router = AirflowRouter(tags=["Dependencies"])


@dependencies_router.get(
    "/dependencies",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag("GET", DagAccessEntity.DEPENDENCIES))],
)
def get_dependencies(
    session: SessionDep,
    readable_dags_filter: ReadableDagsFilterDep,
    readable_assets_filter: ReadableAssetsFilterDep,
    user: GetUserDep,
    auth_manager: AuthManagerDep,
    node_id: str | None = None,
    dependency_type: Literal["scheduling", "data"] = "scheduling",
) -> BaseGraphResponse:
    """Dependencies graph."""
    # Watchers show on the assets GET /triggers shows them on, gated the same way, but from this request's
    # readable assets: its trigger filter would look up every readable Dag and asset a second time.
    watcher_asset_ids = (
        (readable_assets_filter.value or set())
        if auth_manager.is_authorized_asset(method="GET", details=AssetDetails(id=None), user=user)
        else set()
    )
    if dependency_type == "data":
        if node_id is None or not node_id.startswith("asset:"):
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, "Data dependencies require an asset node_id (e.g., 'asset:123')"
            )

        try:
            asset_id = int(node_id.replace("asset:", ""))
        except ValueError:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, f"Invalid asset node_id: {node_id}")

        data = get_data_dependencies(
            asset_id,
            session,
            readable_dag_ids=readable_dags_filter.value,
            readable_asset_ids=readable_assets_filter.value or set(),
        )
        if not data["nodes"]:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"Asset with id {asset_id} was not found")
        return BaseGraphResponse(
            **add_asset_watcher_nodes(data, readable_asset_ids=watcher_asset_ids, session=session)
        )

    data = get_scheduling_dependencies(
        session,
        readable_dag_ids=readable_dags_filter.value,
        readable_asset_ids=readable_assets_filter.value or set(),
    )

    if node_id is not None:
        try:
            data = extract_single_connected_component(node_id, data["nodes"], data["edges"])
        except ValueError as e:
            raise HTTPException(status.HTTP_404_NOT_FOUND, str(e))

    # Added after the component is picked, so a Dag's graph looks up only the watchers of its own assets.
    return BaseGraphResponse(
        **add_asset_watcher_nodes(data, readable_asset_ids=watcher_asset_ids, session=session)
    )


@dependencies_router.get(
    "/asset_groups/dependencies",
    dependencies=[
        Depends(requires_access_dag("GET", DagAccessEntity.DEPENDENCIES)),
        Depends(requires_access_asset(method="GET")),
    ],
)
def get_asset_group_dependencies(
    session: SessionDep,
    readable_dags_filter: ReadableDagsFilterDep,
    readable_assets_filter: ReadableAssetsFilterDep,
    group: Annotated[str, Query(description="Exact asset group name.")],
) -> AssetGroupGraphResponse:
    """Scheduling dependencies graph for all active readable assets in an asset group."""
    readable_asset_ids = readable_assets_filter.value or set()
    group_asset_ids = list(
        session.scalars(
            apply_filters_to_select(
                statement=select(AssetModel.id).where(
                    AssetModel.group == group,
                    AssetModel.active.has(),
                ),
                filters=[readable_assets_filter],
            )
        )
    )
    if not group_asset_ids:
        return AssetGroupGraphResponse(nodes=[], edges=[], asset_node_ids=[])

    group_node_ids = [f"asset:{asset_id}" for asset_id in group_asset_ids]

    data = get_scheduling_dependencies(
        session,
        readable_dag_ids=readable_dags_filter.value,
        readable_asset_ids=readable_asset_ids,
    )

    try:
        data = extract_connected_components_for_nodes(group_node_ids, data["nodes"], data["edges"])
    except ValueError:
        return AssetGroupGraphResponse(nodes=[], edges=[], asset_node_ids=[])

    graph = add_asset_watcher_nodes(data, readable_asset_ids=readable_asset_ids, session=session)
    present_node_ids = {node["id"] for node in graph["nodes"]}
    member_node_ids = [node_id for node_id in group_node_ids if node_id in present_node_ids]
    return AssetGroupGraphResponse(**graph, asset_node_ids=member_node_ids)

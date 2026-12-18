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

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import select

from airflow.api_fastapi.common.db.common import AsyncSessionDep
from airflow.api_fastapi.execution_api.datamodels.asset import AssetResponse
from airflow.models.asset import AssetAliasModel, AssetModel

# How many rows ``get_assets_by_alias`` reads, and turns into response models, before handing the event
# loop back.
_BY_ALIAS_BATCH_SIZE = 500

router = APIRouter(
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Asset not found"},
        status.HTTP_401_UNAUTHORIZED: {"description": "Unauthorized"},
    },
)


@router.get("/by-name")
async def get_asset_by_name(
    name: Annotated[str, Query(description="The name of the Asset")],
    session: AsyncSessionDep,
) -> AssetResponse:
    """Get an Airflow Asset by `name`."""
    asset = await session.scalar(select(AssetModel).where(AssetModel.name == name, AssetModel.active.has()))
    _raise_if_not_found(asset, f"Asset with name {name} not found")

    return AssetResponse.model_validate(asset)


@router.get("/by-uri")
async def get_asset_by_uri(
    uri: Annotated[str, Query(description="The URI of the Asset")],
    session: AsyncSessionDep,
) -> AssetResponse:
    """Get an Airflow Asset by `uri`."""
    asset = await session.scalar(select(AssetModel).where(AssetModel.uri == uri, AssetModel.active.has()))
    _raise_if_not_found(asset, f"Asset with URI {uri} not found")

    return AssetResponse.model_validate(asset)


@router.get("/by-alias")
async def get_assets_by_alias(
    alias_name: Annotated[str, Query(description="The name of the AssetAlias")],
    session: AsyncSessionDep,
) -> list[AssetResponse]:
    """Get all Airflow Assets resolved from an AssetAlias by `alias_name`."""
    # Select the response columns instead of loading the alias and its ``assets`` relationship: a lazy
    # load can't run on an async session, and the response doesn't need the entities anyway. The rows are
    # read in bounded batches so that a large alias doesn't buffer every row, ``extra`` included, and build
    # every response model in one uninterrupted pass on the event loop.
    result = await session.stream(
        select(AssetModel.name, AssetModel.uri, AssetModel.group, AssetModel.extra, AssetModel.description)
        .select_from(AssetAliasModel)
        .join(AssetAliasModel.assets)
        .where(AssetAliasModel.name == alias_name)
        .order_by(AssetModel.id)
        .execution_options(yield_per=_BY_ALIAS_BATCH_SIZE)
    )
    assets: list[AssetResponse] = []
    try:
        async for rows in result.partitions():
            assets.extend(
                AssetResponse(name=name, uri=uri, group=group, extra=extra, description=description)
                for name, uri, group, extra, description in rows
            )
    finally:
        # Close the cursor before the session rolls back, also when building a model fails with rows
        # still unread, otherwise the rollback warns about an incomplete result.
        await result.close()
    return assets


def _raise_if_not_found(asset, msg):
    if asset is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": msg,
            },
        )

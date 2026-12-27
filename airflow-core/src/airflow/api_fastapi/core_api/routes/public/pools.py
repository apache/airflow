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

from typing import Annotated, cast

from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import delete, select
from sqlalchemy.engine import CursorResult

from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.parameters import (
    QueryLimit,
    QueryOffset,
    QueryPoolNamePatternSearch,
    QueryPoolNamePrefixPatternSearch,
    SortParam,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.common import BulkBody, BulkResponse
from airflow.api_fastapi.core_api.datamodels.pools import (
    PoolBody,
    PoolCollectionResponse,
    PoolPatchBody,
    PoolResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    ReadablePoolsFilterDep,
    requires_access_pool,
    requires_access_pool_bulk,
)
from airflow.api_fastapi.core_api.services.public.pools import BulkPoolService, update_orm_from_pydantic
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.models.pool import Pool, PoolStats

pools_router = AirflowRouter(tags=["Pool"], prefix="/pools")


def _build_pool_response(
    pool: Pool, stats: PoolStats, *, resuming_scheduled: int | None = None
) -> PoolResponse:
    occupied_slots = stats["running"] + stats["queued"]
    if pool.include_deferred:
        if resuming_scheduled is not None:
            occupied_slots += stats["deferred"] + resuming_scheduled
        elif stats["total"] != float("inf"):
            occupied_slots = max(
                occupied_slots + stats["deferred"],
                int(stats["total"] - stats["open"]),
            )
        else:
            occupied_slots += stats["deferred"]
    open_slots = -1 if pool.slots == -1 else pool.slots - occupied_slots
    return PoolResponse.model_validate(
        {
            "pool": pool.pool,
            "slots": pool.slots,
            "description": pool.description,
            "include_deferred": pool.include_deferred,
            "team_name": pool.team_name,
            "occupied_slots": occupied_slots,
            "running_slots": stats["running"],
            "queued_slots": stats["queued"],
            "scheduled_slots": stats["scheduled"],
            "open_slots": open_slots,
            "deferred_slots": stats["deferred"],
        }
    )


@pools_router.delete(
    "/{pool_name:path}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_pool(method="DELETE")), Depends(action_logging())],
)
def delete_pool(
    pool_name: str,
    session: SessionDep,
):
    """Delete a pool entry."""
    if pool_name == "default_pool":
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "Default Pool can't be deleted")

    affected_count = cast("CursorResult", session.execute(delete(Pool).where(Pool.pool == pool_name)))

    if affected_count.rowcount == 0:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Pool with name: `{pool_name}` was not found")


@pools_router.get(
    "/{pool_name:path}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_pool(method="GET"))],
)
def get_pool(
    pool_name: str,
    session: SessionDep,
) -> PoolResponse:
    """Get a pool."""
    pool = session.scalar(select(Pool).where(Pool.pool == pool_name))
    if pool is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Pool with name: `{pool_name}` was not found")

    return pool


@pools_router.get(
    "",
    dependencies=[Depends(requires_access_pool(method="GET"))],
)
def get_pools(
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["id", "pool"], Pool, to_replace={"name": "pool"}).dynamic_depends()),
    ],
    pool_name_pattern: QueryPoolNamePatternSearch,
    pool_name_prefix_pattern: QueryPoolNamePrefixPatternSearch,
    readable_pools_filter: ReadablePoolsFilterDep,
    session: SessionDep,
) -> PoolCollectionResponse:
    """Get all pools entries."""
    pools_select, total_entries = paginated_select(
        statement=select(Pool),
        filters=[pool_name_pattern, pool_name_prefix_pattern, readable_pools_filter],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    pools = session.scalars(pools_select).all()
    if not pools:
        return PoolCollectionResponse(pools=[], total_entries=total_entries)

    pool_stats = Pool.slots_stats(
        pool_names=[cast("str", pool.pool) for pool in pools],
        session=session,
    )

    # Unlimited include_deferred pools have open=inf so resuming SCHEDULED slots cannot be
    # derived from total - open; fetch them in a single batched query when any exist on the page.
    unlimited_deferred_pools = [
        cast("str", pool.pool)
        for pool in pools
        if pool.pool in pool_stats
        and pool.include_deferred
        and pool_stats[pool.pool]["total"] == float("inf")
    ]
    resuming_scheduled_by_pool = (
        Pool.get_resuming_scheduled_slots(unlimited_deferred_pools, session=session)
        if unlimited_deferred_pools
        else {}
    )

    return PoolCollectionResponse(
        pools=[
            _build_pool_response(
                pool,
                pool_stats[pool.pool],
                resuming_scheduled=resuming_scheduled_by_pool.get(pool.pool)
                if pool.pool in resuming_scheduled_by_pool
                else None,
            )
            for pool in pools
            # Skip a pool deleted between the two reads.
            if pool.pool in pool_stats
        ],
        total_entries=total_entries,
    )


@pools_router.patch(
    "/{pool_name:path}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_pool(method="PUT")), Depends(action_logging())],
)
def patch_pool(
    pool_name: str,
    patch_body: PoolPatchBody,
    session: SessionDep,
    update_mask: list[str] | None = Query(None),
) -> PoolResponse:
    """Update a Pool."""
    # Tested against None, not truthiness: a blank name is a mismatch like any other, and
    # treating it as "no name supplied" let it fall through and rename the pool to "".
    if patch_body.name is not None and patch_body.name != pool_name:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "Invalid body, pool name from request body doesn't match uri parameter",
        )

    pool = session.scalar(select(Pool).where(Pool.pool == pool_name).limit(1))
    if not pool:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, detail=f"The Pool with name: `{pool_name}` was not found"
        )

    updated_pool = update_orm_from_pydantic(pool, patch_body, update_mask)
    return updated_pool


@pools_router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses=create_openapi_http_exception_doc(
        [status.HTTP_409_CONFLICT]
    ),  # handled by global exception handler
    dependencies=[Depends(requires_access_pool(method="POST")), Depends(action_logging())],
)
def post_pool(
    body: PoolBody,
    session: SessionDep,
) -> PoolResponse:
    """Create a Pool."""
    pool = Pool(**body.model_dump())
    session.add(pool)
    return pool


@pools_router.patch(
    "",
    dependencies=[Depends(requires_access_pool_bulk()), Depends(action_logging())],
)
def bulk_pools(
    request: BulkBody[PoolBody],
    session: SessionDep,
) -> BulkResponse:
    """Bulk create, update, and delete pools."""
    return BulkPoolService(session=session, request=request).handle_request()

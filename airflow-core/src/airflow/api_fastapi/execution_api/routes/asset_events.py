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

import contextlib
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import and_, select

from airflow.api_fastapi.common.db.common import AsyncSessionDep
from airflow.api_fastapi.common.parameters import (
    BaseParam,
    QueryAssetEventPartitionKeyFilter,
    QueryAssetEventPartitionKeyRegexNoTimeout,
)
from airflow.api_fastapi.common.types import UtcDateTime
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.execution_api.datamodels.asset import AssetResponse
from airflow.api_fastapi.execution_api.datamodels.asset_event import (
    AssetEventResponse,
    AssetEventsResponse,
    DagRunAssetReference,
)
from airflow.models.asset import AssetAliasModel, AssetEvent, AssetModel, association_table
from airflow.models.dagrun import DagRun
from airflow.utils.sqlalchemy import JsonContains, apply_regex_query_timeout_async

router = APIRouter(
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Asset not found"},
        status.HTTP_401_UNAUTHORIZED: {"description": "Unauthorized"},
    },
)


# Keeps a long result from turning into one huge ``IN`` list.
_ID_BATCH_SIZE = 500


async def _get_created_dag_runs(
    event_ids: list[int], *, session: AsyncSessionDep
) -> dict[int, list[DagRunAssetReference]]:
    """Fetch the Dag runs created by the given events, as response models and not ORM objects."""
    dag_runs: dict[int, list[DagRunAssetReference]] = {}
    for start in range(0, len(event_ids), _ID_BATCH_SIZE):
        rows = await session.execute(
            select(
                association_table.c.event_id,
                DagRun.run_id,
                DagRun.dag_id,
                DagRun.logical_date,
                DagRun.start_date,
                DagRun.end_date,
                DagRun.state,
                DagRun.data_interval_start,
                DagRun.data_interval_end,
                DagRun.partition_key,
            )
            .select_from(association_table)
            .join(DagRun, DagRun.id == association_table.c.dag_run_id)
            .where(association_table.c.event_id.in_(event_ids[start : start + _ID_BATCH_SIZE]))
        )
        for row in rows:
            dag_runs.setdefault(row.event_id, []).append(
                DagRunAssetReference(
                    run_id=row.run_id,
                    dag_id=row.dag_id,
                    logical_date=row.logical_date,
                    start_date=row.start_date,
                    end_date=row.end_date,
                    state=row.state,
                    data_interval_start=row.data_interval_start,
                    data_interval_end=row.data_interval_end,
                    partition_key=row.partition_key,
                )
            )
    return dag_runs


async def _get_asset_events_through_sql_clauses(
    *,
    join_clause=None,
    where_clause,
    session: AsyncSessionDep,
    ascending: bool = True,
    limit: int | None = None,
    filters: list[BaseParam] | None = None,
    regex_filter: BaseParam | None = None,
) -> AssetEventsResponse:
    # Only the columns the response reads are selected. Loading ORM objects here would hydrate every
    # column (e.g. ``DagRun.conf``) and do it on the event loop, which stalls it on large results.
    order_by_clause = AssetEvent.timestamp.asc() if ascending else AssetEvent.timestamp.desc()
    asset_events_query = select(
        AssetEvent.id,
        AssetEvent.timestamp,
        AssetEvent.extra,
        AssetEvent.source_task_id,
        AssetEvent.source_dag_id,
        AssetEvent.source_run_id,
        AssetEvent.source_map_index,
        AssetEvent.partition_key,
        AssetEvent.asset_id,
        AssetModel.name.label("asset_name"),
        AssetModel.uri.label("asset_uri"),
        AssetModel.group.label("asset_group"),
        AssetModel.extra.label("asset_extra"),
        AssetModel.description.label("asset_description"),
    ).select_from(AssetEvent)
    if join_clause is not None:
        asset_events_query = asset_events_query.join(join_clause)
    # ``asset_id`` has no foreign key, so an event can outlive its asset; the inner join skips those.
    asset_events_query = (
        asset_events_query.join(AssetModel, AssetModel.id == AssetEvent.asset_id)
        .where(where_clause)
        .order_by(order_by_clause)
    )
    for filter_ in [*(filters or []), *([regex_filter] if regex_filter is not None else [])]:
        asset_events_query = filter_.to_orm(asset_events_query)
    if limit:
        asset_events_query = asset_events_query.limit(limit)

    # The regexp filter is the one thing that can make this query slow, so it, and only it, runs with
    # the database-side timeout. It has to be this session: any other one would bound a different
    # connection.
    bounded = (
        apply_regex_query_timeout_async(session=session)
        if regex_filter is not None and regex_filter.value is not None
        else contextlib.nullcontext()
    )
    async with bounded:
        asset_events = (await session.execute(asset_events_query)).all()

    # One response model per asset: the events of a result usually belong to a handful of them.
    assets: dict[int, AssetResponse] = {}
    for event in asset_events:
        if event.asset_id not in assets:
            assets[event.asset_id] = AssetResponse(
                name=event.asset_name,
                uri=event.asset_uri,
                group=event.asset_group,
                extra=event.asset_extra,
                description=event.asset_description,
            )
    created_dag_runs = await _get_created_dag_runs([event.id for event in asset_events], session=session)
    return AssetEventsResponse.model_validate(
        {
            "asset_events": [
                AssetEventResponse(
                    id=event.id,
                    timestamp=event.timestamp,
                    extra=event.extra,
                    asset=assets[event.asset_id],
                    created_dagruns=created_dag_runs.get(event.id, []),
                    source_task_id=event.source_task_id,
                    source_dag_id=event.source_dag_id,
                    source_run_id=event.source_run_id,
                    source_map_index=event.source_map_index,
                    partition_key=event.partition_key,
                )
                for event in asset_events
            ]
        }
    )


def _parse_extra_params(extra: list[str] | None) -> dict[str, str]:
    """Parse repeated ``key=value`` query params into a dict."""
    result: dict[str, str] = {}
    for item in extra or []:
        if "=" not in item:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={
                    "reason": "Invalid parameter",
                    "message": f"Invalid extra parameter format: {item!r}. Expected 'key=value'.",
                },
            )
        k, v = item.split("=", 1)
        result[k] = v
    return result


@router.get(
    "/by-asset",
    responses=create_openapi_http_exception_doc(
        [(status.HTTP_400_BAD_REQUEST, "Neither name nor uri was supplied")]
    ),
)
async def get_asset_event_by_asset_name_uri(
    name: Annotated[str | None, Query(description="The name of the Asset")],
    uri: Annotated[str | None, Query(description="The URI of the Asset")],
    session: AsyncSessionDep,
    partition_key: QueryAssetEventPartitionKeyFilter,
    partition_key_regexp_pattern: QueryAssetEventPartitionKeyRegexNoTimeout,
    after: Annotated[UtcDateTime | None, Query(description="The start of the time range")] = None,
    before: Annotated[UtcDateTime | None, Query(description="The end of the time range")] = None,
    ascending: Annotated[bool, Query(description="Whether to sort results in ascending order")] = True,
    limit: Annotated[int | None, Query(description="The maximum number of results to return")] = None,
    extra: Annotated[
        list[str] | None,
        Query(
            description="Filter by extra JSON key-value pairs. Format: key=value. Repeat for AND logic.",
        ),
    ] = None,
) -> AssetEventsResponse:
    if name and uri:
        where_clause = and_(AssetModel.name == name, AssetModel.uri == uri)
    elif uri:
        where_clause = and_(AssetModel.uri == uri, AssetModel.active.has())
    elif name:
        where_clause = and_(AssetModel.name == name, AssetModel.active.has())
    else:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "Missing parameter",
                "message": "name and uri cannot both be None",
            },
        )

    if after:
        where_clause = and_(where_clause, AssetEvent.timestamp >= after)
    if before:
        where_clause = and_(where_clause, AssetEvent.timestamp <= before)
    extra_dict = _parse_extra_params(extra)
    if extra_dict:
        where_clause = and_(where_clause, JsonContains(AssetEvent.extra, extra_dict))

    return await _get_asset_events_through_sql_clauses(
        where_clause=where_clause,
        session=session,
        ascending=ascending,
        limit=limit,
        filters=[partition_key],
        regex_filter=partition_key_regexp_pattern,
    )


@router.get("/by-asset-alias")
async def get_asset_event_by_asset_alias(
    name: Annotated[str, Query(description="The name of the Asset Alias")],
    session: AsyncSessionDep,
    partition_key: QueryAssetEventPartitionKeyFilter,
    partition_key_regexp_pattern: QueryAssetEventPartitionKeyRegexNoTimeout,
    after: Annotated[UtcDateTime | None, Query(description="The start of the time range")] = None,
    before: Annotated[UtcDateTime | None, Query(description="The end of the time range")] = None,
    ascending: Annotated[bool, Query(description="Whether to sort results in ascending order")] = True,
    limit: Annotated[int | None, Query(description="The maximum number of results to return")] = None,
    extra: Annotated[
        list[str] | None,
        Query(
            description="Filter by extra JSON key-value pairs. Format: key=value. Repeat for AND logic.",
        ),
    ] = None,
) -> AssetEventsResponse:
    where_clause = AssetAliasModel.name == name
    if after:
        where_clause = and_(where_clause, AssetEvent.timestamp >= after)
    if before:
        where_clause = and_(where_clause, AssetEvent.timestamp <= before)
    extra_dict = _parse_extra_params(extra)
    if extra_dict:
        where_clause = and_(where_clause, JsonContains(AssetEvent.extra, extra_dict))

    return await _get_asset_events_through_sql_clauses(
        join_clause=AssetEvent.source_aliases,
        where_clause=where_clause,
        session=session,
        ascending=ascending,
        limit=limit,
        filters=[partition_key],
        regex_filter=partition_key_regexp_pattern,
    )

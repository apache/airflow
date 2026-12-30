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

from datetime import datetime
from typing import TYPE_CHECKING, Annotated, cast
from uuid import UUID

from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.orm import joinedload

from airflow.api_fastapi.common.cursors import (
    apply_cursor_filter,
    encode_cursor,
    make_backward_cursor,
    parse_cursor,
)
from airflow.api_fastapi.common.db.common import (
    SessionDep,
    apply_filters_to_select,
    bounded_total_entries,
    paginated_select,
)
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    LimitFilter,
    LocalizedDateTimeQuery,
    QueryLimit,
    QueryOffset,
    SortParam,
    _PrefixSearchParam,
    _SearchParam,
    filter_param_factory,
    prefix_search_param_factory,
    search_param_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.event_logs import (
    EventLogCollectionResponse,
    EventLogResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    ReadableEventLogsFilterDep,
    requires_access_event_log,
)
from airflow.api_fastapi.core_api.services.public.event_logs import event_log_to_response
from airflow.models import DagModel, Log, TaskInstance

if TYPE_CHECKING:
    from sqlalchemy.orm.interfaces import LoaderOption

    from airflow.api_fastapi.core_api.base import OrmClause

event_logs_router = AirflowRouter(tags=["Event Log"], prefix="/eventLogs")


def _eager_load_display_names() -> tuple[LoaderOption, ...]:
    """
    Load only the columns that EventLogResponse reads from an event log's Dag and task instance.

    The query also loads ``task_id`` because ``task_display_name`` falls back to it.
    Without ``raiseload``, it would still join ``dag_run`` and select all of its columns, since
    ``TaskInstance.dag_run`` is ``lazy="joined"``.
    """
    return (
        joinedload(Log.task_instance)
        .load_only(TaskInstance._task_display_property_value, TaskInstance.task_id)
        .raiseload(TaskInstance.dag_run),
        joinedload(Log.coordinate_task_instance)
        .load_only(TaskInstance._task_display_property_value, TaskInstance.task_id)
        .raiseload(TaskInstance.dag_run),
        joinedload(Log.dag_model).load_only(DagModel._dag_display_property_value),
    )


@event_logs_router.get(
    "/{event_log_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_event_log("GET"))],
)
def get_event_log(
    event_log_id: int,
    session: SessionDep,
) -> EventLogResponse:
    event_log = session.scalars(
        # Log.dttm is nullable at the DB level, but EventLogResponse.when is a non-optional
        # datetime. Rows with dttm=NULL would cause a Pydantic validation error (500), so
        # exclude them here. Such rows can exist in legacy installs or via direct DB inserts
        # that bypass Log.__init__ (which always sets dttm = timezone.utcnow()).
        # Making EventLogResponse.when nullable would be a breaking API contract change for
        # clients that currently rely on `when` always being present.
        select(Log).where(Log.id == event_log_id, Log.dttm.is_not(None)).options(*_eager_load_display_names())
    ).one_or_none()
    if event_log is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Event Log with id: `{event_log_id}` not found")

    return event_log_to_response(event_log=event_log)


@event_logs_router.get(
    "",
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST]),
    dependencies=[Depends(requires_access_event_log("GET"))],
)
def get_event_logs(
    limit: QueryLimit,
    offset: QueryOffset,
    session: SessionDep,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "id",  # event_log_id
                    "dttm",  # when
                    "dag_id",
                    "task_id",
                    "run_id",
                    "event",
                    "logical_date",
                    "owner",
                    "owner_display_name",
                    "extra",
                ],
                Log,
                to_replace={"when": "dttm", "event_log_id": "id"},
            ).dynamic_depends()
        ),
    ],
    # Exact match filters (for backward compatibility)
    dag_id: Annotated[FilterParam[str | None], Depends(filter_param_factory(Log.dag_id, str | None))],
    task_id: Annotated[FilterParam[str | None], Depends(filter_param_factory(Log.task_id, str | None))],
    task_instance_id: Annotated[
        FilterParam[UUID | None], Depends(filter_param_factory(Log.task_instance_id, UUID | None))
    ],
    run_id: Annotated[FilterParam[str | None], Depends(filter_param_factory(Log.run_id, str | None))],
    map_index: Annotated[
        FilterParam[int | None],
        Depends(filter_param_factory(Log.map_index, int | None)),
    ],
    try_number: Annotated[FilterParam[int | None], Depends(filter_param_factory(Log.try_number, int | None))],
    owner: Annotated[FilterParam[str | None], Depends(filter_param_factory(Log.owner, str | None))],
    event: Annotated[FilterParam[str | None], Depends(filter_param_factory(Log.event, str | None))],
    excluded_events: Annotated[
        FilterParam[list[str] | None],
        Depends(
            filter_param_factory(Log.event, list[str] | None, FilterOptionEnum.NOT_IN, "excluded_events")
        ),
    ],
    included_events: Annotated[
        FilterParam[list[str] | None],
        Depends(filter_param_factory(Log.event, list[str] | None, FilterOptionEnum.IN, "included_events")),
    ],
    before: Annotated[
        FilterParam[datetime | None],
        Depends(
            filter_param_factory(
                Log.dttm, LocalizedDateTimeQuery | None, FilterOptionEnum.LESS_THAN, "before"
            )
        ),
    ],
    after: Annotated[
        FilterParam[datetime | None],
        Depends(
            filter_param_factory(
                Log.dttm, LocalizedDateTimeQuery | None, FilterOptionEnum.GREATER_THAN, "after"
            )
        ),
    ],
    # Pattern search filters (substring match, ILIKE)
    dag_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(Log.dag_id, "dag_id_pattern"))],
    task_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(Log.task_id, "task_id_pattern"))],
    run_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(Log.run_id, "run_id_pattern"))],
    owner_pattern: Annotated[_SearchParam, Depends(search_param_factory(Log.owner, "owner_pattern"))],
    owner_display_name_pattern: Annotated[
        _SearchParam,
        Depends(search_param_factory(Log.owner_display_name, "owner_display_name_pattern")),
    ],
    event_pattern: Annotated[_SearchParam, Depends(search_param_factory(Log.event, "event_pattern"))],
    # Prefix pattern search filters (index-friendly, case-sensitive)
    dag_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(Log.dag_id, "dag_id_prefix_pattern")),
    ],
    task_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(Log.task_id, "task_id_prefix_pattern")),
    ],
    run_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(Log.run_id, "run_id_prefix_pattern")),
    ],
    owner_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(Log.owner, "owner_prefix_pattern")),
    ],
    owner_display_name_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(Log.owner_display_name, "owner_display_name_prefix_pattern")),
    ],
    event_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(Log.event, "event_prefix_pattern")),
    ],
    teams: Annotated[
        FilterParam[list[str]],
        Depends(
            filter_param_factory(Log.team_name, list[str], FilterOptionEnum.IN, "teams", default_factory=list)
        ),
    ],
    readable_event_logs_filter: ReadableEventLogsFilterDep,
    region_id: Annotated[UUID | None, Query()] = None,
    region_index: Annotated[int | None, Query(ge=-1)] = None,
    cursor: Annotated[
        str | None,
        Query(
            description="Cursor for keyset-based pagination. "
            "Pass an empty string for the first page, then use ``next_cursor`` from the response. "
            "When ``cursor`` is provided, ``offset`` is ignored.",
        ),
    ] = None,
) -> EventLogCollectionResponse:
    """
    Get all Event Logs.

    Supports two pagination modes:

    **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.

    **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
    When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
    `total_entries_limit` (a value equal to that limit means at least that many events match).
    ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is ``null`` on
    the first page.
    """
    query = (
        # Log.dttm is nullable at the DB level, but EventLogResponse.when is a non-optional
        # datetime. Rows with dttm=NULL would cause a Pydantic validation error (500), so
        # exclude them here. Such rows can exist in legacy installs or via direct DB inserts
        # that bypass Log.__init__ (which always sets dttm = timezone.utcnow()).
        # Making EventLogResponse.when nullable would be a breaking API contract change for
        # clients that currently rely on `when` always being present.
        select(Log).where(Log.dttm.is_not(None)).options(*_eager_load_display_names())
    )
    if region_index is not None and region_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "region_index requires region_id")
    if region_id is not None:
        # The Table, unlike the ORM entity, is not narrowed to live attempts, so earlier tries match too.
        attempts = TaskInstance.__table__
        attempt_ids = select(attempts.c.id).where(attempts.c.region_id == region_id)
        if region_index is not None:
            attempt_ids = attempt_ids.where(attempts.c.region_index == region_index)
        query = query.where(Log.task_instance_id.in_(attempt_ids))
    filters: list[OrmClause] = [
        # Exact match filters
        dag_id,
        task_id,
        run_id,
        map_index,
        try_number,
        task_instance_id,
        owner,
        event,
        excluded_events,
        included_events,
        before,
        after,
        # Pattern search filters
        dag_id_pattern,
        dag_id_prefix_pattern,
        task_id_pattern,
        task_id_prefix_pattern,
        run_id_pattern,
        run_id_prefix_pattern,
        owner_pattern,
        owner_prefix_pattern,
        owner_display_name_pattern,
        owner_display_name_prefix_pattern,
        event_pattern,
        event_prefix_pattern,
        teams,
        # Permission
        readable_event_logs_filter,
    ]

    if cursor is not None:
        # A cursor carries the row's sort values, and `extra` is unbounded text: the token could outgrow
        # URL limits, and MySQL orders TEXT by a prefix only, so keyset pages could skip or repeat rows.
        if any(value.lstrip("-") == "extra" for value in order_by.value or []):
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, "Sorting by `extra` is not supported with cursor pagination"
            )
        page_limit = cast("int", limit.value)
        cursor_limit = LimitFilter().set_value(page_limit + 1)
        event_logs_select = apply_filters_to_select(statement=query, filters=[*filters, cursor_limit])
        event_logs_select = order_by.to_orm(event_logs_select)

        is_backward = False
        if cursor:
            token, is_backward = parse_cursor(cursor)
            if is_backward:
                event_logs_select = order_by.to_orm(event_logs_select, reversed=True)
            event_logs_select = apply_cursor_filter(
                event_logs_select, token, order_by, session.get_bind().dialect.name, is_backward=is_backward
            )

        fetched = list(session.scalars(event_logs_select))
        has_more = len(fetched) > page_limit
        page = fetched[:page_limit]

        if is_backward:
            page.reverse()
            has_prev = has_more
            has_next = True
        else:
            has_prev = bool(cursor)
            has_next = has_more

        # Encode before event_log_to_response, which overwrites owner_display_name on the row
        # with a fallback, so a cursor built afterwards would not match the stored sort value.
        next_cursor = encode_cursor(page[-1], order_by) if has_next and page else None
        previous_cursor = (
            make_backward_cursor(encode_cursor(page[0], order_by)) if has_prev and page else None
        )
        total_entries, total_entries_limit = bounded_total_entries(
            statement=query, filters=filters, session=session
        )
        return EventLogCollectionResponse(
            event_logs=[event_log_to_response(event_log=event_log) for event_log in page],
            total_entries=total_entries,
            total_entries_limit=total_entries_limit,
            next_cursor=next_cursor,
            previous_cursor=previous_cursor,
        )

    event_logs_select, total_entries = paginated_select(
        statement=query,
        order_by=order_by,
        filters=filters,
        offset=offset,
        limit=limit,
        session=session,
    )
    event_logs = session.scalars(event_logs_select).all()

    return EventLogCollectionResponse(
        event_logs=[event_log_to_response(event_log=event_log) for event_log in event_logs],
        total_entries=total_entries,
    )

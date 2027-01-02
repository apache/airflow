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

from collections import defaultdict
from itertools import groupby
from operator import itemgetter
from typing import TYPE_CHECKING, Annotated, Any
from uuid import UUID

from fastapi import Depends, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from itsdangerous import BadSignature, URLSafeSerializer
from sqlalchemy import or_, select
from sqlalchemy.orm import contains_eager, defer, selectinload

from airflow.api_fastapi.common.db.common import SessionDep, apply_filters_to_select
from airflow.api_fastapi.common.headers import HeaderAcceptJsonOrNdjson
from airflow.api_fastapi.common.parameters.base import QueryLimit, QueryOffset
from airflow.api_fastapi.common.parameters.sort import SortParam
from airflow.api_fastapi.common.parameters.trigger import (
    QueryTriggerAssetIdFilter,
    QueryTriggerDagIdFilter,
    QueryTriggererHostnameFilter,
    QueryTriggerKindFilter,
    QueryTriggerScheduledDagIdFilter,
    QueryTriggerStatusFilter,
    QueryTriggerTeamsFilter,
    ReadableDagIdsDep,
    select_scheduled_dag_ids,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.common.types import Mimetype
from airflow.api_fastapi.core_api.datamodels.log import TriggerLogsResponse
from airflow.api_fastapi.core_api.datamodels.trigger import (
    TriggerAssetWatcherReferenceResponse,
    TriggerCallbackReferenceResponse,
    TriggerCollectionResponse,
    TriggerDetailResponse,
    TriggerTaskInstanceReferenceResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.routes.public.log import (
    _buffered_ndjson_stream,
    ndjson_example_response_for_get_log,
)
from airflow.api_fastapi.core_api.security import (
    ReadableTriggerDep,
    ReadableTriggersFilterDep,
    requires_access_trigger,
    requires_access_trigger_logs,
)
from airflow.models.asset import AssetModel, AssetWatcherModel
from airflow.models.callback import Callback
from airflow.models.dagrun import DagRun
from airflow.models.deadline import Deadline
from airflow.models.dynamic_region import SENTINEL_REGION_ID
from airflow.models.task_coordinates import public_map_index_expression
from airflow.models.taskinstance import TaskInstance
from airflow.models.trigger import Trigger, TriggerKind
from airflow.utils.log.trigger_log_reader import (
    TriggerLogsBusyError,
    read_trigger_logs_since,
    read_trigger_logs_with_cursor,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Iterable

    from sqlalchemy.orm import Session
    from sqlalchemy.sql import ColumnElement, Select

    from airflow.api_fastapi.core_api.base import OrmClause

triggers_router = AirflowRouter(tags=["Trigger"], prefix="/triggers")

# Most trigger log reads at once per API server process. A read can wait seconds on a triggerer or a remote log
# store and hold up to 64 MiB of lines: the rest are refused at once, so that they never hold the threads,
# database connections and memory other requests need.
TRIGGER_LOG_MAX_READS = 4
_trigger_log_reads = 0


def _busy() -> HTTPException:
    return HTTPException(
        status.HTTP_429_TOO_MANY_REQUESTS,
        "This API server is reading the most trigger logs it reads at once. Please try again.",
        headers={"Retry-After": "1"},
    )


async def _take_trigger_log_read() -> AsyncGenerator[None, None]:
    # Async, so a refused read never waits for a thread or a database connection.
    global _trigger_log_reads
    if _trigger_log_reads >= TRIGGER_LOG_MAX_READS:
        raise _busy()
    _trigger_log_reads += 1
    try:
        yield
    finally:
        _trigger_log_reads -= 1


def _sort_null_as_smallest(column: ColumnElement) -> list[ColumnElement]:
    # Postgres sorts NULL as the largest value, MySQL and SQLite as the smallest; without the leading key a
    # descending sort would list the triggers that never failed (or never fired) first on Postgres only.
    return [column.is_not(None).label(f"has_{column.key}"), column]


def _build_triggers_select() -> Select:
    # Only triggers their owner still refers to or that are finished and kept for the
    # failure-retention window: the rest are deleted on the triggerer's next cleanup.
    # The kwargs are never returned, so they are not even loaded.
    return (
        select(Trigger)
        .outerjoin(Trigger.triggerer_job)
        .where(or_(Trigger.still_used_expression(), Trigger.finished_at.is_not(None)))
        .options(
            defer(Trigger.encrypted_kwargs),
            contains_eager(Trigger.triggerer_job),
            selectinload(Trigger.asset_watchers).joinedload(AssetWatcherModel.asset),
            selectinload(Trigger.callback),
        )
    )


def _get_callback_dag_run_ids(
    triggers: Iterable[Trigger], *, session: Session, finished_callbacks: Iterable[Callback] = ()
) -> dict[UUID, str]:
    """Return the run id of each callback's Dag run; a callback names its run only through its deadline."""
    callback_ids = [trigger.callback.id for trigger in triggers if trigger.callback is not None]
    callback_ids.extend(callback.id for callback in finished_callbacks)
    if not callback_ids:
        return {}
    rows = session.execute(
        select(Deadline.callback_id, DagRun.run_id)
        .join(Deadline.dagrun)
        .where(Deadline.callback_id.in_(callback_ids))
    )
    return {callback_id: run_id for callback_id, run_id in rows}


def _get_scheduled_dag_ids(
    triggers: Iterable[Trigger],
    *,
    readable_asset_ids: set[int],
    readable_dag_ids: Callable[[], set[str]],
    session: Session,
) -> dict[int, list[str]]:
    """Return the readable Dags scheduled on each readable asset the triggers watch; one query for them all."""
    asset_ids = {w.asset_id for trigger in triggers for w in trigger.asset_watchers} & readable_asset_ids
    # A finished watcher trigger no longer has its watcher row; its recorded asset still names them.
    for trigger in triggers:
        recorded = (trigger.used_by_ref or {}).get("asset_id")
        if trigger.finished_at is not None and isinstance(recorded, int) and recorded in readable_asset_ids:
            asset_ids.add(recorded)
    # No readable Dag, nothing to list: skip reading every Dag scheduled on the assets only to drop it.
    if not asset_ids or not (readable := readable_dag_ids()):
        return {}
    scheduled: dict[int, set[str]] = defaultdict(set)
    for asset_id, dag_id in session.execute(select_scheduled_dag_ids(asset_ids=asset_ids)):
        if dag_id in readable:
            scheduled[asset_id].add(dag_id)
    return {asset_id: sorted(dag_ids) for asset_id, dag_ids in scheduled.items()}


def _get_finished_asset_watchers(
    triggers: Iterable[Trigger],
    *,
    readable_asset_ids: set[int],
    scheduled_dag_ids: dict[int, list[str]],
    session: Session,
) -> dict[int, list[TriggerAssetWatcherReferenceResponse]]:
    """Name the asset each finished watcher trigger recorded, as its watcher row is gone; one query for all."""
    recorded: dict[int, tuple[int, str | None]] = {}
    for trigger in triggers:
        ref = trigger.used_by_ref or {}
        asset_id = ref.get("asset_id")
        if (
            trigger.finished_at is not None
            and ref.get("kind") == "asset_watcher"
            and isinstance(asset_id, int)
            and asset_id in readable_asset_ids
        ):
            recorded[trigger.id] = (asset_id, ref.get("watcher_name"))
    if not recorded:
        return {}
    assets = {
        asset.id: asset
        for asset in session.scalars(
            select(AssetModel).where(AssetModel.id.in_({a for a, _ in recorded.values()}))
        )
    }
    return {
        trigger_id: [
            TriggerAssetWatcherReferenceResponse(
                asset_id=asset_id,
                asset_name=assets[asset_id].name,
                asset_uri=assets[asset_id].uri,
                watcher_name=watcher_name or "",
                # The watcher row is gone with the trigger's last reference, so there is nothing paused.
                is_paused=False,
                scheduled_dag_ids=scheduled_dag_ids.get(asset_id, []),
            )
        ]
        for trigger_id, (asset_id, watcher_name) in recorded.items()
        if asset_id in assets
    }


def _get_finished_task_instances(triggers: Iterable[Trigger], *, session: Session) -> dict[int, TaskInstance]:
    """Return the task instance each finished task trigger recorded, as it no longer points at the trigger."""
    recorded: dict[int, UUID] = {}
    for trigger in triggers:
        ti_id = (trigger.used_by_ref or {}).get("ti_id")
        if trigger.finished_at is None or trigger.task_instance is not None or not isinstance(ti_id, str):
            continue
        try:
            recorded[trigger.id] = UUID(ti_id)
        except ValueError:
            continue
    if not recorded:
        return {}
    task_instances = {
        ti.id: ti
        for ti in session.scalars(
            select(TaskInstance)
            .where(TaskInstance.id.in_(set(recorded.values())))
            .execution_options(include_all_attempts=True)
        )
    }
    return {
        trigger_id: task_instances[task_instance_id]
        for trigger_id, task_instance_id in recorded.items()
        if task_instance_id in task_instances
    }


def _get_finished_callbacks(triggers: Iterable[Trigger], *, session: Session) -> dict[int, Callback]:
    """Return the callback each finished callback trigger recorded, as it no longer points at the trigger."""
    recorded: dict[int, UUID] = {}
    for trigger in triggers:
        callback_id = (trigger.used_by_ref or {}).get("callback_id")
        if trigger.finished_at is None or trigger.callback is not None or not isinstance(callback_id, str):
            continue
        try:
            recorded[trigger.id] = UUID(callback_id)
        except ValueError:
            continue
    if not recorded:
        return {}
    callbacks = {
        callback.id: callback
        for callback in session.scalars(select(Callback).where(Callback.id.in_(set(recorded.values()))))
    }
    return {
        trigger_id: callbacks[callback_id]
        for trigger_id, callback_id in recorded.items()
        if callback_id in callbacks
    }


def _get_public_map_indexes(
    triggers: Iterable[Trigger],
    *,
    session: Session,
    extra_task_instances: Iterable[TaskInstance] = (),
) -> dict[UUID, int]:
    """Return the public map index of each trigger's task instance; one query for those in a dynamic region."""
    task_instances = [trigger.task_instance for trigger in triggers if trigger.task_instance is not None]
    task_instances.extend(extra_task_instances)
    map_indexes = {ti.id: ti.region_index for ti in task_instances if ti.region_id == SENTINEL_REGION_ID}
    if regional := [ti.id for ti in task_instances if ti.id not in map_indexes]:
        rows = session.execute(
            select(TaskInstance.id, public_map_index_expression(TaskInstance))
            .where(TaskInstance.id.in_(regional))
            .execution_options(include_all_attempts=True)
        )
        map_indexes.update({ti_id: map_index for ti_id, map_index in rows})
    return map_indexes


def _build_response(
    trigger: Trigger,
    *,
    readable_asset_ids: set[int],
    callback_dag_run_ids: dict[UUID, str],
    public_map_indexes: dict[UUID, int],
    scheduled_dag_ids: dict[int, list[str]],
    finished_asset_watchers: dict[int, list[TriggerAssetWatcherReferenceResponse]],
    finished_task_instances: dict[int, TaskInstance],
    finished_callbacks: dict[int, Callback],
) -> TriggerDetailResponse | None:
    """
    Describe a trigger and what it is used by, the same way for every kind; ``None`` if that just let go.

    A trigger can serve watchers on several assets; only those on assets the caller can read are listed.
    """
    if (kind := trigger.kind) is None:
        return None
    task_instance = None
    if kind == TriggerKind.TASK:
        # A finished trigger no longer has its task instance pointing at it; use the one it recorded.
        ti = trigger.task_instance
        if ti is None:
            ti = finished_task_instances.get(trigger.id)
        if ti is not None and (map_index := public_map_indexes.get(ti.id)) is not None:
            task_instance = TriggerTaskInstanceReferenceResponse(
                dag_id=ti.dag_id,
                dag_run_id=ti.run_id,
                task_id=ti.task_id,
                map_index=map_index,
                try_number=ti.try_number,
                state=ti.state,
            )
        elif trigger.finished_at is None:
            # Its task instance was deleted (with its Dag or run) after the page was read. A finished
            # trigger outlives it and is still shown, with no task instance to name.
            return None
    callback = trigger.callback if kind == TriggerKind.CALLBACK else None
    if callback is None and kind == TriggerKind.CALLBACK:
        # A finished callback no longer points at its trigger; use the one it recorded.
        callback = finished_callbacks.get(trigger.id)
    job = trigger.triggerer_job
    asset_watchers = [
        TriggerAssetWatcherReferenceResponse(
            asset_id=watcher.asset_id,
            asset_name=watcher.asset.name,
            asset_uri=watcher.asset.uri,
            watcher_name=watcher.name,
            is_paused=watcher.is_paused,
            scheduled_dag_ids=scheduled_dag_ids.get(watcher.asset_id, []),
        )
        for watcher in sorted(trigger.asset_watchers, key=lambda w: (w.asset_id, w.name))
        if watcher.asset_id in readable_asset_ids
    ]
    if not asset_watchers and trigger.finished_at is not None:
        # Its watcher rows are gone; name the asset it recorded instead.
        asset_watchers = finished_asset_watchers.get(trigger.id, [])
    return TriggerDetailResponse(
        id=trigger.id,
        kind=kind,
        classpath=trigger.classpath,
        created_date=trigger.created_date,
        queue=trigger.queue,
        team_name=trigger.team_name,
        status=trigger.status(),
        finished_at=trigger.finished_at,
        triggerer_hostname=job.hostname if job is not None else None,
        consecutive_failures=trigger.consecutive_failures or 0,
        first_failed_at=trigger.first_failed_at,
        last_failed_at=trigger.last_failed_at,
        last_error=trigger.last_error,
        last_event_at=trigger.last_event_at,
        dag_id=trigger.dag_id,
        task_instance=task_instance,
        callback=None
        if callback is None
        else TriggerCallbackReferenceResponse(
            id=str(callback.id),
            dag_id=trigger.dag_id,
            dag_run_id=callback_dag_run_ids.get(callback.id),
            state=callback.state,
        ),
        asset_watchers=asset_watchers,
    )


@triggers_router.get(
    "",
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST]),
    dependencies=[Depends(requires_access_trigger(method="GET"))],
)
def get_triggers(
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "id",
                    "created_date",
                    "consecutive_failures",
                    "last_failed_at",
                    "last_event_at",
                ],
                Trigger,
                to_replace={
                    name: _sort_null_as_smallest(getattr(Trigger, name))
                    for name in ("consecutive_failures", "last_failed_at", "last_event_at")
                },
            ).dynamic_depends(default="id")
        ),
    ],
    kind: QueryTriggerKindFilter,
    trigger_status: QueryTriggerStatusFilter,
    triggerer_hostname: QueryTriggererHostnameFilter,
    dag_id: QueryTriggerDagIdFilter,
    asset_id: QueryTriggerAssetIdFilter,
    scheduled_dag_id: QueryTriggerScheduledDagIdFilter,
    teams: QueryTriggerTeamsFilter,
    readable_triggers_filter: ReadableTriggersFilterDep,
    readable_dag_ids: ReadableDagIdsDep,
    session: SessionDep,
) -> TriggerCollectionResponse:
    """
    Get the triggers the caller can see, of every kind, and how each is doing.

    A trigger is visible to whoever can see what it is used by: the task instance or Dag run of its Dag, or
    an asset one of its watchers watches.
    """
    if asset_id.value is not None and asset_id.value not in readable_triggers_filter.asset_ids:
        # Which triggers watch an asset is the asset's to show.
        return TriggerCollectionResponse(triggers=[], total_entries=0)
    filters: list[OrmClause[Any] | None] = [
        kind,
        trigger_status,
        triggerer_hostname,
        dag_id,
        asset_id,
        scheduled_dag_id,
        teams,
    ]

    candidates = apply_filters_to_select(
        statement=select(
            Trigger.id,
            Trigger.dag_id,
            Trigger.used_by_ref,
            Trigger.finished_at.is_not(None),
            AssetWatcherModel.asset_id,
        )
        .outerjoin(Trigger.triggerer_job)
        .outerjoin(AssetWatcherModel, AssetWatcherModel.trigger_id == Trigger.id)
        .where(or_(Trigger.still_used_expression(), Trigger.finished_at.is_not(None))),
        filters=filters,
    )
    candidates = order_by.to_orm(candidates)
    candidates = candidates.order_by(Trigger.id)

    candidate_rows = session.execute(candidates)

    visible_ids: list[int] = []
    total_entries = 0
    page_offset = offset.value or 0
    page_limit = limit.value

    for candidate_id, group in groupby(candidate_rows, key=itemgetter(0)):
        rows = iter(group)
        _, candidate_dag_id, used_by_ref, is_finished, first_asset_id = next(rows)

        watched_asset_ids = set()
        if first_asset_id is not None:
            watched_asset_ids.add(first_asset_id)

        watched_asset_ids.update(asset_id for _, _, _, _, asset_id in rows if asset_id is not None)

        if not readable_triggers_filter.allows(
            dag_id=candidate_dag_id,
            used_by_ref=used_by_ref,
            is_finished=is_finished,
            watched_asset_ids=watched_asset_ids,
        ):
            continue

        if total_entries >= page_offset and (page_limit is None or len(visible_ids) < page_limit):
            visible_ids.append(candidate_id)

        total_entries += 1

    if visible_ids:
        triggers_by_id = {
            trigger.id: trigger
            for trigger in session.scalars(_build_triggers_select().where(Trigger.id.in_(visible_ids)))
            .unique()
            .all()
        }
        triggers = [triggers_by_id[trigger_id] for trigger_id in visible_ids if trigger_id in triggers_by_id]
    else:
        triggers = []

    finished_callbacks = _get_finished_callbacks(triggers, session=session)
    callback_dag_run_ids = _get_callback_dag_run_ids(
        triggers, session=session, finished_callbacks=finished_callbacks.values()
    )
    finished_task_instances = _get_finished_task_instances(triggers, session=session)
    public_map_indexes = _get_public_map_indexes(
        triggers, session=session, extra_task_instances=finished_task_instances.values()
    )
    scheduled_dag_ids = _get_scheduled_dag_ids(
        triggers,
        readable_asset_ids=readable_triggers_filter.asset_ids,
        readable_dag_ids=readable_dag_ids,
        session=session,
    )
    finished_asset_watchers = _get_finished_asset_watchers(
        triggers,
        readable_asset_ids=readable_triggers_filter.asset_ids,
        scheduled_dag_ids=scheduled_dag_ids,
        session=session,
    )
    responses = (
        _build_response(
            trigger,
            readable_asset_ids=readable_triggers_filter.asset_ids,
            callback_dag_run_ids=callback_dag_run_ids,
            public_map_indexes=public_map_indexes,
            scheduled_dag_ids=scheduled_dag_ids,
            finished_asset_watchers=finished_asset_watchers,
            finished_task_instances=finished_task_instances,
            finished_callbacks=finished_callbacks,
        )
        for trigger in triggers
    )
    return TriggerCollectionResponse(
        triggers=[response for response in responses if response is not None],
        total_entries=total_entries,
    )


@triggers_router.get(
    "/{trigger_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_trigger(method="GET"))],
)
def get_trigger(
    trigger_id: int,
    readable_triggers_filter: ReadableTriggersFilterDep,
    readable_dag_ids: ReadableDagIdsDep,
    session: SessionDep,
) -> TriggerDetailResponse:
    """Get a trigger, who it runs for, and how it is doing."""
    trigger = (
        session.scalars(_build_triggers_select().where(Trigger.id == trigger_id).limit(1))
        .unique()
        .one_or_none()
    )
    if trigger is not None and not readable_triggers_filter.permits(trigger):
        trigger = None
    if trigger is None:
        response = None
    else:
        scheduled_dag_ids = _get_scheduled_dag_ids(
            [trigger],
            readable_asset_ids=readable_triggers_filter.asset_ids,
            readable_dag_ids=readable_dag_ids,
            session=session,
        )
        finished_task_instances = _get_finished_task_instances([trigger], session=session)
        finished_callbacks = _get_finished_callbacks([trigger], session=session)
        response = _build_response(
            trigger,
            readable_asset_ids=readable_triggers_filter.asset_ids,
            callback_dag_run_ids=_get_callback_dag_run_ids(
                [trigger], session=session, finished_callbacks=finished_callbacks.values()
            ),
            public_map_indexes=_get_public_map_indexes(
                [trigger], session=session, extra_task_instances=finished_task_instances.values()
            ),
            scheduled_dag_ids=scheduled_dag_ids,
            finished_asset_watchers=_get_finished_asset_watchers(
                [trigger],
                readable_asset_ids=readable_triggers_filter.asset_ids,
                scheduled_dag_ids=scheduled_dag_ids,
                session=session,
            ),
            finished_task_instances=finished_task_instances,
            finished_callbacks=finished_callbacks,
        )
    if response is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The trigger with ID `{trigger_id}` was not found")
    return response


@triggers_router.get(
    "/{trigger_id}/logs",
    responses={
        **create_openapi_http_exception_doc(
            [
                status.HTTP_400_BAD_REQUEST,
                status.HTTP_403_FORBIDDEN,
                status.HTTP_404_NOT_FOUND,
                status.HTTP_429_TOO_MANY_REQUESTS,
            ]
        ),
        status.HTTP_200_OK: {
            "description": "Successful Response",
            "content": ndjson_example_response_for_get_log,
        },
    },
    response_model=TriggerLogsResponse,
    response_model_exclude_unset=True,
    dependencies=[Depends(_take_trigger_log_read), Depends(requires_access_trigger_logs(method="GET"))],
)
def get_trigger_logs(
    trigger: ReadableTriggerDep,
    accept: HeaderAcceptJsonOrNdjson,
    request: Request,
    session: SessionDep,
    tail_lines: Annotated[
        int, Query(ge=1, le=10_000, description="Number of most recent log lines to return.")
    ] = 200,
    token: Annotated[
        str | None,
        Query(
            description="The continuation token of an earlier response, to get only the lines logged since."
        ),
    ] = None,
):
    """
    Get the most recent lines a trigger logged, whatever its kind.

    For a deferred task's trigger, the trigger part of that task try's log; for a callback's trigger, the
    callback's log; for an asset watcher, its own log files. Lines come from the triggerer running it now,
    from remote logging, and from the API server's own log folder, merged in time order. The trigger must be
    visible to the caller, as in GET /triggers/{trigger_id}, and the logs of the task, callback or Dag that uses
    it readable.

    A response has a continuation token while the trigger's triggerer is live. Passed back, it gets only the
    lines logged since. A deferred task's or callback's token reads them from the triggerer that handed it out
    alone. An asset watcher's also reads on while its triggerer is late and after it moves to another
    triggerer: the rest of its lines on the one it left, then those on the one it is on now. An answer with no
    token means the lines can't be read that way any more, as when a deferred task's or callback's trigger
    moved to another triggerer: ask again without one. ``has_more``, or the ``Airflow-Has-More`` header of an
    NDJSON answer, says the read stopped at the most one request reads: ask again with the token at once for
    the rest.

    An API server reads a few trigger logs at once; past that it answers 429 at once: ask again shortly, with the
    same token.
    """
    serializer = URLSafeSerializer(request.app.state.secret_key)
    if token:
        try:
            cursor = serializer.loads(token)
        except BadSignature:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, "Bad Signature. Please use only the tokens provided by the API."
            )
        try:
            log_stream, cursor, has_more = read_trigger_logs_since(trigger, cursor, session=session) or (
                [],
                None,
                False,
            )
        except TriggerLogsBusyError:
            raise _busy()
    else:
        log_stream, cursor = read_trigger_logs_with_cursor(trigger, tail_lines=tail_lines, session=session)
        has_more = False
    next_token = serializer.dumps(cursor) if cursor else None

    if accept == Mimetype.NDJSON:
        return StreamingResponse(
            media_type="application/x-ndjson",
            content=_buffered_ndjson_stream(f"{log.model_dump_json()}\n" for log in log_stream),
            headers={"Airflow-Has-More": "true" if has_more else "false"}
            | ({"Airflow-Continuation-Token": next_token} if next_token else {}),
        )
    return TriggerLogsResponse.model_construct(
        content=log_stream, continuation_token=next_token, has_more=has_more
    )

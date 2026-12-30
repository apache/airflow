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

import datetime
import textwrap
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

from fastapi import Depends, HTTPException, Query, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sqlalchemy import exists, select
from sqlalchemy.orm import joinedload, subqueryload

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.common.cursors import (
    apply_cursor_filter,
    encode_cursor,
    make_backward_cursor,
    parse_cursor,
)
from airflow.api_fastapi.common.dagbag import DagBagDep, get_dag_for_run, get_latest_version_of_dag
from airflow.api_fastapi.common.db.common import (
    SessionDep,
    apply_filters_to_select,
    bounded_total_entries,
    paginated_select,
)
from airflow.api_fastapi.common.db.dag_runs import (
    attach_dag_versions_to_runs,
    eager_load_dag_run_for_list,
)
from airflow.api_fastapi.common.db.dags import eager_load_teams
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    LimitFilter,
    OffsetFilter,
    QueryConsumingAssetPatternSearch,
    QueryDagRunPartitionKeyPrefixSearch,
    QueryDagRunPartitionKeySearch,
    QueryDagRunRunTypesFilter,
    QueryDagRunStateFilter,
    QueryDagRunVersionFilter,
    QueryLimit,
    QueryOffset,
    Range,
    RangeFilter,
    SortParam,
    _DagIdTagsFilter,
    _DagIdTeamsFilter,
    _PrefixSearchParam,
    _SearchParam,
    datetime_range_filter_factory,
    filter_param_factory,
    float_range_filter_factory,
    prefix_search_param_factory,
    search_param_factory,
    tags_filter_factory,
    teams_filter_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.common.types import Mimetype
from airflow.api_fastapi.core_api.base import OrmClause
from airflow.api_fastapi.core_api.datamodels.assets import AssetEventCollectionResponse
from airflow.api_fastapi.core_api.datamodels.common import BulkBody, BulkResponse
from airflow.api_fastapi.core_api.datamodels.dag_run import (
    BulkDAGRunBody,
    BulkDAGRunClearBody,
    ClearPartitionsBody,
    ClearPartitionsResponse,
    DAGRunClearBody,
    DAGRunCollectionResponse,
    DagRunMutableStates,
    DAGRunPatchBody,
    DAGRunResponse,
    DAGRunsBatchBody,
    TriggerDAGRunPostBody,
    password_conf_keys,
)
from airflow.api_fastapi.core_api.datamodels.task_instances import (
    ClearTaskInstanceCollectionResponse,
    NewTaskResponse,
    TaskInstanceResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    GetUserDep,
    ReadableAssetEventsByAssetFilterDep,
    ReadableAssetEventsFilterDep,
    ReadableDagRunsFilterDep,
    requires_access_asset,
    requires_access_dag,
    requires_access_dag_run_bulk,
    requires_access_dag_run_clear_bulk,
)
from airflow.api_fastapi.core_api.services.public.assets import load_source_region, serialize_asset_events
from airflow.api_fastapi.core_api.services.public.dag_run import (
    BulkDagRunService,
    DagRunWaiter,
    clear_partition_fields,
    dry_run_clear_dag_run,
    get_dag_run_and_dag_for_clear,
    patch_dag_run_note,
    patch_dag_run_state,
    perform_clear_dag_run,
)
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.exceptions import DagVersionNotFound, ParamValidationError
from airflow.models import DagModel, DagRun
from airflow.models.asset import AssetEvent, association_table as dagrun_asset_event_table
from airflow.models.dag_version import DagVersion
from airflow.models.serialized_dag import SerializedDagModel
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from sqlalchemy.orm import Session
    from sqlalchemy.sql import Select

    from airflow.serialization.definitions.dag import SerializedDAG

dag_run_router = AirflowRouter(tags=["DagRun"], prefix="/dags/{dag_id}/dagRuns")
dag_run_at_dag_router = AirflowRouter(tags=["DagRun"], prefix="/dags/{dag_id}")


def _with_dags(dag_runs, dag_bag, session, *, latest_dag: SerializedDAG | None = None) -> list[Any]:
    """
    Attach each run's own Dag so DAGRunResponse can redact password-format conf.

    The runs stay ORM objects here; pydantic validates them into DAGRunResponse. Runs without
    conf have nothing to redact, so their Dag isn't loaded.
    """
    runs = list(dag_runs)
    for dag_run in runs:
        if dag_run.conf:
            if latest_dag is not None and (not dag_run.bundle_version or not dag_run.created_dag_version_id):
                dag_run.dag = latest_dag
            else:
                dag_run.dag = get_dag_for_run(dag_bag, dag_run, session=session)
    return runs


def _is_sorting_by_conf(order_by_value: str | list[str] | None) -> bool:
    if not order_by_value:
        return False
    values = [order_by_value] if isinstance(order_by_value, str) else order_by_value
    return any(value.lstrip("-") == "conf" for value in values)


def _dag_has_password_params(dag_id: str, latest_dag: SerializedDAG, *, session: Session) -> bool:
    """Return True if ``dag_id`` declares any ``format="password"`` param in its latest or any stored version."""
    return bool(password_conf_keys(latest_dag)) or bool(
        session.scalar(
            select(
                exists().where(
                    SerializedDagModel.dag_id == dag_id,
                    SerializedDagModel.has_password_params.is_(True),
                )
            )
        )
    )


def _build_dag_model_filters(
    *,
    dag_id_pattern: _SearchParam | None = None,
    dag_id_prefix_pattern: _PrefixSearchParam | None = None,
    tags: _DagIdTagsFilter | None = None,
    teams: _DagIdTeamsFilter | None = None,
) -> list[OrmClause]:
    """Mirror Dag-level filters onto ``DagModel.dag_id`` for narrowing password-param Dags."""
    dag_filters: list[OrmClause] = []
    if dag_id_pattern is not None and dag_id_pattern.value is not None:
        dag_filters.append(_SearchParam(DagModel.dag_id).set_value(dag_id_pattern.value))
    if dag_id_prefix_pattern is not None and dag_id_prefix_pattern.value is not None:
        dag_filters.append(_PrefixSearchParam(DagModel.dag_id).set_value(dag_id_prefix_pattern.value))
    if tags is not None and tags.value and tags.value.tags:
        dag_filters.append(_DagIdTagsFilter(DagModel.dag_id, tags.value))
    if teams is not None and teams.value:
        dag_filters.append(_DagIdTeamsFilter(DagModel.dag_id, teams.value))
    return dag_filters


def _get_dag_ids_with_password_params(
    dag_ids: Collection[str],
    *,
    session: Session,
    dag_filters: Sequence[OrmClause] = (),
) -> set[str]:
    """Return the subset of ``dag_ids`` declaring any ``format="password"`` param in any stored Dag version."""
    if not dag_ids:
        return set()
    # Query only the indexed boolean flag so wildcard requests never load or deserialize serialized_dag blobs.
    protected = set(
        session.scalars(
            select(SerializedDagModel.dag_id)
            .where(SerializedDagModel.has_password_params.is_(True))
            .distinct()
        )
    ) & set(dag_ids)
    if not protected or not dag_filters:
        return protected
    filtered_stmt = apply_filters_to_select(
        statement=select(DagModel.dag_id).where(DagModel.dag_id.in_(protected)),
        filters=dag_filters,
    )
    return set(session.scalars(filtered_stmt))


def _apply_password_conf_guards(
    query: Select,
    dag_ids: Collection[str],
    *,
    sorting_by_conf: bool,
    filtering_by_conf: bool,
    session: Session,
    dag_filters: Sequence[OrmClause] = (),
) -> tuple[Select, int | None]:
    if not (sorting_by_conf or filtering_by_conf):
        return query, None
    protected_dag_ids = _get_dag_ids_with_password_params(dag_ids, session=session, dag_filters=dag_filters)
    if not protected_dag_ids:
        return query, 0 if filtering_by_conf else None
    if sorting_by_conf:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "Sorting by `conf` is not supported when matching Dags have password-format parameters",
        )
    return query.where(DagRun.dag_id.notin_(protected_dag_ids)), len(protected_dag_ids)


@dag_run_router.get(
    "/{dag_run_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
)
def get_dag_run(dag_id: str, dag_run_id: str, session: SessionDep, dag_bag: DagBagDep) -> DAGRunResponse:
    dag_run = session.scalar(
        select(DagRun)
        .filter_by(dag_id=dag_id, run_id=dag_run_id)
        .options(joinedload(DagRun.dag_model), *eager_load_teams(DagRun.dag_model))
    )
    if dag_run is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
        )
    if dag_run.conf:
        dag_run.dag = get_dag_for_run(dag_bag, dag_run, session=session)
    return dag_run


@dag_run_router.delete(
    "/{dag_run_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
        ],
    ),
    dependencies=[
        Depends(requires_access_dag(method="DELETE", access_entity=DagAccessEntity.RUN)),
        Depends(action_logging()),
    ],
)
def delete_dag_run(dag_id: str, dag_run_id: str, session: SessionDep):
    """Delete a Dag Run entry."""
    dag_run = session.scalar(select(DagRun).filter_by(dag_id=dag_id, run_id=dag_run_id))
    deletable_states = {s.value for s in DagRunMutableStates}

    if dag_run is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
        )
    if dag_run.state not in deletable_states:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            (
                f"The DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` "
                f"cannot be deleted in {dag_run.state} state"
            ),
        )

    session.delete(dag_run)


@dag_run_router.patch(
    "/{dag_run_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ],
    ),
    dependencies=[
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.RUN)),
        Depends(action_logging()),
    ],
)
def patch_dag_run(
    dag_id: str,
    dag_run_id: str,
    patch_body: DAGRunPatchBody,
    session: SessionDep,
    dag_bag: DagBagDep,
    user: GetUserDep,
    update_mask: list[str] | None = Query(None),
) -> DAGRunResponse:
    """Modify a Dag Run."""
    dag_run = session.scalar(
        select(DagRun).filter_by(dag_id=dag_id, run_id=dag_run_id).options(joinedload(DagRun.dag_model))
    )
    if dag_run is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
        )

    dag = get_dag_for_run(dag_bag, dag_run, session=session)

    fields_to_update = patch_body.model_fields_set

    if update_mask:
        fields_to_update = fields_to_update.intersection(update_mask)
    else:
        try:
            DAGRunPatchBody(**patch_body.model_dump())
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())

    data = patch_body.model_dump(include=fields_to_update, by_alias=True)

    # Apply "note" before "state" so listeners fired inside patch_dag_run_state() see the updated note.
    if "note" in data:
        updated_dag_run = session.get(DagRun, dag_run.id)
        if updated_dag_run is not None:
            patch_dag_run_note(dag_run=updated_dag_run, note=data["note"], user_id=user.get_id())
    if "state" in data and patch_body.state is not None:
        patch_dag_run_state(dag=dag, dag_run=dag_run, state=patch_body.state, session=session)

    final_dag_run = session.get(DagRun, dag_run.id)
    if not final_dag_run:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Dag run not found after update")

    final_dag_run.dag = dag
    return final_dag_run


@dag_run_router.patch(
    "",
    dependencies=[Depends(requires_access_dag_run_bulk()), Depends(action_logging())],
)
def bulk_dag_runs(
    request: BulkBody[BulkDAGRunBody],
    session: SessionDep,
    dag_id: str,
    dag_bag: DagBagDep,
    user: GetUserDep,
) -> BulkResponse:
    """Bulk update or delete Dag Runs."""
    return BulkDagRunService(
        session=session, request=request, dag_id=dag_id, dag_bag=dag_bag, user=user
    ).handle_request()


@dag_run_router.get(
    "/{dag_run_id}/upstreamAssetEvents",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(requires_access_asset(method="GET")),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
    ],
)
def get_upstream_asset_events(
    dag_id: str,
    dag_run_id: str,
    readable_asset_events_filter: ReadableAssetEventsFilterDep,
    readable_asset_events_by_asset_filter: ReadableAssetEventsByAssetFilterDep,
    session: SessionDep,
) -> AssetEventCollectionResponse:
    """If dag run is asset-triggered, return the asset events that triggered it."""
    dag_run_pk = session.scalar(
        select(DagRun.id).where(
            DagRun.dag_id == dag_id,
            DagRun.run_id == dag_run_id,
        )
    )
    if dag_run_pk is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
        )
    # Reading the consuming run must not expose events of assets or source Dags the caller may not read.
    events_select = apply_filters_to_select(
        statement=select(AssetEvent)
        .join(dagrun_asset_event_table, dagrun_asset_event_table.c.event_id == AssetEvent.id)
        .where(dagrun_asset_event_table.c.dag_run_id == dag_run_pk)
        .options(joinedload(AssetEvent.asset), subqueryload(AssetEvent.created_dagruns), load_source_region())
        .order_by(AssetEvent.id),
        filters=[readable_asset_events_filter, readable_asset_events_by_asset_filter],
    )
    events = session.scalars(events_select).unique().all()
    return AssetEventCollectionResponse(
        asset_events=serialize_asset_events(
            events, readable_dag_ids=readable_asset_events_filter.value, session=session
        ),
        total_entries=len(events),
    )


@dag_run_router.post(
    "/{dag_run_id}/clear",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.RUN)),
        Depends(action_logging()),
    ],
)
def clear_dag_run(
    dag_id: str,
    dag_run_id: str,
    body: DAGRunClearBody,
    dag_bag: DagBagDep,
    session: SessionDep,
    user: GetUserDep,
) -> ClearTaskInstanceCollectionResponse | DAGRunResponse:
    dag_run, dag = get_dag_run_and_dag_for_clear(
        session=session, dag_bag=dag_bag, dag_id=dag_id, dag_run_id=dag_run_id
    )

    if body.dry_run:
        task_instances = dry_run_clear_dag_run(
            session=session,
            dag_bag=dag_bag,
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            only_failed=body.only_failed,
            only_new=body.only_new,
        )
        return ClearTaskInstanceCollectionResponse(
            task_instances=task_instances,
            total_entries=len(task_instances),
        )

    cleared_dag_run = perform_clear_dag_run(
        session=session,
        dag=dag,
        dag_run=dag_run,
        dag_id=dag_id,
        only_failed=body.only_failed,
        only_new=body.only_new,
        run_on_latest_version=body.run_on_latest_version,
        keep_task_state=body.keep_task_state,
        note=body.note,
        user=user,
    )
    cleared_dag_run.dag = dag
    return cleared_dag_run


@dag_run_at_dag_router.post(
    "/clearDagRuns",
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag_run_clear_bulk()), Depends(action_logging())],
)
def clear_dag_runs(
    dag_id: str,
    body: BulkDAGRunClearBody,
    dag_bag: DagBagDep,
    session: SessionDep,
    user: GetUserDep,
) -> ClearTaskInstanceCollectionResponse | DAGRunCollectionResponse:
    """Clear multiple Dag Runs in a single request."""
    url_dag_id_is_wildcard = dag_id == "~"

    partition_mode = not body.dag_runs and body.has_partition_selectors

    if partition_mode:
        if url_dag_id_is_wildcard:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Partition selectors require a concrete dag_id; '~' is not supported.",
            )
        dag = get_latest_version_of_dag(dag_bag, dag_id, session)

        stmt = select(DagRun.run_id).where(DagRun.dag_id == dag_id)
        if body.partition_key is not None:
            stmt = stmt.where(DagRun.partition_key == body.partition_key)
        else:
            stmt = stmt.where(DagRun.partition_date.is_not(None))
            stmt = DagRun.apply_partition_date_window(
                stmt,
                timetable=dag.timetable,
                start=body.partition_date_start,
                end=body.partition_date_end,
            )
        stmt = stmt.order_by(DagRun.partition_date, DagRun.run_id)

        runs_to_clear: dict[tuple[str, str], None] = {
            (dag_id, run_id): None for run_id in session.scalars(stmt)
        }
    else:
        # No ordered set type in Python, using a dict with throwaway values as replacement.
        runs_to_clear = {}
        for run in body.dag_runs:
            if url_dag_id_is_wildcard:
                if not run.dag_id or run.dag_id == "~":
                    raise HTTPException(
                        status.HTTP_400_BAD_REQUEST,
                        f"When the URL dag_id is '~', every entry must provide a concrete dag_id "
                        f"(missing on dag_run_id: {run.dag_run_id!r}).",
                    )
                run_to_clear = (run.dag_id, run.dag_run_id)
            else:
                entity_dag_id = run.dag_id or dag_id
                if entity_dag_id != dag_id:
                    raise HTTPException(
                        status.HTTP_400_BAD_REQUEST,
                        f"Entry dag_id {entity_dag_id!r} does not match the URL dag_id {dag_id!r}.",
                    )
                run_to_clear = (dag_id, run.dag_run_id)
            runs_to_clear[run_to_clear] = None

    if body.dry_run:
        affected: list[TaskInstanceResponse | NewTaskResponse] = []
        for run_dag_id, run_id in runs_to_clear:
            get_dag_run_and_dag_for_clear(
                session=session, dag_bag=dag_bag, dag_id=run_dag_id, dag_run_id=run_id
            )
            affected.extend(
                dry_run_clear_dag_run(
                    session=session,
                    dag_bag=dag_bag,
                    dag_id=run_dag_id,
                    dag_run_id=run_id,
                    only_failed=body.only_failed,
                    only_new=body.only_new,
                )
            )
        return ClearTaskInstanceCollectionResponse(
            task_instances=affected,
            total_entries=len(affected),
        )

    cleared_runs: list[DagRun] = []
    for run_dag_id, run_id in runs_to_clear:
        dag_run, dag = get_dag_run_and_dag_for_clear(
            session=session, dag_bag=dag_bag, dag_id=run_dag_id, dag_run_id=run_id
        )
        cleared_runs.append(
            perform_clear_dag_run(
                session=session,
                dag=dag,
                dag_run=dag_run,
                dag_id=run_dag_id,
                only_failed=body.only_failed,
                only_new=body.only_new,
                run_on_latest_version=body.run_on_latest_version,
                keep_task_state=body.keep_task_state,
                note=body.note,
                user=user,
            )
        )
    attach_dag_versions_to_runs(cleared_runs, session=session)
    return DAGRunCollectionResponse(
        dag_runs=_with_dags(cleared_runs, dag_bag, session),
        total_entries=len(cleared_runs),
    )


@dag_run_at_dag_router.post(
    "/clearPartitions",
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.RUN)),
        Depends(action_logging()),
    ],
)
def clear_dag_run_partitions(
    dag_id: str,
    body: ClearPartitionsBody,
    dag_bag: DagBagDep,
    session: SessionDep,
) -> ClearPartitionsResponse:
    """Reset partition_key and partition_date fields on matching Dag Runs."""
    dag = get_latest_version_of_dag(dag_bag, dag_id, session)
    dag_runs_cleared, task_instances_cleared = clear_partition_fields(
        dag=dag,
        body=body,
        dag_id=dag_id,
        session=session,
    )
    return ClearPartitionsResponse(
        dag_runs_cleared=dag_runs_cleared,
        task_instances_cleared=task_instances_cleared,
        dry_run=body.dry_run,
    )


@dag_run_router.get(
    "",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
)
def get_dag_runs(
    dag_id: str,
    limit: QueryLimit,
    offset: QueryOffset,
    run_after: Annotated[RangeFilter, Depends(datetime_range_filter_factory("run_after", DagRun))],
    logical_date: Annotated[RangeFilter, Depends(datetime_range_filter_factory("logical_date", DagRun))],
    start_date_range: Annotated[
        RangeFilter,
        Depends(
            datetime_range_filter_factory(
                "start_date", DagRun, null_lower_bound_clause=DagRun.end_date.is_(None)
            )
        ),
    ],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("end_date", DagRun))],
    duration_range: Annotated[RangeFilter, Depends(float_range_filter_factory("duration", DagRun))],
    update_at_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("updated_at", DagRun))],
    conf_contains: Annotated[
        FilterParam[str],
        Depends(filter_param_factory(DagRun.conf, str, FilterOptionEnum.CONTAINS, "conf_contains")),
    ],
    run_type: QueryDagRunRunTypesFilter,
    state: QueryDagRunStateFilter,
    dag_version: QueryDagRunVersionFilter,
    bundle_version: Annotated[
        FilterParam[str | None], Depends(filter_param_factory(DagRun.bundle_version, str | None))
    ],
    teams: Annotated[_DagIdTeamsFilter, Depends(teams_filter_factory(DagRun.dag_id))],
    tags: Annotated[_DagIdTagsFilter, Depends(tags_filter_factory(DagRun.dag_id))],
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "id",
                    "state",
                    "dag_id",
                    "run_id",
                    "logical_date",
                    "partition_date",
                    "run_after",
                    "start_date",
                    "end_date",
                    "updated_at",
                    "conf",
                    "duration",
                ],
                DagRun,
                {"dag_run_id": "run_id"},
            ).dynamic_depends(default="id")
        ),
    ],
    readable_dag_runs_filter: ReadableDagRunsFilterDep,
    session: SessionDep,
    dag_bag: DagBagDep,
    run_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(DagRun.run_id, "run_id_pattern"))],
    run_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(DagRun.run_id, "run_id_prefix_pattern")),
    ],
    triggering_user_name_pattern: Annotated[
        _SearchParam,
        Depends(search_param_factory(DagRun.triggering_user_name, "triggering_user_name_pattern")),
    ],
    triggering_user_name_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(
            prefix_search_param_factory(DagRun.triggering_user_name, "triggering_user_name_prefix_pattern")
        ),
    ],
    dag_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(DagRun.dag_id, "dag_id_pattern"))],
    dag_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(DagRun.dag_id, "dag_id_prefix_pattern")),
    ],
    partition_key_pattern: QueryDagRunPartitionKeySearch,
    partition_key_prefix_pattern: QueryDagRunPartitionKeyPrefixSearch,
    consuming_asset_pattern: QueryConsumingAssetPatternSearch,
    partition_date_gte: datetime.date | None = Query(
        None,
        description=(
            "Inclusive lower bound of the partition_date window, interpreted as a local calendar "
            "day in the Dag's timetable timezone. Runs from the start of this day onwards match."
        ),
    ),
    partition_date_lte: datetime.date | None = Query(
        None,
        description=(
            "Inclusive upper bound of the partition_date window, interpreted as a local calendar "
            "day in the Dag's timetable timezone. The whole day is included: runs up to the end "
            "of this day match."
        ),
    ),
    cursor: str | None = Query(
        None,
        description="Cursor for keyset-based pagination. "
        "Pass an empty string for the first page, then use ``next_cursor`` from the response. "
        "When ``cursor`` is provided, ``offset`` is ignored.",
    ),
) -> DAGRunCollectionResponse:
    """
    Get all Dag Runs.

    This endpoint allows specifying `~` as the dag_id to retrieve Dag Runs for all Dags.

    Supports two pagination modes:

    **Offset (default):** use `limit` and `offset` query parameters. Returns `total_entries`.

    **Cursor:** pass `cursor` (empty string for the first page, then `next_cursor` from the response).
    When `cursor` is provided, `offset` is ignored and `total_entries` is capped at
    `total_entries_limit` (a value equal to that limit means at least that many runs match).
    ``next_cursor`` is ``null`` when there are no more pages; ``previous_cursor`` is ``null``
    on the first page.
    """
    use_cursor = cursor is not None
    sorting_by_conf = _is_sorting_by_conf(order_by.value)
    filtering_by_conf = bool(conf_contains.value)
    if use_cursor and sorting_by_conf:
        # Cursor tokens serialize the raw ORM sort column, which would expose unmasked conf.
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "Sorting by `conf` is not supported with cursor pagination",
        )

    query = select(DagRun).options(*eager_load_dag_run_for_list())

    has_partition_date_filter = partition_date_gte is not None or partition_date_lte is not None
    latest_dag: SerializedDAG | None = None
    conf_filter_excluded_dag_count: int | None = 0 if filtering_by_conf else None

    if dag_id == "~":
        if has_partition_date_filter:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "partition_date_gte and partition_date_lte require a specific dag_id.",
            )
        query, conf_filter_excluded_dag_count = _apply_password_conf_guards(
            query,
            readable_dag_runs_filter.value or set(),
            sorting_by_conf=sorting_by_conf,
            filtering_by_conf=filtering_by_conf,
            session=session,
            dag_filters=_build_dag_model_filters(
                dag_id_pattern=dag_id_pattern,
                dag_id_prefix_pattern=dag_id_prefix_pattern,
                tags=tags,
                teams=teams,
            ),
        )
    else:
        latest_dag = get_latest_version_of_dag(dag_bag, dag_id, session)  # Check if the Dag exists.
        if (sorting_by_conf or filtering_by_conf) and _dag_has_password_params(
            dag_id, latest_dag, session=session
        ):
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Filtering or sorting by `conf` is not supported for Dags with password-format parameters",
            )
        query = query.filter(DagRun.dag_id == dag_id).options()
        if has_partition_date_filter:
            # Runs of a non-partitioned Dag never carry a partition_date (this includes
            # partitioned-at-runtime Dags, whose runs keep it NULL), so the filter would
            # silently match nothing; reject it instead.
            if not latest_dag.timetable.partitioned:
                raise HTTPException(
                    status.HTTP_400_BAD_REQUEST,
                    f"Dag with dag_id: '{dag_id}' is not partitioned; "
                    "partition_date_gte and partition_date_lte are not supported.",
                )
            # The bounds are calendar days, so the whole of partition_date_lte belongs to the
            # window: widen it to the following local midnight and exclude that edge.
            query = DagRun.apply_partition_date_window(
                query,
                timetable=latest_dag.timetable,
                start=(
                    datetime.datetime.combine(partition_date_gte, datetime.time.min)
                    if partition_date_gte is not None
                    else None
                ),
                end=(
                    datetime.datetime.combine(
                        partition_date_lte + datetime.timedelta(days=1), datetime.time.min
                    )
                    if partition_date_lte is not None
                    else None
                ),
                end_exclusive=True,
            )

    # Add join with DagVersion if dag_version filter is active
    if dag_version.value:
        query = query.join(DagVersion, DagRun.created_dag_version_id == DagVersion.id)

    filters: list[OrmClause] = [
        run_after,
        logical_date,
        start_date_range,
        end_date_range,
        update_at_range,
        duration_range,
        conf_contains,
        state,
        run_type,
        dag_version,
        bundle_version,
        readable_dag_runs_filter,
        run_id_pattern,
        run_id_prefix_pattern,
        triggering_user_name_pattern,
        triggering_user_name_prefix_pattern,
        dag_id_pattern,
        dag_id_prefix_pattern,
        partition_key_pattern,
        partition_key_prefix_pattern,
        consuming_asset_pattern,
        teams,
        tags,
    ]

    if use_cursor:
        # Fetch one extra row so we can detect whether a next page exists.
        page_limit = cast(
            "int", limit.value
        )  # LimitFilter value is guaranteed to be set to the default value of QueryLimit
        cursor_limit = LimitFilter().set_value(page_limit + 1)
        dag_run_select = apply_filters_to_select(statement=query, filters=[*filters, cursor_limit])
        dag_run_select = order_by.to_orm(dag_run_select)

        is_backward = False
        if cursor:
            token, is_backward = parse_cursor(cursor)
            if is_backward:
                dag_run_select = order_by.to_orm(dag_run_select, reversed=True)
            dag_run_select = apply_cursor_filter(
                dag_run_select, token, order_by, session.get_bind().dialect.name, is_backward=is_backward
            )

        fetched = list(session.scalars(dag_run_select))
        has_more = len(fetched) > page_limit
        dag_runs = fetched[:page_limit]

        if is_backward:
            dag_runs.reverse()
            has_prev = has_more
            has_next = True
        else:
            has_prev = bool(cursor)
            has_next = has_more

        attach_dag_versions_to_runs(dag_runs, session=session)

        total_entries, total_entries_limit = bounded_total_entries(
            statement=query, filters=filters, session=session
        )
        return DAGRunCollectionResponse(
            dag_runs=_with_dags(dag_runs, dag_bag, session, latest_dag=latest_dag),
            total_entries=total_entries,
            total_entries_limit=total_entries_limit,
            next_cursor=(encode_cursor(dag_runs[-1], order_by) if has_next and dag_runs else None),
            previous_cursor=(
                make_backward_cursor(encode_cursor(dag_runs[0], order_by)) if has_prev and dag_runs else None
            ),
            conf_filter_excluded_dag_count=conf_filter_excluded_dag_count,
        )

    dag_run_select, total_entries = paginated_select(
        statement=query,
        filters=filters,
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    dag_runs = list(session.scalars(dag_run_select))
    attach_dag_versions_to_runs(dag_runs, session=session)

    return DAGRunCollectionResponse(
        dag_runs=_with_dags(dag_runs, dag_bag, session, latest_dag=latest_dag),
        total_entries=total_entries,
        conf_filter_excluded_dag_count=conf_filter_excluded_dag_count,
    )


@dag_run_router.post(
    "",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
        ]
    ),
    dependencies=[
        Depends(requires_access_dag(method="POST", access_entity=DagAccessEntity.RUN)),
        Depends(action_logging()),
    ],
)
def trigger_dag_run(
    dag_id,
    body: TriggerDAGRunPostBody,
    dag_bag: DagBagDep,
    user: GetUserDep,
    session: SessionDep,
    request: Request,
) -> DAGRunResponse:
    """Trigger a Dag."""
    dm = session.scalar(select(DagModel).where(~DagModel.is_stale, DagModel.dag_id == dag_id).limit(1))
    if not dm:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Dag with dag_id: '{dag_id}' not found")

    if dm.has_import_errors:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            f"Dag with dag_id: '{dag_id}' has import errors and cannot be triggered",
        )

    referer = request.headers.get("referer")
    if referer:
        triggered_by = DagRunTriggeredByType.UI
    else:
        triggered_by = DagRunTriggeredByType.REST_API

    try:
        dag = get_latest_version_of_dag(dag_bag, dag_id, session)
        preloaded_dag_version = None
        context_dag = dag
        if body.bundle_version is not None and not dag.disable_bundle_versioning:
            preloaded_dag_version = DagVersion.get_latest_version(
                dag_id, bundle_version=body.bundle_version, load_serialized_dag=True, session=session
            )
            if not preloaded_dag_version:
                raise DagVersionNotFound(
                    f"DAG with dag_id: '{dag_id}' does not have a version for bundle_version '{body.bundle_version}'"
                )
            context_dag = preloaded_dag_version.serialized_dag.dag

        if (
            context_dag.allowed_run_types is not None
            and DagRunType.MANUAL not in context_dag.allowed_run_types
        ):
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                f"Dag with dag_id: '{dag_id}' does not allow manual runs",
            )

        params = body.validate_context(context_dag)

        if body.bundle_version is not None:
            if dag.disable_bundle_versioning:
                raise HTTPException(
                    status.HTTP_400_BAD_REQUEST,
                    f"DAG with dag_id: '{dag_id}' does not support bundle versioning",
                )

        if body.drain_dag:
            if not get_auth_manager().is_authorized_dag(
                method="PUT",
                details=DagDetails(id=dag_id, team_name=DagModel.get_team_name(dag_id, session=session)),
                user=user,
            ):
                raise HTTPException(
                    status.HTTP_403_FORBIDDEN, f"Draining requires permission to edit Dag: {dag_id}"
                )
            DagModel.start_drain(dag_id, session=session)

        dag_run = dag.create_dagrun(
            run_id=params["run_id"],
            logical_date=params["logical_date"],
            data_interval=params["data_interval"],
            run_after=params["run_after"],
            conf=params["conf"],
            run_type=DagRunType.MANUAL,
            triggered_by=triggered_by,
            triggering_user_name=user.get_display_name(),
            state=DagRunState.QUEUED,
            partition_key=params["partition_key"],
            bundle_version=body.bundle_version,
            dag_version=preloaded_dag_version,
            partition_date=params["partition_date"],
            session=session,
        )

        dag_run_note = body.note
        if dag_run_note:
            current_user_id = user.get_id()
            dag_run.note = (dag_run_note, current_user_id)
        return dag_run

    except (ParamValidationError, ValueError) as e:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(e)) from e
    except DagVersionNotFound as e:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(e)) from e


@dag_run_router.get(
    "/{dag_run_id}/wait",
    tags=["experimental"],
    summary="Experimental: Wait for a dag run to complete, and return task results if requested.",
    description="🚧 This is an experimental endpoint and may change or be removed without notice.Successful response are streamed as newline-delimited JSON (NDJSON). Each line is a JSON object representing the Dag run state.",
    responses={
        **create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]),
        status.HTTP_200_OK: {
            "description": "Successful Response",
            "content": {
                Mimetype.NDJSON: {
                    "schema": {
                        "type": "string",
                        "example": textwrap.dedent(
                            """\
                {"state": "running"}
                {"state": "success", "results": {"op": 42}}
                """
                        ),
                    }
                }
            },
        },
    },
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
)
def wait_dag_run_until_finished(
    dag_id: str,
    dag_run_id: str,
    dag_bag: DagBagDep,
    session: SessionDep,
    user: GetUserDep,
    interval: Annotated[float, Query(gt=0.0, description="Seconds to wait between dag run state checks")],
    result_task_ids: Annotated[
        list[str] | None,
        Query(
            alias="result",
            description=(
                "Collect result XCom from task. Can be set multiple times. "
                "If unset, return value of the return task as specified in the "
                "dag (in present) is returned by default."
            ),
        ),
    ] = None,
):
    "Wait for a dag run until it finishes, and return its result(s)."
    if not get_auth_manager().is_authorized_dag(
        method="GET",
        access_entity=DagAccessEntity.XCOM,
        # The route dependency above already authorizes RUN access with the Dag's team resolved;
        # this second, XCom-specific check has to resolve it the same way, or the two checks ask
        # a team-aware auth manager about differently-scoped resources.
        details=DagDetails(id=dag_id, team_name=DagModel.get_team_name(dag_id, session=session)),
        user=user,
    ):
        if result_task_ids:
            raise HTTPException(
                status.HTTP_403_FORBIDDEN,
                "User is not authorized to read XCom data for this Dag",
            )
        result_task_ids = []  # Explicitly not returning any XCom results.
    dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id))
    if dag_run is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
        )
    waiter = DagRunWaiter(
        dag_id=dag_id,
        run_id=dag_run_id,
        interval=interval,
        result_task_ids=result_task_ids,
    )
    waiter.validate_result_selection(dag_run, dag_bag, session=session)
    return StreamingResponse(waiter.wait())


@dag_run_router.post(
    "/list",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
)
def get_list_dag_runs_batch(
    dag_id: Literal["~"],
    body: DAGRunsBatchBody,
    readable_dag_runs_filter: ReadableDagRunsFilterDep,
    session: SessionDep,
    dag_bag: DagBagDep,
) -> DAGRunCollectionResponse:
    """Get a list of Dag Runs."""
    dag_ids = FilterParam(DagRun.dag_id, body.dag_ids, FilterOptionEnum.IN)
    logical_date = RangeFilter(
        Range(
            lower_bound_gte=body.logical_date_gte,
            lower_bound_gt=body.logical_date_gt,
            upper_bound_lte=body.logical_date_lte,
            upper_bound_lt=body.logical_date_lt,
        ),
        attribute=DagRun.logical_date,
    )
    run_after = RangeFilter(
        Range(
            lower_bound_gte=body.run_after_gte,
            lower_bound_gt=body.run_after_gt,
            upper_bound_lte=body.run_after_lte,
            upper_bound_lt=body.run_after_lt,
        ),
        attribute=DagRun.run_after,
    )
    start_date = RangeFilter(
        Range(
            lower_bound_gte=body.start_date_gte,
            lower_bound_gt=body.start_date_gt,
            upper_bound_lte=body.start_date_lte,
            upper_bound_lt=body.start_date_lt,
        ),
        attribute=DagRun.start_date,
    )
    end_date = RangeFilter(
        Range(
            lower_bound_gte=body.end_date_gte,
            lower_bound_gt=body.end_date_gt,
            upper_bound_lte=body.end_date_lte,
            upper_bound_lt=body.end_date_lt,
        ),
        attribute=DagRun.end_date,
    )
    duration = RangeFilter(
        Range(
            lower_bound_gte=body.duration_gte,
            lower_bound_gt=body.duration_gt,
            upper_bound_lte=body.duration_lte,
            upper_bound_lt=body.duration_lt,
        ),
        attribute=DagRun.duration,  # type: ignore[arg-type]
    )
    conf_contains = FilterParam(DagRun.conf, body.conf_contains, FilterOptionEnum.CONTAINS)
    state = FilterParam(DagRun.state, body.states, FilterOptionEnum.ANY_EQUAL)

    offset = OffsetFilter(body.page_offset)
    limit = LimitFilter(body.page_limit)

    order_by = SortParam(
        [
            "id",
            "state",
            "dag_id",
            "run_after",
            "logical_date",
            "run_id",
            "start_date",
            "end_date",
            "updated_at",
            "conf",
        ],
        DagRun,
        {"dag_run_id": "run_id"},
    ).set_value([body.order_by] if body.order_by else None)

    base_query = select(DagRun).options(*eager_load_dag_run_for_list())

    readable_dag_ids = readable_dag_runs_filter.value or set()
    # FilterParam ignores empty lists, so both None and [] match every readable Dag.
    candidate_dag_ids = readable_dag_ids & set(body.dag_ids) if body.dag_ids else readable_dag_ids
    base_query, conf_filter_excluded_dag_count = _apply_password_conf_guards(
        base_query,
        candidate_dag_ids,
        sorting_by_conf=_is_sorting_by_conf(body.order_by),
        filtering_by_conf=bool(body.conf_contains),
        session=session,
    )

    dag_runs_select, total_entries = paginated_select(
        statement=base_query,
        filters=[
            dag_ids,
            logical_date,
            run_after,
            start_date,
            end_date,
            duration,
            conf_contains,
            state,
            readable_dag_runs_filter,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    dag_runs = list(session.scalars(dag_runs_select))
    attach_dag_versions_to_runs(dag_runs, session=session)

    return DAGRunCollectionResponse(
        dag_runs=_with_dags(dag_runs, dag_bag, session),
        total_entries=total_entries,
        conf_filter_excluded_dag_count=conf_filter_excluded_dag_count,
    )

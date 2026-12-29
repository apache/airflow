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

import json
from datetime import datetime
from typing import TYPE_CHECKING, Annotated, cast
from uuid import UUID

from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import and_, delete, exists, func, select, true
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import joinedload, subqueryload

from airflow._shared.timezones import timezone
from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.common.dagbag import DagBagDep, get_latest_version_of_dag
from airflow.api_fastapi.common.db.assets import eager_load_asset_reference_teams
from airflow.api_fastapi.common.db.common import SessionDep, apply_filters_to_select, paginated_select
from airflow.api_fastapi.common.parameters import (
    BaseParam,
    FilterParam,
    OptionalDateTimeQuery,
    QueryAssetAliasNamePatternSearch,
    QueryAssetAliasNamePrefixPatternSearch,
    QueryAssetDagIdPatternSearch,
    QueryAssetEventExtraFilter,
    QueryAssetEventPartitionKeyFilter,
    QueryAssetEventPartitionKeyRegex,
    QueryAssetNamePatternSearch,
    QueryAssetNamePrefixPatternSearch,
    QueryLimit,
    QueryOffset,
    QueryUriExactMatch,
    QueryUriPatternSearch,
    QueryUriPrefixPatternSearch,
    RangeFilter,
    SortParam,
    datetime_range_filter_factory,
    filter_param_factory,
)
from airflow.api_fastapi.common.parameters.asset import (
    QueryAssetEventTriggerIdFilter,
    QueryAssetTriggerIdFilter,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.compat import HTTP_422_UNPROCESSABLE_CONTENT
from airflow.api_fastapi.core_api.datamodels.assets import (
    AssetAliasCollectionResponse,
    AssetAliasResponse,
    AssetCollectionResponse,
    AssetDeadlineAlertResponse,
    AssetDeadlineInstanceResponse,
    AssetDeadlinesResponse,
    AssetEventCollectionResponse,
    AssetEventResponse,
    AssetResponse,
    AssetWatcherPatchBody,
    AssetWatcherResponse,
    CreateAssetEventsBody,
    MaterializeAssetBody,
    QueuedEventCollectionResponse,
    QueuedEventResponse,
)
from airflow.api_fastapi.core_api.datamodels.dag_run import DAGRunResponse
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    EditableDagsFilterDep,
    GetUserDep,
    ReadableAssetEventsByAssetFilterDep,
    ReadableAssetEventsFilterDep,
    ReadableAssetsFilterDep,
    ReadableDagsFilterDep,
    requires_access_asset,
    requires_access_asset_alias,
    requires_access_dag,
)
from airflow.api_fastapi.core_api.services.public.assets import load_source_region, serialize_asset_events
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.assets.manager import asset_manager
from airflow.configuration import conf
from airflow.exceptions import DagVersionNotFound, ParamValidationError
from airflow.models.asset import (
    AssetAliasModel,
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
    AssetWatcherModel,
    PartitionedAssetKeyLog,
    TaskOutletAssetReference,
)
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.trigger import Trigger
from airflow.utils.sqlalchemy import get_dialect_name, with_row_locks
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from sqlalchemy.engine import Result
    from sqlalchemy.orm import Session
    from sqlalchemy.sql import ColumnElement, Select

    from airflow.api_fastapi.core_api.base import OrmClause

assets_router = AirflowRouter(tags=["Asset"])


def _generate_queued_event_where_clause(
    *,
    model: type[AssetDagRunQueue] | type[PartitionedAssetKeyLog] = AssetDagRunQueue,
    asset_id: int | None = None,
    dag_id: str | None = None,
    before: datetime | str | None = None,
    permitted_dag_ids: set[str] | None = None,
) -> list[ColumnElement[bool]]:
    """Get the asset, Dag and time filters shared by the queued event tables."""
    where_clause: list[ColumnElement[bool]] = []
    if dag_id is not None:
        where_clause.append(model.target_dag_id == dag_id)
    if asset_id is not None:
        where_clause.append(model.asset_id == asset_id)
    if before is not None:
        where_clause.append(model.created_at < before)
    if permitted_dag_ids is not None:
        where_clause.append(model.target_dag_id.in_(permitted_dag_ids))
    return where_clause


QueuedEventPartitionKeyQuery = Annotated[
    str | None,
    Query(
        description=(
            "Delete queued events of partitioned assets emitted for this partition key whose "
            "Dag run has not been created yet, instead of queued events of non-partitioned assets. "
            "The key is matched against the partition key the asset event was emitted for, not "
            "against the partition keys of the Dag runs the event feeds; a partition mapper can "
            "make them differ."
        ),
    ),
]


def _delete_pending_partitioned_queued_events(
    *,
    partition_key: str,
    session: Session,
    asset_id: int | None = None,
    dag_id: str | None = None,
    before: datetime | str | None = None,
    permitted_dag_ids: set[str] | None = None,
) -> int:
    """
    Delete queued partitioned asset events whose Dag run has not been created yet.

    ``partition_key`` is matched against the partition key of the asset event, as in
    ``POST /assets/{asset_id}/materialize``, not against the partition keys of the Dag
    runs the event feeds; a partition mapper can make them differ.

    Only events of an existing ``AssetPartitionDagRun`` whose Dag run has not been created
    yet are deleted; ``PartitionedAssetKeyLog`` rows left behind once their Dag run was
    deleted are history, not queued events. Pending ``AssetPartitionDagRun`` rows left
    without any contributing events are deleted afterwards, so clearing some of the events
    of a partition keeps the partition waiting for them rather than dropping the progress
    made by the others.

    Both deletes are restricted to the partitions this call actually clears events from. A
    pending partition that is already empty for an unrelated reason belongs to whoever left
    it behind, and a call that never matched any of its events must not remove it.

    :return: The number of deleted queued events.
    """
    pakl_where_clause = _generate_queued_event_where_clause(
        model=PartitionedAssetKeyLog,
        asset_id=asset_id,
        dag_id=dag_id,
        before=before,
        permitted_dag_ids=permitted_dag_ids,
    )
    pakl_where_clause.append(PartitionedAssetKeyLog.source_partition_key == partition_key)
    pakl_of_apdr = PartitionedAssetKeyLog.asset_partition_dag_run_id == AssetPartitionDagRun.id

    # Locking the partitions serialises calls that clear different assets of the same one.
    # Under READ COMMITTED each would otherwise still see the events the other has deleted
    # but not committed, conclude the partition is not empty, and leave it pending forever.
    apdr_ids = session.scalars(
        with_row_locks(
            select(AssetPartitionDagRun.id).where(
                AssetPartitionDagRun.created_dag_run_id.is_(None),
                exists().where(pakl_of_apdr, *pakl_where_clause),
            ),
            session=session,
            key_share=False,
        )
    ).all()
    if not apdr_ids:
        return 0

    # Nothing is loaded into the session beforehand, so skip synchronizing it; the subquery
    # criteria would otherwise make SQLAlchemy read back the deleted keys.
    pakl_result = cast(
        "CursorResult",
        session.execute(
            delete(PartitionedAssetKeyLog)
            .where(
                *pakl_where_clause,
                PartitionedAssetKeyLog.asset_partition_dag_run_id.in_(apdr_ids),
            )
            .execution_options(synchronize_session=False)
        ),
    )

    session.execute(
        delete(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id.in_(apdr_ids), ~exists().where(pakl_of_apdr))
        .execution_options(synchronize_session=False)
    )
    return pakl_result.rowcount


def _build_queued_event_not_found_detail(subject: str, partition_key: str | None) -> str:
    if partition_key is not None:
        subject = f"{subject} and partition_key: `{partition_key}`"
    return f"{subject} was not found"


class OnlyActiveFilter(BaseParam[bool]):
    """Filter on asset activeness."""

    def to_orm(self, select: Select) -> Select:
        if self.value and self.skip_none:
            return select.where(AssetModel.active.has())
        return select

    @classmethod
    def depends(cls, only_active: bool = True) -> OnlyActiveFilter:
        return cls().set_value(only_active)


@assets_router.get(
    "/assets",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_asset(method="GET")),
        Depends(requires_access_asset_alias(method="GET")),
    ],
)
def get_assets(
    limit: QueryLimit,
    offset: QueryOffset,
    name_pattern: QueryAssetNamePatternSearch,
    name_prefix_pattern: QueryAssetNamePrefixPatternSearch,
    uri: QueryUriExactMatch,
    uri_pattern: QueryUriPatternSearch,
    uri_prefix_pattern: QueryUriPrefixPatternSearch,
    dag_ids: QueryAssetDagIdPatternSearch,
    trigger_id: QueryAssetTriggerIdFilter,
    only_active: Annotated[OnlyActiveFilter, Depends(OnlyActiveFilter.depends)],
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["id", "name", "uri", "created_at", "updated_at"], AssetModel).dynamic_depends()),
    ],
    readable_assets_filter: ReadableAssetsFilterDep,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
) -> AssetCollectionResponse:
    """Get assets."""
    # Build a query that will be used to retrieve the ID and timestamp of the latest AssetEvent
    last_asset_events = (
        select(AssetEvent.asset_id, func.max(AssetEvent.timestamp).label("last_timestamp"))
        .group_by(AssetEvent.asset_id)
        .subquery()
    )

    # First, we're pulling the Asset ID, AssetEvent ID, and AssetEvent timestamp for the latest (last)
    # AssetEvent. We'll eventually OUTER JOIN this to the AssetModel
    asset_event_query = (
        select(
            AssetEvent.asset_id,  # The ID of the Asset, which we'll need to JOIN to the AssetModel
            func.max(AssetEvent.id).label("last_asset_event_id"),  # The ID of the last AssetEvent
            func.max(AssetEvent.timestamp).label("last_asset_event_timestamp"),
        )
        .join(
            last_asset_events,
            and_(
                AssetEvent.asset_id == last_asset_events.c.asset_id,
                AssetEvent.timestamp == last_asset_events.c.last_timestamp,
            ),
        )
        .group_by(AssetEvent.asset_id)
        .subquery()
    )

    assets_select_statement = select(
        AssetModel,
        asset_event_query.c.last_asset_event_id,  # This should be the AssetEvent.id
        asset_event_query.c.last_asset_event_timestamp,
    ).outerjoin(asset_event_query, AssetModel.id == asset_event_query.c.asset_id)

    assets_select, total_entries = paginated_select(
        statement=assets_select_statement,
        filters=[
            only_active,
            name_pattern,
            name_prefix_pattern,
            uri,
            uri_pattern,
            uri_prefix_pattern,
            dag_ids,
            trigger_id,
            readable_assets_filter,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    # The below type annotation is acceptable on SQLA2.1, but not on 2.0
    assets_rows: Result[*tuple[AssetModel, int, datetime]] = session.execute(  # type: ignore[type-arg]
        assets_select.options(
            *eager_load_asset_reference_teams(),
            subqueryload(AssetModel.consuming_tasks),
            subqueryload(AssetModel.aliases),
            subqueryload(AssetModel.watchers)
            .joinedload(AssetWatcherModel.trigger)
            .joinedload(Trigger.triggerer_job),
            subqueryload(AssetModel.watchers)
            .joinedload(AssetWatcherModel.trigger)
            .selectinload(Trigger.asset_watchers),
        )
    )

    # Nested Dag and task references are narrowed to the Dags the caller may read.
    assets = [
        AssetResponse.from_asset_row(
            asset,
            last_asset_event_id,
            last_asset_event_timestamp,
            readable_dag_ids=readable_dags_filter.value,
        )
        for asset, last_asset_event_id, last_asset_event_timestamp in assets_rows
    ]

    return AssetCollectionResponse(
        assets=assets,
        total_entries=total_entries,
    )


@assets_router.get(
    "/assets/aliases",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_asset_alias(method="GET"))],
)
def get_asset_aliases(
    limit: QueryLimit,
    offset: QueryOffset,
    name_pattern: QueryAssetAliasNamePatternSearch,
    name_prefix_pattern: QueryAssetAliasNamePrefixPatternSearch,
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["id", "name"], AssetAliasModel).dynamic_depends()),
    ],
    session: SessionDep,
) -> AssetAliasCollectionResponse:
    """Get asset aliases."""
    asset_aliases_select, total_entries = paginated_select(
        statement=select(AssetAliasModel),
        filters=[name_pattern, name_prefix_pattern],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    return AssetAliasCollectionResponse(
        asset_aliases=session.scalars(asset_aliases_select),
        total_entries=total_entries,
    )


@assets_router.get(
    "/assets/aliases/{asset_alias_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_asset_alias(method="GET"))],
)
def get_asset_alias(asset_alias_id: int, session: SessionDep):
    """Get an asset alias."""
    alias = session.scalar(select(AssetAliasModel).where(AssetAliasModel.id == asset_alias_id))
    if alias is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Asset Alias with ID: `{asset_alias_id}` was not found",
        )
    return AssetAliasResponse.model_validate(alias)


@assets_router.get(
    "/assets/events",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_asset(method="GET"))],
)
def get_asset_events(
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "source_task_id",
                    "source_dag_id",
                    "source_run_id",
                    "source_map_index",
                    "timestamp",
                ],
                AssetEvent,
            ).dynamic_depends("timestamp")
        ),
    ],
    asset_id: Annotated[
        FilterParam[int | None], Depends(filter_param_factory(AssetEvent.asset_id, int | None))
    ],
    trigger_id: QueryAssetEventTriggerIdFilter,
    source_dag_id: Annotated[
        FilterParam[str | None], Depends(filter_param_factory(AssetEvent.source_dag_id, str | None))
    ],
    source_task_id: Annotated[
        FilterParam[str | None], Depends(filter_param_factory(AssetEvent.source_task_id, str | None))
    ],
    source_task_instance_id: Annotated[
        FilterParam[UUID | None],
        Depends(filter_param_factory(AssetEvent.source_task_instance_id, UUID | None)),
    ],
    source_run_id: Annotated[
        FilterParam[str | None], Depends(filter_param_factory(AssetEvent.source_run_id, str | None))
    ],
    source_map_index: Annotated[
        FilterParam[int | None], Depends(filter_param_factory(AssetEvent.source_map_index, int | None))
    ],
    partition_key: QueryAssetEventPartitionKeyFilter,
    partition_key_regexp_pattern: QueryAssetEventPartitionKeyRegex,
    name_pattern: QueryAssetNamePatternSearch,
    name_prefix_pattern: QueryAssetNamePrefixPatternSearch,
    extra_filter: QueryAssetEventExtraFilter,
    timestamp_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("timestamp", AssetEvent))],
    readable_asset_events_filter: ReadableAssetEventsFilterDep,
    readable_asset_events_by_asset_filter: ReadableAssetEventsByAssetFilterDep,
    session: SessionDep,
) -> AssetEventCollectionResponse:
    """Get asset events."""
    # The regexp partition-key filter bounds the query runtime automatically (its dependency applies
    # ``apply_regex_query_timeout`` to this request's session), so no explicit wrapping is needed here.
    base_statement = select(AssetEvent)
    if name_pattern.value is not None or name_prefix_pattern.value is not None:
        base_statement = base_statement.join(AssetModel, AssetEvent.asset_id == AssetModel.id)

    filters: list[OrmClause] = [
        asset_id,
        source_dag_id,
        source_task_id,
        source_task_instance_id,
        source_run_id,
        source_map_index,
        partition_key,
        partition_key_regexp_pattern,
        name_pattern,
        name_prefix_pattern,
        extra_filter,
        timestamp_range,
        readable_asset_events_filter,
        readable_asset_events_by_asset_filter,
    ]
    assets_event_select, total_entries = paginated_select(
        statement=base_statement,
        filters=[trigger_id, *filters],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    if trigger_id.value is not None and get_dialect_name(session) != "sqlite":
        # The page is among each watched asset's own first offset + limit events, which
        # idx_asset_id_timestamp reads without ordering every event of a busy asset. SQLite has no LATERAL.
        watched = (
            select(AssetWatcherModel.asset_id)
            .where(AssetWatcherModel.trigger_id == trigger_id.value)
            .distinct()
            .subquery()
        )
        per_asset = (
            order_by.to_orm(
                apply_filters_to_select(
                    statement=base_statement.with_only_columns(AssetEvent.id).where(
                        AssetEvent.asset_id == watched.c.asset_id
                    ),
                    filters=filters,
                )
            )
            .limit((offset.value or 0) + cast("int", limit.value))
            .lateral()
        )
        assets_event_select = assets_event_select.where(
            AssetEvent.id.in_(select(per_asset.c.id).select_from(watched).join(per_asset, true()))
        )

    assets_event_select = assets_event_select.options(
        subqueryload(AssetEvent.created_dagruns), joinedload(AssetEvent.asset), load_source_region()
    )
    # Materialize here (not lazily during response serialization) so the regexp query runs while the
    # dependency-applied timeout is still active.
    assets_events = session.scalars(assets_event_select).all()

    return AssetEventCollectionResponse(
        asset_events=serialize_asset_events(
            assets_events, readable_dag_ids=readable_asset_events_filter.value, session=session
        ),
        total_entries=total_entries,
    )


@assets_router.post(
    "/assets/events",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND, HTTP_422_UNPROCESSABLE_CONTENT]),
    dependencies=[
        Depends(requires_access_asset(method="POST", asset_id_from_body=True)),
        Depends(action_logging()),
    ],
)
def create_asset_event(
    body: CreateAssetEventsBody,
    session: SessionDep,
    user: GetUserDep,
) -> AssetEventResponse:
    """Create asset events."""
    asset_model = session.scalar(
        select(AssetModel)
        .where(AssetModel.id == body.asset_id)
        .options(joinedload(AssetModel.active))
        .limit(1)
    )
    if not asset_model:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Asset with ID: `{body.asset_id}` was not found")
    if not asset_model.active:
        raise HTTPException(
            HTTP_422_UNPROCESSABLE_CONTENT,
            f"Asset with ID: `{body.asset_id}` is not active, so an asset event cannot be created for it",
        )
    timestamp = timezone.utcnow()

    api_user_teams: set[str] = set()
    api_allow_consumer_teams: list[str] | None = None
    api_allow_global_consumers: bool = True
    if conf.getboolean("core", "multi_team"):
        api_user_teams = get_auth_manager().get_authorized_teams(user=user)
        if body.access_control:
            api_allow_consumer_teams = body.access_control.consumer_teams
            api_allow_global_consumers = body.access_control.allow_global

    assets_event = asset_manager.register_asset_change(
        asset=asset_model,
        timestamp=timestamp,
        extra=body.extra,
        partition_key=body.partition_key,
        source_is_api=True,
        api_user_teams=api_user_teams,
        api_allow_consumer_teams=api_allow_consumer_teams,
        api_allow_global_consumers=api_allow_global_consumers,
        session=session,
    )

    if not assets_event:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Asset with ID: `{body.asset_id}` was not found")
    return AssetEventResponse.model_validate(assets_event)


@assets_router.post(
    "/assets/{asset_id}/materialize",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]
    ),
    dependencies=[Depends(requires_access_asset(method="POST")), Depends(action_logging())],
)
def materialize_asset(
    asset_id: int,
    dag_bag: DagBagDep,
    user: GetUserDep,
    session: SessionDep,
    body: MaterializeAssetBody,
) -> DAGRunResponse:
    """Materialize an asset by triggering a Dag run that produces it."""
    dag_id_it = iter(
        session.scalars(
            select(TaskOutletAssetReference.dag_id)
            .where(TaskOutletAssetReference.asset_id == asset_id)
            .group_by(TaskOutletAssetReference.dag_id)
            .limit(2)
        )
    )

    if (dag_id := next(dag_id_it, None)) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"No Dag materializes asset with ID: {asset_id}")
    if next(dag_id_it, None) is not None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"More than one Dag materializes asset with ID: {asset_id}",
        )

    if not get_auth_manager().is_authorized_dag(
        method="POST",
        access_entity=DagAccessEntity.RUN,
        # The Dag is resolved from the asset here rather than named by the caller, so its team has
        # to be looked up too. A team-aware auth manager distinguishes a team-scoped Dag from a
        # global one by this field, so leaving it None asks the wrong question.
        details=DagDetails(id=dag_id, team_name=DagModel.get_team_name(dag_id, session=session)),
        user=user,
    ):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            f"User is not authorized to trigger a run for Dag: {dag_id} that materializes this asset",
        )

    dag = get_latest_version_of_dag(dag_bag, dag_id, session)

    try:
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
            and DagRunType.ASSET_MATERIALIZATION not in context_dag.allowed_run_types
        ):
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                f"Dag with dag_id: '{dag_id}' does not allow asset materialization runs",
            )

        params = body.validate_context(context_dag)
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
            run_type=DagRunType.ASSET_MATERIALIZATION,
            triggered_by=DagRunTriggeredByType.REST_API,
            triggering_user_name=user.get_display_name(),
            state=DagRunState.QUEUED,
            partition_key=params["partition_key"],
            partition_date=params["partition_date"],
            note=params["note"],
            session=session,
            bundle_version=body.bundle_version,
            dag_version=preloaded_dag_version,
        )
    except (ParamValidationError, ValueError) as e:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(e)) from e
    except DagVersionNotFound as e:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(e)) from e

    return dag_run


@assets_router.get(
    "/assets/{asset_id}/queuedEvents",
    dependencies=[Depends(requires_access_asset(method="GET"))],
)
def get_asset_queued_events(
    asset_id: int,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
    before: OptionalDateTimeQuery = None,
) -> QueuedEventCollectionResponse:
    """Get queued asset events for an asset."""
    where_clause = _generate_queued_event_where_clause(
        asset_id=asset_id, before=before, permitted_dag_ids=readable_dags_filter.value
    )
    query = select(AssetDagRunQueue).where(*where_clause).options(joinedload(AssetDagRunQueue.dag_model))

    dag_asset_queued_events_select, total_entries = paginated_select(statement=query)
    adrqs = session.scalars(dag_asset_queued_events_select).all()

    queued_events = [
        QueuedEventResponse(
            created_at=adrq.created_at,
            dag_id=adrq.target_dag_id,
            asset_id=adrq.asset_id,
            dag_display_name=adrq.dag_model.dag_display_name,
        )
        for adrq in adrqs
    ]

    return QueuedEventCollectionResponse(
        queued_events=queued_events,
        total_entries=total_entries,
    )


@assets_router.get(
    "/assets/{asset_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_asset(method="GET")),
        Depends(requires_access_asset_alias(method="GET")),
    ],
)
def get_asset(
    asset_id: int,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
) -> AssetResponse:
    """Get an asset."""
    # Build a subquery to be used to retrieve the latest AssetEvent by matching timestamp
    last_asset_event = (
        select(func.max(AssetEvent.timestamp)).where(AssetEvent.asset_id == asset_id).scalar_subquery()
    )

    # Now, find the latest AssetEvent details using the subquery from above
    asset_event_rows = session.execute(
        select(AssetEvent.asset_id, AssetEvent.id, AssetEvent.timestamp).where(
            AssetEvent.asset_id == asset_id, AssetEvent.timestamp == last_asset_event
        )
    ).one_or_none()

    # Retrieve the Asset; there should only be one for that asset_id
    asset = session.scalar(
        select(AssetModel)
        .where(AssetModel.id == asset_id)
        .options(
            *eager_load_asset_reference_teams(),
            joinedload(AssetModel.consuming_tasks),
            joinedload(AssetModel.watchers)
            .joinedload(AssetWatcherModel.trigger)
            .joinedload(Trigger.triggerer_job),
            joinedload(AssetModel.watchers)
            .joinedload(AssetWatcherModel.trigger)
            .selectinload(Trigger.asset_watchers),
        )
    )

    last_asset_event_id = asset_event_rows[1] if asset_event_rows else None
    last_asset_event_timestamp = asset_event_rows[2] if asset_event_rows else None

    if asset is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Asset with ID: `{asset_id}` was not found")

    # Nested Dag and task references are narrowed to the Dags the caller may read.
    return AssetResponse.from_asset_row(
        asset,
        last_asset_event_id,
        last_asset_event_timestamp,
        readable_dag_ids=readable_dags_filter.value,
    )


@assets_router.get(
    "/dags/{dag_id}/assets/queuedEvents",
    dependencies=[Depends(requires_access_asset(method="GET")), Depends(requires_access_dag(method="GET"))],
)
def get_dag_asset_queued_events(
    dag_id: str,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
    before: OptionalDateTimeQuery = None,
) -> QueuedEventCollectionResponse:
    """Get queued asset events for a Dag."""
    where_clause = _generate_queued_event_where_clause(
        dag_id=dag_id, before=before, permitted_dag_ids=readable_dags_filter.value
    )
    query = select(AssetDagRunQueue).where(*where_clause).options(joinedload(AssetDagRunQueue.dag_model))

    dag_asset_queued_events_select, total_entries = paginated_select(statement=query)
    adrqs = session.scalars(dag_asset_queued_events_select).all()

    queued_events = [
        QueuedEventResponse(
            created_at=adrq.created_at,
            dag_id=adrq.target_dag_id,
            asset_id=adrq.asset_id,
            dag_display_name=adrq.dag_model.dag_display_name,
        )
        for adrq in adrqs
    ]

    return QueuedEventCollectionResponse(
        queued_events=queued_events,
        total_entries=total_entries,
    )


@assets_router.get(
    "/dags/{dag_id}/assets/{asset_id}/queuedEvents",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_asset(method="GET")), Depends(requires_access_dag(method="GET"))],
)
def get_dag_asset_queued_event(
    dag_id: str,
    asset_id: int,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
    before: OptionalDateTimeQuery = None,
) -> QueuedEventResponse:
    """Get a queued asset event for a Dag."""
    where_clause = _generate_queued_event_where_clause(
        dag_id=dag_id, asset_id=asset_id, before=before, permitted_dag_ids=readable_dags_filter.value
    )
    query = select(AssetDagRunQueue).where(*where_clause)
    adrq = session.scalar(query)
    if not adrq:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"Queued event with dag_id: `{dag_id}` and asset_id: `{asset_id}` was not found",
        )

    return QueuedEventResponse(
        created_at=adrq.created_at,
        dag_id=adrq.target_dag_id,
        asset_id=asset_id,
        dag_display_name=adrq.dag_model.dag_display_name,
    )


@assets_router.delete(
    "/assets/{asset_id}/queuedEvents",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_asset(method="DELETE")),
        Depends(action_logging()),
    ],
)
def delete_asset_queued_events(
    asset_id: int,
    editable_dags_filter: EditableDagsFilterDep,
    session: SessionDep,
    before: OptionalDateTimeQuery = None,
    partition_key: QueuedEventPartitionKeyQuery = None,
):
    """Delete queued asset events for an asset."""
    # This route is not tied to a single Dag, so the Dag axis is enforced per row: only the
    # queued events of Dags the user may edit are deleted, and the others are left in place.
    if partition_key is not None:
        deleted = _delete_pending_partitioned_queued_events(
            partition_key=partition_key,
            asset_id=asset_id,
            before=before,
            permitted_dag_ids=editable_dags_filter.value,
            session=session,
        )
    else:
        where_clause = _generate_queued_event_where_clause(
            asset_id=asset_id, before=before, permitted_dag_ids=editable_dags_filter.value
        )
        delete_stmt = delete(AssetDagRunQueue).where(*where_clause)
        deleted = cast("CursorResult", session.execute(delete_stmt)).rowcount
    if deleted == 0:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail=_build_queued_event_not_found_detail(
                f"Queue event with asset_id: `{asset_id}`", partition_key
            ),
        )


@assets_router.delete(
    "/dags/{dag_id}/assets/queuedEvents",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(requires_access_asset(method="DELETE")),
        Depends(requires_access_dag(method="PUT")),
        Depends(action_logging()),
    ],
)
def delete_dag_asset_queued_events(
    dag_id: str,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
    before: OptionalDateTimeQuery = None,
    partition_key: QueuedEventPartitionKeyQuery = None,
):
    if partition_key is not None:
        deleted = _delete_pending_partitioned_queued_events(
            partition_key=partition_key,
            dag_id=dag_id,
            before=before,
            permitted_dag_ids=readable_dags_filter.value,
            session=session,
        )
    else:
        where_clause = _generate_queued_event_where_clause(
            dag_id=dag_id, before=before, permitted_dag_ids=readable_dags_filter.value
        )
        delete_statement = delete(AssetDagRunQueue).where(*where_clause)
        deleted = cast("CursorResult", session.execute(delete_statement)).rowcount

    if deleted == 0:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            _build_queued_event_not_found_detail(f"Queue event with dag_id: `{dag_id}`", partition_key),
        )


@assets_router.delete(
    "/dags/{dag_id}/assets/{asset_id}/queuedEvents",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(requires_access_asset(method="DELETE")),
        Depends(requires_access_dag(method="PUT")),
        Depends(action_logging()),
    ],
)
def delete_dag_asset_queued_event(
    dag_id: str,
    asset_id: int,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
    before: OptionalDateTimeQuery = None,
    partition_key: QueuedEventPartitionKeyQuery = None,
):
    """Delete a queued asset event for a Dag."""
    if partition_key is not None:
        deleted = _delete_pending_partitioned_queued_events(
            partition_key=partition_key,
            dag_id=dag_id,
            asset_id=asset_id,
            before=before,
            permitted_dag_ids=readable_dags_filter.value,
            session=session,
        )
    else:
        where_clause = _generate_queued_event_where_clause(
            dag_id=dag_id, before=before, asset_id=asset_id, permitted_dag_ids=readable_dags_filter.value
        )
        delete_statement = delete(AssetDagRunQueue).where(*where_clause)
        deleted = cast("CursorResult", session.execute(delete_statement)).rowcount
    if deleted == 0:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail=_build_queued_event_not_found_detail(
                f"Queued event with dag_id: `{dag_id}` and asset_id: `{asset_id}`", partition_key
            ),
        )


@assets_router.patch(
    "/assets/{asset_id}/watchers/{trigger_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_asset(method="PUT")),
        Depends(action_logging()),
    ],
)
def patch_asset_watcher(
    asset_id: int,
    trigger_id: int,
    patch_body: AssetWatcherPatchBody,
    session: SessionDep,
) -> AssetWatcherResponse:
    """Pause or resume an asset watcher."""
    watcher = session.scalar(
        select(AssetWatcherModel)
        .where(
            AssetWatcherModel.asset_id == asset_id,
            AssetWatcherModel.trigger_id == trigger_id,
        )
        .options(joinedload(AssetWatcherModel.trigger))
    )
    if watcher is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"Asset watcher with asset_id: {asset_id} and trigger_id: {trigger_id} was not found",
        )

    # Only the watcher row is written; the triggerer that owns the trigger releases it once it is
    # paused (Trigger.release_paused), so concurrent pauses of watchers sharing it cannot race.
    watcher.is_paused = patch_body.is_paused
    session.flush()

    return AssetWatcherResponse(
        name=watcher.name,
        trigger_id=watcher.trigger_id,
        created_date=watcher.trigger.created_date,
        status=watcher.trigger.status(),
        is_paused=watcher.is_paused,
    )


@assets_router.get(
    "/assets/{asset_id}/deadlines",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_asset(method="GET")),
        Depends(requires_access_asset_alias(method="GET")),
    ],
)
def get_asset_deadlines(
    asset_id: int,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
) -> AssetDeadlinesResponse:
    """
    Get configured deadline rules and scheduled/missed deadline instances for an asset.

    Only rules declared by Dags the user can read, and the instances of these rules, are returned.
    """
    from airflow.models.dag import DagModel
    from airflow.models.deadline import Deadline
    from airflow.models.deadline_alert import DeadlineAlert
    from airflow.models.serialized_dag import SerializedDagModel

    asset = session.scalar(select(AssetModel.id).where(AssetModel.id == asset_id))
    if asset is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Asset with id: `{asset_id}` was not found")

    alert_rows = session.execute(
        select(DeadlineAlert, SerializedDagModel.dag_id)
        .outerjoin(SerializedDagModel, DeadlineAlert.serialized_dag_id == SerializedDagModel.id)
        .where(DeadlineAlert.asset_id == asset_id)
        .order_by(DeadlineAlert.is_producer.desc(), DeadlineAlert.created_at.asc())
    ).all()
    deadlines = session.scalars(
        select(Deadline).where(Deadline.asset_id == asset_id).order_by(Deadline.deadline_time.asc())
    ).all()

    alert_dag_ids = sorted({dag_id for _, dag_id in alert_rows if dag_id is not None})
    latest_active_sdag_ids: set[UUID] = (
        set(
            session.scalars(
                SerializedDagModel._latest_by_version_select(dag_ids=alert_dag_ids)
                .join(SerializedDagModel.dag_model)
                .where(DagModel.is_stale.is_(False))
                .with_only_columns(SerializedDagModel.id)
            ).all()
        )
        if alert_dag_ids
        else set()
    )

    readable_dag_ids = readable_dags_filter.value or set()

    def _is_readable(dag_id: str | None) -> bool:
        return dag_id is None or dag_id in readable_dag_ids

    # Mirror Deadline.schedule_asset_deadlines pool key so shared windows list every active Dag.
    def _get_alert_pool_key(alert: DeadlineAlert) -> tuple[str | None, str, str, str]:
        return (
            alert.cron,
            json.dumps(alert.interval, sort_keys=True, default=str),
            json.dumps(alert.callback_def, sort_keys=True, default=str),
            json.dumps(alert.on_resolve_callback_def, sort_keys=True, default=str),
        )

    def _is_active_alert(alert: DeadlineAlert) -> bool:
        return not alert.is_retired and (
            alert.serialized_dag_id is None or alert.serialized_dag_id in latest_active_sdag_ids
        )

    alert_by_id: dict[UUID, tuple[DeadlineAlert, str | None]] = {}
    pools: dict[tuple[str | None, str, str, str], list[tuple[DeadlineAlert, str | None]]] = {}
    for a, dag_id in alert_rows:
        alert_by_id[a.id] = (a, dag_id)
        if _is_active_alert(a):
            pools.setdefault(_get_alert_pool_key(a), []).append((a, dag_id))
    for pool in pools.values():
        pool.sort(key=lambda entry: entry[1] or "")

    def _find_readable_alerts(deadline: Deadline) -> list[tuple[DeadlineAlert, str | None]]:
        """Return the alerts sharing the deadline that the user can read, its own alert first."""
        if deadline.deadline_alert_id not in alert_by_id:
            return []
        own_entry = alert_by_id[deadline.deadline_alert_id]
        entries = [own_entry]
        if _is_active_alert(own_entry[0]):
            entries += [
                entry for entry in pools[_get_alert_pool_key(own_entry[0])] if entry[0] is not own_entry[0]
            ]
        return [entry for entry in entries if _is_readable(entry[1])]

    instances = []
    for d in deadlines:
        readable_alerts = _find_readable_alerts(d)
        if not readable_alerts:
            continue
        instances.append(
            AssetDeadlineInstanceResponse(
                id=d.id,
                deadline_time=d.deadline_time,
                missed=d.missed,
                resolved_at=d.resolved_at,
                is_late=d.is_late,
                partition_key=d.partition_key,
                deadline_alert_id=readable_alerts[0][0].id,
                dag_ids=list(dict.fromkeys(dag_id for _, dag_id in readable_alerts if dag_id is not None)),
                is_producer=readable_alerts[0][0].is_producer,
                created_at=d.created_at,
            )
        )

    return AssetDeadlinesResponse(
        alerts=[
            AssetDeadlineAlertResponse(
                id=a.id,
                dag_id=dag_id,
                name=a.name,
                cron=a.cron,
                interval=a.interval,
                is_producer=a.is_producer,
                created_at=a.created_at,
            )
            for a, dag_id in alert_rows
            if _is_active_alert(a) and _is_readable(dag_id)
        ],
        deadlines=instances,
    )

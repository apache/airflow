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

from fastapi import Depends, HTTPException, Query, Response, status
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import delete, func, insert, select, update
from sqlalchemy.orm import selectinload

from airflow._shared.timezones.timezone import coerce_datetime, utcnow
from airflow.api.common import delete_dag as delete_dag_module
from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.common.asset_expression import redact_asset_expression
from airflow.api_fastapi.common.dagbag import DagBagDep, get_latest_version_of_dag
from airflow.api_fastapi.common.db.common import SessionDep, apply_filters_to_select, paginated_select
from airflow.api_fastapi.common.db.dags import eager_load_teams, generate_dag_with_latest_run_query
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    QueryAssetDependencyFilter,
    QueryBundleNameFilter,
    QueryBundleVersionFilter,
    QueryDagDisplayNamePatternSearch,
    QueryDagDisplayNamePrefixPatternSearch,
    QueryDagIdPatternSearch,
    QueryDagIdPatternSearchWithNone,
    QueryDagIdPrefixPatternSearch,
    QueryDagIdPrefixPatternSearchWithNone,
    QueryExcludeStaleFilter,
    QueryFavoriteFilter,
    QueryHasAssetScheduleFilter,
    QueryHasImportErrorsFilter,
    QueryLastDagRunStateFilter,
    QueryLimit,
    QueryOffset,
    QueryOwnersFilter,
    QueryPausedFilter,
    QueryTagsFilter,
    RangeFilter,
    SortParam,
    _transform_dag_run_states,
    datetime_range_filter_factory,
    filter_param_factory,
)
from airflow.api_fastapi.common.partition_helpers import suggest_partition_key_for_dag
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.compat import HTTP_422_UNPROCESSABLE_CONTENT
from airflow.api_fastapi.core_api.datamodels.common import (
    BulkBody,
    BulkResponse,
    validate_asset_expression,
)
from airflow.api_fastapi.core_api.datamodels.dags import (
    BulkDAGBody,
    DAGCollectionResponse,
    DAGDetailsResponse,
    DAGPatchBody,
    DAGPatchBodyPartial,
    DAGResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    EditableDagsFilterDep,
    GetUserDep,
    ReadableAssetsFilterDep,
    ReadableDagsFilterDep,
    requires_access_dag,
    requires_access_dag_bulk,
)
from airflow.api_fastapi.core_api.services.public.dags import BulkDagService, get_scheduling_state
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.exceptions import AirflowException, DagNotFound
from airflow.models import DagModel
from airflow.models.dag_favorite import DagFavorite
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun
from airflow.utils.sqlalchemy import with_row_locks
from airflow.utils.state import DagRunState, DagSchedulingState

dags_router = AirflowRouter(tags=["DAG"], prefix="/dags")


_DAG_RUN_ORDER_BY_KEYS = {"last_run_state", "last_run_start_date"}


@dags_router.get("", dependencies=[Depends(requires_access_dag(method="GET"))])
def get_dags(
    limit: QueryLimit,
    offset: QueryOffset,
    tags: QueryTagsFilter,
    owners: QueryOwnersFilter,
    dag_id_pattern: QueryDagIdPatternSearch,
    dag_id_prefix_pattern: QueryDagIdPrefixPatternSearch,
    dag_display_name_pattern: QueryDagDisplayNamePatternSearch,
    dag_display_name_prefix_pattern: QueryDagDisplayNamePrefixPatternSearch,
    exclude_stale: QueryExcludeStaleFilter,
    paused: QueryPausedFilter,
    has_import_errors: QueryHasImportErrorsFilter,
    last_dag_run_state: QueryLastDagRunStateFilter,
    bundle_name: QueryBundleNameFilter,
    bundle_version: QueryBundleVersionFilter,
    has_asset_schedule: QueryHasAssetScheduleFilter,
    asset_dependency: QueryAssetDependencyFilter,
    dag_run_start_date_range: Annotated[
        RangeFilter, Depends(datetime_range_filter_factory("dag_run_start_date", DagRun, "start_date"))
    ],
    dag_run_end_date_range: Annotated[
        RangeFilter, Depends(datetime_range_filter_factory("dag_run_end_date", DagRun, "end_date"))
    ],
    dag_run_state: Annotated[
        FilterParam[list[str]],
        Depends(
            filter_param_factory(
                DagRun.state,
                list[str],
                FilterOptionEnum.ANY_EQUAL,
                "dag_run_state",
                default_factory=list,
                transform_callable=_transform_dag_run_states,
            )
        ),
    ],
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                ["dag_id", "dag_display_name", "next_dagrun"],
                DagModel,
                {"last_run_state": DagRun.state, "last_run_start_date": DagRun.start_date},
            ).dynamic_depends()
        ),
    ],
    readable_dags_filter: ReadableDagsFilterDep,
    user: GetUserDep,
    session: SessionDep,
    is_favorite: QueryFavoriteFilter,
    timetable_type: Annotated[
        FilterParam[list[str] | None],
        Depends(filter_param_factory(DagModel.timetable_type, list[str], FilterOptionEnum.IN)),
    ],
    is_scheduled: Annotated[
        bool | None,
        Query(description="Filter Dags by whether their timetable can create scheduled runs."),
    ] = None,
) -> DAGCollectionResponse:
    """Get all Dags."""
    filters_on_dag_runs = (
        dag_run_start_date_range.is_active()
        or dag_run_end_date_range.is_active()
        or bool(dag_run_state.value)
        or last_dag_run_state.value is not None
        or any(key.lstrip("-") in _DAG_RUN_ORDER_BY_KEYS for key in order_by.value or [])
    )
    # The response carries no run, but which Dags match a run filter or come first in a run sort
    # reveals run states and times, so these need the same permission as listing the runs.
    if filters_on_dag_runs and not get_auth_manager().is_authorized_dag(
        method="GET", access_entity=DagAccessEntity.RUN, details=DagDetails(id=None), user=user
    ):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, "Filtering or sorting Dags by their runs requires Dag run read access"
        )
    query = generate_dag_with_latest_run_query(
        max_run_filters=[
            dag_run_start_date_range,
            dag_run_end_date_range,
            dag_run_state,
            last_dag_run_state,
        ],
        order_by=order_by,
        dag_ids=readable_dags_filter.value,
    )
    if is_scheduled is not None:
        unscheduled_timetable_types = ("NullTimetable", "PartitionedAtRuntime")
        if is_scheduled:
            query = query.where(DagModel.timetable_type.not_in(unscheduled_timetable_types))
        else:
            query = query.where(DagModel.timetable_type.in_(unscheduled_timetable_types))

    dags_select, total_entries = paginated_select(
        statement=query,
        filters=[
            exclude_stale,
            paused,
            has_import_errors,
            dag_id_pattern,
            dag_id_prefix_pattern,
            dag_display_name_pattern,
            dag_display_name_prefix_pattern,
            tags,
            is_favorite,
            owners,
            readable_dags_filter,
            bundle_name,
            bundle_version,
            timetable_type,
            has_asset_schedule,
            asset_dependency,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    dags = session.scalars(dags_select)

    return DAGCollectionResponse(
        dags=list(dags),
        total_entries=total_entries,
    )


@dags_router.get(
    "/{dag_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
            HTTP_422_UNPROCESSABLE_CONTENT,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET"))],
)
def get_dag(
    dag_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
) -> DAGResponse:
    """Get basic information about a Dag."""
    dag = get_latest_version_of_dag(dag_bag, dag_id, session)
    dag_model = session.get(DagModel, dag_id)
    if not dag_model:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Unable to obtain dag with id {dag_id} from session")

    for key, value in dag.__dict__.items():
        if not key.startswith("_") and not hasattr(dag_model, key):
            setattr(dag_model, key, value)

    return dag_model


@dags_router.get(
    "/{dag_id}/details",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET"))],
)
def get_dag_details(
    dag_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
    user: GetUserDep,
    readable_assets_filter: ReadableAssetsFilterDep,
) -> DAGDetailsResponse:
    """Get details of Dag."""
    dag = get_latest_version_of_dag(dag_bag, dag_id, session)

    dag_model = session.scalar(select(DagModel).where(DagModel.dag_id == dag_id).options(*eager_load_teams()))
    if not dag_model:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Unable to obtain dag with id {dag_id} from session")

    for key, value in dag.__dict__.items():
        if not key.startswith("_") and not hasattr(dag_model, key):
            setattr(dag_model, key, value)

    # Check if this Dag is marked as favorite by the current user
    user_id = str(user.get_id())
    is_favorite = (
        session.scalar(
            select(DagFavorite.dag_id).where(DagFavorite.user_id == user_id, DagFavorite.dag_id == dag_id)
        )
        is not None
    )

    # Count only running Dag runs: this stat shows runs that are actually executing right now.
    active_runs_count = (
        session.scalar(
            select(func.count())
            .select_from(DagRun)
            .where(DagRun.dag_id == dag_id, DagRun.state == DagRunState.RUNNING)
        )
        or 0
    )

    latest_dag_version = DagVersion.get_latest_version(
        dag_id, load_dag_model=True, load_bundle_model=True, session=session
    )

    # Add is_favorite, active_runs_count and latest_dag_version fields to the Dag model
    setattr(dag_model, "is_favorite", is_favorite)
    setattr(dag_model, "active_runs_count", active_runs_count)
    setattr(dag_model, "latest_dag_version", latest_dag_version)
    # The suggestion reads partition keys from this Dag's runs, which `requires_access_dag` on this
    # route (Dag read only) does not cover; without run read access it must stay timetable-only.
    # The check is passed lazily so Dags that never read runs skip its queries.
    setattr(
        dag_model,
        "suggested_partition_key",
        suggest_partition_key_for_dag(
            dag_id=dag_id,
            timetable=dag.timetable,
            now=coerce_datetime(utcnow()),
            can_read_runs=lambda: get_auth_manager().is_authorized_dag(
                method="GET",
                access_entity=DagAccessEntity.RUN,
                details=DagDetails(id=dag_id, team_name=DagModel.get_team_name(dag_id, session=session)),
                user=user,
            ),
            session=session,
        ),
    )

    details = DAGDetailsResponse.model_validate(dag_model)
    # The redaction lands on the response, not on `dag_model`: that is a live ORM instance whose
    # session commits when the request ends, so assigning the blanked leaves back onto it would
    # persist them.
    details.asset_expression = validate_asset_expression(
        redact_asset_expression(
            dag_model.asset_expression, readable_asset_ids=readable_assets_filter.value or set()
        )
    )
    return details


@dags_router.patch(
    # Declared before "/{dag_id}" so this literal segment isn't shadowed by that path param.
    "/bulk",
    dependencies=[Depends(requires_access_dag_bulk()), Depends(action_logging())],
)
def bulk_dags(request: BulkBody[BulkDAGBody], session: SessionDep) -> BulkResponse:
    """Bulk pause, resume, or drain Dags by id."""
    return BulkDagService(session=session, request=request).handle_request()


@dags_router.patch(
    "/{dag_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="PUT")), Depends(action_logging())],
)
def patch_dag(
    dag_id: str,
    patch_body: DAGPatchBody,
    session: SessionDep,
    update_mask: list[str] | None = Query(None),
) -> DAGResponse:
    """Patch the specific Dag."""
    dag = session.scalar(
        with_row_locks(
            select(DagModel).where(DagModel.dag_id == dag_id),
            of=DagModel,
            session=session,
        )
    )

    if dag is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Dag with id: {dag_id} was not found")

    fields_to_update = patch_body.model_fields_set
    if update_mask:
        if len(update_mask) != 1 or update_mask[0] not in {"is_paused", "scheduling_state"}:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Only one of `is_paused` or `scheduling_state` can be updated through the REST API",
            )
        fields_to_update = fields_to_update.intersection(update_mask)
        try:
            DAGPatchBodyPartial(**patch_body.model_dump(include=fields_to_update))
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())
    else:
        try:
            DAGPatchBody(**patch_body.model_dump(exclude_unset=True))
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())

    dag.set_scheduling_state(get_scheduling_state(patch_body))

    return dag


@dags_router.patch(
    "",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="PUT")), Depends(action_logging())],
)
def patch_dags(
    patch_body: DAGPatchBody,
    limit: QueryLimit,
    offset: QueryOffset,
    tags: QueryTagsFilter,
    owners: QueryOwnersFilter,
    dag_id_pattern: QueryDagIdPatternSearchWithNone,
    dag_id_prefix_pattern: QueryDagIdPrefixPatternSearchWithNone,
    exclude_stale: QueryExcludeStaleFilter,
    paused: QueryPausedFilter,
    editable_dags_filter: EditableDagsFilterDep,
    session: SessionDep,
    update_mask: list[str] | None = Query(None),
) -> DAGCollectionResponse:
    """
    Patch multiple Dags.

    If neither `dag_id_pattern` nor `dag_id_prefix_pattern` is provided, no Dags will be
    matched regardless of other filters. To match all Dags, pass a wildcard value such as
    `~` or `%` for `dag_id_pattern`.
    """
    if update_mask:
        if len(update_mask) != 1 or update_mask[0] not in {"is_paused", "scheduling_state"}:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Only one of `is_paused` or `scheduling_state` can be updated through the REST API",
            )
        try:
            DAGPatchBodyPartial(**patch_body.model_dump(include=set(update_mask)))
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())
    else:
        try:
            DAGPatchBody.model_validate(patch_body)
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())

    dags_select, total_entries = paginated_select(
        statement=select(DagModel).options(selectinload(DagModel.tags)),
        filters=[
            exclude_stale,
            paused,
            dag_id_pattern,
            dag_id_prefix_pattern,
            tags,
            owners,
            editable_dags_filter,
        ],
        order_by=None,
        offset=offset,
        limit=limit,
        session=session,
    )
    dags = session.scalars(dags_select).all()

    filtered_dag_ids = apply_filters_to_select(
        statement=select(DagModel.dag_id),
        filters=[
            exclude_stale,
            paused,
            dag_id_pattern,
            dag_id_prefix_pattern,
            tags,
            owners,
            editable_dags_filter,
        ],
    ).subquery()

    scheduling_state = get_scheduling_state(patch_body)
    session.execute(
        update(DagModel)
        .where(DagModel.dag_id.in_(select(filtered_dag_ids.c.dag_id)))
        .values(
            is_paused=scheduling_state == DagSchedulingState.PAUSED,
            is_draining=scheduling_state == DagSchedulingState.DRAINING,
        )
        .execution_options(synchronize_session="fetch")
    )

    return DAGCollectionResponse(
        dags=list(dags),
        total_entries=total_entries,
    )


@dags_router.post(
    "/{dag_id}/favorite",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]),
    dependencies=[Depends(requires_access_dag(method="GET")), Depends(action_logging())],
)
def favorite_dag(dag_id: str, session: SessionDep, user: GetUserDep):
    """Mark the Dag as favorite."""
    dag = session.get(DagModel, dag_id)
    if not dag:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Dag with id '{dag_id}' not found")

    user_id = str(user.get_id())

    favorite_exists = session.execute(
        select(DagFavorite)
        .where(
            DagFavorite.dag_id == dag_id,
            DagFavorite.user_id == user_id,
        )
        .limit(1)
    ).first()

    if favorite_exists:
        raise HTTPException(status.HTTP_409_CONFLICT, detail="Dag is already marked as favorite")

    session.execute(insert(DagFavorite).values(dag_id=dag_id, user_id=user_id))


@dags_router.post(
    "/{dag_id}/unfavorite",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]),
    dependencies=[Depends(requires_access_dag(method="GET")), Depends(action_logging())],
)
def unfavorite_dag(dag_id: str, session: SessionDep, user: GetUserDep):
    """Unmark the Dag as favorite."""
    dag = session.get(DagModel, dag_id)
    if not dag:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail=f"Dag with id '{dag_id}' not found")

    user_id = str(user.get_id())

    favorite_exists = session.execute(
        select(DagFavorite)
        .where(
            DagFavorite.dag_id == dag_id,
            DagFavorite.user_id == user_id,
        )
        .limit(1)
    ).first()

    if not favorite_exists:
        raise HTTPException(status.HTTP_409_CONFLICT, detail="Dag is not marked as favorite")

    session.execute(
        delete(DagFavorite).where(
            DagFavorite.dag_id == dag_id,
            DagFavorite.user_id == user_id,
        )
    )


@dags_router.delete(
    "/{dag_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
            HTTP_422_UNPROCESSABLE_CONTENT,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="DELETE")), Depends(action_logging())],
)
def delete_dag(
    dag_id: str,
    session: SessionDep,
) -> Response:
    """Delete the specific Dag."""
    try:
        delete_dag_module.delete_dag(dag_id, session=session)
    except DagNotFound:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Dag with id: {dag_id} was not found")
    except AirflowException:
        raise HTTPException(
            status.HTTP_409_CONFLICT, f"Task instances of dag with id: '{dag_id}' are still running"
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)

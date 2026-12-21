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

from collections.abc import Sequence
from pathlib import PurePosixPath
from typing import Annotated

from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import and_, false, func, literal, or_, select, union_all
from sqlalchemy.orm import aliased, defaultload

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.asset_expression import redact_asset_expression
from airflow.api_fastapi.common.dagbag import DagBagDep
from airflow.api_fastapi.common.db.common import (
    SessionDep,
    paginated_select,
)
from airflow.api_fastapi.common.db.dags import generate_dag_with_latest_run_query
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    QueryAnyDagRunStateFilter,
    QueryAssetDependencyFilter,
    QueryBundleNameFilter,
    QueryBundleVersionFilter,
    QueryDagDisplayNamePatternSearch,
    QueryDagDisplayNamePrefixPatternSearch,
    QueryDagIdPatternSearch,
    QueryDagIdPrefixPatternSearch,
    QueryDagSchedulingStateFilter,
    QueryExcludeStaleFilter,
    QueryFavoriteFilter,
    QueryHasAssetScheduleFilter,
    QueryHasImportErrorsFilter,
    QueryLastDagRunStateFilter,
    QueryLimit,
    QueryOffset,
    QueryOwnersFilter,
    QueryPausedFilter,
    QueryPendingActionsFilter,
    QueryRelativeFilelocPrefixFilter,
    QueryTagsFilter,
    QueryTeamsFilter,
    QueryTimetableTypePrefixPatternSearch,
    SortParam,
    filter_param_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.dags import DAG_ALIAS_MAPPING, DAGResponse
from airflow.api_fastapi.core_api.datamodels.ui.dag_runs import DAGRunLightResponse
from airflow.api_fastapi.core_api.datamodels.ui.dags import (
    DagFolderCollectionResponse,
    DagFolderResponse,
    DAGRecentTaskInstanceStateCountsResponse,
    DAGRunStateCountsResponse,
    DAGsRecentTaskInstanceStateCountsCollectionResponse,
    DAGsRunStateCountsCollectionResponse,
    DagTimetableTypeCollectionResponse,
    DAGWithLatestDagRunsCollectionResponse,
    DAGWithLatestDagRunsResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.routes.public.hitl import HITLDetailView
from airflow.api_fastapi.core_api.security import (
    GetUserDep,
    ReadableAssetsFilterDep,
    ReadableDagsFilterDep,
    requires_access_dag,
)
from airflow.api_fastapi.core_api.services.public.import_errors import get_readable_import_error_files
from airflow.api_fastapi.core_api.services.public.task_coordinates import TaskCoordinateView
from airflow.configuration import conf
from airflow.models import DagModel, DagRun
from airflow.models.dag_favorite import DagFavorite
from airflow.models.errors import ParseImportError
from airflow.models.hitl import HITLDetail, awaiting_response_clause
from airflow.models.renderedtifields import load_legacy_rendered_fields
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import DagRunState, State

dags_router = AirflowRouter(prefix="/dags", tags=["DAG"])

# Per-dag run counts read at most this many rows per state; the UI shows "N+" at the cap.
STATE_COUNT_CAP = 1000


@dags_router.get(
    "",
    response_model_exclude_none=True,
    dependencies=[
        Depends(requires_access_dag(method="GET")),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.HITL_DETAIL)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
    operation_id="get_dags_ui",
)
def get_dags(
    limit: QueryLimit,
    offset: QueryOffset,
    tags: QueryTagsFilter,
    owners: QueryOwnersFilter,
    teams: QueryTeamsFilter,
    dag_ids: Annotated[
        FilterParam[list[str] | None],
        Depends(filter_param_factory(DagModel.dag_id, list[str] | None, FilterOptionEnum.IN, "dag_ids")),
    ],
    dag_id_pattern: QueryDagIdPatternSearch,
    dag_id_prefix_pattern: QueryDagIdPrefixPatternSearch,
    dag_display_name_pattern: QueryDagDisplayNamePatternSearch,
    dag_display_name_prefix_pattern: QueryDagDisplayNamePrefixPatternSearch,
    exclude_stale: QueryExcludeStaleFilter,
    paused: QueryPausedFilter,
    scheduling_state: QueryDagSchedulingStateFilter,
    has_import_errors: QueryHasImportErrorsFilter,
    last_dag_run_state: QueryLastDagRunStateFilter,
    dag_run_state: QueryAnyDagRunStateFilter,
    bundle_name: QueryBundleNameFilter,
    bundle_version: QueryBundleVersionFilter,
    relative_fileloc_prefix: QueryRelativeFilelocPrefixFilter,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                ["dag_id", "dag_display_name", "next_dagrun"],
                DagModel,
                {
                    "last_run_state": DagRun.state,
                    "last_run_start_date": DagRun.start_date,
                    "last_run_run_after": DagRun.run_after,
                },
            ).dynamic_depends()
        ),
    ],
    is_favorite: QueryFavoriteFilter,
    has_asset_schedule: QueryHasAssetScheduleFilter,
    asset_dependency: QueryAssetDependencyFilter,
    timetable_type: Annotated[
        FilterParam[list[str] | None],
        Depends(filter_param_factory(DagModel.timetable_type, list[str], FilterOptionEnum.IN)),
    ],
    has_pending_actions: QueryPendingActionsFilter,
    readable_dags_filter: ReadableDagsFilterDep,
    readable_assets_filter: ReadableAssetsFilterDep,
    session: SessionDep,
    dag_bag: DagBagDep,
    user: GetUserDep,
    dag_runs_limit: int = 10,
) -> DAGWithLatestDagRunsCollectionResponse:
    """Get Dags with recent DagRun."""
    # Fetch Dags with their latest DagRun and apply filters
    query = generate_dag_with_latest_run_query(
        max_run_filters=[
            last_dag_run_state,
        ],
        order_by=order_by,
        dag_ids=readable_dags_filter.value,
    )

    dags_select, total_entries = paginated_select(
        statement=query,
        filters=[
            exclude_stale,
            paused,
            scheduling_state,
            has_import_errors,
            dag_id_pattern,
            dag_id_prefix_pattern,
            dag_ids,
            dag_display_name_pattern,
            dag_display_name_prefix_pattern,
            tags,
            owners,
            teams,
            last_dag_run_state,
            dag_run_state,
            is_favorite,
            has_asset_schedule,
            asset_dependency,
            timetable_type,
            has_pending_actions,
            readable_dags_filter,
            bundle_name,
            bundle_version,
            relative_fileloc_prefix,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    dags = [dag for dag in session.scalars(dags_select)]

    # Fetch favorite status for each Dag for the current user
    user_id = str(user.get_id())
    favorites_select = select(DagFavorite.dag_id).where(
        DagFavorite.user_id == user_id, DagFavorite.dag_id.in_([dag.dag_id for dag in dags])
    )
    favorite_dag_ids = set(session.scalars(favorites_select))

    has_unfinished_runs_by_dag_id: dict[str, bool] = {}
    if dags:
        unfinished_run_exists = (
            select(DagRun.id)
            .where(
                DagRun.dag_id == DagModel.dag_id,
                DagRun.state.in_(State.unfinished_dr_states),
            )
            .exists()
        )
        has_unfinished_runs_by_dag_id = {
            dag_id: has_unfinished_runs
            for dag_id, has_unfinished_runs in session.execute(
                select(DagModel.dag_id, unfinished_run_exists).where(
                    DagModel.dag_id.in_([dag.dag_id for dag in dags])
                )
            )
        }

    recent_dag_runs: list = []
    if dags:
        ranked = (
            select(
                DagRun.id,
                DagRun.dag_id,
                DagRun.run_id,
                DagRun.end_date,
                DagRun.logical_date,
                DagRun.run_after,
                DagRun.start_date,
                DagRun.state,
                func.row_number()
                .over(
                    partition_by=DagRun.dag_id,
                    order_by=(DagRun.run_after.desc(), DagRun.id.desc()),
                )
                .label("rn"),
            )
            .where(DagRun.dag_id.in_([dag.dag_id for dag in dags]))
            .subquery()
        )
        recent_dag_runs = list(
            session.execute(
                select(
                    ranked.c.id,
                    ranked.c.dag_id,
                    ranked.c.run_id,
                    ranked.c.end_date,
                    ranked.c.logical_date,
                    ranked.c.run_after,
                    ranked.c.start_date,
                    ranked.c.state,
                )
                .where(ranked.c.rn <= dag_runs_limit)
                .order_by(ranked.c.run_after.desc())
            )
        )

    # Fetch pending HITL actions for each Dag if we are not certain whether some of the Dag might contain HITL actions
    pending_actions_by_dag_id: dict[str, list[HITLDetailView]] = {dag.dag_id: [] for dag in dags}
    if has_pending_actions.value:
        pending_actions_select = (
            select(
                TaskInstance.dag_id,
                HITLDetail,
            )
            .join(TaskInstance, HITLDetail.ti_id == TaskInstance.id)
            .options(
                defaultload(HITLDetail.task_instance).joinedload(TaskInstance.rendered_task_instance_fields)
            )
            .where(HITLDetail.responded_at.is_(None), awaiting_response_clause())
            .where(TaskInstance.dag_id.in_([dag.dag_id for dag in dags]))
            .order_by(TaskInstance.dag_id)
        )

        pending_actions = list(session.execute(pending_actions_select))
        load_legacy_rendered_fields([detail.task_instance for _, detail in pending_actions], session=session)

        # Group pending actions by dag_id
        resolver = TaskCoordinateResolver(dag_bag, session)
        for dag_id, hitl_detail in pending_actions:
            pending_actions_by_dag_id[dag_id].append(
                HITLDetailView(hitl_detail, TaskCoordinateView(hitl_detail.task_instance, resolver))
            )

    # Fetch team names when multi-team is enabled
    team_names_by_dag_id: dict[str, str | None] = {}
    if conf.getboolean("core", "multi_team") and dags:
        team_names_by_dag_id = DagModel.get_dag_id_to_team_name_mapping(
            [dag.dag_id for dag in dags], session=session
        )

    # aggregate rows by dag_id
    # Build the dict dynamically from DAGResponse.model_fields so that new fields
    # added to DAGResponse are picked up automatically without code changes here.
    dag_runs_by_dag_id: dict[str, DAGWithLatestDagRunsResponse] = {}
    readable_asset_ids = readable_assets_filter.value or set()
    for dag in dags:
        dag_data = {
            DAG_ALIAS_MAPPING.get(field_name, field_name): getattr(
                dag, DAG_ALIAS_MAPPING.get(field_name, field_name)
            )
            for field_name in DAGResponse.model_fields
        }
        dag_data.update(
            {
                "asset_expression": redact_asset_expression(
                    dag.asset_expression, readable_asset_ids=readable_asset_ids
                ),
                "latest_dag_runs": [],
                "has_unfinished_runs": has_unfinished_runs_by_dag_id[dag.dag_id],
                "pending_actions": pending_actions_by_dag_id[dag.dag_id],
                "is_favorite": dag.dag_id in favorite_dag_ids,
                "team_name": team_names_by_dag_id.get(dag.dag_id),
            }
        )
        dag_runs_by_dag_id[dag.dag_id] = DAGWithLatestDagRunsResponse.model_validate(dag_data)

    for row in recent_dag_runs:
        dag_run_response = DAGRunLightResponse.model_validate(row)
        dag_id = dag_run_response.dag_id
        dag_runs_by_dag_id[dag_id].latest_dag_runs.append(dag_run_response)

    return DAGWithLatestDagRunsCollectionResponse(
        total_entries=total_entries,
        dags=list(dag_runs_by_dag_id.values()),
    )


@dags_router.get(
    "/timetable_types",
    dependencies=[Depends(requires_access_dag(method="GET"))],
    operation_id="get_dag_timetable_types_ui",
)
def get_dag_timetable_types(
    limit: QueryLimit,
    offset: QueryOffset,
    timetable_type_prefix_pattern: QueryTimetableTypePrefixPatternSearch,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
) -> DagTimetableTypeCollectionResponse:
    """Get timetable types used by readable Dags."""
    query = (
        select(DagModel.timetable_type)
        .where(DagModel.is_stale == false(), DagModel.timetable_type != "")
        .group_by(DagModel.timetable_type)
    )
    timetable_types_select, total_entries = paginated_select(
        statement=query,
        filters=[timetable_type_prefix_pattern, readable_dags_filter],
        offset=offset,
        limit=limit,
        session=session,
    )
    timetable_types: Sequence[str] = session.scalars(
        timetable_types_select.order_by(DagModel.timetable_type)
    ).all()
    return DagTimetableTypeCollectionResponse(
        timetable_types=list(timetable_types),
        total_entries=total_entries,
    )


def _get_folder(relative_path: str) -> str:
    """Return the folder of a bundle-relative path, ``""`` for files at the bundle root."""
    parent = str(PurePosixPath(relative_path).parent)
    return "" if parent == "." else parent


@dags_router.get(
    "/folders",
    dependencies=[Depends(requires_access_dag(method="GET"))],
    operation_id="get_dag_folders",
)
def get_dag_folders(
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
    user: GetUserDep,
) -> DagFolderCollectionResponse:
    """
    Get the distinct folders the readable Dags and import errors live in, scoped to their bundle.

    A Dag's folder is the ``display_folder`` declared in its code, or otherwise the directory
    part of its ``relative_fileloc`` (relative to its bundle root). Folders are relative to
    each bundle, so the same path can exist in several bundles, and every folder is paired
    with its bundle name to keep them apart. Dags at the bundle root that declare no folder
    are represented by an empty ``folder`` string so root-only bundles appear alongside
    multi-folder bundles and bundle roots stay distinguishable. The result powers the folder
    navigation tree in the UI, which reconstructs the hierarchy by splitting each path on
    ``/`` and groups it under its bundle when more than one bundle is present.

    Stale Dags are left out to match the Dag list, which hides them by default: keeping
    them would surface folders (or whole bundles, once they stop being parsed) that
    select down to an empty list.

    Folders of import errors the caller may read through ``GET /importErrors`` are included
    too, so a folder whose files all fail to parse can still be selected to see its errors.
    """
    query = readable_dags_filter.to_orm(
        select(DagModel.bundle_name, DagModel.display_folder, DagModel.relative_fileloc)
        .where(
            or_(DagModel.display_folder.is_not(None), DagModel.relative_fileloc.is_not(None)),
            DagModel.is_stale == false(),
        )
        .distinct()
    )
    folders = {
        (bundle_name, declared_folder or _get_folder(relative_fileloc))
        for bundle_name, declared_folder, relative_fileloc in session.execute(query)
    }

    error_files_by_bundle: dict[str, set[str]] = {}
    for bundle_name, filename in session.execute(
        select(ParseImportError.bundle_name, ParseImportError.filename).distinct()
    ):
        if bundle_name is not None and filename is not None:
            error_files_by_bundle.setdefault(bundle_name, set()).add(filename)
    for bundle_name, filenames in error_files_by_bundle.items():
        for filename in get_readable_import_error_files(bundle_name, filenames, user=user, session=session):
            folders.add((bundle_name, _get_folder(filename)))

    sorted_folders = sorted(folders)
    return DagFolderCollectionResponse(
        folders=[
            DagFolderResponse(bundle_name=bundle_name, folder=folder)
            for bundle_name, folder in sorted_folders
        ],
        total_entries=len(sorted_folders),
    )


@dags_router.get(
    "/{dag_id}/latest_run",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
)
def get_latest_run_info(dag_id: str, session: SessionDep) -> DAGRunLightResponse | None:
    """Get latest run."""
    if dag_id == "~":
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "`~` was supplied as dag_id, but querying multiple dags is not supported.",
        )

    # Correlated through the Dag row rather than filtered on the literal dag_id: with a literal,
    # Postgres can pick idx_dag_run_run_after for a Dag with many runs and, if those runs are
    # old, scan most of dag_run instead of using idx_dag_run_dag_id_run_after.
    latest_run = aliased(DagRun)
    latest_run_id = (
        select(latest_run.id)
        .where(latest_run.dag_id == DagModel.dag_id)
        .order_by(latest_run.run_after.desc())
        .limit(1)
        .scalar_subquery()
    )
    latest_run_info_select = select(
        DagRun.id,
        DagRun.dag_id,
        DagRun.run_id,
        DagRun.end_date,
        DagRun.logical_date,
        DagRun.run_after,
        DagRun.start_date,
        DagRun.state,
    ).where(DagRun.id == select(latest_run_id).where(DagModel.dag_id == dag_id).scalar_subquery())
    latest_run_info = session.execute(latest_run_info_select).one_or_none()

    return DAGRunLightResponse(**latest_run_info._mapping) if latest_run_info else None


@dags_router.get(
    "/run_state_counts",
    dependencies=[
        Depends(requires_access_dag(method="GET")),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
    ],
    operation_id="get_dag_run_state_counts_ui",
)
def get_dag_run_state_counts(
    session: SessionDep,
    readable_dags_filter: ReadableDagsFilterDep,
    dag_ids: Annotated[list[str], Query(min_length=1, max_length=conf.getint("api", "maximum_page_limit"))],
) -> DAGsRunStateCountsCollectionResponse:
    """Return per-Dag DagRun state counts (zero-filled) for the Dag list page."""
    permitted_dag_ids = readable_dags_filter.value or set()
    requested_dag_ids = list(set(dag_ids) & permitted_dag_ids)
    counts_by_dag: dict[str, dict[DagRunState, int]] = {
        dag_id: {state: 0 for state in DagRunState} for dag_id in requested_dag_ids
    }

    if requested_dag_ids:
        # One capped union per state, not a single (dag, state) union: keeping every
        # branch on the same state lets the planner pick a uniform, efficient per-branch
        # plan. A mixed-state union misplans and scans whole partitions (orders of
        # magnitude slower). Each branch reads at most STATE_COUNT_CAP rows; the UI
        # shows "N+" once a count reaches the cap.
        for state in DagRunState:
            branches = []
            for dag_id in requested_dag_ids:
                capped = (
                    select(literal(dag_id).label("dag_id"))
                    .select_from(DagRun)
                    .where(DagRun.dag_id == dag_id, DagRun.state == state)
                    .limit(STATE_COUNT_CAP)
                    .subquery()
                )
                branches.append(select(capped.c.dag_id))
            counts = union_all(*branches).subquery()
            for row in session.execute(
                select(counts.c.dag_id, func.count().label("cnt")).group_by(counts.c.dag_id)
            ):
                counts_by_dag[row.dag_id][state] = row.cnt

    return DAGsRunStateCountsCollectionResponse(
        dags=[
            DAGRunStateCountsResponse(dag_id=dag_id, state_counts=counts)
            for dag_id, counts in counts_by_dag.items()
        ],
        state_count_limit=STATE_COUNT_CAP,
    )


@dags_router.get(
    "/recent_task_instance_state_counts",
    dependencies=[
        Depends(requires_access_dag(method="GET")),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
    operation_id="get_recent_task_instance_state_counts_ui",
)
def get_recent_task_instance_state_counts(
    session: SessionDep,
    readable_dags_filter: ReadableDagsFilterDep,
    dag_run_ids: Annotated[
        list[int], Query(min_length=1, max_length=conf.getint("api", "maximum_page_limit"))
    ],
) -> DAGsRecentTaskInstanceStateCountsCollectionResponse:
    """
    Return recent task-instance state counts for the Dags of the given runs, for the Dag list page.

    Like the Airflow 2 "Recent Tasks" column, a Dag's counts cover all of its running Dag
    runs, or its latest run when none is running.

    The Dag list response already carries the latest run of each Dag, so the caller passes
    those run ids straight in. Deriving the latest run again here would mean an
    ``ORDER BY run_after DESC LIMIT 1`` per Dag, which has no supporting index and degrades
    badly once a Dag has many runs. Runs the caller may not read are dropped.
    """
    permitted_dag_ids = readable_dags_filter.value or set()

    dags: list[DAGRecentTaskInstanceStateCountsResponse] = []
    if not permitted_dag_ids:
        return DAGsRecentTaskInstanceStateCountsCollectionResponse(dags=dags)

    # Ascending run_after: if two runs of one Dag are passed, the newer one wins below.
    requested_runs = session.execute(
        select(DagRun.id, DagRun.dag_id, DagRun.run_id)
        .where(DagRun.id.in_(set(dag_run_ids)), DagRun.dag_id.in_(permitted_dag_ids))
        .order_by(DagRun.run_after)
    ).all()
    latest_run_id_by_dag: dict[str, str] = {row.dag_id: row.run_id for row in requested_runs}
    latest_run_pk_by_dag: dict[str, int] = {row.dag_id: row.id for row in requested_runs}

    if latest_run_id_by_dag:
        # One statement picks the counted runs and counts their task instances: every running
        # run of the requested Dags (found through the partial idx_dag_run_running_dags index),
        # plus the requested latest run of each Dag with none running. Counting one UNION ALL
        # branch per run instead grows with the running runs and stops scaling at a few dozen
        # per Dag. The task instances counted are bounded by the Dag's task structure times its
        # running runs, so the per-state counts are exact (no cap needed here, unlike the
        # cross-run counts in get_dag_run_state_counts).
        running_runs = (
            select(DagRun.dag_id, DagRun.run_id, DagRun.run_after)
            .where(DagRun.state == DagRunState.RUNNING, DagRun.dag_id.in_(latest_run_id_by_dag))
            .cte("running_runs")
        )
        counted_runs = union_all(
            select(running_runs.c.dag_id, running_runs.c.run_id, running_runs.c.run_after),
            select(DagRun.dag_id, DagRun.run_id, DagRun.run_after).where(
                DagRun.id.in_(latest_run_pk_by_dag.values()),
                DagRun.dag_id.not_in(select(running_runs.c.dag_id)),
            ),
        ).subquery("counted_runs")
        # Outer join so a counted run without task instances still lists its run id.
        counts = session.execute(
            select(
                counted_runs.c.dag_id,
                counted_runs.c.run_id,
                TaskInstance.state,
                func.count(TaskInstance.id).label("cnt"),
            )
            .select_from(counted_runs)
            .outerjoin(
                TaskInstance,
                and_(
                    TaskInstance.dag_id == counted_runs.c.dag_id,
                    TaskInstance.run_id == counted_runs.c.run_id,
                ),
            )
            .group_by(
                counted_runs.c.dag_id, counted_runs.c.run_after, counted_runs.c.run_id, TaskInstance.state
            )
            .order_by(counted_runs.c.run_after, counted_runs.c.run_id)
        )
        counts_by_dag: dict[str, dict[str, int]] = {dag_id: {} for dag_id in latest_run_id_by_dag}
        run_ids_by_dag: dict[str, list[str]] = {}
        for row in counts:
            run_ids = run_ids_by_dag.setdefault(row.dag_id, [])
            if not run_ids or run_ids[-1] != row.run_id:
                run_ids.append(row.run_id)
            if row.cnt:
                state_key = row.state if row.state is not None else "no_status"
                counts_by_dag[row.dag_id][state_key] = counts_by_dag[row.dag_id].get(state_key, 0) + row.cnt

        dags = [
            DAGRecentTaskInstanceStateCountsResponse(
                dag_id=dag_id,
                run_ids=run_ids,
                state_counts=counts_by_dag[dag_id],
            )
            for dag_id, run_ids in sorted(run_ids_by_dag.items())
        ]

    return DAGsRecentTaskInstanceStateCountsCollectionResponse(dags=dags)

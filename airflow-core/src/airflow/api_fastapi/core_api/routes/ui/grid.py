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

from collections import Counter
from collections.abc import Generator, Iterable
from itertools import chain
from typing import TYPE_CHECKING, Annotated, Any
from uuid import UUID

import structlog
from fastapi import Depends, HTTPException, Query, status
from fastapi.responses import StreamingResponse
from sqlalchemy import exists, func, or_, select
from sqlalchemy.orm import Session, joinedload, load_only

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.dagbag import DagBagDep
from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.db.dag_runs import attach_dag_versions_to_runs, is_filtered_existing_run
from airflow.api_fastapi.common.parameters import (
    QueryDagRunRunTypesFilter,
    QueryDagRunStateFilter,
    QueryDagRunTriggeringUserPrefixSearch,
    QueryDagRunTriggeringUserSearch,
    QueryIncludeDownstream,
    QueryIncludeUpstream,
    QueryLimit,
    QueryOffset,
    RangeFilter,
    SortParam,
    _PrefixSearchParam,
    _SearchParam,
    datetime_range_filter_factory,
    prefix_search_param_factory,
    search_param_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.ui.common import (
    GridNodeResponse,
    GridRunsResponse,
)
from airflow.api_fastapi.core_api.datamodels.ui.grid import (
    GridTISummaries,
    LoopHistoryResponse,
    LoopRunSummary,
    LoopSummaryResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import requires_access_dag
from airflow.api_fastapi.core_api.services.ui.grid import (
    GridNodeAgg,
    _find_aggregates,
    _get_aggs_for_node,
    _merge_node_dicts,
    load_iteration_progress,
    load_loop_run_inputs,
    loop_run_summaries,
    summarize_loop_run,
)
from airflow.api_fastapi.core_api.services.ui.task_group import (
    get_task_group_children_getter,
    task_group_to_dict_grid,
)
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun, DagRunNote
from airflow.models.deadline import Deadline
from airflow.models.dynamic_region import DynamicRegion, loop_position
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import TaskInstance, TaskInstanceNote
from airflow.serialization.definitions.taskgroup import SerializedLoopTaskGroup
from airflow.utils.helpers import chunks
from airflow.utils.session import create_session
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from airflow.models.dagbag import DBDagBag
    from airflow.serialization.definitions.dag import SerializedDAG

log = structlog.get_logger(logger_name=__name__)
grid_router = AirflowRouter(prefix="/grid", tags=["Grid"])


def _get_latest_serdag(dag_id, session):
    serdag = session.scalar(SerializedDagModel.latest_item_select_object(dag_id))
    if not serdag:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"Dag with id {dag_id} was not found",
        )
    return serdag


def _get_serdag(
    dag_bag: DBDagBag,
    dag_id: str,
    dag_version_id: UUID | str | None,
    session: Session,
) -> SerializedDAG | None:
    """Resolve the serialized Dag for a grid TI summary via the shared (cached) ``DBDagBag``."""
    if dag_version_id is not None:
        serdag = dag_bag.get_dag(dag_version_id, session=session)
        if serdag is None:
            log.error("No serialized dag found", dag_id=dag_id, version_id=dag_version_id)
        return serdag

    # Fallback: pre-3.0 upgrade — pick the oldest DagVersion for this dag_id.
    oldest_version_id = session.scalar(
        select(DagVersion.id).where(DagVersion.dag_id == dag_id).order_by(DagVersion.id).limit(1)
    )
    if oldest_version_id is None:
        return None
    serdag = dag_bag.get_dag(oldest_version_id, session=session)
    if serdag is None:
        log.error("No serialized dag found", dag_id=dag_id, version_id=oldest_version_id)
    return serdag


@grid_router.get(
    "/structure/{dag_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
    ],
    response_model_exclude_none=True,
)
def get_dag_structure(
    dag_id: str,
    session: SessionDep,
    offset: QueryOffset,
    limit: QueryLimit,
    order_by: Annotated[
        SortParam,
        Depends(SortParam(["run_after", "logical_date", "start_date", "end_date"], DagRun).dynamic_depends()),
    ],
    run_after: Annotated[RangeFilter, Depends(datetime_range_filter_factory("run_after", DagRun))],
    run_type: QueryDagRunRunTypesFilter,
    state: QueryDagRunStateFilter,
    triggering_user: QueryDagRunTriggeringUserSearch,
    triggering_user_prefix: QueryDagRunTriggeringUserPrefixSearch,
    run_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(DagRun.run_id, "run_id_pattern"))],
    run_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(DagRun.run_id, "run_id_prefix_pattern")),
    ],
    include_upstream: QueryIncludeUpstream = False,
    include_downstream: QueryIncludeDownstream = False,
    depth: int | None = None,
    root: str | None = None,
) -> list[GridNodeResponse]:
    """Return dag structure for grid view."""
    latest_serdag = _get_latest_serdag(dag_id, session)
    latest_dag = latest_serdag.dag
    latest_serdag_id = latest_serdag.id
    session.expunge(latest_serdag)  # allow GC of serdag; only latest_dag is needed from here

    # Apply filtering if root task is specified
    if root:
        latest_dag = latest_dag.partial_subset(
            task_ids=root,
            include_upstream=include_upstream,
            include_downstream=include_downstream,
            depth=depth,
        )

    # Retrieve, sort the previous Dag Runs
    base_query = select(DagRun.id).where(DagRun.dag_id == dag_id)
    # This comparison is to fall back to Dag timetable when no order_by is provided
    if order_by.value == [order_by.get_primary_key_string()]:
        ordering = list(latest_dag.timetable.run_ordering)
        order_by = SortParam(
            allowed_attrs=ordering,
            model=DagRun,
        ).set_value(ordering)
    dag_runs_select_filter, _ = paginated_select(
        statement=base_query,
        order_by=order_by,
        offset=offset,
        filters=[
            run_after,
            run_type,
            state,
            triggering_user,
            triggering_user_prefix,
            run_id_pattern,
            run_id_prefix_pattern,
        ],
        limit=limit,
    )
    run_ids = list(session.scalars(dag_runs_select_filter))

    task_group_sort = get_task_group_children_getter()
    # Built once per render and passed down, intentionally not memoized/LRU-cached: it is a
    # derived view of a mutable task-group tree, so a cache would go stale with no invalidation
    # and would pin the whole map for the group's lifetime, fighting the streaming/expunge below.
    # It is released when the request returns (explicitly del-eted after the latest serdag is
    # merged on the main path).
    latest_group_dict = latest_dag.task_group.get_task_group_dict()
    if not run_ids:
        nodes = [
            task_group_to_dict_grid(x, group_dict=latest_group_dict)
            for x in task_group_sort(latest_dag.task_group, latest_group_dict)
        ]
        return [GridNodeResponse(**n) for n in nodes]

    # Process and merge the latest serdag first
    merged_nodes: list[dict[str, Any]] = []
    nodes = [
        task_group_to_dict_grid(x, group_dict=latest_group_dict)
        for x in task_group_sort(latest_dag.task_group, latest_group_dict)
    ]
    _merge_node_dicts(merged_nodes, nodes)
    del latest_dag, latest_group_dict

    # we get the ids so that we can split serialization into batches and balance round trips and mem usage
    serdag_id_query = select(SerializedDagModel.id).where(
        # Even though dag_id is filtered in base_query,
        # adding this line here can improve the performance of this endpoint
        SerializedDagModel.dag_id == dag_id,
        SerializedDagModel.id != latest_serdag_id,
        SerializedDagModel.dag_version_id.in_(
            select(TaskInstance.dag_version_id)
            .join(TaskInstance.dag_run)
            .where(
                DagRun.id.in_(run_ids),
            )
            .distinct()
        ),
    )
    serdag_ids = list(session.scalars(serdag_id_query))
    # Release the request session's transaction/connection before the batched work.
    session.close()

    for serdag_id_batch in chunks(serdag_ids, 5):  # balance memory usage and round trips
        with create_session(scoped=False) as batch_session:
            serdags = batch_session.scalars(
                select(SerializedDagModel).where(SerializedDagModel.id.in_(serdag_id_batch))
            ).all()
            for serdag in serdags:
                batch_session.expunge(serdag)  # detach so `.dag` deserializes without the session
        # Connection is released here; deserialize + merge this batch outside the transaction.
        for serdag in serdags:
            filtered_dag = serdag.dag
            # Apply the same filtering to historical Dag versions
            if root:
                filtered_dag = filtered_dag.partial_subset(
                    task_ids=root,
                    include_upstream=include_upstream,
                    include_downstream=include_downstream,
                    depth=depth,
                )
            # Merge immediately instead of collecting all Dags in memory
            filtered_group_dict = filtered_dag.task_group.get_task_group_dict()
            nodes = [
                task_group_to_dict_grid(x, group_dict=filtered_group_dict)
                for x in task_group_sort(filtered_dag.task_group, filtered_group_dict)
            ]
            _merge_node_dicts(merged_nodes, nodes)

    return [GridNodeResponse(**n) for n in merged_nodes]


@grid_router.get(
    "/runs/{dag_id}",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_404_NOT_FOUND,
        ]
    ),
    dependencies=[
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.TASK_INSTANCE,
            )
        ),
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.RUN,
            )
        ),
    ],
    response_model_exclude_none=True,
)
def get_grid_runs(
    dag_id: str,
    session: SessionDep,
    offset: QueryOffset,
    limit: QueryLimit,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "run_after",
                    "logical_date",
                    "start_date",
                    "end_date",
                ],
                DagRun,
            ).dynamic_depends()
        ),
    ],
    run_after: Annotated[RangeFilter, Depends(datetime_range_filter_factory("run_after", DagRun))],
    run_type: QueryDagRunRunTypesFilter,
    state: QueryDagRunStateFilter,
    triggering_user: QueryDagRunTriggeringUserSearch,
    triggering_user_prefix: QueryDagRunTriggeringUserPrefixSearch,
    run_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(DagRun.run_id, "run_id_pattern"))],
    run_id_prefix_pattern: Annotated[
        _PrefixSearchParam,
        Depends(prefix_search_param_factory(DagRun.run_id, "run_id_prefix_pattern")),
    ],
) -> list[GridRunsResponse]:
    """Get info about a run for the grid."""
    # Retrieve, sort the previous Dag Runs
    has_missed_deadline = (
        exists()
        .where(Deadline.dagrun_id == DagRun.id, Deadline.missed.is_(True))
        .correlate(DagRun)
        .label("has_missed_deadline")
    )
    has_note_subq = (
        exists()
        .where(DagRunNote.dag_run_id == DagRun.id, DagRunNote.content.isnot(None))
        .correlate(DagRun)
        .label("has_note")
    )
    base_query = (
        select(DagRun, has_missed_deadline, has_note_subq)
        .where(DagRun.dag_id == dag_id)
        .options(
            load_only(
                DagRun.dag_id,
                DagRun.run_id,
                DagRun.queued_at,
                DagRun.start_date,
                DagRun.end_date,
                DagRun.run_after,
                DagRun.state,
                DagRun.run_type,
                DagRun.bundle_version,
            ),
            joinedload(DagRun.created_dag_version).joinedload(DagVersion.bundle),
            joinedload(DagRun.created_dag_version).joinedload(DagVersion.dag_model),
        )
    )

    # This comparison is to fall back to Dag timetable when no order_by is provided
    if order_by.value == [order_by.get_primary_key_string()]:
        latest_serdag = _get_latest_serdag(dag_id, session)
        latest_dag = latest_serdag.dag
        ordering = list(latest_dag.timetable.run_ordering)
        order_by = SortParam(
            allowed_attrs=ordering,
            model=DagRun,
        ).set_value(ordering)
    dag_runs_select_filter, _ = paginated_select(
        statement=base_query,
        order_by=order_by,
        offset=offset,
        filters=[
            run_after,
            run_type,
            state,
            triggering_user,
            triggering_user_prefix,
            run_id_pattern,
            run_id_prefix_pattern,
        ],
        limit=limit,
        return_total_entries=False,
    )
    results = session.execute(dag_runs_select_filter).all()
    dag_runs = [run for run, _, _ in results]
    attach_dag_versions_to_runs(dag_runs, session=session)
    grid_runs = []
    for run, has_missed, has_note in results:
        grid_runs.append(
            GridRunsResponse.model_validate(
                {
                    "dag_id": run.dag_id,
                    "run_id": run.run_id,
                    "queued_at": run.queued_at,
                    "start_date": run.start_date,
                    "end_date": run.end_date,
                    "run_after": run.run_after,
                    "state": run.state,
                    "run_type": run.run_type,
                    "dag_versions": run.dag_versions,
                    "has_missed_deadline": has_missed,
                    "has_note": has_note,
                }
            )
        )
    return grid_runs


def _build_ti_summaries(
    dag_id: str,
    run_id: str,
    task_instances: Iterable[Any],
    session: Session,
    *,
    dag_bag: DBDagBag,
) -> dict[str, Any] | None:
    ti_details: dict[str, GridNodeAgg] = {}
    rows = iter(task_instances)
    first = next(rows, None)
    if first is None:
        return None
    dag_version_id = (
        getattr(first, "structure_version_id", None)
        or first.dag_version_id
        or session.scalar(
            select(TaskInstance.dag_version_id)
            .where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.run_id == run_id,
                TaskInstance.dag_version_id.is_not(None),
            )
            .limit(1)
        )
    )
    serdag = _get_serdag(dag_bag, dag_id, dag_version_id, session)
    if TYPE_CHECKING:
        assert serdag
    loop_ids = {
        group.node_id
        for group in serdag.task_group.get_task_group_dict().values()
        if isinstance(group, SerializedLoopTaskGroup)
    }
    regions = DynamicRegion.load_for_run(dag_id, run_id, session=session) if loop_ids else {}
    streamed = chain([first], rows)
    # Only a Dag with loops needs two passes over the rows, one to find each invocation's newest
    # iteration and one to build the summaries. Without loops the stream is consumed once, so a
    # run of any size is not held in memory to learn that none of it was looped.
    positions_by_ti: Iterable[tuple[TaskInstance, dict[str, tuple[UUID, int]]]]
    if loop_ids:
        positions_by_ti = [
            (
                ti,
                {
                    loop_id: position
                    for loop_id in loop_ids
                    if (position := loop_position(regions, ti.region_id, ti.region_index, loop_id))
                    is not None
                },
            )
            for ti in streamed
        ]
    else:
        positions_by_ti = ((ti, {}) for ti in streamed)
    # A looped task has one row per iteration. Counting them all would report the work done
    # across the whole loop rather than the state the task is in, so the state counts come from
    # the newest iteration of each invocation. Every iteration still feeds loop_iterations,
    # which is what reports how many ran.
    latest_iteration: dict[tuple[str, str, UUID], int] = {}
    # Guarded because without loops ``positions_by_ti`` streams: walking it here would leave
    # nothing for the summaries below, and there is no iteration to find anyway.
    if loop_ids:
        for ti, positions in positions_by_ti:
            for loop_id, (family_id, iteration) in positions.items():
                key = (ti.task_id, loop_id, family_id)
                if iteration > latest_iteration.get(key, -1):
                    latest_iteration[key] = iteration
    running_task_ids: set[str] = set()
    # The instances of each task in the newest loop iterations, all of them in a run without loops.
    instance_counts: Counter[str] = Counter()
    # Only a Dag with loops has rows of superseded iterations, whose progress must not be added.
    latest_pass: set[tuple[str, UUID, int]] | None = set() if loop_ids else None
    for ti, positions in positions_by_ti:
        is_latest_pass = all(
            iteration == latest_iteration[(ti.task_id, loop_id, family_id)]
            for loop_id, (family_id, iteration) in positions.items()
        )
        if ti.state == TaskInstanceState.RUNNING:
            running_task_ids.add(ti.task_id)
        if is_latest_pass:
            instance_counts[ti.task_id] += 1
        if latest_pass is not None and is_latest_pass:
            latest_pass.add((ti.task_id, ti.region_id, ti.region_index))
        summary = ti_details.get(ti.task_id)
        if summary is None:
            summary = ti_details[ti.task_id] = GridNodeAgg()
        summary.add_ti(
            state=ti.state,
            start_date=ti.start_date,
            end_date=ti.end_date,
            dag_version_number=getattr(ti, "version_number", None),
            has_note=bool(getattr(ti, "has_note", False)),
            loop_positions=positions,
            region=(ti.region_id, ti.region_index) if positions else None,
            is_latest_pass=is_latest_pass,
            retry_at=getattr(ti, "retry_at", None),
            map_index=getattr(ti, "map_index", -1),
        )

    def get_node_summaries() -> Iterable[dict[str, Any]]:
        yielded_task_ids: set[str] = set()
        for node, _ in _find_aggregates(
            node=serdag.task_group,
            parent_node=None,
            ti_details=ti_details,
        ):
            if node["type"] in {"task", "mapped_task"}:
                yielded_task_ids.add(node["task_id"])
                if node["type"] == "task":
                    node["child_states"] = None
            yield node
        missing_task_ids = set(ti_details.keys()) - yielded_task_ids
        for task_id in sorted(missing_task_ids):
            detail = ti_details[task_id]
            agg = _get_aggs_for_node(detail)
            yield {
                "task_id": task_id,
                "task_display_name": task_id,
                "type": "task",
                "parent_id": None,
                **agg,
                "child_states": None,
            }

    nodes = list(get_node_summaries())
    # If a group id and a task id collide, prefer the group record
    group_ids = {n.get("task_id") for n in nodes if n.get("type") == "group"}
    filtered = [n for n in nodes if not (n.get("type") == "task" and n.get("task_id") in group_ids)]
    if progress_by_task := load_iteration_progress(
        dag_id,
        run_id,
        running_task_ids,
        latest_pass=latest_pass,
        instance_counts=instance_counts,
        session=session,
    ):
        for node in filtered:
            if node.get("type") in {"task", "mapped_task"}:
                node["iteration_progress"] = progress_by_task.get(node["task_id"])
    return {"run_id": run_id, "dag_id": dag_id, "task_instances": filtered}


@grid_router.get(
    "/ti_summaries/{dag_id}",
    response_class=StreamingResponse,
    response_model=GridTISummaries,
    responses={
        **create_openapi_http_exception_doc(
            [
                status.HTTP_400_BAD_REQUEST,
                status.HTTP_404_NOT_FOUND,
            ]
        ),
        200: {
            "content": {"application/x-ndjson": {"schema": {"type": "string"}}},
            "description": "NDJSON stream — one ``GridTISummaries`` JSON object per line, one per Dag run",
        },
    },
    dependencies=[
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.TASK_INSTANCE,
            )
        ),
        Depends(
            requires_access_dag(
                method="GET",
                access_entity=DagAccessEntity.RUN,
            )
        ),
    ],
)
def get_grid_ti_summaries_stream(
    dag_id: str,
    dag_bag: DagBagDep,
    start_date_range: Annotated[
        RangeFilter, Depends(datetime_range_filter_factory("start_date", TaskInstance))
    ],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("end_date", TaskInstance))],
    run_ids: Annotated[list[str] | None, Query()] = None,
) -> StreamingResponse:
    """
    Stream TI summaries for multiple Dag runs as NDJSON (one JSON line per run).

    Each line is a serialized ``GridTISummaries`` object emitted as soon as that
    run's task instances have been processed, so the client can render columns
    progressively without waiting for all runs to complete.

    The serialized Dag structure is served from the app-wide ``DBDagBag`` cache
    (keyed by ``dag_version_id``), which avoids repeated deserialization across
    runs of the same version *and* across requests.
    """
    has_date_filter = start_date_range.is_active() or end_date_range.is_active()

    def _generate() -> Generator[str, None, None]:
        # Each iteration opens and closes its own DB session so the connection is
        # released between yields.  This prevents a slow client from holding a
        # database connection open for the entire stream duration.
        # See https://github.com/apache/airflow/issues/65010.

        has_note_subq = (
            exists()
            .where(TaskInstanceNote.ti_id == TaskInstance.id, TaskInstanceNote.content.isnot(None))
            .correlate(TaskInstance)
            .label("has_note")
        )

        for run_id in run_ids or []:
            with create_session(scoped=False) as session:
                query = (
                    select(
                        TaskInstance.task_id,
                        TaskInstance.map_index,
                        TaskInstance.region_id,
                        TaskInstance.region_index,
                        TaskInstance.state,
                        TaskInstance.dag_version_id,
                        TaskInstance.start_date,
                        TaskInstance.end_date,
                        TaskInstance.retry_at,
                        DagVersion.version_number,
                        has_note_subq,
                        select(TaskInstance.dag_version_id)
                        .join(DagVersion, TaskInstance.dag_version_id == DagVersion.id)
                        .where(
                            TaskInstance.dag_id == dag_id,
                            TaskInstance.run_id == run_id,
                            TaskInstance.working_set.is_(True),
                        )
                        .order_by(DagVersion.version_number.desc())
                        .limit(1)
                        .correlate(None)
                        .scalar_subquery()
                        .label("structure_version_id"),
                    )
                    .outerjoin(DagVersion, TaskInstance.dag_version_id == DagVersion.id)
                    .where(TaskInstance.dag_id == dag_id)
                    .where(TaskInstance.run_id == run_id)
                    .order_by(TaskInstance.task_id)
                    .execution_options(yield_per=1000)
                )
                if has_date_filter:
                    query = query.where(
                        or_(
                            TaskInstance.state != TaskInstanceState.UP_FOR_RETRY, TaskInstance.state.is_(None)
                        )
                    ).execution_options(include_all_attempts=True)
                query = start_date_range.to_orm(query)
                query = end_date_range.to_orm(query)
                if has_date_filter:
                    coordinate = (TaskInstance.task_id, TaskInstance.region_id, TaskInstance.region_index)
                    attempts = (
                        query.with_only_columns(
                            *(c for c in query.selected_columns if c.key not in {"start_date", "end_date"}),
                            func.min(TaskInstance.start_date)
                            .over(partition_by=coordinate)
                            .label("start_date"),
                            func.max(TaskInstance.end_date).over(partition_by=coordinate).label("end_date"),
                            func.row_number()
                            .over(partition_by=coordinate, order_by=TaskInstance.try_number.desc())
                            .label("attempt_rank"),
                        )
                        .order_by(None)
                        .subquery()
                    )
                    query = (
                        select(attempts)
                        .where(attempts.c.attempt_rank == 1)
                        .order_by(attempts.c.task_id)
                        .execution_options(include_all_attempts=True, yield_per=1000)
                    )
                tis = session.execute(query)
                summary = _build_ti_summaries(
                    dag_id,
                    run_id,
                    tis,
                    session,
                    dag_bag=dag_bag,
                )
                if summary is None:
                    if not is_filtered_existing_run(
                        dag_id, run_id, has_filter=has_date_filter, session=session
                    ):
                        continue
                    summary = {"run_id": run_id, "dag_id": dag_id, "task_instances": []}
            yield GridTISummaries.model_validate(summary).model_dump_json() + "\n"

    return StreamingResponse(content=_generate(), media_type="application/x-ndjson")


@grid_router.get(
    "/loop/{dag_id}/{run_id}/{group_id}",
    responses=create_openapi_http_exception_doc([404, 422]),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
    ],
)
def get_loop_summary(
    dag_id: str,
    run_id: str,
    group_id: str,
    dag_bag: DagBagDep,
    session: SessionDep,
    loop_region_id: UUID | None = None,
) -> LoopSummaryResponse:
    """Summarize one loop invocation from the run's live task instances."""
    run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id))
    if run is None:
        raise HTTPException(404, "DAG run not found")
    return loop_run_summaries(run, group_id, session=session, dag_bag=dag_bag, loop_region_id=loop_region_id)[
        0
    ]


@grid_router.get(
    "/loop-history/{dag_id}/{group_id}",
    responses=create_openapi_http_exception_doc([404]),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN)),
    ],
)
def get_loop_history(
    dag_id: str,
    group_id: str,
    dag_bag: DagBagDep,
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 14,
) -> LoopHistoryResponse:
    """Show loop invocations from recent runs, oldest first."""
    runs = session.scalars(
        select(DagRun)
        .where(DagRun.dag_id == dag_id)
        .order_by(DagRun.run_after.desc(), DagRun.id.desc())
        .limit(limit)
    ).all()
    inputs = load_loop_run_inputs(runs, group_id, session=session, dag_bag=dag_bag)
    history = []
    for run in reversed(runs):
        try:
            summaries = summarize_loop_run(inputs[run.run_id], group_id)
        except HTTPException as error:
            if error.status_code in (404, 422):
                continue
            raise
        for summary in summaries:
            history.append(
                LoopRunSummary(
                    run_id=run.run_id,
                    run_after=run.run_after,
                    logical_date=run.logical_date,
                    max_iterations=summary.max_iterations,
                    iterations_ran=summary.iterations_ran,
                    status=summary.status,
                    reason=summary.reason,
                    loop_region_id=summary.loop_region_id,
                )
            )
    if runs and not history:
        raise HTTPException(404, "Loop not found in recent DAG runs")
    return LoopHistoryResponse(dag_id=dag_id, group_id=group_id, runs=history)

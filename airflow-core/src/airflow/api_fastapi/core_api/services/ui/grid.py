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
from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import structlog
from fastapi import HTTPException
from sqlalchemy import select

from airflow.api_fastapi.common.parameters import state_priority
from airflow.api_fastapi.core_api.datamodels.ui.grid import (
    LoopInvocationResponse,
    LoopIterationSummary,
    LoopSummaryResponse,
)
from airflow.api_fastapi.core_api.services.ui.task_group import get_task_group_children_getter
from airflow.models.dynamic_region import LOOP_DECISION_REASON_KEY, DynamicRegion, loop_position
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstance import TaskInstance
from airflow.models.xcom import XComModelV2
from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
from airflow.serialization.definitions.mappedoperator import SerializedMappedOperator
from airflow.serialization.definitions.taskgroup import SerializedLoopTaskGroup, SerializedTaskGroup
from airflow.utils.state import State, TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.models.dagbag import DBDagBag
    from airflow.models.dagrun import DagRun

log = structlog.get_logger(logger_name=__name__)


# Must match IterationProgress.KEY in the Task SDK, which writes the value.
ITERATION_PROGRESS_KEY = "_iterable_progress"

_ITERATION_COUNTS = ("succeeded", "skipped", "failed")


def _add_up_iteration_progress(values: Sequence[Mapping[str, Any]], instances: int) -> dict[str, int | None]:
    """
    Add up the progress of a task's ``instances``.

    The total stays None while one has none: it has not resolved its input, or has not written its
    progress yet (a mapped instance still queued).
    """
    counts = dict.fromkeys(_ITERATION_COUNTS, 0)
    total: int | None = 0 if len(values) >= instances else None
    for value in values:
        instance_total = value.get("total")
        total = total + instance_total if total is not None and isinstance(instance_total, int) else None
        for name in _ITERATION_COUNTS:
            if isinstance(count := value.get(name), int):
                counts[name] += count
    return {"total": total, **counts}


def load_iteration_progress(
    dag_id: str,
    run_id: str,
    running_task_ids: Collection[str],
    *,
    latest_pass: Collection[tuple[str, UUID, int]] | None,
    instance_counts: Mapping[str, int],
    session: Session,
) -> dict[str, dict[str, int | None]]:
    """
    Return, by task id, the progress the iterated tasks among ``running_task_ids`` wrote.

    The instances of a task are added up, the finished ones included, so a task that runs as several
    instances shows how far all of them got. ``latest_pass`` holds the task id, region id and region
    index of the task instances of the newest loop iterations, None in a run without loops: the
    progress an earlier iteration left is not added. ``instance_counts`` holds how many instances each
    task has in those iterations: until each one wrote its progress, the total is unknown. A task is
    in the answer only if an instance wrote its progress: any other task has none to show.
    """
    if not running_task_ids:
        return {}
    rows = session.execute(
        select(
            TaskStateStoreModel.task_id,
            TaskStateStoreModel.region_id,
            TaskStateStoreModel.region_index,
            TaskStateStoreModel.value,
        ).where(
            TaskStateStoreModel.dag_id == dag_id,
            TaskStateStoreModel.run_id == run_id,
            TaskStateStoreModel.task_id.in_(running_task_ids),
            TaskStateStoreModel.key == ITERATION_PROGRESS_KEY,
        )
    )
    values_by_task: defaultdict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for task_id, region_id, region_index, stored in rows:
        if latest_pass is not None and (task_id, region_id, region_index) not in latest_pass:
            continue
        try:
            value = json.loads(stored)
        except ValueError:
            continue
        # With `[workers] state_store_backend` set, the row may hold only a reference to the value.
        if isinstance(value, Mapping) and "total" in value:
            values_by_task[task_id].append(value)
    return {
        task_id: _add_up_iteration_progress(values, instance_counts.get(task_id, 0))
        for task_id, values in values_by_task.items()
    }


def has_started(state: Any, start_date: datetime | None) -> bool:
    """Tell whether a task instance has run, so an iteration holding only unstarted rows is not counted."""
    return start_date is not None or state in (TaskInstanceState.FAILED, TaskInstanceState.SUCCESS)


@dataclass
class GridNodeAgg:
    """Compact task instance summary used to aggregate grid state without keeping TI details."""

    child_states: Counter[Any] = field(default_factory=Counter)
    min_start_date: datetime | None = None
    max_end_date: datetime | None = None
    dag_version_number: int | None = None
    has_note: bool = False
    loop_iterations: dict[str, set[tuple[UUID, int]]] = field(default_factory=dict)
    latest_region: tuple[UUID, int] | None = None
    # Only meaningful while the summary holds a single task instance.
    retry_at: datetime | None = None
    # An unexpanded mapped task still has one row at map_index -1, so ``child_states`` alone
    # cannot tell it apart from a task that expanded into a single instance.
    mapped_count: int = 0

    def add_ti(
        self,
        *,
        state: Any,
        start_date: datetime | None,
        end_date: datetime | None,
        dag_version_number: int | None,
        has_note: bool = False,
        loop_positions: dict[str, tuple[UUID, int]] | None = None,
        is_latest_pass: bool = True,
        region: tuple[UUID, int] | None = None,
        retry_at: datetime | None = None,
        map_index: int = -1,
    ) -> None:
        """
        Merge one task instance row into the summary.

        Every pass counts towards the states. A looped task's cell stands for the work the loop
        did rather than one run of it, and the UI says how many iterations that covers, so an
        earlier pass that is re-running is visible instead of hidden behind a finished later one.

        ``is_latest_pass`` is false for a superseded iteration. Its state still counts, but it
        does not supply the coordinate: a link has to address the newest row.
        """
        self.child_states[state] += 1
        if map_index >= 0:
            self.mapped_count += 1
        self.retry_at = retry_at if self.child_states.total() == 1 else None
        # A looped task has one row per iteration, so a link without a coordinate cannot say
        # which one it means. Carry the newest so the grid can address it.
        if is_latest_pass and region is not None:
            self.latest_region = region
        if has_started(state, start_date):
            for loop_id, position in (loop_positions or {}).items():
                self.loop_iterations.setdefault(loop_id, set()).add(position)
        if start_date is not None and (self.min_start_date is None or start_date < self.min_start_date):
            self.min_start_date = start_date
        if end_date is not None and (self.max_end_date is None or end_date > self.max_end_date):
            self.max_end_date = end_date
        if dag_version_number is not None and (
            self.dag_version_number is None or dag_version_number > self.dag_version_number
        ):
            self.dag_version_number = dag_version_number
        self.has_note = self.has_note or has_note

    def merge(self, other: GridNodeAgg) -> None:
        """Merge another summary into this one."""
        self.child_states.update(other.child_states)
        self.mapped_count += other.mapped_count
        for loop_id, positions in other.loop_iterations.items():
            self.loop_iterations.setdefault(loop_id, set()).update(positions)
        if other.min_start_date is not None and (
            self.min_start_date is None or other.min_start_date < self.min_start_date
        ):
            self.min_start_date = other.min_start_date
        if other.max_end_date is not None and (
            self.max_end_date is None or other.max_end_date > self.max_end_date
        ):
            self.max_end_date = other.max_end_date
        if other.dag_version_number is not None and (
            self.dag_version_number is None or other.dag_version_number > self.dag_version_number
        ):
            self.dag_version_number = other.dag_version_number
        self.has_note = self.has_note or other.has_note

    def with_placeholder_state(self) -> GridNodeAgg:
        """Represent mapped tasks without rows as a single no-status square in the grid."""
        if self.child_states:
            return self
        placeholder = GridNodeAgg(dag_version_number=self.dag_version_number)
        placeholder.add_ti(
            state=None,
            start_date=None,
            end_date=None,
            dag_version_number=self.dag_version_number,
        )
        return placeholder


def _merge_node_dicts(current: list[dict[str, Any]], new: list[dict[str, Any]] | None) -> None:
    """Merge node dictionaries from different Dag versions, handling structure changes."""
    # Handle None case - can occur when merging old Dag versions
    # where a TaskGroup was converted to a task or vice versa
    if new is None:
        return

    current_nodes_by_id = {node["id"]: node for node in current}
    for node in new:
        node_id = node["id"]
        current_node = current_nodes_by_id.get(node_id)
        if current_node is not None:
            # Only merge children if current node already has children
            # This preserves the structure of the latest Dag version
            if current_node.get("children") is not None:
                _merge_node_dicts(current_node["children"], node.get("children"))
        else:
            current.append(node)
            current_nodes_by_id[node_id] = node


def agg_state(states):
    state_counts = states if isinstance(states, Counter) else Counter(states)
    for state in state_priority:
        if state in state_counts:
            return state
    return None


def _serialize_child_states(child_states: Counter[Any]) -> dict[str, int]:
    return {state if state is not None else "none": count for state, count in child_states.items()}


def _get_aggs_for_node(summary: GridNodeAgg) -> dict[str, Any]:
    return {
        "state": agg_state(summary.child_states),
        "min_start_date": summary.min_start_date,
        "max_end_date": summary.max_end_date,
        "child_states": _serialize_child_states(summary.child_states),
        "dag_version_number": summary.dag_version_number,
        "has_note": summary.has_note,
        "latest_region_id": None if summary.latest_region is None else summary.latest_region[0],
        "latest_region_index": None if summary.latest_region is None else summary.latest_region[1],
    }


def _find_aggregates(
    node: SerializedTaskGroup | SerializedBaseOperator,
    parent_node: SerializedTaskGroup | SerializedBaseOperator | None,
    ti_details: Mapping[str, GridNodeAgg],
    group_dict: dict[str | None, SerializedTaskGroup] | None = None,
) -> Iterable[tuple[dict[str, Any], GridNodeAgg]]:
    """Recursively fill the Task Group Map."""
    node_id = node.node_id
    parent_id = parent_node.node_id if parent_node else None
    # Do not mutate ti_details by accidental key creation
    summary = ti_details.get(node_id)
    if summary is None:
        summary = GridNodeAgg()

    if node is None:
        return
    # A task inside a mapped task group is not a MappedOperator, but it runs once per map index all the same.
    if isinstance(node, SerializedMappedOperator) or (
        isinstance(node, SerializedBaseOperator) and node.get_closest_mapped_task_group() is not None
    ):
        mapped_summary = summary.with_placeholder_state()
        yield (
            {
                "task_id": node_id,
                "task_display_name": node.task_display_name,
                "type": "mapped_task",
                "parent_id": parent_id,
                **_get_aggs_for_node(mapped_summary),
                "mapped_count": mapped_summary.mapped_count,
            },
            mapped_summary,
        )

        return
    if isinstance(node, SerializedTaskGroup):
        if group_dict is None:
            group_dict = node.dag.task_group.get_task_group_dict()
        children_summary = GridNodeAgg()
        for child in get_task_group_children_getter()(node, group_dict):
            for child_node, child_summary in _find_aggregates(
                node=child, parent_node=node, ti_details=ti_details, group_dict=group_dict
            ):
                if child_node["parent_id"] == node_id:
                    children_summary.merge(child_summary)
                yield child_node, child_summary
        if node_id:
            yield (
                {
                    "task_id": node_id,
                    "task_display_name": node_id,
                    "type": "group",
                    "parent_id": parent_id,
                    **_get_aggs_for_node(children_summary),
                    **(
                        {"loop_iterations_count": len(children_summary.loop_iterations.get(node_id, set()))}
                        if isinstance(node, SerializedLoopTaskGroup)
                        else {}
                    ),
                },
                children_summary,
            )
        return
    if isinstance(node, SerializedBaseOperator):
        yield (
            {
                "task_id": node_id,
                "task_display_name": node.task_display_name,
                "type": "task",
                "parent_id": parent_id,
                **_get_aggs_for_node(summary),
                "retry_at": summary.retry_at,
            },
            summary,
        )
        return


@dataclass
class LoopRunInputs:
    """The definitions and live task instances one Dag run contributes to a loop summary."""

    run: DagRun
    members: list[Any] = field(default_factory=list)
    group: SerializedLoopTaskGroup | None = None
    loop_definitions: dict[UUID | None, SerializedLoopTaskGroup] = field(default_factory=dict)
    regions: dict[UUID, DynamicRegion] = field(default_factory=dict)
    gate_reasons: dict[UUID, str] = field(default_factory=dict)
    error: HTTPException | None = None


def _find_loop_definition(
    run: DagRun, group_id: str, *, session: Session, dag_bag: DBDagBag
) -> SerializedLoopTaskGroup:
    if run.created_dag_version_id is None:
        raise HTTPException(404, "Pinned DAG definition not found")
    dag = dag_bag.get_dag(run.created_dag_version_id, session=session)
    definition = dag.task_group.get_task_group_dict().get(group_id) if dag else None
    if definition is None:
        raise HTTPException(404, "Task group not found")
    if not isinstance(definition, SerializedLoopTaskGroup):
        raise HTTPException(422, "Task group is not a loop")
    return definition


def load_loop_run_inputs(
    runs: Sequence[DagRun], group_id: str, *, session: Session, dag_bag: DBDagBag
) -> dict[str, LoopRunInputs]:
    """Load a loop's task instances and regions for several runs of one Dag in a fixed number of queries."""
    if not runs:
        return {}
    dag_id = runs[0].dag_id
    live = (
        TaskInstance.dag_id == dag_id,
        TaskInstance.run_id.in_([run.run_id for run in runs]),
        TaskInstance.working_set.is_(True),
    )
    version_ids_by_run: dict[str, set[UUID | None]] = defaultdict(set)
    for run_id, version_id in session.execute(
        select(TaskInstance.run_id, TaskInstance.dag_version_id).where(*live).distinct()
    ):
        version_ids_by_run[run_id].add(version_id)
    inputs = {run.run_id: LoopRunInputs(run=run) for run in runs}
    found_by_run: dict[str, dict[UUID | None, SerializedLoopTaskGroup]] = {}
    for run in runs:
        found: dict[UUID | None, SerializedLoopTaskGroup] = {}
        try:
            for version_id in version_ids_by_run[run.run_id]:
                pinned_id = version_id or run.created_dag_version_id
                if pinned_id is None:
                    raise HTTPException(404, "Pinned DAG definition not found")
                dag = dag_bag.get_dag(pinned_id, session=session)
                definition = dag.task_group.get_task_group_dict().get(group_id) if dag else None
                if isinstance(definition, SerializedLoopTaskGroup):
                    found[version_id] = definition
        except HTTPException as error:
            inputs[run.run_id].error = error
        else:
            found_by_run[run.run_id] = found
    task_ids_by_run = {
        run_id: {
            version_id: {task.task_id for task in definition.iter_tasks()}
            for version_id, definition in found.items()
        }
        for run_id, found in found_by_run.items()
    }
    wanted_task_ids = set().union(
        *(ids for versions in task_ids_by_run.values() for ids in versions.values())
    )
    if wanted_task_ids:
        member_rows = session.execute(
            select(
                TaskInstance.id,
                TaskInstance.run_id,
                TaskInstance.task_id,
                TaskInstance.region_id,
                TaskInstance.region_index,
                TaskInstance.state,
                TaskInstance.start_date,
                TaskInstance.end_date,
                TaskInstance.dag_version_id,
            )
            .where(*live, TaskInstance.task_id.in_(wanted_task_ids))
            .order_by(TaskInstance.task_id, TaskInstance.region_id, TaskInstance.region_index)
        )
        for ti in member_rows:
            if ti.task_id in task_ids_by_run.get(ti.run_id, {}).get(ti.dag_version_id, ()):
                inputs[ti.run_id].members.append(ti)
    regions: dict[UUID, DynamicRegion] = {}
    if any(run_inputs.members for run_inputs in inputs.values()):
        regions = {
            region.id: region
            for region in session.scalars(
                select(DynamicRegion).where(
                    DynamicRegion.dag_id == dag_id,
                    DynamicRegion.run_id.in_([run.run_id for run in runs]),
                )
            )
        }
    for run_id, run_inputs in inputs.items():
        if run_inputs.error is not None:
            continue
        found = found_by_run[run_id]
        run_inputs.loop_definitions = {
            ti.dag_version_id: found[ti.dag_version_id] for ti in run_inputs.members
        }
        run_inputs.group = next(iter(run_inputs.loop_definitions.values()), None)
        if run_inputs.group is None:
            try:
                run_inputs.group = _find_loop_definition(
                    run_inputs.run, group_id, session=session, dag_bag=dag_bag
                )
            except HTTPException as error:
                run_inputs.error = error
                continue
        run_inputs.regions = regions
    return inputs


def summarize_loop_run(
    inputs: LoopRunInputs, group_id: str, *, loop_region_id: UUID | None = None
) -> list[LoopSummaryResponse]:
    """Read each invocation of a loop separately, keyed by its fork family."""
    if inputs.error is not None:
        raise inputs.error
    run, members, regions, loop_definitions = (
        inputs.run,
        inputs.members,
        inputs.regions,
        inputs.loop_definitions,
    )
    group = inputs.group
    if TYPE_CHECKING:
        assert group is not None
    invocations: dict[UUID, dict[int, list[Any]]] = defaultdict(lambda: defaultdict(list))
    for ti in members:
        if position := loop_position(regions, ti.region_id, ti.region_index, group_id):
            family, index = position
            invocations[family][index].append(ti)
    families = sorted(invocations, key=str)
    if loop_region_id is not None and loop_region_id not in invocations:
        raise HTTPException(404, "Loop invocation not found in this Dag run")
    selected: list[UUID | None] = (
        [loop_region_id] if loop_region_id is not None else [*families] if families else [None]
    )
    region_options = [LoopInvocationResponse(region_id=family) for family in families]
    summaries = []
    for selected_family in selected:
        iterations = invocations[selected_family] if selected_family is not None else {}
        gate_rows = [
            ti
            for tasks in iterations.values()
            for ti in tasks
            if ti.task_id == loop_definitions[ti.dag_version_id].gate_task_id
        ]
        if gate_rows:
            group = loop_definitions[max(gate_rows, key=lambda ti: ti.region_index).dag_version_id]
        gate = group.dag.get_task(group.gate_task_id) if group.has_until else None
        rows = []
        failed = None
        reason_task = None
        for index, tasks in sorted(iterations.items()):
            states = [ti.state for ti in tasks]
            starts = [ti.start_date for ti in tasks if ti.start_date is not None]
            ends = [ti.end_date for ti in tasks if ti.end_date is not None]
            failures = [ti for ti in tasks if ti.state == TaskInstanceState.FAILED]
            if failures and failed is None:
                failed = index
                reason_task = failures[0].task_id
            rows.append(
                LoopIterationSummary(
                    index=index,
                    task_count=len(tasks),
                    decision_reason=next(
                        (inputs.gate_reasons[ti.id] for ti in tasks if ti.id in inputs.gate_reasons), None
                    ),
                    state=agg_state(states),
                    start_date=min(starts) if starts else None,
                    end_date=max(ends) if ends and all(s in State.finished for s in states) else None,
                )
            )
        latest = max(iterations, default=0)
        last_gate = next((ti for ti in iterations.get(latest, []) if ti.task_id == group.gate_task_id), None)
        active = any(ti.state not in State.finished for tasks in iterations.values() for ti in tasks)
        status: Literal["running", "stopped_early", "ran_to_cap", "failed", "skipped", "removed"] = "running"
        stopped = None
        reason: Literal["cap_reached", "iteration_failed"] | None = None
        if failed is not None:
            status, reason = "failed", "iteration_failed"
        elif not active and last_gate is not None:
            if last_gate.state == TaskInstanceState.SKIPPED:
                status = "skipped"
            elif last_gate.state == TaskInstanceState.REMOVED:
                status = "removed"
            elif last_gate.state == TaskInstanceState.UPSTREAM_FAILED:
                status = "failed"
            elif last_gate.state == TaskInstanceState.SUCCESS:
                if latest == group.max_iterations:
                    status = "ran_to_cap"
                    if not group.has_until:
                        reason = "cap_reached"
                else:
                    status, stopped = "stopped_early", latest
        summaries.append(
            LoopSummaryResponse(
                dag_id=run.dag_id,
                run_id=run.run_id,
                group_id=group_id,
                max_iterations=group.max_iterations,
                iterations_ran=sum(
                    any(has_started(ti.state, ti.start_date) for ti in tasks) for tasks in iterations.values()
                ),
                status=status,
                stopped_at_iteration=stopped,
                failed_at_iteration=failed,
                exit_criteria_name=group.gate_task_id.rpartition(".")[2] if gate is not None else None,
                exit_criteria_doc=gate.doc_md if gate is not None else None,
                reason=reason,
                reason_task_id=reason_task,
                loop_region_id=selected_family,
                loop_regions=region_options,
                iterations=rows,
            )
        )
    return summaries


def loop_run_summaries(
    run: DagRun,
    group_id: str,
    *,
    session: Session,
    dag_bag: DBDagBag,
    loop_region_id: UUID | None = None,
) -> list[LoopSummaryResponse]:
    """Summarize one run's loop invocations, loading its inputs through the batch loader."""
    inputs = load_loop_run_inputs([run], group_id, session=session, dag_bag=dag_bag)[run.run_id]
    gate_task_ids = {definition.gate_task_id for definition in inputs.loop_definitions.values()}
    if gate_ids := [ti.id for ti in inputs.members if ti.task_id in gate_task_ids]:
        inputs.gate_reasons = {
            gate_id: reason
            for gate_id, reason in session.execute(
                select(XComModelV2.task_instance_id, XComModelV2.value).where(
                    XComModelV2.task_instance_id.in_(gate_ids), XComModelV2.key == LOOP_DECISION_REASON_KEY
                )
            )
        }
    return summarize_loop_run(inputs, group_id, loop_region_id=loop_region_id)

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

import inspect
from typing import TYPE_CHECKING, Any

import attrs

from airflow.sdk._shared.dagnode.loop import validate_loops
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.definitions.taskgroup import MappedTaskGroup, TaskGroup

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.decorators.task_group import _TaskGroupFactory
    from airflow.sdk.definitions.loop import LoopDecision

LOOP_DECISION_REASON_MAX_BYTES = 512


def _get_until_doc(until: Callable[..., Any] | None) -> str | None:
    if (inspect.isfunction(until) or inspect.ismethod(until)) and until.__doc__:
        return inspect.cleandoc(until.__doc__)
    return None


def _validate_max_iterations(instance, attribute, value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError("max_iterations must be a positive integer")


@attrs.define(kw_only=True, repr=False)
class LoopTaskGroup(TaskGroup):
    """Private loop definition; runtime iteration creation is owned by the scheduler."""

    max_iterations: int = attrs.field(validator=_validate_max_iterations)
    has_until: bool = attrs.field()
    terminal_task_id: str = attrs.field(init=False, eq=False)
    gate_task_id: str = attrs.field(init=False, eq=False)

    def __attrs_post_init__(self):
        parent = self.parent_group
        while parent is not None:
            if isinstance(parent, LoopTaskGroup):
                raise NotImplementedError("Nested loops are not supported")
            if isinstance(parent, MappedTaskGroup):
                raise NotImplementedError("A loop cannot be inside a mapped task group")
            parent = parent.parent_group
        super().__attrs_post_init__()


def get_enclosing_loop(operator: Any) -> LoopTaskGroup | None:
    group = operator.task_group
    while isinstance(group, TaskGroup):
        if isinstance(group, LoopTaskGroup):
            return group
        group = group.parent_group
    return None


def is_loop_task_read_from_outside(producer: Any, consumer: Any) -> bool:
    """Tell whether ``consumer`` reads ``producer``, a task of a loop, without being in that loop itself."""
    loop = get_enclosing_loop(producer)
    if loop is None:
        return False
    consumer_loop = get_enclosing_loop(consumer)
    return consumer_loop is None or consumer_loop.group_id != loop.group_id


def get_edge_source(source: Any, target: Any) -> Any:
    """
    Return the task that ``target`` depends on when it is made downstream of ``source``.

    A task outside a loop waits for the loop's gate rather than for one of its tasks: the gate is what
    creates the next iteration, so a member alone finishes before the loop has produced its later
    iterations and a consumer would see only some of them.
    """
    loop = get_enclosing_loop(source)
    if loop is None or (gate_task_id := getattr(loop, "gate_task_id", None)) is None:
        return source
    target_loop = get_enclosing_loop(target)
    if target_loop is not None and target_loop.group_id == loop.group_id:
        return source
    return source.dag.get_task(gate_task_id)


def redirect_outside_edges_to_gate(group: LoopTaskGroup, gate: BaseOperator) -> None:
    """Make tasks outside the loop that the body already pointed at depend on the gate instead."""
    for task in list(group):
        for node_id in list(task.downstream_task_ids):
            downstream = gate.dag.get_task(node_id)
            inside = get_enclosing_loop(downstream)
            if inside is not None and inside.group_id == group.group_id:
                continue
            task.downstream_task_ids.discard(node_id)
            downstream.upstream_task_ids.discard(task.node_id)
            gate.downstream_task_ids.add(node_id)
            downstream.upstream_task_ids.add(gate.node_id)


def check_dag_result_outside_loop(operator: Any) -> None:
    """Raise if the operator sits in a loop group, whose tasks cannot be the Dag result."""
    group = operator.task_group
    while group is not None:
        if isinstance(group, LoopTaskGroup):
            raise ValueError(
                f"Task {operator.task_id!r} is inside a loop and cannot be a Dag result; "
                "publish the result through a task outside the loop"
            )
        group = group.parent_group


def _find_loop(group: TaskGroup | None) -> LoopTaskGroup | None:
    while group is not None:
        if isinstance(group, LoopTaskGroup):
            return group
        group = group.parent_group
    return None


def validate_dag_loops(dag: Any) -> None:
    """Validate all whole-Dag task loop rules on a Task SDK Dag."""
    groups = dag.task_group.get_task_group_dict()
    loops = {
        group_id: group
        for group_id, group in groups.items()
        if group_id is not None and isinstance(group, LoopTaskGroup)
    }
    if not loops:
        return
    consumers: list[tuple[str | None, str | None, Iterable[str]]] = [
        (
            task.task_id,
            loop.group_id if (loop := get_enclosing_loop(task)) is not None else None,
            (producer.task_id for producer in task.iter_expansion_sources()),
        )
        for task in dag.task_dict.values()
    ]
    consumers.extend(
        (
            group.group_id,
            loop.group_id if (loop := _find_loop(group.parent_group)) is not None else None,
            (producer.task_id for producer in group.iter_mapped_dependencies()),
        )
        for group in groups.values()
        if isinstance(group, MappedTaskGroup)
    )
    validate_loops(
        loops,
        parent_of=lambda gid: parent.group_id if (parent := groups[gid].parent_group) is not None else None,
        is_loop=lambda gid: isinstance(groups[gid], LoopTaskGroup),
        is_mapped_group=lambda gid: isinstance(groups[gid], MappedTaskGroup),
        tasks_of_loop=lambda gid: (task.task_id for task in loops[gid].iter_tasks()),
        gate_of=lambda gid: getattr(loops[gid], "gate_task_id", None),
        terminal_of=lambda gid: getattr(loops[gid], "terminal_task_id", None),
        returns_dag_result=lambda tid: bool(dag.get_task(tid).returns_dag_result),
        upstream_of=lambda tid: dag.get_task(tid).upstream_task_ids,
        downstream_of=lambda tid: dag.get_task(tid).downstream_task_ids,
        is_setup=lambda tid: bool(dag.get_task(tid).is_setup),
        is_teardown=lambda tid: bool(dag.get_task(tid).is_teardown),
        expanding_consumers=consumers,
        enclosing_loop_of_task=lambda tid: (
            loop.group_id
            if (task := dag.task_dict.get(tid)) is not None and (loop := get_enclosing_loop(task)) is not None
            else None
        ),
    )


class LoopGateOperator(BaseOperator):
    """Definition of a loop gate task."""

    def __init__(self, *, until: Callable[..., bool | LoopDecision] | None = None, **kwargs: Any):
        super().__init__(**kwargs)
        self.until = until

    def execute(self, context: Context) -> None:
        # execution_time.loop imports LOOP_DECISION_REASON_MAX_BYTES from this module.
        from airflow.sdk.execution_time.loop import execute_loop_gate

        execute_loop_gate(self, context)


def create_loop(
    factory: _TaskGroupFactory,
    /,
    *,
    max_iterations: int,
    until: Callable[..., bool | LoopDecision] | None = None,
) -> LoopTaskGroup:
    """Construct a loop group and its gate."""
    if until is not None and not callable(until):
        raise TypeError("until must be callable")
    if until is not None and (
        inspect.iscoroutinefunction(until) or inspect.iscoroutinefunction(type(until).__call__)
    ):
        raise TypeError("until must be synchronous")
    group = LoopTaskGroup(
        add_suffix_on_collision=True,
        **factory.tg_kwargs,
        max_iterations=max_iterations,
        has_until=until is not None,
    )
    with group:
        factory.apply_function_doc(group)
        factory.function(**factory.partial_kwargs)
        add_loop_gate(group, until)
    factory._task_group_created = True
    return group


def add_loop_gate(group: LoopTaskGroup, until: Callable[..., bool | LoopDecision] | None) -> None:
    """Give a filled loop group its gate, after the body's one terminal task."""
    from airflow.sdk.bases.decorator import get_unique_task_id

    terminals = {task.task_id: task for task in group.get_leaves()}
    if len(terminals) != 1:
        raise ValueError("A loop body must have exactly one terminal task definition")
    terminal = next(iter(terminals.values()))
    gate_name = getattr(until, "__name__", "__loop_gate")
    if not gate_name.isidentifier() or not gate_name.isascii():
        gate_name = "__loop_gate"
    gate = LoopGateOperator(
        task_id=get_unique_task_id(gate_name, dag=group.dag, task_group=group),
        until=until,
        doc_md=_get_until_doc(until),
        dag=group.dag,
        task_group=group,
    )
    terminal >> gate
    group.terminal_task_id = terminal.task_id
    group.gate_task_id = gate.task_id
    redirect_outside_edges_to_gate(group, gate)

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
"""
Check and normalize the task loops of a Dag a language SDK serialized.

Python checks a loop where the author writes it. A language SDK may check too, but the Dag processor is
what decides, so every language gets the same errors and the same graph.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow._shared.dagnode.cycle import detect_cycle
from airflow._shared.dagnode.loop import validate_loops
from airflow.models.task_coordinates import LOOP_GATE_OPERATOR, enclosing_loop, enclosing_loop_of_group
from airflow.serialization.definitions.mappedoperator import SerializedMappedOperator
from airflow.serialization.definitions.taskgroup import SerializedLoopTaskGroup, SerializedMappedTaskGroup
from airflow.serialization.enums import Encoding

if TYPE_CHECKING:
    from collections.abc import Iterable

    from airflow.serialization.definitions.dag import SerializedDAG


def normalize_loops(data: dict[str, Any], dag: SerializedDAG) -> None:
    """
    Raise ``ValueError`` for a loop core cannot run, and make each loop's gate its only way out.

    A task serialized as a gate outside a loop is refused too, in a Dag with no loop as well.

    *dag* is *data* deserialized. The edges are changed in *data*, which is what gets stored: the
    terminal task is put before the gate, and an edge from a body task to a task outside the loop
    leaves from the gate instead, as Python's ``create_loop`` does.
    """
    groups = list(dag.task_group.get_task_group_dict().values())
    loops = {
        group.group_id: group
        for group in groups
        if group.group_id is not None and isinstance(group, SerializedLoopTaskGroup)
    }
    if not loops:
        _check_gates_are_in_their_loops(dag)
        return
    group_by_id = {group.group_id: group for group in groups if group.group_id is not None}
    members_by_loop = {
        loop_id: {task.task_id for task in loop.iter_tasks()} for loop_id, loop in loops.items()
    }
    consumers: list[tuple[str | None, str | None, Iterable[str]]] = [
        (
            task.task_id,
            loop.group_id if (loop := enclosing_loop(task)) is not None else None,
            (producer.task_id for producer in task.iter_mapped_dependencies()),
        )
        for task in dag.task_dict.values()
        if isinstance(task, SerializedMappedOperator)
    ]
    consumers.extend(
        (
            group.group_id,
            loop.group_id if (loop := enclosing_loop_of_group(group)) is not None else None,
            (producer.task_id for producer in group.iter_mapped_dependencies()),
        )
        for group in groups
        if isinstance(group, SerializedMappedTaskGroup)
    )
    validate_loops(
        loops,
        parent_of=lambda gid: (
            parent.group_id if (parent := group_by_id[gid].parent_group) is not None else None
        ),
        is_loop=lambda gid: isinstance(group_by_id[gid], SerializedLoopTaskGroup),
        is_mapped_group=lambda gid: isinstance(group_by_id[gid], SerializedMappedTaskGroup),
        tasks_of_loop=members_by_loop.__getitem__,
        gate_of=lambda gid: loops[gid].gate_task_id,
        terminal_of=lambda gid: loops[gid].terminal_task_id,
        returns_dag_result=lambda tid: bool(dag.get_task(tid).returns_dag_result),
        upstream_of=lambda tid: dag.get_task(tid).upstream_task_ids,
        downstream_of=lambda tid: dag.get_task(tid).downstream_task_ids,
        is_setup=lambda tid: bool(dag.get_task(tid).is_setup),
        is_teardown=lambda tid: bool(dag.get_task(tid).is_teardown),
        expanding_consumers=consumers,
        enclosing_loop_of_task=lambda tid: (
            loop.group_id
            if (task := dag.task_dict.get(tid)) is not None and (loop := enclosing_loop(task)) is not None
            else None
        ),
        check_gate=lambda gid, members: _check_loop_gate(loops[gid], dag, members),
    )
    _check_gates_are_in_their_loops(dag)
    downstream = {
        task[Encoding.VAR]["task_id"]: set(task[Encoding.VAR].get("downstream_task_ids", []))
        for task in data["dag"]["tasks"]
    }
    for loop_id, loop in loops.items():
        _rewire_edges_out(loop, members_by_loop[loop_id], downstream)
    # The Dag as sent was checked for a cycle; the edges changed here can still close one.
    if (task_id := detect_cycle(downstream, downstream.__getitem__)) is not None:
        raise ValueError(f"Making each loop's gate its only way out makes a cycle through {task_id!r}")
    for task in data["dag"]["tasks"]:
        edges = downstream[task[Encoding.VAR]["task_id"]]
        if edges:
            task[Encoding.VAR]["downstream_task_ids"] = sorted(edges)
        else:
            task[Encoding.VAR].pop("downstream_task_ids", None)


def _check_gates_are_in_their_loops(dag: SerializedDAG) -> None:
    """Raise for a task serialized as a gate that is not the gate of its loop."""
    for task in dag.task_dict.values():
        if task.task_type != LOOP_GATE_OPERATOR:
            continue
        loop = enclosing_loop(task)
        if loop is None or loop.gate_task_id != task.task_id:
            raise ValueError(f"Task {task.task_id!r} is serialized as {LOOP_GATE_OPERATOR} but gates no loop")


def _check_loop_gate(loop: SerializedLoopTaskGroup, dag: SerializedDAG, members: set[str]) -> None:
    """Raise unless *loop*'s gate is an unmapped ``LoopGateOperator`` directly inside *loop*."""
    if loop.gate_task_id not in members:
        raise ValueError(
            f"Loop {loop.group_id!r} names gate {loop.gate_task_id!r}, which is not a task of it"
        )
    gate = dag.get_task(loop.gate_task_id)
    # Core finds a gate by its task type, so a gate serialized under another type would never end its loop.
    if gate.task_type != LOOP_GATE_OPERATOR:
        raise ValueError(
            f"The gate {loop.gate_task_id!r} of loop {loop.group_id!r} has to be serialized as "
            f"{LOOP_GATE_OPERATOR}, not {gate.task_type}"
        )
    # The gate has to sit directly in its loop group. One gate instance makes one decision per iteration,
    # so a mapped gate, or one under a mapped task group, would make several.
    if loop.gate_task_id not in loop.children:
        raise ValueError(
            f"The gate {loop.gate_task_id!r} of loop {loop.group_id!r} has to be a direct child of the loop"
        )
    if isinstance(gate, SerializedMappedOperator):
        raise ValueError(f"The gate {loop.gate_task_id!r} of loop {loop.group_id!r} cannot be mapped")
    # The scheduler completes an empty task without running it, so the gate would decide nothing.
    if gate.inherits_from_empty_operator:
        raise ValueError(f"The gate {loop.gate_task_id!r} of loop {loop.group_id!r} cannot be empty")
    # A trigger event completes the task with no decision, which would end the loop after one pass.
    if gate.start_from_trigger:
        raise ValueError(
            f"The gate {loop.gate_task_id!r} of loop {loop.group_id!r} cannot start from a trigger"
        )


def _rewire_edges_out(
    loop: SerializedLoopTaskGroup, members: set[str], downstream: dict[str, set[str]]
) -> None:
    gate = loop.gate_task_id
    downstream[loop.terminal_task_id].add(gate)
    for task_id in members - {gate}:
        outside = downstream[task_id] - members
        downstream[task_id] -= outside
        downstream[gate] |= outside

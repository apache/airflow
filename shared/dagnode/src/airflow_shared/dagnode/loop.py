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
Task loop validation rules shared between the Task SDK and the Dag processor.

The graph is read through callbacks, as in :mod:`~airflow_shared.dagnode.cycle`, so both live
Task SDK Dags and deserialized Dags in core enforce the same rules with the same errors.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable

__all__ = [
    "check_expansions_over_loop_tasks",
    "check_loop_dag_results",
    "check_loop_nesting",
    "check_loop_terminal_task",
    "find_loop_terminal_tasks",
    "validate_loops",
]


def find_loop_terminal_tasks(
    body_ids: Collection[str],
    *,
    upstream_of: Callable[[str], Iterable[str]],
    downstream_of: Callable[[str], Iterable[str]],
    is_setup: Callable[[str], bool],
    is_teardown: Callable[[str], bool],
) -> list[str]:
    """
    Return the sorted terminal task ids of a loop body, skipping teardowns.

    Follows ``TaskGroup.get_leaves()``: a body task with no downstream inside the body is a
    terminal task unless it is a teardown, in which case we walk upstream inside the body (skipping
    teardown-to-setup edges) until reaching tasks that have no other non-teardown downstream in
    the body.
    """
    body = set(body_ids)
    leaves: set[str] = set()
    visited_teardowns: set[str] = set()

    def has_non_teardown_downstream(task_id: str, *, exclude: str) -> bool:
        for down_id in downstream_of(task_id):
            if down_id == exclude or down_id not in body:
                continue
            if not is_teardown(down_id):
                return True
        return False

    def collect_non_teardown_upstreams(teardown_id: str) -> None:
        if teardown_id in visited_teardowns:
            return
        visited_teardowns.add(teardown_id)
        for up_id in upstream_of(teardown_id):
            if up_id not in body:
                continue
            if is_teardown(up_id):
                collect_non_teardown_upstreams(up_id)
            elif is_setup(up_id):
                # Do not traverse teardown-to-setup edges.
                continue
            elif not has_non_teardown_downstream(up_id, exclude=teardown_id):
                leaves.add(up_id)

    for task_id in body:
        if all(down_id not in body for down_id in downstream_of(task_id)):
            if not is_teardown(task_id):
                leaves.add(task_id)
            else:
                collect_non_teardown_upstreams(task_id)

    return sorted(leaves)


def check_loop_nesting(
    loop_id: str,
    *,
    parent_of: Callable[[str], str | None],
    is_loop: Callable[[str], bool],
    is_mapped_group: Callable[[str], bool],
) -> None:
    """Raise ``ValueError`` if *loop_id* sits inside another loop or a mapped task group."""
    parent_id = parent_of(loop_id)
    while parent_id is not None:
        if is_loop(parent_id):
            raise ValueError(f"Loop {loop_id!r} is inside loop {parent_id!r}; loops cannot be nested")
        if is_mapped_group(parent_id):
            raise ValueError(f"Loop {loop_id!r} cannot be inside mapped task group {parent_id!r}")
        parent_id = parent_of(parent_id)


def check_loop_dag_results(
    loop_id: str,
    task_ids: Iterable[str],
    *,
    returns_dag_result: Callable[[str], bool],
) -> None:
    """Raise ``ValueError`` if any task in *loop_id* is marked as a Dag result."""
    for task_id in task_ids:
        if returns_dag_result(task_id):
            raise ValueError(f"Task {task_id!r} is inside loop {loop_id!r} and cannot be a Dag result")


def check_loop_terminal_task(
    loop_id: str,
    terminal_task_id: str,
    body_ids: Collection[str],
    *,
    upstream_of: Callable[[str], Iterable[str]],
    downstream_of: Callable[[str], Iterable[str]],
    is_setup: Callable[[str], bool],
    is_teardown: Callable[[str], bool],
) -> None:
    """Raise ``ValueError`` unless *body_ids* ends in *terminal_task_id* alone, skipping teardowns."""
    leaves = find_loop_terminal_tasks(
        body_ids,
        upstream_of=upstream_of,
        downstream_of=downstream_of,
        is_setup=is_setup,
        is_teardown=is_teardown,
    )
    if leaves != [terminal_task_id]:
        raise ValueError(
            f"The body of loop {loop_id!r} has to end in exactly one task, its terminal task "
            f"{terminal_task_id!r}, but it ends in {leaves}"
        )


def check_expansions_over_loop_tasks(
    consumers: Iterable[tuple[str | None, str | None, Iterable[str]]],
    *,
    enclosing_loop_of_task: Callable[[str], str | None],
) -> None:
    """Raise ``ValueError`` for a mapped or iterated consumer reading a loop task from outside its loop."""
    for consumer_id, consumer_loop_id, producer_ids in consumers:
        for producer_id in producer_ids:
            loop_id = enclosing_loop_of_task(producer_id)
            if loop_id is not None and consumer_loop_id != loop_id:
                raise ValueError(
                    f"{consumer_id!r} cannot expand or iterate over {producer_id!r}, a task in loop "
                    f"{loop_id!r}; only tasks in the same loop can expand or iterate over its output"
                )


def validate_loops(
    loop_ids: Iterable[str],
    *,
    parent_of: Callable[[str], str | None],
    is_loop: Callable[[str], bool],
    is_mapped_group: Callable[[str], bool],
    tasks_of_loop: Callable[[str], Iterable[str]],
    gate_of: Callable[[str], str | None],
    terminal_of: Callable[[str], str | None],
    returns_dag_result: Callable[[str], bool],
    upstream_of: Callable[[str], Iterable[str]],
    downstream_of: Callable[[str], Iterable[str]],
    is_setup: Callable[[str], bool],
    is_teardown: Callable[[str], bool],
    expanding_consumers: Iterable[tuple[str | None, str | None, Iterable[str]]],
    enclosing_loop_of_task: Callable[[str], str | None],
    check_gate: Callable[[str, set[str]], None] | None = None,
) -> None:
    """Validate all whole-Dag task loop rules through callbacks."""
    for loop_id in loop_ids:
        check_loop_nesting(
            loop_id,
            parent_of=parent_of,
            is_loop=is_loop,
            is_mapped_group=is_mapped_group,
        )
        members = set(tasks_of_loop(loop_id))
        if check_gate is not None:
            check_gate(loop_id, members)
        check_loop_dag_results(loop_id, members, returns_dag_result=returns_dag_result)
        gate_id = gate_of(loop_id)
        terminal_id = terminal_of(loop_id)
        if terminal_id is not None:
            body_ids = members - {gate_id} if gate_id is not None else members
            check_loop_terminal_task(
                loop_id,
                terminal_id,
                body_ids,
                upstream_of=upstream_of,
                downstream_of=downstream_of,
                is_setup=is_setup,
                is_teardown=is_teardown,
            )
    check_expansions_over_loop_tasks(
        expanding_consumers,
        enclosing_loop_of_task=enclosing_loop_of_task,
    )

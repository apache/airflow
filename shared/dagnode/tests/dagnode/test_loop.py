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

import pytest

from airflow_shared.dagnode.loop import (
    check_expansions_over_loop_tasks,
    check_loop_dag_results,
    check_loop_nesting,
    check_loop_terminal_task,
    find_loop_terminal_tasks,
    validate_loops,
)


def _edges(downstream: dict[str, list[str]]) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    upstream: dict[str, list[str]] = {node: [] for node in downstream}
    for src, targets in downstream.items():
        for dst in targets:
            if dst in upstream:
                upstream[dst].append(src)
    return upstream, downstream


@pytest.mark.parametrize(
    ("downstream", "setups", "teardowns", "expected"),
    [
        pytest.param({"a": ["b"], "b": []}, set(), set(), ["b"], id="simple-chain"),
        pytest.param({"a": ["b"], "b": ["outside"]}, set(), set(), ["b"], id="edge-leaves-body"),
        pytest.param({"a": [], "b": []}, set(), set(), ["a", "b"], id="two-leaves"),
        pytest.param({}, set(), set(), [], id="empty-body"),
        pytest.param(
            {"setup": ["work", "td"], "work": ["td"], "td": []},
            {"setup"},
            {"td"},
            ["work"],
            id="setup-work-teardown",
        ),
        pytest.param(
            {"setup": ["work", "td1", "td2"], "work": ["td1", "td2"], "td1": [], "td2": []},
            {"setup"},
            {"td1", "td2"},
            ["work"],
            id="shared-terminal-two-teardowns",
        ),
        pytest.param(
            {"work": ["td1"], "td1": ["td2"], "td2": []},
            set(),
            {"td1", "td2"},
            ["work"],
            id="chained-teardowns",
        ),
        pytest.param(
            {"w1": ["w2", "td"], "w2": ["td"], "td": []},
            set(),
            {"td"},
            ["w2"],
            id="non-teardown-sibling-hides-earlier-upstream",
        ),
        pytest.param(
            {"setup": ["td"], "td": []},
            {"setup"},
            {"td"},
            [],
            id="setup-to-teardown-only-has-no-terminal",
        ),
        pytest.param(
            {"w1": ["td"], "w2": ["td"], "td": []},
            set(),
            {"td"},
            ["w1", "w2"],
            id="two-work-tasks-feeding-one-teardown",
        ),
    ],
)
def test_find_loop_terminal_tasks(downstream, setups, teardowns, expected):
    upstream, downstream = _edges(downstream)
    assert (
        find_loop_terminal_tasks(
            downstream,
            upstream_of=upstream.__getitem__,
            downstream_of=downstream.__getitem__,
            is_setup=setups.__contains__,
            is_teardown=teardowns.__contains__,
        )
        == expected
    )


def test_check_loop_terminal_task_rejects_mismatch():
    upstream, downstream = _edges({"a": [], "b": []})
    with pytest.raises(
        ValueError,
        match=r"The body of loop 'body' has to end in exactly one task, its terminal task 'a', but it ends in \['a', 'b'\]",
    ):
        check_loop_terminal_task(
            "body",
            "a",
            downstream,
            upstream_of=upstream.__getitem__,
            downstream_of=downstream.__getitem__,
            is_setup=lambda _: False,
            is_teardown=lambda _: False,
        )


@pytest.mark.parametrize(
    ("parents", "loops", "mapped", "target", "error"),
    [
        pytest.param(
            {"outer": None, "inner": "outer"}, {"outer", "inner"}, set(), "inner", "is inside loop 'outer'"
        ),
        pytest.param(
            {"outer": None, "mid": "outer", "inner": "mid"},
            {"outer", "inner"},
            set(),
            "inner",
            "is inside loop 'outer'",
        ),
        pytest.param(
            {"mapped": None, "inner": "mapped"},
            {"inner"},
            {"mapped"},
            "inner",
            "cannot be inside mapped task group 'mapped'",
        ),
    ],
)
def test_check_loop_nesting_rejects_nested_and_mapped(parents, loops, mapped, target, error):
    with pytest.raises(ValueError, match=error):
        check_loop_nesting(
            target,
            parent_of=parents.__getitem__,
            is_loop=loops.__contains__,
            is_mapped_group=mapped.__contains__,
        )


def test_check_loop_nesting_allows_ordinary_parent_group():
    parents = {"ordinary": None, "inner": "ordinary"}
    check_loop_nesting(
        "inner",
        parent_of=parents.__getitem__,
        is_loop={"inner"}.__contains__,
        is_mapped_group=set().__contains__,
    )


def test_check_loop_dag_results_rejects_result_task():
    with pytest.raises(ValueError, match="Task 'body.t' is inside loop 'body' and cannot be a Dag result"):
        check_loop_dag_results("body", ["body.a", "body.t"], returns_dag_result={"body.t"}.__contains__)


def test_check_expansions_over_loop_tasks():
    task_loops = {"body.p": "body"}
    check_expansions_over_loop_tasks(
        [("body.c", "body", ["body.p"]), ("outside", None, ["other"])],
        enclosing_loop_of_task=task_loops.get,
    )
    with pytest.raises(
        ValueError,
        match="'outside' cannot expand or iterate over 'body.p', a task in loop 'body'",
    ):
        check_expansions_over_loop_tasks(
            [("outside", None, ["body.p"])],
            enclosing_loop_of_task=task_loops.get,
        )


def test_validate_loops_runs_gate_hook_and_all_rules():
    upstream, downstream = _edges({"body.work": ["body.td", "body.gate"], "body.td": [], "body.gate": []})
    called: list[tuple[str, set[str]]] = []

    validate_loops(
        ["body"],
        parent_of={"body": None}.__getitem__,
        is_loop={"body"}.__contains__,
        is_mapped_group=set().__contains__,
        tasks_of_loop={"body": ["body.work", "body.td", "body.gate"]}.__getitem__,
        gate_of={"body": "body.gate"}.__getitem__,
        terminal_of={"body": "body.work"}.__getitem__,
        returns_dag_result=lambda _: False,
        upstream_of=upstream.__getitem__,
        downstream_of=downstream.__getitem__,
        is_setup=lambda _: False,
        is_teardown={"body.td"}.__contains__,
        expanding_consumers=[],
        enclosing_loop_of_task=lambda _: None,
        check_gate=lambda loop_id, members: called.append((loop_id, members)),
    )

    assert called == [("body", {"body.work", "body.td", "body.gate"})]

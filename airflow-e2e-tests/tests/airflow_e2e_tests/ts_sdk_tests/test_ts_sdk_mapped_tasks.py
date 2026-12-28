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
End-to-end tests of mapped tasks in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_mapped_tasks.py -xvs

``ts-sdk/example/src/mapped-tasks.ts`` declares three Dags. ``ts_mapped_tasks`` has a task for each form of
``expand``, ``expandKwargs``, ``partial``, ``map``, ``zip`` and ``concat``, and a reduce over a mapped task.
``ts_mapped_tasks_failures`` has instances that end before their handler runs, and ``ts_mapped_tasks_loop`` maps
tasks in the body of a task loop.
``ts_mapped_tasks_stub`` is a Python Dag whose mapped ``@task.stub`` tasks run the TypeScript handlers of
``mapped-stubs.ts``.

Airflow expands each task, so the tests read every instance by its map index through the REST API: its state,
its rendered map index and its return value.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600
# Task logs are written when the task ends; allow time for them to be served.
_LOG_FETCH_TIMEOUT = 120

_DAG_ID = "ts_mapped_tasks"
_FAILURES_DAG_ID = "ts_mapped_tasks_failures"
_LOOP_DAG_ID = "ts_mapped_tasks_loop"
_STUB_DAG_ID = "ts_mapped_tasks_stub"
_DAG_IDS = (_DAG_ID, _FAILURES_DAG_ID, _LOOP_DAG_ID, _STUB_DAG_ID)


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]

    @property
    def ti_states(self) -> dict[str, list[str]]:
        """Every task's instance states, in map index order."""
        return {ti["task_id"]: self.states(ti["task_id"]) for ti in self.tis}

    def instances(self, task_id: str) -> list[dict]:
        """The task instances of a task in map index order; a loop task's come iteration by iteration."""
        found = [ti for ti in self.tis if ti["task_id"] == task_id]
        return sorted(found, key=lambda ti: (_iteration(ti), ti["map_index"]))

    def states(self, task_id: str) -> list[str]:
        return [ti["state"] for ti in self.instances(task_id)]

    def rendered_map_indexes(self, task_id: str) -> list[str]:
        return [ti["rendered_map_index"] for ti in self.instances(task_id)]

    def xcom(self, task_id: str, map_index: int = -1):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value", map_index=map_index
        )["value"]

    def has_xcom(self, task_id: str, map_index: int = -1) -> bool:
        try:
            self.xcom(task_id, map_index)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == HTTPStatus.NOT_FOUND:
                return False
            raise
        return True

    def values(self, task_id: str) -> list:
        """The return value of every instance of a task, in map index order."""
        return [self.xcom(task_id, ti["map_index"]) for ti in self.instances(task_id)]

    def log(self, task_id: str, map_index: int, try_number: int = 1, until: str | None = None) -> str:
        """The log of a try, once it exists and, when ``until`` is given, shows that text."""
        deadline = time.monotonic() + _LOG_FETCH_TIMEOUT
        while True:
            resp = self.client.get_task_logs(
                dag_id=self.dag_id,
                run_id=self.run_id,
                task_id=task_id,
                try_number=try_number,
                map_index=map_index,
            )
            text = "\n".join(str(entry) for entry in resp.get("content", []) if isinstance(entry, dict))
            if (until in text if until else text.strip()) or time.monotonic() > deadline:
                return text
            time.sleep(3)


def _iteration(ti: dict) -> int:
    loop_iteration = ti.get("loop_iteration")
    return loop_iteration["iteration"] if loop_iteration else 0


def _trigger_and_wait(client: AirflowClient, dag_id: str) -> _Run:
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    listing = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    tis = listing.get("task_instances", [])
    assert len(tis) == listing["total_entries"], "the listing is paged; read every page"
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _DAG_ID)


@pytest.fixture(scope="module")
def failures_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _FAILURES_DAG_ID)


@pytest.fixture(scope="module")
def loop_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _LOOP_DAG_ID)


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _STUB_DAG_ID)


# A Dag definition: every form of mapping.


def test_every_instance_succeeds_but_the_skipped_one(run):
    assert run.state == "success", run.ti_states
    skipped = {(ti["task_id"], ti["map_index"]) for ti in run.tis if ti["state"] == "skipped"}
    assert skipped == {("picky", 2)}
    assert {ti["state"] for ti in run.tis} == {"success", "skipped"}


@pytest.mark.parametrize(
    ("task_id", "expected"),
    [
        # `files.map(trim)` gives "a.csv" and "bb.csv"; each length is added to the length of "raw".
        pytest.param("measure", [8, 9], id="expand-over-a-map-with-partial"),
        pytest.param("tag", ["env=prod", "team=data"], id="expand-over-a-dict"),
        pytest.param("pair", ["a.csv:10", "bb.csv:null"], id="zip-with-padding"),
        pytest.param("sized", [True, False], id="expandKwargs-over-a-literal-list"),
        pytest.param("locate", ["raw/a.csv", "raw/bb.csv"], id="expandKwargs-over-a-map-with-partial"),
        pytest.param("audit", [16, 18], id="expand-over-a-mapped-task"),
    ],
)
def test_each_form_gives_one_value_per_map_index(run, task_id, expected):
    assert [ti["map_index"] for ti in run.instances(task_id)] == list(range(len(expected)))
    assert run.values(task_id) == expected


def test_a_cross_product_has_one_instance_per_combination(run):
    values = run.values("grid")

    # The order is Python's; the core conformance tests pin it. Every instance reads expandedTiCount.
    assert sorted(values) == ["a1/4", "a2/4", "b1/4", "b2/4"]
    assert [ti["map_index"] for ti in run.instances("grid")] == [0, 1, 2, 3]


def test_an_instance_sets_its_own_label(run):
    assert run.rendered_map_indexes("measure") == ["a.csv", "bb.csv"]
    # Without a label, the label is the map index.
    assert run.rendered_map_indexes("tag") == ["0", "1"]


def test_an_unmapped_task_has_no_map_index_or_count(run):
    (instance,) = run.instances("unmapped_context")

    assert instance["map_index"] == -1
    assert instance["rendered_map_index"] == "solo"
    # `String(getContext().expandedTiCount)` with a null count.
    assert run.xcom("unmapped_context") == "null"


def test_a_map_function_can_skip_an_instance(run):
    assert run.states("picky") == ["success", "success", "skipped"]
    assert run.xcom("picky", 0) == "a.csv"
    assert run.xcom("picky", 1) == "bb.csv"
    assert not run.has_xcom("picky", 2)
    assert "c.csv is not wanted" in run.log("picky", 2, until="c.csv is not wanted")


def test_a_stored_null_is_an_element(run):
    assert run.xcom("nulls") == ["x", None, "y"]
    assert run.states("show_null") == ["success"] * 3
    # The handler turns what it got into a string, so the null reached instance 1 as null.
    assert run.values("show_null") == ["x", "null", "y"]


def test_a_reduce_reads_every_instance_of_a_mapped_task(run):
    # `measure` gives 8 and 9.
    assert run.xcom("summarize") == {"count": 2, "total": 17, "last": 9}


# A Dag definition: instances that end before their handler runs.


def test_the_failures_run_fails(failures_run):
    assert failures_run.state == "failed", failures_run.ti_states
    assert failures_run.states("numbers") == ["success"]


def test_a_map_function_that_throws_fails_one_instance_and_retries_it(failures_run):
    assert failures_run.states("boom") == ["success", "failed"]
    assert failures_run.xcom("boom", 0) == 1
    # The throw is the task's own failure, so the retry budget applies: it ran twice.
    assert [ti["try_number"] for ti in failures_run.instances("boom")] == [1, 2]
    message = "A map() function failed: bad element 2"
    for try_number in (1, 2):
        assert message in failures_run.log("boom", 1, try_number, until=message)


def test_expand_kwargs_cannot_set_what_partial_sets(failures_run):
    message = "which partial() also sets"

    assert failures_run.states("conflict") == ["failed", "failed"]
    # A Python task fails the same way and is retried, so each instance used its two retries.
    assert [ti["try_number"] for ti in failures_run.instances("conflict")] == [3, 3]
    assert message in failures_run.log("conflict", 0, until=message)


def test_a_map_function_cannot_return_a_promise(failures_run):
    message = "map() takes a synchronous function"

    assert failures_run.states("async_map") == ["failed", "failed"]
    # A retry would meet the same function, so both instances stop at their first try despite two retries.
    assert [ti["try_number"] for ti in failures_run.instances("async_map")] == [1, 1]
    assert message in failures_run.log("async_map", 0, until=message)


def test_expand_kwargs_items_must_be_dicts(failures_run):
    message = "expand_kwargs() expects a list[dict], not list[int]"

    assert failures_run.states("bad_items") == ["failed", "failed"]
    # The sidecar reports this, as a failure that may pass on a retry, so each instance ran twice.
    assert [ti["try_number"] for ti in failures_run.instances("bad_items")] == [2, 2]
    assert message in failures_run.log("bad_items", 0, try_number=2, until=message)


# A Dag definition: a mapped task in a loop body.


def test_a_mapped_task_in_a_loop_body_expands_in_every_iteration(loop_run):
    assert loop_run.state == "success", loop_run.ti_states
    expected = [(1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1)]

    assert [(_iteration(ti), ti["map_index"]) for ti in loop_run.instances("rounds.double")] == expected


def test_a_task_outside_the_loop_reads_every_instance_of_every_iteration(loop_run):
    # `produce` returns [i, 10 * i] in iteration i, and `double` doubles each: by iteration, then map index.
    assert loop_run.xcom("collect") == {"count": 6, "values": [2, 20, 4, 40, 6, 60]}


def test_a_mapped_last_task_feeds_the_gate_and_the_next_iteration(loop_run):
    iterations = [_iteration(ti) for ti in loop_run.instances("grow.step")]

    # Each instance multiplies the last value of the previous iteration; the gate stops at 243 >= 100.
    assert iterations == [1, 1, 2, 2, 3, 3, 4, 4, 5, 5]
    assert [_iteration(ti) for ti in loop_run.instances("grow.bigEnough")] == [1, 2, 3, 4, 5]
    assert loop_run.xcom("history") == {"count": 10, "values": [2, 3, 6, 9, 18, 27, 54, 81, 162, 243]}


# A Python Dag whose mapped stub tasks run TypeScript handlers.


def test_the_stub_run_succeeds_with_one_skipped_instance(stub_run):
    assert stub_run.state == "success", stub_run.ti_states
    assert stub_run.states("picky") == ["skipped", "success"]


@pytest.mark.parametrize(
    ("task_id", "expected"),
    [
        # `partial(region="eu")` and `rows.map(strip)`: the handler gets the stripped value.
        pytest.param("transform", ["eu:uk", "eu:fr"], id="expand-over-a-python-map"),
        # `rows.zip(lookup())` gives pairs, which the handler reads as lists.
        pytest.param("pair", ["uk:1", "fr:2"], id="zip"),
        # `bucket` comes from the stub's default, not from the handler's.
        pytest.param("load", ["raw/uk", "raw/fr"], id="expand-kwargs-and-the-stub-signature"),
        pytest.param("per_region.first", ["first:north", "first:south"], id="mapped-task-group-first-task"),
        pytest.param(
            "per_region.second",
            ["first:north>north", "first:south>south"],
            id="mapped-task-group-second-task",
        ),
    ],
)
def test_a_handler_gets_the_arguments_python_resolved(stub_run, task_id, expected):
    assert stub_run.values(task_id) == expected


def test_a_handler_sets_the_label_of_its_instance(stub_run):
    assert stub_run.rendered_map_indexes("transform") == ["uk", "fr"]


def test_a_map_function_that_skips_in_python_never_reaches_a_handler(stub_run):
    message = "uk is not wanted"

    assert not stub_run.has_xcom("picky", 0)
    assert stub_run.xcom("picky", 1) == "fr"
    assert message in stub_run.log("picky", 0, until=message)


def test_a_handler_reads_every_instance_of_a_mapped_task(stub_run):
    assert stub_run.xcom("report") == 2
    assert stub_run.xcom("report_regions") == ["first:north>north", "first:south>south"]

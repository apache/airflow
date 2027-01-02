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
End-to-end test of mapped tasks in the Go SDK.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_mapped_tasks.py -xvs

``go-sdk/example/native/mapped.go`` declares ``go_native_mapped`` (every form of a mapped task and the reduces
that read them), ``go_native_mapped_failures`` (a Map callable that fails and one that skips) and
``go_native_mapped_loop`` (a mapped terminal task that feeds the gate). ``go-sdk/dags/go_examples.py`` declares
``go_mapped_stub``, a Python Dag whose mapped ``@task.stub`` tasks run handlers of the Go example bundle.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600


def _run(client: AirflowClient, dag_id: str) -> tuple[str, str, list[dict]]:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_GO_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, tis


def _instances(tis: list[dict], task_id: str) -> dict[int, dict]:
    return {ti["map_index"]: ti for ti in tis if ti["task_id"] == task_id}


@pytest.fixture(scope="module")
def mapped_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    return client, *_run(client, "go_native_mapped")


@pytest.fixture(scope="module")
def failures_run() -> tuple[str, list[dict]]:
    _, state, tis = _run(AirflowClient(), "go_native_mapped_failures")
    return state, tis


@pytest.fixture(scope="module")
def loop_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    return client, *_run(client, "go_native_mapped_loop")


@pytest.fixture(scope="module")
def stub_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    return client, *_run(client, "go_mapped_stub")


def _value(client: AirflowClient, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
    return client.get_xcom_value(
        dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value", map_index=map_index
    )["value"]


def test_every_form_of_a_mapped_task_ran_one_instance_per_element(mapped_run):
    _, _, state, tis = mapped_run
    assert state == "success", {(ti["task_id"], ti["map_index"]): ti["state"] for ti in tis}
    expected = {"measure": 3, "tag": 2, "pair": 3, "chain": 4, "copyFile": 2, "cell": 4}
    for task_id, count in expected.items():
        assert sorted(_instances(tis, task_id)) == list(range(count)), task_id


def test_each_instance_gets_its_element(mapped_run):
    client, run_id, *_ = mapped_run

    def values(task_id: str, count: int) -> list:
        return [_value(client, "go_native_mapped", run_id, task_id, i) for i in range(count)]

    # A map expands into one airflow.Entry per key, in the order of the stored dict.
    assert values("tag", 2) == ["north=ana", "south=bo"]
    # The zip pads the shorter part with the FillValue; fmt.Sprint puts no space between two strings.
    assert values("pair", 3) == [" a.csvd.csv", "b.csv -", "c.csv-"]
    # The concat gives the elements of files, then those of extra, untrimmed.
    assert values("chain", 4) == [" a.csv", "b.csv ", "c.csv", "d.csv"]
    # Each object of the literal fills the struct parameter.
    assert values("copyFile", 2) == ["a.csv>x/a.csv", "b.csv>x/b.csv"]


def test_an_instance_labels_itself_and_reads_the_expanded_count(mapped_run):
    client, run_id, _, tis = mapped_run
    measure = _instances(tis, "measure")

    assert [measure[i]["rendered_map_index"] for i in range(3)] == ["a.csv", "b.csv", "c.csv"]
    # len(file) * 10 + ExpandedTICount, where the Map callable trimmed the name.
    assert [_value(client, "go_native_mapped", run_id, "measure", i) for i in range(3)] == [53, 53, 53]


def test_the_reduce_reads_every_instance(mapped_run):
    client, run_id, *_ = mapped_run
    assert _value(client, "go_native_mapped", run_id, "total") == 159
    assert _value(client, "go_native_mapped", run_id, "gridTotal") == 90


def test_a_skipped_instance_gives_no_result_and_a_nil_result_is_an_element(mapped_run):
    client, run_id, _, tis = mapped_run
    maybe = _instances(tis, "maybe")

    assert {i: ti["state"] for i, ti in maybe.items()} == {0: "success", 1: "skipped", 2: "success"}
    assert _value(client, "go_native_mapped", run_id, "countSkips") == 2
    assert _value(client, "go_native_mapped", run_id, "countNulls") == 1


def test_a_map_callable_that_fails_fails_the_task_after_its_retry(failures_run):
    state, tis = failures_run
    fails = _instances(tis, "fails")

    assert state == "failed"
    assert fails[1]["state"] == "failed"
    assert fails[1]["try_number"] == 2
    assert {ti["state"] for ti in _instances(tis, "skips").values()} == {"skipped"}


def test_a_mapped_terminal_task_feeds_the_gate(loop_run):
    client, run_id, state, tis = loop_run
    assert state == "success", {(ti["task_id"], ti["map_index"]): ti["state"] for ti in tis}
    # Three instances in each of the two iterations, which a task outside the loop reads as one sequence.
    assert _value(client, "go_native_mapped_loop", run_id, "collect") == 6


def test_the_python_dag_runs_go_handlers_for_its_mapped_stubs(stub_run):
    client, run_id, state, tis = stub_run
    assert state == "success", {(ti["task_id"], ti["map_index"]): ti["state"] for ti in tis}
    shout = _instances(tis, "shout")
    assert [_value(client, "go_mapped_stub", run_id, "shout", i) for i in sorted(shout)] == [
        "A!",
        "BB!",
        "!",
        "CCC!",
    ]
    assert {i: ti["state"] for i, ti in _instances(tis, "length").items()} == {
        0: "success",
        1: "success",
        2: "skipped",
        3: "success",
    }
    assert _value(client, "go_mapped_stub", run_id, "total") == 6
    # A Python dict arrives as an airflow.Entry per key, and a zip as a slice of its parts' elements.
    assert [_value(client, "go_mapped_stub", run_id, "tag", i) for i in range(2)] == ["north=1", "south=2"]
    assert [_value(client, "go_mapped_stub", run_id, "pair", i) for i in range(4)] == [
        "aa",
        "bbbb",
        "",
        "cccccc",
    ]

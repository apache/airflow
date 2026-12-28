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
End-to-end test of mapped tasks declared in Java.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_mapped_tasks.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares ``java_native_mapped_e2e`` (every form of mapping),
``java_native_mapped_failures_e2e`` (a ``map`` callable that throws) and ``java_native_mapped_loop_e2e`` (a loop that
ends in a mapped task). The ``java-test-bundle`` JAR implements the mapped stubs of the Python Dag
``java_mapped_stub``. Airflow picks each instance's element, and the Java runtime runs the callables and the tasks.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR, and each task starts another.
_JAVA_TASK_TIMEOUT = 600

_DAG_ID = "java_native_mapped_e2e"
_FAILURES_DAG_ID = "java_native_mapped_failures_e2e"
_LOOP_DAG_ID = "java_native_mapped_loop_e2e"
_STUB_DAG_ID = "java_mapped_stub"


def _run(client: AirflowClient, dag_id: str) -> tuple[str, str, list[dict]]:
    client.wait_for_dag(dag_id, timeout=_JAVA_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return run_id, state, tis


@pytest.fixture(scope="module")
def completed_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    return client, *_run(client, _DAG_ID)


@pytest.fixture(scope="module")
def failures_run() -> tuple[str, list[dict]]:
    _, state, tis = _run(AirflowClient(), _FAILURES_DAG_ID)
    return state, tis


@pytest.fixture(scope="module")
def loop_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    return client, *_run(client, _LOOP_DAG_ID)


@pytest.fixture(scope="module")
def stub_run() -> tuple[AirflowClient, str, str, list[dict]]:
    client = AirflowClient()
    return client, *_run(client, _STUB_DAG_ID)


def _instances(tis: list[dict], task_id: str) -> dict[int, dict]:
    return {ti["map_index"]: ti for ti in tis if ti["task_id"] == task_id}


def _value(client: AirflowClient, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
    entry = client.get_xcom_value(
        dag_id=dag_id, task_id=task_id, run_id=run_id, key="return_value", map_index=map_index
    )
    return entry["value"]


def test_dag_run_succeeded_though_one_instance_skipped(completed_run):
    _, _, state, tis = completed_run
    assert state == "success", {(ti["task_id"], ti["map_index"]): ti["state"] for ti in tis}


def test_every_instance_ran_with_its_element_and_its_label(completed_run):
    client, run_id, _, tis = completed_run
    measure = _instances(tis, "measure")

    # The blank name is stripped by the map callable, and the expanded count reaches each instance.
    assert {index: _value(client, _DAG_ID, run_id, "measure", index) for index in measure} == {
        0: 408,
        1: 409,
        2: 403,
        3: 411,
    }
    assert {index: ti["rendered_map_index"] for index, ti in measure.items()} == {
        0: "file:a.csv",
        1: "file:bb.csv",
        2: "file:",
        3: "file:dddd.csv",
    }


def test_a_callable_can_skip_an_instance(completed_run):
    client, run_id, _, tis = completed_run
    skipped = _instances(tis, "skip_blank")

    assert {index: ti["state"] for index, ti in skipped.items()} == {
        0: "success",
        1: "success",
        2: "skipped",
        3: "success",
    }
    # The skipped instance adds no value, and the task after it still ran.
    assert _value(client, _DAG_ID, run_id, "count_kept") == 3


def test_a_reduce_reads_every_instance(completed_run):
    client, run_id, *_ = completed_run

    assert _value(client, _DAG_ID, run_id, "summarize") == 408 + 409 + 403 + 411


def test_a_record_a_dict_item_a_zip_and_a_concat(completed_run):
    client, run_id, _, tis = completed_run

    def values(task_id: str) -> list:
        return [_value(client, _DAG_ID, run_id, task_id, index) for index in sorted(_instances(tis, task_id))]

    assert values("describe_row") == ["x:7", "y:9"]
    assert sorted(values("owner_age")) == ["ana=3", "bo=5"]
    assert values("pair_up") == ["[ a.csv , 1]", "[bb.csv, 2]", "[, null]", "[dddd.csv, null]"]
    assert values("chain") == [" a.csv ", "bb.csv", "", "dddd.csv"] * 2


def test_a_failing_callable_fails_and_retries_only_its_instance(failures_run):
    state, tis = failures_run
    states = {index: (ti["state"], ti["try_number"]) for index, ti in _instances(tis, "fails").items()}

    assert state == "failed"
    assert states == {0: ("success", 1), 1: ("failed", 2), 2: ("success", 1)}


def test_a_loop_ending_in_a_mapped_task_reads_each_iteration_as_a_sequence(loop_run):
    client, run_id, state, tis = loop_run

    assert state == "success", {(ti["task_id"], ti["map_index"]): ti["state"] for ti in tis}
    # Two instances in each of three iterations.
    assert _value(client, _LOOP_DAG_ID, run_id, "report") == 6


def test_a_python_dag_maps_stubs_that_run_java_handlers(stub_run):
    client, run_id, state, tis = stub_run

    assert state == "success", {(ti["task_id"], ti["map_index"]): ti["state"] for ti in tis}
    measure = _instances(tis, "measure")
    assert [_value(client, _STUB_DAG_ID, run_id, "measure", index) for index in sorted(measure)] == [1, 2, 3]
    describe = _instances(tis, "describe")
    assert sorted(_value(client, _STUB_DAG_ID, run_id, "describe", index) for index in describe) == [
        "a=1",
        "b=2",
    ]
    assert _value(client, _STUB_DAG_ID, run_id, "total") == 6


def test_a_stub_in_a_loop_body_runs_every_iteration(stub_run):
    _, _, _, tis = stub_run
    body = [ti for ti in tis if ti["task_id"] == "refine.in_loop"]

    assert len(body) == 3
    assert {ti["state"] for ti in body} == {"success"}

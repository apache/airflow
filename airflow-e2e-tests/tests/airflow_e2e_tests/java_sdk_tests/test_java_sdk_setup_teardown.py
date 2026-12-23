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
End-to-end test of setup and teardown tasks in Java Dags.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_setup_teardown.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares ``java_native_setup_teardown_e2e`` with the
interface API and ``java_native_annotation_setup_teardown_e2e`` with annotations. Both hold two pairs
of a setup and a teardown. In ``cluster``, the setup hands its result on and the teardown takes it. In
``scratch``, the work task always fails, so the run fails, and the teardown still runs.

Two more Dags of each surface have a teardown that itself fails after the work succeeds. With
``on_failure_fail_dagrun`` the run fails, and without it the run succeeds. Core's scheduler reads the flags
and the trigger rule the SDK serializes; the Java runtime runs the tasks like any other.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR, and each task starts another.
_JAVA_TASK_TIMEOUT = 600

_DAG_IDS = ["java_native_setup_teardown_e2e", "java_native_annotation_setup_teardown_e2e"]

_DOWNSTREAM: dict[str, set[str]] = {
    "create_cluster": {"run_query", "delete_cluster"},
    "run_query": {"delete_cluster"},
    "delete_cluster": set(),
    "create_scratch": {"broken_query", "delete_scratch"},
    "broken_query": {"delete_scratch"},
    "delete_scratch": set(),
}
_TEARDOWNS = {"delete_cluster", "delete_scratch"}

# The Dags whose teardown fails after the work succeeded, and the state each run must end in.
_TEARDOWN_FAILURE_DAGS = {
    "java_native_teardown_strict_e2e": "failed",
    "java_native_teardown_lenient_e2e": "success",
    "java_native_annotation_teardown_strict_e2e": "failed",
    "java_native_annotation_teardown_lenient_e2e": "success",
}

_by_dag_id = pytest.mark.parametrize("dag_id", _DAG_IDS)


@pytest.fixture(scope="module")
def parsed_dags() -> AirflowClient:
    """A client that has waited for the Dag processor to register both Dags from the JAR."""
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_JAVA_TASK_TIMEOUT)
    return client


@pytest.fixture(scope="module")
def teardown_failure_runs() -> dict[str, dict]:
    """Trigger the Dags whose teardown fails at once, then wait for their runs."""
    client = AirflowClient()
    for dag_id in _TEARDOWN_FAILURE_DAGS:
        client.wait_for_dag(dag_id, timeout=_JAVA_TASK_TIMEOUT)
    run_ids = {
        dag_id: client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
        for dag_id in _TEARDOWN_FAILURE_DAGS
    }
    runs = {}
    for dag_id, run_id in run_ids.items():
        state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT)
        task_instances = client.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"]
        runs[dag_id] = {"state": state, "ti_states": {ti["task_id"]: ti["state"] for ti in task_instances}}
    return runs


@pytest.fixture(scope="module")
def completed_runs(parsed_dags: AirflowClient) -> dict[str, dict]:
    """Trigger both Dags at once, then wait for both runs."""
    run_ids = {
        dag_id: parsed_dags.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})[
            "dag_run_id"
        ]
        for dag_id in _DAG_IDS
    }
    runs = {}
    for dag_id, run_id in run_ids.items():
        state = parsed_dags.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT)
        task_instances = parsed_dags.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"]
        runs[dag_id] = {
            "run_id": run_id,
            "state": state,
            "ti_states": {ti["task_id"]: ti["state"] for ti in task_instances},
        }
    return runs


@_by_dag_id
def test_the_graph_is_the_one_java_declared(parsed_dags: AirflowClient, dag_id: str):
    tasks = parsed_dags.get_tasks(dag_id)["tasks"]

    assert {task["task_id"]: set(task["downstream_task_ids"]) for task in tasks} == _DOWNSTREAM


@_by_dag_id
def test_a_teardown_gets_the_all_done_setup_success_trigger_rule(parsed_dags: AirflowClient, dag_id: str):
    tasks = parsed_dags.get_tasks(dag_id)["tasks"]

    assert {task["task_id"]: task["trigger_rule"] for task in tasks} == {
        task_id: "all_done_setup_success" if task_id in _TEARDOWNS else "all_success"
        for task_id in _DOWNSTREAM
    }


@_by_dag_id
def test_a_teardown_runs_after_the_work_task_fails(completed_runs: dict[str, dict], dag_id: str):
    run = completed_runs[dag_id]

    # broken_query fails, which fails the run. Its teardown still runs, and the cluster pair, whose
    # tasks check the setup's result, runs through.
    assert run["state"] == "failed", f"expected the run to fail; got {run['state']!r}"
    assert run["ti_states"] == {
        "create_cluster": "success",
        "run_query": "success",
        "delete_cluster": "success",
        "create_scratch": "success",
        "broken_query": "failed",
        "delete_scratch": "success",
    }


@_by_dag_id
def test_the_setup_pushes_the_result_its_teardown_reads(
    parsed_dags: AirflowClient, completed_runs: dict[str, dict], dag_id: str
):
    value = parsed_dags.get_xcom_value(
        dag_id=dag_id, task_id="create_cluster", run_id=completed_runs[dag_id]["run_id"], key="return_value"
    ).get("value")

    assert value == "cluster-1"


@pytest.mark.parametrize("dag_id", list(_TEARDOWN_FAILURE_DAGS))
def test_on_failure_fail_dagrun_decides_whether_a_failed_teardown_fails_the_run(
    teardown_failure_runs: dict[str, dict], dag_id: str
):
    run = teardown_failure_runs[dag_id]

    # The work succeeds and only the teardown fails, so the run state is down to on_failure_fail_dagrun.
    assert run["ti_states"] == {
        "create_cluster": "success",
        "run_query": "success",
        "delete_cluster": "failed",
    }
    assert run["state"] == _TEARDOWN_FAILURE_DAGS[dag_id]

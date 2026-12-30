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
End-to-end test of setup and teardown tasks declared in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_setup_teardown_dag.py -xvs

``ts-sdk/example/src/setup-teardown.ts`` declares three Dags. ``typescript_setup_teardown_example`` has a
setup, its work and a teardown at the top level, and a task group with a teardown that fails. In
``typescript_setup_teardown_strict`` the teardown that fails sets ``onFailureFailDagrun``. In
``typescript_setup_teardown_work_fails`` the work fails and the teardown still runs. Core's scheduler reads the
flags and the trigger rule the SDK serializes; the TypeScript runtime runs the tasks like any other.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600

_DAG_ID = "typescript_setup_teardown_example"
_STRICT_DAG_ID = "typescript_setup_teardown_strict"
_WORK_FAILS_DAG_ID = "typescript_setup_teardown_work_fails"


def _run(dag_id: str) -> tuple[AirflowClient, str, str, dict[str, str]]:
    client = AirflowClient()
    client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return client, run_id, state, {ti["task_id"]: ti["state"] for ti in tis}


@pytest.fixture(scope="module")
def completed_run() -> tuple[AirflowClient, str, str, dict[str, str]]:
    return _run(_DAG_ID)


@pytest.fixture(scope="module")
def strict_run() -> tuple[AirflowClient, str, str, dict[str, str]]:
    return _run(_STRICT_DAG_ID)


@pytest.fixture(scope="module")
def work_fails_run() -> tuple[AirflowClient, str, str, dict[str, str]]:
    return _run(_WORK_FAILS_DAG_ID)


def test_the_trigger_rule_and_the_group_edges_are_registered_with_core():
    client = AirflowClient()
    client.wait_for_dag(_DAG_ID, timeout=_TS_TASK_TIMEOUT)
    tasks = {task["task_id"]: task for task in client.get_tasks(_DAG_ID)["tasks"]}

    assert tasks["delete_cluster"]["trigger_rule"] == "all_done_setup_success"
    assert tasks["scratch.drop_scratch"]["trigger_rule"] == "all_done_setup_success"
    assert tasks["run_query"]["trigger_rule"] == "all_success"
    # The teardown of a group is no leaf of it: an edge out of the group leaves from the work.
    assert set(tasks["scratch.use_scratch"]["downstream_task_ids"]) == {"scratch.drop_scratch", "report"}


def test_a_teardown_that_fails_does_not_fail_the_dag_run(completed_run):
    _, _, state, tis = completed_run
    assert tis["scratch.drop_scratch"] == "failed", tis
    assert state == "success", tis


def test_the_setup_work_and_teardown_ran(completed_run):
    client, run_id, _, tis = completed_run
    assert {tis[task_id] for task_id in ("create_cluster", "run_query", "delete_cluster")} == {"success"}, tis

    def result(task_id: str):
        return client.get_xcom_value(dag_id=_DAG_ID, task_id=task_id, run_id=run_id, key="return_value")[
            "value"
        ]

    cluster = result("create_cluster")
    assert cluster == f"cluster-{run_id}"
    assert result("delete_cluster") == {"deleted": cluster}


def test_the_task_after_the_group_does_not_wait_for_its_teardown(completed_run):
    *_, tis = completed_run
    assert tis["scratch.use_scratch"] == "success", tis
    assert tis["report"] == "success", tis


def test_a_teardown_with_on_failure_fail_dagrun_fails_the_dag_run(strict_run):
    _, _, state, tis = strict_run
    assert tis["delete_cluster"] == "failed", tis
    assert state == "failed", tis


def test_the_teardown_runs_after_the_work_failed(work_fails_run):
    _, _, state, tis = work_fails_run
    assert tis["create_cluster"] == "success", tis
    assert tis["run_query"] == "failed", tis
    assert tis["delete_cluster"] == "success", tis
    assert state == "failed", tis

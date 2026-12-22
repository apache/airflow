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
"""E2E tests for setup and teardown tasks of the Go SDK native Dags of ``go-sdk/example/native``.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_setup_teardown.py -xvs

``go_native_setup_teardown`` has a setup, its work and its teardown, and the same three in a task group with a
task after the group. ``go_native_teardown_after_failure`` fails its work task, and its teardown still runs.
``go_native_teardown_fails_strict`` and ``go_native_teardown_fails_lenient`` fail their teardown after the work
succeeded, and differ only in ``OnFailureFailDagrun``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor execs the binary to parse it, so the Dags appear some time after the stack is up.
_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600

_DAG_ID = "go_native_setup_teardown"
_FAILING_DAG_ID = "go_native_teardown_after_failure"
# The run state each Dag whose teardown fails ends in: only OnFailureFailDagrun tells them apart.
_TEARDOWN_FAILURE_DAGS = {
    "go_native_teardown_fails_strict": "failed",
    "go_native_teardown_fails_lenient": "success",
}
_TEARDOWN_TRIGGER_RULE = "all_done_setup_success"


@dataclass
class _CompletedRun:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    ti_states: dict[str, str]

    def xcom(self, task_id: str):
        return self.client.get_xcom_value(
            dag_id=self.dag_id, task_id=task_id, run_id=self.run_id, key="return_value"
        ).get("value")


def _run(client: AirflowClient, dag_id: str) -> _CompletedRun:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    resp = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})
    run_id = resp["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_GO_TASK_TIMEOUT)
    ti_resp = client.get_task_instances(dag_id=dag_id, run_id=run_id)
    return _CompletedRun(
        client=client,
        dag_id=dag_id,
        run_id=run_id,
        state=state,
        ti_states={ti["task_id"]: ti.get("state") for ti in ti_resp.get("task_instances", [])},
    )


@pytest.fixture(scope="module")
def completed_run() -> _CompletedRun:
    return _run(AirflowClient(), _DAG_ID)


@pytest.fixture(scope="module")
def failed_run() -> _CompletedRun:
    return _run(AirflowClient(), _FAILING_DAG_ID)


def test_the_run_succeeded_and_every_task_ran(completed_run: _CompletedRun):
    assert completed_run.state == "success", completed_run.ti_states
    assert completed_run.ti_states == {
        "createCluster": "success",
        "runQuery": "success",
        "deleteCluster": "success",
        "job.createCluster": "success",
        "job.jobQuery": "success",
        "job.deleteCluster": "success",
        "report": "success",
    }


def test_the_setup_result_reaches_the_work_and_the_teardown(completed_run: _CompletedRun):
    assert completed_run.xcom("createCluster") == "cluster-1"
    assert completed_run.xcom("runQuery") == "queried cluster-1"
    assert completed_run.xcom("deleteCluster") == "deleted cluster-1"
    assert completed_run.xcom("job.deleteCluster") == "deleted cluster-1"


def test_a_teardown_gets_the_teardown_trigger_rule(completed_run: _CompletedRun):
    tasks = {task["task_id"]: task for task in completed_run.client.get_tasks(_DAG_ID).get("tasks", [])}
    assert tasks["deleteCluster"]["trigger_rule"] == _TEARDOWN_TRIGGER_RULE
    assert tasks["job.deleteCluster"]["trigger_rule"] == _TEARDOWN_TRIGGER_RULE
    assert tasks["createCluster"]["trigger_rule"] == "all_success"
    assert tasks["runQuery"]["trigger_rule"] == "all_success"


def test_an_edge_out_of_a_group_leaves_from_the_last_task_that_is_not_a_teardown(
    completed_run: _CompletedRun,
):
    tasks = {task["task_id"]: task for task in completed_run.client.get_tasks(_DAG_ID).get("tasks", [])}
    assert set(tasks["job.jobQuery"]["downstream_task_ids"]) == {"job.deleteCluster", "report"}
    assert tasks["job.deleteCluster"]["downstream_task_ids"] == []


def test_the_teardown_runs_after_the_work_failed(failed_run: _CompletedRun):
    states = failed_run.ti_states
    assert states["createCluster"] == "success", states
    assert states["failQuery"] == "failed", states
    assert states["deleteCluster"] == "success", states
    assert failed_run.xcom("deleteCluster") == "deleted cluster-1"


def test_the_run_fails_when_the_work_fails(failed_run: _CompletedRun):
    assert failed_run.state == "failed", failed_run.ti_states


@pytest.mark.parametrize("dag_id", list(_TEARDOWN_FAILURE_DAGS))
def test_on_failure_fail_dagrun_decides_whether_a_failed_teardown_fails_the_run(dag_id: str):
    run = _run(AirflowClient(), dag_id)

    # The work succeeds and only the teardown fails, so the run state is down to OnFailureFailDagrun.
    assert run.ti_states == {
        "createCluster": "success",
        "runQuery": "success",
        "failDelete": "failed",
    }
    assert run.state == _TEARDOWN_FAILURE_DAGS[dag_id], run.ti_states

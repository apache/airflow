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
"""E2E tests for Dag result tasks of the Go SDK.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_dag_result.py -xvs

``go_native_dag_result`` in ``go-sdk/example/native`` sets ``ReturnsDagResult`` on ``totalRows`` and
``labelRows``, and not on ``extractRows`` or ``auditRows``. ``dag_result_stub_dag`` in
``go-sdk/dags/go_examples.py`` is a Python Dag whose ``@result`` stub task runs a Go TaskHandler.

Each run is read through ``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor execs the binary to parse it, so the Dags appear some time after the stack is up.
_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600

_DAG_ID = "go_native_dag_result"
_STUB_DAG_ID = "dag_result_stub_dag"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    ti_states: dict[str, str]

    def result(self) -> dict:
        """The ``results`` of the ``wait`` endpoint: each result task's id mapped to its value."""
        answer = self.client.get_dag_run_result(self.dag_id, self.run_id)
        assert answer["state"] == "success", answer
        return answer.get("results", {})


def _run(client: AirflowClient, dag_id: str) -> _Run:
    client.wait_for_dag(dag_id, timeout=_PARSE_TIMEOUT)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_GO_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return _Run(
        client=client,
        dag_id=dag_id,
        run_id=run_id,
        state=state,
        ti_states={ti["task_id"]: ti["state"] for ti in tis},
    )


@pytest.fixture(scope="module")
def run() -> _Run:
    return _run(AirflowClient(), _DAG_ID)


@pytest.fixture(scope="module")
def stub_run() -> _Run:
    return _run(AirflowClient(), _STUB_DAG_ID)


def test_the_dag_run_succeeded(run: _Run):
    assert run.state == "success", run.ti_states
    assert run.ti_states == {
        "extractRows": "success",
        "totalRows": "success",
        "labelRows": "success",
        "auditRows": "success",
    }


def test_wait_returns_every_result_task_and_only_those(run: _Run):
    # totalRows sums [3, 5, 8] and labelRows counts them; extractRows and auditRows are not results.
    assert run.result() == {"totalRows": 16, "labelRows": {"count": 3}}


def test_an_extra_xcom_of_a_result_task_is_not_the_result(run: _Run):
    debug_sum = run.client.get_xcom_value(
        dag_id=_DAG_ID, task_id="totalRows", run_id=run.run_id, key="debug_sum"
    )["value"]

    assert debug_sum == 3
    assert run.result()["totalRows"] == 16


def test_the_stub_task_result_comes_from_the_python_marker(stub_run: _Run):
    assert stub_run.state == "success", stub_run.ti_states
    assert stub_run.result() == {"summarize": {"ok": True}}

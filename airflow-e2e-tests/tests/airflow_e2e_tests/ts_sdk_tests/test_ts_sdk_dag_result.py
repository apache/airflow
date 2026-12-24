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
End-to-end tests of Dag result tasks in the TypeScript SDK.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_dag_result.py -xvs

``ts-sdk/example/src/dag-result.ts`` declares ``typescript_dag_result_example``, whose tasks ``total`` and
``labels`` set ``returnsDagResult``. ``typescript_dag_result_stub_example`` is a Python Dag whose ``@result``
stub task runs a TypeScript TaskHandler.

Each run is read through ``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600

_DAG_ID = "typescript_dag_result_example"
_STUB_DAG_ID = "typescript_dag_result_stub_example"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    tis: list[dict]

    @property
    def ti_states(self) -> dict[str, str]:
        return {ti["task_id"]: ti["state"] for ti in self.tis}

    def result(self) -> dict:
        """The ``results`` of the ``wait`` endpoint: each result task's id mapped to its value."""
        answer = self.client.get_dag_run_result(self.dag_id, self.run_id)
        assert answer["state"] == "success", answer
        return answer.get("results", {})


def _trigger_and_wait(client: AirflowClient, dag_id: str) -> _Run:
    client.wait_for_dag(dag_id, timeout=_TS_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_TS_TASK_TIMEOUT)
    tis = client.get_task_instances(dag_id=dag_id, run_id=run_id).get("task_instances", [])
    return _Run(client=client, dag_id=dag_id, run_id=run_id, state=state, tis=tis)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _DAG_ID)


@pytest.fixture(scope="module")
def stub_run(client: AirflowClient) -> _Run:
    return _trigger_and_wait(client, _STUB_DAG_ID)


def test_the_dag_run_succeeded(run):
    assert run.state == "success", run.ti_states
    assert set(run.ti_states.values()) == {"success"}


def test_wait_returns_only_the_result_tasks(run):
    # `total` sums [3, 5, 8]; `labels` counts the three rows. `extract` and `audit` are not results.
    assert run.result() == {"total": 16, "labels": {"count": 3}}


def test_an_extra_xcom_of_a_result_task_is_not_the_result(run):
    debug_sum = run.client.get_xcom_value(
        dag_id=_DAG_ID, task_id="total", run_id=run.run_id, key="debug_sum"
    )["value"]

    assert debug_sum == 3
    assert run.result()["total"] == 16


def test_the_stub_task_result_comes_from_the_python_marker(stub_run):
    assert stub_run.state == "success", stub_run.ti_states
    assert stub_run.result() == {"summarize": {"ok": True}}

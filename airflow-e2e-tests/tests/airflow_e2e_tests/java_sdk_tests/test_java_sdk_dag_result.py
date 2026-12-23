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
End-to-end test of Dag result tasks in Java Dags.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_dag_result.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares ``java_native_dag_result_e2e`` with the interface API,
whose ``total`` and ``labels`` call ``result()``, and ``java_native_annotation_dag_result_e2e`` with annotations,
whose ``total`` carries ``@Airflow.Result``. ``java_dag_result_stub`` is a Python Dag whose ``@result`` stub task
runs a task of the ``java-test-bundle``.

Each run is read through ``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR, and each task starts another.
_JAVA_TASK_TIMEOUT = 600

_DAG_ID = "java_native_dag_result_e2e"
_ANNOTATION_DAG_ID = "java_native_annotation_dag_result_e2e"
_STUB_DAG_ID = "java_dag_result_stub"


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
    client.wait_for_dag(dag_id, timeout=_JAVA_TASK_TIMEOUT)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    state = client.wait_for_dag_run(dag_id=dag_id, run_id=run_id, timeout=_JAVA_TASK_TIMEOUT)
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


def test_the_dag_run_succeeded(run: _Run):
    assert run.state == "success", run.ti_states
    assert run.ti_states == {
        "extract": "success",
        "total": "success",
        "labels": "success",
        "audit": "success",
    }


def test_wait_returns_every_result_task_and_only_those(run: _Run):
    # total sums [3, 5, 8] and labels counts them; extract and audit are not results.
    assert run.result() == {"total": 16, "labels": {"count": 3}}


def test_an_extra_xcom_of_a_result_task_is_not_the_result(run: _Run):
    debug_sum = run.client.get_xcom_value(
        dag_id=_DAG_ID, task_id="total", run_id=run.run_id, key="debug_sum"
    )["value"]

    assert debug_sum == 3
    assert run.result()["total"] == 16


def test_an_annotated_result_task_is_the_result():
    run = _run(AirflowClient(), _ANNOTATION_DAG_ID)

    assert run.state == "success", run.ti_states
    assert run.result() == {"total": 16}


def test_the_stub_task_result_comes_from_the_python_marker():
    run = _run(AirflowClient(), _STUB_DAG_ID)

    assert run.state == "success", run.ti_states
    assert run.result() == {"summarize": {"ok": True}}

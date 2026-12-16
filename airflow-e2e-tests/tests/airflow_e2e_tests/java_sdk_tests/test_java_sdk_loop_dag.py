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
End-to-end test of task loops declared in Java.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_loop_dag.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares the Dags. ``java_native_loop_e2e``, declared with
annotations, has ``refine``, which runs Newton's method for the square root of two until its ``@Airflow.Until``
gate says the error is small enough, and ``poll``, which only counts, three times. ``java_native_loop_capped_e2e``,
declared with the interface API, has a gate that never says stop, so it fails at the loop's bound. Core creates
every iteration; the Java runtime runs the bodies and the gates.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR, and each task starts another.
_JAVA_TASK_TIMEOUT = 600

_DAG_ID = "java_native_loop_e2e"
_CAPPED_DAG_ID = "java_native_loop_capped_e2e"

# Newton's method from 1.0 reaches an error below 1e-6 at its fourth estimate.
_REFINE_ITERATIONS = 4
_POLL_ITERATIONS = 3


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
def capped_run() -> tuple[str, list[dict]]:
    _, state, tis = _run(AirflowClient(), _CAPPED_DAG_ID)
    return state, tis


def _iterations(tis: list[dict], task_id: str) -> list[int]:
    return sorted(ti["loop_iteration"]["iteration"] for ti in tis if ti["task_id"] == task_id)


def test_the_loops_are_registered_with_their_gates(completed_run):
    client, *_ = completed_run
    downstream = {
        task["task_id"]: set(task["downstream_task_ids"]) for task in client.get_tasks(_DAG_ID)["tasks"]
    }

    # The gate is the loop's only way out: report reads refine.evaluate, but waits for the gate.
    assert downstream["refine.evaluate"] == {"refine.accurate_enough"}
    assert downstream["refine.accurate_enough"] == {"report", "poll.check_once"}
    assert downstream["poll.check_once"] == {"poll.__loop_gate"}


def test_dag_run_succeeded(completed_run):
    _, _, state, tis = completed_run
    assert state == "success", {ti["task_id"]: ti["state"] for ti in tis}
    assert {ti["state"] for ti in tis} == {"success"}


def test_the_gate_stopped_the_loop_when_its_until_method_said_so(completed_run):
    *_, tis = completed_run
    expected = list(range(1, _REFINE_ITERATIONS + 1))
    for task_id in ("refine.improve", "refine.evaluate", "refine.accurate_enough"):
        assert _iterations(tis, task_id) == expected, task_id


def test_a_fixed_count_loop_runs_its_bound(completed_run):
    *_, tis = completed_run
    expected = list(range(1, _POLL_ITERATIONS + 1))
    assert _iterations(tis, "poll.check_once") == expected
    assert _iterations(tis, "poll.__loop_gate") == expected


def test_a_task_outside_the_loop_reads_every_iteration(completed_run):
    client, run_id, *_ = completed_run
    report = client.get_xcom_value(dag_id=_DAG_ID, task_id="report", run_id=run_id, key="return_value")[
        "value"
    ]

    # Each iteration started from the previous one's estimate, which Loop<Metrics> handed the body.
    assert report["iterations"] == _REFINE_ITERATIONS
    assert report["estimate"] == pytest.approx(2**0.5)


def test_a_loop_that_never_says_stop_fails_at_its_bound(capped_run):
    state, tis = capped_run
    states = {
        (ti["task_id"], (ti.get("loop_iteration") or {}).get("iteration")): (ti["state"], ti["try_number"])
        for ti in tis
    }
    assert state == "failed"
    assert states == {
        ("poll.check", 1): ("success", 1),
        ("poll.reached_ten", 1): ("success", 1),
        ("poll.check", 2): ("success", 1),
        # The gate has a retry, but the last iteration's gate fails without one: its check would not say
        # stop on a retry either.
        ("poll.reached_ten", 2): ("failed", 1),
        ("after", None): ("upstream_failed", 0),
    }

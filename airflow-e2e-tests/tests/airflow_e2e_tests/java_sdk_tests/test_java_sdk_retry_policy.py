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
End-to-end tests of retry policies in Java Dags.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_retry_policy.py -xvs

The ``airflow-e2e-tests/java-native-bundle`` JAR declares ``java_native_retry_policy_e2e`` with the interface API
and ``java_native_annotation_retry_policy_e2e`` with annotations. Both Dags have a rule policy that fails an
``AuthException``. Each task meets it in a different way: it inherits it, replaces it, opts out of it, or throws
``AirflowFailException``. The tests read each try through the REST API: its state, and the reason the policy gave
for how it ended.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR, and each task starts another.
_JAVA_TASK_TIMEOUT = 600
_POLL_INTERVAL = 1

_DAG_ID = "java_native_retry_policy_e2e"
_ANNOTATION_DAG_ID = "java_native_annotation_retry_policy_e2e"


@dataclass
class _Run:
    client: AirflowClient
    dag_id: str
    run_id: str
    state: str
    states: dict[str, str]

    def tries(self, task_id: str) -> list[dict]:
        return self.client.get_task_instance_tries(self.dag_id, self.run_id, task_id)

    def reasons(self, task_id: str) -> list[str | None]:
        return [attempt["state_reason"] for attempt in self.tries(task_id)]


def _follow(client: AirflowClient, dag_id: str) -> _Run:
    client.wait_for_dag(dag_id, timeout=_JAVA_TASK_TIMEOUT)
    client.un_pause_dag(dag_id)
    run_id = client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    deadline = time.monotonic() + _JAVA_TASK_TIMEOUT
    while True:
        # The state first, so the task instances read next are the final ones when the run has ended.
        state = client.get_dag_run(dag_id=dag_id, run_id=run_id)["state"]
        tis = client.get_task_instances(dag_id=dag_id, run_id=run_id)["task_instances"]
        if state in {"success", "failed"}:
            return _Run(client, dag_id, run_id, state, {ti["task_id"]: ti["state"] for ti in tis})
        if time.monotonic() > deadline:
            raise TimeoutError(f"Run {run_id} of {dag_id} did not end within {_JAVA_TASK_TIMEOUT} seconds.")
        time.sleep(_POLL_INTERVAL)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    return AirflowClient()


@pytest.fixture(scope="module")
def run(client: AirflowClient) -> _Run:
    return _follow(client, _DAG_ID)


@pytest.fixture(scope="module")
def annotation_run(client: AirflowClient) -> _Run:
    return _follow(client, _ANNOTATION_DAG_ID)


@pytest.mark.parametrize("which", ["run", "annotation_run"])
def test_the_dag_policy_fails_a_task_on_its_first_try(which: str, request: pytest.FixtureRequest):
    run: _Run = request.getfixturevalue(which)
    assert run.states["login"] == "failed"
    assert run.reasons("login") == ["bad credentials"]


@pytest.mark.parametrize("which", ["run", "annotation_run"])
def test_a_task_policy_retries_and_the_next_try_succeeds(which: str, request: pytest.FixtureRequest):
    run: _Run = request.getfixturevalue(which)
    assert run.states["fetch_quotes"] == "success"
    assert run.reasons("fetch_quotes") == ["rate limited", None]
    # The task's retry_delay is an hour, so the second try starting soon after the first proves the policy's
    # zero delay reached Airflow.
    first, second = run.tries("fetch_quotes")
    gap = datetime.fromisoformat(second["start_date"]) - datetime.fromisoformat(first["end_date"])
    assert gap.total_seconds() < 300


def test_a_reschedule_runs_again_until_its_bound_then_fails_naming_the_bound(run: _Run):
    assert run.states["wait_for_cluster"] == "failed"
    # Airflow names the bound only once the try was rescheduled twice.
    assert run.reasons("wait_for_cluster") == ["Reschedule limit reached (max_reschedules=2): still busy"]


def test_a_task_that_opts_out_uses_its_retries_without_a_reason(run: _Run):
    assert run.states["login_without_policy"] == "failed"
    assert run.reasons("login_without_policy") == [None, None]


def test_airflow_fail_exception_fails_without_asking_the_policy_or_using_retries(run: _Run):
    assert run.states["check_region"] == "failed"
    assert run.reasons("check_region") == [None]


@pytest.mark.parametrize("which", ["run", "annotation_run"])
def test_the_run_fails_because_its_tasks_did(which: str, request: pytest.FixtureRequest):
    assert request.getfixturevalue(which).state == "failed"

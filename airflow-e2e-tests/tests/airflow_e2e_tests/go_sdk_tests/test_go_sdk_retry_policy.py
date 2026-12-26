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
E2E tests for retry policies of the Go SDK native Dag ``go_native_retry_policy``.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_retry_policy.py -xvs

``go-sdk/example/native/retry_policy.go`` gives the Dag a rule policy that fails an ``*authError``. Each task
meets it in a different way: it inherits it, replaces it, opts out of it, or returns ``FailTask``. The tests read
each try through the REST API: its state, and the reason the policy gave for how it ended.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor execs the binary to parse it, so the Dag appears some time after the stack is up.
_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600
_POLL_INTERVAL = 1

_DAG_ID = "go_native_retry_policy"


@dataclass
class _Run:
    client: AirflowClient
    run_id: str
    state: str
    states: dict[str, str]

    def tries(self, task_id: str) -> list[dict]:
        return self.client.get_task_instance_tries(_DAG_ID, self.run_id, task_id)

    def reasons(self, task_id: str) -> list[str | None]:
        return [attempt["state_reason"] for attempt in self.tries(task_id)]


@pytest.fixture(scope="module")
def run() -> _Run:
    client = AirflowClient()
    client.wait_for_dag(_DAG_ID, timeout=_PARSE_TIMEOUT)
    client.un_pause_dag(_DAG_ID)
    run_id = client.trigger_dag(_DAG_ID, json={"logical_date": datetime.now(UTC).isoformat()})["dag_run_id"]
    deadline = time.monotonic() + _GO_TASK_TIMEOUT
    while True:
        # The state first, so the task instances read next are the final ones when the run has ended.
        state = client.get_dag_run(dag_id=_DAG_ID, run_id=run_id)["state"]
        tis = client.get_task_instances(dag_id=_DAG_ID, run_id=run_id)["task_instances"]
        if state in {"success", "failed"}:
            return _Run(client, run_id, state, {ti["task_id"]: ti["state"] for ti in tis})
        if time.monotonic() > deadline:
            raise TimeoutError(f"Run {run_id} of {_DAG_ID} did not end within {_GO_TASK_TIMEOUT} seconds.")
        time.sleep(_POLL_INTERVAL)


def test_the_dag_policy_fails_a_task_on_its_first_try(run: _Run):
    assert run.states["login"] == "failed"
    assert run.reasons("login") == ["bad credentials"]


def test_a_task_policy_retries_at_once_and_the_next_try_succeeds(run: _Run):
    assert run.states["fetchQuotes"] == "success"
    first, second = run.tries("fetchQuotes")
    assert [first["state_reason"], second["state_reason"]] == ["rate limited", None]
    # The task's RetryDelay is an hour, so the second try starting at all shows the policy's 0 delay won.
    gap = datetime.fromisoformat(second["start_date"]) - datetime.fromisoformat(first["end_date"])
    assert gap.total_seconds() < 300


def test_a_reschedule_runs_again_until_its_bound_then_fails_naming_the_bound(run: _Run):
    # Core counts the reschedules of the try, so the bound in the reason shows both reschedules ran.
    assert run.states["waitForCluster"] == "failed"
    assert run.reasons("waitForCluster") == ["Reschedule limit reached (max_reschedules=2): still busy"]


def test_a_task_that_opts_out_uses_its_retries_without_a_reason(run: _Run):
    assert run.states["loginWithoutPolicy"] == "failed"
    assert run.reasons("loginWithoutPolicy") == [None, None]


def test_fail_task_fails_without_asking_the_policy_or_using_retries(run: _Run):
    assert run.states["checkRegion"] == "failed"
    assert run.reasons("checkRegion") == [None]


def test_the_run_fails_because_its_tasks_did(run: _Run):
    assert run.state == "failed"

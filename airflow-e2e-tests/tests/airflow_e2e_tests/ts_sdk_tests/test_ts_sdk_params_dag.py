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
End-to-end test of Dag params declared in TypeScript.

Run with::

    E2E_TEST_MODE=ts_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/ts_sdk_tests/test_ts_sdk_params_dag.py -xvs

``ts-sdk/example/src/params.ts`` declares three params: ``region`` and ``days`` have defaults and a schema,
and ``owner`` has no default, so the SDK serializes it as ``arg_not_set``. Core builds the Dag from that
serialization and checks the ``conf`` of each run against it, as it does for a Dag declared in Python.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

_TS_TASK_TIMEOUT = 600

_DAG_ID = "typescript_params_example"


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    client = AirflowClient()
    client.wait_for_dag(_DAG_ID, timeout=_TS_TASK_TIMEOUT)
    client.un_pause_dag(_DAG_ID)
    return client


def _trigger(client: AirflowClient, conf: dict) -> dict:
    return client.trigger_dag(_DAG_ID, json={"logical_date": datetime.now(UTC).isoformat(), "conf": conf})


def _rejection(client: AirflowClient, conf: dict) -> str:
    """Trigger a run that the server has to refuse, and return why."""
    with pytest.raises(requests.HTTPError) as error:
        _trigger(client, conf)
    assert error.value.response.status_code == 400
    return error.value.response.text


def test_the_params_are_registered_with_their_defaults_and_schemas(client):
    params = client.get_dag_details(_DAG_ID)["params"]

    assert set(params) == {"region", "days", "owner"}
    assert params["region"]["value"] == "us"
    assert params["region"]["schema"] == {"type": "string", "enum": ["us", "eu"]}
    assert params["days"]["value"] == 7
    assert params["days"]["description"] == "Days to report"
    # No default, so there is no value to show.
    assert params["owner"]["value"] is None
    assert params["owner"]["schema"] == {"type": "string", "minLength": 1}


def test_a_run_with_valid_conf_is_accepted_and_succeeds(client):
    conf = {"owner": "alice", "region": "eu", "days": 3}

    run = _trigger(client, conf)

    assert run["conf"] == conf
    state = client.wait_for_dag_run(dag_id=_DAG_ID, run_id=run["dag_run_id"], timeout=_TS_TASK_TIMEOUT)
    assert state == "success"


def test_a_run_may_leave_out_a_param_that_has_a_default(client):
    run = _trigger(client, {"owner": "alice"})

    assert run["conf"] == {"owner": "alice"}


def test_a_run_without_the_param_that_has_no_default_is_rejected(client):
    assert "owner" in _rejection(client, {"region": "eu"})


def test_a_run_with_a_value_outside_the_enum_is_rejected(client):
    assert "region" in _rejection(client, {"owner": "alice", "region": "asia"})


def test_a_run_with_a_value_below_the_minimum_is_rejected(client):
    assert "days" in _rejection(client, {"owner": "alice", "days": 0})


def test_a_run_with_a_value_of_the_wrong_type_is_rejected(client):
    assert "days" in _rejection(client, {"owner": "alice", "days": "seven"})

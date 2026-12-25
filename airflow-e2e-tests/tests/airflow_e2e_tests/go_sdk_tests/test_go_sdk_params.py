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
"""E2E tests for the params of the Go SDK native Dag ``go_native_params``.

Run with::

    E2E_TEST_MODE=go_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/go_sdk_tests/test_go_sdk_params.py -xvs

The Dag is declared in ``go-sdk/example/native/params.go`` and parsed by the Dag processor like the other
native Dags. The server validates the ``conf`` of a run against the params that the binary serialized, so
a run that breaks one is rejected before it is created. Reading the params from a task is not tested here.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor execs the binary to parse it, so the Dag appears some time after the stack is up.
_PARSE_TIMEOUT = 600
_GO_TASK_TIMEOUT = 600

_DAG_ID = "go_native_params"


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    """A client that has waited for the Dag processor to parse and register the Dag."""
    client = AirflowClient()
    client.wait_for_dag(_DAG_ID, timeout=_PARSE_TIMEOUT)
    return client


def _trigger(client: AirflowClient, conf: dict) -> dict:
    return client.trigger_dag(_DAG_ID, json={"logical_date": datetime.now(UTC).isoformat(), "conf": conf})


def _rejection(client: AirflowClient, conf: dict) -> str:
    """Trigger a run with *conf*, expect the server to reject it, and return its reason."""
    with pytest.raises(requests.HTTPError) as rejected:
        _trigger(client, conf)
    response = rejected.value.response
    assert response.status_code == 400, response.text
    return response.json()["detail"]


def test_the_dag_params_reach_the_server(client: AirflowClient):
    """The trigger form is built from the details of the Dag, so the declared params must be there."""
    params = client.get_dag_details(_DAG_ID)["params"]

    assert list(params) == ["region", "days", "owner"]
    assert params["region"]["value"] == "us"
    assert params["region"]["schema"] == {"type": "string", "enum": ["us", "eu"]}
    assert params["days"]["value"] == 7
    assert params["days"]["description"] == "Days to report"
    assert params["days"]["schema"] == {"type": "integer", "minimum": 1}
    # A required param has no default.
    assert params["owner"]["value"] is None
    assert params["owner"]["schema"] == {"type": "string"}


def test_a_run_with_valid_conf_is_accepted(client: AirflowClient):
    conf = {"region": "eu", "days": 3, "owner": "data-team"}

    run = _trigger(client, conf)

    assert run["conf"] == conf
    state = client.wait_for_dag_run(dag_id=_DAG_ID, run_id=run["dag_run_id"], timeout=_GO_TASK_TIMEOUT)
    assert state == "success"


def test_a_run_that_supplies_only_the_required_param_is_accepted(client: AirflowClient):
    """The other params take their defaults."""
    run = _trigger(client, {"owner": "data-team"})

    assert run["conf"] == {"owner": "data-team"}


def test_a_run_without_the_required_param_is_rejected(client: AirflowClient):
    assert "owner" in _rejection(client, {"region": "us"})


def test_a_run_with_no_conf_is_rejected(client: AirflowClient):
    assert "owner" in _rejection(client, {})


@pytest.mark.parametrize(
    ("conf", "param"),
    [
        pytest.param({"owner": "data-team", "days": "many"}, "days", id="wrong-type"),
        pytest.param({"owner": "data-team", "days": 0}, "days", id="below-minimum"),
        pytest.param({"owner": "data-team", "region": "ap"}, "region", id="not-in-enum"),
        pytest.param({"owner": 7}, "owner", id="required-param-of-the-wrong-type"),
    ],
)
def test_a_run_with_conf_that_breaks_a_param_schema_is_rejected(
    client: AirflowClient, conf: dict, param: str
):
    assert param in _rejection(client, conf)

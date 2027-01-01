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
End-to-end test of the params of Dags declared in Java.

Run with::

    E2E_TEST_MODE=java_sdk uv run --project airflow-e2e-tests pytest \\
        tests/airflow_e2e_tests/java_sdk_tests/test_java_sdk_params.py -xvs

The ``java-native-bundle`` JAR declares two Dags with the same params, ``java_native_params_annotation_e2e``
with ``@Airflow.Params`` and ``java_native_params_interface_e2e`` with ``DagDef.param``: ``region`` and ``days``
have defaults and schemas, and ``owner`` is required. The server builds the trigger form from the serialized
params and checks the ``conf`` of a triggered run against them, so a Java Dag needs no validation code of its own.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
import requests

from airflow_e2e_tests.e2e_test_utils.clients import AirflowClient

# The Dag processor starts a JVM to parse the JAR.
_JAVA_TASK_TIMEOUT = 600

_DAG_IDS = ["java_native_params_annotation_e2e", "java_native_params_interface_e2e"]

_by_dag_id = pytest.mark.parametrize("dag_id", _DAG_IDS)


@pytest.fixture(scope="module")
def client() -> AirflowClient:
    """A client that has waited for the Dag processor to register both Dags from the JAR."""
    client = AirflowClient()
    for dag_id in _DAG_IDS:
        client.wait_for_dag(dag_id, timeout=_JAVA_TASK_TIMEOUT)
    return client


def _trigger(client: AirflowClient, dag_id: str, conf: dict) -> dict:
    return client.trigger_dag(dag_id, json={"logical_date": datetime.now(UTC).isoformat(), "conf": conf})


@_by_dag_id
def test_the_dag_details_carry_the_declared_params(client: AirflowClient, dag_id: str):
    params = client.get_dag_details(dag_id)["params"]

    # The trigger form lists the params in the order the Dag declared them.
    assert list(params) == ["region", "days", "owner"]
    assert params["region"]["value"] == "us"
    assert params["region"]["schema"] == {"enum": ["us", "eu"]}
    assert params["days"]["value"] == 7
    assert params["days"]["description"] == "Days to report"
    assert params["days"]["schema"] == {"type": "integer", "minimum": 1}
    # A param with no default has no value to show; the run has to set it.
    assert params["owner"]["value"] is None
    assert params["owner"]["schema"] == {"type": "string"}


@_by_dag_id
def test_the_task_carries_its_own_params(client: AirflowClient, dag_id: str):
    (task,) = [task for task in client.get_tasks(dag_id)["tasks"] if task["task_id"] == "report"]

    # A task has the Dag's params, with its own on top.
    assert list(task["params"]) == ["region", "days", "owner", "dry_run"]
    assert task["params"]["region"]["source"] == "dag"
    assert task["params"]["dry_run"]["value"] is False
    assert task["params"]["dry_run"]["source"] == "task"


@_by_dag_id
@pytest.mark.parametrize(
    "conf",
    [
        pytest.param({"owner": "alice"}, id="only-the-required-param"),
        pytest.param({"owner": "alice", "region": "eu", "days": 3}, id="every-param"),
        pytest.param({"owner": "alice", "unknown": "key"}, id="a-key-no-param-declares"),
    ],
)
def test_the_server_accepts_a_valid_conf(client: AirflowClient, dag_id: str, conf: dict):
    run = _trigger(client, dag_id, conf)

    assert run["dag_run_id"]
    assert run["conf"] == conf


@_by_dag_id
@pytest.mark.parametrize(
    ("conf", "param"),
    [
        pytest.param({}, "owner", id="the-required-param-is-missing"),
        pytest.param({"region": "eu"}, "owner", id="the-required-param-is-missing-among-others"),
        pytest.param({"owner": "alice", "region": "asia"}, "region", id="a-value-outside-the-enum"),
        pytest.param({"owner": "alice", "days": 0}, "days", id="a-value-below-the-minimum"),
        pytest.param({"owner": "alice", "days": "seven"}, "days", id="a-value-of-the-wrong-type"),
        pytest.param({"owner": 7}, "owner", id="a-required-param-of-the-wrong-type"),
    ],
)
def test_the_server_rejects_an_invalid_conf(client: AirflowClient, dag_id: str, conf: dict, param: str):
    with pytest.raises(requests.HTTPError) as rejected:
        _trigger(client, dag_id, conf)

    assert rejected.value.response.status_code == 400
    assert f"Invalid input for param {param}" in rejected.value.response.text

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
from __future__ import annotations

import re

import httpx2
import pytest

from airflow.sdk.api._in_memory import InMemoryExecutionAPI
from airflow.sdk.api.client import ServerResponseError
from airflow.sdk.api.datamodels._generated import DagRun, TIRunContext

from tests_common.test_utils.config import conf_vars

COUNTS_OTHERS = "counts task instances other than those of its own mapped task in this Dag run"
PREVIOUS_ITERATION = "reads the result of the previous iteration of a task loop"
XCOM_ROUTE = "/xcoms/{dag_id}/{run_id}/{task_id}/{key:path}"


def build_api(own_task: str = "mapped", **kwargs) -> InMemoryExecutionAPI:
    return InMemoryExecutionAPI(
        TIRunContext(dag_run=DagRun.model_construct(dag_id="d", run_id="r"), max_tries=0),
        task_coordinates=(own_task, 0),
        task_instances={"mapped": range(3), "other": range(3), "single": [-1], "unknown": None},
        **kwargs,
    )


def send(api: InMemoryExecutionAPI, method: str, path: str, **kwargs) -> httpx2.Response:
    return api(httpx2.Request(method, f"http://in-memory.invalid{path}", **kwargs))


@pytest.mark.parametrize(
    ("method", "path", "body", "message"),
    [
        pytest.param(
            "GET", "/nope", None, "the request GET /nope, a route it does not declare", id="undeclared-route"
        ),
        pytest.param(
            "GET",
            "/dags/d",
            None,
            "a task that reads the details of a Dag (request: GET /dags/{dag_id})",
            id="refused-route",
        ),
        pytest.param(
            "GET",
            "/variables/k?team=a",
            None,
            "the request GET /variables/{variable_key:path} with the query parameter team",
            id="undeclared-query-parameter",
        ),
        pytest.param(
            "PUT",
            "/variables/k",
            {"value": "v"},
            "the request PUT /variables/{variable_key:path} with a body that its type rejects",
            id="body",
        ),
        *(
            pytest.param(
                method,
                f"/xcoms/d/r/mapped/k{path}?{name}=1",
                None,
                f"a task that {action} (request: {method} {XCOM_ROUTE}{route})",
                id=f"{method}{path}-{name}",
            )
            for method, path, route, name, action in [
                ("GET", "", "", "previous_iteration", PREVIOUS_ITERATION),
                ("GET", "", "", "offset", "reads a value of a mapped task by its position"),
                ("GET", "", "", "region_id", "reads an XCom of a given iteration of a task loop"),
                ("GET", "", "", "region_index", "reads an XCom of a given iteration of a task loop"),
                ("GET", "/slice", "/slice", "previous_iteration", PREVIOUS_ITERATION),
                ("GET", "/item/0", "/item/{offset}", "previous_iteration", PREVIOUS_ITERATION),
                ("HEAD", "", "", "previous_iteration", PREVIOUS_ITERATION),
                ("HEAD", "", "", "map_index", "counts the XComs of one map index"),
            ]
        ),
        *(
            pytest.param(
                method,
                f"/xcoms/{run}/mapped/k{path}",
                None,
                f"a task that {action} an XCom of another Dag run (request: {method} {XCOM_ROUTE}{route})",
                id=f"{method}{path}-{run}",
            )
            for method, path, route, action in [
                ("GET", "", "", "reads"),
                ("GET", "/slice", "/slice", "reads"),
                ("GET", "/item/0", "/item/{offset}", "reads"),
                ("HEAD", "", "", "reads"),
                ("POST", "", "", "writes or deletes"),
                ("DELETE", "", "", "writes or deletes"),
            ]
            for run in ("d/r2", "e/r")
        ),
        *(
            pytest.param(
                "GET",
                f"/task-instances/count?{query}",
                None,
                f"a task that {COUNTS_OTHERS} (request: GET /task-instances/count)",
                id=query,
            )
            for query in (
                "dag_id=d&run_ids=r&task_ids=other",
                "dag_id=d&run_ids=r&task_ids=mapped&task_ids=other",
                "dag_id=d&run_ids=r2&task_ids=mapped",
                "dag_id=e&run_ids=r&task_ids=mapped",
                "dag_id=d&run_ids=r&task_ids=mapped&states=success",
                "dag_id=d&run_ids=r&task_ids=mapped&map_index=0",
                "dag_id=d&run_ids=r&task_group_id=g",
            )
        ),
    ],
)
def test_refusal_says_what_the_task_did(method, path, body, message):
    api = build_api()

    for _ in range(2):
        response = send(api, method, path, json=body)
        assert (response.status_code, response.json()["detail"]["reason"]) == (501, "not_implemented")

    with pytest.raises(
        NotImplementedError, match=f"^{re.escape(f'The in-memory Execution API does not support {message}')}"
    ) as refused:
        api.raise_if_unhandled()
    assert str(refused.value).count(message) == 1


@pytest.mark.parametrize(
    ("own_task", "action"),
    [
        pytest.param("single", COUNTS_OTHERS, id="unmapped"),
        pytest.param(
            "unknown",
            "counts the instances of its own mapped task, whose number is not known",
            id="unknown-instances",
        ),
    ],
)
def test_count_of_a_task_without_known_map_indexes_is_refused(own_task, action):
    api = build_api(own_task)

    send(api, "GET", f"/task-instances/count?dag_id=d&run_ids=r&task_ids={own_task}")

    with pytest.raises(NotImplementedError, match=action):
        api.raise_if_unhandled()


@pytest.mark.parametrize("query", ["dag_id=d", "dag_id=d&run_ids=r&states=success"])
def test_count_of_dag_runs_not_named_by_their_id_is_refused(query):
    api = build_api(record_dag_run_triggers=True)

    send(api, "GET", f"/dag-runs/count?{query}")

    with pytest.raises(NotImplementedError, match="counts runs of a Dag"):
        api.raise_if_unhandled()


def test_dag_run_counted_and_never_triggered_is_reported():
    api = build_api(record_dag_run_triggers=True)

    for query in ("dag_id=d&run_ids=r&run_ids=later", "dag_id=target&run_ids=r&run_ids=later"):
        send(api, "GET", f"/dag-runs/count?{query}")
    send(api, "POST", "/dag-runs/target/later", json={})

    with pytest.raises(NotImplementedError) as reported:
        api.raise_if_unhandled()
    assert str(reported.value).splitlines() == [
        f"The in-memory Execution API does not support a task that counts the run {run_id!r} of the Dag"
        f" {dag_id!r} without triggering it (request: GET /dag-runs/count)"
        for dag_id, run_id in [("d", "later"), ("target", "r")]
    ]


def test_reads_answered_with_not_found_are_recorded():
    api = build_api()
    api.xcoms["d", "r", "mapped", "k", 0] = "value"

    for path in (
        "/xcoms/d/r/mapped/k/item/1",
        "/xcoms/d/r/mapped/k?map_index=2",
        "/xcoms/d/r/other/k/item/0",
        "/xcoms/d/r/single/k",
        "/variables/table",
        "/connections/warehouse",
    ):
        assert send(api, "GET", path).status_code == 404
    assert send(api, "POST", "/xcoms/d/r/nope/k", json="value").status_code == 404

    assert api.missing_xcoms == {
        ("d", "r", "mapped", "k", 2),
        ("d", "r", "other", "k", -1),
        ("d", "r", "single", "k", -1),
    }
    assert api.missing_variables == {"table"}
    assert api.missing_connections == {"warehouse"}


def test_client_sends_a_refused_request_once():
    api = build_api()

    with pytest.raises(ServerResponseError):
        api.build_client().dags.get("d")

    assert len(api.unhandled) == 1


@pytest.mark.parametrize(
    ("path", "status"),
    [
        pytest.param("r/unknown/k?map_index=9", 201, id="unknown-instances"),
        pytest.param("r/unknown/k", 404, id="unknown-instances-without-map-index"),
        pytest.param("r/nope/k", 404, id="unknown-task"),
        pytest.param("r/single/return_value?mapped_length=3", 201, id="mapped-length-at-the-limit"),
        pytest.param("r/single/k?mapped_length=1", 400, id="mapped-length-of-another-key"),
        pytest.param("r2/single/_airflow_loop_k", 400, id="reserved-key-of-another-run"),
    ],
)
@conf_vars({("core", "max_map_length"): "3"})
def test_xcom_write(path, status):
    assert send(build_api(), "POST", f"/xcoms/d/{path}", json=[1, 2, 3]).status_code == status


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        pytest.param("", slice(0, 1000), id="defaults-of-the-server"),
        pytest.param("?limit=1&offset=1", slice(1, 2), id="given"),
    ],
)
def test_variable_keys_are_paged(query, expected):
    keys = [f"{number:04}" for number in range(1001)]
    api = build_api()
    api.variables.update(dict.fromkeys(reversed(keys), "value"))

    assert send(api, "GET", f"/variables/keys{query}").json() == {
        "keys": keys[expected],
        "total_entries": 1001,
    }


def test_dag_run_is_triggered_once():
    api = build_api(record_dag_run_triggers=True)

    statuses = [send(api, "POST", "/dag-runs/target/run", json={}).status_code for _ in range(2)]

    assert statuses == [204, 409]
    assert send(api, "GET", "/dag-runs/count?dag_id=target&run_ids=run&run_ids=nope").json() == 1

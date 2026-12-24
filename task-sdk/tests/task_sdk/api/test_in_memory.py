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
import threading
from datetime import UTC, datetime
from unittest import mock
from zoneinfo import ZoneInfo

import httpx2
import pytest

from airflow.sdk.api._in_memory import InMemoryExecutionAPI
from airflow.sdk.api.client import ServerResponseError
from airflow.sdk.api.datamodels._generated import DagRun, TIRunContext

from tests_common.test_utils.config import conf_vars

COUNTS_OTHERS = "counts task instances other than those of its own mapped task in this Dag run"
PREVIOUS_ITERATION = "reads the result of the previous iteration of a task loop"
XCOM_ROUTE = "/xcoms/{dag_id}/{run_id}/{task_id}/{key:path}"


def build_api(
    own_task: str = "mapped", map_index: int | None = None, logical_date: datetime | None = None, **kwargs
) -> InMemoryExecutionAPI:
    if map_index is None:
        map_index = -1 if own_task == "single" else 0
    dag_run = DagRun.model_construct(dag_id="d", run_id="r", logical_date=logical_date)
    return InMemoryExecutionAPI(
        TIRunContext(dag_run=dag_run, max_tries=0),
        task_id=own_task,
        map_index=map_index,
        map_indexes={"mapped": range(3), "other": range(3), "single": [-1], "unknown": None},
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


@pytest.mark.parametrize(
    "query", ["dag_id=d", "dag_id=d&run_ids=r&states=success", "dag_id=d&run_ids=r&logical_dates=2026-03-05"]
)
def test_count_of_dag_runs_not_named_by_their_id_is_refused(query):
    api = build_api(record_dag_run_triggers=True)

    send(api, "GET", f"/dag-runs/count?{query}")

    with pytest.raises(NotImplementedError, match=r"counts runs of a Dag \(request: GET /dag-runs/count\)"):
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


@pytest.mark.parametrize(
    ("own_task", "map_index"),
    [("absent", 0), ("mapped", 5), ("single", 0), ("unknown", -1)],
)
def test_own_task_instance_must_be_in_map_indexes(own_task, map_index):
    with pytest.raises(ValueError, match=f"map_indexes.*map index {map_index} of the task '{own_task}'"):
        build_api(own_task, map_index)


def test_start_sends_the_fields_that_are_set_and_those_the_server_always_sends():
    api = build_api("single")
    body = {"hostname": "h", "unixname": "u", "pid": 1, "start_date": "2026-03-05T00:00:00Z"}

    started = send(api, "PATCH", "/task-instances/ti/run", json=body)

    assert started.json().keys() == {
        "dag_run",
        "task_reschedule_count",
        "max_tries",
        "variables",
        "connections",
        "xcom_keys_to_clear",
        "should_retry",
        "multi_team",
    }


@mock.patch.object(InMemoryExecutionAPI, "_set_variable", autospec=True)
@mock.patch.object(InMemoryExecutionAPI, "_get_variable", autospec=True)
def test_requests_from_two_threads_are_answered_one_at_a_time(get_variable, set_variable):
    api = build_api()
    reading, writing = threading.Event(), threading.Event()
    overlapped = []

    def read(*_):
        reading.set()
        overlapped.append(writing.wait(timeout=0.5))
        return httpx2.Response(404)

    def write(*_):
        writing.set()
        return httpx2.Response(201)

    get_variable.side_effect = read
    set_variable.side_effect = write
    reader = threading.Thread(target=send, args=(api, "GET", "/variables/k"))
    reader.start()
    assert reading.wait(timeout=10)

    send(api, "PUT", "/variables/k", json={"val": "v"})
    reader.join(timeout=10)

    assert overlapped == [False]


def test_prior_date_read_of_an_undated_run_cannot_use_the_current_value():
    api = build_api()
    api.xcoms["d", "r", "single", "k", -1] = "current"

    response = send(api, "GET", "/xcoms/d/r/single/k?map_index=-1&include_prior_dates=true")

    assert response.status_code == 501
    with pytest.raises(NotImplementedError, match="includes earlier Dag runs in an XCom lookup"):
        api.raise_if_unhandled()


def test_empty_xcom_slice_records_only_a_missing_key():
    api = build_api()
    api.xcoms["d", "r", "mapped", "k", 0] = None
    with api.build_client() as client:
        assert client.xcoms.get_sequence_slice("d", "r", "other", "k", None, None, None).root == []
        assert client.xcoms.get_sequence_slice("d", "r", "mapped", "k", 1, None, None).root == []

    assert api.missing_xcoms == {("d", "r", "other", "k", -1)}


def test_xcom_sequence_is_in_map_index_order():
    api = build_api()
    api.xcoms["d", "r", "mapped", "k", 1] = "second"
    api.xcoms["d", "r", "mapped", "k", 0] = "first"

    with api.build_client() as client:
        values = client.xcoms.get_sequence_slice("d", "r", "mapped", "k", None, None, None).root

    assert values == ["first", "second"]


def test_xcom_count_records_only_a_missing_key():
    api = build_api()
    api.xcoms["d", "r", "mapped", "k", 0] = None
    with api.build_client() as client:
        assert client.xcoms.head("d", "r", "other", "k").len == 0
        assert client.xcoms.head("d", "r", "mapped", "k").len == 1

    assert api.missing_xcoms == {("d", "r", "other", "k", -1)}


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


def test_read_without_a_map_index_returns_the_value_of_a_task_that_is_not_mapped():
    api = build_api()
    api.xcoms["d", "r", "single", "k", -1] = "value"

    response = send(api, "GET", "/xcoms/d/r/single/k")

    assert (response.status_code, response.json()) == (200, {"key": "k", "value": "value"})
    assert api.missing_xcoms == set()


@pytest.mark.parametrize(
    ("path", "status"),
    [
        pytest.param("/xcoms/d/r/single/k", 200, id="xcom"),
        pytest.param("/variables/table", 204, id="variable"),
        pytest.param("/store/ti/ti/k", 204, id="task-state"),
    ],
)
def test_delete_of_a_key_that_is_not_stored_is_accepted(path, status):
    assert send(build_api(), "DELETE", path).status_code == status


def test_client_sends_a_refused_request_once():
    api = build_api()

    with api.build_client() as client, pytest.raises(ServerResponseError) as refused:
        client.dags.get("d")

    assert refused.value.response.status_code == 501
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


def test_runs_without_logical_dates_are_unique_by_run_id():
    api = build_api(record_dag_run_triggers=True)

    statuses = [
        send(api, "POST", f"/dag-runs/target/{run_id}", json={}).status_code
        for run_id in ("run", "run", "another")
    ]

    assert statuses == [204, 409, 204]
    assert send(api, "POST", "/dag-runs/another/run", json={}).status_code == 204
    assert send(api, "GET", "/dag-runs/count?dag_id=target&run_ids=run&run_ids=nope").json() == 1


def test_trigger_checks_logical_date_within_each_dag():
    api = build_api(logical_date=datetime(2026, 3, 5, tzinfo=UTC), record_dag_run_triggers=True)
    body = {"logical_date": "2026-03-05T00:00:00Z"}

    assert send(api, "POST", "/dag-runs/target/first", json=body).status_code == 204
    assert send(api, "POST", "/dag-runs/another/second", json=body).status_code == 204
    assert send(api, "GET", "/dag-runs/count?dag_id=target&run_ids=third").json() == 0
    conflict = send(api, "POST", "/dag-runs/target/third", json=body)
    assert conflict.status_code == 409
    assert "logical_date" in conflict.json()["detail"]["message"]
    assert send(api, "POST", "/dag-runs/d/fourth", json=body).status_code == 409
    api.raise_if_unhandled()
    assert [run_id for _, run_id, _ in api.triggered_dag_runs] == ["first", "second"]


@pytest.mark.parametrize(
    ("logical_date", "status"),
    [
        pytest.param("2026-11-01T05:30:00Z", 409, id="same-instant"),
        pytest.param("2026-11-01T06:30:00Z", 204, id="an-hour-later"),
    ],
)
def test_trigger_compares_logical_dates_in_the_hour_that_a_clock_change_repeats(logical_date, status):
    own = datetime(2026, 11, 1, 1, 30, tzinfo=ZoneInfo("America/New_York"))
    api = build_api(logical_date=own, record_dag_run_triggers=True)

    assert send(api, "POST", "/dag-runs/d/other", json={"logical_date": logical_date}).status_code == status


def test_heartbeat_is_accepted_and_not_kept():
    api = build_api()

    response = send(api, "PUT", "/task-instances/ti/heartbeat", json={"hostname": "h", "pid": 1})

    assert response.status_code == 204
    assert api.state_updates == []


@pytest.mark.parametrize("state", ["success", "failed"])
@pytest.mark.parametrize("reason", ["converged", None])
def test_loop_decision_is_refused_before_recording_a_state(state, reason):
    api = build_api()
    body = {
        "state": state,
        "end_date": "2026-03-05T00:00:00Z",
        "loop_decision": {"stop": True, "reason": reason},
    }

    response = send(api, "PATCH", "/task-instances/ti/state", json=body)

    assert response.status_code == 501
    with pytest.raises(NotImplementedError, match="reports the decision of a task loop"):
        api.raise_if_unhandled()
    assert not api.state_updates


def test_empty_map_label_is_rejected():
    api = build_api()
    path = "/task-instances/ti/rendered-map-index"
    send(api, "PATCH", path, json="first")

    response = send(api, "PATCH", path, json="")

    assert response.status_code == 422
    assert response.json()["detail"] == "rendered_map_index cannot be empty"
    assert api.rendered_map_index == "first"


@pytest.mark.parametrize(
    ("update", "expected"),
    [
        ({"state": "success"}, "first"),
        ({"state": "server_terminated", "rendered_map_index": "ignored"}, "first"),
        ({"state": "failed", "rendered_map_index": None}, None),
    ],
)
def test_state_update_preserves_or_clears_map_label(update, expected):
    api = build_api()
    send(api, "PATCH", "/task-instances/ti/rendered-map-index", json="first")

    body = {"end_date": "2026-03-05T00:00:00Z", **update}
    assert send(api, "PATCH", "/task-instances/ti/state", json=body).status_code == 204
    assert api.rendered_map_index == expected


def test_zero_slice_step_uses_the_server_default():
    api = build_api()
    api.xcoms["d", "r", "mapped", "k", 0] = "first"

    with api.build_client() as client:
        assert client.xcoms.get_sequence_slice("d", "r", "mapped", "k", None, None, 0).root == ["first"]


@pytest.mark.parametrize(
    ("method", "path", "body", "location", "error"),
    [
        ("POST", "/dag-runs/target/run", {"conf": None}, ["body", "conf"], "dict_type"),
        ("GET", "/dag-runs/count?run_ids=r", None, ["query", "dag_id"], "missing"),
        ("GET", "/variables/keys?limit=0", None, ["query", "limit"], "greater_than_equal"),
        ("GET", "/variables/keys?limit=10001", None, ["query", "limit"], "less_than_equal"),
        ("GET", "/variables/keys?offset=-1", None, ["query", "offset"], "greater_than_equal"),
    ],
)
def test_invalid_request_returns_validation_error(method, path, body, location, error):
    api = build_api(record_dag_run_triggers=True)

    response = send(api, method, path, json=body)

    assert response.status_code == 422
    [detail] = response.json()["detail"]
    assert (detail["loc"], detail["type"]) == (location, error)
    assert not api.triggered_dag_runs

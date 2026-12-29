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

import sys
import threading

import httpx2
import pytest

from airflow.sdk.api._in_memory import InMemoryExecutionAPI, Refusal
from airflow.sdk.api.client import ServerResponseError
from airflow.sdk.api.datamodels._generated import DagRun, DagRunState, TIRunContext

from tests_common.test_utils.config import conf_vars

XCOM_ROUTE = "/xcoms/{dag_id}/{run_id}/{task_id}/{key:path}"
COUNT_ROUTE = "GET /task-instances/count"
PYTHON_DIGIT_LIMIT = sys.int_info.default_max_str_digits
MORE_DIGITS_THAN_PYTHON_CONVERTS = "9" * (PYTHON_DIGIT_LIMIT + 1)


def build_api(own_task: str = "mapped", map_index: int | None = None, **run_context) -> InMemoryExecutionAPI:
    if map_index is None:
        map_index = -1 if own_task == "single" else 0
    dag_run = DagRun.model_construct(dag_id="d", run_id="r", logical_date=None, state=DagRunState.QUEUED)
    return InMemoryExecutionAPI(
        TIRunContext(dag_run=dag_run, max_tries=0, **run_context),
        task_id=own_task,
        map_index=map_index,
        map_indexes={"mapped": range(3), "other": range(3), "single": [-1], "unknown": None},
    )


def send(api: InMemoryExecutionAPI, method: str, path: str, **kwargs) -> httpx2.Response:
    return api(httpx2.Request(method, f"http://in-memory.invalid{path}", **kwargs))


@pytest.fixture
def python_digit_limit():
    """Set the limit that Python has by default, whatever ``PYTHONINTMAXSTRDIGITS`` says."""
    previous = sys.get_int_max_str_digits()
    sys.set_int_max_str_digits(PYTHON_DIGIT_LIMIT)
    yield
    sys.set_int_max_str_digits(previous)


@pytest.mark.parametrize(
    ("method", "path", "body", "route", "reason", "query_param"),
    [
        pytest.param("GET", "/nope", None, None, "route", None, id="undeclared-route"),
        pytest.param("GET", "/dags/d", None, "GET /dags/{dag_id}", "route", None, id="refused-route"),
        pytest.param(
            "GET",
            "/variables/k?team=a",
            None,
            "GET /variables/{variable_key:path}",
            "query_parameter",
            "team",
            id="query-parameter",
        ),
        pytest.param(
            "PUT",
            "/variables/k",
            {"value": "v"},
            "PUT /variables/{variable_key:path}",
            "body",
            None,
            id="body",
        ),
        *(
            pytest.param(
                method,
                f"/xcoms/{run}/mapped/k{path}",
                None,
                f"{method} {XCOM_ROUTE}{route}",
                "other_dag_run",
                None,
                id=f"{method}{path}-{run}",
            )
            for method, path, route in [
                ("GET", "", ""),
                ("GET", "/slice", "/slice"),
                ("GET", "/item/0", "/item/{offset}"),
                ("HEAD", "", ""),
                ("POST", "", ""),
                ("DELETE", "", ""),
            ]
            for run in ("d/r2", "e/r")
        ),
        *(
            pytest.param(
                "GET",
                f"/dag-runs/{run}{suffix}",
                None,
                f"GET /dag-runs/{{dag_id}}/{{run_id}}{suffix}",
                "other_dag_run",
                None,
                id=f"dag-run{suffix}-{run}",
            )
            for suffix in ("", "/state")
            for run in ("d/r2", "e/r")
        ),
        pytest.param(
            "GET",
            "/task-instances/ti/previous-successful-dagrun",
            None,
            "GET /task-instances/{task_instance_id}/previous-successful-dagrun",
            "other_dag_run",
            None,
            id="previous-success-that-is-not-supplied",
        ),
        *(
            pytest.param(
                "GET",
                f"/task-instances/count?{query}",
                None,
                COUNT_ROUTE,
                "other_task_instances",
                None,
                id=query,
            )
            for query in (
                "dag_id=d&run_ids=r&task_ids=other",
                "dag_id=d&run_ids=r&task_ids=mapped&task_ids=other",
                "dag_id=d&run_ids=r2&task_ids=mapped",
                "dag_id=e&run_ids=r&task_ids=mapped",
            )
        ),
        pytest.param(
            "POST",
            "/xcoms/d/r/unknown/k?map_index=9",
            1,
            f"POST {XCOM_ROUTE}",
            "unknown_expansion",
            None,
            id="write-for-an-instance-of-an-unknown-expansion",
        ),
        *(
            pytest.param(
                "PATCH",
                "/task-instances/ti/state",
                {"state": state, "end_date": "2026-03-05T00:00:00Z", "loop_decision": {"stop": True}},
                "PATCH /task-instances/{task_instance_id}/state",
                "loop_decision",
                None,
                id=f"loop-decision-of-a-{state}",
            )
            for state in ("success", "failed")
        ),
        pytest.param(
            "PATCH",
            "/task-instances/ti/state",
            {"state": "awaiting_input", "next_method": "execute_complete"},
            "PATCH /task-instances/{task_instance_id}/state",
            "awaiting_input",
            None,
            id="report-of-a-task-that-waits-for-input",
        ),
    ],
)
def test_refused_request_is_recorded(method, path, body, route, reason, query_param):
    api = build_api()

    response = send(api, method, path, json=body)

    assert (response.status_code, response.json()["detail"]["reason"]) == (501, "not_implemented")
    assert api.refusals == [Refusal(method, path.partition("?")[0], route, reason, query_param)]
    assert not api.state_updates


def test_refused_report_is_recorded_each_time_it_is_sent():
    api = build_api()
    path = "/task-instances/ti/state"
    body = {"state": "awaiting_input", "next_method": "execute_complete"}

    for _ in range(2):
        assert send(api, "PATCH", path, json=body).status_code == 501

    refusal = Refusal("PATCH", path, "PATCH /task-instances/{task_instance_id}/state", "awaiting_input", None)
    assert api.refusals == [refusal, refusal]
    assert api.state_updates == []


@pytest.mark.parametrize(
    ("own_task", "reason"),
    [
        pytest.param("single", "other_task_instances", id="unmapped"),
        pytest.param("unknown", "unknown_expansion", id="unknown-instances"),
    ],
)
def test_count_of_a_task_without_known_map_indexes_is_refused(own_task, reason):
    api = build_api(own_task)

    send(api, "GET", f"/task-instances/count?dag_id=d&run_ids=r&task_ids={own_task}")

    assert [refusal.reason for refusal in api.refusals] == [reason]


@pytest.mark.parametrize(
    ("own_task", "map_index"),
    [("absent", 0), ("mapped", 5), ("single", 0), ("unknown", -1)],
)
def test_own_task_instance_must_be_in_map_indexes(own_task, map_index):
    with pytest.raises(ValueError, match="map_indexes must include the map index"):
        build_api(own_task, map_index)


@pytest.mark.parametrize(
    ("run_context", "reschedule_count"),
    [
        pytest.param({}, 0, id="left-out"),
        pytest.param({"task_reschedule_count": None, "should_retry": None}, 0, id="null-from-the-caller"),
        pytest.param({"task_reschedule_count": 2}, 2, id="rescheduled-before"),
    ],
)
def test_start_sends_the_fields_that_are_set_and_those_the_server_always_sends(run_context, reschedule_count):
    api = build_api("single", **run_context)
    body = {"hostname": "h", "unixname": "u", "pid": 1, "start_date": "2026-03-05T00:00:00Z"}

    started = send(api, "PATCH", "/task-instances/ti/run", json=body).json()

    assert started["task_reschedule_count"] == reschedule_count
    assert started["should_retry"] is False
    assert started.keys() == {
        "dag_run",
        "task_reschedule_count",
        "max_tries",
        "variables",
        "connections",
        "xcom_keys_to_clear",
        "should_retry",
        "multi_team",
    }


@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize(
    ("run_context", "expected"),
    [
        pytest.param({}, True, id="configuration"),
        pytest.param({"multi_team": False}, False, id="caller"),
        pytest.param({"multi_team": None}, True, id="null-from-the-caller"),
    ],
)
def test_multi_team_comes_from_the_caller_before_the_configuration(run_context, expected):
    api = build_api("single", **run_context)
    body = {"hostname": "h", "unixname": "u", "pid": 1, "start_date": "2026-03-05T00:00:00Z"}

    assert send(api, "PATCH", "/task-instances/ti/run", json=body).json()["multi_team"] is expected


def test_requests_from_two_threads_are_answered_one_at_a_time():
    api = build_api()
    reading, writing = threading.Event(), threading.Event()
    overlapped = []

    class BlockingVariables(dict):
        def get(self, key, default=None):
            reading.set()
            overlapped.append(writing.wait(timeout=0.5))
            return super().get(key, default)

        def __setitem__(self, key, value):
            writing.set()
            super().__setitem__(key, value)

    api.variables = BlockingVariables()
    reader = threading.Thread(target=send, args=(api, "GET", "/variables/k"))
    reader.start()
    assert reading.wait(timeout=10)

    send(api, "PUT", "/variables/k", json={"val": "v"})
    reader.join(timeout=10)

    assert overlapped == [False]
    assert api.variables == {"k": "v"}


def test_xcom_read_that_includes_prior_dates_is_refused_even_when_the_run_has_the_key():
    api = build_api()
    api.xcoms["d", "r", "single", "k", -1] = "current"

    response = send(api, "GET", "/xcoms/d/r/single/k?map_index=-1&include_prior_dates=true")

    assert response.status_code == 501
    assert [refusal.query_param for refusal in api.refusals] == ["include_prior_dates"]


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


def test_variable_with_an_empty_value_is_found():
    api = build_api()
    api.variables["empty"] = ""

    with api.build_client() as client:
        assert client.variables.get("empty").value == ""

    assert api.missing_variables == set()


@pytest.mark.parametrize(
    ("method", "path"),
    [
        pytest.param("GET", "/xcoms/d/r/mapped/k?map_index=abc", id="map-index"),
        pytest.param("POST", "/xcoms/d/r/mapped/k?mapped_length=abc", id="mapped-length"),
        pytest.param("GET", "/xcoms/d/r/mapped/k/slice?start=1.5", id="slice-start"),
        pytest.param("GET", "/xcoms/d/r/mapped/k/slice?stop=abc", id="slice-stop"),
        pytest.param("GET", "/xcoms/d/r/mapped/k/slice?step=abc", id="slice-step"),
        pytest.param("GET", "/variables/keys?limit=abc", id="variable-keys-limit"),
        pytest.param("GET", "/variables/keys?offset=abc", id="variable-keys-offset"),
    ],
)
def test_query_parameter_that_is_not_an_integer_is_rejected(method, path):
    api = build_api()

    assert send(api, method, path).status_code == 422
    assert api.refusals == []


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(
            f"/xcoms/d/r/mapped/k?map_index={MORE_DIGITS_THAN_PYTHON_CONVERTS}", id="query-parameter"
        ),
        pytest.param(f"/xcoms/d/r/mapped/k/item/{MORE_DIGITS_THAN_PYTHON_CONVERTS}", id="xcom-position"),
    ],
)
@pytest.mark.usefixtures("python_digit_limit")
def test_integer_of_more_digits_than_python_converts_is_rejected(path):
    api = build_api()

    assert send(api, "GET", path).status_code == 422
    assert api.missing_xcoms == set()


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
    assert len(api.refusals) == 1


@pytest.mark.parametrize(
    ("path", "status"),
    [
        pytest.param("r/unknown/k", 501, id="unknown-instances-without-map-index"),
        pytest.param("r/nope/k", 404, id="unknown-task"),
        pytest.param("r/single/return_value?mapped_length=3", 201, id="mapped-length-at-the-limit"),
        pytest.param("r2/single/_airflow_loop_k", 400, id="reserved-key-of-another-run"),
    ],
)
@conf_vars({("core", "max_map_length"): "3"})
def test_xcom_write(path, status):
    assert send(build_api(), "POST", f"/xcoms/d/{path}", json=[1, 2, 3]).status_code == status


def test_xcom_of_an_unknown_expansion_is_stored_only_for_the_instance_that_runs():
    api = build_api("unknown", 4)

    statuses = [
        send(api, "POST", f"/xcoms/d/r/unknown/k?map_index={map_index}", json=1).status_code
        for map_index in (4, 9)
    ]

    assert statuses == [201, 501]
    assert api.xcoms == {("d", "r", "unknown", "k", 4): 1}
    assert [refusal.reason for refusal in api.refusals] == ["unknown_expansion"]


@pytest.mark.parametrize(
    ("method", "body"),
    [
        pytest.param("POST", 2, id="overwrite"),
        pytest.param("DELETE", None, id="delete"),
    ],
)
def test_dag_result_flag_follows_the_last_write_of_the_xcom(method, body):
    api = build_api("single")
    with api.build_client() as client:
        client.xcoms.set("d", "r", "single", "return_value", 1, dag_result=True)
    flagged = set(api.dag_result_xcoms)

    send(api, method, "/xcoms/d/r/single/return_value", json=body)

    assert flagged == {("d", "r", "single", "return_value", -1)}
    assert api.dag_result_xcoms == set()


def test_read_of_the_own_dag_run_returns_what_the_caller_supplied():
    api = build_api()

    response = send(api, "GET", "/dag-runs/d/r")

    assert response.status_code == 200
    assert response.json() == api.run_context.dag_run.model_dump(mode="json")
    assert api.refusals == []


def test_read_of_the_state_of_the_own_dag_run_returns_what_the_caller_supplied():
    api = build_api()

    response = send(api, "GET", "/dag-runs/d/r/state")

    assert (response.status_code, response.json()) == (200, {"state": "queued"})
    assert api.refusals == []


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        pytest.param("", ["a", "b", "c"], id="every-key-without-a-limit"),
        pytest.param("?limit=1&offset=1", ["b"], id="given"),
    ],
)
def test_variable_keys_are_paged(query, expected):
    api = build_api()
    api.variables.update(dict.fromkeys("cba", "value"))

    assert send(api, "GET", f"/variables/keys{query}").json() == {"keys": expected, "total_entries": 3}


def test_heartbeat_is_accepted_and_not_kept():
    api = build_api()

    response = send(api, "PUT", "/task-instances/ti/heartbeat", json={"hostname": "h", "pid": 1})

    assert response.status_code == 204
    assert api.state_updates == []


@pytest.mark.parametrize(
    ("update", "expected"),
    [
        pytest.param({"state": "success"}, "first", id="report-without-a-label"),
        pytest.param({"state": "failed", "rendered_map_index": None}, None, id="report-with-a-null-label"),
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

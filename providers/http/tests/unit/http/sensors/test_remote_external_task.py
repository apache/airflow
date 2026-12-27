#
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

import base64
import contextlib
import datetime
import time
from typing import TYPE_CHECKING, cast
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import pytest
from urllib3.response import HTTPResponse

from airflow.models import Connection
from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowFailException,
    AirflowSkipException,
    TaskInstanceState,
)
from airflow.providers.http.exceptions import (
    RemoteAirflowApiUnavailableException,
    RemoteExternalTaskFailedError,
)
from airflow.providers.http.sensors.remote_external_task import (
    DEFAULT_REQUEST_TIMEOUT_SECONDS,
    RemoteExternalTaskSensor,
)

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.sdk import Context

REMOTE = "http://remote-airflow:8080"
LOGICAL_DATE = datetime.datetime(2026, 11, 17, 5, 0, tzinfo=datetime.UTC)
LOGICAL_DATE_ISO = "2026-11-17T05:00:00+00:00"
DAY_BEFORE = datetime.datetime(2026, 11, 16, 5, 0, tzinfo=datetime.UTC)
DAY_BEFORE_ISO = "2026-11-16T05:00:00+00:00"
DAY = datetime.timedelta(days=1)
DAG_RUNS_V1 = f"{REMOTE}/api/v1/dags/remote_dag/dagRuns"
DAG_RUNS_V2 = f"{REMOTE}/api/v2/dags/remote_dag/dagRuns"
TASK_INSTANCES_V1 = f"{REMOTE}/api/v1/dags/~/dagRuns/~/taskInstances/list"
TASK_INSTANCES_V2 = f"{REMOTE}/api/v2/dags/remote_dag/dagRuns/~/taskInstances"
TOKEN_URL = f"{REMOTE}/auth/token"


@pytest.fixture(autouse=True)
def remote_connections(create_connection_without_db):
    create_connection_without_db(
        Connection(conn_id="remote_no_auth", conn_type="http", host="remote-airflow", port=8080)
    )
    create_connection_without_db(
        Connection(
            conn_id="remote_with_login",
            conn_type="http",
            host="http://remote-airflow",
            port=8080,
            login="sensor",
            password="secret",
        )
    )
    create_connection_without_db(
        Connection(
            conn_id="remote_with_timeout",
            conn_type="http",
            host="remote-airflow",
            port=8080,
            extra='{"timeout": 5}',
        )
    )
    create_connection_without_db(
        Connection(
            conn_id="remote_with_string_timeout",
            conn_type="http",
            host="remote-airflow",
            port=8080,
            extra='{"timeout": "5"}',
        )
    )
    create_connection_without_db(
        Connection(
            conn_id="remote_with_timeout_pair",
            conn_type="http",
            host="remote-airflow",
            port=8080,
            extra='{"timeout": [5, 60]}',
        )
    )


def make_sensor(**kwargs) -> RemoteExternalTaskSensor:
    kwargs.setdefault("http_conn_id", "remote_no_auth")
    kwargs.setdefault("api_version", "v1")
    kwargs.setdefault("external_dag_id", "remote_dag")
    return RemoteExternalTaskSensor(task_id="wait_remote", **kwargs)


def context_for(date: datetime.datetime) -> Context:
    # Airflow 2 contexts have "execution_date" too; the sensor reads "logical_date", which both have.
    return cast("Context", {"logical_date": date, "execution_date": date})


def poke(sensor: RemoteExternalTaskSensor) -> bool:
    return sensor.poke(context_for(LOGICAL_DATE))


def query(request) -> dict[str, list[str]]:
    """Query parameters of a recorded request, with their original case."""
    return parse_qs(urlsplit(request.url).query)


def total(count: int) -> dict:
    return {"json": {"total_entries": count}}


def is_on(date_iso: str):
    """Match a request for exactly this logical date, in the query (GET) or the JSON body (v1 POST)."""

    def matcher(request) -> bool:
        if request.method == "POST":
            return request.json()["execution_date_gte"] == date_iso
        params = query(request)
        return (params.get("execution_date_gte") or params.get("logical_date_gte")) == [date_iso]

    return matcher


def two_days(logical_date, **_):
    return [logical_date - datetime.timedelta(days=1), logical_date]


def task_instances(*instances: tuple[str, int, str | None]) -> dict:
    """List endpoint response with task instances given as (task_id, map_index, state)."""
    return {
        "json": {
            "task_instances": [
                {"task_id": task_id, "map_index": map_index, "state": state}
                for task_id, map_index, state in instances
            ],
            "total_entries": len(instances),
        }
    }


def looped_task_instances(*instances: tuple[str, int, int, str | None]) -> dict:
    """
    Airflow 3.4 list response for tasks inside a loop: (task_id, map_index, loop pass, state) per row.

    Every pass keeps its own row, with its own id, and passes share a map index.
    """
    return {
        "json": {
            "task_instances": [
                {
                    "id": f"ti-{row}",
                    "task_id": task_id,
                    "map_index": map_index,
                    "state": state,
                    "in_loop": True,
                    "loop_iteration": {"loop_id": "loop", "iteration": loop_pass},
                }
                for row, (task_id, map_index, loop_pass, state) in enumerate(instances)
            ],
            "total_entries": len(instances),
        }
    }


def task_instances_of(task_id: str, *states: str | None) -> dict:
    """GET .../taskInstances?task_id= response: one task instance per state (map index 0, 1, ...)."""
    if len(states) == 1:
        return task_instances((task_id, -1, states[0]))
    return task_instances(*((task_id, index, state) for index, state in enumerate(states)))


class TestRemoteExternalTaskSensorInit:
    def test_rejects_unknown_api_version(self):
        with pytest.raises(ValueError, match="api_version must be one of"):
            make_sensor(api_version="v3")

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param(
                {"external_task_id": "a", "external_task_ids": ["b"]},
                "Only one of `external_task_id` or `external_task_ids`",
                id="task-id-and-task-ids",
            ),
            pytest.param(
                {"execution_delta": datetime.timedelta(days=1), "execution_date_fn": two_days},
                "Only one of `execution_delta` or `execution_date_fn`",
                id="delta-and-date-fn",
            ),
            pytest.param(
                {"allowed_states": ["success"], "failed_states": ["success"]},
                "Duplicate values",
                id="same-state-twice",
            ),
            pytest.param(
                {"external_task_id": "a", "failed_states": ["queued", "not_a_state"]},
                "must be task instance states",
                id="unknown-task-state",
            ),
            pytest.param(
                {"failed_states": ["upstream_failed"]}, "must be DAG run states", id="task-state-for-dag"
            ),
        ],
    )
    def test_validates_arguments_like_external_task_sensor(self, kwargs, message):
        with pytest.raises(ValueError, match=message):
            make_sensor(**kwargs)

    @pytest.mark.parametrize("unsupported", ["external_task_group_id", "deferrable"])
    def test_rejects_unsupported_arguments(self, unsupported):
        with pytest.raises((TypeError, AirflowException), match=unsupported):
            make_sensor(**{unsupported: "group" if unsupported == "external_task_group_id" else True})

    def test_states_may_be_enum_members(self):
        sensor = make_sensor(external_task_id="a", allowed_states=[TaskInstanceState.SUCCESS])

        assert sensor.allowed_states == ["success"]

    def test_connection_id_is_templated(self):
        assert "http_conn_id" in RemoteExternalTaskSensor.template_fields
        assert set(RemoteExternalTaskSensor.template_fields) >= {"external_dag_id", "external_task_ids"}

    def test_has_no_link_to_local_ui(self):
        assert not make_sensor().operator_extra_links

    def test_is_not_recorded_as_a_dependency_on_a_local_dag(self):
        # Airflow records every ExternalTaskSensor as a dependency on the local DAG named external_dag_id;
        # the remote DAG is not in this Airflow, so no dependency must be recorded.
        serialized_objects = pytest.importorskip("airflow.serialization.serialized_objects")
        detector = getattr(serialized_objects, "_DependencyDetector", None) or getattr(
            serialized_objects, "DependencyDetector"
        )
        try:
            dependencies = detector.detect_task_dependencies(make_sensor())
        except ImportError as e:  # Airflow 3 imports ExternalTaskSensor from the standard provider here
            pytest.skip(f"Needs the standard provider: {e}")

        assert dependencies == []


class TestRemoteExternalTaskSensorV1:
    def test_dag_run_success(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        assert poke(make_sensor()) is True

        request = requests_mock.last_request
        assert request.method == "GET"
        assert query(request) == {
            "execution_date_gte": [LOGICAL_DATE_ISO],
            "execution_date_lte": [LOGICAL_DATE_ISO],
            "state": ["success"],
            "limit": ["1"],
        }
        assert "Authorization" not in request.headers

    def test_dag_run_not_finished(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(0))

        assert poke(make_sensor()) is False

    def test_dag_id_is_quoted_in_the_path(self, requests_mock):
        requests_mock.get(f"{REMOTE}/api/v1/dags/dwh.dbt%2Bmarts/dagRuns", **total(1))

        assert poke(make_sensor(external_dag_id="dwh.dbt+marts")) is True

    def test_login_is_sent_with_basic_auth(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        assert poke(make_sensor(http_conn_id="remote_with_login")) is True

        expected = base64.b64encode(b"sensor:secret").decode()
        assert requests_mock.last_request.headers["Authorization"] == f"Basic {expected}"
        assert not any(r.url == TOKEN_URL for r in requests_mock.request_history)

    def test_all_external_tasks_in_allowed_state(self, requests_mock):
        requests_mock.post(
            TASK_INSTANCES_V1, **task_instances(("group.a", -1, "success"), ("b", -1, "success"))
        )

        assert poke(make_sensor(external_task_ids=["group.a", "b"])) is True

        assert requests_mock.last_request.json() == {
            "dag_ids": ["remote_dag"],
            "task_ids": ["group.a", "b"],
            "execution_date_gte": LOGICAL_DATE_ISO,
            "execution_date_lte": LOGICAL_DATE_ISO,
            "page_offset": 0,
            "page_limit": 100,
        }

    @pytest.mark.parametrize(
        "instances",
        [
            pytest.param([("a", -1, "success"), ("b", -1, "running")], id="one-task-running"),
            pytest.param([("a", -1, "success")], id="one-task-has-no-instance-yet"),
            pytest.param(
                [("a", 0, "success"), ("a", 1, "success"), ("b", -1, "running")],
                id="map-indexes-of-one-task-do-not-count-for-another",
            ),
            pytest.param(
                [("a", 0, "success"), ("a", 1, "running"), ("b", -1, "success")],
                id="mapped-task-with-one-index-running",
            ),
        ],
    )
    def test_waits_until_every_task_and_map_index_is_done(self, requests_mock, instances):
        requests_mock.post(TASK_INSTANCES_V1, **task_instances(*instances))

        assert poke(make_sensor(external_task_ids=["a", "b"])) is False

    def test_mapped_task_with_all_indexes_done(self, requests_mock):
        requests_mock.post(
            TASK_INSTANCES_V1,
            **task_instances(
                ("a", 0, "success"), ("a", 1, "success"), ("a", 2, "success"), ("b", -1, "success")
            ),
        )

        assert poke(make_sensor(external_task_ids=["a", "b"])) is True

    def test_reads_all_pages_of_task_instances(self, requests_mock):
        first_page = [{"task_id": "a", "map_index": i, "state": "success"} for i in range(100)]
        requests_mock.post(
            TASK_INSTANCES_V1,
            [
                {"json": {"task_instances": first_page, "total_entries": 101}},
                {
                    "json": {
                        "task_instances": [{"task_id": "a", "map_index": 100, "state": "running"}],
                        "total_entries": 101,
                    }
                },
            ],
        )

        assert poke(make_sensor(external_task_id="a")) is False

        assert [r.json()["page_offset"] for r in requests_mock.request_history] == [0, 100]

    def test_task_instance_seen_on_two_pages_is_not_counted_twice(self, requests_mock):
        # The Airflow 2 batch endpoint pages without ORDER BY: a row updated between two requests can show up
        # on both pages while another row shows up on neither. That one could be a running map index.
        first_page = [{"task_id": "a", "map_index": i, "state": "success"} for i in range(100)]
        requests_mock.post(
            TASK_INSTANCES_V1,
            [
                {"json": {"task_instances": first_page, "total_entries": 101}},
                {"json": {"task_instances": [first_page[-1]], "total_entries": 101}},
            ],
        )

        assert poke(make_sensor(external_task_id="a")) is False

    def test_removed_map_indexes_are_ignored(self, requests_mock):
        # A mapped task rerun with fewer items leaves the extra map indexes "removed"; the remote run succeeds.
        requests_mock.post(
            TASK_INSTANCES_V1,
            **task_instances(("a", 0, "success"), ("a", 1, "success"), ("a", 2, "removed")),
        )

        assert poke(make_sensor(external_task_id="a")) is True

    def test_task_with_only_removed_task_instances_is_not_done(self, requests_mock):
        requests_mock.post(TASK_INSTANCES_V1, **task_instances(("a", 0, "removed")))

        assert poke(make_sensor(external_task_id="a")) is False

    @pytest.mark.parametrize(
        ("totals", "expected"),
        [
            pytest.param((1, 1), True, id="both-dates-done"),
            pytest.param((1, 0), False, id="today-not-done"),
            pytest.param((0, 1), False, id="day-before-not-done"),
        ],
    )
    def test_every_date_of_execution_date_fn_must_be_done(self, requests_mock, totals, expected):
        requests_mock.get(DAG_RUNS_V1, additional_matcher=is_on(DAY_BEFORE_ISO), **total(totals[0]))
        requests_mock.get(DAG_RUNS_V1, additional_matcher=is_on(LOGICAL_DATE_ISO), **total(totals[1]))

        assert poke(make_sensor(execution_date_fn=two_days)) is expected

    def test_every_date_of_execution_date_fn_must_have_its_tasks_done(self, requests_mock):
        requests_mock.post(
            TASK_INSTANCES_V1,
            additional_matcher=is_on(DAY_BEFORE_ISO),
            **task_instances(("a", -1, "success")),
        )
        requests_mock.post(
            TASK_INSTANCES_V1,
            additional_matcher=is_on(LOGICAL_DATE_ISO),
            **task_instances(("a", -1, "running")),
        )

        assert poke(make_sensor(external_task_id="a", execution_date_fn=two_days)) is False

    def test_execution_date_fn_gets_the_context(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        poke(make_sensor(execution_date_fn=lambda logical_date, context: context["logical_date"] - DAY))

        assert query(requests_mock.last_request)["execution_date_gte"] == [DAY_BEFORE_ISO]

    def test_context_without_any_date_fails(self, requests_mock):
        context = cast(
            "Context", {"logical_date": None, "dag_run": mock.Mock(spec=["run_after"], run_after=None)}
        )

        with pytest.raises(AirflowFailException, match="neither a logical date nor dag_run.run_after"):
            make_sensor().poke(context)

        assert requests_mock.call_count == 0

    def test_dates_of_the_poke_are_kept_for_listeners(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))
        sensor = make_sensor(execution_date_fn=two_days)

        poke(sensor)

        assert sensor.external_dates_filter == f"{DAY_BEFORE.isoformat()},{LOGICAL_DATE.isoformat()}"

    def test_execution_delta_shifts_the_remote_date(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        poke(make_sensor(execution_delta=datetime.timedelta(days=1, hours=2)))

        params = query(requests_mock.last_request)
        assert params["execution_date_gte"] == params["execution_date_lte"] == ["2026-11-16T03:00:00+00:00"]

    def test_execution_date_in_another_timezone_is_sent_in_utc(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))
        bangkok = datetime.timezone(datetime.timedelta(hours=7))

        make_sensor().poke(context_for(datetime.datetime(2026, 11, 17, 12, 0, tzinfo=bangkok)))

        assert query(requests_mock.last_request)["execution_date_gte"] == [LOGICAL_DATE_ISO]

    def test_naive_date_is_not_read_in_the_host_time_zone(self, requests_mock, monkeypatch):
        # Airflow's default time zone is UTC in tests; the worker host is in Bangkok (UTC+7).
        monkeypatch.setenv("TZ", "Asia/Bangkok")
        time.tzset()
        requests_mock.get(DAG_RUNS_V1, **total(1))
        try:
            poke(
                make_sensor(execution_date_fn=lambda logical_date, **_: datetime.datetime(2026, 11, 17, 5, 0))
            )
        finally:
            monkeypatch.undo()
            time.tzset()

        assert query(requests_mock.last_request)["execution_date_gte"] == [LOGICAL_DATE_ISO]


class TestRemoteExternalTaskSensorV2:
    def test_login_is_exchanged_for_a_token(self, requests_mock):
        requests_mock.post(TOKEN_URL, json={"access_token": "jwt-token"})
        requests_mock.get(DAG_RUNS_V2, **total(1))

        assert poke(make_sensor(http_conn_id="remote_with_login", api_version="v2")) is True

        token_request, list_request = requests_mock.request_history
        assert token_request.json() == {"username": "sensor", "password": "secret"}
        assert "Bearer" not in token_request.headers.get("Authorization", "")
        assert list_request.headers["Authorization"] == "Bearer jwt-token"
        assert query(list_request) == {
            "logical_date_gte": [LOGICAL_DATE_ISO],
            "logical_date_lte": [LOGICAL_DATE_ISO],
            "state": ["success"],
            "limit": ["1"],
        }

    def test_new_token_on_every_poke(self, requests_mock):
        requests_mock.post(
            TOKEN_URL, [{"json": {"access_token": "first"}}, {"json": {"access_token": "second"}}]
        )
        requests_mock.get(DAG_RUNS_V2, **total(0))
        sensor = make_sensor(http_conn_id="remote_with_login", api_version="v2")

        poke(sensor)
        poke(sensor)

        assert requests_mock.last_request.headers["Authorization"] == "Bearer second"

    def test_task_instances_are_read_per_task_under_the_dag(self, requests_mock):
        # GET under dags/{dag_id}: authorizes the DAG itself (403 without access) and writes no audit log,
        # unlike POST dags/~/dagRuns/~/taskInstances/list.
        requests_mock.get(
            TASK_INSTANCES_V2,
            [task_instances_of("group.a", "success"), task_instances_of("b", "success", "success")],
        )

        assert poke(make_sensor(api_version="v2", external_task_ids=["group.a", "b"])) is True

        assert [query(r) for r in requests_mock.request_history] == [
            {
                "task_id": [task_id],
                "logical_date_gte": [LOGICAL_DATE_ISO],
                "logical_date_lte": [LOGICAL_DATE_ISO],
                "offset": ["0"],
                "limit": ["100"],
            }
            for task_id in ("group.a", "b")
        ]
        assert all(r.method == "GET" for r in requests_mock.request_history)

    def test_reads_all_pages_of_task_instances(self, requests_mock):
        first_page = [{"task_id": "a", "map_index": i, "state": "success"} for i in range(100)]
        requests_mock.get(
            TASK_INSTANCES_V2,
            [
                {"json": {"task_instances": first_page, "total_entries": 101}},
                {
                    "json": {
                        "task_instances": [{"task_id": "a", "map_index": 100, "state": "running"}],
                        "total_entries": 101,
                    }
                },
            ],
        )

        assert poke(make_sensor(api_version="v2", external_task_id="a")) is False

        assert [query(r)["offset"] for r in requests_mock.request_history] == [["0"], ["100"]]

    def test_task_instance_seen_on_two_pages_is_not_counted_twice(self, requests_mock):
        first_page = [{"task_id": "a", "map_index": i, "state": "success"} for i in range(100)]
        requests_mock.get(
            TASK_INSTANCES_V2,
            [
                {"json": {"task_instances": first_page, "total_entries": 101}},
                {"json": {"task_instances": [first_page[-1]], "total_entries": 101}},
            ],
        )

        assert poke(make_sensor(api_version="v2", external_task_id="a")) is False

    @pytest.mark.parametrize(
        ("url", "kwargs"),
        [
            pytest.param(DAG_RUNS_V2, {}, id="dag-run"),
            pytest.param(TASK_INSTANCES_V2, {"external_task_id": "a"}, id="tasks"),
        ],
    )
    def test_dag_not_deployed_yet_keeps_waiting(self, requests_mock, url, kwargs):
        # Airflow 3 answers 404 on the list endpoints under a DAG that does not exist; Airflow 2 returns an
        # empty list. Both mean the run is not there yet, as for ExternalTaskSensor.
        requests_mock.get(
            url, status_code=404, json={"detail": "The Dag with ID: `remote_dag` was not found"}
        )

        sensor = make_sensor(api_version="v2", **kwargs)

        with mock.patch.object(sensor.log, "warning", autospec=True) as warning:
            assert poke(sensor) is False

        warning.assert_called_once()
        assert "was not found in the remote Airflow" in warning.call_args.args[0]

    @pytest.mark.parametrize(
        "detail",
        [
            pytest.param("The DAG with dag_id: `remote_dag` was not found", id="airflow-3.0-dag-runs"),
            pytest.param("DAG with dag_id: `remote_dag` was not found", id="airflow-3.0-task-instances"),
            pytest.param("Dag with id remote_dag was not found", id="airflow-3.1"),
            pytest.param("The Dag with ID: `remote_dag` was not found", id="airflow-3.4"),
            pytest.param(
                {"reason": "not_found", "message": "The Dag with ID: `remote_dag` was not found"},
                id="detail-with-reason",
            ),
        ],
    )
    def test_every_missing_dag_wording_keeps_waiting(self, requests_mock, detail):
        requests_mock.get(DAG_RUNS_V2, status_code=404, json={"detail": detail})

        assert poke(make_sensor(api_version="v2")) is False

    @pytest.mark.parametrize(
        "answer",
        [
            pytest.param({"json": {"error": "API route not found"}}, id="unknown-airflow-3-route"),
            pytest.param({"text": "<html><h1>Not Found</h1></html>"}, id="airflow-2-webserver-html"),
            pytest.param({"json": {"detail": "Not Found"}}, id="bare-fastapi-not-found"),
            pytest.param(
                {"json": {"detail": "The Dag with ID: `other_dag` was not found"}}, id="another-dag"
            ),
        ],
    )
    def test_404_that_is_not_a_missing_dag_fails_the_task(self, requests_mock, answer):
        # A wrong path prefix behind a proxy, or v2 pointed at an Airflow 2 webserver, must not look like a
        # DAG that is not deployed yet and wait until the timeout.
        requests_mock.get(DAG_RUNS_V2, status_code=404, **answer)

        with pytest.raises(AirflowFailException, match="404"):
            poke(make_sensor(api_version="v2"))

    @pytest.mark.parametrize(
        ("rows", "kwargs", "expectation"),
        [
            pytest.param(
                [("a", -1, 1, "failed"), ("a", -1, 2, "success")],
                {"failed_states": ["failed"]},
                contextlib.nullcontext(True),
                id="earlier-pass-failed-latest-succeeded",
            ),
            pytest.param(
                [("a", -1, 1, "success"), ("a", -1, 2, "failed")],
                {"failed_states": ["failed"]},
                pytest.raises(RemoteExternalTaskFailedError),
                id="latest-pass-failed",
            ),
            pytest.param(
                [("a", -1, 1, "success"), ("a", -1, 2, "running")],
                {},
                contextlib.nullcontext(False),
                id="latest-pass-still-running",
            ),
            pytest.param(
                [
                    ("a", 0, 1, "success"),
                    ("a", 1, 1, "success"),
                    ("a", 0, 2, "success"),
                    ("a", 1, 2, "running"),
                ],
                {},
                contextlib.nullcontext(False),
                id="mapped-in-loop-latest-pass-running",
            ),
            pytest.param(
                [
                    ("a", 0, 1, "failed"),
                    ("a", 1, 1, "success"),
                    ("a", 0, 2, "success"),
                    ("a", 1, 2, "success"),
                ],
                {"failed_states": ["failed"]},
                contextlib.nullcontext(True),
                id="mapped-in-loop-latest-pass-done",
            ),
            # The list has no order by pass: the latest pass must win wherever it is in the list.
            pytest.param(
                [("a", -1, 2, "success"), ("a", -1, 1, "failed")],
                {"failed_states": ["failed"]},
                contextlib.nullcontext(True),
                id="latest-pass-listed-first-succeeded",
            ),
            pytest.param(
                [("a", 0, 2, "running"), ("a", 0, 1, "success")],
                {},
                contextlib.nullcontext(False),
                id="latest-pass-listed-first-running",
            ),
        ],
    )
    def test_task_in_a_loop_counts_only_its_latest_pass(self, requests_mock, rows, kwargs, expectation):
        # As core does for ExternalTaskSensor (get_task_instance_states drops superseded passes).
        requests_mock.get(TASK_INSTANCES_V2, **looped_task_instances(*rows))

        with expectation as expected:
            assert poke(make_sensor(api_version="v2", external_task_id="a", **kwargs)) is expected

    def test_dag_not_deployed_yet_fails_with_check_existence(self, requests_mock):
        requests_mock.get(f"{REMOTE}/api/v2/dags/remote_dag", status_code=404)

        with pytest.raises(AirflowFailException, match="DAG remote_dag does not exist in the remote Airflow"):
            poke(make_sensor(api_version="v2", check_existence=True))

    def test_mapped_task_with_one_index_running_keeps_waiting(self, requests_mock):
        requests_mock.get(
            TASK_INSTANCES_V2,
            [task_instances_of("a", "success", "running"), task_instances_of("b", "success")],
        )

        assert poke(make_sensor(api_version="v2", external_task_ids=["a", "b"])) is False

    def test_without_login_no_token_is_requested(self, requests_mock):
        requests_mock.get(DAG_RUNS_V2, **total(1))

        assert poke(make_sensor(api_version="v2")) is True

        assert [urlsplit(r.url).path for r in requests_mock.request_history] == [
            "/api/v2/dags/remote_dag/dagRuns"
        ]
        assert "Authorization" not in requests_mock.last_request.headers

    def test_wrong_credentials_fail_the_task(self, requests_mock):
        requests_mock.post(TOKEN_URL, status_code=401, text="Invalid credentials")

        with pytest.raises(AirflowFailException, match="401"):
            poke(make_sensor(http_conn_id="remote_with_login", api_version="v2"))

    def test_no_read_access_to_the_dag_fails_the_task(self, requests_mock):
        requests_mock.get(DAG_RUNS_V2, status_code=403, text="Forbidden")

        with pytest.raises(AirflowFailException, match="403: Forbidden"):
            poke(make_sensor(api_version="v2"))


class TestRemoteExternalTaskSensorStates:
    def test_failed_state_fails_without_waiting_for_the_timeout(self, requests_mock):
        requests_mock.get(
            DAG_RUNS_V1, additional_matcher=lambda r: query(r)["state"] == ["failed"], **total(1)
        )

        # Not AirflowFailException: like ExternalTaskSensor, the task retries apply.
        with pytest.raises(RemoteExternalTaskFailedError, match="The external DAG remote_dag failed"):
            poke(make_sensor(failed_states=["failed"]))

    def test_failed_state_with_soft_fail_skips(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        with pytest.raises(AirflowSkipException):
            poke(make_sensor(failed_states=["failed"], soft_fail=True))

    def test_several_states_are_all_sent(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(0))

        poke(make_sensor(allowed_states=["success", "running"]))

        assert query(requests_mock.last_request)["state"] == ["success", "running"]

    def test_one_failed_map_index_fails_the_sensor(self, requests_mock):
        requests_mock.post(
            TASK_INSTANCES_V1, **task_instances(("a", 0, "success"), ("a", 1, "failed"), ("b", -1, "running"))
        )

        with pytest.raises(
            RemoteExternalTaskFailedError,
            match=r"Some of the external tasks \['a', 'b'\] in DAG remote_dag failed",
        ):
            poke(make_sensor(external_task_ids=["a", "b"], failed_states=["failed"]))

    def test_skipped_state_skips(self, requests_mock):
        requests_mock.post(TASK_INSTANCES_V1, **task_instances(("a", -1, "skipped")))

        with pytest.raises(AirflowSkipException):
            poke(make_sensor(external_task_id="a", skipped_states=["skipped"]))

    def test_task_states_are_read_once_per_poke(self, requests_mock):
        requests_mock.post(TASK_INSTANCES_V1, **task_instances(("a", -1, "running")))

        assert (
            poke(make_sensor(external_task_id="a", failed_states=["failed"], skipped_states=["skipped"]))
            is False
        )

        assert requests_mock.call_count == 1

    def test_no_failed_runs_keeps_waiting(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(0))

        assert poke(make_sensor(failed_states=["failed"])) is False
        assert [query(r)["state"] for r in requests_mock.request_history] == [["failed"], ["success"]]


class TestRemoteExternalTaskSensorErrors:
    def test_client_error_fails_without_retries(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, status_code=422, text="unknown field")

        with pytest.raises(AirflowFailException, match="422: unknown field"):
            poke(make_sensor())

    @pytest.mark.parametrize("status_code", [429, 500, 502, 503, 504])
    def test_temporary_error_keeps_retries(self, requests_mock, status_code):
        requests_mock.get(DAG_RUNS_V1, status_code=status_code, text="try later")

        with pytest.raises(RemoteAirflowApiUnavailableException, match=f"{status_code}: try later") as error:
            poke(make_sensor())

        assert not isinstance(error.value, AirflowFailException)
        # For an HttpStatusRetryPolicy set on the sensor.
        assert error.value.http_status_code == status_code
        assert error.value.retry_after is None

    def test_temporary_error_passes_on_retry_after(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, status_code=503, text="try later", headers={"Retry-After": "120"})

        with pytest.raises(RemoteAirflowApiUnavailableException) as error:
            poke(make_sensor())

        assert error.value.http_status_code == 503
        assert error.value.retry_after == 120

    @pytest.mark.parametrize(
        ("api_version", "access_token"),
        [pytest.param("v1", None, id="v1-basic-auth"), pytest.param("v2", "jwt-token", id="v2-with-token")],
    )
    def test_requests_retry_blips_before_failing(self, api_version, access_token):
        sensor = make_sensor(api_version=api_version)
        sensor._access_token = access_token
        hook = sensor._get_remote_api_hook("POST")

        retry = hook.adapter.max_retries
        assert retry.total == 3
        assert retry.backoff_factor == 1
        assert set(retry.status_forcelist) == {429, 500, 502, 503, 504}
        # None retries every method: the v1 list endpoints are POSTs, which urllib3 skips by default.
        assert retry.allowed_methods is None
        assert retry.raise_on_status is False
        # Retry-After is left to the error raised after the retries: honouring it here would sleep inside
        # the request, holding the worker slot even in reschedule mode.
        assert retry.respect_retry_after_header is False

    def test_retries_do_not_sleep_for_retry_after(self):
        sensor = make_sensor()
        retry = sensor._get_remote_api_hook("GET").adapter.max_retries
        response = HTTPResponse(status=503, headers={"Retry-After": "3600"})

        with mock.patch("urllib3.util.retry.time.sleep", autospec=True) as sleep:
            retry.sleep(response)

        # Only the adapter's own backoff applies, which is 0 before the first retry.
        sleep.assert_not_called()

    def test_requests_have_a_default_timeout(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        poke(make_sensor())

        assert requests_mock.last_request.timeout == DEFAULT_REQUEST_TIMEOUT_SECONDS

    @pytest.mark.parametrize("conn_id", ["remote_with_timeout", "remote_with_string_timeout"])
    def test_timeout_from_the_connection_extra(self, requests_mock, conn_id):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        poke(make_sensor(http_conn_id=conn_id))

        assert requests_mock.last_request.timeout == 5

    def test_connect_and_read_timeout_pair_from_the_connection_extra(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))

        poke(make_sensor(http_conn_id="remote_with_timeout_pair"))

        # JSON gives a list; requests only takes a tuple for a (connect, read) pair.
        assert requests_mock.last_request.timeout == (5, 60)

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param({"external_task_ids": [""]}, "empty task id", id="empty-task-id"),
            pytest.param({"external_task_ids": ["a", "  "]}, "empty task id", id="blank-task-id"),
            pytest.param({"external_task_ids": ["a", "a"]}, "Duplicate task ids", id="duplicate-task-ids"),
            pytest.param({"external_task_ids": []}, "external_task_ids is empty", id="no-task-ids"),
        ],
    )
    def test_invalid_task_ids_fail_before_any_request(self, requests_mock, kwargs, message):
        with pytest.raises(AirflowFailException, match=message):
            poke(make_sensor(**kwargs))

        assert requests_mock.call_count == 0

    def test_rendered_task_id_is_used(self, requests_mock):
        requests_mock.post(TASK_INSTANCES_V1, **task_instances(("load_2026", -1, "success")))
        sensor = make_sensor(external_task_id="{{ params.task_id }}")
        sensor.external_task_id = "load_2026"  # as rendered from the template

        assert poke(sensor) is True

        assert requests_mock.last_request.json()["task_ids"] == ["load_2026"]

    def test_empty_dag_id_fails_before_any_request(self, requests_mock):
        sensor = make_sensor()
        sensor.external_dag_id = ""  # as rendered from "{{ params.dag_id }}" with an empty param

        with pytest.raises(AirflowFailException, match="external_dag_id is empty"):
            poke(sensor)

        assert requests_mock.call_count == 0

    @pytest.mark.parametrize(
        ("url", "method", "kwargs"),
        [
            pytest.param(DAG_RUNS_V1, "GET", {}, id="dag-run"),
            pytest.param(TASK_INSTANCES_V1, "POST", {"external_task_id": "a"}, id="tasks"),
        ],
    )
    @pytest.mark.parametrize(
        "detail",
        ["Not Found", "The Dag with ID: `remote_dag` was not found"],
        ids=["not-found", "dag-wording"],
    )
    def test_any_404_fails_the_task(self, requests_mock, url, method, kwargs, detail):
        # Airflow 2 lists are empty for a DAG that does not exist, so a 404 is a wrong URL, whatever it says.
        requests_mock.register_uri(method, url, status_code=404, json={"detail": detail})

        with pytest.raises(AirflowFailException, match="404"):
            poke(make_sensor(**kwargs))

    def test_check_existence_missing_dag(self, requests_mock):
        requests_mock.get(f"{REMOTE}/api/v1/dags/remote_dag", status_code=404)

        with pytest.raises(AirflowFailException, match="DAG remote_dag does not exist in the remote Airflow"):
            poke(make_sensor(check_existence=True))

    def test_check_existence_missing_task(self, requests_mock):
        requests_mock.get(f"{REMOTE}/api/v1/dags/remote_dag", json={})
        requests_mock.get(f"{REMOTE}/api/v1/dags/remote_dag/tasks/a", status_code=404)

        with pytest.raises(AirflowFailException, match="Task a does not exist in DAG remote_dag"):
            poke(make_sensor(external_task_id="a", check_existence=True))

    def test_check_existence_runs_once(self, requests_mock):
        dag = requests_mock.get(f"{REMOTE}/api/v1/dags/remote_dag", json={})
        requests_mock.get(DAG_RUNS_V1, **total(0))
        sensor = make_sensor(check_existence=True)

        poke(sensor)
        poke(sensor)

        assert dag.call_count == 1


# --- the same public semantics as ExternalTaskSensor -------------------------------------------------
#
# The sensor does not subclass ExternalTaskSensor (Airflow 3 would record the remote DAG as a local
# dependency), so these tests run both sensors on the same input and expect the same result wherever the
# semantics are meant to match. Differences on purpose are pinned in test_known_differences.


def external_task_sensor_class():
    module = pytest.importorskip("airflow.providers.standard.sensors.external_task")
    return module.ExternalTaskSensor


def make_both(**kwargs):
    remote = make_sensor(**kwargs)
    local_kwargs = {k: v for k, v in kwargs.items() if k not in {"http_conn_id", "api_version"}}
    local = external_task_sensor_class()(task_id="wait_local", external_dag_id="remote_dag", **local_kwargs)
    return remote, local


def construction_outcome(build) -> str:
    try:
        build()
    except (ValueError, TypeError, AirflowException) as e:
        return f"error: {type(e).__name__}"
    return "ok"


def same_outcome(remote: str, local: str) -> bool:
    # The exception classes may differ (ValueError vs DuplicateStateError); both must fail or both pass.
    return remote.startswith("error") == local.startswith("error")


def poke_outcome(sensor, context) -> bool | str:
    try:
        return sensor.poke(context)
    except AirflowSkipException:
        return "skip"
    except AirflowException:
        return "fail"


class TestSameSemanticsAsExternalTaskSensor:
    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({}, id="dag"),
            pytest.param({"external_task_id": "a"}, id="one-task"),
            pytest.param({"external_task_ids": ["a", "b"]}, id="tasks"),
            pytest.param({"external_task_id": "a", "external_task_ids": ["b"]}, id="task-id-and-task-ids"),
            pytest.param(
                {"execution_delta": datetime.timedelta(days=1), "execution_date_fn": two_days},
                id="delta-and-date-fn",
            ),
            pytest.param(
                {"allowed_states": ["success"], "failed_states": ["success"]}, id="allowed-is-failed"
            ),
            pytest.param({"skipped_states": ["failed"], "failed_states": ["failed"]}, id="skipped-is-failed"),
            pytest.param({"allowed_states": ["queued", "running"]}, id="dag-states"),
            pytest.param({"failed_states": ["upstream_failed"]}, id="task-state-for-dag"),
            pytest.param({"skipped_states": ["skipped"]}, id="skipped-for-dag"),
            pytest.param(
                {"external_task_id": "a", "failed_states": ["upstream_failed", "removed"]},
                id="task-states-for-task",
            ),
            pytest.param(
                {"external_task_id": "a", "allowed_states": ["not_a_state"]}, id="unknown-task-state"
            ),
            pytest.param(
                {"external_task_id": "a", "allowed_states": [TaskInstanceState.SUCCESS]}, id="enum-state"
            ),
            pytest.param({"allowed_states": [], "failed_states": None}, id="empty-states-mean-default"),
        ],
    )
    def test_validates_the_same_arguments(self, kwargs):
        cls = external_task_sensor_class()
        local_kwargs = {"external_dag_id": "remote_dag", **kwargs}

        remote = construction_outcome(lambda: make_sensor(**kwargs))
        local = construction_outcome(lambda: cls(task_id="wait_local", **local_kwargs))

        assert same_outcome(remote, local), f"remote: {remote}, ExternalTaskSensor: {local}"

    def test_same_default_states(self):
        remote, local = make_both()

        assert remote.allowed_states == [str(s) for s in local.allowed_states] == ["success"]
        assert remote.failed_states == local.failed_states == []
        assert remote.skipped_states == local.skipped_states == []

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({}, id="same-date"),
            pytest.param({"execution_delta": datetime.timedelta(days=1, hours=2)}, id="delta"),
            pytest.param({"execution_delta": datetime.timedelta(0)}, id="zero-delta"),
            pytest.param({"execution_date_fn": lambda dt: dt - DAY}, id="fn-one-date"),
            pytest.param({"execution_date_fn": two_days}, id="fn-list"),
            pytest.param(
                {"execution_date_fn": lambda dt, context: [context["logical_date"]]}, id="fn-context"
            ),
            pytest.param(
                {"execution_date_fn": lambda dt, params: dt - datetime.timedelta(days=params["days"])},
                id="fn-context-variable",
            ),
            pytest.param({"execution_date_fn": lambda dt, **kwargs: dt - DAY}, id="fn-kwargs"),
        ],
    )
    def test_same_dates_to_wait_for(self, kwargs):
        remote, local = make_both(**kwargs)
        context = cast("Context", {**context_for(LOGICAL_DATE), "params": {"days": 3}})

        assert remote._get_remote_dates(context) == list(local._get_dttm_filter(context))

    def test_same_date_for_a_run_without_logical_date(self):
        # Airflow 3: an asset-triggered or manual run without a logical date waits relative to run_after.
        pytest.importorskip("airflow.sdk")
        remote, local = make_both(execution_delta=DAY)
        context = cast(
            "Context",
            {"logical_date": None, "dag_run": mock.Mock(spec=["run_after"], run_after=LOGICAL_DATE)},
        )

        assert remote._get_remote_dates(context) == list(local._get_dttm_filter(context)) == [DAY_BEFORE]


# Remote states per date for the outcome tests: a DAG run state, or {task_id: state} of unmapped tasks.
DAG_SCENARIOS = [
    pytest.param(["success"], {}, id="success"),
    pytest.param(["running"], {}, id="running"),
    pytest.param(["failed"], {}, id="failed-not-watched"),
    pytest.param(["failed"], {"failed_states": ["failed"]}, id="failed"),
    pytest.param(["failed"], {"failed_states": ["failed"], "soft_fail": True}, id="failed-soft-fail"),
    pytest.param(["failed"], {"skipped_states": ["failed"]}, id="failed-to-skip"),
    pytest.param(
        ["failed", "queued"],
        {"execution_date_fn": two_days, "failed_states": ["failed"], "skipped_states": ["queued"]},
        id="fail-before-skip",
    ),
    pytest.param(
        ["failed"], {"allowed_states": ["failed"], "failed_states": ["success"]}, id="flipped-green"
    ),
    pytest.param(["success"], {"allowed_states": ["failed"], "failed_states": ["success"]}, id="flipped-red"),
    pytest.param(["queued"], {"allowed_states": ["success", "queued"]}, id="several-allowed"),
    pytest.param(["success", "running"], {"execution_date_fn": two_days}, id="two-dates-one-running"),
    pytest.param(["success", "success"], {"execution_date_fn": two_days}, id="two-dates-done"),
    pytest.param([None], {}, id="no-run"),
]
TASK_SCENARIOS = [
    pytest.param([{"a": "success", "b": "success"}], {}, id="all-done"),
    pytest.param([{"a": "success", "b": "running"}], {}, id="one-running"),
    pytest.param([{"a": "success"}], {}, id="one-not-started"),
    pytest.param([{"a": "failed", "b": "success"}], {"failed_states": ["failed"]}, id="one-failed"),
    pytest.param(
        [{"a": "failed", "b": "running"}],
        {"failed_states": ["failed"], "soft_fail": True},
        id="failed-soft-fail",
    ),
    pytest.param([{"a": "skipped", "b": "running"}], {"skipped_states": ["skipped"]}, id="one-skipped"),
    pytest.param(
        [{"a": "skipped", "b": "failed"}],
        {"failed_states": ["failed"], "skipped_states": ["skipped"]},
        id="fail-before-skip",
    ),
    pytest.param(
        [{"a": "upstream_failed", "b": "success"}],
        {"allowed_states": ["success", "upstream_failed"]},
        id="several-allowed",
    ),
    pytest.param(
        [{"a": "success", "b": "success"}, {"a": "success", "b": "running"}],
        {"execution_date_fn": two_days},
        id="two-dates-one-running",
    ),
]


def date_dates(kwargs) -> list[str]:
    return [DAY_BEFORE_ISO, LOGICAL_DATE_ISO] if "execution_date_fn" in kwargs else [LOGICAL_DATE_ISO]


# The methods of the task instance that ExternalTaskSensor reads the external states with on Airflow 3.
TI_METHODS = ["get_dr_count", "get_ti_count", "get_task_states", "xcom_push"]


# On Airflow 2 ExternalTaskSensor queries the metadata database instead of the ti.
@pytest.mark.skipif(
    not AIRFLOW_V_3_0_PLUS, reason="ExternalTaskSensor reads states through the ti on Airflow 3 only"
)
class TestSameOutcomeAsExternalTaskSensor:
    """Run both sensors against the same remote states; ExternalTaskSensor reads them through a mocked ti."""

    @staticmethod
    def local_context(ti) -> Context:
        return cast("Context", {**context_for(LOGICAL_DATE), "ti": ti})

    @pytest.mark.parametrize(("states_by_date", "kwargs"), DAG_SCENARIOS)
    def test_dag_run(self, requests_mock, states_by_date, kwargs):
        run_state = dict(zip(date_dates(kwargs), states_by_date))

        def remote_total(request, context):
            params = query(request)
            state = run_state.get(params["execution_date_gte"][0])
            return {"total_entries": int(state in params["state"])}

        requests_mock.get(DAG_RUNS_V1, json=remote_total)
        ti = mock.Mock(spec=TI_METHODS)
        ti.get_dr_count.side_effect = lambda dag_id, logical_dates, states: sum(
            run_state.get(date.isoformat()) in states for date in logical_dates
        )
        remote, local = make_both(**kwargs)

        assert poke_outcome(remote, context_for(LOGICAL_DATE)) == poke_outcome(local, self.local_context(ti))

    @pytest.mark.parametrize(("states_by_date", "kwargs"), TASK_SCENARIOS)
    def test_unmapped_tasks(self, requests_mock, states_by_date, kwargs):
        # Mapped tasks are left out on purpose: ExternalTaskSensor in released standard providers counts every
        # map index; main reads the state of each task instance since #78040.
        task_states = dict(zip(date_dates(kwargs), states_by_date))

        def remote_task_instances(request, context):
            states = task_states.get(request.json()["execution_date_gte"], {})
            instances = [{"task_id": t, "map_index": -1, "state": s} for t, s in states.items()]
            return {"task_instances": instances, "total_entries": len(instances)}

        requests_mock.post(TASK_INSTANCES_V1, json=remote_task_instances)
        # ExternalTaskSensor counts task instances (get_ti_count) or, in newer standard providers, reads
        # their states per run (get_task_states); both answer from the same remote states.
        ti = mock.Mock(spec=TI_METHODS)
        ti.get_ti_count.side_effect = lambda dag_id, task_ids, logical_dates, states: sum(
            state in states
            for date in logical_dates
            for task_id, state in task_states.get(date.isoformat(), {}).items()
            if task_id in task_ids
        )
        ti.get_task_states.side_effect = lambda dag_id, task_ids=None, logical_dates=(), **_: {
            date.isoformat(): {
                task_id: state
                for task_id, state in task_states.get(date.isoformat(), {}).items()
                if task_id in (task_ids or [])
            }
            for date in logical_dates
            if date.isoformat() in task_states
        }
        remote, local = make_both(external_task_ids=["a", "b"], **kwargs)

        assert poke_outcome(remote, context_for(LOGICAL_DATE)) == poke_outcome(local, self.local_context(ti))

    def test_same_dates_for_listeners(self, requests_mock):
        requests_mock.get(DAG_RUNS_V1, **total(1))
        ti = mock.Mock(spec=TI_METHODS)
        ti.get_dr_count.return_value = 1
        remote, local = make_both(execution_date_fn=two_days)

        remote.poke(context_for(LOGICAL_DATE))
        local.poke(self.local_context(ti))

        # http does not depend on standard, so the installed release can predate the attribute.
        if not hasattr(local, "external_dates_filter"):
            pytest.skip("Needs a newer standard provider")
        assert remote.external_dates_filter == local.external_dates_filter


class TestKnownDifferencesFromExternalTaskSensor:
    def test_mapped_task_must_have_every_map_index_done(self, requests_mock):
        # Only a difference from ExternalTaskSensor in released standard providers, which divide the task
        # instance count by the number of task ids; main reads the state of each task instance since #78040.
        requests_mock.post(
            TASK_INSTANCES_V1,
            **task_instances(("a", 0, "success"), ("a", 1, "success"), ("b", -1, "running")),
        )

        assert poke(make_sensor(external_task_ids=["a", "b"])) is False

    def test_empty_external_task_ids_is_an_error_not_the_dag(self, requests_mock):
        # ExternalTaskSensor reads [] as "wait for the DAG". Templates are rendered after __init__, so this
        # sensor only checks there whether the argument is passed; an empty list fails at the first poke.
        with pytest.raises(AirflowFailException, match="external_task_ids is empty"):
            poke(make_sensor(external_task_ids=[]))

        assert requests_mock.call_count == 0

    def test_no_task_groups(self):
        with pytest.raises((TypeError, AirflowException), match="external_task_group_id"):
            make_sensor(external_task_group_id="group")

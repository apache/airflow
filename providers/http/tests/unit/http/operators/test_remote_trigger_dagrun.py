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
import datetime
import re
import uuid
import warnings
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest import mock
from urllib.parse import unquote

import pytest
import requests
import time_machine

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowFailException, AirflowSkipException
from airflow.providers.http.exceptions import RemoteAirflowApiUnavailableException, RemoteDagRunFailedError
from airflow.providers.http.operators.remote_trigger_dagrun import RemoteTriggerDagRunOperator

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.sdk import Context

REMOTE = "http://remote-airflow:8080"
TOKEN_URL = f"{REMOTE}/auth/token"
NOW = datetime.datetime(2026, 11, 17, 5, 0, tzinfo=datetime.UTC)
NOW_ISO = "2026-11-17T05:00:00+00:00"


@pytest.fixture(autouse=True)
def remote_connections(create_connection_without_db):
    create_connection_without_db(
        Connection(conn_id="remote_no_auth", conn_type="http", host="remote-airflow", port=8080)
    )
    create_connection_without_db(
        Connection(
            conn_id="remote_with_login",
            conn_type="http",
            host="remote-airflow",
            port=8080,
            login="bot",
            password="secret",
        )
    )


@pytest.fixture(autouse=True)
def sleep():
    with mock.patch(
        "airflow.providers.http.operators.remote_trigger_dagrun.time.sleep", autospec=True
    ) as sleep:
        yield sleep


class RemoteRuns:
    """
    The Dag runs of the remote Airflow, answering as its API does.

    ``states`` are the states of every new run: the one in the answer to the trigger, then one per check.
    """

    def __init__(self, requests_mock, *, api_version: str = "v2", dag_path: str = "remote_dag") -> None:
        self.runs: dict[str, list[str]] = {}
        self.notes: dict[str, str | None] = {}
        self.dates: set[str] = set()
        self.states = ["queued"]
        self.lose_next_answer = False
        self.resend_triggers = False
        url = f"{REMOTE}/api/{api_version}/dags/{dag_path}/dagRuns"
        self.trigger = requests_mock.post(url, json=self._trigger)
        self.get = requests_mock.get(re.compile(f"^{re.escape(url)}/"), json=self._get)

    def _trigger(self, request, context) -> dict:
        body = request.json()
        if body["dag_run_id"] in self.runs or body["logical_date"] in self.dates:
            context.status_code = 409
            return {"detail": "Unique constraint violation"}
        self.add(body["dag_run_id"], *self.states, date=body["logical_date"], note=body["note"])
        if self.lose_next_answer:
            self.lose_next_answer = False
            raise requests.exceptions.ConnectionError("Remote end closed connection without response")
        if self.resend_triggers:
            # The answer got lost and the HTTP adapter, which is not part of these tests, sent the request
            # again: the operator only sees the answer to the second one.
            return self._trigger(request, context)
        return self._answer(body["dag_run_id"])

    def _get(self, request, context) -> dict:
        run_id = unquote(request.path.rsplit("/", 1)[1])
        if run_id not in self.runs:
            context.status_code = 404
            return {"detail": "not found"}
        return self._answer(run_id)

    def _answer(self, run_id: str) -> dict:
        states = self.runs[run_id]
        state = states.pop(0) if len(states) > 1 else states[0]
        return {"dag_run_id": run_id, "state": state, "note": self.notes[run_id]}

    def add(self, run_id: str, *states: str, date: str | None = None, note: str | None = None) -> None:
        self.runs[run_id] = list(states)
        self.notes[run_id] = note
        if date:
            self.dates.add(date)


@pytest.fixture
def remote(requests_mock) -> RemoteRuns:
    # Run IDs are compared in their original case.
    requests_mock.case_sensitive = True
    return RemoteRuns(requests_mock)


def make_operator(**kwargs) -> RemoteTriggerDagRunOperator:
    kwargs.setdefault("http_conn_id", "remote_no_auth")
    kwargs.setdefault("trigger_dag_id", "remote_dag")
    kwargs.setdefault("retries", 2)
    return RemoteTriggerDagRunOperator(task_id="trigger_remote", **kwargs)


class FakeTaskInstance(SimpleNamespace):
    """The attributes of a task instance the operator reads, with the XComs it pushes."""

    def __init__(self, operator: RemoteTriggerDagRunOperator, **kwargs: Any) -> None:
        super().__init__(
            **{
                "task": operator,
                "dag_id": "local_dag",
                "run_id": "scheduled__2026-11-17",
                "task_id": operator.task_id,
                "map_index": -1,
                "try_number": 1,
                "max_tries": operator.retries,
                "xcoms": {},
                **kwargs,
            }
        )

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[key] = value


def execute(operator: RemoteTriggerDagRunOperator, **ti_kwargs: Any) -> str:
    """Run one try of the task and return the remote run ID it pushed."""
    ti = FakeTaskInstance(operator, **ti_kwargs)
    operator.execute(cast("Context", {"ti": ti}))
    return ti.xcoms["trigger_run_id"]


class TestInit:
    def test_rejects_unknown_api_version(self):
        with pytest.raises(ValueError, match="api_version must be one of"):
            make_operator(api_version="v3")

    @pytest.mark.parametrize("state", ["running", "queued"])
    def test_rejects_allowed_states_that_are_not_final(self, state):
        with pytest.raises(ValueError, match="must be final Dag run states"):
            make_operator(allowed_states=["success", state])

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 2 checks the operator of core")
    def test_is_not_a_dependency_on_a_local_dag(self):
        serialized_objects = pytest.importorskip("airflow.serialization.serialized_objects")
        detector = getattr(serialized_objects, "DependencyDetector", None) or getattr(
            serialized_objects, "_DependencyDetector"
        )

        assert detector.detect_task_dependencies(make_operator()) == []


class TestTriggerRequest:
    @time_machine.travel(NOW, tick=False)
    def test_body_by_default(self, remote):
        with mock.patch("uuid.uuid4", autospec=True, return_value=uuid.UUID(int=1)):
            run_id = execute(make_operator())

        assert remote.trigger.last_request.json() == {
            "dag_run_id": run_id,
            "conf": {},
            "logical_date": NOW_ISO,
            "note": (
                "Triggered by task trigger_remote of Dag local_dag, run scheduled__2026-11-17, "
                f"in another Airflow. {run_id} {uuid.UUID(int=1).hex}"
            ),
        }

    def test_note_fits_the_limit_and_keeps_the_marker(self, remote):
        run_id = execute(make_operator(), dag_id="d" * 250, task_id="t" * 250, run_id="r" * 250)

        note = remote.trigger.last_request.json()["note"]
        assert len(note) <= 1000
        assert re.search(f" {re.escape(run_id)} [0-9a-f]{{32}}$", note)

    @pytest.mark.parametrize("conf", [{"day": "2026-11-17"}, '{"day": "2026-11-17"}'], ids=["dict", "json"])
    def test_conf(self, remote, conf):
        execute(make_operator(conf=conf))

        assert remote.trigger.last_request.json()["conf"] == {"day": "2026-11-17"}

    @pytest.mark.parametrize(
        "logical_date",
        [
            pytest.param("2026-11-17T12:00:00+07:00", id="string"),
            pytest.param(
                datetime.datetime(2026, 11, 17, 12, tzinfo=datetime.timezone(datetime.timedelta(hours=7))),
                id="datetime",
            ),
            pytest.param(NOW.replace(tzinfo=None), id="naive"),
        ],
    )
    def test_logical_date_is_sent_in_utc(self, remote, logical_date):
        execute(make_operator(logical_date=logical_date))

        assert remote.trigger.last_request.json()["logical_date"] == NOW_ISO

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param({"trigger_dag_id": " "}, "trigger_dag_id is empty", id="dag-id"),
            pytest.param({"trigger_run_id": ""}, "trigger_run_id is empty", id="run-id"),
            pytest.param({"conf": "{day"}, "conf is not valid JSON", id="broken-json"),
            pytest.param({"conf": "[1]"}, "conf must be a dictionary, got list", id="json-list"),
            pytest.param({"conf": {"a": object()}}, "conf must be JSON serializable", id="not-json"),
            pytest.param({"conf": {"a": float("nan")}}, "conf must be JSON serializable", id="nan"),
            pytest.param({"conf": '{"a": Infinity}'}, "conf must be JSON serializable", id="infinity"),
            pytest.param({"logical_date": "tomorrow"}, "logical_date is not a valid date", id="date"),
        ],
    )
    def test_wrong_rendered_fields_fail_before_any_request(self, requests_mock, kwargs, message):
        with pytest.raises(AirflowFailException, match=message):
            execute(make_operator(**kwargs))

        assert requests_mock.call_count == 0

    def test_airflow_2_with_basic_auth(self, requests_mock):
        remote = RemoteRuns(requests_mock, api_version="v1")

        execute(make_operator(api_version="v1", http_conn_id="remote_with_login"))

        credentials = base64.b64encode(b"bot:secret").decode()
        assert remote.trigger.last_request.headers["Authorization"] == f"Basic {credentials}"
        assert requests_mock.call_count == 1

    def test_airflow_3_keeps_its_token_while_waiting(self, remote, requests_mock):
        token = requests_mock.post(TOKEN_URL, json={"access_token": "one"})
        remote.states = ["queued", "running", "running", "success"]

        execute(make_operator(http_conn_id="remote_with_login", wait_for_completion=True))

        assert remote.trigger.last_request.headers["Authorization"] == "Bearer one"
        assert remote.get.call_count == 3
        assert remote.get.last_request.headers["Authorization"] == "Bearer one"
        assert token.call_count == 1

    def test_ids_are_quoted_in_the_path(self, requests_mock):
        remote = RemoteRuns(requests_mock, dag_path="dwh.dbt%2Bmarts")
        remote.states = ["queued", "success"]

        execute(
            make_operator(trigger_dag_id="dwh.dbt+marts", trigger_run_id="day+1", wait_for_completion=True)
        )

        assert remote.trigger.called
        assert remote.get.last_request.url.endswith("/dagRuns/day%2B1")

    @pytest.mark.parametrize("status_code", [400, 403, 404])
    def test_refused_trigger_fails_without_retries(self, requests_mock, status_code):
        requests_mock.post(f"{REMOTE}/api/v2/dags/remote_dag/dagRuns", status_code=status_code, text="why")

        with pytest.raises(AirflowFailException, match=f"returned {status_code}: why"):
            execute(make_operator())

    def test_unavailable_remote_can_be_retried(self, requests_mock):
        requests_mock.post(f"{REMOTE}/api/v2/dags/remote_dag/dagRuns", status_code=503)

        with pytest.raises(RemoteAirflowApiUnavailableException):
            execute(make_operator())


class TestRunId:
    """The generated run ID: the same on every retry, another one for any other task instance."""

    def test_same_on_every_retry(self, requests_mock):
        assert self.run_id(requests_mock, try_number=1) == self.run_id(requests_mock, try_number=3)

    @pytest.mark.parametrize(
        ("operator_kwargs", "ti_kwargs"),
        [
            pytest.param({}, {"dag_id": "other"}, id="dag"),
            pytest.param({}, {"run_id": "scheduled__2026-11-18"}, id="run"),
            pytest.param({}, {"task_id": "other"}, id="task"),
            pytest.param({}, {"map_index": 1}, id="map-index"),
            pytest.param({}, {"index": 1}, id="iterated"),
            pytest.param({}, {"loop": SimpleNamespace(region_id=uuid.uuid4(), index=2)}, id="loop"),
            # As clearing the task after its first try does.
            pytest.param({}, {"try_number": 2, "max_tries": 3}, id="cleared"),
            pytest.param({"http_conn_id": "remote_with_login", "api_version": "v1"}, {}, id="connection"),
        ],
    )
    def test_differs_for_another_task_instance(self, requests_mock, operator_kwargs, ti_kwargs):
        assert self.run_id(requests_mock) != self.run_id(requests_mock, operator_kwargs, **ti_kwargs)

    def test_same_if_the_retries_of_the_task_change_before_a_retry(self, requests_mock):
        # Airflow keeps max_tries when the Dag file changes, while the worker reads the new retries.
        run_ids = {
            self.run_id(requests_mock, {"retries": retries}, try_number=try_number, max_tries=2)
            for try_number, retries in ((1, 2), (2, 5), (2, 1))
        }

        assert len(run_ids) == 1

    def test_differs_between_passes_of_a_loop(self, requests_mock):
        region_a, region_b = uuid.uuid4(), uuid.uuid4()
        passes = {
            self.run_id(requests_mock, loop=SimpleNamespace(region_id=region, index=index))
            for region, index in ((region_a, 1), (region_a, 2), (region_b, 1))
        }

        assert len(passes) == 3

    def test_differs_between_two_airflow_instances(self, requests_mock):
        section = "api" if AIRFLOW_V_3_0_PLUS else "webserver"
        run_ids = set()
        for url in ("https://staging", "https://production"):
            with conf_vars({(section, "base_url"): url}):
                run_ids.add(self.run_id(requests_mock))

        assert len(run_ids) == 2

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 2 reads [webserver] base_url")
    def test_without_base_url_the_deprecated_option_is_not_read(self, requests_mock):
        with conf_vars({("api", "base_url"): None}), warnings.catch_warnings():
            warnings.simplefilter("error")
            self.run_id(requests_mock)

    def test_fits_the_limits_of_a_run_id(self, requests_mock):
        run_id = self.run_id(requests_mock, dag_id="d" * 250, task_id="задача/1")

        assert len(run_id) <= 250
        assert self.run_id(requests_mock, dag_id="даг").startswith("remote___")

    @staticmethod
    def run_id(requests_mock, operator_kwargs: dict | None = None, **ti_kwargs: Any) -> str:
        # A remote Airflow without runs each time: only the ID matters here.
        kwargs = operator_kwargs or {}
        RemoteRuns(requests_mock, api_version=kwargs.get("api_version", "v2"))
        return execute(make_operator(**kwargs), **ti_kwargs)


class TestRetries:
    def test_lost_answer_does_not_trigger_twice(self, remote):
        remote.lose_next_answer = True
        with pytest.raises(requests.exceptions.ConnectionError):
            execute(make_operator())

        run_id = execute(make_operator(), try_number=2)

        assert list(remote.runs) == [run_id]

    def test_lost_answer_of_a_run_that_fails_does_not_trigger_twice_in_one_try(self, remote):
        remote.states = ["failed"]
        remote.resend_triggers = True

        with pytest.raises(RemoteDagRunFailedError, match="finished in the remote Airflow as failed"):
            execute(make_operator(wait_for_completion=True, retries=0))

        assert len(remote.runs) == 1

    @pytest.mark.parametrize("try_number", [2, 1], ids=["retry", "rescheduled-by-a-retry-policy"])
    def test_every_retry_triggers_one_more_run_also_if_answers_get_lost(self, remote, try_number):
        remote.states = ["failed"]
        remote.resend_triggers = True
        operator = make_operator(wait_for_completion=True)
        with pytest.raises(RemoteDagRunFailedError):
            execute(operator)

        with pytest.raises(RemoteDagRunFailedError):
            execute(operator, try_number=try_number)

        assert len(remote.runs) == 2

    def test_retry_waits_for_the_run_that_is_still_going(self, remote, sleep):
        run_id = execute(make_operator())
        remote.runs[run_id] = ["running", "success"]

        assert execute(make_operator(wait_for_completion=True), try_number=2) == run_id

        assert list(remote.runs) == [run_id]
        sleep.assert_called_once_with(60)

    def test_retry_keeps_the_conf_of_the_run_that_exists(self, remote):
        run_id = execute(make_operator(conf={"day": 1}))

        assert execute(make_operator(conf={"day": 2}), try_number=2) == run_id

        assert list(remote.runs) == [run_id]

    def test_retry_that_cannot_read_the_run_fails(self, remote, requests_mock):
        execute(make_operator())
        requests_mock.get(re.compile("/dagRuns/"), status_code=403, text="Forbidden")

        with pytest.raises(AirflowFailException, match="returned 403: Forbidden"):
            execute(make_operator(), try_number=2)

        assert len(remote.runs) == 1

    def test_clear_after_lowering_the_retries_goes_on_with_the_old_run(self, remote):
        # A documented limit: max_tries is 3 before the clear, and 1 + 2 = 3 after it.
        remote.states = ["success"]
        run_id = execute(make_operator(wait_for_completion=True, retries=3), max_tries=3)
        operator = make_operator(wait_for_completion=True, retries=2)

        assert execute(operator, try_number=2, max_tries=3) == run_id
        # Clearing once more helps.
        assert execute(operator, try_number=3, max_tries=4) != run_id

    def test_retry_replaces_failed_runs(self, remote):
        remote.states = ["failed"]
        for try_number in (1, 2):
            with pytest.raises(RemoteDagRunFailedError):
                execute(make_operator(wait_for_completion=True), try_number=try_number)
        remote.states = ["success"]

        run_id = execute(make_operator(wait_for_completion=True), try_number=3)

        assert [states[0] for states in remote.runs.values()] == ["failed", "failed", "success"]
        assert list(remote.runs)[2] == run_id

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({}, id="not-waiting"),
            pytest.param({"wait_for_completion": True, "allowed_states": ["failed"]}, id="failed-is-allowed"),
        ],
    )
    def test_retry_goes_on_with_a_failed_run(self, remote, kwargs):
        remote.states = ["failed"]
        run_id = execute(make_operator(**kwargs))

        assert execute(make_operator(**kwargs), try_number=2) == run_id

        assert list(remote.runs) == [run_id]

    def test_retry_does_not_repeat_a_successful_run_that_is_not_allowed(self, remote):
        remote.states = ["success"]
        for try_number in (1, 2):
            with pytest.raises(RemoteDagRunFailedError, match="finished in the remote Airflow as success"):
                execute(
                    make_operator(wait_for_completion=True, allowed_states=["failed"]), try_number=try_number
                )

        assert len(remote.runs) == 1

    @pytest.mark.parametrize(
        "kwargs", [{"logical_date": NOW}, {"trigger_run_id": "daily"}], ids=["logical-date", "run-id"]
    )
    def test_retry_does_not_trigger_again_after_a_failed_run_if_the_remote_would_refuse(self, remote, kwargs):
        # The remote Dag can have one run per logical date and per run ID.
        operator = make_operator(wait_for_completion=True, **kwargs)
        remote.states = ["failed"]
        for try_number in (1, 2):
            with pytest.raises(RemoteDagRunFailedError, match="finished in the remote Airflow as failed"):
                execute(operator, try_number=try_number)

        assert len(remote.runs) == 1
        assert remote.trigger.call_count == 2

    @pytest.mark.parametrize("try_number", [2, 1], ids=["retry", "rescheduled-by-a-retry-policy"])
    def test_own_run_with_a_fixed_run_id_is_found_again(self, remote, try_number):
        remote.lose_next_answer = True
        with pytest.raises(requests.exceptions.ConnectionError):
            execute(make_operator(trigger_run_id="daily"))

        assert execute(make_operator(trigger_run_id="daily"), try_number=try_number) == "daily"

        assert list(remote.runs) == ["daily"]

    def test_own_run_is_recognized_after_somebody_adds_to_its_note(self, remote):
        execute(make_operator(trigger_run_id="daily"))
        remote.notes["daily"] = f"Checked by the partner team. {remote.notes['daily']}"

        assert execute(make_operator(trigger_run_id="daily"), try_number=2) == "daily"


class TestExistingRuns:
    @pytest.mark.parametrize("skip", [False, True])
    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param({"trigger_run_id": "daily"}, "already has a run with the ID daily", id="run-id"),
            pytest.param(
                {"logical_date": NOW},
                "already has a run with the logical date .* or its run remote__.* was deleted just now",
                id="date",
            ),
        ],
    )
    def test_fails_or_skips(self, remote, kwargs, message, skip):
        remote.add("daily", "success", date=NOW_ISO)

        with pytest.raises(AirflowSkipException if skip else AirflowFailException, match=message):
            execute(make_operator(skip_when_already_exists=skip, **kwargs))

        assert list(remote.runs) == ["daily"]

    @pytest.mark.parametrize("skip", [False, True])
    @pytest.mark.parametrize("note", [None, "Triggered by hand"])
    def test_run_triggered_by_somebody_else_between_two_tries(self, remote, requests_mock, note, skip):
        operator = make_operator(
            http_conn_id="remote_with_login", trigger_run_id="daily", skip_when_already_exists=skip
        )
        requests_mock.post(TOKEN_URL, [{"status_code": 503}, {"json": {"access_token": "jwt"}}])
        with pytest.raises(RemoteAirflowApiUnavailableException):
            execute(operator)
        remote.add("daily", "success", note=note)

        with pytest.raises(AirflowSkipException if skip else AirflowFailException, match="the ID daily"):
            execute(operator, try_number=2)

    @pytest.mark.parametrize("skip", [False, True])
    @pytest.mark.parametrize(
        "kwargs", [{"trigger_run_id": "daily"}, {"logical_date": NOW}], ids=["run-id", "logical-date"]
    )
    def test_own_run_from_before_the_task_was_cleared(self, remote, kwargs, skip):
        operator = make_operator(skip_when_already_exists=skip, **kwargs)
        execute(operator)

        with pytest.raises(AirflowSkipException if skip else AirflowFailException, match="already has a run"):
            execute(operator, try_number=2, max_tries=3)

        assert len(remote.runs) == 1


class TestWaitForCompletion:
    def test_does_not_wait_by_default(self, remote, sleep):
        execute(make_operator())

        assert not remote.get.called
        sleep.assert_not_called()

    def test_waits_for_the_final_state(self, remote, sleep):
        remote.states = ["queued", "running", "running", "success"]

        execute(make_operator(wait_for_completion=True, poke_interval=5))

        assert sleep.call_args_list == [mock.call(5)] * 3

    def test_failed_run_fails_the_task_and_keeps_the_run_id(self, remote):
        remote.states = ["queued", "failed"]
        operator = make_operator(wait_for_completion=True)
        ti = FakeTaskInstance(operator)

        with pytest.raises(RemoteDagRunFailedError, match="finished in the remote Airflow as failed"):
            operator.execute(cast("Context", {"ti": ti}))

        assert ti.xcoms == {"trigger_run_id": next(iter(remote.runs))}

    @pytest.mark.parametrize(
        ("allowed_states", "state", "fails"),
        [
            (["failed"], "failed", False),
            (["success", "failed"], "failed", False),
            (["failed"], "success", True),
        ],
    )
    def test_allowed_states(self, remote, allowed_states, state, fails):
        remote.states = ["queued", state]
        operator = make_operator(wait_for_completion=True, allowed_states=allowed_states)

        if fails:
            with pytest.raises(RemoteDagRunFailedError):
                execute(operator)
        else:
            execute(operator)

    def test_deleted_run_fails_the_task(self, remote, sleep):
        sleep.side_effect = lambda _: remote.runs.clear()

        with pytest.raises(RemoteDagRunFailedError, match="was deleted in the remote Airflow"):
            execute(make_operator(wait_for_completion=True))

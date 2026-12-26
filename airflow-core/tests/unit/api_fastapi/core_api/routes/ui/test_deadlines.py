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

import json
import uuid
from datetime import timedelta
from unittest import mock
from unittest.mock import Mock

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, select, update

from airflow._shared.timezones import timezone
from airflow.api_fastapi.core_api.routes.ui.deadlines import get_dag_deadline_alerts
from airflow.logging.remote import RemoteLogStreamIO
from airflow.models.callback import Callback, CallbackType
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task_group
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import (
    DeadlineAlert as SdkDeadlineAlert,
    DeadlineReference,
    VariableInterval,
)
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import (
    clear_db_callbacks,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_deadline,
    clear_db_deadline_alert,
    clear_db_runs,
    clear_db_serialized_dags,
    clear_db_teams,
    clear_db_triggers,
)
from tests_common.test_utils.team import attach_dag_to_team

pytestmark = pytest.mark.db_test

DAG_ID = "test_deadlines_dag"
DAG_ID_2 = "test_deadlines_dag_2"

# Each run represents a different deadline scenario tested below.
RUN_EMPTY = "run_empty"  # no deadlines
RUN_SINGLE = "run_single"  # 1 deadline, not missed, no alert
RUN_MISSED = "run_missed"  # 1 deadline, missed=True
RUN_ALERT = "run_alert"  # 1 deadline linked to a DeadlineAlert
RUN_MULTI = "run_multi"  # 3 deadlines added out-of-order (ordering test)
RUN_OTHER = "run_other"  # has 1 deadline; used to verify per-run isolation
RUN_DAG2 = "run_dag2"  # belongs to DAG_ID_2, which is used for cross-dag filter tests

ALERT_NAME = "SLA Breach Alert"

_CALLBACK_PATH = "tests.unit.api_fastapi.core_api.routes.ui.test_deadlines._noop_callback"


_CALLBACK_LOG_FILES = [
    (CallbackType.EXECUTOR, "executor_callbacks/{dag_id}/{run_id}/{cb_id}"),
    (CallbackType.TRIGGERER, "triggerer_callbacks/{dag_id}/{run_id}/{cb_id}/callback.log"),
]


async def _noop_callback(**kwargs):
    """No-op callback used to satisfy Deadline creation in tests."""


def _cb() -> AsyncCallback:
    return AsyncCallback(_CALLBACK_PATH)


def _clear_db():
    clear_db_deadline()
    clear_db_deadline_alert()
    # A queued triggerer callback references its trigger.
    clear_db_callbacks()
    clear_db_triggers()
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()
    # attach_dag_to_team commits its bundle and team before yielding, so a run interrupted
    # inside that context manager leaves rows behind that would collide on the next run.
    clear_db_dag_bundles()
    clear_db_teams()


@pytest.fixture(autouse=True)
def setup(dag_maker, session):
    _clear_db()

    with dag_maker(DAG_ID, serialized=True, session=session):
        EmptyOperator(task_id="task")

    # ---- create runs -------------------------------------------------------
    dag_maker.create_dagrun(
        run_id=RUN_EMPTY,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 1),
        triggered_by=DagRunTriggeredByType.TEST,
    )

    run_single = dag_maker.create_dagrun(
        run_id=RUN_SINGLE,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 2),
        triggered_by=DagRunTriggeredByType.TEST,
    )

    run_missed = dag_maker.create_dagrun(
        run_id=RUN_MISSED,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 3),
        triggered_by=DagRunTriggeredByType.TEST,
    )

    run_alert = dag_maker.create_dagrun(
        run_id=RUN_ALERT,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 4),
        triggered_by=DagRunTriggeredByType.TEST,
    )

    run_multi = dag_maker.create_dagrun(
        run_id=RUN_MULTI,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 5),
        triggered_by=DagRunTriggeredByType.TEST,
    )

    run_other = dag_maker.create_dagrun(
        run_id=RUN_OTHER,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 6),
        triggered_by=DagRunTriggeredByType.TEST,
    )

    # ---- deadlines ---------------------------------------------------------

    # run_empty: intentionally no deadlines

    # run_single: one active, non-missed deadline with no alert
    session.add(
        Deadline(
            deadline_time=timezone.datetime(2025, 1, 1, 12, 0, 0),
            callback=_cb(),
            dagrun_id=run_single.id,
            deadline_alert_id=None,
        )
    )

    # run_missed: one missed deadline
    missed_dl = Deadline(
        deadline_time=timezone.datetime(2024, 12, 1),
        callback=_cb(),
        dagrun_id=run_missed.id,
        deadline_alert_id=None,
    )
    missed_dl.missed = True
    session.add(missed_dl)

    # run_alert: one deadline linked to a DeadlineAlert
    serialized_dag = session.scalar(select(SerializedDagModel).where(SerializedDagModel.dag_id == DAG_ID))
    alert = DeadlineAlert(
        serialized_dag_id=serialized_dag.id,
        name=ALERT_NAME,
        reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
        interval=3600.0,
        callback_def={"path": _CALLBACK_PATH},
    )
    session.add(alert)

    session.add(
        DeadlineAlert(
            serialized_dag_id=serialized_dag.id,
            name="Another Alert",
            reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
            interval=3600.0,
            callback_def={"path": _CALLBACK_PATH},
        )
    )

    session.flush()
    session.add(
        Deadline(
            deadline_time=timezone.datetime(2025, 1, 1, 12, 0, 0),
            callback=_cb(),
            dagrun_id=run_alert.id,
            deadline_alert_id=alert.id,
        )
    )

    # run_multi: three deadlines intentionally added in non-chronological order
    for dl_time in [
        timezone.datetime(2025, 3, 1),
        timezone.datetime(2025, 1, 1),
        timezone.datetime(2025, 2, 1),
    ]:
        session.add(
            Deadline(
                deadline_time=dl_time,
                callback=_cb(),
                dagrun_id=run_multi.id,
                deadline_alert_id=None,
            )
        )

    # run_other: one deadline (for isolation verification)
    session.add(
        Deadline(
            deadline_time=timezone.datetime(2025, 6, 1),
            callback=_cb(),
            dagrun_id=run_other.id,
            deadline_alert_id=None,
        )
    )

    # Second DAG with two deadlines (for cross-DAG filter verification)
    with dag_maker(DAG_ID_2, serialized=True, session=session):
        EmptyOperator(task_id="task")

    run_dag2 = dag_maker.create_dagrun(
        run_id=RUN_DAG2,
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2024, 11, 7),
        triggered_by=DagRunTriggeredByType.TEST,
    )
    # Two non-missed deadlines in Jan 2025 (avoids disturbing deadline_time filter tests)
    for dl_time in [timezone.datetime(2025, 1, 10), timezone.datetime(2025, 1, 20)]:
        session.add(
            Deadline(
                deadline_time=dl_time,
                callback=_cb(),
                dagrun_id=run_dag2.id,
                deadline_alert_id=None,
            )
        )

    dag_maker.sync_dagbag_to_db()
    session.commit()
    yield
    _clear_db()


class TestGetDagRunDeadlines:
    """Tests for GET /dags/{dag_id}/dagRuns/{dag_run_id}/deadlines."""

    def test_no_deadlines_returns_empty_list(self, test_client):
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_EMPTY}/deadlines")
        assert response.status_code == 200
        assert response.json() == {"deadlines": [], "total_entries": 0}

    def test_single_deadline_without_alert(self, test_client):
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_SINGLE}/deadlines")
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 1
        deadline1 = data["deadlines"][0]
        assert deadline1["deadline_time"] == "2025-01-01T12:00:00Z"
        assert deadline1["missed"] is False
        assert deadline1["alert_name"] is None
        assert deadline1["alert_id"] is None
        assert deadline1["dag_id"] == DAG_ID
        assert deadline1["dag_run_id"] == RUN_SINGLE
        assert deadline1["callback_type"] == "triggerer"
        assert deadline1["callback_state"] == "scheduled"
        assert deadline1["callback_path"] == _CALLBACK_PATH
        assert deadline1["callback_trigger_id"] is None
        assert "callback_id" in deadline1
        assert "id" in deadline1
        assert "created_at" in deadline1

    def test_running_callback_links_its_trigger(self, test_client, session):
        deadline = session.scalar(
            select(Deadline).join(Deadline.dagrun).where(DagRun.run_id == RUN_SINGLE).limit(1)
        )
        deadline.callback.queue(session=session)
        session.commit()
        trigger_id = deadline.callback.trigger_id
        assert trigger_id is not None

        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_SINGLE}/deadlines")

        assert response.json()["deadlines"][0]["callback_trigger_id"] == trigger_id

    def test_missed_deadline_is_reflected(self, test_client):
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_MISSED}/deadlines")
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 1
        assert data["deadlines"][0]["missed"] is True

    def test_deadline_with_alert_name(self, test_client, session):
        alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == ALERT_NAME))
        with assert_queries_count(4):
            response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_ALERT}/deadlines")
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 1
        dl = data["deadlines"][0]
        assert dl["alert_name"] == ALERT_NAME
        assert dl["alert_id"] == str(alert.id)

    def test_deadlines_ordered_by_deadline_time_ascending(self, test_client):
        with assert_queries_count(4):
            response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_MULTI}/deadlines")
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 3
        returned_times = [d["deadline_time"] for d in data["deadlines"]]
        assert returned_times == sorted(returned_times)

    @pytest.mark.parametrize(
        "order_by",
        ["deadline_time", "id", "created_at", "alert_name", "callback_state"],
        ids=["deadline_time", "id", "created_at", "alert_name", "callback_state"],
    )
    def test_should_response_200_order_by(self, test_client, order_by):
        url = f"/dags/{DAG_ID}/dagRuns/{RUN_MULTI}/deadlines"
        with assert_queries_count(8):
            response_asc = test_client.get(url, params={"order_by": order_by})
            response_desc = test_client.get(url, params={"order_by": f"-{order_by}"})
        assert response_asc.status_code == 200
        assert response_desc.status_code == 200
        ids_asc = [d["id"] for d in response_asc.json()["deadlines"]]
        ids_desc = [d["id"] for d in response_desc.json()["deadlines"]]
        assert ids_desc == list(reversed(ids_asc))

    def test_only_returns_deadlines_for_requested_run(self, test_client):
        """Deadlines belonging to a different run must not appear in the response."""
        # RUN_EMPTY has no deadlines; RUN_OTHER has one — querying RUN_EMPTY must return [].
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_EMPTY}/deadlines")
        assert response.status_code == 200
        assert response.json() == {"deadlines": [], "total_entries": 0}

        # And querying RUN_OTHER returns only its own deadline.
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_OTHER}/deadlines")
        assert response.status_code == 200
        assert response.json()["total_entries"] == 1

    @pytest.mark.parametrize(
        ("dag_id", "run_id"),
        [
            pytest.param("nonexistent_dag", RUN_EMPTY, id="wrong_dag_id"),
            pytest.param(DAG_ID, "nonexistent_run", id="wrong_run_id"),
            pytest.param("nonexistent_dag", "nonexistent_run", id="both_wrong"),
        ],
    )
    def test_should_response_404(self, test_client, dag_id, run_id):
        response = test_client.get(f"/dags/{dag_id}/dagRuns/{run_id}/deadlines")
        assert response.status_code == 404

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_EMPTY}/deadlines")
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_EMPTY}/deadlines")
        assert response.status_code == 403


class TestGetDeadlines:
    """Tests for GET /dags/{dag_id}/dagRuns/{dag_run_id}/deadlines with ~ wildcards."""

    def test_returns_all_deadlines(self, test_client):
        """All deadlines across all DAGs and runs are returned"""
        response = test_client.get("/dags/~/dagRuns/~/deadlines")
        assert response.status_code == 200
        data = response.json()
        # DAG_ID: 7 deadlines (run_single, run_missed, run_alert, 3×run_multi, run_other)
        # DAG_ID_2: 2 deadlines (run_dag2)
        assert data["total_entries"] == 9
        assert len(data["deadlines"]) == 9
        assert {dl["dag_id"] for dl in data["deadlines"]} == {DAG_ID, DAG_ID_2}
        for dl in data["deadlines"]:
            assert "id" in dl
            assert "dag_run_id" in dl
            assert "deadline_time" in dl
            assert "missed" in dl

    def test_filter_by_dag_id(self, test_client):
        """Specifying a dag_id returns only that DAG's deadlines, not other DAGs'."""
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/~/deadlines")
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 7
        for dl in data["deadlines"]:
            assert dl["dag_id"] == DAG_ID

        # Cross-check: the second DAG's deadlines are isolated
        dag2_response = test_client.get(f"/dags/{DAG_ID_2}/dagRuns/~/deadlines")
        assert dag2_response.json()["total_entries"] == 2
        for dl in dag2_response.json()["deadlines"]:
            assert dl["dag_id"] == DAG_ID_2

    def test_filter_missed_true(self, test_client):
        """Only missed deadlines are returned when missed=true."""
        response = test_client.get("/dags/~/dagRuns/~/deadlines", params={"missed": "true"})
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 1
        assert data["deadlines"][0]["missed"] is True

    def test_filter_missed_false(self, test_client):
        """Only non-missed (pending) deadlines are returned when missed=false."""
        response = test_client.get("/dags/~/dagRuns/~/deadlines", params={"missed": "false"})
        assert response.status_code == 200
        data = response.json()
        # DAG_ID non-missed: 6; DAG_ID_2 non-missed: 2
        assert data["total_entries"] == 8
        for dl in data["deadlines"]:
            assert dl["missed"] is False

    def test_filter_deadline_time_gte(self, test_client):
        """deadline_time_gte filters out deadlines before the given time."""
        response = test_client.get(
            "/dags/~/dagRuns/~/deadlines", params={"deadline_time_gte": "2025-02-01T00:00:00Z"}
        )
        assert response.status_code == 200
        data = response.json()
        # Deadline times at/after 2025-02-01: run_multi 2025-02-01, 2025-03-01, run_other 2025-06-01 = 3
        assert data["total_entries"] == 3

    def test_filter_deadline_time_lte(self, test_client):
        """deadline_time_lte filters out deadlines after the given time."""
        response = test_client.get(
            "/dags/~/dagRuns/~/deadlines", params={"deadline_time_lte": "2024-12-31T23:59:59Z"}
        )
        assert response.status_code == 200
        data = response.json()
        # Only run_missed's 2024-12-01 is before 2025
        assert data["total_entries"] == 1

    def test_filter_last_updated_at_gte(self, test_client):
        """last_updated_at_gte filters deadlines updated before the given time."""
        response = test_client.get(
            "/dags/~/dagRuns/~/deadlines", params={"last_updated_at_gte": "2099-01-01T00:00:00Z"}
        )
        assert response.status_code == 200
        assert response.json()["total_entries"] == 0

    def test_filter_last_updated_at_lte(self, test_client):
        """last_updated_at_lte filters deadlines updated after the given time."""
        response = test_client.get(
            "/dags/~/dagRuns/~/deadlines", params={"last_updated_at_lte": "2099-01-01T00:00:00Z"}
        )
        assert response.status_code == 200
        assert response.json()["total_entries"] == 9

    def test_ordered_by_deadline_time_ascending_by_default(self, test_client):
        """Deadlines are ordered by deadline_time ascending by default."""
        response = test_client.get("/dags/~/dagRuns/~/deadlines")
        assert response.status_code == 200
        times = [dl["deadline_time"] for dl in response.json()["deadlines"]]
        assert times == sorted(times)

    def test_pagination(self, test_client):
        """limit and offset work correctly."""
        all_resp = test_client.get("/dags/~/dagRuns/~/deadlines")
        all_ids = [dl["id"] for dl in all_resp.json()["deadlines"]]

        page1 = test_client.get("/dags/~/dagRuns/~/deadlines", params={"limit": 3, "offset": 0}).json()[
            "deadlines"
        ]
        page2 = test_client.get("/dags/~/dagRuns/~/deadlines", params={"limit": 3, "offset": 3}).json()[
            "deadlines"
        ]

        assert [dl["id"] for dl in page1] == all_ids[:3]
        assert [dl["id"] for dl in page2] == all_ids[3:6]

    def test_alert_name_present_when_linked(self, test_client, session):
        """Deadlines linked to a DeadlineAlert include both alert_name and alert_id."""
        alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == ALERT_NAME))
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/~/deadlines")
        assert response.status_code == 200
        deadlines = response.json()["deadlines"]
        linked = [dl for dl in deadlines if dl["alert_name"] is not None]
        assert len(linked) == 1
        assert linked[0]["alert_name"] == ALERT_NAME
        assert linked[0]["alert_id"] == str(alert.id)
        # Unlinked deadlines must have null alert_id
        unlinked = [dl for dl in deadlines if dl["alert_name"] is None]
        assert all(dl["alert_id"] is None for dl in unlinked)

    @pytest.mark.parametrize(
        ("multi_team", "expected_team_name", "expected_queries"),
        [
            pytest.param("True", "team-deadlines", 4, id="multi_team_enabled"),
            pytest.param("False", None, 3, id="multi_team_disabled"),
        ],
    )
    def test_team_name_only_exposed_in_multi_team_mode(
        self, test_client, session, multi_team, expected_team_name, expected_queries
    ):
        with (
            conf_vars({("core", "multi_team"): multi_team}),
            attach_dag_to_team(
                session, DAG_ID, bundle_name="team-bundle-deadlines", team_name="team-deadlines"
            ),
        ):
            with assert_queries_count(expected_queries):
                response = test_client.get("/dags/~/dagRuns/~/deadlines")
            assert response.status_code == 200
            teams_by_dag = {dl["dag_id"]: dl["team_name"] for dl in response.json()["deadlines"]}
            assert teams_by_dag == {DAG_ID: expected_team_name, DAG_ID_2: None}

    @conf_vars({("core", "multi_team"): "True"})
    def test_should_not_query_on_event_loop(self, test_client, session, event_loop_queries):
        """Nothing is queried while the response is serialized on the event loop."""
        with attach_dag_to_team(
            session, DAG_ID, bundle_name="team-bundle-deadline-loop", team_name="team-deadline-loop"
        ):
            response = test_client.get("/dags/~/dagRuns/~/deadlines")
            assert response.status_code == 200
            teams_by_dag = {dl["dag_id"]: dl["team_name"] for dl in response.json()["deadlines"]}
            assert teams_by_dag == {DAG_ID: "team-deadline-loop", DAG_ID_2: None}
        assert event_loop_queries == []

    @conf_vars({("core", "multi_team"): "True"})
    def test_filter_by_team(self, test_client, session):
        with attach_dag_to_team(
            session, DAG_ID, bundle_name="team-bundle-deadline-filter", team_name="team-deadline-filter"
        ):
            with assert_queries_count(4):
                response = test_client.get(
                    "/dags/~/dagRuns/~/deadlines", params={"teams": ["team-deadline-filter"]}
                )
            assert response.status_code == 200
            data = response.json()
            assert data["total_entries"] == 7
            assert {dl["dag_id"] for dl in data["deadlines"]} == {DAG_ID}

            # A team with no Dags returns nothing.
            response = test_client.get("/dags/~/dagRuns/~/deadlines", params={"teams": ["unknown-team"]})
            assert response.status_code == 200
            assert response.json()["total_entries"] == 0

    def test_filter_nonexistent_dag_returns_empty(self, test_client):
        """Filtering by a dag_id that doesn't exist returns an empty list."""
        response = test_client.get("/dags/nonexistent_dag/dagRuns/~/deadlines")
        assert response.status_code == 200
        assert response.json() == {"deadlines": [], "total_entries": 0}

    def test_dag_run_id_without_dag_id_returns_400(self, test_client):
        """Specifying a concrete dag_run_id with dag_id=~ is a bad request."""
        response = test_client.get(f"/dags/~/dagRuns/{RUN_SINGLE}/deadlines")
        assert response.status_code == 400

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags/~/dagRuns/~/deadlines")
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags/~/dagRuns/~/deadlines")
        assert response.status_code == 403


class TestGetDagDeadlineAlerts:
    """Tests for GET /dags/{dag_id}/deadlineAlerts."""

    def test_limits_serialized_dag_lookup(self):
        session = Mock()
        session.scalar.return_value = None

        with pytest.raises(HTTPException, match=f"Dag with id {DAG_ID} was not found"):
            get_dag_deadline_alerts(
                DAG_ID,
                session,
                limit=100,
                offset=0,
                order_by=Mock(),
                name_pattern=None,
            )

        statement = session.scalar.call_args.args[0]
        assert "LIMIT 1" in str(statement.compile(compile_kwargs={"literal_binds": True}))

    def test_returns_deadline_alerts_for_dag(self, test_client):
        """Returns all deadline alerts defined on the DAG."""
        response = test_client.get(f"/dags/{DAG_ID}/deadlineAlerts")
        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 2
        assert len(data["deadline_alerts"]) == 2

    def test_alert_response_fields(self, test_client):
        """Alert response includes expected fields with correct values."""
        response = test_client.get(f"/dags/{DAG_ID}/deadlineAlerts")

        assert response.status_code == 200

        data = response.json()
        alert = next(alert for alert in data["deadline_alerts"] if alert["name"] == ALERT_NAME)

        assert alert["name"] == ALERT_NAME
        assert alert["interval"] == 3600.0
        assert alert["reference_type"] == "DagRunQueuedAtDeadline"
        assert alert["is_task_alert"] is False
        assert "id" in alert
        assert "created_at" in alert

    @pytest.mark.parametrize(
        ("params", "expected_alerts"),
        [
            pytest.param(
                {"name_pattern": ALERT_NAME},
                [ALERT_NAME],
                id="matching_name",
            ),
            pytest.param(
                {"name_pattern": "Another"},
                ["Another Alert"],
                id="matching_substring",
            ),
            pytest.param(
                {"name_pattern": "Alert"},
                [ALERT_NAME, "Another Alert"],
                id="matching_multiple_alerts",
            ),
            pytest.param(
                {"name_pattern": "does-not-exist"},
                [],
                id="no_match",
            ),
        ],
    )
    def test_filter_by_name_pattern(self, test_client, params, expected_alerts):
        """Filtering by name pattern returns matching DeadlineAlerts."""
        response = test_client.get(
            f"/dags/{DAG_ID}/deadlineAlerts",
            params=params,
        )

        assert response.status_code == 200

        data = response.json()

        assert data["total_entries"] == len(expected_alerts)
        assert sorted(alert["name"] for alert in data["deadline_alerts"]) == sorted(expected_alerts)

    def test_dag_with_no_alerts_returns_empty_list(self, test_client, dag_maker, session):
        """A DAG with no deadline alerts returns an empty list."""
        with dag_maker("dag_no_alerts", serialized=True, session=session):
            EmptyOperator(task_id="task")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get("/dags/dag_no_alerts/deadlineAlerts")
        assert response.status_code == 200
        assert response.json() == {"deadline_alerts": [], "total_entries": 0}

    def test_should_response_404_for_nonexistent_dag(self, test_client):
        response = test_client.get("/dags/nonexistent_dag/deadlineAlerts")
        assert response.status_code == 404

    def _make_two_versions_with_alerts(self, dag_maker, session):
        """Seed a Dag with two serialized versions, each carrying a distinct alert."""
        dag_id = "dag_versioned_alerts"
        with dag_maker(dag_id, serialized=True, session=session):
            EmptyOperator(task_id="task")
        dag_maker.sync_dagbag_to_db()
        # A structural change forces a new serialized version.
        with dag_maker(dag_id, serialized=True, session=session):
            EmptyOperator(task_id="task")
            EmptyOperator(task_id="task2")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        rows = session.execute(
            select(SerializedDagModel, DagVersion.version_number)
            .join(DagVersion, SerializedDagModel.dag_version_id == DagVersion.id)
            .where(SerializedDagModel.dag_id == dag_id)
        ).all()
        serdag_by_version = {version_number: serdag for serdag, version_number in rows}
        for version_number, serdag in serdag_by_version.items():
            session.add(
                DeadlineAlert(
                    serialized_dag_id=serdag.id,
                    name=f"v{version_number}_alert",
                    reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
                    interval=3600.0,
                    callback_def={"path": _CALLBACK_PATH},
                )
            )
        session.commit()
        return dag_id

    @pytest.mark.parametrize(
        ("params", "expected_alerts"),
        [
            pytest.param({}, ["v2_alert"], id="default_returns_latest_version"),
            pytest.param({"version_number": 1}, ["v1_alert"], id="older_version"),
            pytest.param({"version_number": 2}, ["v2_alert"], id="latest_version"),
            pytest.param(
                {"version_number": 1, "name_pattern": "v1_alert"},
                ["v1_alert"],
                id="version_1_matching_name",
            ),
            pytest.param(
                {"version_number": 1, "name_pattern": "v2_alert"},
                [],
                id="version_1_non_matching_name",
            ),
        ],
    )
    def test_version_number_scopes_alerts(self, test_client, dag_maker, session, params, expected_alerts):
        dag_id = self._make_two_versions_with_alerts(dag_maker, session)
        response = test_client.get(f"/dags/{dag_id}/deadlineAlerts", params=params)
        assert response.status_code == 200
        data = response.json()
        assert [alert["name"] for alert in data["deadline_alerts"]] == expected_alerts

    def test_unknown_version_number_returns_404(self, test_client, dag_maker, session):
        dag_id = self._make_two_versions_with_alerts(dag_maker, session)
        response = test_client.get(f"/dags/{dag_id}/deadlineAlerts", params={"version_number": 999})
        assert response.status_code == 404
        assert response.json()["detail"] == f"Dag with id {dag_id} and version number 999 was not found"

    @pytest.mark.parametrize("order_by", ["interval", "-interval"])
    def test_order_by_interval_is_rejected(self, test_client, order_by):
        """``interval`` is a serialized-JSON column (timedelta/VariableInterval dict), so DB-level
        ordering by it is meaningless (sorts by JSON structure, not duration). It must NOT be an
        allowed sort key — the endpoint should reject it with a 400 rather than silently returning
        an arbitrarily-ordered list.
        """
        response = test_client.get(f"/dags/{DAG_ID}/deadlineAlerts", params={"order_by": order_by})
        assert response.status_code == 400
        assert "interval" in response.json()["detail"]

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG_ID}/deadlineAlerts")
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG_ID}/deadlineAlerts")
        assert response.status_code == 403


TASK_DAG_ID = "test_task_deadlines_dag"
TASK_RUN_ID = "run_task_deadlines"


def _task_alert(name: str | None = None) -> SdkDeadlineAlert:
    return SdkDeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=5),
        callback=_cb(),
        name=name,
    )


class TestTaskDeadlines:
    """Task deadlines and task alerts on the deadline endpoints."""

    @pytest.fixture
    def task_dag(self, dag_maker, session):
        with dag_maker(TASK_DAG_ID, serialized=True, session=session):
            EmptyOperator(task_id="plain", deadline=_task_alert("plain_alert"))
            EmptyOperator.partial(task_id="mapped", deadline=_task_alert()).expand_kwargs([{}, {}])
            EmptyOperator(task_id="no_deadline")
        sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
        # Load the stored Dag afresh; dag_maker's copy still has the alert definitions.
        session.expunge(SerializedDagModel.get(dag_maker.dag.dag_id, session=session))
        dag_maker.serialized_model = SerializedDagModel.get(dag_maker.dag.dag_id, session=session)
        dag_run = dag_maker.create_dagrun(
            run_id=TASK_RUN_ID,
            state=DagRunState.RUNNING,
            run_type=DagRunType.MANUAL,
            logical_date=timezone.datetime(2024, 12, 1),
            triggered_by=DagRunTriggeredByType.TEST,
        )
        # The literal list expands the mapped task when the run is created.
        assert session.scalars(
            select(TaskInstance.map_index).where(
                TaskInstance.run_id == TASK_RUN_ID, TaskInstance.task_id == "mapped"
            )
        ).all() == [0, 1]
        # Keep only the deadlines added below.
        session.execute(delete(Deadline).where(Deadline.dagrun_id == dag_run.id))
        session.add(
            DeadlineAlert(
                serialized_dag_id=session.scalar(
                    select(SerializedDagModel.id).where(SerializedDagModel.dag_id == TASK_DAG_ID)
                ),
                name="dag_alert",
                reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
                interval=3600.0,
                callback_def={"path": _CALLBACK_PATH},
            )
        )
        for task_id, map_index in ((None, None), ("plain", None), ("mapped", None), ("mapped", 1)):
            session.add(
                Deadline(
                    deadline_time=timezone.datetime(2024, 12, 1, 1),
                    callback=_cb(),
                    dagrun_id=dag_run.id,
                    deadline_alert_id=None,
                    task_id=task_id,
                    map_index=map_index,
                )
            )
        session.commit()

    @pytest.mark.usefixtures("task_dag")
    def test_deadlines_name_their_task(self, test_client):
        response = test_client.get(f"/dags/{TASK_DAG_ID}/dagRuns/{TASK_RUN_ID}/deadlines")

        assert response.status_code == 200
        assert {
            (deadline["task_id"], deadline["map_index"], deadline["task_is_mapped"])
            for deadline in response.json()["deadlines"]
        } == {
            (None, None, None),
            ("mapped", 1, True),
            ("mapped", None, True),
            ("plain", None, False),
        }

    @pytest.mark.usefixtures("task_dag")
    def test_task_deadlines_end_when_their_task_instances_end(self, test_client, session):
        for task_id, map_index, state, end_date in (
            ("plain", -1, TaskInstanceState.SUCCESS, timezone.datetime(2024, 12, 1, 1, 30)),
            ("mapped", 0, TaskInstanceState.RUNNING, None),
            ("mapped", 1, TaskInstanceState.FAILED, timezone.datetime(2024, 12, 1, 1, 20)),
        ):
            session.execute(
                update(TaskInstance)
                .where(
                    TaskInstance.run_id == TASK_RUN_ID,
                    TaskInstance.task_id == task_id,
                    TaskInstance.map_index == map_index,
                )
                .values(state=state, end_date=end_date)
            )
        session.execute(
            update(DagRun)
            .where(DagRun.run_id == TASK_RUN_ID)
            .values(state=DagRunState.FAILED, end_date=timezone.datetime(2024, 12, 1, 2))
        )
        session.commit()

        response = test_client.get(f"/dags/{TASK_DAG_ID}/dagRuns/{TASK_RUN_ID}/deadlines")

        assert response.status_code == 200
        assert {
            (deadline["task_id"], deadline["map_index"], deadline["task_end_date"])
            for deadline in response.json()["deadlines"]
        } == {
            (None, None, None),
            ("mapped", 1, "2024-12-01T01:20:00Z"),
            ("mapped", None, None),
            ("plain", None, "2024-12-01T01:30:00Z"),
        }

    def test_looped_task_deadline_is_not_mapped(self, test_client, dag_maker, session):
        @task_group
        def looped():
            EmptyOperator(task_id="step", deadline=_task_alert())

        with dag_maker("test_looped_task_deadline", serialized=True, session=session):
            looped.loop(max_iterations=1)
        dag_run = dag_maker.create_dagrun(
            run_id=TASK_RUN_ID,
            state=DagRunState.RUNNING,
            run_type=DagRunType.MANUAL,
            logical_date=timezone.datetime(2024, 12, 1),
            triggered_by=DagRunTriggeredByType.TEST,
        )
        # A task inside a loop stores its iteration in the same column a mapped task stores its index in.
        region_indexes = session.scalars(
            select(TaskInstance.region_index).where(
                TaskInstance.dag_id == "test_looped_task_deadline", TaskInstance.task_id == "looped.step"
            )
        ).all()
        assert region_indexes
        assert all(region_index >= 0 for region_index in region_indexes)
        session.execute(delete(Deadline).where(Deadline.dagrun_id == dag_run.id))
        session.add(
            Deadline(
                deadline_time=timezone.datetime(2024, 12, 1, 1),
                callback=_cb(),
                dagrun_id=dag_run.id,
                deadline_alert_id=None,
                task_id="looped.step",
            )
        )
        session.commit()

        response = test_client.get(f"/dags/test_looped_task_deadline/dagRuns/{TASK_RUN_ID}/deadlines")

        assert response.status_code == 200
        assert [
            (deadline["task_id"], deadline["task_is_mapped"]) for deadline in response.json()["deadlines"]
        ] == [("looped.step", False)]

    @pytest.mark.usefixtures("task_dag")
    def test_alerts_include_task_alerts(self, test_client):
        response = test_client.get(f"/dags/{TASK_DAG_ID}/deadlineAlerts")

        assert response.status_code == 200
        data = response.json()
        assert data["total_entries"] == 3
        assert sorted(
            (str(alert["name"]), alert["reference_type"], alert["interval"])
            for alert in data["deadline_alerts"]
        ) == [
            ("None", "DagRunQueuedAtDeadline", 300.0),
            ("dag_alert", "DagRunQueuedAtDeadline", 3600.0),
            ("plain_alert", "DagRunQueuedAtDeadline", 300.0),
        ]
        assert all(alert["id"] for alert in data["deadline_alerts"])

    def test_alerts_tell_task_alerts_apart(self, test_client, dag_maker, session):
        dag_id = "test_task_alerts"
        with dag_maker(
            dag_id,
            serialized=True,
            session=session,
            deadline=_task_alert("dag_alert"),
            default_args={"deadline": _task_alert("shared_alert")},
        ):
            EmptyOperator(task_id="b")
            EmptyOperator(task_id="a")
            EmptyOperator(task_id="own", deadline=_task_alert("own_alert"))
        sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/deadlineAlerts")

        assert response.status_code == 200
        # Tasks with the same alert share it, so the Dag has three alerts.
        assert sorted(
            (alert["name"], alert["is_task_alert"]) for alert in response.json()["deadline_alerts"]
        ) == [("dag_alert", False), ("own_alert", True), ("shared_alert", True)]

    @pytest.mark.usefixtures("task_dag")
    def test_task_deadline_names_its_alert(self, test_client, session):
        alert_id = session.scalar(select(DeadlineAlert.id).where(DeadlineAlert.name == "plain_alert"))
        session.execute(
            update(Deadline).where(Deadline.task_id == "plain").values(deadline_alert_id=alert_id)
        )
        session.commit()

        response = test_client.get(f"/dags/{TASK_DAG_ID}/dagRuns/{TASK_RUN_ID}/deadlines")

        assert response.status_code == 200
        (deadline,) = (d for d in response.json()["deadlines"] if d["task_id"] == "plain")
        assert (deadline["alert_id"], deadline["alert_name"]) == (str(alert_id), "plain_alert")

    @pytest.mark.usefixtures("task_dag")
    @pytest.mark.parametrize(
        ("params", "expected"),
        [
            pytest.param({"name_pattern": "alert"}, {"dag_alert", "plain_alert"}, id="name_pattern"),
            pytest.param({"name_pattern": "PLAIN|dag_"}, {"dag_alert", "plain_alert"}, id="name_pattern_or"),
            pytest.param({"name_pattern": "plain%al_rt"}, {"plain_alert"}, id="name_pattern_wildcards"),
        ],
    )
    def test_alerts_filter_task_alerts(self, test_client, params, expected):
        response = test_client.get(f"/dags/{TASK_DAG_ID}/deadlineAlerts", params=params)

        assert response.status_code == 200
        assert {alert["name"] for alert in response.json()["deadline_alerts"]} == expected


class TestDeadlineAlertsIntervalSerialization:
    """Regression tests for the ``interval`` column shape on the deadlineAlerts endpoint.

    ``DeadlineAlert.interval`` is a JSON column that, in production, holds the
    Airflow-*serialized* interval — ``encode_deadline_alert`` stores
    ``serialize(self.interval)``, not a plain number. A fixed ``timedelta`` becomes
    ``{"__classname__": "datetime.timedelta", "__version__": 2, "__data__": <seconds>}``
    and a dynamic ``VariableInterval`` becomes
    ``{"__classname__": ".../VariableInterval", "__data__": {"key": ...}}``.

    The response model originally typed ``interval`` as a bare ``float``, so Pydantic
    raised on that dict and the endpoint returned 500 — which broke the run-page
    ``DeadlineStatus`` badge. The existing fixtures masked this by seeding a bare float
    (``interval=3600.0``), a value the real creation path never produces. These tests
    seed the realistic serialized forms.
    """

    @pytest.fixture
    def dag_with_serialized_intervals(self, dag_maker, session):
        from airflow.sdk.serde import serialize

        dag_id = "dag_serialized_interval"
        with dag_maker(dag_id, serialized=True, session=session):
            EmptyOperator(task_id="task")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        serialized_dag = session.scalar(select(SerializedDagModel).where(SerializedDagModel.dag_id == dag_id))
        # Fixed interval: stored as the serialized timedelta dict, exactly as
        # encode_deadline_alert would persist it.
        session.add(
            DeadlineAlert(
                serialized_dag_id=serialized_dag.id,
                name="fixed_interval_alert",
                reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
                interval=serialize(timedelta(seconds=300)),
                callback_def={"path": _CALLBACK_PATH},
            )
        )
        # Dynamic interval: a VariableInterval serializes to a dict with no fixed
        # seconds — the value is only resolved at scheduler evaluation time.
        session.add(
            DeadlineAlert(
                serialized_dag_id=serialized_dag.id,
                name="dynamic_interval_alert",
                reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
                interval=serialize(VariableInterval("deadline_seconds")),
                callback_def={"path": _CALLBACK_PATH},
            )
        )
        session.commit()
        return dag_id

    def test_serialized_timedelta_interval_does_not_500(self, test_client, dag_with_serialized_intervals):
        """A fixed timedelta interval is coerced to its seconds value (not a 500)."""
        response = test_client.get(f"/dags/{dag_with_serialized_intervals}/deadlineAlerts")
        assert response.status_code == 200
        alerts = {a["name"]: a for a in response.json()["deadline_alerts"]}
        assert alerts["fixed_interval_alert"]["interval"] == 300.0

    def test_dynamic_variable_interval_serializes_as_null(self, test_client, dag_with_serialized_intervals):
        """A dynamic VariableInterval has no fixed seconds, so interval is null (not a 500)."""
        response = test_client.get(f"/dags/{dag_with_serialized_intervals}/deadlineAlerts")
        assert response.status_code == 200
        alerts = {a["name"]: a for a in response.json()["deadline_alerts"]}
        assert alerts["dynamic_interval_alert"]["interval"] is None


class TestGetCallbackLogs:
    """Tests for GET /dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs."""

    @pytest.fixture
    def missed_callback_id(self, session):
        deadline = session.scalar(select(Deadline).join(Deadline.dagrun).where(DagRun.run_id == RUN_MISSED))
        return str(deadline.callback_id)

    @pytest.fixture
    def set_callback_type(self, session, missed_callback_id):
        def _set(callback_type: CallbackType) -> None:
            session.execute(
                update(Callback)
                .where(Callback.id == uuid.UUID(missed_callback_id))
                .values(type=callback_type)
            )
            session.commit()

        return _set

    @pytest.mark.parametrize("accept", ["application/json", "application/x-ndjson"])
    @pytest.mark.parametrize(
        ("callback_type", "log_file"), _CALLBACK_LOG_FILES, ids=["executor", "triggerer"]
    )
    def test_returns_logs_from_local_storage(
        self, test_client, missed_callback_id, set_callback_type, tmp_path, accept, callback_type, log_file
    ):
        set_callback_type(callback_type)
        log_path = tmp_path / log_file.format(dag_id=DAG_ID, run_id=RUN_MISSED, cb_id=missed_callback_id)
        log_path.parent.mkdir(parents=True)
        log_path.write_text("callback ran\n")

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            response = test_client.get(
                f"/dags/{DAG_ID}/dagRuns/{RUN_MISSED}/callbacks/{missed_callback_id}/logs",
                headers={"Accept": accept},
            )
        assert response.status_code == 200
        assert response.headers["content-type"].startswith(accept)
        if accept == "application/x-ndjson":
            entries = [json.loads(line) for line in response.text.splitlines() if line]
        else:
            entries = response.json()["content"]
        assert "callback ran" in [entry["event"] for entry in entries]

    @pytest.mark.parametrize(
        ("callback_type", "log_file"), _CALLBACK_LOG_FILES, ids=["executor", "triggerer"]
    )
    @mock.patch("airflow.logging_config.get_remote_task_log")
    def test_reads_remote_log_at_the_path_for_the_callback_type(
        self,
        mock_get_remote_task_log,
        test_client,
        missed_callback_id,
        set_callback_type,
        callback_type,
        log_file,
    ):
        # Like CloudWatch, the remote IO returns a lazy stream for any path, even one that has no log.
        def lines(relative_path):
            yield json.dumps({"event": f"remote log at {relative_path}"}) + "\n"

        remote_io = mock.create_autospec(RemoteLogStreamIO, instance=True)
        remote_io.stream.side_effect = lambda relative_path, ti: ([relative_path], [lines(relative_path)])
        mock_get_remote_task_log.return_value = remote_io
        set_callback_type(callback_type)

        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_MISSED}/callbacks/{missed_callback_id}/logs")

        assert response.status_code == 200
        expected_path = log_file.format(dag_id=DAG_ID, run_id=RUN_MISSED, cb_id=missed_callback_id)
        remote_io.stream.assert_called_once_with(expected_path, None)
        assert f"remote log at {expected_path}" in [entry["event"] for entry in response.json()["content"]]

    @pytest.mark.parametrize(
        ("run_id", "known_callback"),
        [(RUN_MISSED, False), (RUN_SINGLE, True)],
        ids=["unknown_callback", "callback_of_other_run"],
    )
    def test_should_response_404(self, test_client, missed_callback_id, run_id, known_callback):
        callback_id = missed_callback_id if known_callback else uuid.uuid4()
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{run_id}/callbacks/{callback_id}/logs")
        assert response.status_code == 404

    # HTTP clients normalize away a literal "..", so only encoded or otherwise unsafe values reach the check.
    @pytest.mark.parametrize("bad_run_id", ["%2e%2e", "..%5c..%5cetc", "run%20id"])
    def test_path_traversal_in_dag_run_id_returns_400(self, test_client, missed_callback_id, bad_run_id):
        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{bad_run_id}/callbacks/{missed_callback_id}/logs")
        assert response.status_code == 400

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(
            f"/dags/{DAG_ID}/dagRuns/{RUN_MISSED}/callbacks/{uuid.uuid4()}/logs"
        )
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(
            f"/dags/{DAG_ID}/dagRuns/{RUN_MISSED}/callbacks/{uuid.uuid4()}/logs"
        )
        assert response.status_code == 403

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
from datetime import timedelta
from unittest import mock

import pendulum
import pytest
from sqlalchemy import update

from airflow.api_fastapi.core_api.datamodels.ui.time_schedule import TimeScheduleItem
from airflow.models.dag import DagModel
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.db import clear_db_dags, clear_db_runs, clear_db_serialized_dags

pytestmark = pytest.mark.db_test


@pytest.fixture(autouse=True, scope="module")
def examples_dag_bag():
    return DBDagBag()


@pytest.fixture(autouse=True)
def clean_database():
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()
    yield
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()


@pytest.fixture
def time_schedule_dags(dag_maker, session):
    start = pendulum.parse("2026-08-03T09:00:00Z")
    dag_specs = [
        ("scheduled_tagged", "@daily", ["selected"], DagRunState.SUCCESS),
        ("scheduled_other", "@daily", ["other"], DagRunState.FAILED),
        ("manual_tagged", None, ["selected"], DagRunState.SUCCESS),
    ]

    for dag_id, schedule, tags, state in dag_specs:
        with dag_maker(dag_id=dag_id, schedule=schedule, serialized=True, session=session, tags=tags):
            pass
        dag_run = dag_maker.create_dagrun(
            run_id=f"run-{dag_id}",
            run_type=DagRunType.SCHEDULED if schedule else DagRunType.MANUAL,
            state=state,
            logical_date=start,
            run_after=start,
            start_date=start,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        dag_run.end_date = start + timedelta(minutes=10)

    dag_maker.sync_dagbag_to_db()
    session.flush()


def _get_stream_items(response) -> list[dict]:
    return [item for line in response.text.splitlines() for item in json.loads(line)["items"]]


@pytest.mark.usefixtures("time_schedule_dags")
def test_time_schedule_filters_dags_and_runs_on_the_server(test_client):
    response = test_client.get(
        "/time-schedule",
        params=[
            ("tags", "selected"),
            ("run_type", "scheduled"),
            ("state", "success"),
        ],
    )

    assert response.status_code == 200
    items = _get_stream_items(response)
    assert {item["dag_id"] for item in items} == {"scheduled_tagged"}
    assert items[0]["dag_run_id"] == "run-scheduled_tagged"


@pytest.mark.usefixtures("time_schedule_dags")
def test_time_schedule_includes_unscheduled_dags_by_default(test_client):
    response = test_client.get("/time-schedule", params={"tags": "selected"})

    assert response.status_code == 200
    assert {item["dag_id"] for item in _get_stream_items(response)} == {
        "manual_tagged",
        "scheduled_tagged",
    }


@pytest.mark.parametrize(
    ("paused", "expected_dag_ids"),
    [(True, {"scheduled_tagged"}), (False, {"scheduled_other", "manual_tagged"})],
)
@pytest.mark.usefixtures("time_schedule_dags")
def test_time_schedule_filters_paused_dags(test_client, session, paused, expected_dag_ids):
    session.execute(update(DagModel).values(is_paused=False))
    session.execute(update(DagModel).where(DagModel.dag_id == "scheduled_tagged").values(is_paused=True))
    session.commit()

    response = test_client.get("/time-schedule", params={"paused": str(paused).lower()})

    assert response.status_code == 200
    assert {item["dag_id"] for item in _get_stream_items(response)} == expected_dag_ids


def test_time_schedule_returns_an_empty_stream_when_there_are_no_dag_runs(test_client, dag_maker, session):
    with dag_maker(dag_id="without_runs", schedule="@daily", serialized=True, session=session):
        pass
    dag_maker.sync_dagbag_to_db()
    session.execute(update(DagModel).values(next_dagrun_create_after=pendulum.parse("2026-08-03T09:00:00Z")))
    session.commit()

    response = test_client.get("/time-schedule")

    assert response.status_code == 200
    assert json.loads(response.text) == {"type": "complete", "items": [], "is_truncated": False}


@pytest.mark.usefixtures("time_schedule_dags")
@pytest.mark.parametrize("limit", [1, 2, 3])
@mock.patch("airflow.api_fastapi.core_api.routes.ui.time_schedule._RUN_BATCH_SIZE", 1)
def test_time_schedule_bounds_dags_by_selected_run_count(test_client, session, limit):
    session.execute(
        update(DagRun)
        .where(DagRun.dag_id == "scheduled_tagged")
        .values(run_after=pendulum.parse("2026-08-04T09:00:00Z"))
    )
    session.commit()

    response = test_client.get("/time-schedule", params={"limit": limit})

    assert response.status_code == 200
    batches = [json.loads(line) for line in response.text.splitlines()]
    items = _get_stream_items(response)
    assert [batch["type"] for batch in batches] == ["batch"] * limit + ["complete"]
    assert batches[-1]["is_truncated"] is (limit < 3)
    expected = ["scheduled_tagged", "manual_tagged", "scheduled_other"]
    assert [item["dag_id"] for item in items] == expected[:limit]


@pytest.mark.usefixtures("time_schedule_dags")
def test_time_schedule_does_not_add_dags_excluded_by_run_filters(test_client):
    response = test_client.get("/time-schedule", params={"state": "queued"})

    assert response.status_code == 200
    assert json.loads(response.text) == {"type": "complete", "items": [], "is_truncated": False}


def test_time_schedule_returns_an_empty_stream_when_there_are_no_dags(test_client):
    response = test_client.get("/time-schedule")

    assert response.status_code == 200
    assert json.loads(response.text) == {"type": "complete", "items": [], "is_truncated": False}


@pytest.mark.parametrize("limit", [0, 5001])
def test_time_schedule_rejects_unbounded_requests(test_client, limit):
    response = test_client.get("/time-schedule", params={"limit": limit})

    assert response.status_code == 422


@pytest.mark.usefixtures("time_schedule_dags")
@mock.patch("airflow.api_fastapi.core_api.routes.ui.time_schedule._RUN_BATCH_SIZE", 1)
@mock.patch("airflow.api_fastapi.core_api.routes.ui.time_schedule._build_run_item", autospec=True)
def test_time_schedule_reports_partial_stream(build_item, test_client):
    build_item.side_effect = [
        TimeScheduleItem(
            dag_id="example",
            dag_run_id="first",
            duration_ms=0,
            end_date=None,
            dag_display_name="example",
            start_date=pendulum.parse("2026-08-03T09:00:00Z"),
            state=DagRunState.SUCCESS,
        ),
        RuntimeError("internal details"),
    ]
    response = test_client.get("/time-schedule")
    assert [json.loads(line)["type"] for line in response.text.splitlines()] == ["batch", "error"]
    assert "internal details" not in response.text


@pytest.mark.parametrize(
    ("limit", "truncated"), [(2, True), (5, True), (25, True), (26, False), (200, False)]
)
@mock.patch("airflow.api_fastapi.core_api.routes.ui.time_schedule._RUN_BATCH_SIZE", 2)
def test_time_schedule_shares_limit_across_dags(test_client, dag_maker, session, limit, truncated):
    start = pendulum.parse("2026-08-03T09:00:00Z")
    for dag_id, hours in [("daily", [0]), ("hourly", [2, 1]), ("busy", range(25, 2, -1))]:
        with dag_maker(dag_id=dag_id, schedule="@daily", serialized=True, session=session):
            pass
        for hour in hours:
            date = start + timedelta(hours=hour)
            dag_maker.create_dagrun(
                run_id=f"run-{hour}",
                logical_date=date,
                run_after=date,
                start_date=date,
                state=DagRunState.SUCCESS,
                triggered_by=DagRunTriggeredByType.TEST,
            )
    dag_maker.sync_dagbag_to_db()
    session.flush()

    response = test_client.get("/time-schedule", params={"limit": limit})
    items = _get_stream_items(response)
    expected_hours = [25, 2, 0, 24, 1, *range(23, 2, -1)]
    assert [item["dag_run_id"] for item in items] == [f"run-{hour}" for hour in expected_hours[:limit]]
    assert json.loads(response.text.splitlines()[-1])["is_truncated"] is truncated

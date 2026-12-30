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

from datetime import timedelta
from operator import attrgetter
from unittest.mock import ANY

import pendulum
import pytest
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from airflow._shared.timezones import timezone
from airflow.models.dagbag import DBDagBag
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.db import clear_db_assets, clear_db_dags, clear_db_runs, clear_db_serialized_dags
from tests_common.test_utils.mock_operators import MockOperator

pytestmark = pytest.mark.db_test

DAG_ID = "test_gantt_dag"
DAG_ID_2 = "test_gantt_dag_2"
DAG_ID_3 = "test_gantt_dag_3"
TASK_ID = "task"
TASK_ID_2 = "task2"
TASK_ID_3 = "task3"
TASK_DISPLAY_NAME = "task_display_name"
TASK_DISPLAY_NAME_2 = "task2_display_name"
TASK_DISPLAY_NAME_3 = "task3_display_name"
MAPPED_TASK_ID = "mapped_task"

GANTT_TASK_1 = {
    "loop_iteration": None,
    "id": ANY,
    "map_index": -1,
    "task_id": "task",
    "task_display_name": TASK_DISPLAY_NAME,
    "try_number": 1,
    "state": "success",
    "scheduled_dttm": "2024-11-30T09:50:00Z",
    "queued_dttm": "2024-11-30T09:55:00Z",
    "start_date": "2024-11-30T10:00:00Z",
    "end_date": "2024-11-30T10:05:00Z",
    "is_group": False,
    "is_mapped": False,
}

GANTT_TASK_2 = {
    "loop_iteration": None,
    "id": ANY,
    "map_index": -1,
    "task_id": "task2",
    "task_display_name": TASK_DISPLAY_NAME_2,
    "try_number": 1,
    "state": "failed",
    "scheduled_dttm": "2024-11-30T10:02:00Z",
    "queued_dttm": "2024-11-30T10:03:00Z",
    "start_date": "2024-11-30T10:05:00Z",
    "end_date": "2024-11-30T10:10:00Z",
    "is_group": False,
    "is_mapped": False,
}

GANTT_TASK_3 = {
    "loop_iteration": None,
    "id": ANY,
    "map_index": -1,
    "task_id": "task3",
    "task_display_name": TASK_DISPLAY_NAME_3,
    "try_number": 1,
    "state": "running",
    "scheduled_dttm": None,
    "queued_dttm": None,
    "start_date": "2024-11-30T10:10:00Z",
    "end_date": None,
    "is_group": False,
    "is_mapped": False,
}


@pytest.fixture(autouse=True, scope="module")
def examples_dag_bag():
    return DBDagBag()


@pytest.fixture(autouse=True)
@provide_session
def setup(dag_maker, *, session: Session = NEW_SESSION):
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()

    triggered_by_kwargs = {"triggered_by": DagRunTriggeredByType.TEST}

    # DAG 1: Multiple tasks with different states (success, failed, running)
    with dag_maker(dag_id=DAG_ID, serialized=True, session=session) as dag:
        EmptyOperator(task_id=TASK_ID, task_display_name=TASK_DISPLAY_NAME)
        EmptyOperator(task_id=TASK_ID_2, task_display_name=TASK_DISPLAY_NAME_2)
        EmptyOperator(task_id=TASK_ID_3, task_display_name=TASK_DISPLAY_NAME_3)

    logical_date = timezone.datetime(2024, 11, 30)
    data_interval = dag.timetable.infer_manual_data_interval(run_after=logical_date)

    run_1 = dag_maker.create_dagrun(
        run_id="run_1",
        state=DagRunState.RUNNING,
        run_type=DagRunType.MANUAL,
        logical_date=logical_date,
        data_interval=data_interval,
        **triggered_by_kwargs,
    )

    for ti in sorted(run_1.task_instances, key=attrgetter("task_id")):
        if ti.task_id == TASK_ID:
            ti.state = TaskInstanceState.SUCCESS
            ti.try_number = 1
            ti.scheduled_dttm = pendulum.DateTime(2024, 11, 30, 9, 50, 0, tzinfo=pendulum.UTC)
            ti.queued_dttm = pendulum.DateTime(2024, 11, 30, 9, 55, 0, tzinfo=pendulum.UTC)
            ti.start_date = pendulum.DateTime(2024, 11, 30, 10, 0, 0, tzinfo=pendulum.UTC)
            ti.end_date = pendulum.DateTime(2024, 11, 30, 10, 5, 0, tzinfo=pendulum.UTC)
        elif ti.task_id == TASK_ID_2:
            ti.state = TaskInstanceState.FAILED
            ti.try_number = 1
            ti.scheduled_dttm = pendulum.DateTime(2024, 11, 30, 10, 2, 0, tzinfo=pendulum.UTC)
            ti.queued_dttm = pendulum.DateTime(2024, 11, 30, 10, 3, 0, tzinfo=pendulum.UTC)
            ti.start_date = pendulum.DateTime(2024, 11, 30, 10, 5, 0, tzinfo=pendulum.UTC)
            ti.end_date = pendulum.DateTime(2024, 11, 30, 10, 10, 0, tzinfo=pendulum.UTC)
        elif ti.task_id == TASK_ID_3:
            ti.state = TaskInstanceState.RUNNING
            ti.try_number = 1
            ti.scheduled_dttm = None
            ti.queued_dttm = None
            ti.start_date = pendulum.DateTime(2024, 11, 30, 10, 10, 0, tzinfo=pendulum.UTC)
            ti.end_date = None

    # DAG 2: With mapped tasks (only non-mapped should be returned)
    with dag_maker(dag_id=DAG_ID_2, serialized=True, session=session) as dag_2:
        EmptyOperator(task_id=TASK_ID)
        MockOperator.partial(task_id=MAPPED_TASK_ID).expand(arg1=["a", "b", "c"])

    logical_date_2 = timezone.datetime(2024, 12, 1)
    data_interval_2 = dag_2.timetable.infer_manual_data_interval(run_after=logical_date_2)

    run_2 = dag_maker.create_dagrun(
        run_id="run_2",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.MANUAL,
        logical_date=logical_date_2,
        data_interval=data_interval_2,
        **triggered_by_kwargs,
    )

    for ti in run_2.task_instances:
        ti.state = TaskInstanceState.SUCCESS
        ti.try_number = 1
        ti.start_date = pendulum.DateTime(2024, 12, 1, 10, 0, 0, tzinfo=pendulum.UTC)
        ti.end_date = pendulum.DateTime(2024, 12, 1, 10, 5, 0, tzinfo=pendulum.UTC)

    # DAG 3: With UP_FOR_RETRY state (should be excluded from results)
    with dag_maker(dag_id=DAG_ID_3, serialized=True, session=session) as dag_3:
        EmptyOperator(task_id=TASK_ID)
        EmptyOperator(task_id=TASK_ID_2)

    logical_date_3 = timezone.datetime(2024, 12, 2)
    data_interval_3 = dag_3.timetable.infer_manual_data_interval(run_after=logical_date_3)

    run_3 = dag_maker.create_dagrun(
        run_id="run_3",
        state=DagRunState.RUNNING,
        run_type=DagRunType.MANUAL,
        logical_date=logical_date_3,
        data_interval=data_interval_3,
        **triggered_by_kwargs,
    )

    for ti in sorted(run_3.task_instances, key=attrgetter("task_id")):
        if ti.task_id == TASK_ID:
            ti.state = TaskInstanceState.SUCCESS
            ti.try_number = 1
            ti.start_date = pendulum.DateTime(2024, 12, 2, 10, 0, 0, tzinfo=pendulum.UTC)
            ti.end_date = pendulum.DateTime(2024, 12, 2, 10, 5, 0, tzinfo=pendulum.UTC)
        elif ti.task_id == TASK_ID_2:
            # UP_FOR_RETRY should be excluded (historical tries are in TaskInstanceHistory)
            ti.state = TaskInstanceState.UP_FOR_RETRY
            ti.try_number = 2
            ti.start_date = pendulum.DateTime(2024, 12, 2, 10, 5, 0, tzinfo=pendulum.UTC)
            ti.end_date = pendulum.DateTime(2024, 12, 2, 10, 10, 0, tzinfo=pendulum.UTC)

    session.commit()


@pytest.fixture(autouse=True)
def _clean():
    clear_db_runs()
    clear_db_assets()
    yield
    clear_db_runs()
    clear_db_assets()


@pytest.mark.usefixtures("setup")
class TestGetGanttDataEndpoint:
    def test_should_response_200(self, test_client):
        with assert_queries_count(3):
            response = test_client.get(f"/gantt/{DAG_ID}/run_1")
        assert response.status_code == 200
        data = response.json()
        assert data["dag_id"] == DAG_ID
        assert data["run_id"] == "run_1"
        actual = sorted(data["task_instances"], key=lambda x: x["task_id"])
        assert actual == [GANTT_TASK_1, GANTT_TASK_2, GANTT_TASK_3]

    @pytest.mark.parametrize(
        ("dag_id", "run_id", "expected_task_ids", "expected_states", "expected_task_display_names"),
        [
            pytest.param(
                DAG_ID,
                "run_1",
                ["task", "task2", "task3"],
                {"success", "failed", "running"},
                {TASK_ID: TASK_DISPLAY_NAME, TASK_ID_2: TASK_DISPLAY_NAME_2, TASK_ID_3: TASK_DISPLAY_NAME_3},
                id="dag1_multiple_states",
            ),
            pytest.param(
                DAG_ID_2,
                "run_2",
                ["task"],
                {"success"},
                {TASK_ID: TASK_ID},
                id="dag2_filters_mapped_tasks",
            ),
            pytest.param(
                DAG_ID_3,
                "run_3",
                ["task"],
                {"success"},
                {TASK_ID: TASK_ID},
                id="dag3_excludes_up_for_retry",
            ),
        ],
    )
    def test_task_filtering_and_states(
        self, test_client, dag_id, run_id, expected_task_ids, expected_states, expected_task_display_names
    ):
        with assert_queries_count(3):
            response = test_client.get(f"/gantt/{dag_id}/{run_id}")
        assert response.status_code == 200
        data = response.json()

        actual_task_ids = sorted([ti["task_id"] for ti in data["task_instances"]])
        assert actual_task_ids == expected_task_ids

        actual_states = {ti["state"] for ti in data["task_instances"]}
        assert actual_states == expected_states

        for ti in data["task_instances"]:
            assert ti["task_display_name"] == expected_task_display_names[ti["task_id"]]

    @pytest.mark.parametrize(
        ("dag_id", "run_id", "task_id", "expected_start", "expected_end", "expected_state"),
        [
            pytest.param(
                DAG_ID,
                "run_1",
                "task",
                "2024-11-30T10:00:00Z",
                "2024-11-30T10:05:00Z",
                "success",
                id="success_task_has_dates",
            ),
            pytest.param(
                DAG_ID,
                "run_1",
                "task2",
                "2024-11-30T10:05:00Z",
                "2024-11-30T10:10:00Z",
                "failed",
                id="failed_task_has_dates",
            ),
            pytest.param(
                DAG_ID,
                "run_1",
                "task3",
                "2024-11-30T10:10:00Z",
                None,
                "running",
                id="running_task_null_end_date",
            ),
        ],
    )
    def test_task_dates_and_states(
        self, test_client, dag_id, run_id, task_id, expected_start, expected_end, expected_state
    ):
        with assert_queries_count(3):
            response = test_client.get(f"/gantt/{dag_id}/{run_id}")
        assert response.status_code == 200
        data = response.json()
        ti = next((t for t in data["task_instances"] if t["task_id"] == task_id), None)
        assert ti is not None
        assert ti["start_date"] == expected_start
        assert ti["end_date"] == expected_end
        assert ti["state"] == expected_state

    def test_sorted_by_task_id_and_try_number(self, test_client):
        with assert_queries_count(3):
            response = test_client.get(f"/gantt/{DAG_ID}/run_1")
        assert response.status_code == 200
        data = response.json()
        task_instances = data["task_instances"]
        sorted_tis = sorted(task_instances, key=lambda x: (x["task_id"], x["try_number"]))
        assert task_instances == sorted_tis

    def test_timing_fields_are_returned(self, test_client):
        response = test_client.get(f"/gantt/{DAG_ID}/run_1")
        assert response.status_code == 200
        data = response.json()
        tis = {ti["task_id"]: ti for ti in data["task_instances"]}
        assert tis[TASK_ID]["scheduled_dttm"] == "2024-11-30T09:50:00Z"
        assert tis[TASK_ID]["queued_dttm"] == "2024-11-30T09:55:00Z"
        assert tis[TASK_ID_2]["scheduled_dttm"] == "2024-11-30T10:02:00Z"
        assert tis[TASK_ID_2]["queued_dttm"] == "2024-11-30T10:03:00Z"
        assert tis[TASK_ID_3]["scheduled_dttm"] is None
        assert tis[TASK_ID_3]["queued_dttm"] is None

    def test_archived_attempts_stay_on_the_chart(self, test_client, dag_maker, session):
        with dag_maker("gantt_cleared", serialized=True):
            EmptyOperator(task_id="work")
        dr = dag_maker.create_dagrun()
        first = next(ti for ti in dr.task_instances if ti.task_id == "work")
        first.try_number = 1
        first.state = TaskInstanceState.SUCCESS
        session.flush()
        # Clearing keeps each attempt as its own row and leaves only the newest live, so the
        # earlier try is only on the chart if archived rows are read.
        first.archive(reason="cleared", session=session)
        retry = TaskInstance(
            task=dag_maker.serialized_dag.get_task("work"),
            run_id=dr.run_id,
            dag_version_id=first.dag_version_id,
            region_id=first.region_id,
            region_index=first.region_index,
        )
        retry.try_number = 2
        retry.state = TaskInstanceState.SUCCESS
        session.add(retry)
        session.commit()

        response = test_client.get(f"/gantt/{dr.dag_id}/{dr.run_id}")

        assert response.status_code == 200, response.text
        rows = [row for row in response.json()["task_instances"] if row["task_id"] == "work"]
        assert {row["try_number"] for row in rows} == {1, 2}

    def test_loop_passes_keep_exact_identity(self, test_client, dag_maker, session):
        @task_group
        def body():
            EmptyOperator(task_id="work")

        with dag_maker("gantt_loop", serialized=True):
            create_loop(body, max_iterations=3)
        dr = dag_maker.create_dagrun()
        first = next(ti for ti in dr.task_instances if ti.task_id == "body.work")
        first.try_number = 1
        first.state = TaskInstanceState.SUCCESS
        second = TaskInstance(
            task=dag_maker.serialized_dag.get_task(first.task_id),
            run_id=dr.run_id,
            dag_version_id=first.dag_version_id,
            region_id=first.region_id,
            region_index=2,
        )
        second.try_number = 1
        session.add(second)
        session.commit()

        response = test_client.get(f"/gantt/{dr.dag_id}/{dr.run_id}")

        assert response.status_code == 200, response.text
        rows = [row for row in response.json()["task_instances"] if row["task_id"] == "body.work"]
        assert {row["id"] for row in rows} == {str(first.id), str(second.id)}
        assert {row["region_index"] for row in rows} == {1, 2}
        assert {row["region_id"] for row in rows} == {str(first.region_id)}
        assert {row["map_index"] for row in rows} == {-1}
        assert all(
            row["loop_iteration"] == {"loop_id": "body", "iteration": row["region_index"]} for row in rows
        )

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/gantt/{DAG_ID}/run_1")
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/gantt/{DAG_ID}/run_1")
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("dag_id", "run_id"),
        [
            pytest.param("invalid_dag", "run_1", id="invalid_dag"),
            pytest.param(DAG_ID, "invalid_run", id="invalid_run"),
            pytest.param("invalid_dag", "invalid_run", id="both_invalid"),
        ],
    )
    def test_should_response_404(self, test_client, dag_id, run_id):
        with assert_queries_count(4):
            response = test_client.get(f"/gantt/{dag_id}/{run_id}")
        assert response.status_code == 404

    @pytest.mark.parametrize(
        ("params", "expected_task_ids"),
        [
            pytest.param(
                {"start_date_gte": "2024-11-30T10:04:00Z"},
                ["task2", "task3"],
                id="start_date_gte_excludes_earlier",
            ),
            pytest.param(
                {"start_date_lte": "2024-11-30T10:04:00Z"},
                ["task"],
                id="start_date_lte_excludes_later",
            ),
            pytest.param(
                {"end_date_gte": "2024-11-30T10:07:00Z"},
                ["task2", "task3"],
                id="end_date_gte_null_end_date_included",
            ),
            pytest.param(
                {"end_date_lte": "2024-11-30T10:06:00Z"},
                ["task"],
                id="end_date_lte_running_task_excluded",
            ),
            pytest.param(
                {"start_date_gte": "2024-11-30T10:04:00Z", "end_date_lte": "2124-01-01T00:00:00Z"},
                ["task2", "task3"],
                id="combined_start_and_end_filters",
            ),
        ],
    )
    def test_time_range_filters(self, test_client, params, expected_task_ids):
        with assert_queries_count(3):
            response = test_client.get(f"/gantt/{DAG_ID}/run_1", params=params)
        assert response.status_code == 200
        data = response.json()
        actual_task_ids = sorted(ti["task_id"] for ti in data["task_instances"])
        assert actual_task_ids == expected_task_ids

    def test_null_start_date_excluded_by_past_lte(self, test_client, session):
        ti = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == DAG_ID,
                TaskInstance.run_id == "run_1",
                TaskInstance.task_id == TASK_ID_3,
            )
        ).one()
        ti.state = None
        ti.start_date = None
        session.commit()

        response = test_client.get(
            f"/gantt/{DAG_ID}/run_1", params={"start_date_lte": "2024-11-30T10:04:00Z"}
        )
        assert response.status_code == 200
        actual_task_ids = {ti["task_id"] for ti in response.json()["task_instances"]}
        assert TASK_ID_3 not in actual_task_ids

    @pytest.mark.parametrize(
        ("params", "expected_tries"),
        [
            pytest.param(
                {"start_date_lte": "2024-11-30T10:30:00Z"},
                [1],
                id="window_keeps_archived_try_drops_current",
            ),
            pytest.param(
                {"start_date_gte": "2024-11-30T10:30:00Z"},
                [2],
                id="window_keeps_current_try_drops_archived",
            ),
        ],
    )
    def test_archived_attempts_are_filtered(self, test_client, dag_maker, session, params, expected_tries):
        with dag_maker("gantt_filter_cleared", serialized=True):
            EmptyOperator(task_id="work")
        dr = dag_maker.create_dagrun()
        first = next(ti for ti in dr.task_instances if ti.task_id == "work")
        first.try_number = 1
        first.state = TaskInstanceState.SUCCESS
        first.start_date = pendulum.DateTime(2024, 11, 30, 10, 0, 0, tzinfo=pendulum.UTC)
        first.end_date = pendulum.DateTime(2024, 11, 30, 10, 5, 0, tzinfo=pendulum.UTC)
        session.flush()
        first.archive(reason="cleared", session=session)
        retry = TaskInstance(
            task=dag_maker.serialized_dag.get_task("work"),
            run_id=dr.run_id,
            dag_version_id=first.dag_version_id,
            region_id=first.region_id,
            region_index=first.region_index,
        )
        retry.try_number = 2
        retry.state = TaskInstanceState.SUCCESS
        retry.start_date = pendulum.DateTime(2024, 11, 30, 11, 0, 0, tzinfo=pendulum.UTC)
        retry.end_date = pendulum.DateTime(2024, 11, 30, 11, 5, 0, tzinfo=pendulum.UTC)
        session.add(retry)
        session.commit()

        response = test_client.get(f"/gantt/{dr.dag_id}/{dr.run_id}", params=params)

        assert response.status_code == 200, response.text
        assert [row["try_number"] for row in response.json()["task_instances"]] == expected_tries

    @pytest.mark.parametrize(
        ("params", "expected_map_indexes"),
        [
            pytest.param({}, [], id="no_mapped_task_ids_keeps_mapped_instances_out"),
            pytest.param({"mapped_task_ids": [MAPPED_TASK_ID]}, [0, 1, 2], id="all_map_indexes"),
            pytest.param({"mapped_task_ids": [MAPPED_TASK_ID], "map_index_gte": 1}, [1, 2], id="lower_bound"),
            pytest.param(
                {"mapped_task_ids": [MAPPED_TASK_ID], "map_index_gte": 1, "map_index_lte": 1},
                [1],
                id="page_window",
            ),
            pytest.param({"mapped_task_ids": ["not_a_task"]}, [], id="unknown_task_id"),
        ],
    )
    def test_mapped_task_instances_are_opt_in(self, test_client, params, expected_map_indexes):
        response = test_client.get(f"/gantt/{DAG_ID_2}/run_2", params=params)

        assert response.status_code == 200, response.text
        rows = response.json()["task_instances"]
        assert [row["map_index"] for row in rows if row["task_id"] == MAPPED_TASK_ID] == expected_map_indexes
        assert [row["task_id"] for row in rows if row["map_index"] == -1] == [TASK_ID]

    def test_mapped_task_returns_every_try_ordered_by_map_index(self, test_client, session):
        first = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == DAG_ID_2,
                TaskInstance.run_id == "run_2",
                TaskInstance.task_id == MAPPED_TASK_ID,
                TaskInstance.map_index == 1,
            )
        )
        first.archive(reason="cleared", session=session)
        retry = TaskInstance(
            task=DBDagBag().get_latest_version_of_dag(DAG_ID_2, session=session).get_task(MAPPED_TASK_ID),
            run_id="run_2",
            dag_version_id=first.dag_version_id,
            region_id=first.region_id,
            region_index=first.region_index,
        )
        retry.try_number = 2
        retry.state = TaskInstanceState.SUCCESS
        session.add(retry)
        session.commit()

        response = test_client.get(f"/gantt/{DAG_ID_2}/run_2", params={"mapped_task_ids": [MAPPED_TASK_ID]})

        assert response.status_code == 200, response.text
        rows = [row for row in response.json()["task_instances"] if row["task_id"] == MAPPED_TASK_ID]
        assert [(row["map_index"], row["try_number"]) for row in rows] == [(0, 1), (1, 1), (1, 2), (2, 1)]

    def test_run_with_only_mapped_task_instances_is_found(self, test_client, session):
        session.execute(
            delete(TaskInstance).where(
                TaskInstance.dag_id == DAG_ID_2,
                TaskInstance.run_id == "run_2",
                TaskInstance.task_id != MAPPED_TASK_ID,
            )
        )
        session.commit()

        response = test_client.get(f"/gantt/{DAG_ID_2}/run_2")

        assert response.status_code == 200, response.text
        assert response.json()["task_instances"] == []

    def test_negative_map_index_is_rejected(self, test_client):
        response = test_client.get(f"/gantt/{DAG_ID_2}/run_2", params={"map_index_gte": -1})

        assert response.status_code == 422

    def test_filtered_out_existing_run_returns_empty_200(self, test_client):
        with assert_queries_count(4):
            response = test_client.get(
                f"/gantt/{DAG_ID}/run_1", params={"start_date_gte": "2025-01-01T00:00:00Z"}
            )
        assert response.status_code == 200
        data = response.json()
        assert data["dag_id"] == DAG_ID
        assert data["run_id"] == "run_1"
        assert data["task_instances"] == []

    def test_filtered_missing_run_still_404(self, test_client):
        with assert_queries_count(4):
            response = test_client.get(
                f"/gantt/{DAG_ID}/invalid_run", params={"start_date_gte": "2025-01-01T00:00:00Z"}
            )
        assert response.status_code == 404


class TestGanttForecast:
    def test_requires_task_and_run_access(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/gantt/{DAG_ID}/run_1/forecast")
        assert response.status_code == 403

    def test_missing_run(self, test_client):
        assert test_client.get(f"/gantt/{DAG_ID}/unknown/forecast").status_code == 404

    @pytest.fixture
    def forecast_run(self, dag_maker, session, time_machine):
        now = timezone.datetime(2025, 1, 25)
        time_machine.move_to(now, tick=False)
        with dag_maker("forecast", serialized=True):
            EmptyOperator(task_id="left")
        old = dag_maker.create_dagrun(
            run_id="old", logical_date=now - timedelta(days=10), state=DagRunState.SUCCESS
        )
        old.task_instances[0].state = TaskInstanceState.SUCCESS
        old.task_instances[0].start_date = old.logical_date
        old.task_instances[0].end_date = old.logical_date + timedelta(seconds=1)
        session.flush()

        with dag_maker("forecast", serialized=True):
            left = EmptyOperator(task_id="left")
            right = EmptyOperator(task_id="right")
            [left, right] >> EmptyOperator(task_id="join")

        for days, seconds in [(5, 40), (4, 60), (3, 9000), (2, 1), (-1, 2)]:
            start = now - timedelta(days=days)
            history = dag_maker.create_dagrun(
                run_id=f"history_{days}",
                logical_date=start,
                run_after=start,
                state=DagRunState.FAILED if days == 2 else DagRunState.SUCCESS,
            )
            for ti in history.task_instances:
                ti.state = TaskInstanceState.SUCCESS
                ti.start_date = start
                ti.end_date = start + timedelta(seconds=seconds)
        run = dag_maker.create_dagrun(run_id="active", logical_date=now, run_after=now)
        session.commit()
        return run

    def test_versioned_medians_in_dependency_order(self, test_client, forecast_run):
        response = test_client.get("/gantt/forecast/active/forecast")
        assert response.status_code == 200, response.text
        forecast = response.json()
        assert forecast["minimum_samples"] == 3
        assert forecast["history_limit"] == 20
        assert forecast["tasks"][-1] == {
            "task_id": "join",
            "upstream_task_ids": ["left", "right"],
            "median_seconds": 60,
        }
        assert {task["task_id"]: task["median_seconds"] for task in forecast["tasks"]} == {
            "left": 60,
            "right": 60,
            "join": 60,
        }

    def test_insufficient_successful_samples(self, test_client, forecast_run, session):
        ti = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == "forecast",
                TaskInstance.run_id == "history_3",
                TaskInstance.task_id == "left",
            )
        )
        ti.state = TaskInstanceState.SKIPPED
        session.commit()
        forecast = test_client.get("/gantt/forecast/active/forecast").json()
        assert {task["task_id"]: task["median_seconds"] for task in forecast["tasks"]} == {
            "left": None,
            "right": 60,
            "join": 60,
        }

    def test_completed_run_needs_no_estimate(self, test_client, forecast_run):
        assert test_client.get("/gantt/forecast/history_3/forecast").json()["tasks"] == []

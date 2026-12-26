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
from operator import attrgetter
from unittest import mock
from uuid import uuid4

import pendulum
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from airflow._shared.timezones import timezone
from airflow.api_fastapi.core_api.routes.ui import grid as grid_route
from airflow.api_fastapi.core_api.routes.ui.grid import _build_ti_summaries
from airflow.api_fastapi.core_api.services.ui.task_group import loop_metadata
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun, DagRunNote
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstance import (
    TaskInstance,
    TaskInstanceNote,
    clear_loop_task_instances,
    clear_task_instances,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import LoopDecision, task, task_group
from airflow.sdk.definitions.taskgroup import TaskGroup
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects
from tests_common.test_utils.db import clear_db_assets, clear_db_dags, clear_db_runs, clear_db_serialized_dags
from tests_common.test_utils.mock_operators import MockOperator

pytestmark = pytest.mark.db_test

DAG_ID = "test_dag"
DAG_ID_2 = "test_dag_2"
DAG_ID_3 = "test_dag_3"
DAG_ID_4 = "test_dag_4"
DAG_ID_5 = "test_dag_5"
DAG_ID_6 = "test_dag_6"
TASK_ID = "task"
TASK_ID_2 = "task2"
TASK_ID_3 = "task3"
TASK_ID_4 = "task4"
SUB_TASK_ID = "subtask"
MAPPED_TASK_ID = "mapped_task"
MAPPED_TASK_ID_2 = "mapped_task_2"
TASK_GROUP_ID = "task_group"
INNER_TASK_GROUP = "inner_task_group"
INNER_TASK_GROUP_SUB_TASK = "inner_task_group_sub_task"

GRID_RUN_1 = {
    "dag_id": "test_dag",
    "dag_versions": [
        {
            "version_number": 1,
            "dag_id": "test_dag",
            "bundle_name": "dag_maker",
            "created_at": "2024-12-31T00:00:00Z",
            "dag_display_name": "test_dag",
        }
    ],
    "duration": 283996800.0,
    "end_date": "2024-12-31T00:00:00Z",
    "has_missed_deadline": False,
    "has_note": False,
    "run_after": "2024-11-30T00:00:00Z",
    "run_id": "run_1",
    "run_type": "scheduled",
    "start_date": "2016-01-01T00:00:00Z",
    "state": "success",
}

GRID_RUN_2 = {
    "dag_id": "test_dag",
    "dag_versions": [
        {
            "version_number": 1,
            "dag_id": "test_dag",
            "bundle_name": "dag_maker",
            "created_at": "2024-12-31T00:00:00Z",
            "dag_display_name": "test_dag",
        }
    ],
    "duration": 283996800.0,
    "end_date": "2024-12-31T00:00:00Z",
    "has_missed_deadline": False,
    "has_note": False,
    "run_after": "2024-11-30T00:00:00Z",
    "run_id": "run_2",
    "run_type": "manual",
    "start_date": "2016-01-01T00:00:00Z",
    "state": "failed",
}


def _strip_dag_version_ids(data):
    """Strip dynamic `id` fields from dag_versions for deterministic comparison."""
    if isinstance(data, list):
        return [_strip_dag_version_ids(item) for item in data]
    if isinstance(data, dict) and "dag_versions" in data:
        result = dict(data)
        result["dag_versions"] = [{k: v for k, v in dv.items() if k != "id"} for dv in result["dag_versions"]]
        return result
    return data


GRID_NODES = [
    {
        "children": [{"id": "mapped_task_group.subtask", "is_mapped": True, "label": "subtask"}],
        "id": "mapped_task_group",
        "is_mapped": True,
        "label": "mapped_task_group",
    },
    {"id": "task", "label": "A Beautiful Task Name 🚀"},
    {
        "children": [
            {
                "children": [
                    {
                        "id": "task_group.inner_task_group.inner_task_group_sub_task",
                        "is_mapped": True,
                        "label": "Inner Task Group Sub Task Label",
                    }
                ],
                "id": "task_group.inner_task_group",
                "label": "My Inner Task Group",
            },
            {"id": "task_group.mapped_task", "is_mapped": True, "label": "mapped_task"},
        ],
        "id": "task_group",
        "label": "task_group",
    },
    {"id": "mapped_task_2", "is_mapped": True, "label": "mapped_task_2"},
]


@pytest.fixture(autouse=True, scope="module")
def examples_dag_bag():
    return DBDagBag()


@pytest.fixture(autouse=True)
@provide_session
def setup(dag_maker, *, session: Session = NEW_SESSION):
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()

    # DAG 1
    with dag_maker(dag_id=DAG_ID, serialized=True, session=session) as dag:
        task = EmptyOperator(task_id=TASK_ID, task_display_name="A Beautiful Task Name 🚀")

        @task_group
        def mapped_task_group(arg1):
            return MockOperator(task_id=SUB_TASK_ID, arg1=arg1)

        mapped_task_group.expand(arg1=["a", "b", "c"])

        with TaskGroup(group_id=TASK_GROUP_ID):
            MockOperator.partial(task_id=MAPPED_TASK_ID).expand(arg1=["a", "b", "c", "d"])
            with TaskGroup(group_id=INNER_TASK_GROUP, group_display_name="My Inner Task Group"):
                MockOperator.partial(
                    task_id=INNER_TASK_GROUP_SUB_TASK, task_display_name="Inner Task Group Sub Task Label"
                ).expand(arg1=["a", "b"])

        # Mapped but never expanded. API should not crash, but count this as one no-status ti.
        MockOperator.partial(task_id=MAPPED_TASK_ID_2).expand(arg1=task.output)

    triggered_by_kwargs = {"triggered_by": DagRunTriggeredByType.TEST}
    logical_date = timezone.datetime(2024, 11, 30)
    data_interval = dag.timetable.infer_manual_data_interval(run_after=logical_date)
    run_1 = dag_maker.create_dagrun(
        run_id="run_1",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        logical_date=logical_date,
        data_interval=data_interval,
        **triggered_by_kwargs,
    )
    run_2 = dag_maker.create_dagrun(
        run_id="run_2",
        run_type=DagRunType.MANUAL,
        state=DagRunState.FAILED,
        logical_date=logical_date + timedelta(days=1),
        data_interval=data_interval,
        **triggered_by_kwargs,
    )
    # Set specific triggering users for testing filtering (only for manual runs)
    run_2.triggering_user_name = "user2"
    for ti in run_1.task_instances:
        ti.state = TaskInstanceState.SUCCESS
    for ti in sorted(run_2.task_instances, key=lambda ti: (ti.task_id, ti.map_index)):
        if ti.task_id == TASK_ID:
            ti.state = TaskInstanceState.SUCCESS
        elif ti.task_id == "mapped_task_group.subtask":
            if ti.map_index == 0:
                ti.state = TaskInstanceState.SUCCESS
                ti.start_date = pendulum.DateTime(2024, 12, 30, 1, 0, 0, tzinfo=pendulum.UTC)
                ti.end_date = pendulum.DateTime(2024, 12, 30, 1, 2, 3, tzinfo=pendulum.UTC)
            elif ti.map_index == 1:
                ti.state = TaskInstanceState.RUNNING
                ti.start_date = pendulum.DateTime(2024, 12, 30, 2, 3, 4, tzinfo=pendulum.UTC)
                ti.end_date = None

    # DAG 2
    with dag_maker(dag_id=DAG_ID_2, serialized=True, session=session):
        EmptyOperator(task_id=TASK_ID_2)

    # DAG 3 for testing removed task
    with dag_maker(dag_id=DAG_ID_3, serialized=True, session=session) as dag_3:
        EmptyOperator(task_id=TASK_ID_3)
        EmptyOperator(task_id=TASK_ID_4)
        with TaskGroup(group_id=TASK_GROUP_ID):
            EmptyOperator(task_id="inner_task")

    logical_date = timezone.datetime(2024, 11, 30)
    data_interval = dag_3.timetable.infer_manual_data_interval(run_after=logical_date)
    run_3 = dag_maker.create_dagrun(
        run_id="run_3",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        start_date=logical_date,
        logical_date=logical_date,
        data_interval=data_interval,
        **triggered_by_kwargs,
    )

    # Serialize DAG with only one task
    with dag_maker(dag_id=DAG_ID_3, serialized=True, session=session):
        EmptyOperator(task_id=TASK_ID_3)

    run_4 = dag_maker.create_dagrun(
        run_id="run_4",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.MANUAL,
        start_date=logical_date,
        logical_date=logical_date + timedelta(days=1),
        data_interval=data_interval,
        **triggered_by_kwargs,
    )

    for ti in run_3.task_instances:
        ti.state = TaskInstanceState.SUCCESS
        ti.end_date = None
    for ti in run_4.task_instances:
        ti.state = TaskInstanceState.SUCCESS
        ti.end_date = None

    # DAG 4 for testing removed task
    with dag_maker(dag_id=DAG_ID_4, serialized=True, session=session) as dag_4:
        t1 = EmptyOperator(task_id="t1")
        t2 = EmptyOperator(task_id="t2")
        with TaskGroup(group_id=f"{TASK_GROUP_ID}-1") as tg1:
            with TaskGroup(group_id=f"{TASK_GROUP_ID}-2") as tg2:
                EmptyOperator(task_id="t3")
                EmptyOperator(task_id="t4")
                EmptyOperator(task_id="t5")
            t6 = EmptyOperator(task_id="t6")
            tg2 >> t6
        t7 = EmptyOperator(task_id="t7")
        t1 >> t2 >> tg1 >> t7

    logical_date = timezone.datetime(2024, 11, 30)
    data_interval = dag_4.timetable.infer_manual_data_interval(run_after=logical_date)
    run_4 = dag_maker.create_dagrun(
        run_id="run_4-1",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        start_date=logical_date,
        logical_date=logical_date,
        data_interval=data_interval,
        **triggered_by_kwargs,
    )
    end_date = pendulum.datetime(2025, 3, 2)
    start_date = end_date.add(seconds=-2)
    for ti in sorted(run_4.task_instances, key=attrgetter("task_id")):
        ti.state = "success"
        ti.start_date = start_date
        ti.end_date = end_date
        start_date = end_date
        end_date = start_date.add(seconds=2)

    # DAG 5 for testing root, include_upstream, include_downstream parameters
    # Also includes a Historical task
    with dag_maker(dag_id=DAG_ID_5, serialized=True, session=session) as dag_5:
        task_a = EmptyOperator(task_id="task_a")
        task_b = EmptyOperator(task_id="task_b")
        task_c = EmptyOperator(task_id="task_c")
        task_d = EmptyOperator(task_id="task_d")
        task_f = EmptyOperator(task_id="task_f")
        task_a >> task_b >> task_c >> task_d >> task_f
        # Create linear dependency: task_a >> task_b >> task_c >> task_d >> task_f (HISTORICAL_TASK)

    logical_date = timezone.datetime(2024, 11, 30)
    data_interval = dag_5.timetable.infer_manual_data_interval(run_after=logical_date)
    run_5_1 = dag_maker.create_dagrun(
        run_id="run_5_1",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        start_date=logical_date,
        logical_date=logical_date,
        data_interval=data_interval,
        **triggered_by_kwargs,
    )

    with dag_maker(dag_id=DAG_ID_5, serialized=True, session=session) as dag_5:
        task_a = EmptyOperator(task_id="task_a")
        task_b = EmptyOperator(task_id="task_b")
        task_c = EmptyOperator(task_id="task_c")
        task_d = EmptyOperator(task_id="task_d")
        task_e = EmptyOperator(task_id="task_e")
        task_a >> task_b >> task_c >> task_d >> task_e
        # Create linear dependency: task_a >> task_b >> task_c >> task_d >> task_e

    run_5_2 = dag_maker.create_dagrun(
        run_id="run_5_2",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        start_date=logical_date,
        logical_date=logical_date + timedelta(days=1),
        data_interval=data_interval,
        **triggered_by_kwargs,
    )
    for ti in run_5_1.task_instances:
        ti.state = TaskInstanceState.SUCCESS
        ti.end_date = None
    for ti in run_5_2.task_instances:
        ti.state = TaskInstanceState.SUCCESS
        ti.end_date = None

    # DAG 6 for testing root, include_upstream, include_downstream with non-linear dependencies
    # Structure: start >> [branch_a, branch_b] >> merge >> end
    #            branch_a >> intermediate >> merge
    with dag_maker(dag_id=DAG_ID_6, serialized=True, session=session) as dag_6:
        start = EmptyOperator(task_id="start")
        branch_a = EmptyOperator(task_id="branch_a")
        branch_b = EmptyOperator(task_id="branch_b")
        intermediate = EmptyOperator(task_id="intermediate")
        merge = EmptyOperator(task_id="merge")
        end = EmptyOperator(task_id="end")
        # Create non-linear dependencies
        start >> [branch_a, branch_b]
        branch_a >> intermediate >> merge
        branch_b >> merge
        merge >> end

    logical_date = timezone.datetime(2024, 11, 30)
    data_interval = dag_6.timetable.infer_manual_data_interval(run_after=logical_date)
    run_6 = dag_maker.create_dagrun(
        run_id="run_6-1",
        state=DagRunState.SUCCESS,
        run_type=DagRunType.SCHEDULED,
        start_date=logical_date,
        logical_date=logical_date,
        data_interval=data_interval,
        **triggered_by_kwargs,
    )
    for ti in run_6.task_instances:
        ti.state = TaskInstanceState.SUCCESS
    session.commit()


@pytest.fixture(autouse=True)
def _clean():
    clear_db_runs()
    clear_db_assets()
    yield
    clear_db_runs()
    clear_db_assets()


# Create this as a fixture so that it is applied before the `dag_with_runs` fixture is!
@pytest.fixture(autouse=True)
def _freeze_time_for_dagruns(time_machine):
    time_machine.move_to("2024-12-31T00:00:00+00:00", tick=False)


@pytest.mark.usefixtures("_freeze_time_for_dagruns")
class TestGetGridDataEndpoint:
    def test_should_response_200(self, test_client):
        with assert_queries_count(6):
            response = test_client.get(f"/grid/runs/{DAG_ID}")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == [
            GRID_RUN_1,
            GRID_RUN_2,
        ]

    @pytest.mark.parametrize(
        ("order_by", "expected"),
        [
            (
                "logical_date",
                [
                    GRID_RUN_1,
                    GRID_RUN_2,
                ],
            ),
            (
                "-logical_date",
                [
                    GRID_RUN_2,
                    GRID_RUN_1,
                ],
            ),
            (
                "run_after",
                [
                    GRID_RUN_1,
                    GRID_RUN_2,
                ],
            ),
            (
                "-run_after",
                [
                    GRID_RUN_2,
                    GRID_RUN_1,
                ],
            ),
        ],
    )
    def test_should_response_200_order_by(self, test_client, order_by, expected):
        with assert_queries_count(6):
            response = test_client.get(f"/grid/runs/{DAG_ID}", params={"order_by": order_by})
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    @pytest.mark.parametrize(
        ("limit", "expected"),
        [
            (
                1,
                [GRID_RUN_1],
            ),
            (
                2,
                [GRID_RUN_1, GRID_RUN_2],
            ),
        ],
    )
    def test_should_response_200_limit(self, test_client, limit, expected):
        with assert_queries_count(6):
            response = test_client.get(f"/grid/runs/{DAG_ID}", params={"limit": limit})
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    @pytest.mark.parametrize(
        ("params", "expected"),
        [
            (
                {
                    "run_after_gte": timezone.datetime(2024, 11, 30),
                    "run_after_lte": timezone.datetime(2024, 11, 30),
                },
                [GRID_RUN_1, GRID_RUN_2],
            ),
            (
                {
                    "run_after_gte": timezone.datetime(2024, 10, 30),
                    "run_after_lte": timezone.datetime(2024, 10, 30),
                },
                [],
            ),
        ],
    )
    def test_runs_should_response_200_date_filters(self, test_client, params, expected):
        with assert_queries_count(6):
            response = test_client.get(
                f"/grid/runs/{DAG_ID}",
                params=params,
            )
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    @pytest.mark.parametrize(
        ("params", "expected", "expected_queries_count"),
        [
            (
                {
                    "run_after_gte": timezone.datetime(2024, 11, 30),
                    "run_after_lte": timezone.datetime(2024, 11, 30),
                },
                GRID_NODES,
                7,
            ),
            (
                {
                    "run_after_gte": timezone.datetime(2024, 10, 30),
                    "run_after_lte": timezone.datetime(2024, 10, 30),
                },
                GRID_NODES,
                5,
            ),
        ],
    )
    def test_structure_should_response_200_date_filters(
        self, test_client, params, expected, expected_queries_count
    ):
        with assert_queries_count(expected_queries_count):
            response = test_client.get(
                f"/grid/structure/{DAG_ID}",
                params=params,
            )
        assert response.status_code == 200
        assert response.json() == expected

    @pytest.mark.parametrize("endpoint", ["runs", "structure"])
    def test_should_response_401(self, unauthenticated_test_client, endpoint):
        response = unauthenticated_test_client.get(f"/grid/{endpoint}/{DAG_ID_3}")
        assert response.status_code == 401

    @pytest.mark.parametrize("endpoint", ["runs", "structure"])
    def test_should_response_403(self, unauthorized_test_client, endpoint):
        response = unauthorized_test_client.get(f"/grid/{endpoint}/{DAG_ID_3}")
        assert response.status_code == 403

    @pytest.mark.parametrize("endpoint", ["runs", "structure"])
    def test_should_response_404(self, test_client, endpoint):
        response = test_client.get(f"/grid/{endpoint}/invalid_dag")
        assert response.status_code == 404
        assert response.json() == {"detail": "Dag with id invalid_dag was not found"}

    def test_structure_should_response_200_without_dag_run(self, test_client):
        with assert_queries_count(5):
            response = test_client.get(f"/grid/structure/{DAG_ID_2}")
        assert response.status_code == 200
        assert response.json() == [{"id": "task2", "label": "task2"}]

    def test_runs_should_response_200_without_dag_run(self, test_client):
        with assert_queries_count(5):
            response = test_client.get(f"/grid/runs/{DAG_ID_2}")
        assert response.status_code == 200
        assert response.json() == []

    def test_should_response_200_with_deleted_task_and_taskgroup(self, session, test_client):
        # Mark one of the TI of the previous runs as "REMOVED" to simulate clearing an older DagRun.
        # https://github.com/apache/airflow/issues/48670
        ti = session.scalar(
            select(TaskInstance).where(TaskInstance.run_id == "run_3", TaskInstance.task_id == TASK_ID_4)
        )
        ti.state = TaskInstanceState.REMOVED
        ti.dag_version = session.scalar(select(DagModel).where(DagModel.dag_id == DAG_ID_3)).dag_versions[-1]
        session.commit()

        with assert_queries_count(7):
            response = test_client.get(f"/grid/structure/{DAG_ID_3}")
        assert response.status_code == 200
        assert response.json() == [
            {"id": "task3", "label": "task3"},
            {"id": "task4", "label": "task4"},
            {
                "children": [{"id": "task_group.inner_task", "label": "inner_task"}],
                "id": "task_group",
                "label": "task_group",
            },
        ]

        # Also verify that TI summaries include a leaf entry for the removed task
        with assert_queries_count(4):
            ti_resp = test_client.get(f"/grid/ti_summaries/{DAG_ID_3}?run_ids=run_3")
        assert ti_resp.status_code == 200
        [ti_payload] = self._parse_ndjson(ti_resp)
        assert ti_payload["dag_id"] == DAG_ID_3
        assert ti_payload["run_id"] == "run_3"
        # Find the removed task summary; it should exist even if not in current serialized DAG structure
        removed_ti = next(
            (
                n
                for n in ti_payload["task_instances"]
                if n["task_id"] == TASK_ID_4 and n["child_states"] is None
            ),
            None,
        )
        assert removed_ti is not None
        # Its state should be the aggregated state of its TIs, which includes 'removed'
        assert removed_ti["state"] in (
            "removed",
            None,
            "skipped",
            "success",
            "failed",
            "running",
            "queued",
            "scheduled",
            "deferred",
            "restarting",
            "up_for_retry",
            "up_for_reschedule",
            "upstream_failed",
        )

    def test_get_dag_structure(self, session, test_client):
        session.commit()

        with assert_queries_count(7):
            response = test_client.get(f"/grid/structure/{DAG_ID}?limit=5")
        assert response.status_code == 200
        assert response.json() == [
            {
                "children": [{"id": "mapped_task_group.subtask", "is_mapped": True, "label": "subtask"}],
                "id": "mapped_task_group",
                "is_mapped": True,
                "label": "mapped_task_group",
            },
            {"id": "task", "label": "A Beautiful Task Name 🚀"},
            {
                "children": [
                    {
                        "children": [
                            {
                                "id": "task_group.inner_task_group.inner_task_group_sub_task",
                                "is_mapped": True,
                                "label": "Inner Task Group Sub Task Label",
                            }
                        ],
                        "id": "task_group.inner_task_group",
                        "label": "My Inner Task Group",
                    },
                    {"id": "task_group.mapped_task", "is_mapped": True, "label": "mapped_task"},
                ],
                "id": "task_group",
                "label": "task_group",
            },
            {"id": "mapped_task_2", "is_mapped": True, "label": "mapped_task_2"},
        ]

    def test_get_grid_runs(self, session, test_client):
        session.commit()
        with assert_queries_count(6):
            response = test_client.get(f"/grid/runs/{DAG_ID}?limit=5")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == [GRID_RUN_1, GRID_RUN_2]

    def test_get_grid_runs_has_note(self, session, test_client):
        """has_note is True when a DagRunNote exists for a dag run, False otherwise."""
        run_1 = session.scalar(select(DagRun).where(DagRun.dag_id == DAG_ID, DagRun.run_id == "run_1"))
        run_1.dag_run_note = DagRunNote(content="a note on run_1")
        session.commit()

        response = test_client.get(f"/grid/runs/{DAG_ID}")
        assert response.status_code == 200
        by_run_id = {run["run_id"]: run for run in response.json()}

        assert by_run_id["run_1"]["has_note"] is True
        assert by_run_id["run_2"]["has_note"] is False

    def test_get_grid_runs_multiple_dag_versions(self, session, test_client):
        # run_5_2 is created after version 2 exists, so its task instances run on version 2.
        # Reassign one of them to version 1 so the run spans two versions.
        first_dag_version = session.scalar(
            select(DagVersion).where(DagVersion.dag_id == DAG_ID_5, DagVersion.version_number == 1)
        )
        task_instance = session.scalar(
            select(TaskInstance)
            .where(TaskInstance.dag_id == DAG_ID_5, TaskInstance.run_id == "run_5_2")
            .limit(1)
        )
        task_instance.dag_version = first_dag_version
        session.commit()

        response = test_client.get(f"/grid/runs/{DAG_ID_5}?limit=5")
        assert response.status_code == 200
        dag_versions_by_run_id = {
            run["run_id"]: [dag_version["version_number"] for dag_version in run["dag_versions"]]
            for run in response.json()
        }
        assert dag_versions_by_run_id == {
            "run_5_1": [1],
            "run_5_2": [1, 2],
        }

    @pytest.mark.parametrize(
        ("endpoint", "run_type", "expected"),
        [
            ("runs", "scheduled", [GRID_RUN_1]),
            ("runs", "manual", [GRID_RUN_2]),
            ("structure", "scheduled", GRID_NODES),
            ("structure", "manual", GRID_NODES),
        ],
    )
    def test_filter_by_run_type(self, session, test_client, endpoint, run_type, expected):
        session.commit()
        response = test_client.get(f"/grid/{endpoint}/{DAG_ID}?run_type={run_type}")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    @pytest.mark.parametrize(
        ("endpoint", "triggering_user", "expected"),
        [
            ("runs", "user2", [GRID_RUN_2]),
            ("runs", "nonexistent", []),
            ("structure", "user2", GRID_NODES),
        ],
    )
    def test_filter_by_triggering_user(self, session, test_client, endpoint, triggering_user, expected):
        session.commit()
        response = test_client.get(f"/grid/{endpoint}/{DAG_ID}?triggering_user={triggering_user}")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    def test_get_grid_runs_filter_by_run_type_and_triggering_user(self, session, test_client):
        session.commit()
        with assert_queries_count(6):
            response = test_client.get(f"/grid/runs/{DAG_ID}?run_type=manual&triggering_user=user2")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == [GRID_RUN_2]

    @pytest.mark.parametrize(
        ("endpoint", "run_id_pattern", "expected"),
        [
            ("runs", "run_1", [GRID_RUN_1]),
            ("runs", "run_2", [GRID_RUN_2]),
            ("runs", "RUN_1", [GRID_RUN_1]),  # ILIKE substring search is case-insensitive
            ("runs", "nonexistent", []),
            ("structure", "run_1", GRID_NODES),
        ],
    )
    def test_filter_by_run_id_pattern(self, session, test_client, endpoint, run_id_pattern, expected):
        session.commit()
        response = test_client.get(f"/grid/{endpoint}/{DAG_ID}?run_id_pattern={run_id_pattern}")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    @pytest.mark.parametrize(
        ("endpoint", "run_id_prefix_pattern", "expected"),
        [
            ("runs", "run_1", [GRID_RUN_1]),
            ("runs", "run_2", [GRID_RUN_2]),
            ("runs", "nonexistent", []),
            ("structure", "run_1", GRID_NODES),
        ],
    )
    def test_filter_by_run_id_prefix_pattern(
        self, session, test_client, endpoint, run_id_prefix_pattern, expected
    ):
        session.commit()
        response = test_client.get(f"/grid/{endpoint}/{DAG_ID}?run_id_prefix_pattern={run_id_prefix_pattern}")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    @pytest.mark.parametrize(
        ("endpoint", "state", "expected"),
        [
            ("runs", "success", [GRID_RUN_1]),
            ("runs", "failed", [GRID_RUN_2]),
            ("runs", "running", []),
            ("structure", "success", GRID_NODES),
            ("structure", "failed", GRID_NODES),
        ],
    )
    def test_filter_by_state(self, session, test_client, endpoint, state, expected):
        session.commit()
        response = test_client.get(f"/grid/{endpoint}/{DAG_ID}?state={state}")
        assert response.status_code == 200
        assert _strip_dag_version_ids(response.json()) == expected

    def test_grid_ti_summaries_group(self, session, test_client):
        run_id = "run_4-1"
        session.commit()

        with assert_queries_count(4):
            response = test_client.get(f"/grid/ti_summaries/{DAG_ID_4}?run_ids={run_id}")
        assert response.status_code == 200
        [actual] = self._parse_ndjson(response)
        expected = {
            "dag_id": "test_dag_4",
            "run_id": "run_4-1",
            "task_instances": [
                {
                    "state": "success",
                    "task_id": "t1",
                    "task_display_name": "t1",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:00Z",
                    "min_start_date": "2025-03-01T23:59:58Z",
                },
                {
                    "state": "success",
                    "task_id": "t2",
                    "task_display_name": "t2",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:02Z",
                    "min_start_date": "2025-03-02T00:00:00Z",
                },
                {
                    "state": "success",
                    "task_id": "t7",
                    "task_display_name": "t7",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:04Z",
                    "min_start_date": "2025-03-02T00:00:02Z",
                },
                {
                    "child_states": {"success": 4},
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:12Z",
                    "min_start_date": "2025-03-02T00:00:04Z",
                    "state": "success",
                    "task_id": "task_group-1",
                    "task_display_name": "task_group-1",
                },
                {
                    "state": "success",
                    "task_id": "task_group-1.t6",
                    "task_display_name": "task_group-1.t6",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:06Z",
                    "min_start_date": "2025-03-02T00:00:04Z",
                },
                {
                    "child_states": {"success": 3},
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:12Z",
                    "min_start_date": "2025-03-02T00:00:06Z",
                    "state": "success",
                    "task_id": "task_group-1.task_group-2",
                    "task_display_name": "task_group-1.task_group-2",
                },
                {
                    "state": "success",
                    "task_id": "task_group-1.task_group-2.t3",
                    "task_display_name": "task_group-1.task_group-2.t3",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:08Z",
                    "min_start_date": "2025-03-02T00:00:06Z",
                },
                {
                    "state": "success",
                    "task_id": "task_group-1.task_group-2.t4",
                    "task_display_name": "task_group-1.task_group-2.t4",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:10Z",
                    "min_start_date": "2025-03-02T00:00:08Z",
                },
                {
                    "state": "success",
                    "task_id": "task_group-1.task_group-2.t5",
                    "task_display_name": "task_group-1.task_group-2.t5",
                    "child_states": None,
                    "dag_version_number": 1,
                    "has_note": False,
                    "max_end_date": "2025-03-02T00:00:12Z",
                    "min_start_date": "2025-03-02T00:00:10Z",
                },
            ],
        }
        for ti in expected["task_instances"]:
            ti["loop_iterations_count"] = None
            ti["iteration_progress"] = None
            ti["latest_region_id"] = None
            ti["latest_region_index"] = None
            ti["retry_at"] = None
            # mapped_task_2 expands over an upstream result that has not been pushed yet.
            ti["mapped_count"] = {
                "mapped_task_2": 0,
                "mapped_task_group.subtask": 3,
                "task_group.inner_task_group.inner_task_group_sub_task": 2,
                "task_group.mapped_task": 4,
            }.get(ti["task_id"])
        for obj in actual, expected:
            tis = obj["task_instances"]
            tis[:] = sorted(tis, key=lambda x: x["task_id"])
        assert actual == expected

    def test_grid_ti_summaries_mapped(self, session, test_client):
        run_id = "run_2"
        session.commit()

        with assert_queries_count(4):
            response = test_client.get(f"/grid/ti_summaries/{DAG_ID}?run_ids={run_id}")
        assert response.status_code == 200
        [data] = self._parse_ndjson(response)
        actual = data["task_instances"]

        def sort_dict(in_dict):
            in_dict = sorted(in_dict, key=lambda x: x["task_id"])
            out = []
            for d in in_dict:
                n = {k: d[k] for k in sorted(d, reverse=True)}
                out.append(n)
            return out

        expected = [
            {
                "child_states": {"none": 1},
                "dag_version_number": 1,
                "has_note": False,
                "task_id": "mapped_task_2",
                "task_display_name": "mapped_task_2",
                "max_end_date": None,
                "min_start_date": None,
                "state": None,
            },
            {
                "child_states": {"success": 1, "running": 1, "none": 1},
                "dag_version_number": 1,
                "has_note": False,
                "max_end_date": "2024-12-30T01:02:03Z",
                "min_start_date": "2024-12-30T01:00:00Z",
                "state": "running",
                "task_id": "mapped_task_group",
                "task_display_name": "mapped_task_group",
            },
            {
                "state": "running",
                "task_id": "mapped_task_group.subtask",
                "task_display_name": "mapped_task_group.subtask",
                "child_states": {"success": 1, "running": 1, "none": 1},
                "dag_version_number": 1,
                "has_note": False,
                "max_end_date": "2024-12-30T01:02:03Z",
                "min_start_date": "2024-12-30T01:00:00Z",
            },
            {
                "state": "success",
                "task_id": "task",
                "task_display_name": "A Beautiful Task Name \U0001f680",
                "child_states": None,
                "dag_version_number": 1,
                "has_note": False,
                "max_end_date": None,
                "min_start_date": None,
            },
            {
                "child_states": {"none": 6},
                "dag_version_number": 1,
                "has_note": False,
                "task_id": "task_group",
                "task_display_name": "task_group",
                "max_end_date": None,
                "min_start_date": None,
                "state": None,
            },
            {
                "child_states": {"none": 2},
                "dag_version_number": 1,
                "has_note": False,
                "task_id": "task_group.inner_task_group",
                "task_display_name": "task_group.inner_task_group",
                "max_end_date": None,
                "min_start_date": None,
                "state": None,
            },
            {
                "child_states": {"none": 2},
                "dag_version_number": 1,
                "has_note": False,
                "task_id": "task_group.inner_task_group.inner_task_group_sub_task",
                "task_display_name": "Inner Task Group Sub Task Label",
                "max_end_date": None,
                "min_start_date": None,
                "state": None,
            },
            {
                "child_states": {"none": 4},
                "dag_version_number": 1,
                "has_note": False,
                "task_id": "task_group.mapped_task",
                "task_display_name": "task_group.mapped_task",
                "max_end_date": None,
                "min_start_date": None,
                "state": None,
            },
        ]
        for ti in expected:
            ti["loop_iterations_count"] = None
            ti["iteration_progress"] = None
            ti["latest_region_id"] = None
            ti["latest_region_index"] = None
            ti["retry_at"] = None
            # mapped_task_2 expands over an upstream result that has not been pushed yet.
            ti["mapped_count"] = {
                "mapped_task_2": 0,
                "mapped_task_group.subtask": 3,
                "task_group.inner_task_group.inner_task_group_sub_task": 2,
                "task_group.mapped_task": 4,
            }.get(ti["task_id"])
        expected = sort_dict(expected)
        actual = sort_dict(actual)
        assert actual == expected

    def test_structure_includes_historical_removed_task_with_proper_shape(self, session, test_client):
        # Ensure the structure endpoint returns synthetic node for historical/removed task

        with assert_queries_count(7):
            response = test_client.get(f"/grid/structure/{DAG_ID_3}")
        assert response.status_code == 200
        nodes = response.json()
        # Find the historical removed task id
        t4 = next((n for n in nodes if n["id"] == TASK_ID_4), None)
        assert t4 is not None
        assert t4["label"] == TASK_ID_4
        # Optional None fields are excluded from response due to response_model_exclude_none=True
        assert "is_mapped" not in t4
        assert "children" not in t4

    def test_task_converted_to_task_group_doesnt_crash(self, session, dag_maker, test_client):
        """Test that converting a Task to a TaskGroup with same name doesn't crash grid view.

        Regression test for https://github.com/apache/airflow/issues/61208
        """

        dag_id = "test_task_to_group_conversion"

        # Version 1: task_a is a simple task
        with dag_maker(
            dag_id=dag_id,
            start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
            schedule=None,
        ):
            PythonOperator(task_id="task_a", python_callable=lambda: True)
            PythonOperator(task_id="task_b", python_callable=lambda: True)

        # Create another DagRun with the new version
        dag_maker.create_dagrun(
            run_id="test_run_1",
            run_type=DagRunType.MANUAL,
            logical_date=pendulum.datetime(2024, 1, 3, tz="UTC"),
        )

        response_v1 = test_client.get(f"/grid/structure/{dag_id}")
        assert response_v1.status_code == 200
        nodes_v1 = response_v1.json()
        assert nodes_v1 == [
            {"id": "task_a", "label": "task_a"},
            {"id": "task_b", "label": "task_b"},
        ]

        # Version 2: task_a is a TaskGroup with subtasks
        with dag_maker(
            dag_id=dag_id,
            start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
            schedule=None,
            serialized=True,
        ):
            with TaskGroup(group_id="task_a"):
                PythonOperator(task_id="task_a1", python_callable=lambda: True)
                PythonOperator(task_id="task_a2", python_callable=lambda: True)
            PythonOperator(task_id="task_b", python_callable=lambda: True)

        dag_maker.create_dagrun(
            run_id="test_run_2",
            run_type=DagRunType.MANUAL,
            logical_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        )

        # Verify v2 structure shows TaskGroup with children
        response_v2 = test_client.get(f"/grid/structure/{dag_id}")
        assert response_v2.status_code == 200
        nodes_v2 = response_v2.json()
        assert nodes_v2 == [
            {
                "id": "task_a",
                "label": "task_a",
                "children": [
                    {"id": "task_a.task_a1", "label": "task_a1"},
                    {"id": "task_a.task_a2", "label": "task_a2"},
                ],
            },
            {"id": "task_b", "label": "task_b"},
        ]

    def test_structure_filter_creating_task_group_cycle(self, dag_maker, test_client, session):
        """Dropping ``g.guard`` makes ``g.second`` a root of ``g``, so ``g`` and ``bridge`` depend on each other."""
        with dag_maker(dag_id="filtered_task_group_cycle", serialized=True, session=session):
            with TaskGroup(group_id="g"):
                first = EmptyOperator(task_id="first")
                second = EmptyOperator(task_id="second")
                guard = EmptyOperator(task_id="guard")
                guard >> second
            bridge = EmptyOperator(task_id="bridge")
            first >> bridge >> second
        dag_maker.sync_dagbag_to_db()

        response = test_client.get(
            "/grid/structure/filtered_task_group_cycle?root=g.first&include_downstream=true"
        )

        assert response.status_code == 200
        assert response.json() == [
            {"id": "bridge", "label": "bridge"},
            {
                "id": "g",
                "label": "g",
                "children": [{"id": "g.first", "label": "first"}, {"id": "g.second", "label": "second"}],
            },
        ]

    # Tests for root, include_upstream, and include_downstream parameters
    @pytest.mark.parametrize(
        ("params", "expected_task_ids", "description"),
        [
            pytest.param(
                "root=task_c",
                ["task_c"],
                "root only returns just that task",
                id="root_only",
            ),
            pytest.param(
                "root=task_c&include_upstream=true",
                ["task_a", "task_b", "task_c"],
                "root + include_upstream returns the root task and all upstream tasks",
                id="root_upstream",
            ),
            pytest.param(
                "root=task_c&include_downstream=true",
                ["task_c", "task_d", "task_e", "task_f"],
                "root + include_downstream returns the root task and all downstream tasks including historical",
                id="root_downstream_with_historical",
            ),
        ],
    )
    def test_structure_with_root_linear_dag(self, test_client, params, expected_task_ids, description):
        """Test root, include_upstream, and include_downstream parameters on linear DAG."""
        response = test_client.get(f"/grid/structure/{DAG_ID_5}?{params}")
        assert response.status_code == 200
        nodes = response.json()
        task_ids = sorted([node["id"] for node in nodes])
        assert task_ids == expected_task_ids, description

    # Tests for non-linear DAG structure
    @pytest.mark.parametrize(
        ("params", "expected_task_ids", "description"),
        [
            pytest.param(
                "root=start&include_downstream=true",
                ["branch_a", "branch_b", "end", "intermediate", "merge", "start"],
                "downstream from branch point includes both branches and all paths",
                id="nonlinear_downstream_from_start",
            ),
            pytest.param(
                "root=merge&include_upstream=true",
                ["branch_a", "branch_b", "intermediate", "merge", "start"],
                "upstream from merge point includes all upstream branches",
                id="nonlinear_upstream_to_merge",
            ),
            pytest.param(
                "root=branch_a&include_downstream=true",
                ["branch_a", "end", "intermediate", "merge"],
                "downstream from one branch follows that branch's path",
                id="nonlinear_downstream_from_branch",
            ),
            pytest.param(
                "root=branch_a&include_upstream=true",
                ["branch_a", "start"],
                "upstream from one branch returns its upstream only",
                id="nonlinear_upstream_from_branch",
            ),
            pytest.param(
                "root=intermediate&include_upstream=true&include_downstream=true",
                ["branch_a", "end", "intermediate", "merge", "start"],
                "both directions from intermediate node includes its upstream and downstream paths",
                id="nonlinear_both_directions_from_intermediate",
            ),
        ],
    )
    def test_structure_with_root_nonlinear_dag(self, test_client, params, expected_task_ids, description):
        """Test root, include_upstream, and include_downstream parameters on non-linear DAG."""
        response = test_client.get(f"/grid/structure/{DAG_ID_6}?{params}")
        assert response.status_code == 200
        nodes = response.json()
        task_ids = sorted([node["id"] for node in nodes])
        assert task_ids == expected_task_ids, description

    # Tests for depth parameter
    @pytest.mark.parametrize(
        ("dag_id", "params", "expected_task_ids", "description"),
        [
            pytest.param(
                DAG_ID_5,
                "root=task_a&include_downstream=true&depth=1",
                ["task_a", "task_b"],
                "depth=1 downstream returns only immediate downstream tasks",
                id="linear_downstream_depth_1",
            ),
            pytest.param(
                DAG_ID_5,
                "root=task_a&include_downstream=true&depth=2",
                ["task_a", "task_b", "task_c"],
                "depth=2 downstream returns tasks within 2 levels downstream",
                id="linear_downstream_depth_2",
            ),
            pytest.param(
                DAG_ID_5,
                "root=task_d&include_upstream=true&depth=1",
                ["task_c", "task_d"],
                "depth=1 upstream returns only immediate upstream tasks",
                id="linear_upstream_depth_1",
            ),
            pytest.param(
                DAG_ID_5,
                "root=task_d&include_upstream=true&depth=2",
                ["task_b", "task_c", "task_d"],
                "depth=2 upstream returns tasks within 2 levels upstream",
                id="linear_upstream_depth_2",
            ),
            pytest.param(
                DAG_ID_5,
                "root=task_c&include_upstream=true&include_downstream=true&depth=1",
                ["task_b", "task_c", "task_d"],
                "depth=1 in both directions returns adjacent tasks",
                id="linear_both_directions_depth_1",
            ),
            pytest.param(
                DAG_ID_6,
                "root=start&include_downstream=true&depth=1",
                ["branch_a", "branch_b", "start"],
                "depth=1 downstream in nonlinear DAG includes both branches",
                id="nonlinear_downstream_depth_1",
            ),
            pytest.param(
                DAG_ID_6,
                "root=merge&include_upstream=true&depth=1",
                ["branch_b", "intermediate", "merge"],
                "depth=1 upstream in nonlinear DAG includes immediate upstream tasks",
                id="nonlinear_upstream_depth_1",
            ),
            pytest.param(
                DAG_ID_5,
                "root=task_c&include_downstream=true&depth=0",
                ["task_c"],
                "depth=0 returns only the root task",
                id="depth_zero",
            ),
        ],
    )
    def test_structure_with_depth(self, test_client, dag_id, params, expected_task_ids, description):
        """Test depth parameter limits the number of levels returned in various scenarios."""
        response = test_client.get(f"/grid/structure/{dag_id}?{params}")
        assert response.status_code == 200
        nodes = response.json()
        task_ids = sorted([node["id"] for node in nodes])
        assert task_ids == expected_task_ids, description

    def test_grid_ti_summaries_has_note(self, session, test_client):
        """has_note is true when a TaskInstanceNote exists for a TI, false otherwise."""
        ti = session.scalar(
            select(TaskInstance).where(TaskInstance.run_id == "run_1", TaskInstance.task_id == TASK_ID)
        )
        ti.task_instance_note = TaskInstanceNote(content="test note")
        session.commit()

        response = test_client.get(f"/grid/ti_summaries/{DAG_ID}?run_ids=run_1")
        assert response.status_code == 200
        [data] = self._parse_ndjson(response)
        by_task_id = {ti["task_id"]: ti for ti in data["task_instances"]}

        assert by_task_id[TASK_ID]["has_note"] is True
        assert all(not ti["has_note"] for task_id, ti in by_task_id.items() if task_id != TASK_ID)

    @staticmethod
    def _store_iteration_progress(session, ti: TaskInstance, value: str) -> None:
        session.add(
            TaskStateStoreModel(
                dag_run_id=ti.dag_run.id,
                dag_id=ti.dag_id,
                run_id=ti.run_id,
                task_id=ti.task_id,
                region_id=ti.region_id,
                region_index=ti.region_index,
                key="_iterable_progress",
                value=value,
            )
        )

    def _iteration_progress_by_task_id(self, test_client, run_id: str) -> dict[str, dict | None]:
        response = test_client.get(f"/grid/ti_summaries/{DAG_ID}?run_ids={run_id}")
        assert response.status_code == 200
        [data] = self._parse_ndjson(response)
        return {ti["task_id"]: ti["iteration_progress"] for ti in data["task_instances"]}

    def test_grid_ti_summaries_iteration_progress_of_a_running_task(self, session, test_client):
        ti = session.scalar(
            select(TaskInstance).where(TaskInstance.run_id == "run_1", TaskInstance.task_id == TASK_ID)
        )
        ti.state = TaskInstanceState.RUNNING
        self._store_iteration_progress(
            session,
            ti,
            json.dumps({"total": 10, "succeeded": 4, "skipped": 1, "failed": 2}),
        )
        session.commit()

        progress = self._iteration_progress_by_task_id(test_client, "run_1")

        assert progress.pop(TASK_ID) == {"total": 10, "succeeded": 4, "skipped": 1, "failed": 2}
        assert set(progress.values()) == {None}

    @pytest.mark.parametrize(
        ("totals", "expected_total"),
        [
            pytest.param([5, 7, 1, 2], 15, id="every-instance-resolved-its-input"),
            pytest.param([5, None, 1, 2], None, id="an-instance-has-not-resolved-its-input"),
            pytest.param([5, 7, 1], None, id="an-instance-has-not-written-its-progress"),
        ],
    )
    def test_grid_ti_summaries_iteration_progress_adds_up_the_instances_of_a_task(
        self, session, test_client, totals, expected_total
    ):
        """A task that runs as several instances shows how far all of them got, the finished ones included."""
        task_id = f"{TASK_GROUP_ID}.{MAPPED_TASK_ID}"
        running, *others = session.scalars(
            select(TaskInstance)
            .where(TaskInstance.run_id == "run_1", TaskInstance.task_id == task_id)
            .order_by(TaskInstance.map_index)
        ).all()
        running.state = TaskInstanceState.RUNNING
        # An instance past the totals given is still queued and has written nothing.
        for position, ti in enumerate(others, start=1):
            ti.state = TaskInstanceState.SUCCESS if position < len(totals) else TaskInstanceState.QUEUED
        for ti, total in zip((running, *others), totals):
            self._store_iteration_progress(
                session,
                ti,
                json.dumps({"total": total, "succeeded": 2, "skipped": 0, "failed": 1}),
            )
        session.commit()

        progress = self._iteration_progress_by_task_id(test_client, "run_1")

        assert progress[task_id] == {
            "total": expected_total,
            "succeeded": 2 * len(totals),
            "skipped": 0,
            "failed": len(totals),
        }
        # The group the task is in shows its state, not a progress.
        assert progress[TASK_GROUP_ID] is None

    @pytest.mark.parametrize(
        ("state", "value"),
        [
            pytest.param(
                TaskInstanceState.SUCCESS,
                json.dumps({"total": 3, "succeeded": 3, "skipped": 0, "failed": 0}),
                id="not-running",
            ),
            pytest.param(TaskInstanceState.RUNNING, "not json", id="unreadable-value"),
            pytest.param(
                TaskInstanceState.RUNNING,
                json.dumps({"__airflow_state_ref__": "file:///state/ref"}),
                id="reference-to-an-offloaded-value",
            ),
        ],
    )
    def test_grid_ti_summaries_without_iteration_progress(self, session, test_client, state, value):
        ti = session.scalar(
            select(TaskInstance).where(TaskInstance.run_id == "run_1", TaskInstance.task_id == TASK_ID)
        )
        ti.state = state
        self._store_iteration_progress(session, ti, value)
        session.commit()

        assert self._iteration_progress_by_task_id(test_client, "run_1")[TASK_ID] is None

    def test_grid_ti_summaries_retry_at_only_for_a_single_task_instance(self, session, test_client):
        retry_at = pendulum.DateTime(2024, 12, 30, 3, 0, 0, tzinfo=pendulum.UTC)
        waiting = session.scalars(
            select(TaskInstance).where(
                TaskInstance.run_id == "run_2",
                (TaskInstance.task_id == TASK_ID)
                | ((TaskInstance.task_id == "mapped_task_group.subtask") & (TaskInstance.map_index == 2)),
            )
        ).all()
        for ti in waiting:
            ti.state = TaskInstanceState.UP_FOR_RETRY
            ti.retry_at = retry_at
        session.commit()

        response = test_client.get(f"/grid/ti_summaries/{DAG_ID}?run_ids=run_2")
        assert response.status_code == 200
        [data] = self._parse_ndjson(response)
        by_task_id = {ti["task_id"]: ti for ti in data["task_instances"]}

        assert by_task_id[TASK_ID]["retry_at"] == "2024-12-30T03:00:00Z"
        assert by_task_id["mapped_task_group.subtask"]["retry_at"] is None
        assert by_task_id["mapped_task_group"]["retry_at"] is None

    @pytest.mark.parametrize(
        ("filters", "expected_start"),
        [
            ({"start_date_gte": "2024-12-30T00:00:00Z"}, "2024-12-31T00:00:00Z"),
            ({"end_date_lte": "2024-12-02T00:00:00Z"}, "2024-12-01T00:00:00Z"),
            ({"start_date_gte": "2025-01-01T00:00:00Z"}, None),
        ],
    )
    def test_grid_ti_summaries_filters_mapped_tasks_and_groups(
        self, session, test_client, filters, expected_start
    ):
        tis = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == DAG_ID, TaskInstance.run_id == "run_1")
        ).all()
        for ti in tis:
            ti.start_date = timezone.datetime(2024, 12, 1)
            ti.end_date = ti.start_date + timedelta(minutes=1)
            if ti.task_id == f"{TASK_GROUP_ID}.{MAPPED_TASK_ID}" and ti.map_index == 1:
                ti.start_date = timezone.datetime(2024, 12, 31)
                ti.end_date = ti.start_date + timedelta(minutes=1)
        session.commit()

        response = test_client.get(f"/grid/ti_summaries/{DAG_ID}", params={"run_ids": ["run_1"], **filters})
        assert response.status_code == 200
        [summary] = self._parse_ndjson(response)
        if expected_start is None:
            assert summary["task_instances"] == []
        else:
            by_task_id = {ti["task_id"]: ti for ti in summary["task_instances"]}
            for task_id in (TASK_GROUP_ID, f"{TASK_GROUP_ID}.{MAPPED_TASK_ID}"):
                assert by_task_id[task_id]["min_start_date"] == expected_start
                assert by_task_id[task_id]["max_end_date"] == (
                    timezone.parse(expected_start) + timedelta(minutes=1)
                ).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _parse_ndjson(response) -> list[dict]:
        """Parse NDJSON streaming response into a list of dicts."""
        return [json.loads(line) for line in response.text.splitlines() if line.strip()]

    @pytest.mark.parametrize(
        ("archived_state", "retry_state", "filters", "expected_state", "expected_end"),
        [
            (
                "success",
                "success",
                {"end_date_lte": "2024-12-02T00:00:00Z"},
                "success",
                "2024-12-01T00:01:00Z",
            ),
            (
                "success",
                "up_for_retry",
                {"end_date_lte": "2024-12-02T00:00:00Z"},
                "success",
                "2024-12-01T00:01:00Z",
            ),
            (
                "failed",
                "success",
                {"start_date_gte": "2024-12-01T00:00:00Z"},
                "success",
                "2024-12-31T00:01:00Z",
            ),
            ("failed", "success", {"end_date_lte": "2024-12-02T00:00:00Z"}, "failed", "2024-12-01T00:01:00Z"),
        ],
    )
    def test_grid_ti_summaries_filters_archived_group_attempts(
        self,
        dag_maker,
        session,
        test_client,
        archived_state,
        retry_state,
        filters,
        expected_state,
        expected_end,
    ):
        with dag_maker("filtered_group_history", serialized=True):
            with TaskGroup(group_id="group"):
                EmptyOperator(task_id="work")
        run = dag_maker.create_dagrun()
        first = run.task_instances[0]
        first.try_number = 1
        first.state = archived_state
        first.start_date = timezone.datetime(2024, 12, 1)
        first.end_date = first.start_date + timedelta(minutes=1)
        first.archive(reason="cleared", session=session)
        retry = TaskInstance(
            task=dag_maker.serialized_dag.get_task("group.work"),
            run_id=run.run_id,
            dag_version_id=first.dag_version_id,
            region_id=first.region_id,
            region_index=first.region_index,
        )
        retry.try_number = 2
        retry.state = retry_state
        retry.start_date = (
            first.start_date
            if retry_state == TaskInstanceState.UP_FOR_RETRY
            else timezone.datetime(2024, 12, 31)
        )
        retry.end_date = retry.start_date + timedelta(minutes=1)
        session.add(retry)
        session.commit()

        response = test_client.get(
            f"/grid/ti_summaries/{run.dag_id}",
            params={"run_ids": [run.run_id], **filters},
        )
        assert response.status_code == 200
        [summary] = self._parse_ndjson(response)
        group = next(ti for ti in summary["task_instances"] if ti["task_id"] == "group")
        assert group["min_start_date"] == "2024-12-01T00:00:00Z"
        assert group["max_end_date"] == expected_end
        assert group["state"] == expected_state
        assert group["child_states"] == {expected_state: 1}

    @pytest.mark.parametrize("current_state", [TaskInstanceState.SUCCESS, TaskInstanceState.RUNNING])
    def test_filtered_mapped_retries_count_each_coordinate_once(self, session, test_client, current_state):
        task_id = f"{TASK_GROUP_ID}.{MAPPED_TASK_ID}"
        tis = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == DAG_ID,
                TaskInstance.run_id == "run_1",
                TaskInstance.task_id == task_id,
            )
        ).all()
        assert {ti.region_index for ti in tis} == {0, 1, 2, 3}
        for ti in tis:
            ti.state = TaskInstanceState.FAILED
            ti.try_number = 1
            ti.start_date = timezone.datetime(2024, 12, 1)
            ti.end_date = ti.start_date + timedelta(minutes=1)
            current = ti.prepare_db_for_next_try(session=session)
            current.state = current_state
            current.start_date = timezone.datetime(2024, 12, 31)
            current.end_date = (
                current.start_date + timedelta(minutes=1)
                if current_state == TaskInstanceState.SUCCESS
                else None
            )
        session.commit()

        response = test_client.get(
            f"/grid/ti_summaries/{DAG_ID}",
            params={"run_ids": ["run_1"], "start_date_gte": "2024-12-01T00:00:00Z"},
        )
        assert response.status_code == 200
        [summary] = self._parse_ndjson(response)
        mapped = next(ti for ti in summary["task_instances"] if ti["task_id"] == task_id)
        assert mapped["child_states"] == {current_state: 4}
        assert mapped["state"] == current_state
        assert mapped["min_start_date"] == "2024-12-01T00:00:00Z"
        expected_day = 31 if current_state == TaskInstanceState.SUCCESS else 1
        assert mapped["max_end_date"] == f"2024-12-{expected_day:02}T00:01:00Z"

    def test_filtered_archived_attempt_does_not_choose_an_old_group_structure(
        self, dag_maker, session, test_client
    ):
        dag_id = "filtered_versioned_group"
        with dag_maker(dag_id, serialized=True):
            EmptyOperator(task_id="a")
        run = dag_maker.create_dagrun(run_id="version_1")
        archived = run.task_instances[0]
        archived.try_number = 1
        archived.state = TaskInstanceState.SUCCESS
        archived.start_date = timezone.datetime(2024, 12, 1)
        archived.end_date = archived.start_date + timedelta(minutes=1)
        archived.archive(reason="cleared", session=session)

        with dag_maker(dag_id, serialized=True):
            EmptyOperator(task_id="a")
            with TaskGroup(group_id="group"):
                EmptyOperator(task_id="work")
        dag_maker.create_dagrun(run_id="version_2", logical_date=timezone.datetime(2024, 12, 31))
        version_id = session.scalar(
            select(DagVersion.id)
            .where(DagVersion.dag_id == dag_id)
            .order_by(DagVersion.version_number.desc())
            .limit(1)
        )
        for task_id, day in [("a", 31), ("group.work", 1)]:
            ti = TaskInstance(
                task=dag_maker.serialized_dag.get_task(task_id),
                run_id=run.run_id,
                dag_version_id=archived.dag_version_id if task_id == "a" else version_id,
                region_id=archived.region_id,
                region_index=archived.region_index,
            )
            ti.state = TaskInstanceState.SUCCESS
            ti.start_date = timezone.datetime(2024, 12, day)
            ti.end_date = ti.start_date + timedelta(minutes=1)
            session.add(ti)
        session.commit()

        for filters in ({}, {"end_date_lte": "2024-12-02T00:00:00Z"}):
            response = test_client.get(
                f"/grid/ti_summaries/{dag_id}",
                params={"run_ids": [run.run_id], **filters},
            )
            assert response.status_code == 200
            [summary] = self._parse_ndjson(response)
            group = next(ti for ti in summary["task_instances"] if ti["task_id"] == "group")
            assert group["min_start_date"] == "2024-12-01T00:00:00Z"
            assert group["max_end_date"] == "2024-12-01T00:01:00Z"
            child = next(ti for ti in summary["task_instances"] if ti["task_id"] == "group.work")
            assert child["state"] == TaskInstanceState.SUCCESS
            assert group["child_states"] == {"success": 1}

    def test_grid_ti_summaries_stream_returns_all_runs(self, session, test_client):
        """Streaming endpoint returns one NDJSON line per requested run_id."""
        session.commit()

        run_ids = ["run_1", "run_2"]
        response = test_client.get(f"/grid/ti_summaries/{DAG_ID}", params={"run_ids": run_ids})
        assert response.status_code == 200
        assert "ndjson" in response.headers.get("content-type", "")

        summaries = self._parse_ndjson(response)
        assert len(summaries) == len(run_ids)
        returned_run_ids = {s["run_id"] for s in summaries}
        assert returned_run_ids == set(run_ids)

        for summary in summaries:
            assert summary["dag_id"] == DAG_ID
            assert len(summary["task_instances"]) > 0

    def test_grid_ti_summaries_stream_skips_missing_runs(self, session, test_client):
        """Streaming endpoint silently skips run_ids that have no task instances."""
        session.commit()

        response = test_client.get(
            f"/grid/ti_summaries/{DAG_ID}", params={"run_ids": ["run_1", "nonexistent_run"]}
        )
        assert response.status_code == 200
        summaries = self._parse_ndjson(response)
        assert len(summaries) == 1
        assert summaries[0]["run_id"] == "run_1"

    def test_grid_ti_summaries_stream_empty_run_ids(self, session, test_client):
        """Streaming endpoint with no run_ids returns an empty body."""
        session.commit()

        response = test_client.get(f"/grid/ti_summaries/{DAG_ID}")
        assert response.status_code == 200
        assert self._parse_ndjson(response) == []

    def test_grid_ti_summaries_stream_deduplicates_serdag_loads(self, session, test_client):
        """Serialized Dag is loaded once even when multiple runs share the same version."""
        session.commit()

        run_ids = ["run_1", "run_2"]
        # 2 auth queries + 1 serdag query shared across both runs
        # + 1 TI query per run = 5 total (not 1 serdag per run which would be 6+).
        with assert_queries_count(5):
            response = test_client.get(f"/grid/ti_summaries/{DAG_ID}", params={"run_ids": run_ids})
        assert response.status_code == 200
        assert len(self._parse_ndjson(response)) == len(run_ids)


class TestGetLoopSummaryEndpoint:
    gate_task_id = "body.__loop_gate"

    @pytest.mark.parametrize(
        ("until", "expected"),
        [
            (
                lambda loop: LoopDecision(stop=loop.index >= 2, reason=f"iteration {loop.index} decided"),
                ["iteration 1 decided", "iteration 2 decided"],
            ),
            (lambda loop: loop.index >= 2, [None, None]),
            (lambda loop: LoopDecision(stop=loop.index >= 2), [None, None]),
        ],
        ids=["with_reason", "plain_bool", "decision_without_reason"],
    )
    def test_loop_summary_reports_the_reason_of_each_iteration(self, test_client, dag_maker, until, expected):
        @task
        def work():
            return 1

        @task_group
        def body():
            work()

        with dag_maker(serialized=False) as dag:
            body.loop(max_iterations=3, until=until)
        run = dag.test()

        response = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body")

        assert response.status_code == 200, response.text
        iterations = response.json()["iterations"]
        assert [iteration.get("decision_reason") for iteration in iterations] == expected
        assert all(
            "decision_reason" not in iteration
            for iteration in iterations
            if iteration.get("decision_reason") is None
        )

    @pytest.fixture
    def executed_fixed_loop(self, dag_maker):
        @task
        def work():
            return 1

        @task_group
        def body():
            """Repeat the work in this run's definition."""
            work()

        @task
        def finish():
            return "done"

        with dag_maker(serialized=False) as dag:
            body.loop(max_iterations=3) >> finish()
        return dag.test()

    def test_fixed_loop_summary_reads_live_iterations(self, test_client, executed_fixed_loop, session):
        run = executed_fixed_loop
        path = f"/grid/loop/{run.dag_id}/{run.run_id}/body"
        with capture_orm_selects("task_instance") as statements:
            response = test_client.get(path)
        assert response.status_code == 200, response.text
        member_queries = [statement for statement in statements if "task_instance.region_index" in statement]
        assert len(member_queries) == 1
        assert "task_instance.task_id IN (" in member_queries[0]
        assert "'body.work'" in member_queries[0]
        assert "finish" not in member_queries[0]
        assert not any("task_instance_note" in statement for statement in statements)
        summary = response.json()
        assert summary["status"] == "ran_to_cap"
        assert summary["reason"] == "cap_reached"
        assert summary["exit_criteria_name"] is None
        assert "exit_task_id" not in summary
        assert summary["iterations_ran"] == 3
        assert [iteration["index"] for iteration in summary["iterations"]] == [1, 2, 3]
        family = summary["loop_region_id"]
        assert summary["loop_regions"] == [{"region_id": family}]
        assert test_client.get(path, params={"loop_region_id": str(uuid4())}).status_code == 404

        gate = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.task_id == self.gate_task_id,
                TaskInstance.region_index == 2,
            )
        )
        clear_loop_task_instances([gate], session=session, later_loop_iterations=True)
        session.commit()
        current = test_client.get(path).json()
        assert [iteration["index"] for iteration in current["iterations"]] == [1, 2]
        assert current["loop_region_id"] == family
        assert current["status"] == "running"

    def test_summary_reports_one_invocation_across_a_fork_after_gate_clear(
        self, test_client, executed_fixed_loop, session
    ):
        run = executed_fixed_loop
        path = f"/grid/loop/{run.dag_id}/{run.run_id}/body"
        initial = test_client.get(path).json()
        family = initial["loop_region_id"]
        gate = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.task_id == self.gate_task_id,
                TaskInstance.region_index == 1,
            )
        )
        clear_loop_task_instances([gate], session=session, later_loop_iterations=True)
        fork = session.scalar(select(DynamicRegion).where(DynamicRegion.forked_from_region_id.is_not(None)))
        dag = DBDagBag().get_dag(run.created_dag_version_id, session=session)
        for index in (2, 3):
            for task_id in ("body.work", self.gate_task_id):
                session.add(
                    TaskInstance(
                        task=dag.get_task(task_id),
                        run_id=run.run_id,
                        dag_version_id=run.created_dag_version_id,
                        region_id=fork.id,
                        region_index=index,
                        state=TaskInstanceState.SUCCESS,
                    )
                )
        session.commit()

        summary = test_client.get(path).json()

        assert summary["loop_region_id"] == family
        assert summary["loop_regions"] == [{"region_id": family}]
        assert [iteration["index"] for iteration in summary["iterations"]] == [1, 2, 3]
        assert test_client.get(path, params={"loop_region_id": str(fork.id)}).status_code == 404

    @pytest.mark.parametrize(("gate_state", "expected"), [("skipped", "skipped"), ("failed", "failed")])
    def test_summary_does_not_guess_condition_failure(
        self, test_client, executed_fixed_loop, session, gate_state, expected
    ):
        run = executed_fixed_loop
        path = f"/grid/loop/{run.dag_id}/{run.run_id}/body"
        gate = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.task_id == self.gate_task_id,
                TaskInstance.region_index == 3,
            )
        )
        gate.state = TaskInstanceState(gate_state)
        session.commit()
        result = test_client.get(path).json()
        assert result["status"] == expected
        assert result["reason"] == ("iteration_failed" if gate_state == "failed" else None)

    def test_loop_history_and_structure_use_pinned_contract(self, test_client, executed_fixed_loop):
        run = executed_fixed_loop
        response = test_client.get(f"/grid/loop-history/{run.dag_id}/body")
        assert response.status_code == 200, response.text
        result = response.json()["runs"][-1]
        assert result["iterations_ran"] == 3
        assert result["max_iterations"] == 3
        response = test_client.get(f"/grid/structure/{run.dag_id}")
        assert response.status_code == 200, response.text
        assert response.json()[0]["is_loop"] is True
        assert response.json()[0].get("is_mapped") is None
        assert response.json()[0]["loop_max_iterations"] == 3
        assert response.json()[0].get("loop_exit_task_id") is None

    def test_loop_metadata_reads_no_gate_for_a_fixed_count_loop(self, executed_fixed_loop, session):
        run = executed_fixed_loop
        dag = DBDagBag().get_dag(run.created_dag_version_id, session=session)
        group = dag.task_group.get_task_group_dict()["body"]
        del group.dag.task_dict[group.gate_task_id]

        assert loop_metadata(group) == {
            "is_loop": True,
            "loop_max_iterations": 3,
            "loop_exit_task_id": None,
            "loop_exit_criteria_doc": None,
        }

    def test_filtered_loop_retries_preserve_iterations(self, executed_fixed_loop, session, test_client):
        run = executed_fixed_loop
        tis = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.task_id == "body.work",
            )
        ).all()
        assert {ti.region_index for ti in tis} == {1, 2, 3}
        for ti in tis:
            ti.state = TaskInstanceState.FAILED
            ti.start_date = timezone.datetime(2024, 12, 1)
            ti.end_date = ti.start_date + timedelta(minutes=1)
            current = ti.prepare_db_for_next_try(session=session)
            current.state = TaskInstanceState.SUCCESS
            current.start_date = timezone.datetime(2024, 12, 31)
            current.end_date = current.start_date + timedelta(minutes=1)
        session.commit()

        response = test_client.get(
            f"/grid/ti_summaries/{run.dag_id}",
            params={
                "run_ids": [run.run_id],
                "start_date_gte": "2024-12-01T00:00:00Z",
                "end_date_lte": "2025-01-01T00:00:00Z",
            },
        )
        assert response.status_code == 200
        [summary] = TestGetGridDataEndpoint._parse_ndjson(response)
        work = next(ti for ti in summary["task_instances"] if ti["task_id"] == "body.work")
        assert work["state"] == TaskInstanceState.SUCCESS
        body = next(ti for ti in summary["task_instances"] if ti["task_id"] == "body")
        # Each iteration contains both the work task and the loop gate.
        assert body["child_states"] == {"success": 6}
        assert body["loop_iterations_count"] == 3
        assert work["latest_region_index"] == 3
        assert work["min_start_date"] == "2024-12-01T00:00:00Z"
        assert work["max_end_date"] == "2024-12-31T00:01:00Z"

    def test_ti_summaries_stream_rows_after_the_first(self, executed_fixed_loop, session):
        run = executed_fixed_loop
        rows = session.execute(
            select(
                TaskInstance.task_id,
                TaskInstance.region_id,
                TaskInstance.region_index,
                TaskInstance.state,
                TaskInstance.dag_version_id,
                TaskInstance.start_date,
                TaskInstance.end_date,
            )
            .where(TaskInstance.dag_id == run.dag_id, TaskInstance.run_id == run.run_id)
            .order_by(TaskInstance.task_id)
        ).all()
        consumed = []
        consumed_when_dag_loaded = []

        def stream():
            for row in rows:
                consumed.append(row)
                yield row

        def record_consumed_rows(*args, **kwargs):
            consumed_when_dag_loaded.append(len(consumed))
            return real_get_serdag(*args, **kwargs)

        real_get_serdag = grid_route._get_serdag
        with mock.patch.object(grid_route, "_get_serdag", autospec=True, side_effect=record_consumed_rows):
            summary = _build_ti_summaries(run.dag_id, run.run_id, stream(), session, dag_bag=DBDagBag())

        assert consumed_when_dag_loaded == [1]
        assert len(consumed) == len(rows)
        body = next(ti for ti in summary["task_instances"] if ti["task_id"] == "body")
        assert body["loop_iterations_count"] == 3

    def test_grid_does_not_count_an_iteration_that_has_not_started(
        self, test_client, executed_fixed_loop, session
    ):
        run = executed_fixed_loop
        for ti in session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.region_index == 2,
            )
        ):
            ti.state = None
            ti.start_date = None
            ti.end_date = None
        session.commit()

        response = test_client.get(f"/grid/ti_summaries/{run.dag_id}", params={"run_ids": [run.run_id]})
        tasks = json.loads(response.text)["task_instances"]
        summary = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body").json()

        assert next(ti for ti in tasks if ti["task_id"] == "body")["loop_iterations_count"] == 2
        assert summary["iterations_ran"] == 2

    def test_grid_counts_every_pass_but_links_to_the_newest(self, test_client, executed_fixed_loop, session):
        run = executed_fixed_loop
        # Clearing one pass without its later iterations puts an earlier pass back to work while
        # a later one stays finished.
        for ti in session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.task_id == "body.work",
                TaskInstance.region_index == 1,
            )
        ):
            ti.state = TaskInstanceState.RUNNING
        session.commit()

        response = test_client.get(f"/grid/ti_summaries/{run.dag_id}", params={"run_ids": [run.run_id]})
        by_task_id = {ti["task_id"]: ti for ti in json.loads(response.text)["task_instances"]}

        # States are aggregated onto the group. The cell stands for the loop's work, so the
        # re-running pass shows rather than being hidden behind the finished later ones.
        assert by_task_id["body"]["child_states"]["running"] == 1
        # The later passes still count; a floor rather than a total, so the loop's own gate
        # tasks do not pin this.
        assert by_task_id["body"]["child_states"]["success"] >= 2
        # The coordinate is recorded per row, and a link still has to address one, so it stays
        # on the newest pass even though an earlier one is the thing now running.
        assert by_task_id["body.work"]["latest_region_index"] == 3

    def test_loop_history_reads_runs_in_a_fixed_number_of_queries(self, test_client, dag_maker, session):
        @task
        def work():
            return 1

        @task_group
        def body():
            work()

        with dag_maker(serialized=True) as dag:
            body.loop(max_iterations=2)
        runs = []
        for index in range(3):
            run = dag_maker.create_dagrun(
                run_id=f"history_{index}", logical_date=timezone.datetime(2025, 1, 1 + index)
            )
            region = DynamicRegion.get_or_create(
                dag_id=run.dag_id, run_id=run.run_id, node_id="body", session=session
            )
            session.add(region)
            session.flush()
            for ti in run.task_instances:
                ti.region_id, ti.region_index, ti.state = region.id, 1, TaskInstanceState.SUCCESS
                later = TaskInstance(
                    task=dag.get_task(ti.task_id),
                    run_id=run.run_id,
                    dag_version_id=ti.dag_version_id,
                    region_id=region.id,
                    region_index=2,
                    state=TaskInstanceState.FAILED
                    if index == 1 and ti.task_id == "body.work"
                    else TaskInstanceState.SUCCESS,
                )
                session.add(later)
            runs.append(run)
        session.commit()
        path = f"/grid/loop-history/{dag.dag_id}/body"

        with (
            capture_orm_selects("task_instance") as one_run_tis,
            capture_orm_selects("dynamic_region") as one_run_regions,
        ):
            test_client.get(path, params={"limit": 1})
        with (
            capture_orm_selects("task_instance") as all_runs_tis,
            capture_orm_selects("dynamic_region") as all_runs_regions,
            capture_orm_selects("xcom_v2") as all_runs_xcoms,
        ):
            response = test_client.get(path, params={"limit": 3})

        assert len(all_runs_tis) == len(one_run_tis)
        assert len(all_runs_regions) == len(one_run_regions)
        assert all_runs_xcoms == []
        assert [(run["run_id"], run["status"]) for run in response.json()["runs"]] == [
            ("history_0", "ran_to_cap"),
            ("history_1", "failed"),
            ("history_2", "ran_to_cap"),
        ]

    def test_loop_blocked_by_an_upstream_failure_is_failed_without_a_failing_task(
        self, test_client, dag_maker, session
    ):
        @task
        def work():
            return 1

        @task_group
        def body():
            work()

        with dag_maker():
            body.loop(max_iterations=3)
        run = dag_maker.create_dagrun()
        for ti in run.get_task_instances(session=session):
            ti.state = TaskInstanceState.UPSTREAM_FAILED
        session.commit()

        summary = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body").json()

        assert summary["status"] == "failed"
        assert summary["iterations_ran"] == 0
        assert summary["failed_at_iteration"] is None
        assert summary["reason"] is None
        assert summary["reason_task_id"] is None

    def test_loop_failure_names_the_task_that_failed_not_its_upstream_failed_neighbour(
        self, test_client, executed_fixed_loop, session
    ):
        run = executed_fixed_loop
        for task_id, state in (
            ("body.work", TaskInstanceState.FAILED),
            ("body.__loop_gate", TaskInstanceState.UPSTREAM_FAILED),
        ):
            ti = session.scalar(
                select(TaskInstance).where(
                    TaskInstance.run_id == run.run_id,
                    TaskInstance.task_id == task_id,
                    TaskInstance.region_index == 1,
                )
            )
            ti.state = state
        session.commit()

        summary = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body").json()

        assert summary["status"] == "failed"
        assert summary["failed_at_iteration"] == 1
        assert summary["reason"] == "iteration_failed"
        assert summary["reason_task_id"] == "body.work"

    def test_loop_summary_missing_run(self, test_client):
        assert test_client.get("/grid/loop/absent/run/body").status_code == 404

    def test_manually_completed_gate_does_not_report_running_forever(self, test_client, dag_maker, session):
        @task
        def work():
            return 1

        @task_group
        def body():
            work()

        with dag_maker():
            body.loop(max_iterations=3)
        run = dag_maker.create_dagrun()
        for ti in run.get_task_instances(session=session):
            ti.state = TaskInstanceState.SUCCESS
        session.commit()
        response = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body")
        assert response.status_code == 200, response.text
        assert response.json()["status"] == "stopped_early"
        assert response.json()["reason"] is None

    def test_loop_summary_and_grid_do_not_count_mapped_slots_as_iterations(self, test_client, dag_maker):
        @task
        def work(value):
            return value

        @task_group
        def body():
            work.expand(value=[1, 2, 3])

        with dag_maker(serialized=False) as dag:
            body.loop(max_iterations=2)
        run = dag.test()
        response = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body")
        assert response.status_code == 200, response.text
        assert response.json()["iterations_ran"] == 2
        assert [iteration["index"] for iteration in response.json()["iterations"]] == [1, 2]
        response = test_client.get(f"/grid/ti_summaries/{run.dag_id}", params={"run_ids": [run.run_id]})
        assert response.status_code == 200, response.text
        tasks = json.loads(response.text)["task_instances"]
        assert next(ti for ti in tasks if ti["task_id"] == "body")["loop_iterations_count"] == 2
        assert next(ti for ti in tasks if ti["task_id"] == "body.work")["loop_iterations_count"] is None

    def test_summary_keeps_pinned_loop_after_run_moves_to_definition_without_loop(
        self, test_client, executed_fixed_loop, dag_maker, session
    ):
        run = executed_fixed_loop

        @task
        def finish():
            return "new definition"

        with dag_maker(dag_id=run.dag_id):
            finish()
        dag_maker.create_dagrun(run_id="new_definition")
        outside = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id,
                TaskInstance.run_id == run.run_id,
                TaskInstance.task_id == "finish",
            )
        )
        old_version = outside.dag_version_id
        clear_task_instances([outside], session=session, run_on_latest_version=True)
        session.commit()
        run = session.get(DagRun, run.id, populate_existing=True)
        assert run.created_dag_version_id != old_version
        path = f"/grid/loop/{run.dag_id}/{run.run_id}/body"
        response = test_client.get(path)
        assert response.status_code == 200, response.text
        assert response.json()["status"] == "removed"
        assert response.json()["max_iterations"] == 3
        assert [iteration["state"] for iteration in response.json()["iterations"]] == ["removed"] * 3

    def test_summary_separates_stopping_below_the_cap_from_reaching_it(self, test_client, dag_maker):
        """A loop that converges one pass below its cap stopped early; it did not run to the cap."""

        @task
        def work():
            return 1

        @task_group
        def body():
            work()

        def converged(*, loop):
            return loop.index == 2

        with dag_maker(serialized=False) as dag:
            body.loop(max_iterations=3, until=converged)
        run = dag.test()

        summary = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body").json()

        # A zero-based cap check reads the second of three passes as the cap and says ran_to_cap.
        assert summary["status"] == "stopped_early"
        assert summary["stopped_at_iteration"] == 2
        assert summary["reason"] is None
        assert summary["iterations_ran"] == 2

    def test_condition_docstring_reaches_loop_summary_and_structure(self, test_client, dag_maker):
        @task
        def work():
            return 1

        @task_group
        def body():
            work()

        def converged(*, loop):
            """Stop when the result is ready."""
            return True

        with dag_maker(serialized=False) as dag:
            body.loop(max_iterations=3, until=converged)
        run = dag.test()
        response = test_client.get(f"/grid/loop/{run.dag_id}/{run.run_id}/body")
        assert response.status_code == 200, response.text
        assert response.json()["exit_criteria_doc"] == "Stop when the result is ready."
        assert response.json()["exit_criteria_name"] == "converged"
        assert response.json()["status"] == "stopped_early"
        response = test_client.get(f"/grid/structure/{run.dag_id}")
        assert response.json()[0]["loop_exit_criteria_doc"] == "Stop when the result is ready."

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

import datetime
from collections.abc import Mapping
from typing import TYPE_CHECKING
from unittest import mock

import pendulum
import pytest

from airflow.models import DagBag, TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.utils.sensor_helper import (
    _count_runs_by_task_states,
    _count_stmt,
    _get_count,
    _get_external_task_group_task_ids,
    _states_by_run_and_task,
    _task_id_of_state_key,
    _unambiguous_task_id_groups,
)
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType

from tests_common.test_utils import db
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

try:
    from airflow.sdk.definitions.taskgroup import TaskGroup
except ImportError:  # Fallback for Airflow < 3.1
    from airflow.utils.task_group import TaskGroup  # type: ignore[no-redef]
from airflow.providers.common.compat.sdk import timezone

if TYPE_CHECKING:
    from sqlalchemy.orm.session import Session

    from airflow.serialization.definitions.dag import SerializedDAG

TI = TaskInstance


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for AF2")
@pytest.mark.db_test
class TestSensorHelper:
    DAG_ID = "test_dag"
    TASK_ID = "test_task"
    TASK_ID_LIST = ["task_0", "task_1"]
    TASK_GROUP_ID = "test_task_group"
    TASK_GROUP = {TASK_GROUP_ID: ["subtask_0", "subtask_1"]}
    DTTM_FILTER = [
        datetime.datetime(2025, 1, 1),
        datetime.datetime(2025, 1, 2),
        datetime.datetime(2025, 1, 3),
    ]
    ALLOWED_STATES = [TaskInstanceState.SUCCESS.value, TaskInstanceState.SKIPPED.value]

    @pytest.fixture(autouse=True)
    def setup_test_cases(self, session):
        self._clean_db()
        yield
        self._clean_db()

    @staticmethod
    def _clean_db():
        db.clear_db_dags()
        db.clear_db_jobs()
        db.clear_db_runs()

    @staticmethod
    def create_dag_run(
        dag: SerializedDAG,
        *,
        task_states: Mapping[str, TaskInstanceState] | None = None,
        execution_date: datetime.datetime | None = None,
        session: Session,
    ):
        now = timezone.utcnow()
        execution_date = pendulum.instance(execution_date or now)
        run_type = DagRunType.MANUAL
        data_interval = dag.timetable.infer_manual_data_interval(run_after=execution_date)
        dag_run = dag.create_dagrun(
            run_id=dag.timetable.generate_run_id(
                run_type=run_type,
                run_after=execution_date,
                data_interval=None,
                logical_date=execution_date,
            ),
            run_type=run_type,
            data_interval=data_interval,
            start_date=now,
            state=DagRunState.SUCCESS,  # not important
            external_trigger=False,
            execution_date=execution_date,  # type: ignore[call-arg]
        )

        if task_states is not None:
            for task_id, task_state in task_states.items():
                ti = dag_run.get_task_instance(task_id)
                if TYPE_CHECKING:
                    assert ti
                ti.set_state(task_state, session=session)
            session.flush()

    @pytest.mark.parametrize(
        "dttm_to_task_state",
        [
            {
                datetime.datetime(2025, 1, 1): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SUCCESS.value,
                },
                datetime.datetime(2025, 1, 2): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.SKIPPED.value,
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SKIPPED.value,
                },
                datetime.datetime(2025, 1, 3): {
                    "task_0": TaskInstanceState.SKIPPED.value,
                    "task_1": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_0": TaskInstanceState.SKIPPED.value,
                    "test_task_group.subtask_1": TaskInstanceState.SUCCESS.value,
                },
            },
            {
                datetime.datetime(2025, 1, 1): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.FAILED.value,
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SKIPPED.value,
                },
                datetime.datetime(2025, 1, 2): {
                    "task_0": TaskInstanceState.SKIPPED.value,
                    "task_1": TaskInstanceState.FAILED.value,
                    "test_task_group.subtask_0": TaskInstanceState.FAILED.value,
                    "test_task_group.subtask_1": TaskInstanceState.SUCCESS.value,
                },
                datetime.datetime(2025, 1, 3): {
                    "task_0": TaskInstanceState.FAILED.value,
                    "task_1": TaskInstanceState.FAILED.value,
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SKIPPED.value,
                },
            },
        ],  # these can be any TaskInstanceState
    )
    @pytest.mark.need_serialized_dag
    def test_count_stmt(self, dttm_to_task_state, dag_maker, session):
        with dag_maker(dag_id=self.DAG_ID, session=session) as dag:
            for task_id in self.TASK_ID_LIST:
                EmptyOperator(task_id=task_id)

            with TaskGroup(group_id=self.TASK_GROUP_ID):
                for subtask_id in self.TASK_GROUP[self.TASK_GROUP_ID]:
                    EmptyOperator(task_id=subtask_id)

        for dttm in self.DTTM_FILTER:
            self.create_dag_run(
                dag=dag, task_states=dttm_to_task_state[dttm], execution_date=dttm, session=session
            )

        dttm_filter = [pendulum.instance(dttm) for dttm in self.DTTM_FILTER]
        count = session.scalar(
            _count_stmt(
                model=TI, states=self.ALLOWED_STATES, dttm_filter=dttm_filter, external_dag_id=self.DAG_ID
            )
        )

        allowed_task_instance_states = [
            state
            for task_states in dttm_to_task_state.values()
            for state in task_states.values()
            if state in self.ALLOWED_STATES
        ]

        allowed_state_count = len(allowed_task_instance_states)
        assert count == allowed_state_count

    @pytest.mark.need_serialized_dag
    def test_get_external_task_group_task_ids(self, dag_maker, session):
        with dag_maker(dag_id=self.DAG_ID) as dag:
            with TaskGroup(group_id=self.TASK_GROUP_ID):
                for subtask_id in self.TASK_GROUP[self.TASK_GROUP_ID]:
                    EmptyOperator(task_id=subtask_id)

        for dttm in self.DTTM_FILTER:
            self.create_dag_run(dag=dag, execution_date=dttm, session=session)

        with mock.patch.object(DagBag, "get_dag", autospec=True) as mock_get_dag:
            mock_get_dag.return_value = dag

            dttm_filter = [pendulum.instance(dttm) for dttm in self.DTTM_FILTER]
            external_task_group_task_ids = _get_external_task_group_task_ids(
                dttm_filter=dttm_filter,
                external_task_group_id=self.TASK_GROUP_ID,
                external_dag_id=self.DAG_ID,
                session=session,
            )

        assert len(external_task_group_task_ids) == 6
        assert external_task_group_task_ids.count(("test_task_group.subtask_0", -1)) == 3
        assert external_task_group_task_ids.count(("test_task_group.subtask_1", -1)) == 3

    @pytest.mark.parametrize(
        "state",
        [
            TaskInstanceState.SUCCESS.value,
            TaskInstanceState.SKIPPED.value,
            TaskInstanceState.FAILED.value,
        ],
    )
    @pytest.mark.need_serialized_dag
    def test_get_count_with_different_states(self, state, dag_maker, session):
        with dag_maker(dag_id=self.DAG_ID) as dag:
            EmptyOperator(task_id=self.TASK_ID)

        now = timezone.utcnow()
        self.create_dag_run(dag, task_states={self.TASK_ID: state}, execution_date=now, session=session)

        count = _get_count(
            dttm_filter=[now],
            external_task_ids=[self.TASK_ID],
            external_task_group_id=None,
            external_dag_id=self.DAG_ID,
            states=[state],
            session=session,
        )

        assert count == 1

    @pytest.mark.parametrize(
        "task_states",
        [
            {
                datetime.datetime(2025, 1, 1): TaskInstanceState.SUCCESS.value,
                datetime.datetime(2025, 1, 2): TaskInstanceState.SKIPPED.value,
                datetime.datetime(2025, 1, 3): TaskInstanceState.FAILED.value,
            },
            {
                datetime.datetime(2025, 1, 1): TaskInstanceState.FAILED.value,
                datetime.datetime(2025, 1, 2): TaskInstanceState.FAILED.value,
                datetime.datetime(2025, 1, 3): TaskInstanceState.SUCCESS.value,
            },
        ],  # these can be any TaskInstanceState
    )
    @pytest.mark.need_serialized_dag
    def test_get_count_with_one_task(self, task_states, dag_maker, session):
        with dag_maker(dag_id=self.DAG_ID) as dag:
            EmptyOperator(task_id=self.TASK_ID)

        for dttm in self.DTTM_FILTER:
            self.create_dag_run(
                dag=dag, task_states={self.TASK_ID: task_states[dttm]}, execution_date=dttm, session=session
            )

        dttm_filter = [pendulum.instance(dttm) for dttm in self.DTTM_FILTER]
        count = _get_count(
            dttm_filter=dttm_filter,
            external_task_ids=[self.TASK_ID],
            external_task_group_id=None,
            external_dag_id=self.DAG_ID,
            states=self.ALLOWED_STATES,
            session=session,
        )

        allowed_state_count = len([state for state in task_states.values() if state in self.ALLOWED_STATES])
        assert count == allowed_state_count

    @pytest.mark.parametrize(
        "dttm_to_task_state",
        [
            {
                datetime.datetime(2025, 1, 1): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.SUCCESS.value,
                },
                datetime.datetime(2025, 1, 2): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.SKIPPED.value,
                },
                datetime.datetime(2025, 1, 3): {
                    "task_0": TaskInstanceState.SKIPPED.value,
                    "task_1": TaskInstanceState.SUCCESS.value,
                },
            },
            {
                datetime.datetime(2025, 1, 1): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.FAILED.value,
                },
                datetime.datetime(2025, 1, 2): {
                    "task_0": TaskInstanceState.FAILED.value,
                    "task_1": TaskInstanceState.SKIPPED.value,
                },
                datetime.datetime(2025, 1, 3): {
                    "task_0": TaskInstanceState.SUCCESS.value,
                    "task_1": TaskInstanceState.SKIPPED.value,
                },
            },
        ],  # these can be any TaskInstanceState
    )
    @pytest.mark.need_serialized_dag
    def test_get_count_with_multiple_tasks(self, dttm_to_task_state, dag_maker, session):
        with dag_maker(dag_id=self.DAG_ID) as dag:
            for task_id in self.TASK_ID_LIST:
                EmptyOperator(task_id=task_id)

        for dttm in self.DTTM_FILTER:
            self.create_dag_run(
                dag=dag, task_states=dttm_to_task_state[dttm], execution_date=dttm, session=session
            )

        dttm_filter = [pendulum.instance(dttm) for dttm in self.DTTM_FILTER]
        count = _get_count(
            dttm_filter=dttm_filter,
            external_task_ids=self.TASK_ID_LIST,
            external_task_group_id=None,
            external_dag_id=self.DAG_ID,
            states=self.ALLOWED_STATES,
            session=session,
        )

        allowed_task_instance_states = [
            state
            for task_states in dttm_to_task_state.values()
            for state in task_states.values()
            if state in self.ALLOWED_STATES
        ]

        allowed_state_count = len(allowed_task_instance_states) / len(self.TASK_ID_LIST)
        assert count == allowed_state_count

    @pytest.mark.parametrize(
        "dttm_to_subtask_state",
        [
            {
                datetime.datetime(2025, 1, 1): {
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SUCCESS.value,
                },
                datetime.datetime(2025, 1, 2): {
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SKIPPED.value,
                },
                datetime.datetime(2025, 1, 3): {
                    "test_task_group.subtask_0": TaskInstanceState.SKIPPED.value,
                    "test_task_group.subtask_1": TaskInstanceState.SUCCESS.value,
                },
            },
            {
                datetime.datetime(2025, 1, 1): {
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.FAILED.value,
                },
                datetime.datetime(2025, 1, 2): {
                    "test_task_group.subtask_0": TaskInstanceState.FAILED.value,
                    "test_task_group.subtask_1": TaskInstanceState.SKIPPED.value,
                },
                datetime.datetime(2025, 1, 3): {
                    "test_task_group.subtask_0": TaskInstanceState.SUCCESS.value,
                    "test_task_group.subtask_1": TaskInstanceState.SKIPPED.value,
                },
            },
        ],  # these can be any TaskInstanceState
    )
    @pytest.mark.need_serialized_dag
    def test_get_count_with_task_group(self, dttm_to_subtask_state, dag_maker, session):
        with dag_maker(dag_id=self.DAG_ID, session=session) as dag:
            with TaskGroup(group_id=self.TASK_GROUP_ID):
                for subtask_id in self.TASK_GROUP[self.TASK_GROUP_ID]:
                    EmptyOperator(task_id=subtask_id)

        for dttm in self.DTTM_FILTER:
            self.create_dag_run(
                dag=dag, task_states=dttm_to_subtask_state[dttm], execution_date=dttm, session=session
            )

        with mock.patch.object(DagBag, "get_dag", autospec=True) as mock_get_dag:
            mock_get_dag.return_value = dag

            dttm_filter = [pendulum.instance(dttm) for dttm in self.DTTM_FILTER]
            count = _get_count(
                dttm_filter=dttm_filter,
                external_task_ids=None,
                external_task_group_id=self.TASK_GROUP_ID,
                external_dag_id=self.DAG_ID,
                states=self.ALLOWED_STATES,
                session=session,
            )

        allowed_task_instance_states = [
            state
            for task_states in dttm_to_subtask_state.values()
            for state in task_states.values()
            if state in self.ALLOWED_STATES
        ]

        allowed_state_count = len(allowed_task_instance_states) / len(self.TASK_ID_LIST)
        assert count == allowed_state_count


@pytest.mark.parametrize(
    ("run_id_task_state_map", "states", "expected_count"),
    [
        pytest.param(
            {
                "run_id_1": {"task_id_1": "success", "task_id_2": "success"},
            },
            ["success"],
            1,
            id="single_runid_with_success",
        ),
        pytest.param(
            {
                "run_id_1": {"task_id_1": "success", "task_id_2": "success"},
                "run_id_2": {"task_id_1": "success", "task_id_2": "success"},
            },
            ["success"],
            2,
            id="multiple_runid_with_success",
        ),
        pytest.param(
            {
                "run_id_1": {"task_id_1": "failed", "task_id_2": "failed"},
            },
            ["failed"],
            1,
            id="single_runid_with_failed",
        ),
        pytest.param(
            {
                "run_id_1": {"task_id_1": "success", "task_id_2": "failed"},
            },
            ["failed"],
            0,
            id="single_runid_with_no_success",
        ),
        pytest.param(
            {
                "run_id_1": {"task_id_1": "success", "task_id_2": None},
            },
            ["success"],
            0,
            id="single_runid_with_single_none",
        ),
        pytest.param(
            {
                "run_id_1": {},
            },
            ["success"],
            0,
            id="single_runid_with_empty",
        ),
        pytest.param(
            {
                "run_id_1": {"task_id_1": None, "task_id_2": None},
            },
            ["success"],
            0,
            id="single_runid_with_all_none",
        ),
        pytest.param(
            {
                "run_id_1": {"task_id_1": "success", "task_id_2": "success"},
                "run_id_2": {"task_id_1": None, "task_id_2": None},
            },
            ["success"],
            1,
            id="single_runid_with_all_none_success",
        ),
    ],
)
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for AF3")
def test_get_count_by_matched_states(
    run_id_task_state_map,
    states,
    expected_count,
):
    from airflow.providers.standard.utils.sensor_helper import _get_count_by_matched_states

    count = _get_count_by_matched_states(run_id_task_state_map=run_id_task_state_map, states=states)
    assert count == expected_count


@pytest.mark.parametrize(
    ("run_id_task_state_map", "states", "any_instance", "expected_count"),
    [
        pytest.param(
            {"r1": {"g.a": "failed", "g.b": "running"}, "r2": {"g.a": "success", "g.b": "success"}},
            ["failed"],
            True,
            1,
            id="any-instance-one-failed",
        ),
        pytest.param({"r1": {}}, ["failed"], True, 0, id="any-instance-no-task-instances"),
        pytest.param(
            {"r1": {"g.m_0": "success", "g.m_1": "removed"}},
            ["success"],
            False,
            1,
            id="removed-map-index-ignored",
        ),
        pytest.param(
            {"r1": {"g.m_0": "removed", "g.m_1": "removed"}},
            ["success"],
            False,
            0,
            id="only-removed-map-indexes",
        ),
        pytest.param(
            {"r1": {"g.m_0": "removed", "g.m_1": "removed"}},
            ["removed"],
            False,
            1,
            id="removed-when-asked-for",
        ),
    ],
)
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for AF3")
def test_get_count_by_matched_states_any_instance_and_removed(
    run_id_task_state_map, states, any_instance, expected_count
):
    from airflow.providers.standard.utils.sensor_helper import _get_count_by_matched_states

    count = _get_count_by_matched_states(
        run_id_task_state_map=run_id_task_state_map, states=states, any_instance=any_instance
    )
    assert count == expected_count


@pytest.mark.parametrize(
    ("key", "task_ids", "expected"),
    [
        pytest.param("a", ["a"], "a", id="unmapped"),
        pytest.param("a_3", ["a"], "a", id="map-index"),
        pytest.param("group.a_12", ["group.a"], "group.a", id="map-index-in-task-group"),
        # Never asked for together (see _unambiguous_task_id_groups), but the lookup is still deterministic.
        pytest.param("a_1", ["a_1", "a"], "a_1", id="exact-task-id-first"),
        pytest.param("a_x", ["a"], None, id="suffix-is-not-a-map-index"),
        pytest.param("b_0", ["a"], None, id="other-task"),
    ],
)
def test_task_id_of_state_key(key, task_ids, expected):
    assert _task_id_of_state_key(key, task_ids) == expected


@pytest.mark.parametrize(
    ("run_id_task_state_map", "task_ids", "states", "any_instance", "expected_count"),
    [
        pytest.param(
            {"r1": {"a_0": "success", "a_1": "success"}, "r2": {"a_0": "success", "a_1": "running"}},
            ["a"],
            ["success"],
            False,
            1,
            id="all-map-indexes-must-match",
        ),
        pytest.param(
            {"r1": {"a_0": "success", "a_1": "success", "b": "running"}},
            ["a", "b"],
            ["success"],
            False,
            0,
            id="map-indexes-do-not-stand-in-for-another-task",
        ),
        pytest.param({"r1": {"a": "success"}}, ["a", "b"], ["success"], False, 0, id="missing-task"),
        pytest.param({"r1": {}}, ["a"], ["success"], False, 0, id="run-without-task-instances"),
        pytest.param(
            {"r1": {"a": "running", "b": "queued"}},
            ["a", "b"],
            None,
            False,
            1,
            id="no-states-matches-any-state",
        ),
        pytest.param(
            {
                "r1": {"a_0": "success", "a_1": "failed", "b": "running"},
                "r2": {"a": "success", "b": "success"},
            },
            ["a", "b"],
            ["failed"],
            True,
            1,
            id="any-instance-in-states",
        ),
        pytest.param(
            {"r1": {"a": "success", "b": "success", "other": "failed"}},
            ["a", "b"],
            ["failed"],
            True,
            0,
            id="other-tasks-are-ignored",
        ),
        pytest.param(
            {"r1": {"a_0": "success", "a_1": "success", "a_2": "removed"}},
            ["a"],
            ["success"],
            False,
            1,
            id="removed-map-indexes-are-ignored",
        ),
        pytest.param({"r1": {"a_0": "removed"}}, ["a"], ["success"], False, 0, id="only-removed-is-not-done"),
        pytest.param({"r1": {"a_0": "removed"}}, ["a"], ["removed"], False, 1, id="removed-when-asked-for"),
        pytest.param(
            {"r1": {"a_0": "success", "a_1": "removed"}},
            ["a"],
            ["failed"],
            True,
            0,
            id="removed-is-not-failed",
        ),
    ],
)
def test_count_runs_by_task_states(run_id_task_state_map, task_ids, states, any_instance, expected_count):
    states_by_run = _states_by_run_and_task([(task_ids, run_id_task_state_map)])
    count = _count_runs_by_task_states(states_by_run, task_ids, states, any_instance=any_instance)
    assert count == expected_count


@pytest.mark.parametrize(
    ("task_ids", "expected_groups"),
    [
        pytest.param(["a", "b"], [["a", "b"]], id="nothing-to-confuse"),
        pytest.param(["load", "load_1"], [["load"], ["load_1"]], id="map-index-key-of-another-id"),
        pytest.param(["load_1", "load"], [["load_1"], ["load"]], id="order-kept"),
        pytest.param(
            ["load", "load_1", "load_1_2", "other"],
            [["load", "load_1_2", "other"], ["load_1"]],
            id="chain",
        ),
        pytest.param(["load", "load_x", "load_1a"], [["load", "load_x", "load_1a"]], id="not-digits"),
    ],
)
def test_unambiguous_task_id_groups(task_ids, expected_groups):
    assert _unambiguous_task_id_groups(task_ids) == expected_groups


def test_states_by_run_and_task_keeps_ids_of_one_key_apart():
    # "load_1" is map index 1 of the mapped task "load" in the first response and the unmapped task
    # "load_1" in the second; each response is read with the ids it was asked for.
    states_by_run = _states_by_run_and_task(
        [
            (["load"], {"run": {"load_0": "success", "load_1": "success"}}),
            (["load_1"], {"run": {"load_1": "running"}}),
        ]
    )

    assert states_by_run == {"run": {"load": ["success", "success"], "load_1": ["running"]}}


def _execution_api(task_instances, outside_group=None):
    """
    Return a stand-in for a task instance that answers like the Execution API.

    :param task_instances: ``{run_id: [(task_id, map_index, state)]}``, all in the task group. As in the API,
        a later task instance overwrites an earlier one with the same key.
    :param outside_group: task instances of the same Dag that are not in the group, in the same form.
    """
    outside_group = outside_group or {}

    def get_task_states(*, dag_id, task_ids=None, task_group_id=None, logical_dates=None, run_ids=None):
        # The API reads the group, or the given task ids anywhere in the Dag.
        source = task_instances if task_ids is None else _merge(task_instances, outside_group)
        states = {
            run_id: {
                task_id if map_index < 0 else f"{task_id}_{map_index}": state
                for task_id, map_index, state in tis
                if task_ids is None or task_id in task_ids
            }
            for run_id, tis in source.items()
        }
        return {run_id: task_states for run_id, task_states in states.items() if task_states}

    def get_ti_count(*, dag_id, task_ids=None, task_group_id=None, logical_dates=None, run_ids=None):
        # With both filters, the API counts the task instances of the ids that are in the group.
        return sum(
            1
            for tis in task_instances.values()
            for task_id, _, _ in tis
            if task_ids is None or task_id in task_ids
        )

    ti = mock.MagicMock(spec=["get_task_states", "get_ti_count"])
    ti.get_task_states.side_effect = get_task_states
    ti.get_ti_count.side_effect = get_ti_count
    return ti


def _merge(*task_instances_by_run):
    merged = {}
    for task_instances in task_instances_by_run:
        for run_id, tis in task_instances.items():
            merged.setdefault(run_id, []).extend(tis)
    return merged


@pytest.mark.parametrize(
    ("task_instances", "expected_state_reads", "expected_count_reads"),
    [
        pytest.param({"r1": [("a", -1, "s1"), ("b", -1, "s2")]}, 1, 0, id="no-key-ends-in-digits"),
        pytest.param({"r1": [("load_1", -1, "s1"), ("load_2", -1, "s2")]}, 1, 0, id="no-map-index-0"),
        pytest.param({"r1": [("load", 0, "s1"), ("load", 1, "s2")]}, 1, 1, id="only-a-mapped-task"),
        pytest.param({"r1": [("load_0", -1, "s1"), ("load_1", -1, "s2")]}, 1, 1, id="only-numbered-tasks"),
        pytest.param(
            {"r1": [("load", 0, "s1"), ("load", 1, "s2"), ("load_1", -1, "s3"), ("a", -1, "s4")]},
            3,
            2,
            id="shared-key",
        ),
        pytest.param(
            {"r1": [("load", 0, "s1"), ("load_0", -1, "s2")]},
            3,
            2,
            id="shared-key-of-map-index-0",
        ),
        pytest.param(
            {
                "r1": [("load", 0, "s1"), ("load", 1, "s2"), ("load_1", -1, "s3")],
                "r2": [("load", -1, "s4"), ("load_1", -1, "s5")],
            },
            3,
            2,
            id="shared-key-in-one-of-two-runs",
        ),
        pytest.param(
            {"r1": [("load", 0, "s1"), ("load", 1, "s2"), ("load_1", 0, "s3"), ("load_1_0", -1, "s4")]},
            3,
            2,
            id="numbered-task-is-mapped-itself",
        ),
    ],
)
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for AF3")
def test_read_task_group_states(task_instances, expected_state_reads, expected_count_reads):
    from airflow.providers.standard.utils.sensor_helper import _read_task_group_states

    ti = _execution_api(task_instances)

    states = _read_task_group_states(ti, dag_id="dag", task_group_id="group", run_ids=list(task_instances))

    assert {run_id: sorted(task_states.values()) for run_id, task_states in states.items()} == {
        run_id: sorted(state for _, _, state in tis) for run_id, tis in task_instances.items()
    }
    assert ti.get_task_states.call_count == expected_state_reads
    assert ti.get_ti_count.call_count == expected_count_reads


@pytest.mark.parametrize(
    "outside_group",
    [
        pytest.param({"r1": [("load_0", -1, "failed")]}, id="unmapped-task-named-like-map-index-0"),
        pytest.param({"r1": [("load_0", 0, "failed"), ("load_0", 1, "failed")]}, id="mapped-task-named-so"),
    ],
)
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for AF3")
def test_read_task_group_states_leaves_out_tasks_outside_the_group(outside_group):
    # With prefix_group_id=False, "load_0" outside the group is read along with the group's "load"
    # and "load_1"; its state must not count as the group's.
    from airflow.providers.standard.utils.sensor_helper import _read_task_group_states

    group = {"r1": [("load", 0, "success"), ("load", 1, "success"), ("load_1", -1, "success")]}
    ti = _execution_api(group, outside_group)

    states = _read_task_group_states(ti, dag_id="dag", task_group_id="group", run_ids=["r1"])

    assert sorted(states["r1"].values()) == ["success"] * 3
    # The group, the ids read again together, then each of them on its own.
    assert ti.get_ti_count.call_count == 5


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for AF3")
def test_read_task_group_states_limits_task_ids_per_request():
    from airflow.providers.standard.utils.sensor_helper import (
        MAX_TASK_IDS_PER_REQUEST,
        _read_task_group_states,
    )

    map_indexes = 2 * MAX_TASK_IDS_PER_REQUEST + 1
    ti = _execution_api(
        {"r1": [*(("load", index, "success") for index in range(map_indexes)), ("load_150", -1, "failed")]}
    )

    states = _read_task_group_states(ti, dag_id="dag", task_group_id="group", run_ids=["r1"])

    assert sorted(states["r1"].values()) == ["failed", *["success"] * map_indexes]
    by_task_id = [c.kwargs["task_ids"] for c in ti.get_task_states.call_args_list if "task_ids" in c.kwargs]
    assert sorted(len(task_ids) for task_ids in by_task_id) == [1, 1, 100, 100]

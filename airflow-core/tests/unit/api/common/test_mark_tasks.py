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
from typing import TYPE_CHECKING, Literal

import pytest
from sqlalchemy import select

from airflow.api.common.mark_tasks import (
    find_task_relatives,
    set_dag_run_state_to_failed,
    set_dag_run_state_to_success,
)
from airflow.models.dagrun import DagRun
from airflow.models.deadline import Deadline
from airflow.models.taskinstance import clear_task_instances
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import timezone
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from airflow.utils.state import DagRunState, State, TaskInstanceState

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance
    from airflow.serialization.definitions.dag import SerializedDAG

    from tests_common.pytest_plugin import DagMaker

pytestmark = [pytest.mark.db_test, pytest.mark.need_serialized_dag]


def test_set_dag_run_state_to_failed_ignores_removed_task_tis(dag_maker: DagMaker[SerializedDAG]):
    with dag_maker("TEST_DAG_REMOVED_TASK"):
        EmptyOperator(task_id="pending")
        EmptyOperator(task_id="removed_task")
    dr = dag_maker.create_dagrun()
    dag_maker.session.flush()

    with dag_maker("TEST_DAG_REMOVED_TASK") as dag_without_removed:
        EmptyOperator(task_id="pending")

    result: tuple[list[TaskInstance], list[TaskInstance]] = set_dag_run_state_to_failed(
        dag=dag_without_removed, run_id=dr.run_id, commit=True, session=dag_maker.session
    )
    updated_tis, _ = result
    assert len(updated_tis) == 1
    assert updated_tis[0].task_id == "pending"
    assert updated_tis[0].state == TaskInstanceState.SKIPPED


def test_set_dag_run_state_to_failed(dag_maker: DagMaker[SerializedDAG]):
    with dag_maker("TEST_DAG_1") as dag:
        with EmptyOperator(task_id="teardown").as_teardown():
            EmptyOperator(task_id="running")
            EmptyOperator(task_id="pending")
    dr = dag_maker.create_dagrun()
    for ti in dr.get_task_instances():
        if ti.task_id == "running":
            ti.set_state(TaskInstanceState.RUNNING)
    dag_maker.session.flush()

    result: tuple[list[TaskInstance], list[TaskInstance]] = set_dag_run_state_to_failed(
        dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session
    )
    updated_tis, _ = result
    assert len(updated_tis) == 2
    task_dict = {ti.task_id: ti for ti in updated_tis}
    assert task_dict["running"].state == TaskInstanceState.FAILED
    assert task_dict["pending"].state == TaskInstanceState.SKIPPED
    assert "teardown" not in task_dict


@pytest.mark.parametrize(
    "unfinished_state", sorted([state for state in State.unfinished if state is not None])
)
def test_set_dag_run_state_to_success_unfinished_teardown(
    dag_maker: DagMaker[SerializedDAG],
    unfinished_state,
):
    with dag_maker("TEST_DAG_1") as dag:
        with EmptyOperator(task_id="teardown").as_teardown():
            EmptyOperator(task_id="running")
            EmptyOperator(task_id="pending")

    dr = dag_maker.create_dagrun()
    for ti in dr.get_task_instances():
        if ti.task_id == "running":
            ti.set_state(TaskInstanceState.RUNNING)
        if ti.task_id == "teardown":
            ti.set_state(unfinished_state)

    dag_maker.session.flush()
    assert dr.state == DagRunState.RUNNING

    result: tuple[list[TaskInstance], list[TaskInstance]] = set_dag_run_state_to_success(
        dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session
    )
    updated_tis, _ = result
    run = dag_maker.session.scalar(select(DagRun).filter_by(dag_id=dr.dag_id, run_id=dr.run_id))
    assert run is not None
    assert run.state != DagRunState.SUCCESS
    assert len(updated_tis) == 2
    task_dict = {ti.task_id: ti for ti in updated_tis}
    assert task_dict["running"].state == TaskInstanceState.SUCCESS
    assert task_dict["pending"].state == TaskInstanceState.SKIPPED
    assert "teardown" not in task_dict


@pytest.mark.parametrize("finished_state", sorted(list(State.finished)))
def test_set_dag_run_state_to_success_keeps_finished_task_states(
    dag_maker: DagMaker[SerializedDAG], finished_state
):
    with dag_maker("TEST_DAG_1") as dag:
        with EmptyOperator(task_id="teardown").as_teardown():
            EmptyOperator(task_id="finished")
    dr = dag_maker.create_dagrun()
    for ti in dr.get_task_instances():
        if ti.task_id == "finished":
            ti.set_state(finished_state)
        if ti.task_id == "teardown":
            ti.set_state(TaskInstanceState.SUCCESS)
    dag_maker.session.flush()
    dr.set_state(DagRunState.FAILED)

    result: tuple[list[TaskInstance], list[TaskInstance]] = set_dag_run_state_to_success(
        dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session
    )
    updated_tis, _ = result
    run = dag_maker.session.scalar(select(DagRun).filter_by(dag_id=dr.dag_id, run_id=dr.run_id))
    assert run is not None
    assert run.state == DagRunState.SUCCESS
    assert updated_tis == []
    states = {ti.task_id: ti.state for ti in dr.get_task_instances(session=dag_maker.session)}
    assert states == {"finished": finished_state, "teardown": TaskInstanceState.SUCCESS}


def _create_run_with_teardown(
    dag_maker: DagMaker[SerializedDAG], states: dict[str, TaskInstanceState | None], **dag_kwargs
):
    with dag_maker("TEST_DAG_MARK_WITH_TEARDOWN", **dag_kwargs) as dag:
        setup = EmptyOperator(task_id="setup").as_setup()
        work = EmptyOperator(task_id="work")
        teardown = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
        setup >> work >> teardown
    dr = dag_maker.create_dagrun()
    for ti in dr.get_task_instances(session=dag_maker.session):
        ti.set_state(states[ti.task_id], session=dag_maker.session)
    dag_maker.session.flush()
    return dag, dr


def _finish_teardown(dag: SerializedDAG, dr: DagRun, dag_maker: DagMaker[SerializedDAG]):
    """Let the teardown succeed and have the scheduler decide the run's state."""
    dr.get_task_instance("teardown", session=dag_maker.session).set_state(
        TaskInstanceState.SUCCESS, session=dag_maker.session
    )
    dr.dag = dag
    dr.update_state(session=dag_maker.session)


@pytest.mark.parametrize(
    ("work_state", "teardown_state"),
    [
        pytest.param(None, None, id="work-pending"),
        pytest.param(TaskInstanceState.QUEUED, None, id="work-queued"),
        pytest.param(TaskInstanceState.RUNNING, None, id="work-running"),
        pytest.param(TaskInstanceState.SUCCESS, TaskInstanceState.RUNNING, id="teardown-running"),
    ],
)
def test_run_marked_failed_stays_failed_once_its_teardown_finishes(
    dag_maker: DagMaker[SerializedDAG],
    work_state: TaskInstanceState | None,
    teardown_state: TaskInstanceState | None,
):
    dag, dr = _create_run_with_teardown(
        dag_maker, {"setup": TaskInstanceState.SUCCESS, "work": work_state, "teardown": teardown_state}
    )

    set_dag_run_state_to_failed(dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session)

    assert (dr.state, dr.requested_state) == (DagRunState.RUNNING, DagRunState.FAILED)

    _finish_teardown(dag, dr, dag_maker)

    assert (dr.state, dr.requested_state) == (DagRunState.FAILED, None)


def test_run_marked_success_stays_success_once_its_teardown_finishes(dag_maker: DagMaker[SerializedDAG]):
    dag, dr = _create_run_with_teardown(
        dag_maker, {"setup": TaskInstanceState.SUCCESS, "work": TaskInstanceState.FAILED, "teardown": None}
    )

    set_dag_run_state_to_success(dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session)
    _finish_teardown(dag, dr, dag_maker)

    assert (dr.state, dr.requested_state) == (DagRunState.SUCCESS, None)


async def _notify_missed_deadline():
    pass


def test_run_marked_success_with_pending_teardown_drops_its_deadlines(dag_maker: DagMaker[SerializedDAG]):
    dag, dr = _create_run_with_teardown(
        dag_maker,
        {"setup": TaskInstanceState.SUCCESS, "work": TaskInstanceState.RUNNING, "teardown": None},
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(hours=1),
            callback=AsyncCallback(_notify_missed_deadline),
        ),
    )
    dag_maker.session.add(
        Deadline(
            deadline_time=timezone.utcnow() + timedelta(hours=1),
            callback=AsyncCallback(_notify_missed_deadline),
            dagrun_id=dr.id,
            deadline_alert_id=None,
        )
    )
    dag_maker.session.flush()
    deadlines = select(Deadline).where(Deadline.dagrun_id == dr.id)

    set_dag_run_state_to_success(dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session)
    _finish_teardown(dag, dr, dag_maker)

    assert dag_maker.session.scalars(deadlines).all() == []


@pytest.mark.parametrize("dag_run_state", [DagRunState.QUEUED, False])
def test_clearing_a_task_drops_the_state_requested_for_its_run(
    dag_maker: DagMaker[SerializedDAG], dag_run_state: DagRunState | Literal[False]
):
    dag, dr = _create_run_with_teardown(
        dag_maker, {"setup": TaskInstanceState.SUCCESS, "work": TaskInstanceState.RUNNING, "teardown": None}
    )
    set_dag_run_state_to_failed(dag=dag, run_id=dr.run_id, commit=True, session=dag_maker.session)

    work = dr.get_task_instance("work", session=dag_maker.session)
    clear_task_instances([work], dag_maker.session, dag_run_state=dag_run_state)

    dag_maker.session.refresh(dr)
    assert dr.requested_state is None


def test_find_task_relatives_downstream_skips_teardowns(dag_maker: DagMaker[SerializedDAG]):
    with dag_maker("test_find_task_relatives_downstream_skips_teardowns") as dag:
        setup_t = EmptyOperator(task_id="setup_t").as_setup()
        normal_t = EmptyOperator(task_id="normal_t")
        teardown_t = EmptyOperator(task_id="teardown_t").as_teardown(setups=setup_t)
        setup_t >> normal_t >> teardown_t
    dag_maker.create_dagrun()
    normal_task = dag.get_task("normal_t")

    relatives = list(find_task_relatives([normal_task], downstream=True, upstream=False))

    assert "normal_t" in relatives
    assert "teardown_t" not in relatives


def test_find_task_relatives_upstream_still_includes_setups(dag_maker: DagMaker[SerializedDAG]):
    with dag_maker("test_find_task_relatives_upstream_still_includes_setups") as dag:
        setup_t = EmptyOperator(task_id="setup_t").as_setup()
        normal_t = EmptyOperator(task_id="normal_t")
        teardown_t = EmptyOperator(task_id="teardown_t").as_teardown(setups=setup_t)
        setup_t >> normal_t >> teardown_t
    dag_maker.create_dagrun()
    normal_task = dag.get_task("normal_t")

    relatives = list(find_task_relatives([normal_task], downstream=False, upstream=True))

    assert "normal_t" in relatives
    assert "setup_t" in relatives

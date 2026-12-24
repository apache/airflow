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
"""Marks tasks APIs."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Iterator
from typing import TYPE_CHECKING, NamedTuple

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import lazyload

from airflow.exceptions import NotMapped
from airflow.models.dagrun import DagRun, lock_dag_runs
from airflow.models.taskinstance import TaskInstance, _get_relevant_map_indexes
from airflow.serialization.definitions.mappedoperator import get_mapped_ti_count
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import DagRunState, State, TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session as SASession

    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.definitions.mappedoperator import Operator


@provide_session
def set_state(
    *,
    tasks: Collection[Operator | tuple[Operator, int]],
    run_id: str | None = None,
    upstream: bool = False,
    downstream: bool = False,
    future: bool = False,
    past: bool = False,
    state: TaskInstanceState = TaskInstanceState.SUCCESS,
    commit: bool = False,
    session: SASession = NEW_SESSION,
) -> list[TaskInstance]:
    """
    Set the state of a task instance and if needed its relatives.

    Can set state for future tasks (calculated from run_id) and retroactively
    for past tasks. Will verify integrity of past dag runs in order to create
    tasks that did not exist. It will not create dag runs that are missing
    on the schedule.

    :param tasks: the iterable of tasks or (task, map_index) tuples from which to work.
        ``task.dag`` needs to be set
    :param run_id: the run_id of the dagrun to start looking from
    :param upstream: Mark all parents (upstream tasks)
    :param downstream: Mark all siblings (downstream tasks) of task_id
    :param future: Mark all future tasks on the interval of the dag up until
        last logical date.
    :param past: Retroactively mark all tasks starting from start_date of the Dag
    :param state: State to which the tasks need to be set
    :param commit: Commit tasks to be altered to the database
    :param session: database session
    :return: list of tasks that have been created and updated

    TODO: "past" and "future" params currently depend on logical date, which is not always populated.
      we might want to just deprecate these options.  Or alter them to do *something* in that case.
    """
    if not tasks:
        return []

    task_dags = {
        (dag.dag_id if dag else None): dag
        for dag in (task[0].dag if isinstance(task, tuple) else task.dag for task in tasks)
    }
    if len(task_dags) > 1:
        raise ValueError(f"Received tasks from multiple Dags: {task_dags}")
    dag = next(iter(task_dags.values()))
    if dag is None:
        raise ValueError("Received tasks with no Dag")
    if not run_id:
        raise ValueError("Received tasks with no run_id")

    dag_run_ids = get_run_ids(dag, run_id, future, past, session=session)
    # A relative's map indexes can only be derived from one run's expansion, and "past" or
    # "future" put several runs in scope. The clear endpoint declines to narrow map indexes for
    # the same reason, so match it and keep selecting every map index in that case.
    resolve_map_indexes_in = None if future or past else run_id
    task_id_map_index_list = list(
        find_task_relatives(tasks, downstream, upstream, run_id=resolve_map_indexes_in, session=session)
    )
    # now look for the task instances that are affected

    qry_dag = get_all_dag_task_query(dag, state, task_id_map_index_list, dag_run_ids)

    if commit:
        tis_altered = list(session.scalars(qry_dag.with_for_update()).all())
        for task_instance in tis_altered:
            task_instance.set_state(state, session=session)
        session.flush()
    else:
        tis_altered = list(session.scalars(qry_dag).all())
    return tis_altered


def get_all_dag_task_query(
    dag: SerializedDAG,
    state: TaskInstanceState,
    task_ids: list[str | tuple[str, int]],
    run_ids: Iterable[str],
):
    """Get all tasks of the main dag that will be affected by a state change."""
    qry_dag = select(TaskInstance).where(
        TaskInstance.dag_id == dag.dag_id,
        TaskInstance.run_id.in_(run_ids),
    )
    qry_dag = qry_dag.where(TaskInstance.ti_selector_condition(task_ids))

    qry_dag = qry_dag.where(or_(TaskInstance.state.is_(None), TaskInstance.state != state)).options(
        lazyload(TaskInstance.dag_run)
    )
    return qry_dag


class _MapIndexNarrowing(NamedTuple):
    """Everything needed to narrow a relative down to the map indexes of one task instance."""

    task: Operator
    map_index: int
    ti_count: int
    run_id: str
    session: SASession


def _build_map_index_narrowing(
    task: Operator, map_index: int | None, *, run_id: str | None, session: SASession | None
) -> _MapIndexNarrowing | None:
    """Collect what narrowing needs, or return ``None`` if the selection cannot be narrowed."""
    # A negative map index is how an unmapped task instance is stored, so there is nothing to narrow.
    if map_index is None or map_index < 0 or run_id is None or session is None:
        return None
    try:
        ti_count = get_mapped_ti_count(task, run_id, session=session)
    except NotMapped:
        return None
    return _MapIndexNarrowing(task, map_index, ti_count, run_id, session)


def _resolve_relative_selectors(
    relative: Operator, narrowing: _MapIndexNarrowing | None
) -> Iterator[str | tuple[str, int]]:
    """
    Yield the selectors for one relative of a selected task instance.

    A bare task id selects every map index of the relative. That is the right answer for a
    relative that is not expanded alongside the selected task, and the only answer available
    when the selection carries no map index to narrow by.
    """
    if narrowing is None:
        yield relative.task_id
        return
    match _get_relevant_map_indexes(
        task=narrowing.task,
        relative=relative,
        run_id=narrowing.run_id,
        map_index=narrowing.map_index,
        ti_count=narrowing.ti_count,
        session=narrowing.session,
    ):
        case int() as relative_map_index:
            yield relative.task_id, relative_map_index
        case range() as relative_map_indexes:
            yield from ((relative.task_id, i) for i in relative_map_indexes)
        case None:
            yield relative.task_id


def find_task_relatives(
    tasks: Collection[Operator | tuple[Operator, int]],
    downstream: bool,
    upstream: bool,
    *,
    run_id: str | None = None,
    session: SASession | None = None,
) -> Iterator[str | tuple[str, int]]:
    """
    Yield task ids and optionally ancestor and descendant ids.

    Given ``run_id`` and ``session``, a relative of a selected mapped task instance is narrowed
    to the map indexes that correspond to that instance, the way the clear path narrows them.
    Without them every map index of the relative is selected.
    """
    for item in tasks:
        map_index: int | None
        if isinstance(item, tuple):
            task, map_index = item
            yield task.task_id, map_index
        else:
            task, map_index = item, None
            yield task.task_id
        narrowing = _build_map_index_narrowing(task, map_index, run_id=run_id, session=session)
        if downstream:
            for relative in task.get_flat_relatives(upstream=False):
                if relative.is_teardown:
                    continue
                yield from _resolve_relative_selectors(relative, narrowing)
        if upstream:
            for relative in task.get_flat_relatives(upstream=True):
                yield from _resolve_relative_selectors(relative, narrowing)


@provide_session
def get_run_ids(
    dag: SerializedDAG, run_id: str, future: bool, past: bool, *, session: SASession = NEW_SESSION
):
    """Return Dag executions' run_ids."""
    current_logical_date = session.scalar(
        select(DagRun.logical_date).where(DagRun.dag_id == dag.dag_id, DagRun.run_id == run_id)
    )
    if current_logical_date is None:
        return [run_id]

    last_logical_date = session.scalar(
        select(DagRun.logical_date)
        .where(DagRun.dag_id == dag.dag_id, DagRun.logical_date.is_not(None))
        .order_by(DagRun.logical_date.desc())
        .limit(1)
    )
    if last_logical_date is None:
        raise ValueError(f"DagRun for {dag.dag_id} not found")

    first_logical_date = session.scalar(
        select(DagRun.logical_date)
        .where(DagRun.dag_id == dag.dag_id, DagRun.logical_date.is_not(None))
        .order_by(DagRun.logical_date.asc())
        .limit(1)
    )

    # determine run_id range of Dag runs and tasks to consider
    end_date = last_logical_date if future else current_logical_date
    start_date = current_logical_date if not past else first_logical_date
    if not dag.timetable.can_be_scheduled:
        # If the Dag never schedules, need to look at existing DagRun if the
        # user wants future or past runs.
        dag_runs = session.scalars(
            select(DagRun).where(
                DagRun.dag_id == dag.dag_id,
                DagRun.logical_date >= start_date,
                DagRun.logical_date <= end_date,
            )
        )
        run_ids = sorted(d.run_id for d in dag_runs)
    elif not dag.timetable.periodic:
        run_ids = [run_id]
    else:
        dates = {current_logical_date}
        dates.update(
            info.logical_date
            for info in dag.iter_dagrun_infos_between(start_date, end_date)
            if info.logical_date  # runs with a null logical_date are not matched here
        )
        run_ids = [dr.run_id for dr in DagRun.find(dag_id=dag.dag_id, logical_date=dates, session=session)]
    return run_ids


def _set_dag_run_state(dag_id: str, run_id: str, state: DagRunState, session: SASession):
    """
    Set dag run state in the DB.

    :param dag_id: dag_id of target dag run
    :param run_id: run id of target dag run
    :param state: target state
    :param session: database session
    """
    if state == DagRunState.QUEUED:
        lock_dag_runs(
            session,
            [(dag_id, run_id)],
            refresh=True,
        )

    dag_run = session.execute(
        select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id)
    ).scalar_one()

    if state == DagRunState.QUEUED:
        dag_run.requeue(session=session)
    else:
        dag_run.state = state

    session.merge(dag_run)


def _set_dag_run_terminal_state(
    *,
    dag: SerializedDAG,
    run_id: str | None,
    run_state: DagRunState,
    ti_state: TaskInstanceState,
    commit: bool,
    session: SASession,
) -> tuple[list[TaskInstance], list[TaskInstance]]:
    """
    Set the dag run's state to the given terminal state.

    Running task instances are set to ``ti_state`` and non-finished ones to
    SKIPPED; finished task instances keep their state. Teardown tasks are left
    untouched so they can complete their work.

    :param dag: the Dag of which to alter state
    :param run_id: the Dag run_id to start looking from
    :param run_state: terminal state to set on the dag run
    :param ti_state: state to set on running task instances
    :param commit: commit Dag and tasks to be altered to the database
    :param session: database session
    :return: ``(all_updated_tis, killed_tis)`` where ``all_updated_tis`` is the
        combined list of pending (now SKIPPED) and running (now ``ti_state``) TIs,
        and ``killed_tis`` contains only the non-teardown TIs that were in an active
        running state and were forcefully terminated (teardown TIs are intentionally
        left running so they can finish their own cleanup, and must not receive a
        terminal listener event here).
    """
    if not dag:
        return [], []
    if not run_id:
        raise ValueError(f"Invalid dag_run_id: {run_id}")

    running_states = (
        TaskInstanceState.RUNNING,
        TaskInstanceState.DEFERRED,
        TaskInstanceState.UP_FOR_RESCHEDULE,
        TaskInstanceState.AWAITING_INPUT,
    )

    # Mark only RUNNING task instances.
    task_ids = [task.task_id for task in dag.tasks]
    running_tis: list[TaskInstance] = list(
        session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag.dag_id,
                TaskInstance.run_id == run_id,
                TaskInstance.task_id.in_(task_ids),
                TaskInstance.state.in_(running_states),
            )
        ).all()
    )
    # Do not kill teardown tasks
    task_ids_of_running_tis = {ti.task_id for ti in running_tis if not dag.task_dict[ti.task_id].is_teardown}
    # Keep task instances that were killed with no cleanup capability (all running minus teardown ones).
    killed_tis = [ti for ti in running_tis if ti.task_id in task_ids_of_running_tis]

    def _set_running_task(task: Operator) -> Operator:
        task.dag = dag
        return task

    running_tasks = [_set_running_task(task) for task in dag.tasks if task.task_id in task_ids_of_running_tis]

    # Mark non-finished tasks as SKIPPED.
    pending_tis: list[TaskInstance] = list(
        session.scalars(
            select(TaskInstance).filter(
                TaskInstance.dag_id == dag.dag_id,
                TaskInstance.run_id == run_id,
                TaskInstance.task_id.in_(task_ids),
                or_(
                    TaskInstance.state.is_(None),
                    and_(
                        TaskInstance.state.not_in(State.finished),
                        TaskInstance.state.not_in(running_states),
                    ),
                ),
            )
        ).all()
    )

    # Do not skip teardown tasks
    pending_normal_tis = [ti for ti in pending_tis if not dag.task_dict[ti.task_id].is_teardown]

    if commit:
        for ti in pending_normal_tis:
            ti.set_state(TaskInstanceState.SKIPPED, session=session)

        # Set the dag run state only if there is no pending teardown (else this would not be scheduled later).
        if not any(dag.task_dict[ti.task_id].is_teardown for ti in (running_tis + pending_tis)):
            _set_dag_run_state(dag.dag_id, run_id, run_state, session)

    all_updated = pending_normal_tis + set_state(
        tasks=running_tasks,
        run_id=run_id,
        state=ti_state,
        commit=commit,
        session=session,
    )
    return all_updated, killed_tis


@provide_session
def set_dag_run_state_to_success(
    *,
    dag: SerializedDAG,
    run_id: str | None = None,
    commit: bool = False,
    session: SASession = NEW_SESSION,
) -> tuple[list[TaskInstance], list[TaskInstance]]:
    """
    Set the dag run's state to success.

    Set for a specific logical date and its task instances to success.

    :param dag: the Dag of which to alter state
    :param run_id: the run_id to start looking from
    :param commit: commit Dag and tasks to be altered to the database
    :param session: database session
    :return: A tuple ``(all_updated_tis, killed_tis)``.
        ``all_updated_tis`` is the combined list of task instances that were updated:
        previously-running ones (now SUCCESS) and non-finished pending ones (now SKIPPED).
        If ``commit`` is ``False``, this is the list of task instances *that would be* updated.
        ``killed_tis`` contains only the non-teardown task instances that were in an active
        running state (RUNNING, DEFERRED, UP_FOR_RESCHEDULE, AWAITING_INPUT) and were
        forcefully terminated — teardown tasks are intentionally excluded because they are
        left running to finish their own cleanup. Use ``killed_tis`` for firing terminal
        listener hooks.
    :raises: ValueError if dag or logical_date is invalid
    """
    return _set_dag_run_terminal_state(
        dag=dag,
        run_id=run_id,
        run_state=DagRunState.SUCCESS,
        ti_state=TaskInstanceState.SUCCESS,
        commit=commit,
        session=session,
    )


@provide_session
def set_dag_run_state_to_failed(
    *,
    dag: SerializedDAG,
    run_id: str | None = None,
    commit: bool = False,
    session: SASession = NEW_SESSION,
) -> tuple[list[TaskInstance], list[TaskInstance]]:
    """
    Set the dag run's state to failed.

    Set for a specific logical date and its task instances to failed.

    :param dag: the Dag of which to alter state
    :param run_id: the Dag run_id to start looking from
    :param commit: commit Dag and tasks to be altered to the database
    :param session: database session
    :return: A tuple ``(all_updated_tis, killed_tis)``.
        ``all_updated_tis`` is the combined list of task instances that were updated:
        previously-running ones (now FAILED) and non-finished pending ones (now SKIPPED).
        If ``commit`` is ``False``, this is the list of task instances *that would be* updated.
        ``killed_tis`` contains only the non-teardown task instances that were in an active
        running state (RUNNING, DEFERRED, UP_FOR_RESCHEDULE, AWAITING_INPUT) and were
        forcefully terminated — teardown tasks are intentionally excluded because they are
        left running to finish their own cleanup. Use ``killed_tis`` for firing terminal
        listener hooks.
    """
    return _set_dag_run_terminal_state(
        dag=dag,
        run_id=run_id,
        run_state=DagRunState.FAILED,
        ti_state=TaskInstanceState.FAILED,
        commit=commit,
        session=session,
    )


def __set_dag_run_state_to_running_or_queued(
    *,
    new_state: DagRunState,
    dag: SerializedDAG,
    run_id: str | None = None,
    commit: bool = False,
    session: SASession,
) -> list[TaskInstance]:
    """
    Set the dag run for a specific logical date to running.

    :param dag: the Dag of which to alter state
    :param run_id: the id of the DagRun
    :param commit: commit Dag and tasks to be altered to the database
    :param session: database session
    :return: If commit is true, list of tasks that have been updated,
             otherwise list of tasks that will be updated
    """
    res: list[TaskInstance] = []
    if not dag:
        return res
    if not run_id:
        raise ValueError(f"DagRun with run_id: {run_id} not found")
    # Mark the dag run to running.
    if commit:
        _set_dag_run_state(dag.dag_id, run_id, new_state, session)

    # To keep the return type consistent with the other similar functions.
    return res


@provide_session
def set_dag_run_state_to_queued(
    *,
    dag: SerializedDAG,
    run_id: str | None = None,
    commit: bool = False,
    session: SASession = NEW_SESSION,
) -> list[TaskInstance]:
    """
    Set the dag run's state to queued.

    Set for a specific logical date and its task instances to queued.
    """
    return __set_dag_run_state_to_running_or_queued(
        new_state=DagRunState.QUEUED,
        dag=dag,
        run_id=run_id,
        commit=commit,
        session=session,
    )

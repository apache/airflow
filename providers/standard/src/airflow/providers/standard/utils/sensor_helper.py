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

from collections.abc import Collection, Iterable
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, TypeAlias, cast

from sqlalchemy import func, select, tuple_

from airflow.models import DagRun, TaskInstance
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from datetime import datetime

    from sqlalchemy.orm import Session
    from sqlalchemy.sql import Select

TaskStatesByRun: TypeAlias = dict[str, dict[str, Any]]
"""
What ``ti.get_task_states()`` returns: ``{run_id: {key: state}}``, the dict inside the Execution API's
``TaskStatesResponse`` model.

The key is ``<task_id>`` for an unmapped task and ``<task_id>_<map_index>`` for each instance of a mapped task.
"""

StatesByRunAndTask: TypeAlias = dict[str, dict[str, list[Any]]]
"""``{run_id: {task_id: [state of each task instance]}}``, as ``_states_by_run_and_task`` returns it."""


@provide_session
def _get_count(
    dttm_filter,
    external_task_ids,
    external_task_group_id,
    external_dag_id,
    states,
    *,
    session: Session = NEW_SESSION,
) -> int:
    """
    Get the count of records against dttm filter and states.

    :param dttm_filter: date time filter for logical date
    :param external_task_ids: The list of task_ids
    :param external_task_group_id: The ID of the external task group
    :param external_dag_id: The ID of the external DAG.
    :param states: task or dag states
    :param session: airflow session object
    """
    TI = TaskInstance
    DR = DagRun
    if not dttm_filter:
        return 0

    if external_task_ids:
        count = _get_scalar_count(
            _count_stmt(TI, states, dttm_filter, external_dag_id).where(TI.task_id.in_(external_task_ids)),
            session,
        ) / len(external_task_ids)
    elif external_task_group_id:
        external_task_group_task_ids = _get_external_task_group_task_ids(
            dttm_filter, external_task_group_id, external_dag_id, session
        )
        if not external_task_group_task_ids:
            count = 0
        else:
            count = (
                _get_scalar_count(
                    _count_stmt(TI, states, dttm_filter, external_dag_id).where(
                        tuple_(TI.task_id, TI.map_index).in_(external_task_group_task_ids)
                    ),
                    session,
                )
                / len(external_task_group_task_ids)
                * len(dttm_filter)
            )
    else:
        count = _get_scalar_count(_count_stmt(DR, states, dttm_filter, external_dag_id), session)
    return cast("int", count)


def _get_scalar_count(stmt: Select[tuple[int]], session: Session) -> int:
    # SQLAlchemy 2.0 and 2.1 type `session.scalar()` of a single-column select differently.
    result: Any = session.scalar(stmt)
    return result or 0


def _count_stmt(
    model: type[DagRun] | type[TaskInstance], states: list[str], dttm_filter: list[Any], external_dag_id: str
) -> Select[tuple[int]]:
    """
    Get the count of records against dttm filter and states.

    :param model: The SQLAlchemy model representing the relevant table.
    :param states: task or dag states
    :param dttm_filter: date time filter for logical date
    :param external_dag_id: The ID of the external DAG.
    """
    date_field = model.logical_date if AIRFLOW_V_3_0_PLUS else model.execution_date

    stmt: Any = select(func.count()).where(
        model.dag_id == external_dag_id, model.state.in_(states), date_field.in_(dttm_filter)
    )
    return stmt


def _get_external_task_group_task_ids(
    dttm_filter: list[Any], external_task_group_id: str, external_dag_id: str, session: Session
) -> list[tuple[str, int]]:
    """
    Get the count of records against dttm filter and states.

    :param dttm_filter: date time filter for logical date
    :param external_task_group_id: The ID of the external task group
    :param external_dag_id: The ID of the external DAG.
    :param session: airflow session object
    """
    refreshed_dag_info = SerializedDagModel.get_dag(external_dag_id, session=session)
    if not refreshed_dag_info:
        return [(external_task_group_id, -1)]
    task_group = refreshed_dag_info.task_group_dict.get(external_task_group_id)

    if task_group:
        date_field = TaskInstance.logical_date if AIRFLOW_V_3_0_PLUS else TaskInstance.execution_date

        group_tasks = session.scalars(
            select(TaskInstance).filter(
                TaskInstance.dag_id == external_dag_id,
                TaskInstance.task_id.in_(task.task_id for task in task_group),
                date_field.in_(dttm_filter),
            )
        )

        return [(t.task_id, t.map_index) for t in group_tasks]

    # returning default task_id as group_id itself, this will avoid any failure in case of
    # 'check_existence=False' and will fail on timeout
    return [(external_task_group_id, -1)]


def _task_id_of_state_key(key: str, task_ids: Collection[str]) -> str | None:
    """
    Return which of ``task_ids`` a key of ``get_task_states`` belongs to, or None.

    The key is ``<task_id>`` for an unmapped task and ``<task_id>_<map_index>`` for each instance of a
    mapped task. ``task_ids`` must not hold two ids one key can stand for; see ``_unambiguous_task_id_groups``.
    """
    if key in task_ids:
        return key
    task_id, separator, map_index = key.rpartition("_")
    if separator and map_index.isdigit() and task_id in task_ids:
        return task_id
    return None


def _is_map_index_key_of(key: str, task_id: str) -> bool:
    """Whether ``key`` has the form ``<task_id>_<digits>``, the key of a map index of ``task_id``."""
    prefix = f"{task_id}_"
    return key.startswith(prefix) and key[len(prefix) :].isdigit()


def _unambiguous_task_id_groups(task_ids: Collection[str]) -> list[list[str]]:
    """
    Split ``task_ids`` into groups that ``get_task_states`` can be asked for together.

    Its response keys a map index of a mapped task ``load`` as ``load_1``, which is also the key of a task
    whose id is ``load_1``. Asked for both at once, one key would stand for either task, and one state would
    even overwrite the other. Ids like that go into different groups, so each key has one owner.
    """
    groups: list[list[str]] = []
    for task_id in task_ids:
        for group in groups:
            if not any(
                _is_map_index_key_of(task_id, other) or _is_map_index_key_of(other, task_id)
                for other in group
            ):
                group.append(task_id)
                break
        else:
            groups.append([task_id])
    return groups


def _states_by_run_and_task(
    run_id_task_state_maps: Iterable[tuple[Collection[str], TaskStatesByRun]],
) -> StatesByRunAndTask:
    """
    Merge ``get_task_states`` responses into the states of each task, by run.

    :param run_id_task_state_maps: pairs of the task ids asked for and the response for them; the ids of
        one pair must be one of the groups of ``_unambiguous_task_id_groups``.
    :return: ``{run_id: {task_id: [state of each task instance]}}``; a mapped task has one state per map
        index.
    """
    states_by_run: StatesByRunAndTask = {}
    for task_ids, run_id_task_state_map in run_id_task_state_maps:
        for run_id, task_states in run_id_task_state_map.items():
            states_by_task = states_by_run.setdefault(run_id, {})
            for key, state in task_states.items():
                task_id = _task_id_of_state_key(key, task_ids)
                if task_id is not None:
                    states_by_task.setdefault(task_id, []).append(state)
    return states_by_run


def _count_runs_by_task_states(
    states_by_run: StatesByRunAndTask,
    task_ids: Collection[str],
    states: Collection[str] | None,
    *,
    any_instance: bool,
) -> int:
    """
    Count the runs whose task instances match ``states``.

    :param states_by_run: the states of each task, by run, as ``_states_by_run_and_task`` returns them.
    :param task_ids: the external task ids.
    :param states: states to match; None matches any state, like ``get_ti_count`` without a state filter.
    :param any_instance: count a run if any of its task instances is in ``states`` (for failed and skipped
        states); otherwise only if every task has task instances and all of them are in ``states``. Map
        indexes left over from a longer expansion are ``removed`` when a mapped task is rerun with fewer
        items; the run itself ignores them, so they are ignored here too, unless ``states`` has ``removed``.
    """
    wanted_states = None if states is None else set(states)

    def matches(state: Any) -> bool:
        return wanted_states is None or state in wanted_states

    def is_done(task_states: list[Any]) -> bool:
        current = [state for state in task_states if state != TaskInstanceState.REMOVED or matches(state)]
        return bool(current) and all(matches(state) for state in current)

    count = 0
    for states_by_task in states_by_run.values():
        if any_instance:
            matched = any(matches(state) for task_id in task_ids for state in states_by_task.get(task_id, []))
        else:
            matched = all(is_done(states_by_task.get(task_id, [])) for task_id in task_ids)
        count += int(matched)
    return count


def _get_count_by_matched_states(
    run_id_task_state_map: TaskStatesByRun,
    states: Collection[str],
    *,
    any_instance: bool = False,
) -> int:
    """
    Count the runs whose task group task instances match ``states``.

    :param run_id_task_state_map: the ``get_task_states`` response for the task group.
    :param states: states to match.
    :param any_instance: count a run if any of its task instances is in ``states`` (for failed and skipped
        states); otherwise only if it has task instances and all of them are in ``states``. Map indexes
        left ``removed`` by a rerun with fewer items are ignored then, unless ``states`` has ``removed``.
    """
    # A group is the same question as a single task holding all of the group's task instances.
    states_by_run: StatesByRunAndTask = {
        run_id: {"group": list(task_states.values())} for run_id, task_states in run_id_task_state_map.items()
    }
    return _count_runs_by_task_states(states_by_run, ["group"], states, any_instance=any_instance)


def _not_found_message(error: Any) -> str | None:
    """Return the execution API's message when ``error`` wraps a 404 response, ``None`` for any other error."""
    detail = error.error.detail or {}
    if detail.get("status_code") != HTTPStatus.NOT_FOUND:
        return None
    # The supervisor forwards the server's JSON body under ``detail``; FastAPI nests an
    # ``HTTPException`` detail under a ``detail`` key of its own.
    payload = detail.get("detail")
    while isinstance(payload, dict) and "message" not in payload and isinstance(payload.get("detail"), dict):
        payload = payload["detail"]
    if isinstance(payload, dict) and isinstance(payload.get("message"), str):
        return payload["message"]
    return str(detail.get("message") or "not found")


def _check_external_task_existence(
    api: Any,
    *,
    external_dag_id: str,
    external_task_ids: Collection[str] | None,
    external_task_group_id: str | None,
    logical_dates: Collection[datetime] | None = None,
    run_ids: Collection[str] | None = None,
) -> bool:
    """
    Verify that the awaited tasks or task group exist in the awaited Dag runs, through the execution API.

    The execution API answers ``task-instances/states`` with 404 when the Dag version an existing
    run resolves to defines neither the requested tasks nor the requested task group and the run
    has no task instance for them (apache/airflow#73086). A normal answer means they exist for
    that run, even while their task instances have not been created yet, so nothing is inferred
    from task-instance counts. Nothing can be concluded about a run that does not exist yet,
    which is why the caller repeats the check until this function returns True. API servers
    without that validation answer normally for unknown tasks, in which case the sensor keeps
    waiting as it did before.

    :param api: an object exposing ``get_dr_count`` and ``get_task_states`` the way
        ``RuntimeTaskInstance`` does: the running task instance, or the class itself.
    :param external_dag_id: The ID of the external Dag.
    :param external_task_ids: The task IDs that must exist in every awaited run.
    :param external_task_group_id: The task group ID that must exist in every awaited run.
    :param logical_dates: Logical dates identifying the awaited runs, used when ``run_ids`` is empty.
    :param run_ids: Run IDs identifying the awaited runs.
    :return: True once every awaited run exists and passed the check, False while at least one
        awaited run does not exist yet.
    :raises ExternalTaskNotFoundError: when the API reports one of the tasks missing from an awaited run.
    :raises ExternalTaskGroupNotFoundError: when the API reports the task group missing from an awaited run.
    """
    from airflow.providers.standard.exceptions import (
        ExternalTaskGroupNotFoundError,
        ExternalTaskNotFoundError,
    )
    from airflow.sdk.exceptions import AirflowRuntimeError

    awaited_runs: list[tuple[str, dict[str, list[Any]]]]
    if run_ids:
        awaited_runs = [(run_id, {"run_ids": [run_id]}) for run_id in run_ids]
    else:
        awaited_runs = [(dt.isoformat(), {"logical_dates": [dt]}) for dt in logical_dates or []]

    all_runs_checked = True
    for run_label, run_filter in awaited_runs:
        if api.get_dr_count(dag_id=external_dag_id, **run_filter) == 0:
            all_runs_checked = False
            continue

        if external_task_ids:
            try:
                api.get_task_states(dag_id=external_dag_id, task_ids=list(external_task_ids), **run_filter)
            except AirflowRuntimeError as e:
                if (message := _not_found_message(e)) is None:
                    raise
                raise ExternalTaskNotFoundError(
                    f"The external tasks {list(external_task_ids)} in Dag {external_dag_id} "
                    f"do not all exist for run {run_label}: {message}"
                ) from None

        if external_task_group_id:
            try:
                api.get_task_states(
                    dag_id=external_dag_id, task_group_id=external_task_group_id, **run_filter
                )
            except AirflowRuntimeError as e:
                if (message := _not_found_message(e)) is None:
                    raise
                raise ExternalTaskGroupNotFoundError(
                    f"The external task group '{external_task_group_id}' in Dag '{external_dag_id}' "
                    f"does not exist for run {run_label}: {message}"
                ) from None

    return all_runs_checked

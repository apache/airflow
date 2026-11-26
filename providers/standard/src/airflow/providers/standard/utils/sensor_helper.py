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

from collections.abc import Collection
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import func, select, tuple_

from airflow.models import DagRun, TaskInstance
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql import Select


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
    mapped task.
    """
    if key in task_ids:
        return key
    task_id, separator, map_index = key.rpartition("_")
    if separator and map_index.isdigit() and task_id in task_ids:
        return task_id
    return None


def _count_runs_by_task_states(
    run_id_task_state_map: dict[str, dict[str, Any]],
    task_ids: Collection[str],
    states: Collection[str] | None,
    *,
    any_instance: bool,
) -> int:
    """
    Count the runs whose task instances of ``task_ids`` match ``states``, mapped tasks included.

    Counting task instances and dividing by ``len(task_ids)`` does not work for mapped tasks: each map
    index is a task instance, so the map indexes of one task could stand in for another task, and a mapped
    task alone would never reach the expected count.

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
    for task_states in run_id_task_state_map.values():
        states_by_task: dict[str, list[Any]] = {}
        for key, state in task_states.items():
            task_id = _task_id_of_state_key(key, task_ids)
            if task_id is not None:
                states_by_task.setdefault(task_id, []).append(state)
        if any_instance:
            matched = any(
                matches(state) for task_states_ in states_by_task.values() for state in task_states_
            )
        else:
            matched = all(is_done(states_by_task.get(task_id, [])) for task_id in task_ids)
        count += int(matched)
    return count


def _get_count_by_matched_states(
    run_id_task_state_map: dict[str, dict[str, Any]],
    states: Collection[str],
):
    count = 0
    for _, task_states in run_id_task_state_map.items():
        # Create this list such that len() can be checked in the conditional (to handle empty inner)
        matched_states: list = [state in states for state in task_states.values()]

        # An empty inner, such as {"r": {}}, results in count NOT being incremented
        if len(matched_states) > 0 and all(matched_states):
            count += 1

    return count

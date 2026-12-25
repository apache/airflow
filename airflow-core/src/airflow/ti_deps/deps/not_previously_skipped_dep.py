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

import logging
from typing import TYPE_CHECKING

from airflow.models.xcom import XComModel, xcom_entity
from airflow.ti_deps.deps.base_ti_dep import BaseTIDep
from airflow.ti_deps.deps.prev_dagrun_dep import is_past_depends_met
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from collections.abc import Iterator

    from sqlalchemy.orm import Session

    from airflow.models.task_coordinates import SchedulingTI
    from airflow.models.taskinstance import TaskInstance
    from airflow.serialization.definitions.taskgroup import SerializedMappedTaskGroup
    from airflow.ti_deps.dep_context import DepContext
    from airflow.ti_deps.deps.base_ti_dep import TIDepStatus

log = logging.getLogger(__name__)

# The following constants are taken from the SkipMixin class in the standard provider
# The key used by SkipMixin to store XCom data.
XCOM_SKIPMIXIN_KEY = "skipmixin_key"

# The dictionary key used to denote task IDs that are skipped
XCOM_SKIPMIXIN_SKIPPED = "skipped"

# The dictionary key used to denote task IDs that are followed
XCOM_SKIPMIXIN_FOLLOWED = "followed"


class NotPreviouslySkippedDep(BaseTIDep):
    """
    Determine if this task should be skipped.

    Based on any of the task's direct upstream relatives have decided this task should
    be skipped. Inside a mapped task group, a ``SkipMixin`` task of the same group that
    lists this task in its skip decision for the same map index skips it too, even when
    it is not a direct upstream.
    """

    NAME = "Not Previously Skipped"
    IGNORABLE = True
    IS_TASK_DEP = True

    def _get_dep_statuses(self, ti, dep_context, *, session):
        finished_tis = dep_context.ensure_finished_tis(ti.get_dagrun(session=session), session=session)

        # An unexpanded placeholder (map index -1) keeps the direct-upstream lookup below.
        mapped_group = ti.task.get_closest_mapped_task_group() if ti.map_index >= 0 else None

        finished_task_ids = {t.task_id for t in finished_tis}

        for parent in ti.task.get_direct_relatives(upstream=True):
            if parent.inherits_from_skipmixin:
                if mapped_group is not None and _shares_map_indexes(parent, mapped_group):
                    # Read below from the per-pass memo, together with the rest of the group.
                    continue

                if parent.task_id not in finished_task_ids:
                    # This can happen if the parent task has not yet run.
                    continue

                # Use the parent's map context to look up the XCom. An unmapped parent
                # (e.g. LatestOnlyOperator) writes XCom with map_index=-1, so we must
                # query with -1 instead of the child's map_index. A parent inside a
                # mapped task group is expanded like a mapped task, so it writes XCom
                # per map index even though ``is_mapped`` is False.
                xcom_map_index = -1
                if parent.get_needs_expansion():
                    xcom_map_index = (
                        dep_context.coordinate_resolver(ti, session=session).public_map_index(ti)
                        if dep_context.has_regions(ti, session=session)
                        else ti.region_index
                    )
                # `full=False`: the payload is a plain mapping of lists of task ids, so
                # the scheduler only needs primitive values here and reads XCom without
                # reconstructing objects.
                prev_result = ti.xcom_pull(
                    task_ids=parent.task_id,
                    key=XCOM_SKIPMIXIN_KEY,
                    session=session,
                    map_indexes=xcom_map_index,
                    full=False,
                )

                if prev_result is None:
                    # This can happen if the parent task has not yet run.
                    continue

                if (decision := _skip_decision(prev_result, parent.task_id)) is None:
                    continue

                if _should_skip(decision, ti.task_id, is_direct_parent=True) or (
                    ti.map_index < 0 and _not_chosen_and_rest_skipped(ti, parent.task_id, decision, finished_tis)
                ):
                    yield from self._skip(ti, dep_context, parent.task_id, session=session)
                    return

        if mapped_group is None:
            return

        # A SkipMixin task inside a mapped task group decides once per map index, and the
        # worker leaves skipping those downstream task instances to this dep because they may
        # not be expanded yet. ShortCircuitOperator lists every task it skips, not only its
        # direct downstream, so honour any decision of the same group for this map index.
        decisions = _mapped_group_skip_decisions(ti, mapped_group, finished_tis, dep_context, session)
        upstream_task_ids = ti.task.upstream_task_ids
        for parent_task_id, succeeded, prev_result in decisions.get(ti.map_index, ()):
            is_direct_parent = parent_task_id in upstream_task_ids
            # A direct parent's decision counts once it finished, as outside a mapped task group.
            # Clearing keeps XComs until the task runs again, so a task further down only follows
            # a decision whose writer succeeded, not one left by a cleared try that never re-ran.
            if not (is_direct_parent or succeeded):
                continue
            if _should_skip(prev_result, ti.task_id, is_direct_parent=is_direct_parent):
                yield from self._skip(ti, dep_context, parent_task_id, session=session)
                return

    def _skip(
        self, ti: TaskInstance, dep_context: DepContext, parent_task_id: str, *, session: Session
    ) -> Iterator[TIDepStatus]:
        # If the parent SkipMixin has run, and the XCom result stored indicates this
        # ti should be skipped, set ti.state to SKIPPED and fail the rule so that the
        # ti does not execute.
        if dep_context.wait_for_past_depends_before_skipping:
            if not is_past_depends_met(ti, session=session):
                yield self._failing_status(reason="Task should be skipped but the past depends are not met")
                return
        ti.set_state(TaskInstanceState.SKIPPED, session=session)
        yield self._failing_status(
            reason=f"Skipping because of previous XCom result from parent task {parent_task_id}"
        )


# Collection types serde writes as ``{"__classname__": ..., "__version__": ..., "__data__": [...]}``.
_SERDE_COLLECTION_CLASSNAMES = frozenset(
    {"builtins.list", "builtins.tuple", "builtins.set", "builtins.frozenset"}
)


def _task_id_list(value: object) -> list[str] | None:
    # The decision is read as plain JSON, so a set or tuple of task ids arrives as the serde
    # wrapper dict; take its items without importing or constructing anything.
    if isinstance(value, dict):
        classname = value.get("__classname__")
        if not (isinstance(classname, str) and classname in _SERDE_COLLECTION_CLASSNAMES):
            return None
        value = value.get("__data__")
    if isinstance(value, (list, tuple)) and all(isinstance(task_id, str) for task_id in value):
        return list(value)
    return None


def _skip_decision(prev_result: object, parent_task_id: str) -> dict[str, list[str]] | None:
    """
    Return the SkipMixin decision with its task id collections as lists, or ``None`` if malformed.

    A task may write anything under this key, so a value of another shape is treated as absent
    rather than failing the dep.
    """
    if not isinstance(prev_result, dict):
        problem = f"expected a mapping, got {type(prev_result).__name__}"
    else:
        decision = {}
        for field in (XCOM_SKIPMIXIN_FOLLOWED, XCOM_SKIPMIXIN_SKIPPED, "chosen"):
            if field not in prev_result:
                continue
            if (task_ids := _task_id_list(prev_result[field])) is None:
                problem = f"{field!r} is not a collection of task ids"
                break
            decision[field] = task_ids
        else:
            return decision
    log.warning("Ignoring malformed %s XCom from task %s: %s", XCOM_SKIPMIXIN_KEY, parent_task_id, problem)
    return None


def _should_skip(prev_result: dict, task_id: str, *, is_direct_parent: bool) -> bool:
    # "followed" only lists a branch operator's direct downstream tasks, so it says nothing
    # about a task further down, which follows its own trigger rule instead.
    if is_direct_parent and XCOM_SKIPMIXIN_FOLLOWED in prev_result:
        return task_id not in prev_result[XCOM_SKIPMIXIN_FOLLOWED]
    return XCOM_SKIPMIXIN_SKIPPED in prev_result and task_id in prev_result[XCOM_SKIPMIXIN_SKIPPED]


def _not_chosen_and_rest_skipped(ti, parent_task_id: str, decision: dict, finished_tis) -> bool:
    if ti.task.trigger_rule != "none_failed_min_one_success":
        return False
    if "chosen" not in decision or ti.task_id in decision["chosen"]:
        return False
    others = ti.task.upstream_task_ids - {parent_task_id}
    states = {t.task_id: t.state for t in finished_tis if t.task_id in others}
    return bool(others) and len(states) == len(others) and all(
        state == TaskInstanceState.SKIPPED for state in states.values()
    )


def _shares_map_indexes(task, mapped_group: SerializedMappedTaskGroup) -> bool:
    # Only tasks whose closest mapped task group is the same one use the same map indexes; a
    # task in a nested mapped task group is expanded once per combination of both groups.
    group = task.get_closest_mapped_task_group()
    return group is not None and group.group_id == mapped_group.group_id


def _mapped_group_skip_decisions(
    ti: TaskInstance,
    mapped_group: SerializedMappedTaskGroup,
    finished_tis: list[SchedulingTI],
    dep_context: DepContext,
    session: Session,
) -> dict[int, list[tuple[str, bool, dict]]]:
    """Return ``(task_id, succeeded, decision)`` of the group's finished SkipMixin task instances, by map index."""
    memo_key = (ti.dag_id, ti.run_id, mapped_group.group_id)
    if (decisions := dep_context.mapped_group_skip_decisions.get(memo_key)) is not None:
        return decisions

    decisions = {}
    skipmixin_task_ids = {
        t.task_id
        for t in mapped_group.iter_tasks()
        if t.inherits_from_skipmixin and _shares_map_indexes(t, mapped_group)
    }
    finished_states = {
        (t.task_id, t.map_index): t.state for t in finished_tis if t.task_id in skipmixin_task_ids
    }
    if finished_states:
        query = XComModel.get_many(
            run_id=ti.run_id, key=XCOM_SKIPMIXIN_KEY, dag_ids=ti.dag_id, task_ids=skipmixin_task_ids
        )
        entity = xcom_entity(query)
        rows = session.execute(
            query.with_only_columns(entity.task_id, entity.map_index, entity.value).order_by(None)
        )
        for row in rows:
            if (state := finished_states.get((row.task_id, row.map_index))) is None:
                continue
            # Primitives only, as for a direct parent's decision above.
            stored = XComModel.deserialize_value_primitives(row)
            if stored is not None and (decision := _skip_decision(stored, row.task_id)) is not None:
                decisions.setdefault(row.map_index, []).append(
                    (row.task_id, state == TaskInstanceState.SUCCESS, decision)
                )
    dep_context.mapped_group_skip_decisions[memo_key] = decisions
    return decisions

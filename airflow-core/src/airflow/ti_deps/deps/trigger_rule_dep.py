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

import collections.abc
import functools
from collections import Counter
from collections.abc import Iterator, KeysView, Mapping
from typing import TYPE_CHECKING, NamedTuple
from uuid import UUID

from sqlalchemy import and_, func, or_, select

from airflow.task.trigger_rule import TriggerRule as TR
from airflow.ti_deps.deps.base_ti_dep import BaseTIDep
from airflow.ti_deps.deps.prev_dagrun_dep import is_past_depends_met
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql import ColumnElement

    from airflow.models.task_coordinates import SchedulingTI
    from airflow.models.taskinstance import TaskInstance
    from airflow.serialization.definitions.mappedoperator import Operator
    from airflow.serialization.definitions.taskgroup import SerializedTaskGroup
    from airflow.ti_deps.dep_context import DepContext
    from airflow.ti_deps.deps.base_ti_dep import TIDepStatus


class _UpstreamTIStates(NamedTuple):
    """
    States of the upstream tis for a specific ti.

    This is used to determine whether the specific ti can run in this iteration.
    """

    success: int
    skipped: int
    failed: int
    upstream_failed: int
    removed: int
    done: int
    success_setup: int
    skipped_setup: int

    @classmethod
    def calculate(cls, finished_upstreams: Iterator[SchedulingTI]) -> _UpstreamTIStates:
        """
        Calculate states for a task instance.

        ``counter`` is inclusive of ``setup_counter`` -- e.g. if there are 2 skipped upstreams, one
        of which is a setup, then counter will show 2 skipped and setup counter will show 1.

        :param finished_upstreams: all the finished upstreams of the dag_run
        """
        counter: Counter[str] = Counter()
        setup_counter: Counter[str] = Counter()
        for ti in finished_upstreams:
            if TYPE_CHECKING:
                assert ti.task
                assert ti.state
            curr_state = {ti.state: 1}
            counter.update(curr_state)
            if ti.task.is_setup:
                setup_counter.update(curr_state)
        return _UpstreamTIStates(
            success=counter.get(TaskInstanceState.SUCCESS, 0),
            skipped=counter.get(TaskInstanceState.SKIPPED, 0),
            failed=counter.get(TaskInstanceState.FAILED, 0),
            upstream_failed=counter.get(TaskInstanceState.UPSTREAM_FAILED, 0),
            removed=counter.get(TaskInstanceState.REMOVED, 0),
            done=sum(counter.values()),
            success_setup=setup_counter.get(TaskInstanceState.SUCCESS, 0),
            skipped_setup=setup_counter.get(TaskInstanceState.SKIPPED, 0),
        )


class TriggerRuleDep(BaseTIDep):
    """Determines if a task's upstream tasks are in a state that allows a given task instance to run."""

    NAME = "Trigger Rule"
    IGNORABLE = True
    IS_TASK_DEP = True

    def _get_dep_statuses(
        self,
        ti: TaskInstance,
        dep_context: DepContext,
        *,
        session: Session,
    ) -> Iterator[TIDepStatus]:
        if TYPE_CHECKING:
            assert ti.task

        # Checking that all upstream dependencies have succeeded.
        if not ti.task.upstream_task_ids:
            yield self._passing_status(reason="The task instance did not have any upstream tasks.")
            return
        if ti.task.trigger_rule == TR.ALWAYS:
            yield self._passing_status(reason="The task had a always trigger rule set.")
            return
        yield from self._evaluate_trigger_rule(ti=ti, dep_context=dep_context, session=session)

    def _evaluate_trigger_rule(
        self,
        *,
        ti: TaskInstance,
        dep_context: DepContext,
        session: Session,
    ) -> Iterator[TIDepStatus]:
        """
        Evaluate whether ``ti``'s trigger rule was met.

        :param ti: Task instance to evaluate the trigger rule of.
        :param dep_context: The current dependency context.
        :param session: Database session.
        """
        from airflow.exceptions import NotMapped
        from airflow.models.expandinput import NotFullyPopulated
        from airflow.models.taskinstance import TaskInstance
        from airflow.serialization.definitions.mappedoperator import is_mapped

        task = ti.task
        if TYPE_CHECKING:
            assert task

        regional = dep_context.has_regions(ti, session=session)
        map_index = (
            dep_context.coordinate_resolver(ti, session=session).public_map_index(ti)
            if regional
            else ti.region_index
        )

        @functools.lru_cache
        def _selected_upstream_ids(upstream_id: str) -> frozenset[UUID]:
            return frozenset(
                upstream.id for upstream in dep_context.upstream_tis(ti, upstream_id, session=session)
            )

        @functools.lru_cache
        def _get_expanded_ti_count() -> int:
            """
            Get how many tis the current task is supposed to be expanded into.

            This extra closure allows us to query the database only when needed,
            and at most once.
            """
            contexts = (
                dep_context.coordinate_resolver(ti, session=session).producer_contexts(ti)
                if regional
                else None
            )
            return dep_context.get_mapped_ti_count(
                task, ti.run_id, session=session, producer_contexts=contexts
            )

        def _iter_expansion_dependencies(task_group: SerializedTaskGroup | None) -> Iterator[str]:
            if is_mapped(task):
                for op in task.iter_mapped_dependencies():
                    yield op.task_id
            if task_group and task_group.iter_mapped_task_groups():
                yield from (
                    op.task_id
                    for tg in task_group.iter_mapped_task_groups()
                    for op in tg.iter_mapped_dependencies()
                )

        @functools.lru_cache
        def _get_relevant_upstream_map_indexes(upstream_id: str) -> int | range | None:
            """
            Get the given task's map indexes relevant to the current ti.

            This extra closure allows us to query the database only when needed,
            and at most once for each task (instead of once for each expanded
            task instance of the same task).
            """
            if TYPE_CHECKING:
                assert task.dag
                assert task.task_group

            # Only the not-yet-expanded summary ti (map_index < 0) needs the broad
            # "depend on every upstream ti" behavior, so a rule that can be satisfied
            # by a subset of upstreams (ONE_SUCCESS / ONE_FAILED / ONE_DONE) does not
            # skip it before the mapped task group has expanded (see #34023). Once the
            # ti is expanded, each instance must depend on the upstream instance(s) that
            # share its map index, otherwise a single upstream failure would wrongly
            # trigger every expanded instance (see #50210). The task may be nested in
            # plain task groups inside the mapped one (see #39801), so check the closest
            # mapped ancestor rather than only the immediate parent group.
            if map_index < 0 and task.get_closest_mapped_task_group() is not None:
                is_fast_triggered = task.trigger_rule in (
                    TR.ONE_SUCCESS,
                    TR.ONE_FAILED,
                    TR.ONE_DONE,
                )
                if is_fast_triggered and upstream_id not in set(
                    _iter_expansion_dependencies(task_group=task.task_group)
                ):
                    return None

            try:
                expanded_ti_count = _get_expanded_ti_count()
            except (NotFullyPopulated, NotMapped):
                return None
            return ti.get_relevant_upstream_map_indexes(
                upstream=task.dag.task_dict[upstream_id],
                ti_count=expanded_ti_count,
                session=session,
                producer_contexts=(
                    dep_context.coordinate_resolver(ti, session=session).producer_contexts(ti)
                    if regional
                    else None
                ),
                count_mapped_tis=dep_context.get_mapped_ti_count,
            )

        def _is_relevant_upstream(upstream: SchedulingTI, relevant_ids: set[str] | KeysView[str]) -> bool:
            """
            Whether a task instance is a "relevant upstream" of the current task.

            This will return false if upstream.task_id is not in relevant_ids,
            or if both of the following are true:
                1. upstream.task_id in relevant_ids is True
                2. ti is in a mapped task group and upstream has a map index
                  that ti does not depend on.
            """
            # Not actually an upstream task.
            if upstream.task_id not in relevant_ids:
                return False
            if regional and upstream.id not in _selected_upstream_ids(upstream.task_id):
                return False
            # The current task is not in a mapped task group. All tis from an
            # upstream task are relevant.
            if task.get_closest_mapped_task_group() is None:
                return True
            # The upstream ti is not expanded. The upstream may be mapped or
            # not, but the ti is relevant either way.
            upstream_map_index = (
                dep_context.coordinate_resolver(ti, session=session).public_map_index(upstream)
                if regional
                else upstream.region_index
            )
            if upstream_map_index < 0:
                return True
            # Now we need to perform fine-grained check on whether this specific
            # upstream ti's map index is relevant.
            relevant = _get_relevant_upstream_map_indexes(upstream_id=upstream.task_id)
            if relevant is None:
                return True
            if relevant == upstream_map_index:
                return True
            if isinstance(relevant, collections.abc.Container) and upstream_map_index in relevant:
                return True
            return False

        def _iter_upstream_conditions(relevant_tasks: dict) -> Iterator[ColumnElement]:
            # Optimization: If the current task is not in a mapped task group,
            # it depends on all upstream task instances.
            from airflow.models.taskinstance import TaskInstance

            if regional:
                for upstream_id in relevant_tasks:
                    selected = dep_context.upstream_tis(ti, upstream_id, session=session)
                    yield TaskInstance.id.in_(
                        upstream.id
                        for upstream in selected
                        if _is_relevant_upstream(upstream, relevant_tasks.keys())
                    )
                return

            if task.get_closest_mapped_task_group() is None:
                yield TaskInstance.task_id.in_(relevant_tasks.keys())
                return
            # Otherwise we need to figure out which map indexes are depended on
            # for each upstream by the current task instance.
            for upstream_id in relevant_tasks:
                map_indexes = _get_relevant_upstream_map_indexes(upstream_id)
                if map_indexes is None:  # All tis of this upstream are dependencies.
                    yield TaskInstance.task_id == upstream_id
                    continue
                # At this point we know we want to depend on only selected tis
                # of this upstream task. Since the upstream may not have been
                # expanded at this point, we also depend on the non-expanded ti
                # to ensure at least one ti is included for the task.
                yield and_(TaskInstance.task_id == upstream_id, TaskInstance.region_index < 0)
                if isinstance(map_indexes, range) and map_indexes.step == 1:
                    yield and_(
                        TaskInstance.task_id == upstream_id,
                        TaskInstance.region_index >= map_indexes.start,
                        TaskInstance.region_index < map_indexes.stop,
                    )
                elif isinstance(map_indexes, collections.abc.Container):
                    yield and_(
                        TaskInstance.task_id == upstream_id, TaskInstance.region_index.in_(map_indexes)
                    )
                else:
                    yield and_(TaskInstance.task_id == upstream_id, TaskInstance.region_index == map_indexes)

        def _evaluate_setup_constraint(
            *, relevant_setups: Mapping[str, Operator]
        ) -> Iterator[tuple[TIDepStatus, bool]]:
            """
            Evaluate whether ``ti``'s trigger rule was met as part of the setup constraint.

            :param relevant_setups: Relevant setups for the current task instance.
            """
            if not relevant_setups:
                return

            # A forced instance skips the direct-relative evaluation, so its direct setups are awaited here.
            awaited_setups = {
                k: v
                for k, v in relevant_setups.items()
                if ti.ignore_upstream_deps or k not in task.upstream_task_ids
            }
            finished_upstream_tis = (
                x
                for x in dep_context.ensure_finished_tis(ti.get_dagrun(session=session), session=session)
                if _is_relevant_upstream(upstream=x, relevant_ids=awaited_setups.keys())
            )
            upstream_states = _UpstreamTIStates.calculate(finished_upstream_tis)

            # all of these counts reflect awaited setups which are relevant for this ti
            success = upstream_states.success
            skipped = upstream_states.skipped
            failed = upstream_states.failed
            upstream_failed = upstream_states.upstream_failed
            removed = upstream_states.removed

            # Optimization: Don't need to hit the database if all upstreams are
            # "simple" tasks (no task or task group mapping involved).
            # Forced TIs always count rows: loop body tasks have one TI per iteration without "needing expansion".
            if not ti.ignore_upstream_deps and not any(
                t.get_needs_expansion() for t in awaited_setups.values()
            ):
                upstream = len(awaited_setups)
            else:
                task_id_counts = session.execute(
                    select(TaskInstance.task_id, func.count(TaskInstance.task_id))
                    .where(TaskInstance.dag_id == ti.dag_id, TaskInstance.run_id == ti.run_id)
                    .where(or_(*_iter_upstream_conditions(relevant_tasks=awaited_setups)))
                    .group_by(TaskInstance.task_id)
                ).all()
                upstream = sum(count for _, count in task_id_counts)

            if ti.ignore_upstream_deps:
                # A force run only waits for setups to finish; their result never changes its state.
                if upstream_states.done < upstream:
                    yield (
                        self._failing_status(
                            reason=(
                                f"All setup tasks must finish. Relevant setups: {relevant_setups}: "
                                f"upstream_states={upstream_states}, "
                                f"upstream_task_ids={task.upstream_task_ids}"
                            ),
                        ),
                        False,
                    )
                return

            new_state = None
            changed = False

            # if there's a failure, we mark upstream_failed; if there's a skip, we mark skipped
            # in either case, we don't wait for all relevant setups to complete
            if dep_context.flag_upstream_failed:
                if upstream_failed or failed:
                    new_state = TaskInstanceState.UPSTREAM_FAILED
                elif skipped:
                    new_state = TaskInstanceState.SKIPPED
                elif removed and success and map_index > -1:
                    if map_index >= success:
                        new_state = TaskInstanceState.REMOVED

            if new_state is not None:
                if (
                    new_state == TaskInstanceState.SKIPPED
                    and dep_context.wait_for_past_depends_before_skipping
                ):
                    if not is_past_depends_met(ti, session=session):
                        yield (
                            self._failing_status(
                                reason="Task should be skipped but the past depends are not met"
                            ),
                            changed,
                        )
                        return
                changed = ti.set_state(new_state, session=session)

            if changed:
                dep_context.have_changed_ti_states = True

            non_successes = upstream - success
            if map_index > -1:
                non_successes -= removed
            if non_successes > 0:
                yield (
                    self._failing_status(
                        reason=(
                            f"All setup tasks must complete successfully. Relevant setups: {relevant_setups}: "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        ),
                    ),
                    changed,
                )

        def _evaluate_direct_relatives() -> Iterator[TIDepStatus]:
            """Evaluate whether ``ti``'s trigger rule in direct relatives was met."""
            upstream_tasks = {t.task_id: t for t in task.upstream_list}
            trigger_rule = task.trigger_rule
            trigger_rule_str = getattr(trigger_rule, "value", trigger_rule)

            finished_upstream_tis = (
                finished_ti
                for finished_ti in dep_context.ensure_finished_tis(
                    ti.get_dagrun(session=session), session=session
                )
                if _is_relevant_upstream(upstream=finished_ti, relevant_ids=task.upstream_task_ids)
            )
            upstream_states = _UpstreamTIStates.calculate(finished_upstream_tis)

            success = upstream_states.success
            skipped = upstream_states.skipped
            failed = upstream_states.failed
            upstream_failed = upstream_states.upstream_failed
            removed = upstream_states.removed
            done = upstream_states.done
            success_setup = upstream_states.success_setup
            skipped_setup = upstream_states.skipped_setup

            task_id_counts: list[tuple[str, int]] | None = None
            # Optimization: Don't need to hit the database if all upstreams are
            # "simple" tasks (no task or task group mapping involved).
            if not any(t.get_needs_expansion() for t in upstream_tasks.values()):
                upstream = len(upstream_tasks)
                upstream_setup = sum(1 for x in upstream_tasks.values() if x.is_setup)
            else:
                # Regional selections share counts only for identical producer UUID sets;
                # legacy runs can share by task IDs. Expansion invalidates both forms.
                cache_key: tuple[str, str, frozenset[str | UUID]] | None = None
                if task.get_closest_mapped_task_group() is None:
                    scope: frozenset[str | UUID] = (
                        frozenset(
                            ti_id for task_id in upstream_tasks for ti_id in _selected_upstream_ids(task_id)
                        )
                        if regional
                        else frozenset(upstream_tasks)
                    )
                    cache_key = (ti.dag_id, ti.run_id, scope)
                    task_id_counts = dep_context.upstream_task_id_counts.get(cache_key)
                if task_id_counts is None:
                    task_id_counts = [
                        (task_id, count)
                        for task_id, count in session.execute(
                            select(TaskInstance.task_id, func.count(TaskInstance.task_id))
                            .where(TaskInstance.dag_id == ti.dag_id, TaskInstance.run_id == ti.run_id)
                            .where(or_(*_iter_upstream_conditions(relevant_tasks=upstream_tasks)))
                            .group_by(TaskInstance.task_id)
                        )
                    ]
                    if cache_key is not None:
                        dep_context.upstream_task_id_counts[cache_key] = task_id_counts
                # `task_id_counts` only contains task_ids matched by `task_id IN (upstream_tasks)`,
                # so every key is present in `upstream_tasks`; is_setup is re-derived locally.
                upstream = sum(count for _, count in task_id_counts)
                upstream_setup = sum(c for t, c in task_id_counts if upstream_tasks[t].is_setup)

            # Once an in-group upstream has expanded, the summary ti of a task in a mapped task
            # group no longer sees it and would judge every index by the outside upstreams alone.
            # For these two rules the expanded tis decide instead. The cost: an outside failure seen
            # after the expansion gives one upstream_failed ti per index instead of one in total,
            # which is why other rules still decide here.
            if (
                map_index < 0
                and trigger_rule in (TR.ALL_DONE_MIN_ONE_SUCCESS, TR.NONE_FAILED_MIN_ONE_SUCCESS)
                and task_id_counts is not None
                and len(task_id_counts) < len(upstream_tasks)
                and task.get_closest_mapped_task_group() is not None
            ):
                return

            upstream_done = done >= upstream

            changed = False
            new_state = None
            if dep_context.flag_upstream_failed:
                if trigger_rule == TR.ALL_SUCCESS:
                    if upstream_failed or failed:
                        new_state = TaskInstanceState.UPSTREAM_FAILED
                    elif skipped:
                        new_state = TaskInstanceState.SKIPPED
                    elif removed and success and map_index > -1:
                        if map_index >= success:
                            new_state = TaskInstanceState.REMOVED
                elif trigger_rule == TR.ALL_FAILED:
                    if success or skipped:
                        new_state = TaskInstanceState.SKIPPED
                elif trigger_rule == TR.ONE_SUCCESS:
                    if upstream_done and done == skipped:
                        # if upstream is done and all are skipped mark as skipped
                        new_state = TaskInstanceState.SKIPPED
                    elif upstream_done and success <= 0:
                        # if upstream is done and there are no success mark as upstream failed
                        new_state = TaskInstanceState.UPSTREAM_FAILED
                elif trigger_rule == TR.ONE_FAILED:
                    if upstream_done and not (failed or upstream_failed):
                        new_state = TaskInstanceState.SKIPPED
                elif trigger_rule == TR.ONE_DONE:
                    if upstream_done and not (failed or success):
                        new_state = TaskInstanceState.SKIPPED
                elif trigger_rule == TR.NONE_FAILED:
                    if upstream_failed or failed:
                        new_state = TaskInstanceState.UPSTREAM_FAILED
                elif trigger_rule == TR.NONE_FAILED_MIN_ONE_SUCCESS:
                    if upstream_failed or failed:
                        new_state = TaskInstanceState.UPSTREAM_FAILED
                    elif skipped == upstream:
                        new_state = TaskInstanceState.SKIPPED
                    elif upstream_done and success == 0:
                        new_state = TaskInstanceState.UPSTREAM_FAILED
                elif trigger_rule == TR.NONE_SKIPPED:
                    if skipped:
                        new_state = TaskInstanceState.SKIPPED
                elif trigger_rule == TR.ALL_SKIPPED:
                    if success or failed or upstream_failed:
                        new_state = TaskInstanceState.SKIPPED
                elif trigger_rule == TR.ALL_DONE_MIN_ONE_SUCCESS:
                    # For this trigger rule, skipped tasks are not considered "done"
                    non_skipped_done = success + failed + upstream_failed + removed
                    non_skipped_upstream = upstream - skipped

                    if skipped > 0:
                        # There are skipped tasks, so not all tasks are "done" for this rule
                        new_state = TaskInstanceState.SKIPPED
                    elif non_skipped_done >= non_skipped_upstream and success == 0:
                        # All non-skipped tasks are done but no successes
                        new_state = TaskInstanceState.UPSTREAM_FAILED
                elif trigger_rule == TR.ALL_DONE_SETUP_SUCCESS:
                    if upstream_done and upstream_setup and skipped_setup >= upstream_setup:
                        # when there is an upstream setup and they have all skipped, then skip
                        new_state = TaskInstanceState.SKIPPED
                    elif upstream_done and upstream_setup and success_setup == 0:
                        # when there is an upstream setup, if none succeeded, mark upstream failed
                        # if at least one setup ran, we'll let it run
                        new_state = TaskInstanceState.UPSTREAM_FAILED
            if new_state is not None:
                if (
                    new_state == TaskInstanceState.SKIPPED
                    and dep_context.wait_for_past_depends_before_skipping
                ):
                    if not is_past_depends_met(ti, session=session):
                        yield self._failing_status(
                            reason="Task should be skipped but the past depends are not met"
                        )
                        return
                changed = ti.set_state(new_state, session=session)

            if changed:
                dep_context.have_changed_ti_states = True

            if trigger_rule == TR.ONE_SUCCESS:
                if success <= 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires one upstream task success, "
                            f"but none were found. upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ONE_FAILED:
                if not failed and not upstream_failed:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires one upstream task failure, "
                            f"but none were found. upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ONE_DONE:
                if success + failed <= 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' "
                            "requires at least one upstream task failure or success "
                            f"but none were failed or success. upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ALL_SUCCESS:
                num_failures = upstream - success - removed
                if num_failures > 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to have "
                            f"succeeded, but found {num_failures} non-success(es). "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ALL_FAILED:
                num_success = upstream - failed - upstream_failed - removed
                if num_success > 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks "
                            f"to have failed, but found {num_success} non-failure(s). "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ALL_DONE:
                if not upstream_done:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to have "
                            f"completed, but found {len(upstream_tasks) - done} task(s) that were "
                            f"not done. upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.NONE_FAILED:
                num_failures = upstream - success - skipped - removed
                if num_failures > 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to have "
                            f"succeeded or been skipped, but found {num_failures} non-success(es). "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.NONE_FAILED_MIN_ONE_SUCCESS:
                num_failures = upstream - success - skipped - removed
                if num_failures > 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to have "
                            f"succeeded or been skipped, but found {num_failures} non-success(es). "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
                elif success <= 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires at least one upstream task "
                            f"success, but none were found. upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.NONE_SKIPPED:
                if not upstream_done or (skipped > 0):
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to not "
                            f"have been skipped, but found {skipped} task(s) skipped. "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ALL_SKIPPED:
                num_non_skipped = upstream - skipped
                if num_non_skipped > 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to have been "
                            f"skipped, but found {num_non_skipped} task(s) in non skipped state. "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ALL_DONE_SETUP_SUCCESS:
                if not upstream_done:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all upstream tasks to have "
                            f"completed, but found {len(upstream_tasks) - done} task(s) that were not done. "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
                elif upstream_setup and not success_setup:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires at least one upstream setup task "
                            f"be successful, but found {upstream_setup - success_setup} task(s) that were "
                            f"not. upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            elif trigger_rule == TR.ALL_DONE_MIN_ONE_SUCCESS:
                # For this trigger rule, skipped tasks are not considered "done"
                non_skipped_done = success + failed + upstream_failed
                non_skipped_upstream = upstream - skipped - removed

                if skipped > 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all non-skipped upstream tasks to have "
                            f"completed, but found {skipped} skipped task(s). "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
                elif non_skipped_done < non_skipped_upstream:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all non-skipped upstream tasks to have "
                            f"completed, but found {non_skipped_upstream - non_skipped_done} task(s) that were not done. "
                            f"upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
                elif success == 0:
                    yield self._failing_status(
                        reason=(
                            f"Task's trigger rule '{trigger_rule_str}' requires all non-skipped upstream tasks to have "
                            f"completed and at least one upstream task has succeeded, but found "
                            f"{success} successful task(s). upstream_states={upstream_states}, "
                            f"upstream_task_ids={task.upstream_task_ids}"
                        )
                    )
            else:
                yield self._failing_status(
                    reason=f"No strategy to evaluate trigger rule '{trigger_rule_str}'."
                )

        def _evaluate_teardown_scope() -> Iterator[TIDepStatus]:
            """Ensure all tasks between setup(s) and this teardown have completed."""
            if not task.dag:
                return

            setup_task_ids = {t.task_id for t in task.upstream_list if t.is_setup}

            all_upstream_ids = task.get_flat_relative_ids(upstream=True)
            indirect_upstream_ids = all_upstream_ids - task.upstream_task_ids

            # A forced teardown skips the direct-relative evaluation, so its direct upstreams are awaited here.
            in_scope_ids = set(task.upstream_task_ids) if ti.ignore_upstream_deps else set()
            for setup_id in setup_task_ids:
                setup_obj = task.dag.get_task(setup_id)
                in_scope_ids.update(indirect_upstream_ids & setup_obj.get_flat_relative_ids(upstream=False))

            if not in_scope_ids:
                return

            in_scope_tasks = {tid: task.dag.get_task(tid) for tid in in_scope_ids}

            done = sum(
                1
                for x in dep_context.ensure_finished_tis(ti.get_dagrun(session=session), session=session)
                if _is_relevant_upstream(upstream=x, relevant_ids=in_scope_ids)
            )

            # Forced TIs always count rows, as in the setup constraint above.
            if not ti.ignore_upstream_deps and not any(
                t.get_needs_expansion() for t in in_scope_tasks.values()
            ):
                expected = len(in_scope_tasks)
            else:
                expected = (
                    session.scalar(
                        select(func.count(TaskInstance.task_id))
                        .where(TaskInstance.dag_id == ti.dag_id, TaskInstance.run_id == ti.run_id)
                        .where(or_(*_iter_upstream_conditions(relevant_tasks=in_scope_tasks)))
                    )
                    or 0
                )

            if done < expected:
                trigger_rule_str = getattr(task.trigger_rule, "value", task.trigger_rule)
                yield self._failing_status(
                    reason=(
                        f"Task's trigger rule '{trigger_rule_str}' requires all tasks between "
                        f"setup and teardown to have completed, but found {expected - done} "
                        f"in-scope task(s) not done. "
                        f"in_scope_task_ids={in_scope_ids}"
                    )
                )

        if not task.is_teardown:
            # a teardown cannot have any indirect setups
            if relevant_setups := {t.task_id: t for t in task.get_upstreams_only_setups()}:
                for status, changed in _evaluate_setup_constraint(relevant_setups=relevant_setups):
                    yield status
                    if not status.passed and changed:
                        # no need to evaluate trigger rule; we've already marked as skipped or failed
                        return
            if not ti.ignore_upstream_deps:
                yield from _evaluate_direct_relatives()
        else:
            has_status = False
            if not ti.ignore_upstream_deps:
                for status in _evaluate_direct_relatives():
                    has_status = True
                    yield status
            if not has_status:
                yield from _evaluate_teardown_scope()

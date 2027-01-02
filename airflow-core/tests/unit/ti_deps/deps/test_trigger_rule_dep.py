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

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import Mock

import attrs
import pytest
from sqlalchemy import delete, event, select

import airflow.settings
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun
from airflow.models.dynamic_region import SENTINEL_REGION_ID, DynamicRegion
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import PAST_DEPENDS_MET, TaskInstance
from airflow.models.xcom import XComModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import task, task_group
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.task.trigger_rule import TriggerRule
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep, _UpstreamTIStates
from airflow.utils.state import DagRunState, TaskInstanceState

pytestmark = pytest.mark.db_test

if TYPE_CHECKING:
    from sqlalchemy.orm.session import Session

SKIPPED = TaskInstanceState.SKIPPED
UPSTREAM_FAILED = TaskInstanceState.UPSTREAM_FAILED
REMOVED = TaskInstanceState.REMOVED
SUCCESS = TaskInstanceState.SUCCESS
FAILED = TaskInstanceState.FAILED


@pytest.mark.parametrize("latest_state", [None, SUCCESS, FAILED, SKIPPED, TaskInstanceState.RESTARTING])
@pytest.mark.parametrize("rule", [TriggerRule.ALL_SUCCESS, TriggerRule.ONE_SUCCESS, TriggerRule.ALL_DONE])
def test_outside_dependency_observes_only_latest_live_loop_gate(dag_maker, session, latest_state, rule):
    @task_group
    def body():
        PythonOperator(task_id="terminal", python_callable=list)

    with dag_maker(serialized=True):
        loop = create_loop(body, max_iterations=3)
        loop >> PythonOperator(task_id="outside", python_callable=list, trigger_rule=rule)
    dr = dag_maker.create_dagrun()
    previous = next(ti for ti in dr.task_instances if ti.task_id == loop.gate_task_id)
    previous.state = SUCCESS
    latest = TaskInstance(
        task=dag_maker.serialized_dag.get_task(previous.task_id),
        run_id=dr.run_id,
        dag_version_id=previous.dag_version_id,
        region_id=previous.region_id,
        region_index=2,
        state=latest_state,
    )
    session.add(latest)
    outside = next(ti for ti in dr.task_instances if ti.task_id == "outside")
    outside.task = dag_maker.serialized_dag.get_task(outside.task_id)
    session.flush()
    context = DepContext()

    actual = TriggerRuleDep().is_met(ti=outside, dep_context=context, session=session)

    expected = latest_state == SUCCESS or (rule == TriggerRule.ALL_DONE and latest_state in {FAILED, SKIPPED})
    assert actual is expected
    assert context.upstream_tis(outside, previous.task_id, session=session) == (latest,)
    with pytest.raises(ValueError, match="loop producer requires"):
        context.coordinate_resolver(outside, session=session).resolve(
            dag_id=dr.dag_id, run_id=dr.run_id, task_id=previous.task_id, caller=outside
        )


GATE_RULE_MATRIX = {
    TriggerRule.ALL_SUCCESS: {SUCCESS},
    TriggerRule.ONE_SUCCESS: {SUCCESS},
    TriggerRule.ONE_FAILED: {FAILED, UPSTREAM_FAILED},
    TriggerRule.NONE_FAILED: {SUCCESS, SKIPPED},
    TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS: {SUCCESS},
    TriggerRule.ALL_DONE: {SUCCESS, FAILED, UPSTREAM_FAILED, SKIPPED},
    TriggerRule.ALWAYS: {SUCCESS, FAILED, UPSTREAM_FAILED, SKIPPED, None},
}


@pytest.mark.parametrize("gate_state", [None, SUCCESS, FAILED, UPSTREAM_FAILED, SKIPPED])
@pytest.mark.parametrize("rule", list(GATE_RULE_MATRIX))
def test_task_using_a_loop_task_follows_the_loop_gate_not_the_loop_task(dag_maker, session, rule, gate_state):
    @task_group
    def body():
        EmptyOperator(task_id="first") >> EmptyOperator(task_id="terminal")

    with dag_maker(serialized=True):
        loop = create_loop(body, max_iterations=3)
        loop["first"] >> PythonOperator(task_id="outside", python_callable=list, trigger_rule=rule)
    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["body.first"].state = SUCCESS
    tis["body.terminal"].state = SUCCESS if gate_state in (SUCCESS, FAILED, SKIPPED) else FAILED
    tis[loop.gate_task_id].state = gate_state
    outside = tis["outside"]
    outside.task = dag_maker.serialized_dag.get_task("outside")
    session.flush()

    met = TriggerRuleDep().is_met(ti=outside, dep_context=DepContext(), session=session)

    assert outside.task.upstream_task_ids == {loop.gate_task_id}
    assert met is (gate_state in GATE_RULE_MATRIX[rule])


@pytest.mark.parametrize("current_state", [SUCCESS, FAILED])
def test_trigger_rule_ignores_other_loop_passes(dag_maker, session, current_state):
    @task_group
    def body():
        EmptyOperator(task_id="source") >> EmptyOperator(task_id="consumer")

    with dag_maker(serialized=True):
        loop = create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    region = DynamicRegion.get_or_create(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id=loop.group_id, session=session
    )
    session.add(region)
    session.flush()
    source, consumer = (
        next(ti for ti in dr.task_instances if ti.task_id == f"body.{name}")
        for name in ("source", "consumer")
    )
    source.region_id, source.region_index, source.state = region.id, 1, current_state
    consumer.region_id, consumer.region_index = region.id, 1
    consumer.task = dag_maker.serialized_dag.get_task(consumer.task_id)
    previous = TaskInstance(
        task=dag_maker.serialized_dag.get_task(source.task_id),
        run_id=dr.run_id,
        dag_version_id=source.dag_version_id,
        region_id=region.id,
        map_index=0,
    )
    previous.state = FAILED if current_state == SUCCESS else SUCCESS
    session.add(previous)
    session.flush()
    statuses = list(
        TriggerRuleDep()._get_dep_statuses(
            consumer,
            DepContext(flag_upstream_failed=True),
            session=session,
        )
    )

    assert all(status.passed for status in statuses) is (current_state == SUCCESS)
    assert consumer.state == (None if current_state == SUCCESS else UPSTREAM_FAILED)


@pytest.mark.parametrize("tail_state", [TaskInstanceState.RUNNING, REMOVED])
def test_trigger_count_cache_separates_expansions_in_different_loop_passes(dag_maker, session, tail_state):
    @task_group
    def body():
        source = PythonOperator.partial(task_id="source", python_callable=list).expand(op_kwargs=[{}, {}])
        source >> EmptyOperator(task_id="consumer")

    with dag_maker(serialized=True):
        loop = create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    for ti in dr.task_instances:
        ti.region_id = SENTINEL_REGION_ID
    session.flush()
    session.execute(delete(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id))
    context = DepContext(flag_upstream_failed=True)
    assert not context.has_regions(dr.task_instances[0], session=session)
    parent = DynamicRegion.get_or_create(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id=loop.group_id, session=session
    )
    expansions = [
        DynamicRegion.get_or_create(
            dag_id=dr.dag_id,
            run_id=dr.run_id,
            node_id="body.source",
            parent_region_id=parent.id,
            parent_region_index=index,
            session=session,
        )
        for index in (0, 1)
    ]
    session.add_all(expansions)
    session.flush()
    sources = [ti for ti in dr.task_instances if ti.task_id == "body.source"]
    for source, expansion in zip(sources, expansions):
        source.region_id, source.region_index, source.state = expansion.id, 0, SUCCESS
    source_task = dag_maker.serialized_dag.get_task("body.source")
    pending = TaskInstance(
        task=source_task,
        run_id=dr.run_id,
        dag_version_id=sources[0].dag_version_id,
        region_id=expansions[1].id,
        map_index=1,
        state=tail_state,
    )
    consumer = next(ti for ti in dr.task_instances if ti.task_id == "body.consumer")
    consumer.region_id, consumer.region_index = parent.id, 0
    consumer.task = dag_maker.serialized_dag.get_task(consumer.task_id)
    following = TaskInstance(
        task=consumer.task,
        run_id=dr.run_id,
        dag_version_id=consumer.dag_version_id,
        region_id=parent.id,
        map_index=1,
    )
    session.add_all([pending, following])
    session.flush()
    context.invalidate_upstream_task_id_counts()
    with _count_upstream_count_queries() as counter:
        first_statuses = list(
            TriggerRuleDep()._evaluate_trigger_rule(ti=consumer, dep_context=context, session=session)
        )
        next_statuses = list(
            TriggerRuleDep()._evaluate_trigger_rule(ti=following, dep_context=context, session=session)
        )

    assert first_statuses == []
    assert any(not status.passed for status in next_statuses) is (tail_state == TaskInstanceState.RUNNING)
    assert following.state is None
    assert counter["n"] == 2


@pytest.fixture
def get_task_instance(monkeypatch, session, dag_maker):
    def _get_task_instance(
        trigger_rule: TriggerRule = TriggerRule.ALL_SUCCESS,
        *,
        success: int | list[str] = 0,
        skipped: int | list[str] = 0,
        failed: int | list[str] = 0,
        upstream_failed: int | list[str] = 0,
        removed: int | list[str] = 0,
        done: int = 0,
        skipped_setup: int = 0,
        success_setup: int = 0,
        normal_tasks: list[str] | None = None,
        setup_tasks: list[str] | None = None,
    ):
        with dag_maker(session=session):
            task = BaseOperator(
                task_id="test_task",
                trigger_rule=trigger_rule,
                start_date=datetime(2015, 1, 1),
            )
            for task_id in normal_tasks or []:
                EmptyOperator(task_id=task_id) >> task
            for task_id in setup_tasks or []:
                EmptyOperator(task_id=task_id).as_setup() >> task
        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        ti.task = task

        fake_upstream_states = _UpstreamTIStates(
            success=(success if isinstance(success, int) else len(success)),
            skipped=(skipped if isinstance(skipped, int) else len(skipped)),
            failed=(failed if isinstance(failed, int) else len(failed)),
            upstream_failed=(upstream_failed if isinstance(upstream_failed, int) else len(upstream_failed)),
            removed=(removed if isinstance(removed, int) else len(removed)),
            done=done,
            skipped_setup=skipped_setup,
            success_setup=success_setup,
        )
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: fake_upstream_states)

        return ti

    return _get_task_instance


@pytest.fixture
def get_mapped_task_dagrun(session, dag_maker):
    def _get_dagrun(trigger_rule=TriggerRule.ALL_SUCCESS, state=SUCCESS, add_setup_tasks: bool = False):
        from airflow.sdk import task

        @task
        def setup_1(i):
            return 1

        @task
        def setup_2(i):
            return 1

        @task
        def setup_3(i):
            return 1

        @task
        def do_something(i):
            return 1

        @task(trigger_rule=trigger_rule)
        def do_something_else(i):
            return 1

        with dag_maker(dag_id="test_dag") as dag:
            nums = do_something.expand(i=[i + 1 for i in range(5)])
            do_something_else.expand(i=nums)
            if add_setup_tasks:
                setup_nums = setup_1.expand(i=[i + 1 for i in range(5)])
                setup_more_nums = setup_2.expand(i=setup_nums)
                setup_other_nums = setup_3.expand(i=setup_more_nums)
                setup_more_nums.as_setup() >> nums
                setup_nums.as_setup() >> nums
                setup_other_nums.as_setup() >> nums

        dr = dag_maker.create_dagrun()

        def _expand_tasks(task_instance: str, upstream: str) -> BaseOperator | None:
            ti = next(ti for ti in dr.task_instances if ti.task_id == task_instance)
            ti.region_index = 0
            expanded_task = ti.task
            region_id = ti.region_id
            dag_version = DagVersion.get_latest_version(dag.dag_id, session=session)
            if TYPE_CHECKING:
                assert dag_version
            for map_index in range(1, 5):
                ti = TaskInstance(
                    expanded_task,
                    run_id=dr.run_id,
                    region_id=region_id,
                    region_index=map_index,
                    dag_version_id=dag_version.id,
                )
                session.add(ti)
                ti.dag_run = dr
            session.flush()
            tis = dr.get_task_instances(session=session)
            for ti in tis:
                if ti.task_id == upstream:
                    if ti.region_index > 2:
                        ti.state = REMOVED
                    else:
                        ti.state = state
                    session.merge(ti)
            return expanded_task

        do_task = _expand_tasks("do_something_else", "do_something")
        if add_setup_tasks:
            _expand_tasks("setup_2", "setup_1")
            setup_task = _expand_tasks("setup_3", "setup_2")
        else:
            setup_task = None
        session.commit()
        return dr, do_task, setup_task

    return _get_dagrun


class TestTriggerRuleDep:
    def test_no_upstream_tasks(self, session, get_task_instance):
        """
        If the TI has no upstream TIs then there is nothing to check and the dep is passed
        """
        ti = get_task_instance(TriggerRule.ALL_DONE)
        dep_statuses = tuple(
            TriggerRuleDep().get_dep_statuses(ti=ti, dep_context=DepContext(), session=session)
        )
        assert len(dep_statuses) == 1
        assert dep_statuses[0].passed
        assert dep_statuses[0].reason == "The task instance did not have any upstream tasks."

    def test_always_tr(self, session, get_task_instance):
        """
        The always trigger rule should always pass this dep
        """
        ti = get_task_instance(TriggerRule.ALWAYS, normal_tasks=["a"])

        dep_statuses = tuple(
            TriggerRuleDep().get_dep_statuses(ti=ti, dep_context=DepContext(), session=session)
        )
        assert len(dep_statuses) == 1
        assert dep_statuses[0].passed
        assert dep_statuses[0].reason == "The task had a always trigger rule set."

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_one_success_tr_success(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        One-success trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ONE_SUCCESS,
            success=1,
            skipped=2,
            failed=3,
            removed=0,
            upstream_failed=2,
            done=2,
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_one_success_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        One-success trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.ONE_SUCCESS,
            success=0,
            skipped=1,
            failed=1,
            removed=1,
            upstream_failed=1,
            done=4,
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires one upstream task success, but none were found.",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_one_success_tr_failure_all_skipped(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        One-success trigger rule failure and all are skipped
        """
        ti = get_task_instance(
            TriggerRule.ONE_SUCCESS,
            success=0,
            skipped=2,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires one upstream task success, but none were found.",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_one_failure_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        One-failure trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.ONE_FAILED,
            success=2,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires one upstream task failure, but none were found.",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_one_failure_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        One-failure trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ONE_FAILED,
            success=0,
            skipped=2,
            failed=2,
            removed=0,
            upstream_failed=0,
            done=2,
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_one_failure_tr_success_no_failed(self, session, get_task_instance, flag_upstream_failed):
        """
        One-failure trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ONE_FAILED,
            success=0,
            skipped=2,
            failed=0,
            removed=0,
            upstream_failed=2,
            done=2,
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_one_done_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        One-done trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ONE_DONE,
            success=2,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_one_done_tr_success_with_failed(self, session, get_task_instance, flag_upstream_failed):
        """
        One-done trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ONE_DONE,
            success=0,
            skipped=0,
            failed=2,
            removed=0,
            upstream_failed=0,
            done=2,
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_one_done_tr_skip(self, session, get_task_instance, flag_upstream_failed, expected_ti_state):
        """
        One-done trigger rule skip
        """
        ti = get_task_instance(
            TriggerRule.ONE_DONE,
            success=0,
            skipped=2,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires at least one upstream task failure or success but none",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_one_done_tr_upstream_failed(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        One-done trigger rule upstream_failed
        """
        ti = get_task_instance(
            TriggerRule.ONE_DONE,
            success=0,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=2,
            done=2,
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires at least one upstream task failure or success but none",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_all_success_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        All-success trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ALL_SUCCESS,
            success=1,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=1,
            normal_tasks=["FakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_all_success_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        All-success trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.ALL_SUCCESS,
            success=1,
            skipped=0,
            failed=1,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to have succeeded, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_all_success_tr_skip(self, session, get_task_instance, flag_upstream_failed, expected_ti_state):
        """
        All-success trigger rule fails when some upstream tasks are skipped.
        """
        ti = get_task_instance(
            TriggerRule.ALL_SUCCESS,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to have succeeded, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_all_success_tr_skip_wait_for_past_depends_before_skipping(
        self, session, get_task_instance, flag_upstream_failed
    ):
        """
        All-success trigger rule fails when some upstream tasks are skipped. The state of the ti
        should not be set to SKIPPED when flag_upstream_failed is True and
        wait_for_past_depends_before_skipping is True and the past depends are not met.
        """
        ti = get_task_instance(
            TriggerRule.ALL_SUCCESS,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        xcom_mock = Mock(return_value=None)
        with mock.patch("airflow.models.taskinstance.TaskInstance.xcom_pull", xcom_mock):
            _test_trigger_rule(
                ti=ti,
                session=session,
                flag_upstream_failed=flag_upstream_failed,
                wait_for_past_depends_before_skipping=True,
                expected_reason=(
                    "Task should be skipped but the past depends are not met"
                    if flag_upstream_failed
                    else "requires all upstream tasks to have succeeded, but found 1"
                ),
            )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_all_success_tr_skip_wait_for_past_depends_before_skipping_past_depends_met(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        All-success trigger rule fails when some upstream tasks are skipped. The state of the ti
        should be set to SKIPPED when flag_upstream_failed is True and
        wait_for_past_depends_before_skipping is True and the past depends are met.
        """
        ti = get_task_instance(
            TriggerRule.ALL_SUCCESS,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        xcom_mock = Mock(return_value=True)
        with mock.patch("airflow.models.taskinstance.TaskInstance.xcom_pull", xcom_mock):
            _test_trigger_rule(
                ti=ti,
                session=session,
                flag_upstream_failed=flag_upstream_failed,
                wait_for_past_depends_before_skipping=True,
                expected_ti_state=expected_ti_state,
                expected_reason="requires all upstream tasks to have succeeded, but found 1",
            )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_none_failed_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        None failed trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_none_failed_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        None failed trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED,
            success=1,
            skipped=1,
            failed=1,
            removed=0,
            upstream_failed=0,
            done=3,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID", "FailedFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="all upstream tasks to have succeeded or been skipped, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_none_failed_tr_failure_with_upstream_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        None failed skip trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=1,
            done=3,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID", "FailedFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="all upstream tasks to have succeeded or been skipped, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_none_failed_min_one_success_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        None failed min one success trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state", "expected_reason"),
        [
            (True, SKIPPED, "requires at least one upstream task success"),
            (False, None, "requires at least one upstream task success"),
        ],
    )
    def test_none_failed_min_one_success_tr_skipped(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state, expected_reason
    ):
        """
        None failed min one success trigger rule with all skipped upstreams
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            success=0,
            skipped=2,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_ti_state=expected_ti_state,
            expected_reason=expected_reason,
        )

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_none_failed_min_one_success_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        None failed min one success trigger rule failure due to single failure
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            success=1,
            skipped=1,
            failed=1,
            removed=0,
            upstream_failed=0,
            done=3,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID", "FailedFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="all upstream tasks to have succeeded or been skipped, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_none_failed_min_one_success_tr_upstream_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        None failed min one success trigger rule failure due to single upstream failure
        """
        ti = get_task_instance(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=1,
            done=3,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID", "FailedFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="all upstream tasks to have succeeded or been skipped, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_all_failed_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        All-failed trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ALL_FAILED,
            success=0,
            skipped=0,
            failed=2,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_all_failed_tr_failure(self, session, get_task_instance, flag_upstream_failed, expected_ti_state):
        """
        All-failed trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.ALL_FAILED,
            success=2,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to have failed, but found 2",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_all_done_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        All-done trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE,
            success=2,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(
        ("task_cfg", "states", "exp_reason", "exp_state"),
        [
            pytest.param(
                dict(work=2, setup=0),
                dict(success=2, done=2),
                None,
                None,
                id="no setups",
            ),
            pytest.param(
                dict(work=2, setup=1),
                dict(success=2, done=2),
                "but found 1 task(s) that were not done",
                None,
                id="setup not done",
            ),
            pytest.param(
                dict(work=2, setup=1),
                dict(success=2, done=3),
                "requires at least one upstream setup task be successful",
                UPSTREAM_FAILED,
                id="setup failed",
            ),
            pytest.param(
                dict(work=2, setup=2),
                dict(success=2, done=4, success_setup=1),
                None,
                None,
                id="one setup failed one success",
            ),
            pytest.param(
                dict(work=2, setup=2),
                dict(success=2, done=3, success_setup=1),
                "found 1 task(s) that were not done",
                None,
                id="one setup success one running",
            ),
            pytest.param(
                dict(work=2, setup=1),
                dict(success=2, done=3, failed=1),
                "requires at least one upstream setup task be successful",
                UPSTREAM_FAILED,
                id="setup failed",
            ),
            pytest.param(
                dict(work=2, setup=2),
                dict(success=2, done=4, failed=1, skipped_setup=1),
                "requires at least one upstream setup task be successful",
                UPSTREAM_FAILED,
                id="one setup failed one skipped",
            ),
            pytest.param(
                dict(work=2, setup=2),
                dict(success=2, done=4, failed=0, skipped_setup=2),
                "requires at least one upstream setup task be successful",
                SKIPPED,
                id="two setups both skipped",
            ),
            pytest.param(
                dict(work=2, setup=1),
                dict(success=3, done=3, success_setup=1),
                None,
                None,
                id="all success",
            ),
            pytest.param(
                dict(work=2, setup=1),
                dict(success=1, done=3, success_setup=1),
                None,
                None,
                id="work failed",
            ),
            pytest.param(
                dict(work=2, setup=1),
                dict(success=2, done=3, skipped_setup=1),
                "requires at least one upstream setup task be successful",
                SKIPPED,
                id="one setup; skipped",
            ),
        ],
    )
    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_teardown_tr_not_all_done(
        self, task_cfg, states, exp_reason, exp_state, session, get_task_instance, flag_upstream_failed
    ):
        """
        All-done trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE_SETUP_SUCCESS,
            **states,
            normal_tasks=[f"w{x}" for x in range(task_cfg["work"])],
            setup_tasks=[f"s{x}" for x in range(task_cfg["setup"])],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason=exp_reason,
            expected_ti_state=exp_state if exp_state and flag_upstream_failed else None,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_teardown_waits_for_in_scope_tasks(self, session, dag_maker, flag_upstream_failed):
        """
        Teardown should not run until all tasks between setup and teardown are done.

        Regression test for https://github.com/apache/airflow/issues/29332
        """
        with dag_maker(session=session):
            setup = EmptyOperator(task_id="setup").as_setup()
            t1 = EmptyOperator(task_id="t1")
            t2 = EmptyOperator(task_id="t2")
            t3 = EmptyOperator(task_id="t3")
            teardown_task = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
            setup >> t1 >> t2 >> t3 >> teardown_task

        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}

        for task_id in ("setup", "t2", "t3"):
            tis[task_id].state = SUCCESS
            session.merge(tis[task_id])
        session.flush()

        teardown_ti = tis["teardown"]
        teardown_ti.task = dag_maker.dag.get_task("teardown")
        assert teardown_ti.state is None

        dep_statuses = tuple(
            TriggerRuleDep()._evaluate_trigger_rule(
                ti=teardown_ti,
                dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
                session=session,
            )
        )
        assert len(dep_statuses) == 1
        assert not dep_statuses[0].passed
        assert "in-scope" in dep_statuses[0].reason

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_teardown_runs_when_all_in_scope_tasks_done(self, session, dag_maker, flag_upstream_failed):
        """
        Teardown should run when all tasks between setup and teardown are done.
        """
        with dag_maker(session=session):
            setup = EmptyOperator(task_id="setup").as_setup()
            t1 = EmptyOperator(task_id="t1")
            t2 = EmptyOperator(task_id="t2")
            t3 = EmptyOperator(task_id="t3")
            teardown_task = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
            setup >> t1 >> t2 >> t3 >> teardown_task

        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}

        for task_id in ("setup", "t1", "t2", "t3"):
            tis[task_id].state = SUCCESS
            session.merge(tis[task_id])
        session.flush()

        teardown_ti = tis["teardown"]
        teardown_ti.task = dag_maker.dag.get_task("teardown")
        assert teardown_ti.state is None

        dep_statuses = tuple(
            TriggerRuleDep()._evaluate_trigger_rule(
                ti=teardown_ti,
                dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
                session=session,
            )
        )
        assert not dep_statuses

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_teardown_waits_for_multiple_cleared_in_scope_tasks(
        self, session, dag_maker, flag_upstream_failed
    ):
        """
        Teardown should wait when multiple in-scope tasks are not done.
        """
        with dag_maker(session=session):
            setup = EmptyOperator(task_id="setup").as_setup()
            t1 = EmptyOperator(task_id="t1")
            t2 = EmptyOperator(task_id="t2")
            t3 = EmptyOperator(task_id="t3")
            teardown_task = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
            setup >> t1 >> t2 >> t3 >> teardown_task

        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}

        tis["setup"].state = SUCCESS
        tis["t3"].state = SUCCESS
        session.merge(tis["setup"])
        session.merge(tis["t3"])
        session.flush()

        teardown_ti = tis["teardown"]
        teardown_ti.task = dag_maker.dag.get_task("teardown")
        assert teardown_ti.state is None

        dep_statuses = tuple(
            TriggerRuleDep()._evaluate_trigger_rule(
                ti=teardown_ti,
                dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
                session=session,
            )
        )
        assert len(dep_statuses) == 1
        assert not dep_statuses[0].passed

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_teardown_waits_for_parallel_branches(self, session, dag_maker, flag_upstream_failed):
        """
        Teardown should wait when parallel branches have incomplete tasks.

        Reproduces the DAG shape from https://github.com/apache/airflow/issues/29332:
        setup >> [t_fail, t_slow] >> downstream >> teardown
        where t_slow is still running when teardown is evaluated.
        """
        with dag_maker(session=session):
            setup = EmptyOperator(task_id="setup").as_setup()
            t_fail = EmptyOperator(task_id="t_fail")
            t_slow = EmptyOperator(task_id="t_slow")
            downstream = EmptyOperator(task_id="downstream")
            teardown_task = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
            setup >> [t_fail, t_slow] >> downstream >> teardown_task

        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}

        tis["setup"].state = SUCCESS
        tis["t_fail"].state = FAILED
        # t_slow is still running (state=None)
        session.merge(tis["setup"])
        session.merge(tis["t_fail"])
        session.flush()

        teardown_ti = tis["teardown"]
        teardown_ti.task = dag_maker.dag.get_task("teardown")

        dep_statuses = tuple(
            TriggerRuleDep()._evaluate_trigger_rule(
                ti=teardown_ti,
                dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
                session=session,
            )
        )
        assert len(dep_statuses) == 1
        assert not dep_statuses[0].passed

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_teardown_runs_when_in_scope_tasks_failed(self, session, dag_maker, flag_upstream_failed):
        """
        Teardown should run when all in-scope tasks are done, even if some FAILED.

        Teardowns must run regardless of upstream failure state to clean up resources.
        """
        with dag_maker(session=session):
            setup = EmptyOperator(task_id="setup").as_setup()
            t1 = EmptyOperator(task_id="t1")
            t2 = EmptyOperator(task_id="t2")
            teardown_task = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
            setup >> t1 >> t2 >> teardown_task

        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}

        tis["setup"].state = SUCCESS
        tis["t1"].state = FAILED
        tis["t2"].state = UPSTREAM_FAILED
        for tid in ("setup", "t1", "t2"):
            session.merge(tis[tid])
        session.flush()

        teardown_ti = tis["teardown"]
        teardown_ti.task = dag_maker.dag.get_task("teardown")

        dep_statuses = tuple(
            TriggerRuleDep()._evaluate_trigger_rule(
                ti=teardown_ti,
                dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
                session=session,
            )
        )
        # All in-scope tasks are in terminal states, teardown should proceed
        assert not dep_statuses

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_all_skipped_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        All-skipped trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.ALL_SKIPPED,
            success=1,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=1,
            normal_tasks=["FakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to have been skipped, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_all_skipped_tr_failure_upstream_failed(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        All-skipped trigger rule failure if an upstream task is in a `upstream_failed` state
        """
        ti = get_task_instance(
            TriggerRule.ALL_SKIPPED,
            success=0,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=1,
            done=1,
            normal_tasks=["FakeTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to have been skipped, but found 1",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_all_skipped_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        All-skipped trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.ALL_SKIPPED,
            success=0,
            skipped=3,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=3,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID", "FailedFakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_all_done_tr_failure(self, session, get_task_instance, flag_upstream_failed):
        """
        All-done trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE,
            success=1,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=1,
            normal_tasks=["FakeTaskID"],
        )
        EmptyOperator(task_id="OtherFakeTeakID", dag=ti.task.dag) >> ti.task  # An unfinished upstream.

        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to have completed, but found 1",
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_none_skipped_tr_success(self, session, get_task_instance, flag_upstream_failed):
        """
        None-skipped trigger rule success
        """
        ti = get_task_instance(
            TriggerRule.NONE_SKIPPED,
            success=2,
            skipped=0,
            failed=1,
            removed=0,
            upstream_failed=0,
            done=3,
            normal_tasks=["FakeTaskID", "OtherFakeTaskID", "FailedFakeTaskID"],
        )
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_none_skipped_tr_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        None-skipped trigger rule failure
        """
        ti = get_task_instance(
            TriggerRule.NONE_SKIPPED,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["FakeTaskID", "SkippedTaskID"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_ti_state=expected_ti_state,
            expected_reason="requires all upstream tasks to not have been skipped, but found 1",
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_none_skipped_tr_failure_empty(self, session, get_task_instance, flag_upstream_failed):
        """
        None-skipped trigger rule fails until all upstream tasks have completed execution
        """
        ti = get_task_instance(
            TriggerRule.NONE_SKIPPED,
            success=0,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=0,
        )
        EmptyOperator(task_id="FakeTeakID", dag=ti.task.dag) >> ti.task  # An unfinished upstream.

        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all upstream tasks to not have been skipped, but found 0",
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_unknown_tr(self, session, get_task_instance, flag_upstream_failed):
        """
        Unknown trigger rules should cause this dep to fail
        """
        ti = get_task_instance(
            TriggerRule.ALWAYS,
            success=1,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=1,
        )
        ti.task.trigger_rule = "Unknown Trigger Rule"

        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="No strategy to evaluate trigger rule 'Unknown Trigger Rule'.",
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, None), (False, None)])
    def test_all_done_min_one_success_with_mixed_success_and_failure(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        Test ALL_DONE_MIN_ONE_SUCCESS trigger rule with mixed upstream task states.

        When upstream tasks have mixed states (success and failure), the trigger rule
        should pass since all non-skipped tasks are done and at least one succeeded.
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
            success=1,
            skipped=0,
            failed=1,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["upstream_success_task", "upstream_failure_task"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, None), (False, None)])
    def test_all_done_min_one_success_with_all_successful_upstreams(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        Test ALL_DONE_MIN_ONE_SUCCESS trigger rule with all upstream tasks successful.

        When all upstream tasks succeed, the trigger rule should pass as the minimum
        requirement of at least one success is satisfied.
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
            success=2,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["upstream_success_task_1", "upstream_success_task_2"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
    def test_all_done_min_one_success_with_success_and_skipped_upstream(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        Test ALL_DONE_MIN_ONE_SUCCESS trigger rule with success and skipped upstream tasks.

        When upstream tasks include both successful and skipped tasks, the trigger rule
        should fail because skipped tasks violate the "all non-skipped tasks done" requirement.
        The task should be skipped when flag_upstream_failed is True.
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
            success=1,
            skipped=1,
            failed=0,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["upstream_success_task", "upstream_skipped_task"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all non-skipped upstream tasks to have completed, but found 1 skipped task(s)",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_all_done_min_one_success_with_all_failed_upstreams(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        Test ALL_DONE_MIN_ONE_SUCCESS trigger rule with all upstream tasks failed.

        When all upstream tasks have failed, the trigger rule should fail because
        there are no successful tasks to satisfy the "at least one success" requirement.
        The task should be marked as UPSTREAM_FAILED when flag_upstream_failed is True.
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
            success=0,
            skipped=0,
            failed=2,
            removed=0,
            upstream_failed=0,
            done=2,
            normal_tasks=["upstream_failed_task_1", "upstream_failed_task_2"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all non-skipped upstream tasks to have completed and at least one upstream task has succeeded",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"), [(True, UPSTREAM_FAILED), (False, None)]
    )
    def test_all_done_min_one_success_with_upstream_failed_cascade(
        self, session, get_task_instance, flag_upstream_failed, expected_ti_state
    ):
        """
        Test ALL_DONE_MIN_ONE_SUCCESS trigger rule with upstream failure cascade.

        When upstream tasks are in UPSTREAM_FAILED state (cascaded from earlier failures),
        the trigger rule should fail because there are no successful tasks to satisfy
        the "at least one success" requirement. The task should be marked as UPSTREAM_FAILED
        when flag_upstream_failed is True.
        """
        ti = get_task_instance(
            TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
            success=0,
            skipped=0,
            failed=0,
            removed=0,
            upstream_failed=1,
            done=1,
            normal_tasks=["upstream_cascaded_failure_task"],
        )
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires all non-skipped upstream tasks to have completed and at least one upstream task has succeeded",
            expected_ti_state=expected_ti_state,
        )

    def test_UpstreamTIStates(self, session, dag_maker):
        """
        this test tests the helper class '_UpstreamTIStates' as a unit and inside update_state
        """
        with dag_maker(session=session):
            op1 = EmptyOperator(task_id="op1")
            op2 = EmptyOperator(task_id="op2")
            op3 = EmptyOperator(task_id="op3")
            op4 = EmptyOperator(task_id="op4")
            op5 = EmptyOperator(task_id="op5", trigger_rule=TriggerRule.ONE_FAILED)

            op1 >> (op2, op3) >> op4
            (op2, op3, op4) >> op5

        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.task_instances}

        tis["op1"].state = SUCCESS
        tis["op2"].state = FAILED
        tis["op3"].state = SUCCESS
        tis["op4"].state = SUCCESS
        tis["op5"].state = SUCCESS

        def _get_finished_tis(task_id: str) -> Iterator[TaskInstance]:
            return (ti for ti in tis.values() if ti.task_id in tis[task_id].task.upstream_task_ids)

        # check handling with cases that tasks are triggered from backfill with no finished tasks
        assert _UpstreamTIStates.calculate(_get_finished_tis("op2")) == (1, 0, 0, 0, 0, 1, 0, 0)
        assert _UpstreamTIStates.calculate(_get_finished_tis("op4")) == (1, 0, 1, 0, 0, 2, 0, 0)
        assert _UpstreamTIStates.calculate(_get_finished_tis("op5")) == (2, 0, 1, 0, 0, 3, 0, 0)

        dr.update_state(session=session)
        assert dr.state == DagRunState.SUCCESS

    @pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, REMOVED), (False, None)])
    def test_mapped_task_upstream_removed_with_all_success_trigger_rules(
        self,
        monkeypatch,
        session,
        get_mapped_task_dagrun,
        flag_upstream_failed,
        expected_ti_state,
    ):
        """
        Test ALL_SUCCESS trigger rule with mapped task upstream removed
        """
        dr, task, _ = get_mapped_task_dagrun()

        # ti with removed upstream ti
        ti = next(
            ti
            for ti in dr.get_task_instances(session=session)
            if ti.task_id == "do_something_else" and ti.region_index == 3
        )
        ti.task = task

        upstream_states = _UpstreamTIStates(
            success=3,
            skipped=0,
            failed=0,
            removed=2,
            upstream_failed=0,
            done=5,
            skipped_setup=0,
            success_setup=0,
        )
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)

        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.flaky(reruns=3, reruns_delay=1)
    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_mapped_task_upstream_removed_with_all_failed_trigger_rules(
        self,
        monkeypatch,
        session,
        get_mapped_task_dagrun,
        flag_upstream_failed,
    ):
        """
        Test ALL_FAILED trigger rule with mapped task upstream removed
        """
        dr, task, _ = get_mapped_task_dagrun(trigger_rule=TriggerRule.ALL_FAILED, state=FAILED)

        # ti with removed upstream ti
        ti = next(
            ti
            for ti in dr.get_task_instances(session=session)
            if ti.task_id == "do_something_else" and ti.region_index == 3
        )
        ti.task = task

        upstream_states = _UpstreamTIStates(
            success=0,
            skipped=0,
            failed=3,
            removed=2,
            upstream_failed=0,
            done=5,
            skipped_setup=0,
            success_setup=0,
        )
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)

        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.flaky(reruns=5)
    @pytest.mark.parametrize(
        "trigger_rule", [TriggerRule.NONE_FAILED, TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS]
    )
    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    def test_mapped_task_upstream_removed_with_none_failed_trigger_rules(
        self,
        monkeypatch,
        session,
        get_mapped_task_dagrun,
        trigger_rule,
        flag_upstream_failed,
    ):
        """
        Test NONE_FAILED trigger rule with mapped task upstream removed
        """
        dr, task, _ = get_mapped_task_dagrun(trigger_rule=trigger_rule)

        # ti with removed upstream ti
        ti = next(
            ti
            for ti in dr.get_task_instances(session=session)
            if ti.task_id == "do_something_else" and ti.region_index == 3
        )
        ti.task = task

        upstream_states = _UpstreamTIStates(
            success=3,
            skipped=0,
            failed=0,
            removed=2,
            upstream_failed=0,
            done=5,
            skipped_setup=0,
            success_setup=0,
        )
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)

        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)

    @pytest.mark.flaky(reruns=5)
    @pytest.mark.parametrize(
        ("flag_upstream_failed", "expected_ti_state"),
        [(True, UPSTREAM_FAILED), (False, None)],
    )
    def test_mapped_task_upstream_all_removed_with_none_failed_min_one_success_trigger_rule(
        self,
        monkeypatch,
        session,
        get_mapped_task_dagrun,
        flag_upstream_failed,
        expected_ti_state,
    ):
        """
        Test NONE_FAILED_MIN_ONE_SUCCESS trigger rule with all mapped upstream tasks removed.
        """
        dr, task, _ = get_mapped_task_dagrun(
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            state=REMOVED,
        )

        # ti with removed upstream ti
        ti = next(
            ti
            for ti in dr.get_task_instances(session=session)
            if ti.task_id == "do_something_else" and ti.region_index == 3
        )
        ti.task = task

        upstream_states = _UpstreamTIStates(
            success=0,
            skipped=0,
            failed=0,
            removed=5,
            upstream_failed=0,
            done=5,
            skipped_setup=0,
            success_setup=0,
        )
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)

        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            expected_reason="requires at least one upstream task success",
            expected_ti_state=expected_ti_state,
        )

    @pytest.mark.parametrize("flag_upstream_failed", [True, False])
    @pytest.mark.parametrize(
        ("trigger_rule", "upstream_states"),
        [
            (
                TriggerRule.ALL_SUCCESS,
                _UpstreamTIStates(
                    success=3,
                    skipped=0,
                    failed=0,
                    upstream_failed=0,
                    removed=2,
                    done=5,
                    skipped_setup=0,
                    success_setup=0,
                ),
            ),
            (
                TriggerRule.ALL_FAILED,
                _UpstreamTIStates(
                    success=0,
                    skipped=0,
                    failed=3,
                    upstream_failed=0,
                    removed=2,
                    done=5,
                    skipped_setup=0,
                    success_setup=0,
                ),
            ),
            (
                TriggerRule.NONE_FAILED,
                _UpstreamTIStates(
                    success=3,
                    skipped=0,
                    failed=0,
                    upstream_failed=0,
                    removed=2,
                    done=5,
                    skipped_setup=0,
                    success_setup=0,
                ),
            ),
            (
                TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
                _UpstreamTIStates(
                    success=3,
                    skipped=0,
                    failed=0,
                    upstream_failed=0,
                    removed=2,
                    done=5,
                    skipped_setup=0,
                    success_setup=0,
                ),
            ),
            (
                TriggerRule.ALL_DONE_MIN_ONE_SUCCESS,
                _UpstreamTIStates(
                    success=3,
                    skipped=0,
                    failed=0,
                    upstream_failed=0,
                    removed=2,
                    done=5,
                    skipped_setup=0,
                    success_setup=0,
                ),
            ),
        ],
    )
    def test_non_mapped_task_ignores_removed_upstream_tis(
        self,
        monkeypatch,
        session,
        get_task_instance,
        flag_upstream_failed,
        trigger_rule,
        upstream_states,
    ):
        """
        Non-mapped trigger-rule checks should exclude removed upstream task instances.
        """
        ti = get_task_instance(
            trigger_rule,
            normal_tasks=["upstream_1", "upstream_2", "upstream_3", "upstream_4", "upstream_5"],
        )
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)
        _test_trigger_rule(ti=ti, session=session, flag_upstream_failed=flag_upstream_failed)


def test_upstream_in_mapped_group_triggers_only_relevant(dag_maker, session):
    from airflow.sdk import task, task_group

    with dag_maker(session=session, serialized=True):

        @task
        def t(x):
            return x

        @task_group
        def tg1(x):
            t1 = t.override(task_id="t1")(x=x)
            return t.override(task_id="t2")(x=t1)

        t2 = tg1.expand(x=[1, 2, 3])

        @task_group
        def tg2(x):
            return t.override(task_id="t3")(x=t2)

        vals2 = tg2.expand(x=[4, 5, 6])
        t.override(task_id="t4")(x=vals2)

    dr: DagRun = dag_maker.create_dagrun()

    def _one_scheduling_decision_iteration() -> dict[tuple[str, int], TaskInstance]:
        decision = dr.task_instance_scheduling_decisions(session=session)
        return {(ti.task_id, ti.map_index): ti for ti in decision.schedulable_tis}

    # Initial decision.
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("tg1.t1", 0), ("tg1.t1", 1), ("tg1.t1", 2)]

    # After running the first t1, the first t2 becomes immediately available.
    dag_maker.run_ti(task_id="tg1.t1", map_index=0, dag_run=dr)
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("tg1.t1", 1), ("tg1.t1", 2), ("tg1.t2", 0)]

    # Similarly for the subsequent t2 instances.
    dag_maker.run_ti(task_id="tg1.t1", map_index=2, dag_run=dr)
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("tg1.t1", 1), ("tg1.t2", 0), ("tg1.t2", 2)]

    # But running t2 partially does not make t3 available.
    dag_maker.run_ti(task_id="tg1.t1", map_index=1, dag_run=dr)
    dag_maker.run_ti(task_id="tg1.t2", map_index=0, dag_run=dr)
    dag_maker.run_ti(task_id="tg1.t2", map_index=2, dag_run=dr)
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("tg1.t2", 1)]

    # Only after all t2 instances are run does t3 become available.
    dag_maker.run_ti(task_id="tg1.t2", map_index=1, dag_run=dr)
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("tg2.t3", 0), ("tg2.t3", 1), ("tg2.t3", 2)]

    # But running t3 partially does not make t4 available.
    dag_maker.run_ti(task_id="tg2.t3", map_index=0, dag_run=dr)
    dag_maker.run_ti(task_id="tg2.t3", map_index=2, dag_run=dr)
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("tg2.t3", 1)]

    # Only after all t3 instances are run does t4 become available.
    dag_maker.run_ti(task_id="tg2.t3", map_index=1, dag_run=dr)
    tis = _one_scheduling_decision_iteration()
    assert sorted(tis) == [("t4", -1)]


def test_upstream_in_mapped_group_when_mapped_tasks_list_is_empty(dag_maker, session):
    from airflow.sdk import task, task_group

    with dag_maker(session=session, serialized=True):

        @task
        def t(x):
            return x

        @task_group
        def tg(x):
            t1 = t.override(task_id="t1")(x=x)
            return t.override(task_id="t2")(x=t1)

        t2 = tg.expand(x=[])
        t.override(task_id="t3")(x=t2)

    dr: DagRun = dag_maker.create_dagrun()

    def _one_scheduling_decision_iteration() -> dict[tuple[str, int], TaskInstance]:
        decision = dr.task_instance_scheduling_decisions(session=session)
        return {(ti.task_id, ti.map_index): ti for ti in decision.schedulable_tis}

    # should return an empty dict
    tis = _one_scheduling_decision_iteration()
    assert tis == {}


@pytest.mark.parametrize("flag_upstream_failed", [True, False])
@pytest.mark.need_serialized_dag
def test_mapped_task_check_before_expand(dag_maker, session, flag_upstream_failed):
    """
    t3 depends on t2, which depends on t1 for expansion. Since t1 has not yet run, t2 has not expanded yet,
    and we need to guarantee this lack of expansion does not fail the dependency-checking logic.
    """
    with dag_maker(session=session) as dag:

        @task
        def t(x):
            return x

        @task_group
        def tg(a):
            b = t.override(task_id="t2")(a)
            c = t.override(task_id="t3")(b)
            return c

        tg.expand(a=t([1, 2, 3]))

    dr: DagRun = dag_maker.create_dagrun()
    ti = next(ti for ti in dr.task_instances if ti.task_id == "tg.t3" and ti.map_index == -1)
    ti.refresh_from_task(dag.get_task(ti.task_id))

    _test_trigger_rule(
        ti=ti,
        session=session,
        flag_upstream_failed=flag_upstream_failed,
        expected_reason="requires all upstream tasks to have succeeded, but found 1",
    )


@pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
@pytest.mark.need_serialized_dag
def test_mapped_task_group_finished_upstream_before_expand(
    dag_maker, session, flag_upstream_failed, expected_ti_state
):
    """
    t3 depends on t2, which was skipped before it was expanded. We need to guarantee this lack of expansion
    does not fail the dependency-checking logic.
    """
    with dag_maker(session=session) as dag:

        @task
        def t(x):
            return x

        @task_group
        def tg(x):
            return t.override(task_id="t3")(x=x)

        t.override(task_id="t2").expand(x=t.override(task_id="t1")([1, 2])) >> tg.expand(x=[1, 2])

    dr: DagRun = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
    tis["t2"].set_state(SKIPPED, session=session)
    session.flush()

    tis["tg.t3"].refresh_from_task(dag.get_task("tg.t3"))
    _test_trigger_rule(
        ti=tis["tg.t3"],
        session=session,
        flag_upstream_failed=flag_upstream_failed,
        expected_reason="requires all upstream tasks to have succeeded, but found 1",
        expected_ti_state=expected_ti_state,
    )


class TestTriggerRuleDepSetupConstraint:
    @staticmethod
    def get_ti(dr, task_id):
        return next(ti for ti in dr.task_instances if ti.task_id == task_id)

    def get_dep_statuses(self, dr, task_id, flag_upstream_failed=False, session=None):
        return list(
            TriggerRuleDep()._get_dep_statuses(
                ti=self.get_ti(dr, task_id),
                dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
                session=session,
            )
        )

    def test_setup_constraint_blocks_execution(self, dag_maker, session):
        with dag_maker(session=session):

            @task
            def t1():
                return 1

            @task
            def t2():
                return 2

            @task
            def t3():
                return 3

            t1_task = t1()
            t2_task = t2()
            t3_task = t3()
            t1_task >> t2_task >> t3_task
            t1_task.as_setup()
        dr = dag_maker.create_dagrun()

        # setup constraint is not applied to t2 because it has a direct setup
        # so even though the setup is not done, the check passes
        # but trigger rule fails because the normal trigger rule dep behavior
        statuses = self.get_dep_statuses(dr, "t2", session=session)
        assert len(statuses) == 1
        assert statuses[0].passed is False
        assert statuses[0].reason.startswith("Task's trigger rule 'all_success' requires all upstream tasks")

        # t3 has an indirect setup so the setup check fails
        # trigger rule also fails
        statuses = self.get_dep_statuses(dr, "t3", session=session)
        assert len(statuses) == 2
        assert statuses[0].passed is False
        assert statuses[0].reason.startswith("All setup tasks must complete successfully")
        assert statuses[1].passed is False
        assert statuses[1].reason.startswith("Task's trigger rule 'all_success' requires all upstream tasks")

    @pytest.mark.parametrize(
        ("setup_state", "expected"), [(None, None), ("failed", "upstream_failed"), ("skipped", "skipped")]
    )
    def test_setup_constraint_changes_state_appropriately(self, dag_maker, session, setup_state, expected):
        with dag_maker(session=session):

            @task
            def t1():
                return 1

            @task
            def t2():
                return 2

            @task
            def t3():
                return 3

            t1_task = t1()
            t2_task = t2()
            t3_task = t3()
            t1_task >> t2_task >> t3_task
            t1_task.as_setup()
        dr = dag_maker.create_dagrun()

        # if the setup fails then now, in processing the trigger rule dep, the ti states
        # will be updated
        if setup_state:
            self.get_ti(dr, "t1").state = setup_state
        session.commit()
        (status,) = self.get_dep_statuses(dr, "t2", flag_upstream_failed=True, session=session)
        assert status.passed is False
        # t2 fails on the non-setup-related trigger rule constraint since it has
        # a direct setup
        assert status.reason.startswith("Task's trigger rule 'all_success' requires")
        assert self.get_ti(dr, "t2").state == expected
        assert self.get_ti(dr, "t3").state is None  # hasn't been evaluated yet

        # unlike t2, t3 fails on the setup constraint, and the normal trigger rule
        # constraint is not actually evaluated, since it ain't gonna run anyway
        if setup_state is None:
            # when state is None, setup constraint doesn't mutate ti state, so we get
            # two failure reasons -- setup constraint and trigger rule
            (status, _) = self.get_dep_statuses(dr, "t3", flag_upstream_failed=True, session=session)
        else:
            (status,) = self.get_dep_statuses(dr, "t3", flag_upstream_failed=True, session=session)
        assert status.reason.startswith("All setup tasks must complete successfully")
        assert self.get_ti(dr, "t3").state == expected

    @pytest.mark.parametrize(
        ("setup_state", "expected"), [(None, None), ("failed", "upstream_failed"), ("skipped", "skipped")]
    )
    def test_setup_constraint_will_fail_or_skip_fast(self, dag_maker, session, setup_state, expected):
        """
        When a setup fails or skips, the tasks that depend on it will immediately fail or skip
        and not, for example, wait for all setups to complete before determining what is
        the appropriate state.  This is a bit of a race condition, but it's consistent
        with the behavior for many-to-one direct upstream task relationships, and it's
        required if you want to fail fast.

        So in this test we verify that if even one setup is failed or skipped, the
        state will propagate to the in-scope work tasks.
        """
        with dag_maker(session=session):

            @task
            def s1():
                return 1

            @task
            def s2():
                return 1

            @task
            def w1():
                return 2

            @task
            def w2():
                return 3

            s1 = s1().as_setup()
            s2 = s2().as_setup()
            [s1, s2] >> w1() >> w2()
        dr = dag_maker.create_dagrun()

        # if the setup fails then now, in processing the trigger rule dep, the ti states
        # will be updated
        if setup_state:
            self.get_ti(dr, "s2").state = setup_state
        session.commit()
        (status,) = self.get_dep_statuses(dr, "w1", flag_upstream_failed=True, session=session)
        assert status.passed is False
        # t2 fails on the non-setup-related trigger rule constraint since it has
        # a direct setup
        assert status.reason.startswith("Task's trigger rule 'all_success' requires")
        assert self.get_ti(dr, "w1").state == expected
        assert self.get_ti(dr, "w2").state is None  # hasn't been evaluated yet

        # unlike t2, t3 fails on the setup constraint, and the normal trigger rule
        # constraint is not actually evaluated, since it ain't gonna run anyway
        if setup_state is None:
            # when state is None, setup constraint doesn't mutate ti state, so we get
            # two failure reasons -- setup constraint and trigger rule
            (status, _) = self.get_dep_statuses(dr, "w2", flag_upstream_failed=True, session=session)
        else:
            (status,) = self.get_dep_statuses(dr, "w2", flag_upstream_failed=True, session=session)
        assert status.reason.startswith("All setup tasks must complete successfully")
        assert self.get_ti(dr, "w2").state == expected


@pytest.mark.flaky(reruns=5)
@pytest.mark.parametrize(
    ("map_index", "flag_upstream_failed", "expected_ti_state"),
    [(2, True, None), (3, True, REMOVED), (4, True, REMOVED), (3, False, None)],
)
def test_setup_constraint_mapped_task_upstream_removed_and_success(
    dag_maker,
    session,
    get_mapped_task_dagrun,
    map_index,
    flag_upstream_failed,
    expected_ti_state,
):
    """
    Dynamically mapped setup task with successful and removed upstream tasks. Expect rule to be
    successful. State is set to REMOVED for map index >= n success
    """
    dr, _, setup_task = get_mapped_task_dagrun(add_setup_tasks=True)

    ti = next(
        ti
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == "setup_3" and ti.region_index == map_index
    )
    ti.task = setup_task

    _test_trigger_rule(
        ti=ti,
        session=session,
        flag_upstream_failed=flag_upstream_failed,
        expected_ti_state=expected_ti_state,
    )


@pytest.mark.parametrize(
    (
        "flag_upstream_failed",
        "wait_for_past_depends_before_skipping",
        "past_depends_met",
        "expected_ti_state",
        "expect_failure",
    ),
    [
        (False, True, True, None, False),
        (False, True, False, None, False),
        (False, False, False, None, False),
        (False, False, True, None, False),
        (True, False, False, SKIPPED, False),
        (True, False, True, SKIPPED, False),
        (True, True, False, None, True),
        (True, True, True, SKIPPED, False),
    ],
)
def test_setup_constraint_wait_for_past_depends_before_skipping(
    dag_maker,
    session,
    get_task_instance,
    monkeypatch,
    flag_upstream_failed,
    wait_for_past_depends_before_skipping,
    past_depends_met,
    expected_ti_state,
    expect_failure,
):
    """
    Setup task with a skipped upstream task.
    * If flag_upstream_failed is False then do not expect either a failure nor a modified state.
    * If flag_upstream_failed is True and wait_for_past_depends_before_skipping is False then expect the
      state to be set to SKIPPED but no failure.
    * If both flag_upstream_failed and wait_for_past_depends_before_skipping are True then if the past
      depends are met the state is expected to be SKIPPED and no failure, otherwise the state is not
      expected to change but the trigger rule should fail.
    """
    ti = get_task_instance(
        trigger_rule=TriggerRule.ALL_DONE,
        success=1,
        skipped=1,
        failed=0,
        removed=0,
        upstream_failed=0,
        done=2,
        setup_tasks=["FakeTaskID", "OtherFakeTaskID"],
    )

    xcom_mock = Mock(return_value=True if past_depends_met else None)
    with mock.patch("airflow.models.taskinstance.TaskInstance.xcom_pull", xcom_mock):
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=flag_upstream_failed,
            wait_for_past_depends_before_skipping=wait_for_past_depends_before_skipping,
            expected_ti_state=expected_ti_state,
            expected_reason=(
                "Task should be skipped but the past depends are not met" if expect_failure else ""
            ),
        )


_PAST_DEPENDS_MET_VALUES = [
    pytest.param(True, True, True, id="true"),
    pytest.param(False, True, False, id="false"),
    pytest.param(
        '{"__classname__": "builtins.tuple", "__version__": 1, "__data__": [1]}', False, False, id="envelope"
    ),
    pytest.param("1", False, False, id="truthy-int"),
]


@pytest.mark.parametrize(("stored", "serialize", "met"), _PAST_DEPENDS_MET_VALUES)
@pytest.mark.parametrize(
    ("task_kwargs", "skipped_reason"),
    [
        pytest.param(
            {"trigger_rule": TriggerRule.ALL_SUCCESS, "normal_tasks": ["FakeTaskID", "OtherFakeTaskID"]},
            "requires all upstream tasks to have succeeded, but found 1",
            id="trigger-rule",
        ),
        pytest.param(
            {"trigger_rule": TriggerRule.ALL_DONE, "setup_tasks": ["FakeTaskID", "OtherFakeTaskID"]},
            "",
            id="setup-constraint",
        ),
    ],
)
def test_wait_for_past_depends_before_skipping_reads_stored_value(
    session, get_task_instance, task_kwargs, skipped_reason, stored, serialize, met
):
    """Only a stored literal ``True`` lets the task be skipped, and the value is never reconstructed."""
    ti = get_task_instance(
        success=1, skipped=1, failed=0, removed=0, upstream_failed=0, done=2, **task_kwargs
    )
    XComModel.set(
        key=PAST_DEPENDS_MET,
        value=stored,
        serialize=serialize,
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        run_id=ti.run_id,
        map_index=ti.map_index,
        session=session,
    )
    session.flush()

    with mock.patch("airflow.sdk.serde.deserialize", side_effect=AssertionError("must not construct")) as m:
        _test_trigger_rule(
            ti=ti,
            session=session,
            flag_upstream_failed=True,
            wait_for_past_depends_before_skipping=True,
            expected_ti_state=SKIPPED if met else None,
            expected_reason=(
                skipped_reason if met else "Task should be skipped but the past depends are not met"
            ),
        )
    m.assert_not_called()


@pytest.mark.parametrize(("flag_upstream_failed", "expected_ti_state"), [(True, SKIPPED), (False, None)])
@pytest.mark.need_serialized_dag
def test_setup_mapped_task_group_finished_upstream_before_expand(
    dag_maker, session, flag_upstream_failed, expected_ti_state
):
    """
    t3 indirectly depends on t1, which was skipped before it was expanded. We need to guarantee this lack of
    expansion does not fail the dependency-checking logic.
    """
    with dag_maker(session=session) as dag:

        @task(trigger_rule=TriggerRule.ALL_DONE)
        def t(x):
            return x

        @task_group
        def tg(x):
            return t.override(task_id="t3")(x=x)

        vals = t.override(task_id="t1")([1, 2]).as_setup()
        t.override(task_id="t2").expand(x=vals).as_setup() >> tg.expand(x=[1, 2]).as_setup()

    dr: DagRun = dag_maker.create_dagrun()

    tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
    tis["t1"].set_state(SKIPPED, session=session)
    tis["t2"].set_state(SUCCESS, session=session)
    session.flush()

    tis["tg.t3"].refresh_from_task(dag.get_task("tg.t3"))
    _test_trigger_rule(
        ti=tis["tg.t3"],
        session=session,
        flag_upstream_failed=flag_upstream_failed,
        expected_reason="All setup tasks must complete successfully.",
        expected_ti_state=expected_ti_state,
    )


def _test_trigger_rule(
    ti: TaskInstance,
    session: Session,
    flag_upstream_failed: bool,
    wait_for_past_depends_before_skipping: bool = False,
    expected_reason: str = "",
    expected_ti_state: TaskInstanceState | None = None,
) -> None:
    assert ti.state is None
    dep_statuses = tuple(
        TriggerRuleDep()._evaluate_trigger_rule(
            ti=ti,
            dep_context=DepContext(
                flag_upstream_failed=flag_upstream_failed,
                wait_for_past_depends_before_skipping=wait_for_past_depends_before_skipping,
            ),
            session=session,
        )
    )
    if expected_reason:
        assert len(dep_statuses) == 1
        assert not dep_statuses[0].passed
        assert expected_reason in dep_statuses[0].reason
    else:
        assert not dep_statuses
    assert ti.state == expected_ti_state


@contextmanager
def _count_upstream_count_queries():
    """
    Count only the trigger-rule upstream-count query.

    That query is ``SELECT task_instance.task_id, count(task_instance.task_id) ...
    GROUP BY task_instance.task_id``; the filter below matches it and nothing else emitted while
    evaluating the trigger rule for a plain (non-mapped-task-group) downstream.
    """
    counter = {"n": 0}

    def _on_execute(conn, cursor, statement, parameters, context, executemany):
        sql = statement.lower()
        if "count(" in sql and "group by" in sql and "task_id" in sql and "task_instance" in sql:
            counter["n"] += 1

    event.listen(airflow.settings.engine, "after_cursor_execute", _on_execute)
    try:
        yield counter
    finally:
        event.remove(airflow.settings.engine, "after_cursor_execute", _on_execute)


def _expand_mapped_task(dr, dag, task_id, states, session):
    """
    Materialise ``len(states)`` instances of a mapped ``task_id`` with the given states.

    Handles both shapes: a single unexpanded ``map_index=-1`` placeholder (expand it), or a task
    already pre-expanded at dagrun creation (just set states on the existing instances).
    """
    tis = [ti for ti in dr.get_task_instances(session=session) if ti.task_id == task_id]
    assert tis, f"no task instances found for {task_id!r}"
    if len(tis) == 1 and tis[0].map_index == -1:
        base = tis[0]
        mapped_task = base.task
        dag_version = DagVersion.get_latest_version(dag.dag_id)
        if TYPE_CHECKING:
            assert dag_version
        base.map_index = 0
        base.state = states[0]
        session.merge(base)
        for map_index in range(1, len(states)):
            ti = TaskInstance(
                mapped_task, run_id=dr.run_id, map_index=map_index, dag_version_id=dag_version.id
            )
            ti.state = states[map_index]
            session.add(ti)
            ti.dag_run = dr
    else:
        tis.sort(key=lambda ti: ti.map_index)
        assert len(tis) == len(states), f"{task_id!r}: {len(tis)} instances but {len(states)} states given"
        for ti, state in zip(tis, states):
            ti.state = state
            session.merge(ti)
    session.flush()


class TestTriggerRuleUpstreamCountMemo:
    """The upstream-count query is memoized per scheduling pass (one DepContext) in the simple case."""

    def test_mapped_siblings_share_resolved_producers(self, dag_maker, session):
        with dag_maker(serialized=True):
            source = PythonOperator.partial(task_id="source", python_callable=list).expand(op_kwargs=[{}] * 4)
            consumer = PythonOperator.partial(task_id="consumer", python_callable=list).expand(
                op_kwargs=[{}] * 4
            )
            source >> consumer
        dr = dag_maker.create_dagrun()
        consumers = [ti for ti in dr.task_instances if ti.task_id == "consumer"]
        expected_ids = {ti.id for ti in dr.task_instances if ti.task_id == "source"}
        context = DepContext()
        assert {ti.id for ti in context.upstream_tis(consumers[0], "source", session=session)} == expected_ids
        statements = []

        def record_statement(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        event.listen(session.bind, "before_cursor_execute", record_statement)
        try:
            for consumer_ti in consumers[1:]:
                assert {
                    ti.id for ti in context.upstream_tis(consumer_ti, "source", session=session)
                } == expected_ids
        finally:
            event.remove(session.bind, "before_cursor_execute", record_statement)
        assert statements == []

    def _make_dag(
        self, dag_maker, session, *, n_downstreams, src_states, trigger_rule=TriggerRule.ALL_SUCCESS
    ):
        @task
        def src(i):
            return i

        @task(trigger_rule=trigger_rule)
        def plain():
            return 1

        with dag_maker(dag_id="trmemo_simple", session=session) as dag:
            nums = src.expand(i=list(range(len(src_states))))
            for k in range(n_downstreams):
                nums >> plain.override(task_id=f"p{k}")()

        dr = dag_maker.create_dagrun()
        _expand_mapped_task(dr, dag, "src", src_states, session)
        session.commit()
        return dr

    def test_memoized_across_downstreams_sharing_upstream(self, dag_maker, session):
        """N plain downstreams of the same mapped upstream issue the count query once per pass."""
        dr = self._make_dag(dag_maker, session, n_downstreams=4, src_states=[SUCCESS, SUCCESS, SUCCESS])
        dep_context = DepContext()
        with _count_upstream_count_queries() as counter:
            for k in range(4):
                ti = dr.get_task_instance(f"p{k}", session=session)
                statuses = list(
                    TriggerRuleDep()._evaluate_trigger_rule(ti=ti, dep_context=dep_context, session=session)
                )
                # All three upstreams succeeded -> ALL_SUCCESS is met -> no failing status.
                assert statuses == []
        assert counter["n"] == 1

    def test_dag_without_a_loop_does_not_resolve_regions(self, dag_maker, session):
        """Outside a loop each task has one live expansion, so no region lookup is needed per pass."""
        with dag_maker(dag_id="trmemo_no_regions", session=session) as dag:
            source = PythonOperator.partial(task_id="source", python_callable=list).expand(op_kwargs=[{}, {}])
            source >> EmptyOperator(task_id="consumer")
        dr = dag_maker.create_dagrun()
        _expand_mapped_task(dr, dag, "source", [SUCCESS, SUCCESS], session)
        consumer = dr.get_task_instance("consumer", session=session)
        statements = []

        def record_statement(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        event.listen(session.bind, "before_cursor_execute", record_statement)
        try:
            dep_statuses = list(
                TriggerRuleDep()._evaluate_trigger_rule(
                    ti=consumer, dep_context=DepContext(), session=session
                )
            )
        finally:
            event.remove(session.bind, "before_cursor_execute", record_statement)
        assert dep_statuses == []
        assert not [statement for statement in statements if "dynamic_region" in statement]

    def test_memoized_count_value_is_correct(self, dag_maker, session):
        """
        Guards that the cached value is the real count, not just "present".

        Three upstream instances exist but only two are finished-success; ALL_SUCCESS must NOT be met
        because ``upstream`` (3) > ``success`` (2). A wrongly-cached count of 2 would let it pass.
        """
        dr = self._make_dag(
            dag_maker,
            session,
            n_downstreams=2,
            src_states=[SUCCESS, SUCCESS, TaskInstanceState.RUNNING],
        )
        dep_context = DepContext()
        with _count_upstream_count_queries() as counter:
            for k in range(2):
                ti = dr.get_task_instance(f"p{k}", session=session)
                statuses = list(
                    TriggerRuleDep()._evaluate_trigger_rule(ti=ti, dep_context=dep_context, session=session)
                )
                assert len(statuses) == 1
                assert not statuses[0].passed
        assert counter["n"] == 1

    def test_distinct_upstream_sets_are_not_collapsed(self, dag_maker, session):
        """Downstreams with different upstream sets get different cache keys -> one query each."""

        @task
        def src_a(i):
            return i

        @task
        def src_b(i):
            return i

        @task
        def plain():
            return 1

        with dag_maker(dag_id="trmemo_keys", session=session) as dag:
            a = src_a.expand(i=[0, 1])
            b = src_b.expand(i=[0, 1, 2])
            a >> plain.override(task_id="pa")()
            b >> plain.override(task_id="pb")()

        dr = dag_maker.create_dagrun()
        _expand_mapped_task(dr, dag, "src_a", [SUCCESS, SUCCESS], session)
        _expand_mapped_task(dr, dag, "src_b", [SUCCESS, SUCCESS, SUCCESS], session)
        session.commit()

        dep_context = DepContext()
        with _count_upstream_count_queries() as counter:
            for task_id in ("pa", "pb"):
                ti = dr.get_task_instance(task_id, session=session)
                statuses = list(
                    TriggerRuleDep()._evaluate_trigger_rule(ti=ti, dep_context=dep_context, session=session)
                )
                assert statuses == []
        assert counter["n"] == 2

    def test_revise_growing_a_mapped_upstream_clears_memo_within_pass(self, dag_maker, session):
        """
        When a mapped upstream grows via ``_revise_map_indexes_if_mapped`` mid-pass, the upstream-count
        memo must be dropped so a downstream evaluated later in the same pass recomputes the count
        instead of reusing the pre-grow value.

        Driving ``_get_ready_tis`` with a fixed order ``[d1, mapped-instance, d2]``: d1 populates the
        memo over the pre-grow instances, the mapped instance is revised and grows, then d2 must
        recompute, so the upstream-count query runs twice. Without the cache clear in
        ``_get_ready_tis`` d2 reads the stale value and the query runs only once.
        """

        @task
        def src(arg):
            return arg

        @task
        def plain():
            return 1

        def _build(length):
            with dag_maker(dag_id="trmemo_revise", session=session, serialized=True):
                nums = src.expand(arg=list(range(length)))
                nums >> plain.override(task_id="d1")()
                nums >> plain.override(task_id="d2")()

        _build(4)
        dr = dag_maker.create_dagrun()
        # Re-serialize the DAG with the mapped task one element longer; revise adds map_index 4.
        _build(5)
        dr.dag = dag_maker.serialized_dag
        session.commit()

        ser = dag_maker.serialized_dag
        d1 = dr.get_task_instance("d1", session=session)
        d2 = dr.get_task_instance("d2", session=session)
        src0 = next(ti for ti in dr.task_instances if ti.task_id == "src" and ti.region_index == 0)
        d1.task = ser.get_task("d1")
        d2.task = ser.get_task("d2")
        src0.task = ser.get_task("src")

        with _count_upstream_count_queries() as counter:
            dr._get_ready_tis([d1, src0, d2], [], session)
        assert counter["n"] == 2

    def test_memo_survives_the_up_for_reschedule_dep_context_evolve(self, dag_maker, session):
        """
        ``are_dependencies_met`` rebuilds the DepContext with ``attrs.evolve`` for every
        ``UP_FOR_RESCHEDULE`` task instance, and ``UP_FOR_RESCHEDULE`` is in ``SCHEDULEABLE_STATES``, so
        those instances do reach ``TriggerRuleDep`` through the evolved context.

        ``attrs.evolve`` only carries over fields ``__init__`` accepts, so an ``init=False`` memo field
        would hand each of these a fresh empty dict: they would neither read the memo nor warm it for
        anything else. Reschedule-mode sensors fanned out behind a mapped upstream are the exact shape
        this memo exists to collapse, so they must not be the one case that opts out of it.
        """
        dr = self._make_dag(dag_maker, session, n_downstreams=4, src_states=[SUCCESS, SUCCESS, SUCCESS])
        downstreams = []
        for k in range(4):
            ti = dr.get_task_instance(f"p{k}", session=session)
            ti.task = dr.dag.get_task(f"p{k}")
            ti.state = TaskInstanceState.UP_FOR_RESCHEDULE
            downstreams.append(ti)
        session.commit()

        dep_context = DepContext()
        with _count_upstream_count_queries() as counter:
            for ti in downstreams:
                ti.are_dependencies_met(dep_context=dep_context, session=session)
        assert counter["n"] == 1

    def test_evolved_dep_context_shares_the_memo_object(self, dag_maker, session):
        """Pin the attrs mechanism the test above depends on, so a field-level regression is obvious."""
        dep_context = DepContext()
        dep_context.upstream_task_id_counts[("d", "r", frozenset({"u"}))] = [("u", 3)]

        evolved = attrs.evolve(dep_context, deps=dep_context.deps | {TriggerRuleDep()})

        assert evolved.upstream_task_id_counts is dep_context.upstream_task_id_counts
        evolved.upstream_task_id_counts[("d", "r", frozenset({"u2"}))] = [("u2", 1)]
        assert ("d", "r", frozenset({"u2"})) in dep_context.upstream_task_id_counts


@pytest.mark.parametrize("indirect", [False, True], ids=["direct-setup", "indirect-setup"])
@pytest.mark.parametrize(
    ("setup_state", "blocked"),
    [
        (None, True),
        (TaskInstanceState.RUNNING, True),
        (TaskInstanceState.UP_FOR_RETRY, True),
        (SUCCESS, False),
        (FAILED, False),
        (SKIPPED, False),
        (UPSTREAM_FAILED, False),
        (REMOVED, False),
    ],
)
def test_forced_ti_waits_only_for_setups_to_finish(dag_maker, session, indirect, setup_state, blocked):
    with dag_maker(session=session, serialized=True):
        setup = EmptyOperator(task_id="setup").as_setup()
        work = EmptyOperator(task_id="work")
        other = EmptyOperator(task_id="other")
        if indirect:
            setup >> other >> work
        else:
            setup >> work
            other >> work

    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["setup"].state = setup_state
    tis["other"].state = FAILED
    forced = tis["work"]
    forced.ignore_upstream_deps = True
    forced.task = dag_maker.serialized_dag.get_task("work")
    session.flush()

    statuses = list(
        TriggerRuleDep().get_dep_statuses(forced, DepContext(flag_upstream_failed=True), session=session)
    )

    assert [status.passed for status in statuses if not status.passed] == ([False] if blocked else [])
    assert forced.state is None


def test_forced_mapped_copy_ignores_other_copies_setup(dag_maker, session):
    with dag_maker(session=session, serialized=True):

        @task_group
        def tg(x):
            BaseOperator(task_id="setup").as_setup() >> BaseOperator(task_id="work")

        tg.expand(x=[1, 2])

    dr = dag_maker.create_dagrun()
    dr.task_instance_scheduling_decisions(session=session)
    tis = {(ti.task_id, ti.map_index): ti for ti in dr.get_task_instances(session=session)}
    tis[("tg.setup", 0)].state = TaskInstanceState.RUNNING
    tis[("tg.setup", 1)].state = SUCCESS
    forced = tis[("tg.work", 1)]
    forced.ignore_upstream_deps = True
    forced.task = dag_maker.serialized_dag.get_task("tg.work")
    session.flush()

    statuses = TriggerRuleDep().get_dep_statuses(forced, DepContext(), session=session)

    assert all(status.passed for status in statuses)


@pytest.mark.parametrize("indirect", [False, True], ids=["direct-work", "indirect-work"])
@pytest.mark.parametrize(
    ("work_state", "blocked"),
    [
        (None, True),
        (TaskInstanceState.RUNNING, True),
        (SUCCESS, False),
        (FAILED, False),
        (SKIPPED, False),
        (UPSTREAM_FAILED, False),
    ],
)
def test_forced_teardown_waits_only_for_work_to_finish(dag_maker, session, indirect, work_state, blocked):
    with dag_maker(session=session, serialized=True):
        setup = EmptyOperator(task_id="setup").as_setup()
        teardown = EmptyOperator(task_id="teardown").as_teardown(setups=setup)
        work = EmptyOperator(task_id="work")
        if indirect:
            setup >> work >> EmptyOperator(task_id="last") >> teardown
        else:
            setup >> work >> teardown

    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["setup"].state = SUCCESS
    tis["work"].state = work_state
    if indirect:
        tis["last"].state = SUCCESS
    forced = tis["teardown"]
    forced.ignore_upstream_deps = True
    forced.task = dag_maker.serialized_dag.get_task("teardown")
    session.flush()

    statuses = TriggerRuleDep().get_dep_statuses(
        forced, DepContext(flag_upstream_failed=True), session=session
    )

    assert [status.passed for status in statuses if not status.passed] == ([False] if blocked else [])
    assert forced.state is None


def _drive_loop_run(dr, loop, session):
    """Finish whatever is schedulable, pass by pass, yielding the schedulable task ids of each pass."""
    session.scalar(select(DagRun).where(DagRun.id == dr.id).with_for_update())
    resolver = TaskCoordinateResolver(DBDagBag(), session)
    while tis := dr.task_instance_scheduling_decisions(session=session).schedulable_tis:
        yield {ti.task_id for ti in tis}
        for ti in tis:
            ti.state = SUCCESS
        session.flush()
        for ti in tis:
            if ti.task_id == loop.gate_task_id:
                group, _ = resolver.loop_context(ti)
                dr.complete_loop_gate(
                    ti, group, SUCCESS, stop=ti.region_index >= 3, reason=None, session=session
                )
        session.flush()


def test_forced_teardown_waits_for_every_loop_iteration(dag_maker, session):
    @task_group
    def body():
        EmptyOperator(task_id="a") >> EmptyOperator(task_id="b")

    with dag_maker(serialized=True):
        setup = EmptyOperator(task_id="setup").as_setup()
        loop = create_loop(body, max_iterations=3)
        setup >> loop >> EmptyOperator(task_id="teardown").as_teardown(setups=setup)
    dr = dag_maker.create_dagrun()
    next(ti for ti in dr.task_instances if ti.task_id == "teardown").ignore_upstream_deps = True
    session.flush()

    passes = list(_drive_loop_run(dr, loop, session))

    assert sum(loop.gate_task_id in ids for ids in passes) == 3
    assert [i for i, ids in enumerate(passes) if "teardown" in ids] == [len(passes) - 1]


def test_forced_task_waits_for_setup_when_loop_copies_outnumber_setups(dag_maker, session):
    @task_group
    def body():
        EmptyOperator(task_id="s").as_setup() >> EmptyOperator(task_id="b")

    with dag_maker(serialized=True):
        outer_setup = EmptyOperator(task_id="outer_setup").as_setup()
        loop = create_loop(body, max_iterations=3)
        after = EmptyOperator(task_id="after")
        loop >> after
        outer_setup >> after
    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["after"].ignore_upstream_deps = True
    # Keep the outer setup unfinished while the loop runs.
    tis["outer_setup"].state = TaskInstanceState.RUNNING
    session.flush()

    passes = list(_drive_loop_run(dr, loop, session))

    assert sum("body.s" in ids for ids in passes) == 3
    assert not any("after" in ids for ids in passes)
    tis["outer_setup"].state = SUCCESS
    session.flush()
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert [ti.task_id for ti in decision.schedulable_tis] == ["after"]

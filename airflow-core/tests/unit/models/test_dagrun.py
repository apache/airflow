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
import re
import sqlite3
from collections import defaultdict
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext, suppress
from functools import partial, reduce
from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import ANY, call
from uuid import UUID

import pendulum
import pytest
import time_machine
import uuid6
from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from sqlalchemy import (
    event,
    func,
    inspect as sa_inspect,
    select,
    text,
    update,
)
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, joinedload
from sqlalchemy.orm.exc import StaleDataError
from sqlalchemy.pool import SingletonThreadPool, StaticPool

from airflow import settings
from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow._shared.observability.traces import (
    DAGRUN_PARENT_TRACE_CONTEXT_KEY,
    OverrideableRandomIdGenerator,
)
from airflow._shared.timezones import timezone
from airflow.api_fastapi.common.db.dag_runs import attach_dag_versions_to_runs
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskInstance as TIDataModel
from airflow.callbacks.callback_requests import DagCallbackRequest, DagRunContext
from airflow.dag_processing.dagbag import DagBag
from airflow.exceptions import DagRunDiscardedError
from airflow.models.dag import DagModel, infer_automated_data_interval
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import (
    DagRun,
    DagRunNote,
    FinishedTI,
    InvalidLoopDecision,
    clear_partition_runs,
    get_or_create_dagrun,
    lock_dag_runs,
    validate_loop_decision,
)
from airflow.models.deadline import DAGRUN_EXECUTION_STARTED_TIMING, Deadline
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.dynamic_region import LOOP_DECISION_REASON_KEY, SENTINEL_REGION_ID, DynamicRegion
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import (
    TaskInstance,
    TaskInstanceNote,
    _update_dagrun_to_latest_version,
    clear_loop_task_instances,
    clear_task_instances,
)
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.trigger import Trigger
from airflow.models.variable import Variable
from airflow.models.xcom import XComModelV2
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import (
    DAG,
    BaseOperator,
    CronPartitionTimetable,
    get_current_context,
    setup,
    task,
    task_group,
    teardown,
)
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference, VariableInterval
from airflow.serialization.definitions.dag import (
    _READ_ONLY_TRANSACTION_STATEMENTS,
    _create_alert_session,
    _is_in_failed_sql_transaction,
    _scope_settings_session_to,
)
from airflow.serialization.definitions.deadline import SerializedReferenceModels
from airflow.serialization.definitions.taskgroup import SerializedLoopTaskGroup
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.settings import get_policy_plugin_manager
from airflow.task.trigger_rule import TriggerRule
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep
from airflow.triggers.base import StartTriggerArgs
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import prohibit_commit
from airflow.utils.state import DagRunState, DagSchedulingState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils import db
from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_dags, clear_db_runs, clear_db_serialized_dags, clear_db_xcom
from tests_common.test_utils.mapping import expand_mapped_task, push_mapped_length
from tests_common.test_utils.mock_operators import MockOperator
from tests_common.test_utils.paths import AIRFLOW_CORE_SOURCES_PATH
from tests_common.test_utils.taskinstance import create_task_instance, run_task_instance
from unit.models import DEFAULT_DATE as _DEFAULT_DATE
from unit.plugins.priority_weight_strategy import DecreasingPriorityStrategy, TestPriorityWeightStrategyPlugin

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG

pytestmark = [pytest.mark.db_test, pytest.mark.need_serialized_dag]

TI = TaskInstance
DEFAULT_DATE = pendulum.instance(_DEFAULT_DATE)
# A joined eager load of TaskInstance.dag_run aliases the table, hence the optional suffix.
SELECTS_RUN_CONF = re.compile(r"\bdag_run(?:_\d+)?\.conf\b")


def get_callback_ti(ti):
    return TIDataModel.model_validate(ti, from_attributes=True).model_copy(
        update={"region_id": None, "region_index": None}
    )


@pytest.mark.parametrize("values", [[], [{}, {}]])
def test_loop_first_pass_uses_one_region_and_mapped_child(dag_maker, session, values):
    @task_group
    def body():
        plain = PythonOperator(task_id="plain", python_callable=list)
        mapped = PythonOperator.partial(task_id="mapped", python_callable=list).expand(op_kwargs=values)
        plain >> mapped

    with dag_maker(serialized=True):
        outside = EmptyOperator(task_id="outside")
        loop = create_loop(body, max_iterations=3)
        outside >> loop
    dr = dag_maker.create_dagrun()
    regions = session.scalars(
        select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id, DynamicRegion.run_id == dr.run_id)
    ).all()
    assert {region.node_id for region in regions} == {loop.group_id, "body.mapped"}
    parent = next(region for region in regions if region.node_id == loop.group_id)
    mapped_region = next(region for region in regions if region.node_id == "body.mapped")
    assert (mapped_region.parent_region_id, mapped_region.parent_region_index) == (parent.id, 1)
    original_ids = {ti.id for ti in dr.task_instances}
    for ti in dr.task_instances:
        if ti.task_id == "outside":
            assert (ti.region_id, ti.region_index) == (SENTINEL_REGION_ID, -1)
        elif ti.task_id == "body.mapped":
            assert ti.region_id == mapped_region.id
        else:
            assert (ti.region_id, ti.region_index) == (parent.id, 1)

    dr.verify_integrity(session=session, dag_version_id=dr.created_dag_version_id)

    assert {ti.id for ti in dr.get_task_instances(session=session)} == original_ids
    assert (
        session.scalar(
            select(func.count()).select_from(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)
        )
        == 2
    )


@pytest.mark.parametrize(
    ("trigger_rule", "left_state", "expected"),
    [
        (TriggerRule.ALWAYS, State.RUNNING, True),
        (TriggerRule.ONE_SUCCESS, State.SUCCESS, True),
        (TriggerRule.ALL_SUCCESS, State.SUCCESS, False),
        (TriggerRule.ALL_DONE, State.FAILED, False),
        (TriggerRule.ALL_SUCCESS, State.SKIPPED, False),
    ],
)
def test_loop_entry_uses_normal_trigger_rule_before_all_upstreams_finish(
    dag_maker, session, trigger_rule, left_state, expected
):
    @task_group
    def body():
        PythonOperator(task_id="entry", python_callable=list, trigger_rule=trigger_rule)

    with dag_maker(serialized=True):
        left = PythonOperator(task_id="left", python_callable=list)
        right = PythonOperator(task_id="right", python_callable=list)
        loop = create_loop(body, max_iterations=3)
        [left, right] >> loop
    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["left"].state = left_state
    tis["right"].state = State.RUNNING
    entry = tis["body.entry"]
    entry.task = dag_maker.serialized_dag.get_task(entry.task_id)
    assert entry.region_id != SENTINEL_REGION_ID
    session.flush()

    assert TriggerRuleDep().is_met(ti=entry, dep_context=DepContext(), session=session) is expected


def test_loop_new_member_joins_live_pass_after_reserialization(dag_maker, session):
    @task_group
    def body(add_member=False):
        terminal = PythonOperator(task_id="terminal", python_callable=list)
        if add_member:
            PythonOperator(task_id="new", python_callable=list) >> terminal

    with dag_maker(serialized=True, session=session):
        loop = create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    existing = dr.get_task_instances(session=session)
    original_ids = {ti.id for ti in existing}
    gate = next(ti for ti in existing if ti.task_id == loop.gate_task_id)
    gate.state = State.SUCCESS
    session.flush()

    with dag_maker(serialized=True, session=session):
        body.partial(add_member=True).loop(max_iterations=3)
    dr.dag = dag_maker.serialized_dag
    version_id = DagVersion.get_latest_version(dr.dag_id, session=session).id

    dr.verify_integrity(session=session, dag_version_id=version_id)

    current = dr.get_task_instances(session=session)
    assert {ti.id for ti in current if ti.task_id != "body.new"} == original_ids
    added = next(ti for ti in current if ti.task_id == "body.new")
    assert (added.region_id, added.region_index, added.dag_version_id) == (gate.region_id, 1, version_id)
    assert session.get(TI, gate.id).state == State.SUCCESS


def test_loop_integrity_skips_loop_with_regions_but_no_live_gate(dag_maker, session, caplog):
    @task_group
    def body():
        PythonOperator(task_id="terminal", python_callable=list)

    with dag_maker(serialized=True, session=session):
        EmptyOperator(task_id="outside")
        loop = create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    for ti in dr.get_task_instances(session=session):
        session.delete(ti)
    session.flush()

    with caplog.at_level("WARNING"):
        dr.verify_integrity(session=session, dag_version_id=dr.created_dag_version_id)

    assert [ti.task_id for ti in dr.get_task_instances(session=session)] == ["outside"]
    assert {
        "event": "skipping loop that has regions but no live gate",
        "dag_id": dr.dag_id,
        "run_id": dr.run_id,
        "loop": loop.group_id,
        "log_level": "warning",
    } in caplog
    assert (
        session.scalar(
            select(func.count()).select_from(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)
        )
        == 1
    )


def test_loop_integrity_reuses_region_created_by_a_concurrent_run(dag_maker, session):
    @task_group
    def body():
        PythonOperator(task_id="terminal", python_callable=list)

    with dag_maker(serialized=True, session=session):
        loop = create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    region_id = session.scalar(select(DynamicRegion.id).where(DynamicRegion.dag_id == dr.dag_id))
    for ti in dr.get_task_instances(session=session):
        session.delete(ti)
    session.flush()

    with mock.patch.object(session, "scalar", autospec=True, return_value=None):
        dr.verify_integrity(session=session, dag_version_id=dr.created_dag_version_id)

    gate = next(ti for ti in dr.get_task_instances(session=session) if ti.task_id == loop.gate_task_id)
    assert gate.region_id == region_id
    assert (
        session.scalar(
            select(func.count()).select_from(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)
        )
        == 1
    )


@pytest.mark.parametrize(
    "mode", ["fixed", "mapped", "empty", "until_true", "until_false", "handled_failure", "unhandled_failure"]
)
def test_loop_runs_through_scheduler_sdk_and_api(dag_maker, session, mode):
    @task
    def terminal(value, *, ti, loop):
        assert ti.region_id != SENTINEL_REGION_ID
        if mode == "mapped":
            assert ti.map_index == value - 1
        else:
            assert ti.map_index == -1
            assert ti.region_index == loop.index
        return value

    @task
    def fail():
        raise ValueError("body branch failed")

    @task_group
    def body():
        if mode in {"mapped", "empty"}:
            terminal.expand(value=[1, 2] if mode == "mapped" else [])
        elif mode == "handled_failure":
            fail() >> terminal.override(trigger_rule=TriggerRule.ALL_DONE)(1)
        elif mode == "unhandled_failure":
            fail() >> terminal(1)
        else:
            terminal(1)

    def converged(*, loop):
        return mode == "until_true" and loop.index == 2

    with dag_maker(serialized=False) as dag:
        loop = body.loop(max_iterations=2, until=converged if mode.startswith("until") else None)
        loop >> PythonOperator(task_id="outside", python_callable=list, trigger_rule=TriggerRule.ALL_DONE)

    dr = dag.test()

    gates = sorted(
        (ti.region_index, ti.state)
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == loop.gate_task_id
    )
    if mode == "empty":
        assert gates == [(1, State.SKIPPED)]
    elif mode == "until_false":
        assert gates == [(1, State.SUCCESS), (2, State.FAILED)]
    elif mode == "unhandled_failure":
        assert gates == [(1, State.UPSTREAM_FAILED)]
    else:
        assert gates == [(1, State.SUCCESS), (2, State.SUCCESS)]
    outside = dr.get_task_instance(task_id="outside", session=session)
    assert outside.state == State.SUCCESS


@pytest.mark.parametrize("has_until", [False, True])
@pytest.mark.parametrize(
    ("region_index", "stop", "accepted"),
    [
        # One pass below the cap there is still an iteration left, so continuing is the only
        # valid answer for a fixed-count loop. A zero-based cap check treats this as the limit.
        pytest.param(2, False, True, id="continue below the cap"),
        pytest.param(2, True, False, id="stop below the cap"),
        # At the cap the loop cannot produce another pass.
        pytest.param(3, False, False, id="continue at the cap"),
        pytest.param(3, True, True, id="stop at the cap"),
    ],
)
def test_validate_loop_decision_counts_the_cap_from_one(region_index, stop, accepted, has_until):
    group = mock.create_autospec(SerializedLoopTaskGroup, instance=True)
    group.max_iterations, group.has_until = 3, has_until
    # A conditional loop may stop early, so only the fixed-count loop rejects an early stop.
    expected = accepted or (has_until and stop)

    if expected:
        validate_loop_decision(stop, region_index, group)
    else:
        with pytest.raises(InvalidLoopDecision):
            validate_loop_decision(stop, region_index, group)


def test_validate_loop_decision_requires_a_decision():
    group = mock.create_autospec(SerializedLoopTaskGroup, instance=True)
    group.max_iterations, group.has_until = 3, True

    with pytest.raises(InvalidLoopDecision, match="requires a decision"):
        validate_loop_decision(None, 1, group)


@pytest.fixture
def clear_loop_example_runs():
    yield
    clear_db_runs()
    clear_db_xcom()
    clear_db_dags()
    clear_db_serialized_dags()


@pytest.mark.usefixtures("clear_loop_example_runs")
@pytest.mark.parametrize(
    ("dag_id", "expected_iterations"),
    [
        ("refine_estimate", 4),
        ("fixed_task_loop", 3),
        ("mapped_task_loop", 2),
        ("partial_override_loop", 3),
    ],
)
def test_documented_task_loop_examples_complete(session, dag_id, expected_iterations):
    bag = DagBag(
        dag_folder=str(AIRFLOW_CORE_SOURCES_PATH / "airflow" / "example_dags" / "example_task_loops.py"),
    )
    assert bag.import_errors == {}
    dag = bag.get_dag(dag_id)

    dr = dag.test()

    assert dr.state == DagRunState.SUCCESS
    gates = [ti for ti in dr.get_task_instances(session=session) if ti.operator == "LoopGateOperator"]
    assert sorted((ti.region_index, ti.state) for ti in gates) == [
        (index, State.SUCCESS) for index in range(1, expected_iterations + 1)
    ]


async def empty_callback_for_deadline():
    """Used in a number of tests to confirm that Deadlines and DeadlineAlerts function correctly."""
    pass


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    return DagBag()


@pytest.fixture
def deadline_test_dag(session):
    """Fixture that creates and syncs a basic DAG with two tasks."""

    def _make_dag(deadline=None, on_success_callback=None):
        dag_kwargs = {"dag_id": "test_dag", "schedule": datetime.timedelta(days=1)}
        if deadline:
            dag_kwargs["deadline"] = deadline
        if on_success_callback:
            dag_kwargs["on_success_callback"] = on_success_callback

        dag = DAG(**dag_kwargs)
        task_1 = EmptyOperator(task_id="task_1", dag=dag)
        task_2 = EmptyOperator(task_id="task_2", dag=dag)
        task_1.set_downstream(task_2)

        scheduler_dag = sync_dag_to_db(dag, session=session)
        return scheduler_dag

    return _make_dag


class TestDagRun:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self):
        yield
        self._clean_db()

    @staticmethod
    def _clean_db():
        db.clear_db_runs()
        db.clear_db_pools()
        db.clear_db_dags()
        db.clear_db_dag_bundles()
        db.clear_db_variables()
        db.clear_db_assets()
        db.clear_db_xcom()
        db.clear_db_dags()

    @staticmethod
    def create_dag_run(
        dag: SerializedDAG,
        *,
        task_states: Mapping[str, TaskInstanceState] | None = None,
        logical_date: datetime.datetime | None = None,
        is_backfill: bool = False,
        state: DagRunState = DagRunState.RUNNING,
        session: Session,
    ):
        now = timezone.utcnow()
        logical_date = pendulum.instance(logical_date or now)
        if is_backfill:
            run_type = DagRunType.BACKFILL_JOB
            data_interval = infer_automated_data_interval(dag.timetable, logical_date)
        else:
            run_type = DagRunType.MANUAL
            data_interval = dag.timetable.infer_manual_data_interval(run_after=logical_date)

        dag_run = dag.create_dagrun(
            run_id=dag.timetable.generate_run_id(
                run_type=run_type,
                run_after=logical_date,
                data_interval=data_interval,
            ),
            run_type=run_type,
            logical_date=logical_date,
            data_interval=data_interval,
            run_after=data_interval.end,
            start_date=now,
            state=state,
            triggered_by=DagRunTriggeredByType.TEST,
            session=session,
        )

        if task_states is not None:
            for task_id, task_state in task_states.items():
                ti = dag_run.get_task_instance(task_id, session=session)
                if TYPE_CHECKING:
                    assert ti
                ti.set_state(task_state, session=session)
            session.flush()

        return dag_run

    def test_clear_task_instances_for_backfill_running_dagrun(self, dag_maker, session):
        now = timezone.utcnow()
        state = DagRunState.RUNNING
        dag_id = "test_clear_task_instances_for_backfill_running_dagrun"
        with dag_maker(dag_id=dag_id) as dag:
            EmptyOperator(task_id="backfill_task_0")
        self.create_dag_run(dag, logical_date=now, is_backfill=True, state=state, session=session)

        qry = session.scalars(select(TI).where(TI.dag_id == dag.dag_id)).all()
        clear_task_instances(qry, session)
        session.flush()
        dr0 = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.logical_date == now))
        assert dr0.state == state
        # clear_number should be incremented even for running dag runs
        assert dr0.clear_number == 1
        # queued_at should also be updated
        assert dr0.queued_at is not None

    @pytest.mark.parametrize("state", [DagRunState.SUCCESS, DagRunState.FAILED])
    def test_clear_task_instances_for_backfill_finished_dagrun(self, dag_maker, state, session):
        now = timezone.utcnow()
        dag_id = "test_clear_task_instances_for_backfill_finished_dagrun"
        with dag_maker(dag_id=dag_id) as dag:
            EmptyOperator(task_id="backfill_task_0")
        self.create_dag_run(dag, logical_date=now, is_backfill=True, state=state, session=session)

        qry = session.scalars(select(TI).where(TI.dag_id == dag.dag_id)).all()
        clear_task_instances(qry, session)
        session.flush()
        dr0 = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.logical_date == now))
        assert dr0.state == DagRunState.QUEUED
        assert dr0.clear_number == 1

    def test_dagrun_find(self, session):
        now = timezone.utcnow()

        dag_id1 = "test_dagrun_find_externally_triggered"
        dag_run = DagRun(
            dag_id=dag_id1,
            run_id=dag_id1,
            run_type=DagRunType.MANUAL,
            logical_date=now,
            start_date=now,
            state=DagRunState.RUNNING,
        )
        session.add(dag_run)

        dag_id2 = "test_dagrun_find_not_externally_triggered"
        dag_run = DagRun(
            dag_id=dag_id2,
            run_id=dag_id2,
            run_type=DagRunType.SCHEDULED,
            logical_date=now,
            start_date=now,
            state=DagRunState.RUNNING,
        )
        session.add(dag_run)

        session.commit()

        assert len(DagRun.find(dag_id=dag_id1, run_type=DagRunType.MANUAL)) == 1
        assert len(DagRun.find(run_id=dag_id1)) == 1
        assert len(DagRun.find(run_id=[dag_id1, dag_id2])) == 2
        assert len(DagRun.find(logical_date=[now, now])) == 2
        assert len(DagRun.find(logical_date=now)) == 2
        assert len(DagRun.find(dag_id=dag_id1, run_type=DagRunType.SCHEDULED)) == 0
        assert len(DagRun.find(dag_id=dag_id2, run_type=DagRunType.MANUAL)) == 0
        assert len(DagRun.find(dag_id=dag_id2)) == 1

    def test_dagrun_find_duplicate(self, session):
        now = timezone.utcnow()

        dag_id = "test_dagrun_find_duplicate"
        dag_run = DagRun(
            dag_id=dag_id,
            run_id=dag_id,
            run_type=DagRunType.MANUAL,
            logical_date=now,
            start_date=now,
            state=DagRunState.RUNNING,
        )
        session.add(dag_run)

        session.commit()

        assert DagRun.find_duplicate(dag_id=dag_id, run_id=dag_id) is not None
        assert DagRun.find_duplicate(dag_id=dag_id, run_id=dag_id) is not None
        assert DagRun.find_duplicate(dag_id=dag_id, run_id=None) is None

    def test_dagrun_success_when_all_skipped(self, dag_maker, session):
        """
        Tests that a DAG run succeeds when all tasks are skipped
        """
        with dag_maker(
            dag_id="test_dagrun_success_when_all_skipped",
            schedule=datetime.timedelta(days=1),
            start_date=timezone.datetime(2017, 1, 1),
        ) as dag:
            dag_task1 = ShortCircuitOperator(task_id="test_short_circuit_false", python_callable=bool)
            dag_task2 = EmptyOperator(task_id="test_state_skipped1")
            dag_task3 = EmptyOperator(task_id="test_state_skipped2")
            dag_task1.set_downstream(dag_task2)
            dag_task2.set_downstream(dag_task3)

        initial_task_states = {
            "test_short_circuit_false": TaskInstanceState.SUCCESS,
            "test_state_skipped1": TaskInstanceState.SKIPPED,
            "test_state_skipped2": TaskInstanceState.SKIPPED,
        }

        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        dag_run.update_state()
        assert dag_run.state == DagRunState.SUCCESS

    @pytest.mark.parametrize(
        ("partition_key", "expected_suffix"),
        [
            pytest.param("2026-01-01T00:00:00", ", partition_key=2026-01-01T00:00:00,", id="with-key"),
            pytest.param(None, ", partition_key=None,", id="without-key"),
        ],
    )
    def test_dagrun_finished_log_ends_with_partition_key(
        self, dag_maker, session, caplog, partition_key, expected_suffix
    ):
        with dag_maker(
            dag_id="test_dagrun_finished_log",
            schedule=CronPartitionTimetable("0 0 * * *", timezone=pendulum.UTC),
            start_date=datetime.datetime(2026, 1, 1),
            session=session,
        ):
            EmptyOperator(task_id="task")
        dag_run = dag_maker.create_dagrun(
            logical_date=None,
            partition_date=datetime.datetime(2026, 1, 1, tzinfo=pendulum.UTC) if partition_key else None,
            partition_key=partition_key,
        )
        for ti in dag_run.get_task_instances(session=session):
            ti.set_state(TaskInstanceState.SUCCESS, session=session)

        with caplog.at_level("INFO"):
            dag_run.update_state(session=session)

        finished = [r.getMessage() for r in caplog.records if r.getMessage().startswith("DagRun Finished:")]
        assert len(finished) == 1
        assert ", data_interval_end=" in finished[0]
        assert finished[0].endswith(expected_suffix)

    def test_dagrun_not_stuck_in_running_when_all_tasks_instances_are_removed(self, dag_maker, session):
        """
        Tests that a DAG run succeeds when all tasks are removed
        """
        with dag_maker(
            dag_id="test_dagrun_success_when_all_skipped",
            schedule=datetime.timedelta(days=1),
            start_date=timezone.datetime(2017, 1, 1),
        ) as dag:
            dag_task1 = ShortCircuitOperator(task_id="test_short_circuit_false", python_callable=bool)
            dag_task2 = EmptyOperator(task_id="test_state_skipped1")
            dag_task3 = EmptyOperator(task_id="test_state_skipped2")
            dag_task1.set_downstream(dag_task2)
            dag_task2.set_downstream(dag_task3)

        initial_task_states = {
            "test_short_circuit_false": TaskInstanceState.REMOVED,
            "test_state_skipped1": TaskInstanceState.REMOVED,
            "test_state_skipped2": TaskInstanceState.REMOVED,
        }

        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        dag_run.update_state()
        assert dag_run.state == DagRunState.SUCCESS

    def test_dagrun_success_conditions(self, dag_maker, session):
        # A -> B
        # A -> C -> D
        # ordered: B, D, C, A or D, B, C, A or D, C, B, A
        with dag_maker(schedule=datetime.timedelta(days=1), session=session):
            op1 = EmptyOperator(task_id="A")
            op2 = EmptyOperator(task_id="B")
            op3 = EmptyOperator(task_id="C")
            op4 = EmptyOperator(task_id="D")
            op1.set_upstream([op2, op3])
            op3.set_upstream(op4)

        dr = dag_maker.create_dagrun()

        # op1 = root
        ti_op1 = dr.get_task_instance(task_id=op1.task_id)
        ti_op1.set_state(state=TaskInstanceState.SUCCESS, session=session)

        ti_op2 = dr.get_task_instance(task_id=op2.task_id)
        ti_op3 = dr.get_task_instance(task_id=op3.task_id)
        ti_op4 = dr.get_task_instance(task_id=op4.task_id)

        # root is successful, but unfinished tasks
        dr.update_state()
        assert dr.state == DagRunState.RUNNING

        # one has failed, but root is successful
        ti_op2.set_state(state=TaskInstanceState.FAILED, session=session)
        ti_op3.set_state(state=TaskInstanceState.SUCCESS, session=session)
        ti_op4.set_state(state=TaskInstanceState.SUCCESS, session=session)
        dr.update_state()
        assert dr.state == DagRunState.SUCCESS

    def test_dagrun_deadlock(self, dag_maker, session):
        with dag_maker(schedule=datetime.timedelta(days=1), session=session):
            op1 = EmptyOperator(task_id="A")
            op2 = EmptyOperator(task_id="B")
            op2.trigger_rule = TriggerRule.ONE_FAILED
            op2.set_upstream(op1)

        dr = dag_maker.create_dagrun()

        ti_op1: TI = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti_op2: TI = dr.get_task_instance(task_id=op2.task_id, session=session)
        ti_op1.set_state(state=TaskInstanceState.SUCCESS, session=session)
        ti_op2.set_state(state=None, session=session)

        dr.update_state(session=session)
        assert dr.state == DagRunState.RUNNING

        ti_op2.set_state(state=None, session=session)
        ti_op2.task.trigger_rule = "invalid"
        dr.update_state(session=session)
        assert dr.state == DagRunState.FAILED

    def test_dagrun_no_deadlock_with_restarting(self, dag_maker, session):
        with dag_maker(schedule=datetime.timedelta(days=1)):
            op1 = EmptyOperator(task_id="upstream_task")
            op2 = EmptyOperator(task_id="downstream_task")
            op2.set_upstream(op1)

        dr = dag_maker.create_dagrun()
        upstream_ti = dr.get_task_instance(task_id="upstream_task")
        upstream_ti.set_state(TaskInstanceState.RESTARTING, session=session)

        dr.update_state()
        assert dr.state == DagRunState.RUNNING

    def test_dagrun_no_deadlock_with_depends_on_past(self, dag_maker, session):
        with dag_maker(schedule=datetime.timedelta(days=1)):
            EmptyOperator(task_id="dop", depends_on_past=True)
            EmptyOperator(task_id="tc", max_active_tis_per_dag=1)

        dr = dag_maker.create_dagrun(
            run_id="test_dagrun_no_deadlock_1",
            run_type=DagRunType.SCHEDULED,
            start_date=DEFAULT_DATE,
        )
        next_date = DEFAULT_DATE + datetime.timedelta(days=1)
        dr2 = dag_maker.create_dagrun(
            run_id="test_dagrun_no_deadlock_2",
            start_date=DEFAULT_DATE + datetime.timedelta(days=1),
            logical_date=next_date,
        )
        ti1_op1 = dr.get_task_instance(task_id="dop")
        dr2.get_task_instance(task_id="dop")
        ti2_op1 = dr.get_task_instance(task_id="tc")
        dr.get_task_instance(task_id="tc")
        ti1_op1.set_state(state=TaskInstanceState.RUNNING, session=session)
        dr.update_state()
        dr2.update_state()
        assert dr.state == DagRunState.RUNNING
        assert dr2.state == DagRunState.RUNNING

        ti2_op1.set_state(state=TaskInstanceState.RUNNING, session=session)
        dr.update_state()
        dr2.update_state()
        assert dr.state == DagRunState.RUNNING
        assert dr2.state == DagRunState.RUNNING

    def test_dagrun_success_callback(self, dag_maker, session):
        def on_success_callable(context):
            assert context["dag_run"].dag_id == "test_dagrun_success_callback"

        with dag_maker(
            dag_id="test_dagrun_success_callback",
            schedule=datetime.timedelta(days=1),
            start_date=datetime.datetime(2017, 1, 1),
            on_success_callback=on_success_callable,
        ) as dag:
            dag_task1 = EmptyOperator(task_id="test_state_succeeded1")
            dag_task2 = EmptyOperator(task_id="test_state_succeeded2")
            dag_task1.set_downstream(dag_task2)

        initial_task_states = {
            "test_state_succeeded1": TaskInstanceState.SUCCESS,
            "test_state_succeeded2": TaskInstanceState.SUCCESS,
        }

        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        with mock.patch.object(dag_run, "execute_dag_callbacks") as execute_dag_callbacks:
            _, callback = dag_run.update_state()
        assert execute_dag_callbacks.mock_calls == [
            mock.call(dag=dag, success=True, relevant_ti=ANY, reason="success", session=ANY)
        ]
        # Make sure the correct TI is passed on success
        call_args = execute_dag_callbacks.call_args
        ti_passed = call_args.kwargs["relevant_ti"]
        # During scheduling, finished tis are accessed as a minimal FinishedTI view,
        # and only the ti handed to a dag callback is fetched as a full TaskInstance.
        # Check that the callback receives a TaskInstance and not a FinishedTI.
        assert isinstance(ti_passed, TaskInstance)
        assert ti_passed.task_id == "test_state_succeeded2"

        assert dag_run.state == DagRunState.SUCCESS
        # Callbacks are not added until handle_callback = False is passed to dag_run.update_state()
        assert callback is None

    def test_dagrun_failure_callback(self, dag_maker, session):
        def on_failure_callable(context):
            assert context["dag_run"].dag_id == "test_dagrun_failure_callback"

        with dag_maker(
            dag_id="test_dagrun_failure_callback",
            schedule=datetime.timedelta(days=1),
            start_date=datetime.datetime(2017, 1, 1),
            on_failure_callback=on_failure_callable,
        ) as dag:
            dag_task1 = EmptyOperator(task_id="test_state_succeeded1")
            dag_task2 = EmptyOperator(task_id="test_state_failed2")

        initial_task_states = {
            "test_state_succeeded1": TaskInstanceState.SUCCESS,
            "test_state_failed2": TaskInstanceState.FAILED,
        }
        dag_task1.set_downstream(dag_task2)

        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        with mock.patch.object(dag_run, "execute_dag_callbacks") as execute_dag_callbacks:
            _, callback = dag_run.update_state()
        assert execute_dag_callbacks.mock_calls == [
            mock.call(dag=dag, success=False, relevant_ti=ANY, reason="task_failure", session=ANY)
        ]
        # Make sure the correct TI is passed on failure
        call_args = execute_dag_callbacks.call_args
        ti_passed = call_args.kwargs["relevant_ti"]
        # During scheduling, finished tis are accessed as a minimal FinishedTI view,
        # and only the ti handed to a dag callback is fetched as a full TaskInstance.
        # Check that the callback receives a TaskInstance and not a FinishedTI.
        assert isinstance(ti_passed, TaskInstance)
        assert ti_passed.task_id == "test_state_failed2"

        assert dag_run.state == DagRunState.FAILED
        # Callbacks are not added until handle_callback = False is passed to dag_run.update_state()
        assert callback is None

    def test_dagrun_failure_callback_on_tasks_deadlocked(self, dag_maker, session):
        def on_failure_callable(context):
            assert context["dag_run"].dag_id == "test_dagrun_failure_callback_on_tasks_deadlocked"

        with dag_maker(
            dag_id="test_dagrun_failure_callback_on_tasks_deadlocked",
            schedule=datetime.timedelta(days=1),
            start_date=datetime.datetime(2017, 1, 1),
            on_failure_callback=on_failure_callable,
        ):
            up = EmptyOperator(task_id="upstream")
            middle = EmptyOperator(task_id="wrong")
            down = EmptyOperator(task_id="downstream")

            middle.trigger_rule = TriggerRule.ONE_FAILED
            middle.set_upstream(up)
            middle.set_downstream(down)

        dr = dag_maker.create_dagrun()

        ti_up: TI = dr.get_task_instance(task_id=up.task_id, session=session)
        ti_middle: TI = dr.get_task_instance(task_id=middle.task_id, session=session)
        ti_up.set_state(state=TaskInstanceState.SUCCESS, session=session)
        ti_middle.set_state(state=None, session=session)
        ti_middle.task.trigger_rule = "invalid"

        serialized_dag = dr.get_dag()

        with mock.patch.object(dr, "execute_dag_callbacks") as execute_dag_callbacks:
            _, callback = dr.update_state(execute_callbacks=True)
        assert execute_dag_callbacks.mock_calls == [
            mock.call(
                dag=serialized_dag,
                success=False,
                relevant_ti=ti_middle,
                reason="all_tasks_deadlocked",
                session=ANY,
            )
        ]
        # Make sure the correct TI is passed on deadlock
        call_args = execute_dag_callbacks.call_args
        ti_passed = call_args.kwargs["relevant_ti"]
        assert ti_passed.task_id == "wrong"

        assert dr.state == DagRunState.FAILED
        # Callbacks is None as execute_callbacks=True
        assert callback is None

    def test_on_success_callback_when_task_skipped(self, session, testing_dag_bundle):
        mock_on_success = mock.MagicMock()
        mock_on_success.__name__ = "mock_on_success"

        dag = DAG(
            dag_id="test_dagrun_update_state_with_handle_callback_success",
            start_date=datetime.datetime(2017, 1, 1),
            on_success_callback=mock_on_success,
            schedule=datetime.timedelta(days=1),
        )

        _ = EmptyOperator(task_id="test_state_succeeded1", dag=dag)

        # Create DagModel directly with bundle_name
        dag_model = DagModel(
            dag_id=dag.dag_id,
            bundle_name="testing",
        )
        session.merge(dag_model)
        session.flush()

        scheduler_dag = sync_dag_to_db(dag, session=session)
        scheduler_dag.on_success_callback = mock_on_success

        initial_task_states = {
            "test_state_succeeded1": TaskInstanceState.SKIPPED,
        }

        dag_run = self.create_dag_run(scheduler_dag, task_states=initial_task_states, session=session)
        _, _ = dag_run.update_state(execute_callbacks=True)
        task = dag_run.get_task_instances()[0]

        assert task.state == TaskInstanceState.SKIPPED
        assert dag_run.state == DagRunState.SUCCESS
        mock_on_success.assert_called_once()

    def test_dagrun_update_state_with_handle_callback_success(self, testing_dag_bundle, dag_maker, session):
        def on_success_callable(context):
            assert context["dag_run"].dag_id == "test_dagrun_update_state_with_handle_callback_success"

        relative_fileloc = "test_dagrun_update_state_with_handle_callback_success.py"
        with dag_maker(
            dag_id="test_dagrun_update_state_with_handle_callback_success",
            schedule=datetime.timedelta(days=1),
            start_date=datetime.datetime(2017, 1, 1),
            on_success_callback=on_success_callable,
        ) as dag:
            dag_task1 = EmptyOperator(task_id="test_state_succeeded1")
            dag_task2 = EmptyOperator(task_id="test_state_succeeded2")
            dag_task1.set_downstream(dag_task2)
        dm = DagModel.get_dagmodel(dag.dag_id, session=session)
        dm.relative_fileloc = relative_fileloc
        session.merge(dm)
        session.commit()

        initial_task_states = {
            "test_state_succeeded1": TaskInstanceState.SUCCESS,
            "test_state_succeeded2": TaskInstanceState.SUCCESS,
        }
        dag.relative_fileloc = relative_fileloc
        dag_maker.dag.relative_fileloc = relative_fileloc
        SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag_maker.dag), bundle_name="dag_maker")
        session.commit()

        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        dag_run.dag_model = dm

        _, callback = dag_run.update_state(execute_callbacks=False)
        assert dag_run.state == DagRunState.SUCCESS
        # Callbacks are not added until handle_callback = False is passed to dag_run.update_state()
        assert callback == DagCallbackRequest(
            filepath=dag_run.dag.relative_fileloc,
            dag_id="test_dagrun_update_state_with_handle_callback_success",
            run_id=dag_run.run_id,
            is_failure_callback=False,
            bundle_name="dag_maker",
            bundle_version=None,
            context_from_server=DagRunContext(
                dag_run=dag_run,
                last_ti=get_callback_ti(dag_run.get_task_instance(task_id="test_state_succeeded2")),
            ),
            msg="success",
        )

    def test_dagrun_update_state_with_handle_callback_failure(self, testing_dag_bundle, dag_maker, session):
        def on_failure_callable(context):
            assert context["dag_run"].dag_id == "test_dagrun_update_state_with_handle_callback_failure"

        relative_fileloc = "test_dagrun_update_state_with_handle_callback_failure.py"
        with dag_maker(
            dag_id="test_dagrun_update_state_with_handle_callback_failure",
            schedule=datetime.timedelta(days=1),
            start_date=datetime.datetime(2017, 1, 1),
            on_failure_callback=on_failure_callable,
        ) as dag:
            dag_task1 = EmptyOperator(task_id="test_state_succeeded1")
            dag_task2 = EmptyOperator(task_id="test_state_failed2")
            dag_task1.set_downstream(dag_task2)
        dm = DagModel.get_dagmodel(dag.dag_id, session=session)
        dm.relative_fileloc = relative_fileloc
        session.merge(dm)
        session.commit()

        initial_task_states = {
            "test_state_succeeded1": TaskInstanceState.SUCCESS,
            "test_state_failed2": TaskInstanceState.FAILED,
        }
        dag.relative_fileloc = relative_fileloc
        dag_maker.dag.relative_fileloc = relative_fileloc
        SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag_maker.dag), bundle_name="dag_maker")
        session.commit()

        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        dag_run.dag_model = dm

        _, callback = dag_run.update_state(execute_callbacks=False)
        assert dag_run.state == DagRunState.FAILED
        # Callbacks are not added until handle_callback = False is passed to dag_run.update_state()

        assert callback == DagCallbackRequest(
            filepath=dag.relative_fileloc,
            dag_id="test_dagrun_update_state_with_handle_callback_failure",
            run_id=dag_run.run_id,
            is_failure_callback=True,
            msg="task_failure",
            bundle_name="dag_maker",
            bundle_version=None,
            context_from_server=DagRunContext(
                dag_run=dag_run,
                last_ti=get_callback_ti(dag_run.get_task_instance(task_id="test_state_failed2")),
            ),
        )

    def test_dagrun_set_state_end_date(self, dag_maker, session):
        with dag_maker(schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE):
            pass

        dr = dag_maker.create_dagrun()

        # Initial end_date should be NULL
        # DagRunState.SUCCESS and DagRunState.FAILED are all ending state and should set end_date
        # DagRunState.RUNNING set end_date back to NULL
        session.add(dr)
        session.commit()
        assert dr.end_date is None

        dr.set_state(DagRunState.SUCCESS)
        session.merge(dr)
        session.commit()

        dr_database = session.scalar(select(DagRun).where(DagRun.run_id == dr.run_id))
        assert dr_database.end_date is not None
        assert dr.end_date == dr_database.end_date

        dr.set_state(DagRunState.RUNNING)
        session.merge(dr)
        session.commit()

        dr_database = session.scalar(select(DagRun).where(DagRun.run_id == dr.run_id))

        assert dr_database.end_date is None

        dr.set_state(DagRunState.FAILED)
        session.merge(dr)
        session.commit()
        dr_database = session.scalar(select(DagRun).where(DagRun.run_id == dr.run_id))

        assert dr_database.end_date is not None
        assert dr.end_date == dr_database.end_date

    def test_dagrun_update_state_end_date(self, dag_maker, session):
        # A -> B
        with dag_maker(schedule=datetime.timedelta(days=1)):
            op1 = EmptyOperator(task_id="A")
            op2 = EmptyOperator(task_id="B")
            op1.set_upstream(op2)

        dr = dag_maker.create_dagrun()

        # Initial end_date should be NULL
        # DagRunState.SUCCESS and DagRunState.FAILED are all ending state and should set end_date
        # DagRunState.RUNNING set end_date back to NULL
        session.merge(dr)
        session.commit()
        assert dr.end_date is None

        ti_op1 = dr.get_task_instance(task_id=op1.task_id)
        ti_op1.set_state(state=TaskInstanceState.SUCCESS, session=session)
        ti_op2 = dr.get_task_instance(task_id=op2.task_id)
        ti_op2.set_state(state=TaskInstanceState.SUCCESS, session=session)

        dr.update_state()

        dr_database = session.scalar(select(DagRun).where(DagRun.run_id == dr.run_id))
        assert dr_database.end_date is not None
        assert dr.end_date == dr_database.end_date

        ti_op1.set_state(state=TaskInstanceState.RUNNING, session=session)
        ti_op2.set_state(state=TaskInstanceState.RUNNING, session=session)
        dr.update_state()

        dr_database = session.scalar(select(DagRun).where(DagRun.run_id == dr.run_id))

        assert dr._state == DagRunState.RUNNING
        assert dr.end_date is None
        assert dr_database.end_date is None

        ti_op1.set_state(state=TaskInstanceState.FAILED, session=session)
        ti_op2.set_state(state=TaskInstanceState.FAILED, session=session)
        dr.update_state()

        dr_database = session.scalar(select(DagRun).where(DagRun.run_id == dr.run_id))

        assert dr_database.end_date is not None
        assert dr.end_date == dr_database.end_date

    def test_get_task_instance_on_empty_dagrun(self, dag_maker, session):
        """
        Make sure that a proper value is returned when a dagrun has no task instances
        """
        with dag_maker(
            dag_id="test_get_task_instance_on_empty_dagrun",
            schedule=datetime.timedelta(days=1),
            start_date=timezone.datetime(2017, 1, 1),
        ) as dag:
            ShortCircuitOperator(task_id="test_short_circuit_false", python_callable=lambda: False)

        now = timezone.utcnow()

        # Don't use create_dagrun since it will create the task instances too which we
        # don't want
        dag_run = DagRun(
            dag_id=dag.dag_id,
            run_id="test_get_task_instance_on_empty_dagrun",
            run_type=DagRunType.MANUAL,
            logical_date=now,
            start_date=now,
            state=DagRunState.RUNNING,
        )
        session.add(dag_run)
        session.commit()

        ti = dag_run.get_task_instance("test_short_circuit_false")
        assert ti is None

    def test_fetch_task_instances_does_not_select_the_run_conf(self, dag_maker, session):
        """
        The run's conf must not come back on every task-instance row.

        ``TaskInstance.dag_run`` is a joined eager load, so a query that selected ``dag_run.conf``
        would return and decode one copy of the conf per task instance.
        """
        conf = {"payload": "x" * 1024}
        with dag_maker(session=session):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
        dag_run = dag_maker.create_dagrun(conf=conf)
        dag_id, run_id = dag_run.dag_id, dag_run.run_id
        session.expunge_all()

        with capture_orm_selects("task_instance") as statements:
            tis = DagRun.fetch_task_instances(dag_id=dag_id, run_id=run_id, session=session)

        assert [ti.task_id for ti in tis] == ["t1", "t2"]
        assert statements
        assert not any(SELECTS_RUN_CONF.search(sql) for sql in statements), statements
        # The run is still joined, and its conf loads when read.
        assert tis[0].dag_run.run_id == run_id
        assert tis[0].dag_run.conf == conf

    def test_scheduling_decisions_do_not_select_the_run_conf(self, dag_maker, session):
        """
        A scheduling pass must not load the run's conf once per task instance.

        ``downstream`` waits for ``upstream``, so the pass also checks the dependencies of a waiting task.
        """
        with dag_maker(session=session):
            EmptyOperator(task_id="upstream") >> EmptyOperator(task_id="downstream")
        dag_run = dag_maker.create_dagrun(conf={"payload": "x" * 1024})

        with capture_orm_selects("task_instance") as statements:
            decision = dag_run.task_instance_scheduling_decisions(session=session)

        assert [ti.task_id for ti in decision.schedulable_tis] == ["upstream"]
        assert statements
        selecting_conf = [sql for sql in statements if SELECTS_RUN_CONF.search(sql)]
        assert not selecting_conf, (
            f"{len(selecting_conf)} of {len(statements)} task-instance queries select the run conf"
        )

    @pytest.mark.parametrize(
        ("upstream_state", "downstream_state", "changed_tis"),
        [
            pytest.param(None, None, False, id="upstream-not-done"),
            pytest.param(
                TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED, True, id="upstream-failed"
            ),
        ],
    )
    def test_scheduling_decisions_do_not_reread_waiting_tis(
        self, dag_maker, session, upstream_state, downstream_state, changed_tis
    ):
        """The task instances whose dependencies are not met are not selected again after the checks."""
        with dag_maker(session=session):
            EmptyOperator(task_id="upstream") >> [EmptyOperator(task_id=f"downstream_{i}") for i in range(3)]
        dag_run = dag_maker.create_dagrun()
        dag_run.get_task_instance("upstream", session=session).state = upstream_state
        session.flush()

        with capture_orm_selects("task_instance") as statements:
            decision = dag_run.task_instance_scheduling_decisions(session=session)

        assert decision.changed_tis is changed_tis
        downstream = [
            ti for ti in decision.unfinished_tis + decision.finished_tis if ti.task_id != "upstream"
        ]
        assert {ti.state for ti in downstream} == {downstream_state}
        rereads = [sql for sql in statements if "task_instance.id IN" in sql]
        assert not rereads, rereads

    def test_get_latest_runs(self, dag_maker, session):
        with dag_maker(
            dag_id="test_latest_runs_1", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE
        ) as dag:
            ...
        self.create_dag_run(dag, logical_date=timezone.datetime(2015, 1, 1), session=session)
        self.create_dag_run(dag, logical_date=timezone.datetime(2015, 1, 2), session=session)
        dagruns = DagRun.get_latest_runs(session=session)
        session.close()
        for dagrun in dagruns:
            if dagrun.dag_id == "test_latest_runs_1":
                assert dagrun.logical_date == timezone.datetime(2015, 1, 2)

    def test_removed_task_instances_can_be_restored(self, dag_maker, session):
        def create_dag():
            return dag_maker(
                dag_id="test_task_restoration",
                schedule=datetime.timedelta(days=1),
                start_date=DEFAULT_DATE,
            )

        with create_dag() as dag:
            EmptyOperator(task_id="flaky_task", owner="test")

        dagrun = self.create_dag_run(dag, session=session)
        flaky_ti = dagrun.get_task_instances()[0]
        assert flaky_ti.task_id == "flaky_task"
        assert flaky_ti.state is None

        with create_dag() as dag:
            pass

        dagrun.dag = dag
        dag_version_id = DagVersion.get_latest_version(dag.dag_id, session=session).id
        dagrun.verify_integrity(dag_version_id=dag_version_id)
        flaky_ti.refresh_from_db()
        assert flaky_ti.state is None

        with create_dag() as dag:
            EmptyOperator(task_id="flaky_task", owner="test")

        dagrun.verify_integrity(dag_version_id=dag_version_id)
        flaky_ti.refresh_from_db()
        assert flaky_ti.state is None

    def test_already_added_task_instances_can_be_ignored(self, dag_maker, session):
        with dag_maker("triggered_dag", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE) as dag:
            ...
        dag.add_task(EmptyOperator(task_id="first_task", owner="test"))

        dagrun = self.create_dag_run(dag, session=session)
        first_ti = dagrun.get_task_instances()[0]
        assert first_ti.task_id == "first_task"
        assert first_ti.state is None

        # Lets assume that the above TI was added into DB by webserver, but if scheduler
        # is running the same method at the same time it would find 0 TIs for this dag
        # and proceeds further to create TIs. Hence mocking DagRun.get_task_instances
        # method to return an empty list of TIs.
        with mock.patch.object(DagRun, "get_task_instances") as mock_gtis:
            mock_gtis.return_value = []
            dagrun.verify_integrity(
                dag_version_id=DagVersion.get_latest_version(dag.dag_id, session=session).id
            )
            first_ti.refresh_from_db()
            assert first_ti.state is None

    @pytest.mark.parametrize("state", State.task_states)
    @mock.patch.object(settings, "task_instance_mutation_hook", autospec=True)
    def test_task_instance_mutation_hook(self, mock_hook, dag_maker, session, state):
        def mutate_task_instance(task_instance, dag_run=None):
            if task_instance.queue == "queue1":
                task_instance.queue = "queue2"
            else:
                task_instance.queue = "queue1"

        mock_hook.side_effect = mutate_task_instance

        with dag_maker(
            "test_task_instance_mutation_hook",
            schedule=datetime.timedelta(days=1),
            start_date=DEFAULT_DATE,
        ) as dag:
            EmptyOperator(task_id="task_to_mutate", owner="test", queue="queue1")

        dagrun = self.create_dag_run(dag, session=session)
        task = dagrun.get_task_instances()[0]
        task.state = state
        session.merge(task)
        session.commit()
        assert task.queue == "queue2"

        dagrun.verify_integrity(dag_version_id=DagVersion.get_latest_version(dag.dag_id, session=session).id)
        task = dagrun.get_task_instances()[0]
        assert task.queue == "queue1"

    def test_task_instance_mutation_hook_has_run_id(self, dag_maker, session):
        """Test that task_instance_mutation_hook receives a TI with run_id set (not None).

        Regression test for https://github.com/apache/airflow/issues/61945
        """
        observed_run_ids = []

        def mutate_task_instance(task_instance, dag_run=None):
            observed_run_ids.append(task_instance.run_id)
            if task_instance.run_id and task_instance.run_id.startswith("manual__"):
                task_instance.pool = "manual_pool"

        with mock.patch.object(
            get_policy_plugin_manager().hook, "task_instance_mutation_hook", autospec=True
        ) as mock_hook:
            mock_hook.side_effect = mutate_task_instance
            with dag_maker(
                dag_id="test_mutation_hook_run_id", schedule=datetime.timedelta(days=1), session=session
            ) as dag:
                EmptyOperator(task_id="mutated_task", owner="test")

            self.create_dag_run(dag, session=session)
        # The hook should have been called during TI creation with run_id set
        assert any(rid is not None for rid in observed_run_ids), (
            f"task_instance_mutation_hook was called with run_id=None. Observed run_ids: {observed_run_ids}"
        )

    def test_task_instance_mutation_hook_receives_dag_run(self, dag_maker, session, monkeypatch):
        """task_instance_mutation_hook can route on dag_run.conf for mapped task instances.

        Exercises the supported dag_run argument end-to-end: a conf-routing hook sets queue based on
        DagRun.conf, and the routed value persists on every expanded mapped task instance. This is the
        first-class replacement for reaching the DagRun through unsupported internals.
        """
        observed_confs = []

        def mutate_task_instance(task_instance, dag_run=None):
            observed_confs.append(None if dag_run is None else dag_run.conf)
            if dag_run is not None and (dag_run.conf or {}).get("route") == "high":
                task_instance.queue = "high_queue"

        with mock.patch.object(
            get_policy_plugin_manager().hook, "task_instance_mutation_hook", autospec=True
        ) as mock_hook:
            mock_hook.side_effect = mutate_task_instance
            # Force the non-noop task-creation path so the scheduler invokes the hook with dag_run while
            # materializing the mapped instances (mocking the hook does not flip the is_noop flag that
            # import_local_settings would set for a real registered policy).
            monkeypatch.setattr(settings.task_instance_mutation_hook, "is_noop", False)
            with dag_maker(dag_id="test_mutation_hook_dag_run", session=session):
                MockOperator.partial(task_id="mapped").expand(arg2=[1, 2, 3])

            dr = dag_maker.create_dagrun(conf={"route": "high"})

        # The hook saw the run conf (at least once with the routing value), and every expanded mapped
        # task instance was routed to the conf-selected queue.
        assert {"route": "high"} in observed_confs
        queues = session.scalars(
            select(TI.queue)
            .where(TI.task_id == "mapped", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
            .order_by(TI.map_index)
        ).all()
        assert queues == ["high_queue", "high_queue", "high_queue"]

    @pytest.mark.parametrize(
        ("prev_ti_state", "is_ti_schedulable"),
        [
            (TaskInstanceState.SUCCESS, True),
            (TaskInstanceState.SKIPPED, True),
            (TaskInstanceState.RUNNING, False),
            (TaskInstanceState.FAILED, False),
            (None, False),
        ],
    )
    def test_depends_on_past(self, dag_maker, session, prev_ti_state, is_ti_schedulable):
        # DAG tests depends_on_past dependencies
        with dag_maker(
            dag_id="test_depends_on_past", schedule=datetime.timedelta(days=1), session=session
        ) as dag:
            BaseOperator(
                task_id="test_dop_task",
                depends_on_past=True,
            )

        task = dag.tasks[0]

        dag_run_1: DagRun = dag_maker.create_dagrun(
            logical_date=timezone.datetime(2016, 1, 1, 0, 0, 0),
            run_type=DagRunType.SCHEDULED,
        )
        dag_run_2: DagRun = dag_maker.create_dagrun(
            logical_date=timezone.datetime(2016, 1, 2, 0, 0, 0),
            run_type=DagRunType.SCHEDULED,
        )

        prev_ti = dag_run_1.get_task_instance(task.task_id, session=session)
        prev_ti.set_state(prev_ti_state, session=session)
        session.flush()

        decision = dag_run_2.task_instance_scheduling_decisions(session=session)
        schedulable_tis = [ti.task_id for ti in decision.schedulable_tis]
        assert ("test_dop_task" in schedulable_tis) == is_ti_schedulable

    @pytest.mark.parametrize(
        ("prev_ti_state", "is_ti_schedulable"),
        [
            (TaskInstanceState.SUCCESS, True),
            (TaskInstanceState.SKIPPED, True),
            (TaskInstanceState.RUNNING, False),
            (TaskInstanceState.FAILED, False),
            (None, False),
        ],
    )
    def test_wait_for_downstream(self, dag_maker, session, prev_ti_state, is_ti_schedulable):
        dag_id = "test_wait_for_downstream"

        with dag_maker(dag_id=dag_id, session=session, serialized=True) as dag:
            dag_wfd_upstream = EmptyOperator(
                task_id="upstream_task",
                wait_for_downstream=True,
            )
            dag_wfd_downstream = EmptyOperator(task_id="downstream_task")
            dag_wfd_upstream >> dag_wfd_downstream
        upstream, downstream = dag.tasks

        # For ti.set_state() to work, the DagRun has to exist,
        # Otherwise ti.previous_ti returns an unpersisted TI
        dag_run_1: DagRun = dag_maker.create_dagrun(
            logical_date=timezone.datetime(2016, 1, 1, 0, 0, 0),
            run_type=DagRunType.SCHEDULED,
        )
        dag_run_2: DagRun = dag_maker.create_dagrun(
            logical_date=timezone.datetime(2016, 1, 2, 0, 0, 0),
            run_type=DagRunType.SCHEDULED,
        )

        ti = dag_run_2.get_task_instance(task_id=upstream.task_id, session=session)

        # Operate on serialized operator since it is Scheduler code
        ti.task = dag.task_dict[ti.task_id]
        prev_ti_downstream = dag_run_1.get_task_instance(task_id=downstream.task_id, session=session)
        prev_ti_upstream = ti.get_previous_ti(session=session)
        assert ti
        assert prev_ti_upstream
        assert prev_ti_downstream
        prev_ti_upstream.state = TaskInstanceState.SUCCESS

        prev_ti_downstream.state = prev_ti_state
        session.flush()

        decision = dag_run_2.task_instance_scheduling_decisions(session=session)
        schedulable_tis = [ti.task_id for ti in decision.schedulable_tis]
        assert (upstream.task_id in schedulable_tis) == is_ti_schedulable

    @pytest.mark.parametrize("state", [DagRunState.QUEUED, DagRunState.RUNNING])
    def test_next_dagruns_to_examine_only_unpaused(self, session, state, testing_dag_bundle):
        """
        Check that "next_dagruns_to_examine" ignores runs from paused/inactive DAGs
        and gets running/queued dagruns
        """
        dag = DAG(dag_id="test_dags", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE)
        EmptyOperator(task_id="dummy", dag=dag, owner="airflow")

        orm_dag = DagModel(
            dag_id=dag.dag_id,
            bundle_name="testing",
            has_task_concurrency_limits=False,
            next_dagrun=DEFAULT_DATE,
            next_dagrun_create_after=DEFAULT_DATE + datetime.timedelta(days=1),
            is_stale=False,
        )
        session.add(orm_dag)
        session.flush()
        scheduler_dag = sync_dag_to_db(dag, session=session)
        dr = scheduler_dag.create_dagrun(
            run_id=scheduler_dag.timetable.generate_run_id(
                run_type=DagRunType.SCHEDULED,
                run_after=DEFAULT_DATE,
                data_interval=infer_automated_data_interval(scheduler_dag.timetable, DEFAULT_DATE),
            ),
            run_type=DagRunType.SCHEDULED,
            state=state,
            logical_date=DEFAULT_DATE,
            data_interval=infer_automated_data_interval(scheduler_dag.timetable, DEFAULT_DATE),
            run_after=DEFAULT_DATE,
            start_date=DEFAULT_DATE if state == DagRunState.RUNNING else None,
            session=session,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        if state == DagRunState.RUNNING:
            fetch = partial(
                DagRun.get_running_dag_runs_to_examine, session=session, eagerly_load_dag_tags=False
            )
        else:
            fetch = partial(DagRun.get_queued_dag_runs_to_set_running, session)
        runs = fetch().all()

        assert runs == [dr]

        orm_dag.is_paused = True
        session.merge(orm_dag)
        session.commit()

        runs = fetch().all()
        assert runs == []

        orm_dag.set_scheduling_state(DagSchedulingState.DRAINING)
        session.commit()

        runs = fetch().all()
        assert runs == [dr]

    @mock.patch("airflow._shared.observability.metrics.stats.timing")
    def test_no_scheduling_delay_for_nonscheduled_runs(self, stats_mock, session, testing_dag_bundle):
        """
        Tests that dag scheduling delay stat is not called if the dagrun is not a scheduled run.
        This case is manual run. Simple test for coherence check.
        """
        dag = DAG(dag_id="test_dagrun_stats", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE)
        dag_task = EmptyOperator(task_id="dummy", dag=dag)

        # Create DagModel directly with bundle_name
        dag_model = DagModel(
            dag_id=dag.dag_id,
            bundle_name="testing",
        )
        session.merge(dag_model)
        session.flush()

        scheduler_dag = sync_dag_to_db(dag, session=session)
        initial_task_states = {dag_task.task_id: TaskInstanceState.SUCCESS}
        dag_run = self.create_dag_run(scheduler_dag, task_states=initial_task_states, session=session)
        dag_run.update_state(session=session)
        assert (
            call("dagrun.first_task_scheduling_delay", mock.ANY, tags=mock.ANY) not in stats_mock.mock_calls
        )

    @pytest.mark.parametrize(
        ("schedule", "export_legacy_names", "expected"),
        [
            ("*/5 * * * *", True, True),
            ("*/5 * * * *", False, True),
            (None, True, False),
            ("@once", True, False),
        ],
    )
    def test_emit_scheduling_delay(
        self, session, schedule, export_legacy_names, expected, testing_dag_bundle
    ):
        """
        Tests that dag scheduling delay stat is set properly once running scheduled dag.
        dag_run.update_state() invokes the _emit_true_scheduling_delay_stats_for_finished_state method.
        The legacy ``dagrun.<dag_id>.first_task_scheduling_delay`` name must only come from the metrics
        registry, so the backend receives it exactly once and only when legacy names are exported.
        """
        dag = DAG(dag_id="test_emit_dag_stats", start_date=DEFAULT_DATE, schedule=schedule)
        dag_task = EmptyOperator(task_id="dummy", dag=dag, owner="airflow")
        expected_stat_tags = {"dag_id": f"{dag.dag_id}", "run_type": DagRunType.SCHEDULED}
        scheduler_dag = sync_dag_to_db(dag, session=session)
        try:
            info = scheduler_dag.next_dagrun_info(last_automated_run_info=None)
            orm_dag_kwargs = {
                "dag_id": dag.dag_id,
                "bundle_name": "testing",
                "has_task_concurrency_limits": False,
                "is_stale": False,
            }
            if info is not None:
                orm_dag_kwargs.update(
                    {
                        "next_dagrun": info.logical_date,
                        "next_dagrun_data_interval": info.data_interval,
                        "next_dagrun_create_after": info.run_after,
                    },
                )
            orm_dag = DagModel(**orm_dag_kwargs)
            session.merge(orm_dag)
            session.flush()
            dag_run = scheduler_dag.create_dagrun(
                run_id=scheduler_dag.timetable.generate_run_id(
                    run_type=DagRunType.SCHEDULED,
                    run_after=dag.start_date,
                    data_interval=infer_automated_data_interval(scheduler_dag.timetable, dag.start_date),
                ),
                run_type=DagRunType.SCHEDULED,
                state=DagRunState.SUCCESS,
                logical_date=dag.start_date,
                data_interval=infer_automated_data_interval(scheduler_dag.timetable, dag.start_date),
                run_after=dag.start_date,
                start_date=dag.start_date,
                triggered_by=DagRunTriggeredByType.TEST,
                session=session,
            )
            ti = dag_run.get_task_instance(dag_task.task_id, session=session)
            ti.set_state(TaskInstanceState.SUCCESS, session=session)
            session.flush()

            backend = mock.MagicMock(spec=StatsLogger)
            with (
                mock.patch("airflow._shared.observability.metrics.stats._get_backend", return_value=backend),
                mock.patch(
                    "airflow._shared.observability.metrics.stats._export_legacy_names", export_legacy_names
                ),
            ):
                dag_run.update_state(session=session)

            scheduling_delay_calls = [
                c for c in backend.timing.call_args_list if "first_task_scheduling_delay" in c.args[0]
            ]
            if expected:
                true_delay = ti.start_date - dag_run.run_after
                legacy_call = call(
                    f"dagrun.{dag.dag_id}.first_task_scheduling_delay",
                    true_delay,
                    tags={"run_type": DagRunType.SCHEDULED},
                )
                modern_call = call("dagrun.first_task_scheduling_delay", true_delay, tags=expected_stat_tags)
                expected_calls = [legacy_call, modern_call] if export_legacy_names else [modern_call]
                assert scheduling_delay_calls == expected_calls
            else:
                assert scheduling_delay_calls == []
        finally:
            # Don't write anything to the DB
            session.rollback()
            session.close()

    @pytest.mark.parametrize(
        ("queued_at_offset", "expected"),
        [
            (datetime.timedelta(seconds=30), True),
            (None, False),
        ],
    )
    def test_emit_first_task_start_delay(self, session, queued_at_offset, expected, testing_dag_bundle):
        """
        Tests that `dagrun.first_task_start_delay` measures `queued_at -> first_start_date`
        and is only emitted when `queued_at` is set and the delta is positive.
        """
        dag = DAG(
            dag_id="test_emit_first_task_start_delay",
            start_date=DEFAULT_DATE,
            schedule="*/5 * * * *",
        )
        dag_task = EmptyOperator(task_id="dummy", dag=dag, owner="airflow")
        expected_stat_tags = {"dag_id": dag.dag_id, "run_type": DagRunType.SCHEDULED}
        scheduler_dag = sync_dag_to_db(dag, session=session)
        try:
            info = scheduler_dag.next_dagrun_info(last_automated_run_info=None)
            orm_dag_kwargs = {
                "dag_id": dag.dag_id,
                "bundle_name": "testing",
                "has_task_concurrency_limits": False,
                "is_stale": False,
            }
            if info is not None:
                orm_dag_kwargs.update(
                    {
                        "next_dagrun": info.logical_date,
                        "next_dagrun_data_interval": info.data_interval,
                        "next_dagrun_create_after": info.run_after,
                    },
                )
            orm_dag = DagModel(**orm_dag_kwargs)
            session.merge(orm_dag)
            session.flush()

            ti_start_date = dag.start_date + datetime.timedelta(minutes=1)
            queued_at = ti_start_date - queued_at_offset if queued_at_offset else None

            dag_run = scheduler_dag.create_dagrun(
                run_id=scheduler_dag.timetable.generate_run_id(
                    run_type=DagRunType.SCHEDULED,
                    run_after=dag.start_date,
                    data_interval=infer_automated_data_interval(scheduler_dag.timetable, dag.start_date),
                ),
                run_type=DagRunType.SCHEDULED,
                state=DagRunState.SUCCESS,
                logical_date=dag.start_date,
                data_interval=infer_automated_data_interval(scheduler_dag.timetable, dag.start_date),
                run_after=dag.start_date,
                start_date=dag.start_date,
                triggered_by=DagRunTriggeredByType.TEST,
                session=session,
            )
            dag_run.queued_at = queued_at
            ti = dag_run.get_task_instance(dag_task.task_id, session=session)
            ti.set_state(TaskInstanceState.SUCCESS, session=session)
            ti.start_date = ti_start_date
            session.flush()

            with mock.patch("airflow._shared.observability.metrics.stats.timing") as stats_mock:
                dag_run.update_state(session=session)

            start_delay_call = call("dagrun.first_task_start_delay", mock.ANY, tags=expected_stat_tags)
            if expected:
                expected_delta = ti_start_date - queued_at
                assert (
                    call("dagrun.first_task_start_delay", expected_delta, tags=expected_stat_tags)
                    in stats_mock.mock_calls
                )
            else:
                assert start_delay_call not in stats_mock.mock_calls
        finally:
            session.rollback()
            session.close()

    def test_states_sets(self, dag_maker, session):
        """
        Tests that adding State.failed_states and State.success_states work as expected.
        """
        with dag_maker(
            dag_id="test_dagrun_states", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE
        ) as dag:
            dag_task_success = EmptyOperator(task_id="dummy")
            dag_task_failed = EmptyOperator(task_id="dummy2")

        initial_task_states = {
            dag_task_success.task_id: TaskInstanceState.SUCCESS,
            dag_task_failed.task_id: TaskInstanceState.FAILED,
        }
        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        ti_success = dag_run.get_task_instance(dag_task_success.task_id)
        ti_failed = dag_run.get_task_instance(dag_task_failed.task_id)
        assert ti_success.state in State.success_states
        assert ti_failed.state in State.failed_states

    def test_update_state_one_unfinished(self, dag_maker, session):
        """
        Previously this lived in test_scheduler_job.py

        It only really tested the behavior of DagRun.update_state.

        As far as I can tell, it checks that if you null out the state on a TI of a finished dag,
        and then you call ``update_state``, then the DR will be set to running.
        """
        with dag_maker(session=session) as dag:
            PythonOperator(task_id="t1", python_callable=lambda: print)
            PythonOperator(task_id="t2", python_callable=lambda: print)
        dr = dag_maker.create_dagrun(state=DagRunState.FAILED)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.FAILED
        session.commit()
        session.expunge_all()
        dr = session.get(DagRun, dr.id)
        assert dr.state == DagRunState.FAILED
        ti = dr.get_task_instance("t1", session=session)
        ti.state = State.NONE
        session.commit()
        dr = session.get(DagRun, dr.id)
        assert dr.state == DagRunState.FAILED
        dr.dag = dag
        dr.update_state(session=session)
        session.commit()
        dr = session.get(DagRun, dr.id)
        assert dr.state == State.RUNNING

    def test_dag_run_dag_versions_method(self, dag_maker, session):
        with dag_maker(
            "test_dag_run_dag_versions", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE
        ):
            EmptyOperator(task_id="empty")
        dag_run = dag_maker.create_dagrun()

        dm = session.scalar(select(DagModel).options(joinedload(DagModel.dag_versions)))
        assert dag_run.dag_versions[0].id == dm.dag_versions[0].id

    def test_archived_task_instance_version_relationship_and_indexed_lookup(self, dag_maker, session):
        with dag_maker("archived_version_lookup", session=session):
            EmptyOperator(task_id="task")
        dag_run = dag_maker.create_dagrun()
        ti = session.merge(dag_run.get_task_instance("task"))
        version_id = ti.dag_version_id
        ti.state = TaskInstanceState.SUCCESS
        ti.archive(reason="retry", session=session)
        session.expire(ti, ["dag_version"])
        assert ti.dag_version.id == version_id

        statements = []

        def capture_sql(connection, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        event.listen(session.bind, "before_cursor_execute", capture_sql)
        try:
            assert dag_run.check_version_id_exists_in_dr(version_id, session=session) == version_id
            assert dag_run.check_version_id_exists_in_dr(UUID(int=0), session=session) is None
        finally:
            event.remove(session.bind, "before_cursor_execute", capture_sql)
        assert len(statements) == 2
        assert all(
            "dag_version_id" in statement and "coalesce" not in statement.lower() for statement in statements
        )
        assert all("LIMIT" in statement.upper() for statement in statements)

    def test_dag_run_version_number(self, dag_maker, session):
        with dag_maker(
            "test_dag_run_version_number", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE
        ):
            EmptyOperator(task_id="empty") >> EmptyOperator(task_id="empty2")
        dag_run = dag_maker.create_dagrun()
        tis = dag_run.task_instances
        tis[0].set_state(TaskInstanceState.SUCCESS)
        dag_v = DagVersion.write_dag(dag_id=dag_run.dag_id, bundle_name="testing", version_number=2)
        tis[1].dag_version = dag_v
        session.merge(tis[1])
        session.flush()
        dag_run = session.scalar(select(DagRun).where(DagRun.run_id == dag_run.run_id))
        # Check that dag_run.version_number returns the version number of
        # the latest task instance dag_version
        assert dag_run.version_number == dag_v.version_number

    def test_dag_run_dag_versions_with_null_created_dag_version(self, dag_maker, session):
        """bundle_version alone must not hide TI versions when created_dag_version is None."""
        with dag_maker(
            "test_dag_run_null_created_dag_version",
            schedule=datetime.timedelta(days=1),
            start_date=DEFAULT_DATE,
        ):
            EmptyOperator(task_id="empty")
        dag_run = dag_maker.create_dagrun()

        ti_version_ids = {ti.dag_version_id for ti in dag_run.task_instances if ti.dag_version_id is not None}
        assert ti_version_ids

        dag_run.bundle_version = "some_bundle_version"
        dag_run.created_dag_version_id = None
        dag_run.created_dag_version = None
        session.merge(dag_run)
        session.flush()

        # Derive from TI versions; never return [None] from a null created_dag_version shortcut.
        versions = dag_run.dag_versions
        assert isinstance(versions, list)
        assert {dv.id for dv in versions} == ti_version_ids
        assert None not in versions

    @pytest.mark.parametrize("clear_task_ids", [["0"], ["0", "1"]], ids=["partial", "full"])
    def test_bundled_dag_run_dag_versions_after_run_on_latest_version(
        self, clear_task_ids, dag_maker, session
    ):
        """Bundled dag_versions keep every version still on an attempt after run_on_latest_version.

        A partial clear leaves the uncleared TI on the old version. A full clear moves every
        current TI to latest and leaves the old version on archived attempts.
        """
        dag_id = (
            "test_dag_run_dag_versions_partial_latest"
            if clear_task_ids == ["0"]
            else "test_dag_run_dag_versions_full_latest"
        )
        with dag_maker(
            dag_id,
            schedule=datetime.timedelta(days=1),
            start_date=DEFAULT_DATE,
            bundle_version="v1",
        ):
            EmptyOperator(task_id="0")
            EmptyOperator(task_id="1")
        dag_run = dag_maker.create_dagrun(state=State.RUNNING, run_type=DagRunType.SCHEDULED)

        old_dag_version = DagVersion.get_latest_version(dag_run.dag_id)
        for ti in dag_run.task_instances:
            ti.state = TaskInstanceState.SUCCESS
            session.merge(ti)
        dag_run.state = DagRunState.SUCCESS
        session.merge(dag_run)
        session.flush()

        with dag_maker(
            dag_id,
            schedule=datetime.timedelta(days=1),
            start_date=DEFAULT_DATE,
            bundle_version="v2",
        ):
            EmptyOperator(task_id="0")
            EmptyOperator(task_id="1")
        new_dag_version = DagVersion.get_latest_version(dag_run.dag_id)
        assert old_dag_version.id != new_dag_version.id

        tis_by_id = {ti.task_id: ti for ti in dag_run.task_instances}
        clear_task_instances(
            [tis_by_id[task_id] for task_id in clear_task_ids],
            session,
            run_on_latest_version=True,
        )
        session.commit()

        dag_run = session.get(DagRun, dag_run.id)
        assert dag_run is not None
        assert dag_run.created_dag_version_id == new_dag_version.id
        assert dag_run.bundle_version == new_dag_version.bundle_version

        if clear_task_ids == ["0"]:
            tis = {ti.task_id: ti for ti in dag_run.task_instances}
            assert tis["0"].dag_version_id == new_dag_version.id
            assert tis["1"].dag_version_id == old_dag_version.id
        else:
            assert {ti.dag_version_id for ti in dag_run.task_instances} == {new_dag_version.id}
            archived_version_ids = set(
                session.scalars(
                    select(TaskInstance.dag_version_id)
                    .where(
                        TaskInstance.dag_id == dag_run.dag_id,
                        TaskInstance.run_id == dag_run.run_id,
                        TaskInstance.dag_version_id.is_not(None),
                    )
                    .execution_options(include_all_attempts=True)
                )
            )
            assert old_dag_version.id in archived_version_ids

        session.expire(dag_run, ["task_instances", "historical_task_instances"])
        dag_run._prefetched_dag_version_ids = None
        unloaded = sa_inspect(dag_run).unloaded
        assert "task_instances" in unloaded
        assert "historical_task_instances" in unloaded
        version_ids = {dv.id for dv in dag_run.dag_versions}
        assert version_ids == {old_dag_version.id, new_dag_version.id}
        assert "task_instances" in sa_inspect(dag_run).unloaded
        assert "historical_task_instances" in sa_inspect(dag_run).unloaded

        attach_dag_versions_to_runs([dag_run], session=session)
        assert dag_run._prefetched_dag_version_ids is not None
        assert set(dag_run._prefetched_dag_version_ids) == {old_dag_version.id, new_dag_version.id}
        assert {dv.id for dv in dag_run.dag_versions} == {old_dag_version.id, new_dag_version.id}

    def test_dag_run_dag_versions_transient_run_uses_relationships(self):
        """A bundled DagRun not attached to a session reads versions from in-memory relationships.

        bundle_version is set so this fails if the property falls back to created_dag_version.
        """
        dag_id = "test_transient_dag_versions"
        with DAG(dag_id=dag_id, schedule=None, start_date=DEFAULT_DATE):
            task = EmptyOperator(task_id="empty")
        v1 = DagVersion(id=uuid6.uuid7(), dag_id=dag_id, version_number=1, bundle_name="testing")
        dag_run = DagRun(dag_id=dag_id, run_id="manual", run_type=DagRunType.MANUAL, bundle_version="v1")
        ti = TaskInstance(task=task, run_id=dag_run.run_id, dag_version_id=v1.id)
        ti.dag_version = v1
        dag_run.task_instances.append(ti)
        assert {dv.id for dv in dag_run.dag_versions} == {v1.id}

    @pytest.mark.parametrize(
        "interval",
        [
            datetime.timedelta(hours=1),
            VariableInterval("my_key"),
        ],
    )
    @mock.patch.object(Variable, "get")
    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_success_deadline(self, _, mock_get, interval, session, deadline_test_dag):
        def on_success_callable(context):
            assert context["dag_run"].dag_id == "test_dag"

        future_date = datetime.datetime.now() + datetime.timedelta(days=365)

        # First value used during resolution
        mock_get.return_value = "5"

        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.FIXED_DATETIME(future_date),
                interval=interval,
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
            on_success_callback=on_success_callable,
        )

        dag_run = self.create_dag_run(
            dag=scheduler_dag,
            task_states={"task_1": TaskInstanceState.SUCCESS, "task_2": TaskInstanceState.SUCCESS},
            session=session,
        )
        dag_run.dag = scheduler_dag

        with mock.patch.object(dag_run, "execute_dag_callbacks") as execute_dag_callbacks:
            _, callback = dag_run.update_state()
        assert execute_dag_callbacks.mock_calls == [
            mock.call(dag=scheduler_dag, success=True, relevant_ti=ANY, reason="success", session=ANY)
        ]
        # Make sure the correct TI is passed on success
        call_args = execute_dag_callbacks.call_args
        ti_passed = call_args.kwargs["relevant_ti"]
        assert ti_passed.task_id == "task_2"

        assert dag_run.state == DagRunState.SUCCESS
        # Callbacks are not added until handle_callback = False is passed to dag_run.update_state()
        assert callback is None

    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_success_prunes_dagrun_deadlines(self, mock_prune, session, deadline_test_dag):
        scheduler_dag = deadline_test_dag()
        scheduler_dag.deadline = ["deadline-uuid-1", "deadline-uuid-2"]

        dag_run = self.create_dag_run(
            dag=scheduler_dag,
            task_states={"task_1": TaskInstanceState.SUCCESS, "task_2": TaskInstanceState.SUCCESS},
            session=session,
        )
        dag_run.dag = scheduler_dag

        dag_run.update_state(session=session)

        mock_prune.assert_called_once_with(session=session, conditions={DagRun.id: dag_run.id})
        assert dag_run.state == DagRunState.SUCCESS

    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_success_handles_empty_deadline_list(self, mock_prune, dag_maker, session):
        with dag_maker(
            dag_id="test_dagrun_empty_deadlines",
            schedule=datetime.timedelta(days=1),
        ) as dag:
            EmptyOperator(task_id="task_1")

        initial_task_states = {"task_1": TaskInstanceState.SUCCESS}
        dag_run = self.create_dag_run(dag=dag, task_states=initial_task_states, session=session)
        dag_run = session.merge(dag_run)
        dag.deadline = []
        dag_run.dag = dag

        dag_run.update_state(session=session)

        mock_prune.assert_not_called()
        assert dag_run.state == DagRunState.SUCCESS

    @mock.patch.object(Variable, "get")
    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_deadline_variable_interval_stable(self, _, mock_get, session, deadline_test_dag):
        future_date = datetime.datetime.now() + datetime.timedelta(days=365)

        # First value used during resolution.
        mock_get.return_value = "60"

        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.FIXED_DATETIME(future_date),
                interval=VariableInterval("my_key"),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )

        dag_run = self.create_dag_run(
            dag=scheduler_dag,
            task_states={"task_1": TaskInstanceState.SUCCESS, "task_2": TaskInstanceState.SUCCESS},
            session=session,
        )
        dag_run.dag = scheduler_dag

        # First update resolves interval to "60".
        dag_run.update_state(session=session)

        deadline = session.execute(select(Deadline)).scalars().one_or_none()
        first_deadline_time = deadline.deadline_time

        # Change Variable value after resolution.
        mock_get.return_value = "120"

        # Run again (This should not change existing deadline).
        dag_run.update_state(session=session)

        deadline = session.execute(select(Deadline)).scalars().one_or_none()
        assert deadline.deadline_time == first_deadline_time

    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_deadline_variable_interval_uses_separate_session(self, _, session, deadline_test_dag):
        """Variable.get must get the alert's own session, not the scheduler's."""
        future_date = datetime.datetime.now() + datetime.timedelta(days=365)

        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.FIXED_DATETIME(future_date),
                interval=VariableInterval("my_key"),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )

        with mock.patch.object(Variable, "get", return_value="60") as mock_get:
            self.create_dag_run(dag=scheduler_dag, session=session)

        mock_get.assert_called_once_with("my_key", session=mock.ANY)
        assert mock_get.call_args.kwargs["session"] is not session

    def test_dagrun_deadline_logs_when_reference_column_is_null(self, session, deadline_test_dag, caplog):
        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                interval=datetime.timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )

        with caplog.at_level("WARNING"):
            scheduler_dag.create_dagrun(
                run_id="manual__null_logical_date",
                run_type=DagRunType.MANUAL,
                logical_date=None,
                data_interval=None,
                run_after=timezone.utcnow(),
                start_date=timezone.utcnow(),
                state=DagRunState.QUEUED,
                triggered_by=DagRunTriggeredByType.TEST,
                session=session,
            )

        assert session.execute(select(Deadline)).scalars().one_or_none() is None
        assert {
            "event": "skipping deadline alert because the deadline reference evaluated to None",
            "dag_id": "test_dag",
            "run_id": "manual__null_logical_date",
            "reference_type": "DagRunLogicalDateDeadline",
            "required_dagrun_column": "logical_date",
            "log_level": "warning",
        } in caplog
        assert not any("Could not find DagRun" in record.message for record in caplog.records)

    def test_dagrun_deadline_does_not_warn_for_average_runtime_without_history(
        self, session, deadline_test_dag, caplog
    ):
        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
                interval=datetime.timedelta(minutes=5),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )

        with caplog.at_level("WARNING", logger="airflow.serialization.definitions.dag"):
            self.create_dag_run(
                dag=scheduler_dag,
                logical_date=DEFAULT_DATE,
                session=session,
            )

        assert session.execute(select(Deadline)).scalars().one_or_none() is None
        assert {
            "event": "skipping deadline alert because the deadline reference evaluated to None",
            "reference_type": "AverageRuntimeDeadline",
            "log_level": "warning",
        } not in caplog

    @pytest.mark.parametrize(
        ("interval", "failure"),
        [
            pytest.param(
                VariableInterval("missing_key"),
                mock.patch.object(Variable, "get", side_effect=KeyError),
                id="unresolvable_interval",
            ),
            pytest.param(
                datetime.timedelta(hours=1),
                mock.patch(
                    "airflow.serialization.definitions.dag.decode_deadline_alert",
                    autospec=True,
                    side_effect=ValueError("corrupt deadline alert blob"),
                ),
                id="undecodable_alert",
            ),
            pytest.param(
                datetime.timedelta(hours=1),
                mock.patch.object(
                    SerializedReferenceModels.FixedDatetimeDeadline,
                    "evaluate_with",
                    autospec=True,
                    side_effect=RuntimeError("evaluate_with failed"),
                ),
                id="unevaluable_reference",
            ),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats.incr")
    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_deadline_failure_does_not_abort_dagrun(
        self, _, mock_stats_incr, interval, failure, session, deadline_test_dag
    ):
        future_date = datetime.datetime(2037, 1, 1, tzinfo=datetime.UTC)

        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.FIXED_DATETIME(future_date),
                interval=interval,
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )

        with (
            conf_vars({("core", "multi_team"): "true"}),
            mock.patch("airflow.models.dag.DagModel.get_team_name", return_value="team_alpha"),
            failure,
        ):
            dag_run = self.create_dag_run(
                dag=scheduler_dag,
                task_states={"task_1": TaskInstanceState.SUCCESS},
                session=session,
            )

        assert dag_run is not None
        assert session.execute(select(Deadline)).scalars().one_or_none() is None
        mock_stats_incr.assert_any_call(
            "deadline_alerts.deadline_creation_failed",
            tags={"dag_id": scheduler_dag.dag_id, "team_name": "team_alpha"},
        )

    @mock.patch("airflow._shared.observability.metrics.stats.incr")
    @mock.patch.object(Deadline, "prune_deadlines")
    @mock.patch.object(Variable, "get")
    def test_dagrun_deadline_failure_that_detaches_orm_objects_still_skips(
        self, mock_variable_get, _, mock_stats_incr, session, deadline_test_dag
    ):
        """
        Count the failure without touching detached ORM state, and raise for the discarded Dag run.

        A reference that gets hold of the scheduler's session can roll back and close it underneath the
        handler, detaching every ORM instance.
        """
        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.FIXED_DATETIME(
                    datetime.datetime(2037, 1, 1, tzinfo=datetime.UTC)
                ),
                interval=VariableInterval("missing_key"),
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )
        # The alert rows must be persistent from an earlier transaction (as in the live
        # scheduler, where the dag processor committed them) so the rollback below expires
        # them and the close detaches them instead of returning them to transient.
        session.commit()

        def teardown_session_and_raise(*args, **kwargs):
            session.rollback()
            session.close()
            raise KeyError("missing_key")

        mock_variable_get.side_effect = teardown_session_and_raise

        with pytest.raises(DagRunDiscardedError):
            self.create_dag_run(dag=scheduler_dag, session=session)

        mock_stats_incr.assert_any_call(
            "deadline_alerts.deadline_creation_failed",
            tags={"dag_id": scheduler_dag.dag_id},
        )

    @staticmethod
    def _roll_back_callers_session_and_raise(callers_session, key, session):
        callers_session.rollback()
        raise KeyError(key)

    @staticmethod
    def _roll_back_given_session_and_raise(key, session):
        session.rollback()
        raise KeyError(key)

    @staticmethod
    def _write_through_given_session(key, session):
        session.execute(text("UPDATE variable SET val = val WHERE id = -1"))
        return "60"

    @pytest.mark.parametrize(
        "misbehave",
        [
            pytest.param(_roll_back_given_session_and_raise, id="rollback"),
            pytest.param(_write_through_given_session, id="write"),
        ],
    )
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_misusing_its_own_session_keeps_dagrun_and_later_alerts(
        self, mock_variable_get, _, misbehave, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_variable_interval_and_logical_date_alerts(deadline_test_dag)
        session.commit()

        mock_variable_get.side_effect = misbehave

        dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        assert dag_run in session
        session.flush()
        deadlines = session.scalars(select(Deadline)).all()
        assert [deadline.dagrun_id for deadline in deadlines] == [dag_run.id]

    @pytest.mark.parametrize("pool_class", [SingletonThreadPool, StaticPool])
    @mock.patch.object(settings, "engine", autospec=True)
    def test_deadline_alert_session_is_callers_session_when_the_pool_has_one_connection(
        self, mock_engine, pool_class, session
    ):
        mock_engine.pool = mock.create_autospec(pool_class, instance=True)

        with _create_alert_session(session=session) as alert_session:
            assert alert_session is session

    @pytest.mark.parametrize(
        "statement",
        [
            pytest.param("UPDATE variable SET val = val WHERE id = -1", id="write"),
            pytest.param(
                "SELECT id FROM variable WHERE id = -1 FOR UPDATE",
                marks=pytest.mark.backend("postgres", "mysql"),
                id="row_lock",
            ),
        ],
    )
    def test_deadline_alert_session_is_read_only(self, statement, session):
        with _create_alert_session(session=session) as alert_session:
            assert alert_session.execute(text("SELECT 1")).scalar() == 1
            with pytest.raises(DBAPIError):
                alert_session.execute(text(statement))
            # The alert can end the transaction or the whole session; neither may lift the restriction.
            alert_session.rollback()
            with pytest.raises(DBAPIError):
                alert_session.execute(text(statement))
            alert_session.close()
            with pytest.raises(DBAPIError):
                alert_session.execute(text(statement))

        # On PostgreSQL and MySQL the connection goes back to the shared pool and must not stay read-only.
        session.execute(text("UPDATE variable SET val = val WHERE id = -1"))

    @pytest.mark.backend("sqlite")
    @pytest.mark.parametrize(
        "alert_action",
        [
            pytest.param(lambda connection: None, id="alert_leaves_it_open"),
            pytest.param(lambda connection: connection.close(), id="alert_closes_it"),
        ],
    )
    def test_sqlite_deadline_alert_session_connection_is_closed_after_use(self, alert_action, session):
        with _create_alert_session(session=session) as alert_session:
            connection = alert_session.connection()
            # Held by the detached connection itself: driver_connection goes through the pool record.
            dbapi_connection = connection.connection.dbapi_connection
            alert_action(connection)

        # Closed rather than returned to the pool, where it would still be read-only.
        with pytest.raises(sqlite3.ProgrammingError):
            dbapi_connection.execute("SELECT 1")

    @pytest.mark.parametrize(
        ("driver_error", "expected"),
        [
            pytest.param(mock.Mock(spec=["pgcode"], pgcode="25P02"), True, id="psycopg2_aborted"),
            pytest.param(mock.Mock(spec=["sqlstate"], sqlstate="25P02"), True, id="psycopg3_aborted"),
            pytest.param(mock.Mock(spec=["pgcode"], pgcode="08006"), False, id="connection_failure"),
            pytest.param(Exception(), False, id="other_driver"),
        ],
    )
    def test_is_in_failed_sql_transaction(self, driver_error, expected):
        assert _is_in_failed_sql_transaction(DBAPIError("SELECT 1", None, driver_error)) is expected

    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_rolling_back_callers_session_raises_instead_of_orphaning_deadline(
        self, mock_variable_get, _, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_variable_interval_and_logical_date_alerts(deadline_test_dag)
        session.commit()

        mock_variable_get.side_effect = partial(self._roll_back_callers_session_and_raise, session)
        dag_version_id = DagVersion.get_latest_version(scheduler_dag.dag_id, session=session).id

        with pytest.raises(DagRunDiscardedError) as exc_info:
            self.create_dag_run(dag=scheduler_dag, session=session)

        assert exc_info.value.dag_id == scheduler_dag.dag_id
        assert exc_info.value.dag_version_id == dag_version_id
        assert session.scalars(select(Deadline)).all() == []
        assert session.scalars(select(DagRun).where(DagRun.dag_id == scheduler_dag.dag_id)).all() == []

    def _create_dag_with_variable_interval_and_logical_date_alerts(self, deadline_test_dag):
        return deadline_test_dag(
            deadline=[
                DeadlineAlert(
                    reference=DeadlineReference.FIXED_DATETIME(
                        datetime.datetime(2037, 1, 1, tzinfo=datetime.UTC)
                    ),
                    interval=VariableInterval("missing_key"),
                    callback=AsyncCallback(empty_callback_for_deadline),
                ),
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                    interval=datetime.timedelta(hours=1),
                    callback=AsyncCallback(empty_callback_for_deadline),
                ),
            ],
        )

    def _create_dag_with_two_logical_date_alerts(self, deadline_test_dag):
        return deadline_test_dag(
            deadline=[
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                    interval=datetime.timedelta(hours=hours),
                    callback=AsyncCallback(empty_callback_for_deadline),
                )
                for hours in (1, 2)
            ],
        )

    def _create_dag_with_variable_interval_alert(self, deadline_test_dag):
        return deadline_test_dag(
            deadline=[
                DeadlineAlert(
                    reference=DeadlineReference.FIXED_DATETIME(
                        datetime.datetime(2037, 1, 1, tzinfo=datetime.UTC)
                    ),
                    interval=VariableInterval("interval_key"),
                    callback=AsyncCallback(empty_callback_for_deadline),
                ),
            ],
        )

    @staticmethod
    def _commit_and_close_callers_session(callers_session, key, session):
        callers_session.commit()
        callers_session.close()
        return "60"

    @staticmethod
    def _commit_callers_session_and_roll_back_on_error(callers_session, key, session):
        # What create_session() does on exit.
        try:
            callers_session.commit()
        except Exception:
            callers_session.rollback()
            raise
        return "60"

    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_committing_unguarded_session_keeps_dagrun(
        self, mock_variable_get, _, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_variable_interval_alert(deadline_test_dag)
        session.commit()
        mock_variable_get.side_effect = partial(self._commit_and_close_callers_session, session)

        # Without the scheduler's commit guard the commit goes through and only detaches the Dag run.
        dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        session.flush()
        assert session.scalars(select(DagRun.id).where(DagRun.dag_id == scheduler_dag.dag_id)).all() == [
            dag_run.id
        ]
        assert [deadline.dagrun_id for deadline in session.scalars(select(Deadline))] == [dag_run.id]

    @mock.patch("airflow._shared.observability.metrics.stats.incr", autospec=True)
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    def test_dagrun_deadlines_are_counted_once_every_alert_has_run(
        self, _, mock_stats_incr, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_two_logical_date_alerts(deadline_test_dag)

        self.create_dag_run(dag=scheduler_dag, session=session)

        created_calls = [
            call
            for call in mock_stats_incr.call_args_list
            if call.args[0] == "deadline_alerts.deadline_created"
        ]
        assert created_calls == [
            mock.call("deadline_alerts.deadline_created", count=2, tags={"dag_id": scheduler_dag.dag_id})
        ]

    @staticmethod
    def _roll_back_callers_session(callers_session, key, session):
        callers_session.rollback()
        return "60"

    @mock.patch("airflow._shared.observability.metrics.stats.incr", autospec=True)
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_silently_rolling_back_callers_session_creates_no_deadline(
        self, mock_variable_get, _, mock_stats_incr, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_variable_interval_alert(deadline_test_dag)
        session.commit()
        mock_variable_get.side_effect = partial(self._roll_back_callers_session, session)

        with pytest.raises(DagRunDiscardedError):
            self.create_dag_run(dag=scheduler_dag, session=session)

        counted = [call.args[0] for call in mock_stats_incr.call_args_list]
        assert "deadline_alerts.deadline_created" not in counted
        assert "deadline_alerts.deadline_creation_failed" in counted

    @staticmethod
    def _roll_back_savepoint_on_callers_session(callers_session, key, session):
        callers_session.begin_nested().rollback()
        return "60"

    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_rolling_back_only_a_savepoint_keeps_the_dagrun(
        self, mock_variable_get, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_variable_interval_alert(deadline_test_dag)
        session.commit()
        mock_variable_get.side_effect = partial(self._roll_back_savepoint_on_callers_session, session)

        dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        session.flush()
        assert [deadline.dagrun_id for deadline in session.scalars(select(Deadline))] == [dag_run.id]

    @pytest.mark.parametrize(
        "roll_back_callers_session",
        [
            pytest.param(_roll_back_callers_session, id="returning"),
            pytest.param(_roll_back_callers_session_and_raise, id="raising"),
        ],
    )
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_rolling_back_callers_session_when_dagrun_starts_raises(
        self, mock_variable_get, roll_back_callers_session, session, deadline_test_dag
    ):
        scheduler_dag = deadline_test_dag(
            deadline=[
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
                    interval=VariableInterval("interval_key"),
                    callback=AsyncCallback(empty_callback_for_deadline),
                ),
            ],
        )
        dag_run = self.create_dag_run(dag=scheduler_dag, state=DagRunState.QUEUED, session=session)
        session.commit()
        # The Dag run's row survives the rollback, which discards only its move to running.
        dag_run.state = DagRunState.RUNNING
        dag_run.start_date = timezone.utcnow()
        mock_variable_get.side_effect = partial(roll_back_callers_session.__func__, session)

        with pytest.raises(DagRunDiscardedError):
            scheduler_dag._process_dagrun_deadline_alerts(
                dag_run, session, evaluation_timings=(DAGRUN_EXECUTION_STARTED_TIMING,)
            )

        assert session.scalars(select(Deadline)).all() == []

    @mock.patch("airflow._shared.observability.metrics.stats.incr", autospec=True)
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch("airflow.serialization.definitions.dag._create_alert_session", autospec=True)
    def test_dagrun_deadline_alerts_without_an_alert_session_are_skipped(
        self, mock_create_alert_session, _, mock_stats_incr, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_two_logical_date_alerts(deadline_test_dag)
        mock_create_alert_session.side_effect = TimeoutError("QueuePool limit reached")

        dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        assert dag_run in session
        assert session.scalars(select(Deadline)).all() == []
        mock_stats_incr.assert_any_call(
            "deadline_alerts.deadline_creation_failed", count=2, tags={"dag_id": scheduler_dag.dag_id}
        )

    @staticmethod
    def _run_failing_statement_on_callers_session(callers_session, key, session):
        callers_session.execute(text("SELECT missing_column FROM variable"))

    @staticmethod
    def _fail_flush_on_callers_session(callers_session, key, session):
        callers_session.add_all([Variable(key="duplicate", val="1"), Variable(key="duplicate", val="2")])
        callers_session.flush()

    @staticmethod
    def _commit_callers_session_directly(callers_session, key, session):
        callers_session.commit()
        return "60"

    @staticmethod
    def _roll_back_callers_transaction_in_the_driver(callers_session, key, session):
        # Like a MySQL deadlock: the database rolls back while the session still holds the Dag run.
        callers_session.connection().connection.driver_connection.rollback()
        return "60"

    @pytest.mark.parametrize(
        "break_callers_session",
        [
            # The guard rejects the commit and the reference rolls back.
            pytest.param(_commit_callers_session_and_roll_back_on_error, id="commit_then_rollback"),
            # The guard rejects the commit and nothing rolls back, yet the Dag run is still discarded.
            pytest.param(_commit_callers_session_directly, id="commit_directly"),
            pytest.param(_roll_back_callers_transaction_in_the_driver, id="rollback_by_the_database"),
            pytest.param(_fail_flush_on_callers_session, id="failed_flush"),
            pytest.param(
                _run_failing_statement_on_callers_session,
                id="aborted_transaction",
                marks=pytest.mark.backend("postgres"),
            ),
        ],
    )
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_breaking_callers_session_raises_discarded_error(
        self, mock_variable_get, _, break_callers_session, session, deadline_test_dag, caplog
    ):
        scheduler_dag = self._create_dag_with_variable_interval_alert(deadline_test_dag)
        session.commit()
        alert_id = session.scalar(select(DeadlineAlertModel.id))
        mock_variable_get.side_effect = partial(break_callers_session, session)

        with (
            caplog.at_level("ERROR", logger="airflow.serialization.definitions.dag"),
            prohibit_commit(session),
            pytest.raises(DagRunDiscardedError) as exc_info,
        ):
            self.create_dag_run(dag=scheduler_dag, session=session)

        assert exc_info.value.deadline_alert_id == alert_id
        assert exc_info.value.run_id.startswith("manual__")
        # The scheduler logs the discarded Dag run; the alert must not also report it as only skipped.
        assert "skipping deadline alert because creating its deadline failed" not in caplog

    @staticmethod
    def _roll_back_scoped_session(key, session):
        settings.Session().rollback()
        return "60"

    @staticmethod
    def _commit_through_create_session(key, session):
        with create_session():
            pass
        return "60"

    @staticmethod
    def _write_through_create_session(key, session):
        with create_session() as opened_session:
            opened_session.execute(text("UPDATE variable SET val = val WHERE id = -1"))
        return "60"

    @staticmethod
    def _run_failing_statement_on_scoped_session(key, session):
        settings.Session().execute(text("SELECT missing_column FROM variable"))

    @pytest.mark.parametrize(
        ("open_own_session", "expected_deadlines"),
        [
            pytest.param(_roll_back_scoped_session, 2, id="rollback"),
            pytest.param(_commit_through_create_session, 2, id="commit_through_create_session"),
            pytest.param(_write_through_create_session, 1, id="write_through_create_session"),
            # Elsewhere a failed statement leaves the transaction usable.
            pytest.param(
                _run_failing_statement_on_scoped_session,
                1,
                id="failing_statement",
                marks=pytest.mark.backend("postgres"),
            ),
        ],
    )
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_opening_its_own_session_gets_the_alert_session(
        self, mock_variable_get, _, open_own_session, expected_deadlines, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_variable_interval_and_logical_date_alerts(deadline_test_dag)
        session.commit()
        mock_variable_get.side_effect = open_own_session
        assert settings.Session() is session

        with prohibit_commit(session):
            dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        assert settings.Session() is session
        session.flush()
        deadlines = session.scalars(select(Deadline)).all()
        assert [deadline.dagrun_id for deadline in deadlines] == [dag_run.id] * expected_deadlines

    def test_scope_settings_session_to_leaves_an_empty_registry_empty(self):
        alert_session = mock.create_autospec(Session, instance=True)

        def scope_in_new_thread():
            with _scope_settings_session_to(alert_session):
                assert settings.Session() is alert_session
            return settings.Session.registry.has()

        with ThreadPoolExecutor(max_workers=1) as pool:
            assert pool.submit(scope_in_new_thread).result() is False

    @staticmethod
    def _raise_failing_statement(session):
        session.execute(text("SELECT missing_column FROM variable"))

    @staticmethod
    def _catch_failing_statement(session):
        with suppress(DBAPIError):
            session.execute(text("SELECT missing_column FROM variable"))
        return "60"

    @staticmethod
    def _leave_pending_write(session):
        session.add(Variable(key="pending_write", val="1"))
        return "60"

    @staticmethod
    def _resolve_variable_after_first_alert(first_alert, key, session):
        if key == "first_key":
            return first_alert(session)
        # Commits on exit, flushing anything an earlier alert left pending.
        with create_session() as opened_session:
            opened_session.execute(text("SELECT 1"))
        return "60"

    def _create_dag_with_two_variable_interval_alerts(self, deadline_test_dag):
        return deadline_test_dag(
            deadline=[
                DeadlineAlert(
                    reference=DeadlineReference.FIXED_DATETIME(
                        datetime.datetime(2037, 1, 1, tzinfo=datetime.UTC)
                    ),
                    interval=VariableInterval(key),
                    callback=AsyncCallback(empty_callback_for_deadline),
                )
                for key in ("first_key", "second_key")
            ],
        )

    @pytest.mark.parametrize(
        ("first_alert", "expected_deadlines"),
        [
            # PostgreSQL aborts the transaction after a failed statement, whether or not the alert raises.
            pytest.param(
                _raise_failing_statement,
                1,
                id="raised_failing_statement",
                marks=pytest.mark.backend("postgres"),
            ),
            pytest.param(
                _catch_failing_statement,
                2,
                id="caught_failing_statement",
                marks=pytest.mark.backend("postgres"),
            ),
            pytest.param(_leave_pending_write, 2, id="pending_write"),
        ],
    )
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_dagrun_deadline_alert_leaving_alert_session_broken_does_not_fail_later_alerts(
        self, mock_variable_get, _, first_alert, expected_deadlines, session, deadline_test_dag
    ):
        scheduler_dag = self._create_dag_with_two_variable_interval_alerts(deadline_test_dag)
        session.commit()
        mock_variable_get.side_effect = partial(self._resolve_variable_after_first_alert, first_alert)

        dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        session.flush()
        deadlines = session.scalars(select(Deadline)).all()
        assert [deadline.dagrun_id for deadline in deadlines] == [dag_run.id] * expected_deadlines

    @staticmethod
    @contextmanager
    def _alert_session_failing_to_roll_back(*, session):
        with _create_alert_session(session=session) as alert_session:
            with mock.patch.object(
                alert_session,
                "rollback",
                autospec=True,
                side_effect=DBAPIError("ROLLBACK", None, Exception("dropped")),
            ):
                yield alert_session

    @staticmethod
    @contextmanager
    def _alert_session_failing_to_close(*, session):
        with _create_alert_session(session=session) as alert_session:
            yield alert_session
        raise DBAPIError("ROLLBACK", None, Exception("dropped"))

    @staticmethod
    def _fail_to_resolve_variable(failing_key, key, session):
        if key == failing_key:
            raise KeyError(key)
        return "60"

    @pytest.mark.parametrize(
        ("failing_alert_session", "failing_key", "expected_event", "expected_deadlines"),
        [
            # The first alert fails too, so only the second alert's deadline is created.
            pytest.param(
                _alert_session_failing_to_roll_back,
                "first_key",
                "could not roll back the deadline alert session",
                1,
                id="rollback",
            ),
            pytest.param(
                _alert_session_failing_to_close,
                None,
                "could not close the deadline alert session",
                2,
                id="close",
            ),
        ],
    )
    @mock.patch.object(Deadline, "prune_deadlines", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    @mock.patch("airflow.serialization.definitions.dag._create_alert_session", autospec=True)
    def test_dagrun_deadline_alert_session_failing_to_roll_back_or_close_keeps_dagrun(
        self,
        mock_create_alert_session,
        mock_variable_get,
        _,
        failing_alert_session,
        failing_key,
        expected_event,
        expected_deadlines,
        session,
        deadline_test_dag,
        caplog,
    ):
        scheduler_dag = self._create_dag_with_two_variable_interval_alerts(deadline_test_dag)
        session.commit()
        mock_create_alert_session.side_effect = failing_alert_session
        mock_variable_get.side_effect = partial(self._fail_to_resolve_variable, failing_key)

        dag_run = self.create_dag_run(dag=scheduler_dag, session=session)

        assert dag_run in session
        assert expected_event in caplog
        session.flush()
        deadlines = session.scalars(select(Deadline)).all()
        assert [deadline.dagrun_id for deadline in deadlines] == [dag_run.id] * expected_deadlines

    def test_deadline_alert_session_is_read_only_on_mariadb(self):
        assert _READ_ONLY_TRANSACTION_STATEMENTS["mariadb"] == "SET TRANSACTION READ ONLY"

    @pytest.mark.parametrize(
        ("interval", "expect_deadline", "variable_value"),
        [
            pytest.param(datetime.timedelta(seconds=5), True, None, id="deadline_created"),
            pytest.param(VariableInterval("missing_key"), False, None, id="deadline_skipped"),
            pytest.param(VariableInterval("resolvable_key"), True, "4200", id="variable_interval_resolved"),
        ],
    )
    @mock.patch.object(Deadline, "prune_deadlines")
    def test_dagrun_deadline_handling_does_not_commit(
        self, _, interval, expect_deadline, variable_value, session, deadline_test_dag
    ):
        """DagRuns are created under ``prohibit_commit``, so creating a deadline, skipping one whose
        interval will not resolve, and resolving a ``VariableInterval`` out of the metadata database
        all have to leave the scheduler's session uncommitted."""
        future_date = datetime.datetime(2037, 1, 1, tzinfo=datetime.UTC)
        scheduler_dag = deadline_test_dag(
            deadline=DeadlineAlert(
                reference=DeadlineReference.FIXED_DATETIME(future_date),
                interval=interval,
                callback=AsyncCallback(empty_callback_for_deadline),
            ),
        )

        if variable_value is None:
            variable_lookup = mock.patch.object(Variable, "get", side_effect=KeyError)
        else:
            # A real row committed before the guard opens, so resolve() has to go through
            # MetastoreBackend. Drop the session forwarding and the backend opens the same scoped
            # session and commits it, which the guard rejects, discarding the Dag run.
            Variable.set(key=interval.key, value=variable_value, session=session)
            session.commit()
            variable_lookup = nullcontext()

        # No task_states: the helper's get_task_instance() opens its own session and would trip the guard.
        with prohibit_commit(session), variable_lookup:
            dag_run = self.create_dag_run(dag=scheduler_dag, session=session)
        session.flush()

        assert dag_run is not None
        deadline = session.execute(select(Deadline)).scalars().one_or_none()
        assert (deadline is not None) is expect_deadline
        if variable_value is not None:
            assert deadline.deadline_time == future_date + datetime.timedelta(seconds=int(variable_value))


@pytest.mark.parametrize(
    ("run_type", "expected_tis"),
    [
        pytest.param(DagRunType.MANUAL, 1, id="manual"),
        pytest.param(DagRunType.BACKFILL_JOB, 3, id="backfill"),
    ],
)
@mock.patch("airflow._shared.observability.metrics.stats._get_backend")
def test_verify_integrity_task_start_and_end_date(
    mock_get_backend, dag_maker, session, run_type, expected_tis
):
    """Test that tasks with specific dates are only created for backfill runs"""
    mock_stats = mock.MagicMock(spec=StatsLogger)
    mock_get_backend.return_value = mock_stats

    with dag_maker("test", schedule=datetime.timedelta(days=1), start_date=DEFAULT_DATE) as dag:
        EmptyOperator(task_id="without")
        EmptyOperator(task_id="with_start_date", start_date=DEFAULT_DATE + datetime.timedelta(1))
        EmptyOperator(task_id="with_end_date", end_date=DEFAULT_DATE - datetime.timedelta(1))

    dag_run = DagRun(
        dag_id=dag.dag_id,
        run_type=run_type,
        logical_date=DEFAULT_DATE,
        run_id=DagRun.generate_run_id(run_type=run_type, logical_date=DEFAULT_DATE, run_after=DEFAULT_DATE),
    )
    dag_run.dag = dag

    session.add(dag_run)
    session.flush()
    dag_version_id = DagVersion.get_latest_version(dag.dag_id, session=session).id
    dag_run.verify_integrity(dag_version_id=dag_version_id, session=session)

    tis = dag_run.task_instances
    assert len(tis) == expected_tis

    mock_stats.incr.assert_any_call(
        "task_instance_created_EmptyOperator",
        count=expected_tis,
        tags={"dag_id": "test", "run_type": run_type},
    )
    mock_stats.incr.assert_any_call(
        "task_instance_created",
        count=expected_tis,
        tags={"dag_id": "test", "run_type": run_type, "task_type": "EmptyOperator"},
    )


@pytest.mark.parametrize("is_noop", [True, False])
@pytest.mark.parametrize("literal", [[], [1, 2, 3, 4]])
def test_expand_mapped_task_instance_at_create(is_noop, literal, dag_maker, session):
    with mock.patch("airflow.settings.task_instance_mutation_hook", autospec=True) as mock_mut:
        mock_mut.is_noop = is_noop
        with dag_maker(session=session, dag_id="test_dag"):
            mapped = MockOperator.partial(task_id="task_2").expand(arg2=literal)

        dr = dag_maker.create_dagrun()
        indices = session.scalars(
            select(TI.map_index)
            .where(TI.task_id == mapped.task_id, TI.dag_id == mapped.dag_id, TI.run_id == dr.run_id)
            .order_by(TI.map_index)
        ).all()
        assert indices == (list(range(len(literal))) if literal else [-1])
        region = session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).one()
        assert region.node_id == mapped.task_id
        assert region.parent_region_id is None
        assert region.forked_from_region_id is None
        tis = session.scalars(select(TI).where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)).all()
        assert {ti.region_id for ti in tis} == {region.id}
        if not literal:
            assert tis[0].state == TaskInstanceState.SKIPPED
        original_states = {ti.id: ti.state for ti in tis}

        dr.verify_integrity(dag_version_id=dr.created_dag_version_id, session=session)

        assert {ti.id: ti.state for ti in dr.get_task_instances(session=session)} == original_states
        assert session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).all() == [
            region
        ]


@pytest.mark.parametrize(
    ("has_upstream", "partial_kwargs"),
    [
        pytest.param(True, {}, id="upstream"),
        pytest.param(False, {"depends_on_past": True}, id="depends_on_past"),
        pytest.param(False, {"wait_for_downstream": True}, id="wait_for_downstream"),
    ],
)
def test_empty_literal_mapped_task_with_pending_dependencies_is_not_skipped_at_create(
    has_upstream, partial_kwargs, dag_maker, session
):
    with dag_maker(session=session, dag_id="test_dag"):
        mapped = MockOperator.partial(task_id="mapped", **partial_kwargs).expand(arg2=[])
        if has_upstream:
            BaseOperator(task_id="upstream") >> mapped

    dr = dag_maker.create_dagrun()

    state = session.scalar(
        select(TI.state).where(TI.task_id == "mapped", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
    )
    assert state is None


def test_empty_literal_mapped_task_becomes_upstream_failed_when_upstream_fails(dag_maker, session):
    with dag_maker(session=session, dag_id="test_dag"):
        upstream = BaseOperator(task_id="upstream")
        upstream >> MockOperator.partial(task_id="mapped").expand(arg2=[])

    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["upstream"].state = TaskInstanceState.FAILED
    session.flush()

    dr.update_state(execute_callbacks=False, session=session)

    assert {ti.task_id: ti.state for ti in dr.get_task_instances(session=session)} == {
        "upstream": TaskInstanceState.FAILED,
        "mapped": TaskInstanceState.UPSTREAM_FAILED,
    }


@pytest.mark.parametrize("task_count", [2, 40])
def test_creating_literal_mapped_tasks_costs_constant_queries(task_count, dag_maker, session):
    with dag_maker(session=session, serialized=True):
        for index in range(task_count):
            MockOperator.partial(task_id=f"mapped_{index}").expand(arg2=[1, 2, 3])

    with assert_queries_count(12):
        dr = dag_maker.create_dagrun()

    live = session.scalars(select(TI).where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)).all()
    assert len(live) == 3 * task_count


def test_unresolved_mapping_has_region_before_expansion(dag_maker, session):
    with dag_maker(serialized=True):
        producer = BaseOperator(task_id="producer")
        MockOperator.partial(task_id="mapped").expand(arg2=producer.output)
    dr = dag_maker.create_dagrun()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    mapped = tis["mapped"]
    assert mapped.region_id.int != 0
    assert mapped.region_index == -1
    assert mapped.state is None
    assert tis["producer"].region_id.int == 0
    region = session.get(DynamicRegion, mapped.region_id)
    assert region.node_id == "mapped"

    dr.verify_integrity(dag_version_id=dr.created_dag_version_id, session=session)

    assert session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).all() == [region]
    assert session.get(TI, mapped.id) is mapped


@pytest.mark.parametrize("is_noop", [True, False])
def test_expand_mapped_task_instance_task_decorator(is_noop, dag_maker, session):
    with mock.patch("airflow.settings.task_instance_mutation_hook") as mock_mut:
        mock_mut.is_noop = is_noop

        @task
        def mynameis(arg):
            print(arg)

        literal = [1, 2, 3, 4]
        with dag_maker(session=session, dag_id="test_dag"):
            mynameis.expand(arg=literal)

        dr = dag_maker.create_dagrun()
        indices = session.scalars(
            select(TI.map_index)
            .where(TI.task_id == "mynameis", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
            .order_by(TI.map_index)
        ).all()
        assert indices == [0, 1, 2, 3]


def _make_mapped_dag_for_expansion(dag_maker, session, *, dag_id, conf=None):
    """Build a DAG whose mapped task expands from an upstream task's output and create its DagRun.

    Returns (dag, mapped, dr). Expansion is not performed here -- callers drive it explicitly
    via expand_mapped_task so they can wrap it in a prohibit_commit guard, mirroring how the
    scheduler expands mapped tasks inside _schedule_all_dag_runs.
    """
    with dag_maker(dag_id=dag_id, session=session, serialized=True) as dag:
        upstream = BaseOperator(task_id="op1")
        mapped = MockOperator.partial(task_id="task_2").expand(arg2=upstream.output)
    dr = dag_maker.create_dagrun(conf=conf or {})
    return dag, mapped, dr


@contextmanager
def _registered_mutation_hook(hook):
    """Register hook as the real task_instance_mutation_hook on the policy plugin manager.

    Patching at the plugin-manager level (rather than airflow.settings) ensures both call sites
    see it: TaskInstance.expand_mapped_task resolves the wrapper lazily, while refresh_from_task
    holds a module-level reference bound at import time.
    """
    with mock.patch.object(
        get_policy_plugin_manager().hook, "task_instance_mutation_hook", autospec=True
    ) as mock_hook:
        mock_hook.side_effect = hook
        yield mock_hook


def test_mutation_hook_committing_session_crashes_under_prohibit_commit(dag_maker, session):
    """A mutation hook that opens a nested committing session crashes mapped expansion under the guard.

    This pins the exact scheduler crash path: during mapped-task expansion (TaskInstance.expand_mapped_task)
    the hook is invoked while the outer session is wrapped in prohibit_commit. A hook that calls the
    @provide_session-decorated TaskInstance.get_dagrun() with no session argument reuses the
    guarded scoped session; the create_session() context manager then commits on exit, tripping the
    before_commit guard with RuntimeError("UNEXPECTED COMMIT - THIS WILL BREAK HA LOCKS!").
    """

    def naive_hook(task_instance, dag_run=None):
        # Reads DagRun.conf the unsafe way -- opens a fresh @provide_session session that commits on exit.
        task_instance.get_dagrun()

    dag, mapped, dr = _make_mapped_dag_for_expansion(
        dag_maker, session, dag_id="test_mutation_hook_committing_session"
    )

    with _registered_mutation_hook(naive_hook):
        with prohibit_commit(session):
            # The guard fires inside expand_mapped_task when the hook's nested create_session()
            # commits on exit -- expansion never completes, so there is nothing to guard.commit().
            with pytest.raises(RuntimeError, match="UNEXPECTED COMMIT"):
                expand_mapped_task(dag.task_dict[mapped.task_id], dr.run_id, "op1", length=3, session=session)


def test_mutation_hook_safe_session_reuse_routes_mapped_tis_under_prohibit_commit(dag_maker, session):
    """A session-reusing mutation hook survives mapped expansion under the guard and routes every TI.

    Positive counterpart to the crash test. During expansion the hook is invoked both on transient,
    session-less TaskInstance objects and (after session.merge) on instances attached to the
    guarded outer session. A safe hook reads DagRun.conf only through the attached session -- a
    plain SELECT that reuses the outer transaction, never opening a committing create_session()
    -- so the prohibit_commit guard never fires. The routed queue is then asserted to persist on
    every expanded mapped TI, closing the gap where existing tests only check that the hook was called.

    Note: task_instance.dag_run is not usable here -- a freshly-built mapped TI has dag_run
    marked "loaded as None" (see TaskInstance.get_dagrun), so the relationship never lazy-loads.
    Resolving via the attached session is the discipline a real conf-routing hook must follow.
    """

    def safe_hook(task_instance, dag_run=None):
        attached_session = sa_inspect(task_instance).session
        if attached_session is None:
            # Transient instance (pre-merge); it will be re-invoked once attached. Nothing safe to do.
            return
        dag_run = attached_session.scalar(
            select(DagRun).where(DagRun.dag_id == task_instance.dag_id, DagRun.run_id == task_instance.run_id)
        )
        if dag_run is not None and dag_run.conf.get("route") == "high":
            task_instance.queue = "high_queue"

    dag, mapped, dr = _make_mapped_dag_for_expansion(
        dag_maker, session, dag_id="test_mutation_hook_safe_routing", conf={"route": "high"}
    )

    with _registered_mutation_hook(safe_hook):
        with prohibit_commit(session) as guard:
            expand_mapped_task(dag.task_dict[mapped.task_id], dr.run_id, "op1", length=3, session=session)
            guard.commit()

    queues = session.scalars(
        select(TI.queue)
        .where(TI.task_id == mapped.task_id, TI.dag_id == mapped.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    ).all()
    assert queues == ["high_queue", "high_queue", "high_queue"]


def test_mutation_hook_deterministic_across_repeated_invocation_during_expansion(dag_maker, session):
    """A mutation hook may be invoked more than once per TI during expansion; the result must be stable.

    TaskInstance.expand_mapped_task invokes the hook on the transient TI and again via refresh_from_task
    after session.merge, so a given mapped index is mutated multiple times. This asserts both that the
    re-invocation really happens (at least one index sees >1 call) and that a deterministic hook -- one that
    sets queue as a pure function of TI identity -- yields the same persisted value regardless of how
    many times it ran.
    """
    call_counts: dict[int, int] = defaultdict(int)

    def deterministic_hook(task_instance, dag_run=None):
        call_counts[task_instance.map_index] += 1
        task_instance.queue = f"q_{task_instance.map_index}"

    dag, mapped, dr = _make_mapped_dag_for_expansion(
        dag_maker, session, dag_id="test_mutation_hook_deterministic"
    )

    with _registered_mutation_hook(deterministic_hook):
        with prohibit_commit(session) as guard:
            expand_mapped_task(dag.task_dict[mapped.task_id], dr.run_id, "op1", length=3, session=session)
            guard.commit()

    # Re-invocation is real: at least one mapped index was mutated more than once.
    assert max(call_counts.values()) > 1
    # Despite repeated invocation, the deterministic hook leaves each TI with a stable, identity-derived queue.
    rows = session.execute(
        select(TI.map_index, TI.queue)
        .where(TI.task_id == mapped.task_id, TI.dag_id == mapped.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    ).all()
    assert rows == [(0, "q_0"), (1, "q_1"), (2, "q_2")]


def _make_literal_mapped_dagrun(dag_maker, session, *, dag_id, conf=None):
    """Build a literal-mapped DAG and its running DagRun, returning (dr, dag_version_id).

    Unlike _make_mapped_dag_for_expansion (which leaves an xcom-mapped task unexpanded so callers
    can drive TaskInstance.expand_mapped_task by hand), this builds a literal .expand([...]) so that
    create_dagrun materializes the mapped TIs immediately. Callers can then re-invoke the mutation
    hook on those persisted TIs by calling dr.verify_integrity(...) -- the real scheduler method --
    inside their own prohibit_commit guard.
    """
    with dag_maker(dag_id=dag_id, session=session, serialized=True):

        @task
        def mapped_task(arg):
            return arg

        mapped_task.expand(arg=[1, 2, 3])
    dr = dag_maker.create_dagrun(conf=conf or {})
    dag_version_id = DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id
    return dr, dag_version_id


def test_freshly_built_mapped_ti_exposes_dag_run_as_loaded_none(dag_maker, session):
    """A freshly-built mapped TaskInstance exposes dag_run as loaded-None, not a lazy-load or raise.

    TaskInstance.expand_mapped_task constructs each expanded TI with TaskInstance(task, run_id=..., ...)
    and invokes the mutation hook on it before it is merged into a session. A conf-routing hook that
    resolves the DagRun by attribute access (the _resolve_dagrun discipline) relies on ti.dag_run
    returning None here -- without hitting the DB and without raising DetachedInstanceError -- so it
    can fall through to a non-DB resolution path. This pins that lifecycle fact (documented on
    TaskInstance.get_dagrun); if a future change made the relationship eager-load or raise on a
    transient instance, the workaround would silently change behavior and this test would flag it.
    """
    with dag_maker(dag_id="test_loaded_none_canary", session=session, serialized=True) as dag:
        EmptyOperator(task_id="solo")
    dr = dag_maker.create_dagrun()

    task = dag.task_dict["solo"]
    ti = TI(
        task,
        run_id=dr.run_id,
        map_index=0,
        dag_version_id=DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id,
    )

    # Transient: not attached to any session, so a real _resolve_dagrun cannot lazy-load via it.
    assert sa_inspect(ti).session is None
    # Attribute access returns None rather than raising or emitting a query -- the load-as-None state.
    assert ti.dag_run is None


def test_naive_committing_hook_crashes_on_verify_integrity_under_guard(dag_maker, session):
    """A committing hook crashes on the real verify_integrity path under the guard, not just the helper.

    The committed expand_mapped_task tests hand-roll the prohibit_commit wrapper. This drives the
    actual scheduler method dr.verify_integrity(...) -- which re-invokes the mutation hook on every
    task instance -- inside the guard, proving the guard is genuinely live on the production path. A
    hook calling the @provide_session-decorated get_dagrun() with no session reuses the guarded scoped
    session; create_session() commits on exit and trips the before_commit guard.
    """

    def naive_hook(task_instance, dag_run=None):
        task_instance.get_dagrun()

    dr, dag_version_id = _make_literal_mapped_dagrun(
        dag_maker, session, dag_id="test_verify_integrity_naive_hook"
    )

    with _registered_mutation_hook(naive_hook):
        with prohibit_commit(session):
            with pytest.raises(RuntimeError, match="UNEXPECTED COMMIT"):
                dr.verify_integrity(dag_version_id=dag_version_id, session=session)


def test_resolve_dagrun_attribute_access_is_safe_on_verify_integrity_under_guard(dag_maker, session):
    """An attribute-access conf-routing hook survives the real verify_integrity path under the guard.

    Mirrors the _resolve_dagrun mechanism a conf-routing cluster policy uses: inspect whether dag_run
    is loaded and whether the TI is attached, then resolve only via ti.dag_run attribute access --
    never opening a committing create_session(). Driven through dr.verify_integrity(...) under a real
    prohibit_commit guard, this pins that the attribute-access path is non-committing and non-raising
    on the production method, which the committed safe_hook test (explicit SELECT on the attached
    session) does not exercise.

    The if/elif branches deliberately mirror the real (out-of-repo) _resolve_dagrun so they act as a
    regression anchor: if a future change to ti.dag_run's lazy-load semantics broke the eager-loaded
    or attached path, attribute access here would raise and the test would catch it.
    """
    seen_map_indices = []

    def resolve_dagrun_like_hook(task_instance, dag_run=None):
        state = sa_inspect(task_instance)
        if "dag_run" not in state.unloaded:
            _ = task_instance.dag_run  # eager-loaded: cheap attribute read
        elif state.session is not None:
            _ = task_instance.dag_run  # attached: lazy-load via the outer session, no new session
        # else: transient -> a real _resolve_dagrun walks the stack; nothing to do here.
        seen_map_indices.append(task_instance.map_index)

    dr, dag_version_id = _make_literal_mapped_dagrun(
        dag_maker, session, dag_id="test_verify_integrity_resolve_dagrun", conf={"route": "high"}
    )

    with _registered_mutation_hook(resolve_dagrun_like_hook):
        with prohibit_commit(session) as guard:
            dr.verify_integrity(dag_version_id=dag_version_id, session=session)
            guard.commit()

    # The attribute-access hook ran (without raising or committing) on every persisted mapped TI:
    # verify_integrity re-invokes it via _check_for_removed_or_restored_tasks, and the expanded TIs
    # all survive. Any raise inside the hook would have propagated out of verify_integrity and failed
    # the test directly -- no flag needed.
    assert sorted(seen_map_indices) == [0, 1, 2]
    indices = session.scalars(
        select(TI.map_index)
        .where(TI.task_id == "mapped_task", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    ).all()
    assert indices == [0, 1, 2]


def test_verify_integrity_handles_stale_data_error(dag_maker, session):
    """Test that StaleDataError during _create_task_instances is caught and session is rolled back."""
    with dag_maker("test_stale_data_error_dag", session=session) as dag:
        task = EmptyOperator(task_id="task1")

    dr = dag_maker.create_dagrun()
    dag_version_id = DagVersion.get_latest_version(dag.dag_id, session=session).id

    with mock.patch.object(session, "flush", side_effect=StaleDataError()):
        with mock.patch.object(session, "rollback") as mock_rollback:
            # Should not raise — StaleDataError must be caught gracefully.
            # Call _create_task_instances directly with a non-empty task list so the
            # test exercises the session.flush() → StaleDataError → session.rollback() path.
            dr._create_task_instances(
                dag_id=dag.dag_id,
                tasks=[TI(task=task, run_id=dr.run_id, dag_version_id=dag_version_id)],
                created_counts={"EmptyOperator": 1},
                hook_is_noop=False,
                session=session,
            )
            mock_rollback.assert_called_once()


def test_mapped_literal_verify_integrity(dag_maker, session):
    """Test that when the length of a mapped literal changes we remove extra TIs"""

    @task
    def task_2(arg2): ...

    with dag_maker(session=session):
        task_2.expand(arg2=[1, 2, 3, 4])

    dr = dag_maker.create_dagrun()

    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == "task_2", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )
    indices = session.execute(query).all()

    assert indices == [(0, None), (1, None), (2, None), (3, None)]

    # Now "change" the DAG and we should see verify_integrity REMOVE some TIs
    with dag_maker(session=session):
        task_2.expand(arg2=[1, 2])

    # Update it to use the new serialized DAG
    dr.dag = dag_maker.serialized_dag
    dag_version_id = DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id
    dr.verify_integrity(dag_version_id=dag_version_id, session=session)

    indices = session.execute(query).all()
    assert indices == [(0, None), (1, None), (2, TaskInstanceState.REMOVED), (3, TaskInstanceState.REMOVED)]


def test_mapped_literal_to_xcom_arg_verify_integrity(dag_maker, session):
    """Changing from a literal to an unresolved XComArg keeps the TIs until the XComArg resolves."""

    @task
    def task_2(arg2): ...

    with dag_maker(session=session):
        task_2.expand(arg2=[1, 2, 3, 4])

    dr = dag_maker.create_dagrun()

    with dag_maker(session=session):
        t1 = BaseOperator(task_id="task_1")
        task_2.expand(arg2=t1.output)

    dr.dag = dag_maker.serialized_dag
    dag_version_id = DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id
    dr.verify_integrity(dag_version_id=dag_version_id, session=session)

    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == "task_2", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )
    assert session.execute(query).all() == [(0, None), (1, None), (2, None), (3, None)]

    upstream = dr.get_task_instance(task_id="task_1", session=session)
    upstream.state = TaskInstanceState.SUCCESS
    push_mapped_length(upstream, [1, 2], session=session)
    decision = dr.task_instance_scheduling_decisions(session=session)

    assert sorted(ti.map_index for ti in decision.schedulable_tis if ti.task_id == "task_2") == [0, 1]
    assert session.execute(query).all() == [
        (0, None),
        (1, None),
        (2, TaskInstanceState.REMOVED),
        (3, TaskInstanceState.REMOVED),
    ]


def test_mapped_literal_length_increase_adds_additional_ti(dag_maker, session):
    """Test that when the length of mapped literal increases, additional ti is added"""

    @task
    def task_2(arg2): ...

    with dag_maker(session=session, serialized=True):
        task_2.expand(arg2=[1, 2, 3, 4])

    dr = dag_maker.create_dagrun()

    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == "task_2", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )
    indices = session.execute(query).all()
    assert sorted(indices) == [
        (0, State.NONE),
        (1, State.NONE),
        (2, State.NONE),
        (3, State.NONE),
    ]

    # Now "increase" the length of literal
    with dag_maker(session=session, serialized=True):
        task_2.expand(arg2=[1, 2, 3, 4, 5])

    dr.dag = dag_maker.serialized_dag
    # Every mapped task is revised at task_instance_scheduling_decision
    dr.task_instance_scheduling_decisions()

    indices = session.execute(query).all()
    assert sorted(indices) == [
        (0, State.NONE),
        (1, State.NONE),
        (2, State.NONE),
        (3, State.NONE),
        (4, State.NONE),
    ]


@pytest.mark.parametrize("try_number", [0, 2])
@pytest.mark.parametrize("mapped", [False, True])
def test_restoring_removed_task_allocates_attempt_once(dag_maker, session, try_number, mapped):
    with dag_maker(session=session):
        if mapped:
            BashOperator.partial(task_id="task").expand(bash_command=["true"])
        else:
            BashOperator(task_id="task", bash_command="true")
    dr = dag_maker.create_dagrun()
    ti = dr.task_instances[0]
    ti.state = TaskInstanceState.REMOVED
    ti.try_number = try_number
    old_id = ti.id
    session.flush()

    for _ in range(2):
        dr.verify_integrity(dag_version_id=ti.dag_version_id, session=session)
        session.flush()

    history = session.scalar(
        select(TaskInstance)
        .where(TaskInstance.working_set.is_(None))
        .where(TaskInstance.id == old_id)
        .execution_options(include_all_attempts=True)
    )
    current = dr.get_task_instance("task", map_index=0 if mapped else -1, session=session)
    assert current.state is None
    if try_number:
        assert current.id != old_id
        assert current.try_number == try_number + 1
        assert history.try_number == try_number
        assert history.state == TaskInstanceState.REMOVED
    else:
        assert current.id == old_id
        assert current.try_number == 0
        assert history is None

    current.task = dag_maker.serialized_dag.get_task("task")
    assert dr.schedule_tis([current], session=session) == 1
    session.refresh(current)
    assert current.try_number == try_number + 1


def test_verifying_removed_map_index_does_not_allocate_attempt(dag_maker, session):
    with dag_maker(session=session):
        BashOperator.partial(task_id="task").expand(bash_command=["true", "true"])
    dr = dag_maker.create_dagrun()
    ti = next(ti for ti in dr.task_instances if ti.region_index == 1)
    ti.try_number = 2
    ti.state = TaskInstanceState.SUCCESS
    old_id = ti.id
    session.flush()

    with dag_maker(session=session):
        BashOperator.partial(task_id="task").expand(bash_command=["true"])
    dr.dag = dag_maker.serialized_dag
    dag_version_id = DagVersion.get_latest_version(dr.dag_id, session=session).id
    for _ in range(3):
        dr.verify_integrity(dag_version_id=dag_version_id, session=session)
        session.flush()

    assert ti.state == TaskInstanceState.REMOVED
    assert ti.id == old_id
    assert ti.try_number == 2
    assert (
        session.scalar(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .where(TaskInstance.id == old_id)
            .execution_options(include_all_attempts=True)
        )
        is None
    )


def test_mapped_literal_length_reduction_adds_removed_state(dag_maker, session):
    """Test that when the length of mapped literal reduces, removed state is added"""

    @task
    def task_2(arg2): ...

    with dag_maker(session=session):
        task_2.expand(arg2=[1, 2, 3, 4])

    dr = dag_maker.create_dagrun()
    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == "task_2", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )
    indices = session.execute(query).all()
    assert sorted(indices) == [
        (0, State.NONE),
        (1, State.NONE),
        (2, State.NONE),
        (3, State.NONE),
    ]

    with dag_maker(session=session):
        task_2.expand(arg2=[1, 2])

    dr.dag = dag_maker.serialized_dag
    # Since we change the literal on the dag file itself, the dag_hash will
    # change which will have the scheduler verify the dr integrity
    dag_version_id = DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id
    dr.verify_integrity(dag_version_id=dag_version_id, session=session)

    indices = session.execute(query).all()
    assert sorted(indices) == [
        (0, State.NONE),
        (1, State.NONE),
        (2, State.REMOVED),
        (3, State.REMOVED),
    ]


def _verify_latest_version(dr, dag_maker, session):
    dr.dag = dag_maker.serialized_dag
    dag_version_id = DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id
    dr.verify_integrity(dag_version_id=dag_version_id, session=session)


def _consume_instances(dr, session):
    return session.scalars(
        select(TI).where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id, TI.task_id == "consume")
    ).all()


def test_task_no_longer_mapped_returns_unexpanded_placeholder_to_sentinel_region(dag_maker, session):
    @task
    def produce():
        return [1, 2]

    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=produce())

    dr = dag_maker.create_dagrun()
    (placeholder,) = _consume_instances(dr, session)
    assert placeholder.region_id != SENTINEL_REGION_ID

    with dag_maker(session=session):
        produce()
        consume(x=1)
    _verify_latest_version(dr, dag_maker, session)

    (placeholder,) = _consume_instances(dr, session)
    assert (placeholder.region_id, placeholder.region_index, placeholder.state) == (
        SENTINEL_REGION_ID,
        -1,
        None,
    )


def test_task_no_longer_mapped_returns_placeholder_when_the_run_is_repinned_to_the_latest_version(
    dag_maker, session
):
    @task
    def produce():
        return [1, 2]

    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=produce())

    dr = dag_maker.create_dagrun()
    with dag_maker(session=session):
        produce()
        consume(x=1)
    _update_dagrun_to_latest_version(dr.dag_id, dr.run_id, session)

    (placeholder,) = _consume_instances(dr, session)
    assert (placeholder.region_id, placeholder.region_index) == (SENTINEL_REGION_ID, -1)


def test_task_no_longer_mapped_moves_lowest_unfinished_expanded_slot_to_sentinel(dag_maker, session):
    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=[1, 2])

    dr = dag_maker.create_dagrun()
    assert {ti.state for ti in _consume_instances(dr, session)} == {None}
    region_id = _consume_instances(dr, session)[0].region_id

    with dag_maker(session=session):
        consume(x=1)
    _verify_latest_version(dr, dag_maker, session)

    assert {(ti.region_id, ti.region_index, ti.state) for ti in _consume_instances(dr, session)} == {
        (SENTINEL_REGION_ID, -1, None),
        (region_id, 1, TaskInstanceState.REMOVED),
    }


def test_task_no_longer_mapped_removes_unfinished_slots_when_a_slot_has_finished(dag_maker, session):
    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=[1, 2, 3])

    dr = dag_maker.create_dagrun()
    first, *_ = sorted(_consume_instances(dr, session), key=lambda ti: ti.region_index)
    first.state = TaskInstanceState.SUCCESS
    region_id = first.region_id
    session.flush()

    with dag_maker(session=session):
        consume(x=1)
    _verify_latest_version(dr, dag_maker, session)

    assert {(ti.region_id, ti.region_index, ti.state) for ti in _consume_instances(dr, session)} == {
        (region_id, 0, TaskInstanceState.SUCCESS),
        (region_id, 1, TaskInstanceState.REMOVED),
        (region_id, 2, TaskInstanceState.REMOVED),
    }


def test_task_no_longer_mapped_keeps_removed_slots_removed_and_plain_instance_on_the_next_pass(
    dag_maker, session
):
    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=[1, 2])

    dr = dag_maker.create_dagrun()
    with dag_maker(session=session):
        consume(x=1)
    _verify_latest_version(dr, dag_maker, session)
    _verify_latest_version(dr, dag_maker, session)

    assert {
        (ti.region_id == SENTINEL_REGION_ID, ti.region_index, ti.state)
        for ti in _consume_instances(dr, session)
    } == {
        (True, -1, None),
        (False, 1, TaskInstanceState.REMOVED),
    }


def test_task_no_longer_mapped_removes_placeholder_when_sentinel_slot_is_taken(dag_maker, session):
    @task
    def produce():
        return [1, 2]

    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=produce())

    dr = dag_maker.create_dagrun()
    (placeholder,) = _consume_instances(dr, session)
    with dag_maker(session=session):
        produce()
        consume(x=1)
    taken = TI(
        dag_maker.serialized_dag.get_task("consume"),
        run_id=dr.run_id,
        dag_version_id=placeholder.dag_version_id,
    )
    session.add(taken)
    session.flush()
    _verify_latest_version(dr, dag_maker, session)

    assert placeholder.state == TaskInstanceState.REMOVED
    assert placeholder.region_id != SENTINEL_REGION_ID
    assert (taken.region_id, taken.state) == (SENTINEL_REGION_ID, None)


def test_task_no_longer_mapped_leaves_finished_instances_in_their_region(dag_maker, session):
    @task
    def produce():
        return [1, 2]

    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=produce())

    dr = dag_maker.create_dagrun()
    (placeholder,) = _consume_instances(dr, session)
    region_id = placeholder.region_id
    placeholder.state = TaskInstanceState.SUCCESS
    session.flush()

    with dag_maker(session=session):
        produce()
        consume(x=1)
    _verify_latest_version(dr, dag_maker, session)

    assert (placeholder.region_id, placeholder.state) == (region_id, TaskInstanceState.SUCCESS)


@pytest.mark.backend("postgres", "mysql")
def test_update_dagrun_to_latest_version_waits_for_the_dagrun_lock(dag_maker, session):
    with dag_maker(serialized=True):
        EmptyOperator(task_id="task")
    dr = dag_maker.create_dagrun()
    session.commit()

    def update():
        with create_session(scoped=False) as other:
            _update_dagrun_to_latest_version(dr.dag_id, dr.run_id, other)

    with ThreadPoolExecutor(max_workers=1) as pool, create_session(scoped=False) as locker:
        locker.scalar(select(DagRun.id).where(DagRun.id == dr.id).with_for_update())
        future = pool.submit(update)
        with pytest.raises(TimeoutError):
            future.result(timeout=2)
        locker.rollback()
        future.result(timeout=60)


def test_create_tasks_called_twice_reuses_the_region_of_each_mapped_task(dag_maker, session):
    @task
    def consume(x): ...

    with dag_maker(session=session):
        consume.expand(x=[1, 2])

    dr = dag_maker.create_dagrun()
    mapped = dr.dag.get_task("consume")

    def creator(task, indexes, region_id):
        return [region_id]

    first = list(dr._create_tasks([mapped], creator, session=session))
    second = list(dr._create_tasks([mapped], creator, session=session))

    assert first == second
    assert (
        session.scalar(
            select(func.count())
            .select_from(DynamicRegion)
            .where(DynamicRegion.dag_id == dr.dag_id, DynamicRegion.node_id == "consume")
        )
        == 1
    )


def test_mapped_length_increase_at_runtime_adds_additional_tis(dag_maker, session):
    """Test that when the length of mapped literal increases at runtime, additional ti is added"""
    # Variable.set(key="arg1", value=[1, 2, 3])

    @task
    def task_1():
        # Behave as if we did this
        # return Variable.get("arg1", deserialize_json=True)
        ...

    with dag_maker(session=session) as dag:

        @task
        def task_2(arg2): ...

        task_2.expand(arg2=task_1())

    dr: DagRun = dag_maker.create_dagrun()
    ti = dr.get_task_instance(task_id="task_1", session=session)
    assert ti
    ti.state = TaskInstanceState.SUCCESS
    # Behave as if TI ran after: Variable.set(key="arg1", value=[1, 2, 3])
    push_mapped_length(ti, [1, 2, 3], session=session)
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    indices = [(ti.task_id, ti.map_index) for ti in decision.schedulable_tis]
    assert indices == [("task_2", 0), ("task_2", 1), ("task_2", 2)]

    # Now "clear" and "increase" the length of literal
    dag.clear()

    # "Run" the first task again to get the new lengths
    ti = dr.get_task_instance(task_id="task_1", session=session)
    assert ti
    # Behave as if we did and re-ran the task: Variable.set(key="arg1", value=[1, 2, 3, 4])
    push_mapped_length(ti, [1, 2, 3, 4], session=session)
    ti.state = TaskInstanceState.SUCCESS
    session.flush()

    # this would be called by the localtask job
    decision = dr.task_instance_scheduling_decisions(session=session)
    indices = [(ti.task_id, ti.state, ti.map_index) for ti in decision.schedulable_tis]
    assert sorted(indices) == [
        ("task_2", None, 0),
        ("task_2", None, 1),
        ("task_2", None, 2),
        ("task_2", None, 3),
    ]


def test_mapped_literal_length_reduction_at_runtime_adds_removed_state(dag_maker, session):
    """
    Test that when the length of mapped literal reduces at runtime, the missing task instances
    are marked as removed
    """

    @task
    def task_1():
        # return Variable.get("arg1", deserialize_json=True)
        ...

    with dag_maker(session=session) as dag:

        @task
        def task_2(arg2): ...

        task_2.expand(arg2=task_1())

    dr: DagRun = dag_maker.create_dagrun()
    ti = dr.get_task_instance(task_id="task_1", session=session)
    assert ti
    ti.state = TaskInstanceState.SUCCESS
    # Behave as if TI ran after: Variable.set(key="arg1", value=[1, 2, 3])
    push_mapped_length(ti, [1, 2, 3], session=session)
    session.flush()

    dr.task_instance_scheduling_decisions(session=session)
    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == "task_2", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )
    indices = session.execute(query).all()
    assert indices == [(0, None), (1, None), (2, None)]

    # Now "clear" and "reduce" the length of literal
    dag.clear()

    # "Run" the first task again to get the new lengths
    ti = dr.get_task_instance(task_id="task_1", session=session)
    assert ti
    # Behave as if we did and re-ran the task: Variable.set(key="arg1", value=[1, 2])
    push_mapped_length(ti, [1, 2], session=session)
    ti.state = TaskInstanceState.SUCCESS
    session.flush()
    dag_version_id = DagVersion.get_latest_version(dag.dag_id, session=session).id
    dr.verify_integrity(dag_version_id=dag_version_id, session=session)
    indices = session.execute(query).all()
    assert sorted(indices) == [
        (0, State.NONE),
        (1, State.NONE),
        (2, TaskInstanceState.REMOVED),
    ]


def test_mapped_literal_faulty_state_in_db(dag_maker, session):
    """
    This test tries to recreate a faulty state in the database and checks if we can recover from it.
    The state that happens is that there exists mapped task instances and the unmapped task instance.
    So we have instances with map_index [-1, 0, 1]. The -1 task instances should be removed in this case.
    """
    with dag_maker(session=session) as dag:

        @task
        def task_1():
            return [1, 2]

        @task
        def task_2(arg2): ...

        task_2.expand(arg2=task_1())

    dr = dag_maker.create_dagrun()
    ti = dr.get_task_instance(task_id="task_1")
    run_task_instance(ti, dag_maker.dag.get_task("task_1"))
    decision = dr.task_instance_scheduling_decisions()
    assert len(decision.schedulable_tis) == 2

    # We insert a faulty record
    placeholder = create_task_instance(
        task=dag.get_task("task_2"), run_id=dr.run_id, dag_version_id=ti.dag_version_id
    )
    placeholder.region_id = decision.schedulable_tis[0].region_id
    session.add(placeholder)
    session.flush()

    decision = dr.task_instance_scheduling_decisions()
    assert len(decision.schedulable_tis) == 2


def test_verify_integrity_resolves_xcom_mapped_task_without_pinned_dag_version(dag_maker, session):
    with dag_maker(session=session) as dag:

        @task
        def task_1():
            return [1, 2, 3]

        @task
        def task_2(arg2): ...

        task_2.expand(arg2=task_1())

    dr = dag_maker.create_dagrun()
    upstream = dr.get_task_instance(task_id="task_1", session=session)
    upstream.state = TaskInstanceState.SUCCESS
    push_mapped_length(upstream, [1, 2, 3], session=session)
    session.flush()
    dr.task_instance_scheduling_decisions(session=session)
    dag_version_id = DagVersion.get_latest_version(dag.dag_id, session=session).id
    session.execute(update(TI).where(TI.run_id == dr.run_id).values(dag_version_id=None))
    dr.created_dag_version_id = None
    session.flush()
    session.expire_all()

    dr.verify_integrity(dag_version_id=dag_version_id, session=session)

    indices = session.execute(
        select(TI.map_index, TI.state).where(TI.task_id == "task_2", TI.run_id == dr.run_id)
    ).all()
    assert sorted(indices) == [(0, State.NONE), (1, State.NONE), (2, State.NONE)]


def test_calls_to_verify_integrity_with_mapped_task_zero_length_at_runtime(dag_maker, session, caplog):
    """
    Test zero length reduction in mapped task at runtime with calls to dagrun.verify_integrity
    """
    import logging

    with dag_maker(session=session) as dag:

        @task
        def task_1():
            # return Variable.get("arg1", deserialize_json=True)
            ...

        @task
        def task_2(arg2): ...

        task_2.expand(arg2=task_1())

    dr: DagRun = dag_maker.create_dagrun()
    ti = dr.get_task_instance(task_id="task_1", session=session)
    assert ti
    # "Run" task_1
    ti.state = TaskInstanceState.SUCCESS
    # Behave as if TI ran after: Variable.set(key="arg1", value=[1, 2, 3])
    push_mapped_length(ti, [1, 2, 3], session=session)
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    ti_2 = decision.schedulable_tis[0]
    assert ti_2

    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == "task_2", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )
    indices = session.execute(query).all()
    assert sorted(indices) == [(0, State.NONE), (1, State.NONE), (2, State.NONE)]

    # Now "clear" and "reduce" the length to empty list
    dag.clear()
    # We don't execute task anymore, but this is what we are
    # simulating happened:
    # Variable.set(key="arg1", value=[])
    push_mapped_length(ti, [], session=session)
    session.flush()

    # Run the first task again to get the new lengths
    with caplog.at_level(logging.DEBUG):
        # Run verify_integrity as a whole and assert the tasks were removed
        dag_version = DagVersion.get_latest_version(dag.dag_id)
        dr.verify_integrity(dag_version_id=dag_version.id, session=session)
    indices = session.execute(query).all()
    assert indices == [
        (0, TaskInstanceState.REMOVED),
        (1, TaskInstanceState.REMOVED),
        (2, TaskInstanceState.REMOVED),
    ]


def test_mapped_mixed_literal_not_expanded_at_create(dag_maker, session):
    literal = [1, 2, 3, 4]
    with dag_maker(session=session):
        task = BaseOperator(task_id="task_1")
        mapped = MockOperator.partial(task_id="task_2").expand(arg1=literal, arg2=task.output)

    dr = dag_maker.create_dagrun()
    query = (
        select(TI.map_index, TI.state)
        .where(TI.task_id == mapped.task_id, TI.dag_id == mapped.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    )

    assert session.execute(query).all() == [(-1, None)]

    # Verify_integrity shouldn't change the result now that the TIs exist
    dag_version_id = DagVersion.get_latest_version(dag_id=dr.dag_id, session=session).id
    dr.verify_integrity(dag_version_id=dag_version_id, session=session)
    assert session.execute(query).all() == [(-1, None)]


def test_mapped_task_group_expands_at_create(dag_maker, session):
    literal = [[1, 2], [3, 4]]

    with dag_maker(session=session):

        @task_group
        def tg(x):
            # Normal operator in mapped task group, expands to 2 tis.
            MockOperator(task_id="t1")
            # Mapped operator expands *again* against mapped task group arguments to 4 tis.
            with pytest.raises(NotImplementedError) as ctx:
                MockOperator.partial(task_id="t2").expand(arg1=literal)
            assert str(ctx.value) == "operator expansion in an expanded task group is not yet supported"
            # Normal operator referencing mapped task group arguments does not further expand, only 2 tis.
            MockOperator(task_id="t3", arg1=x)
            # It can expand *again* (since each item in x is a list) but this is not done at parse time.
            with pytest.raises(NotImplementedError) as ctx:
                MockOperator.partial(task_id="t4").expand(arg1=x)
            assert str(ctx.value) == "operator expansion in an expanded task group is not yet supported"

        tg.expand(x=literal)

    dr = dag_maker.create_dagrun()
    query = (
        select(TI.task_id, TI.map_index, TI.state)
        .where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.task_id, TI.map_index)
    )
    assert session.execute(query).all() == [
        ("tg.t1", 0, None),
        ("tg.t1", 1, None),
        # ("tg.t2", 0, None),
        # ("tg.t2", 1, None),
        # ("tg.t2", 2, None),
        # ("tg.t2", 3, None),
        ("tg.t3", 0, None),
        ("tg.t3", 1, None),
        # ("tg.t4", -1, None),
    ]


def test_mapped_task_group_empty_operator(dag_maker, session):
    """
    Test that dynamic task inside a dynamic task group only marks
    the corresponding downstream EmptyOperator as success.
    """
    literal = [1, 2, 3]

    with dag_maker(session=session) as dag:

        @task_group
        def tg(x):
            @task
            def t1(x):
                return x

            t2 = EmptyOperator(task_id="t2")

            @task
            def t3(x):
                return x

            t1(x) >> t2 >> t3(x)

        tg.expand(x=literal)

    dr = dag_maker.create_dagrun()

    t2_task = dag.get_task("tg.t2")
    region_id = session.scalar(
        select(DynamicRegion.id).where(
            DynamicRegion.dag_id == dr.dag_id,
            DynamicRegion.run_id == dr.run_id,
            DynamicRegion.node_id == "tg.t2",
        )
    )
    t2_0 = dr.get_task_instance(task_id="tg.t2", map_index=0, region_id=region_id)
    t2_0.refresh_from_task(t2_task)
    assert t2_0.state is None

    t2_1 = dr.get_task_instance(task_id="tg.t2", map_index=1, region_id=region_id)
    t2_1.refresh_from_task(t2_task)
    assert t2_1.state is None

    dr.schedule_tis([t2_0])

    t2_0 = dr.get_task_instance(task_id="tg.t2", map_index=0, region_id=region_id)
    assert t2_0.state == TaskInstanceState.SUCCESS

    t2_1 = dr.get_task_instance(task_id="tg.t2", map_index=1, region_id=region_id)
    assert t2_1.state is None


def test_ti_scheduling_mapped_zero_length(dag_maker, session):
    with dag_maker(session=session):
        task = BaseOperator(task_id="task_1")
        mapped = MockOperator.partial(task_id="task_2").expand(arg2=task.output)

    dr: DagRun = dag_maker.create_dagrun()
    ti1, ti2 = sorted(dr.task_instances, key=lambda ti: ti.task_id)
    ti1.state = TaskInstanceState.SUCCESS
    push_mapped_length(ti1, [], session=session)
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)

    # The finished_tis list contains both FinishedTI and TaskInstance types,
    # so compare by content rather than identity.
    #
    # ti1 finished execution (before the decision - FinishedTI). ti2 goes directly to finished state
    # (during the decision - TaskInstance) because it's expanded against a zero-length XCom.
    assert [(ti.task_id, ti.state) for ti in decision.finished_tis] == [
        (ti1.task_id, TaskInstanceState.SUCCESS),
        (ti2.task_id, TaskInstanceState.SKIPPED),
    ]

    indices = session.execute(
        select(TI.map_index, TI.state)
        .where(TI.task_id == mapped.task_id, TI.dag_id == mapped.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    ).all()

    assert indices == [(-1, TaskInstanceState.SKIPPED)]


@pytest.mark.parametrize("trigger_rule", [TriggerRule.ALL_DONE, TriggerRule.ALL_SUCCESS])
def test_mapped_task_upstream_failed(dag_maker, session, trigger_rule):
    from airflow.providers.standard.operators.python import PythonOperator

    with dag_maker(session=session) as dag:

        @dag.task
        def make_list():
            return [f'echo "{a!r}"' for a in [1, 2, {"a": "b"}]]

        def consumer(*args):
            print(repr(args))

        PythonOperator.partial(
            task_id="consumer",
            trigger_rule=trigger_rule,
            python_callable=consumer,
        ).expand(op_args=make_list())

    dr = dag_maker.create_dagrun()
    _, make_list_ti = sorted(dr.task_instances, key=lambda ti: ti.task_id)
    make_list_ti.state = TaskInstanceState.FAILED
    session.flush()

    tis, _ = dr.update_state(execute_callbacks=False, session=session)
    assert tis == []
    tis = sorted(dr.task_instances, key=lambda ti: ti.task_id)

    assert sorted((ti.task_id, ti.map_index, ti.state) for ti in tis) == [
        ("consumer", -1, TaskInstanceState.UPSTREAM_FAILED),
        ("make_list", -1, TaskInstanceState.FAILED),
    ]
    # Bug/possible source of optimization: The DR isn't marked as failed until
    # in the loop that marks the last task as UPSTREAM_FAILED
    tis, _ = dr.update_state(execute_callbacks=False, session=session)
    assert tis == []
    assert dr.state == DagRunState.FAILED


def test_mapped_task_all_finish_before_downstream(dag_maker, session):
    with dag_maker(session=session) as dag:

        @dag.task
        def make_list():
            return [1, 2]

        @dag.task
        def double(value):
            return value * 2

        @dag.task
        def consumer(value):
            ...
            # result = list(value)

        consumer(value=double.expand(value=make_list()))

    dr: DagRun = dag_maker.create_dagrun()

    def _task_ids(tis):
        return [ti.task_id for ti in tis]

    # The first task is always make_list.
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == ["make_list"]

    # After make_list is run, double is expanded.
    ti = decision.schedulable_tis[0]
    ti.state = TaskInstanceState.SUCCESS
    push_mapped_length(ti, [1, 2], session=session)
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == ["double", "double"]

    # Running just one of the mapped tis does not make downstream schedulable.
    ti = decision.schedulable_tis[0]
    ti.state = TaskInstanceState.SUCCESS
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == ["double"]

    # Downstream is scheduleable after all mapped tis are run.
    ti = decision.schedulable_tis[0]
    ti.state = TaskInstanceState.SUCCESS
    session.flush()
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == ["consumer"]


def test_schedule_tis_map_index(dag_maker, session):
    with dag_maker(session=session, dag_id="test"):
        task = BaseOperator(task_id="task_1")

    dr = DagRun(dag_id="test", run_id="test", run_type=DagRunType.MANUAL)
    dag_version = DagVersion.get_latest_version(dag_id=dr.dag_id)
    ti0 = create_task_instance(
        task=task,
        run_id=dr.run_id,
        map_index=0,
        state=TaskInstanceState.SUCCESS,
        dag_version_id=dag_version.id,
    )
    ti1 = create_task_instance(
        task=task,
        run_id=dr.run_id,
        map_index=1,
        state=None,
        dag_version_id=dag_version.id,
    )
    ti2 = create_task_instance(
        task=task,
        run_id=dr.run_id,
        map_index=2,
        state=TaskInstanceState.SUCCESS,
        dag_version_id=dag_version.id,
    )
    session.add_all((dr, ti0, ti1, ti2))
    session.flush()

    assert dr.schedule_tis((ti1,), session=session) == 1

    session.refresh(ti0)
    session.refresh(ti1)
    session.refresh(ti2)
    assert ti0.state == TaskInstanceState.SUCCESS
    assert ti1.state == TaskInstanceState.SCHEDULED
    assert ti2.state == TaskInstanceState.SUCCESS


def test_schedule_tis_does_not_increment_try_number_if_ti_already_queued_by_other_scheduler(
    dag_maker, session
):
    with dag_maker(session=session) as dag:
        BashOperator(task_id="task", bash_command="echo 1")

    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task", session=session)
    assert ti is not None
    ti.refresh_from_task(dag.get_task("task"))
    assert ti.state is None

    # The stale scheduler picks try 1.
    ti.try_number = 1
    session.flush()
    session.commit()

    # Another scheduler already queued the TI in DB (same try).
    with create_session() as other_session:
        filter_for_tis = TI.filter_for_tis([ti])
        assert filter_for_tis is not None
        other_session.execute(
            update(TI)
            .where(filter_for_tis)
            .values(
                state=TaskInstanceState.QUEUED,
                try_number=1,
            )
            .execution_options(synchronize_session=False)
        )

    # This stale scheduler still has a stale TI object; schedule_tis must be a no-op.
    assert dr.schedule_tis((ti,), session=session) == 0

    refreshed_ti = session.scalar(
        select(TI).where(
            TI.dag_id == ti.dag_id,
            TI.task_id == ti.task_id,
            TI.run_id == ti.run_id,
            TI.map_index == ti.map_index,
        )
    )
    assert refreshed_ti.state == TaskInstanceState.QUEUED
    assert refreshed_ti.try_number == 1


def test_schedule_tis_empty_operator_clears_retry_policy_columns(dag_maker, session):
    """The EmptyOperator UPDATE allocates an attempt too, so it must clear like the other one."""
    with dag_maker(session=session) as dag:
        EmptyOperator(task_id="empty_task")

    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("empty_task", session=session)
    ti.refresh_from_task(dag.get_task("empty_task"))
    ti.state = TaskInstanceState.UP_FOR_RETRY
    ti.retry_reason = "rate limit"
    ti.retry_delay_override = 300.0
    session.commit()
    ti_id = ti.id

    dr.schedule_tis((ti,), session=session)
    session.flush()
    session.expire_all()

    scheduled = session.get(TI, ti_id)
    assert scheduled.state == TaskInstanceState.SUCCESS
    assert scheduled.retry_reason is None
    assert scheduled.retry_delay_override is None


def test_schedule_tis_empty_operator_does_not_short_circuit_if_ti_already_queued(dag_maker, session):
    with dag_maker(session=session) as dag:
        EmptyOperator(task_id="empty_task")

    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("empty_task", session=session)
    ti.refresh_from_task(dag.get_task("empty_task"))
    assert ti.state is None

    # Stale scheduler picks TI
    ti.try_number = 1
    session.flush()
    session.commit()

    # Another scheduler already queued it.
    with create_session() as other_session:
        filter_for_tis = TI.filter_for_tis([ti])
        assert filter_for_tis is not None
        other_session.execute(
            update(TI)
            .where(filter_for_tis)
            .values(
                state=TaskInstanceState.QUEUED,
                try_number=1,
            )
            .execution_options(synchronize_session=False)
        )

    # no shortcircuit
    assert dr.schedule_tis((ti,), session=session) == 0

    refreshed_ti = session.scalar(
        select(TI).where(
            TI.dag_id == ti.dag_id,
            TI.task_id == ti.task_id,
            TI.run_id == ti.run_id,
            TI.map_index == ti.map_index,
        )
    )
    assert refreshed_ti is not None
    assert refreshed_ti.state == TaskInstanceState.QUEUED
    assert refreshed_ti.try_number == 1


@pytest.mark.parametrize("state", [None, TaskInstanceState.UP_FOR_RETRY, TaskInstanceState.UP_FOR_RESCHEDULE])
@pytest.mark.parametrize("try_number", [1, 3])
def test_schedule_tis_preserves_allocated_attempt(dag_maker, session, state, try_number):
    with dag_maker(session=session) as dag:
        BashOperator(task_id="task", bash_command="echo 1")
    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task", session=session)
    ti.refresh_from_task(dag.get_task("task"))
    ti.state = state
    ti.try_number = try_number
    ti.retry_reason = "rate limit"
    ti.retry_delay_override = 300.0
    session.commit()
    ti_id = ti.id

    assert dr.schedule_tis((ti,), session=session) == 1
    session.flush()
    session.expire_all()

    scheduled = session.get(TI, ti_id)
    assert scheduled.try_number == try_number
    # The finished try keeps these in task_instance_history; the new one must not inherit them.
    assert scheduled.retry_reason is None
    assert scheduled.retry_delay_override is None


def test_schedule_tis_up_for_reschedule_does_not_increment_try_number(dag_maker, session):
    with dag_maker(session=session) as dag:
        BashOperator(task_id="task", bash_command="echo 1")

    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task", session=session)
    ti.refresh_from_task(dag.get_task("task"))

    ti.state = TaskInstanceState.UP_FOR_RESCHEDULE
    ti.try_number = 3
    session.commit()

    assert dr.schedule_tis((ti,), session=session) == 1
    session.commit()

    # schedule_tis uses synchronize_session=False, so the session may still hold a stale instance.
    # Expire the identity map so the SELECT reflects the DB row.
    session.expire_all()
    refreshed_ti = session.scalar(
        select(TI).where(
            TI.dag_id == ti.dag_id,
            TI.task_id == ti.task_id,
            TI.run_id == ti.run_id,
            TI.map_index == ti.map_index,
        )
    )
    assert refreshed_ti.state == TaskInstanceState.SCHEDULED
    assert refreshed_ti.try_number == 3


@pytest.mark.mock_plugin_manager(plugins=[TestPriorityWeightStrategyPlugin])
def test_schedule_tis_refreshes_task_instance_only_on_retry(dag_maker, session):
    with dag_maker(session=session) as dag:
        for task_id in ("first_attempt", "retry", "reschedule"):
            BashOperator(task_id=task_id, bash_command="echo 1", weight_rule=DecreasingPriorityStrategy())

    dr = dag_maker.create_dagrun(session=session)
    tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
    for task_id, state, try_number in (
        ("first_attempt", None, 0),
        ("retry", TaskInstanceState.UP_FOR_RETRY, 2),
        ("reschedule", TaskInstanceState.UP_FOR_RESCHEDULE, 3),
    ):
        tis[task_id].refresh_from_task(dag.get_task(task_id))
        tis[task_id].state = state
        tis[task_id].try_number = try_number
    session.commit()

    hook_calls = []

    def route_to_retry_queue(task_instance, dag_run=None):
        hook_calls.append((task_instance.task_id, task_instance.try_number, dag_run))
        task_instance.queue = "retry_queue"

    with _registered_mutation_hook(route_to_retry_queue):
        assert dr.schedule_tis(tis.values(), session=session) == 3
    session.commit()

    assert hook_calls == [("retry", 2, dr)]
    session.expire_all()
    retry_ti = dr.get_task_instance("retry", session=session)
    assert retry_ti.state == TaskInstanceState.SCHEDULED
    assert retry_ti.try_number == 2
    assert retry_ti.queue == "retry_queue"
    assert retry_ti.priority_weight == 2


def test_schedule_tis_refreshes_a_retry_that_defers_from_trigger(dag_maker, session):
    with dag_maker(session=session):
        task = MockOperator(task_id="task")
        task.start_from_trigger = True
        task.start_trigger_args = StartTriggerArgs(
            trigger_cls="airflow.triggers.testing.SuccessTrigger",
            next_method="execute_complete",
        )

    dr = dag_maker.create_dagrun(session=session)
    ti = dag_maker.create_ti("task", dag_run=dr)
    ti.state = TaskInstanceState.UP_FOR_RETRY
    ti.try_number = 2
    session.commit()

    hook_calls = []

    def route_to_retry_queue(task_instance, dag_run=None):
        hook_calls.append((task_instance.task_id, task_instance.try_number))
        task_instance.queue = "retry_queue"

    with _registered_mutation_hook(route_to_retry_queue):
        dr.schedule_tis((ti,), session=session)
    session.commit()

    assert hook_calls == [("task", 2)]
    session.expire_all()
    assert (ti.state, ti.queue) == (TaskInstanceState.DEFERRED, "retry_queue")


def test_schedule_tis_empty_operator_is_noop_if_ti_already_running(dag_maker, session):
    with dag_maker(session=session) as dag:
        EmptyOperator(task_id="empty_task")

    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("empty_task", session=session)
    ti.refresh_from_task(dag.get_task("empty_task"))

    ti.try_number = 3
    session.commit()

    with create_session() as other_session:
        filter_for_tis = TI.filter_for_tis([ti])
        assert filter_for_tis is not None
        other_session.execute(
            update(TI)
            .where(filter_for_tis)
            .values(
                state=TaskInstanceState.RUNNING,
                try_number=3,
            )
            .execution_options(synchronize_session=False)
        )

    assert dr.schedule_tis((ti,), session=session) == 0

    refreshed_ti = session.scalar(
        select(TI).where(
            TI.dag_id == ti.dag_id,
            TI.task_id == ti.task_id,
            TI.run_id == ti.run_id,
            TI.map_index == ti.map_index,
        )
    )
    assert refreshed_ti.state == TaskInstanceState.RUNNING
    assert refreshed_ti.try_number == 3


def test_schedule_tis_only_one_scheduler_update_succeeds_when_competing(dag_maker, session):
    with dag_maker(session=session) as dag:
        BashOperator(task_id="task", bash_command="echo 1")

    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task", session=session)
    ti.refresh_from_task(dag.get_task("task"))
    assert ti.state is None

    ti.try_number = 0
    session.commit()

    # Scheduler B loads TI *before* Scheduler A commits — both see state=None.
    with create_session() as scheduler_b_session:
        ti_b = scheduler_b_session.scalar(
            select(TI).where(
                TI.dag_id == ti.dag_id,
                TI.task_id == ti.task_id,
                TI.run_id == ti.run_id,
                TI.map_index == ti.map_index,
            )
        )
        assert ti_b is not None
        assert ti_b.state is None

        # Scheduler A schedules first.
        assert dr.schedule_tis((ti,), session=session) == 1
        session.commit()

        # Scheduler B tries with its stale TI object; should be a no-op.
        assert dr.schedule_tis((ti_b,), session=scheduler_b_session) == 0

    session.expire_all()
    refreshed_ti = session.scalar(
        select(TI).where(
            TI.dag_id == ti.dag_id,
            TI.task_id == ti.task_id,
            TI.run_id == ti.run_id,
            TI.map_index == ti.map_index,
        )
    )
    assert refreshed_ti.state == TaskInstanceState.SCHEDULED
    assert refreshed_ti.try_number == 1


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("state", [None, TaskInstanceState.UP_FOR_RETRY])
def test_schedule_tis_start_trigger(dag_maker, session, state):
    """
    Test that an operator with start_trigger_args set can be directly deferred during scheduling.
    """

    class TestOperator(BaseOperator):
        start_trigger_args = StartTriggerArgs(
            trigger_cls="airflow.triggers.testing.SuccessTrigger",
            trigger_kwargs=None,
            next_method="execute_complete",
            timeout=None,
        )
        start_from_trigger = True

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.start_trigger_args.trigger_kwargs = {}

        def execute_complete(self):
            pass

    with dag_maker(session=session):
        TestOperator(task_id="test_task")

    dr: DagRun = dag_maker.create_dagrun()
    ti = dr.get_task_instance("test_task")
    assert ti.state is None

    ti.task = dr.dag.get_task("test_task")
    ti.state = state
    ti.retry_reason = "rate limit"
    ti.retry_delay_override = 300.0
    dr.schedule_tis((ti,), session=session)
    assert ti.state == TaskInstanceState.DEFERRED
    # This path defers before the UPDATE in schedule_tis, so defer_task() has to clear.
    assert ti.retry_reason is None
    assert ti.retry_delay_override is None


@pytest.mark.need_serialized_dag
def test_schedule_tis_start_trigger_next_kwargs_round_trip(dag_maker, session):
    """next_kwargs with encoded values (timedelta) must survive the defer_task round-trip."""
    import datetime

    from airflow.sdk.serde import deserialize

    class TestOperator(BaseOperator):
        start_trigger_args = StartTriggerArgs(
            trigger_cls="airflow.triggers.testing.SuccessTrigger",
            trigger_kwargs={},
            next_method="execute_complete",
            next_kwargs={"delay": datetime.timedelta(seconds=30)},
            timeout=None,
        )
        start_from_trigger = True

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)

        def execute_complete(self):
            pass

    with dag_maker(session=session):
        TestOperator(task_id="test_task")

    dr: DagRun = dag_maker.create_dagrun()
    ti = dr.get_task_instance("test_task")
    ti.task = dr.dag.get_task("test_task")
    dr.schedule_tis((ti,), session=session)

    assert ti.state == TaskInstanceState.DEFERRED
    assert deserialize(ti.next_kwargs) == {"delay": datetime.timedelta(seconds=30)}


@pytest.mark.need_serialized_dag
def test_schedule_tis_start_trigger_kwargs_e2e(dag_maker, session):
    """
    End to end test of scheduler defer_task with non-trivial trigger_kwargs (timedelta) ->
    Trigger row -> Trigger.kwargs returns correct Python objects.

    Covers the path: BaseSerialization encodes trigger_kwargs with Encoding enum keys,
    defer_task passes them to Trigger as kwargs which calls encrypt_kwargs -> _stringify_encoding_keys
    -> serde.serialize -> stores them.

    On reading, serde.deserialize + _convert must reconstruct the original values.
    """
    import datetime

    class TestOperator(BaseOperator):
        start_trigger_args = StartTriggerArgs(
            trigger_cls="airflow.triggers.testing.SuccessTrigger",
            trigger_kwargs={"delta": datetime.timedelta(seconds=2)},
            next_method="execute_complete",
            next_kwargs=None,
            timeout=None,
        )
        start_from_trigger = True

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)

        def execute_complete(self):
            pass

    with dag_maker(session=session):
        TestOperator(task_id="test_task")

    dr: DagRun = dag_maker.create_dagrun()
    ti = dr.get_task_instance("test_task")
    ti.task = dr.dag.get_task("test_task")
    dr.schedule_tis((ti,), session=session)

    assert ti.state == TaskInstanceState.DEFERRED

    trigger_row = session.get(Trigger, ti.trigger_id)
    assert trigger_row is not None
    # trigger_kwargs must round-trip correctly through encrypt_kwargs → _decrypt_kwargs
    assert trigger_row.kwargs == {"delta": datetime.timedelta(seconds=2)}


def test_schedule_tis_empty_operator_try_number(dag_maker, session: Session):
    """
    When empty operator is not actually run, then we need to increment the try_number,
    since ordinarily it's incremented when scheduled, but empty operator is generally not scheduled.
    """
    with dag_maker(session=session):
        BashOperator(task_id="real_task", bash_command="echo 1")
        EmptyOperator(task_id="empty_task")

    dr: DagRun = dag_maker.create_dagrun(session=session)
    session.commit()
    tis = dr.task_instances
    dr.schedule_tis(tis, session=session)
    session.commit()
    session.expunge_all()
    tis = dr.get_task_instances(session=session)
    real_ti = next(x for x in tis if x.task_id == "real_task")
    empty_ti = next(x for x in tis if x.task_id == "empty_task")
    assert real_ti.try_number == 1
    assert empty_ti.try_number == 1


def test_schedule_tis_try_number_mismatch_logs_warning(dag_maker, session: Session, monkeypatch):
    with dag_maker(session=session):
        BaseOperator(task_id="task_1")

    dr: DagRun = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task_1", session=session)
    assert ti is not None

    original_execute = session.execute

    class _FakeSelectResult:
        def all(self):
            return [(ti.id, ti.try_number + 2, TaskInstanceState.SCHEDULED)]

    def execute_with_mismatch(statement, *args, **kwargs):
        if getattr(statement, "is_select", False):
            return _FakeSelectResult()
        return original_execute(statement, *args, **kwargs)

    monkeypatch.setattr(session, "execute", execute_with_mismatch)

    with (
        mock.patch.object(dr.log, "isEnabledFor", return_value=True),
        mock.patch.object(dr.log, "warning") as warning_mock,
    ):
        dr.schedule_tis((ti,), session=session)

    assert any(
        "schedule_tis: try_number mismatch after scheduling" in call.args[0]
        for call in warning_mock.call_args_list
    )


def test_schedule_tis_try_number_match_has_no_warning(dag_maker, session: Session):
    with dag_maker(session=session):
        BaseOperator(task_id="task_1")

    dr: DagRun = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task_1", session=session)
    assert ti is not None

    with (
        mock.patch.object(dr.log, "isEnabledFor", return_value=True),
        mock.patch.object(dr.log, "warning") as warning_mock,
    ):
        dr.schedule_tis((ti,), session=session)

    assert all(
        "schedule_tis: try_number mismatch after scheduling" not in call.args[0]
        for call in warning_mock.call_args_list
    )


def test_schedule_tis_try_number_check_is_debug_only(dag_maker, session: Session, monkeypatch):
    with dag_maker(session=session):
        BaseOperator(task_id="task_1")

    dr: DagRun = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("task_1", session=session)
    assert ti is not None

    original_execute = session.execute
    select_calls = 0

    def execute_with_counter(statement, *args, **kwargs):
        nonlocal select_calls
        if getattr(statement, "is_select", False):
            select_calls += 1
        return original_execute(statement, *args, **kwargs)

    monkeypatch.setattr(session, "execute", execute_with_counter)

    with mock.patch.object(dr.log, "isEnabledFor", return_value=False):
        dr.schedule_tis((ti,), session=session)

    assert select_calls == 0


@pytest.mark.xfail(reason="We can't keep this behaviour with remote workers where scheduler can't reach xcom")
def test_schedule_tis_start_trigger_through_expand(dag_maker, session):
    """
    Test that an operator with start_trigger_args set can be directly deferred during scheduling.
    """

    class TestOperator(BaseOperator):
        start_trigger_args = StartTriggerArgs(
            trigger_cls="airflow.triggers.testing.SuccessTrigger",
            trigger_kwargs={},
            next_method="execute_complete",
            timeout=None,
        )
        start_from_trigger = False

        def __init__(self, *args, start_from_trigger: bool = False, **kwargs):
            super().__init__(*args, **kwargs)
            self.start_from_trigger = start_from_trigger

        def execute_complete(self):
            pass

    with dag_maker(session=session):
        TestOperator.partial(task_id="test_task").expand(start_from_trigger=[True, False])

    dr: DagRun = dag_maker.create_dagrun()

    dr.schedule_tis(dr.task_instances, session=session)
    tis = [(ti.state, ti.map_index) for ti in dr.task_instances]
    assert tis[0] == (TaskInstanceState.DEFERRED, 0)
    assert tis[1] == (None, 1)


def test_mapped_expand_kwargs(dag_maker):
    with dag_maker():

        @task
        def task_0():
            return {"arg1": "a", "arg2": "b"}

        @task
        def task_1(args_0):
            return [args_0, {"arg1": "y"}, {"arg2": "z"}]

        args_0 = task_0()
        args_list = task_1(args_0=args_0)

        MockOperator.partial(task_id="task_2").expand_kwargs(args_list)
        MockOperator.partial(task_id="task_3").expand_kwargs(
            [{"arg1": "a", "arg2": "b"}, {"arg1": "y"}, {"arg2": "z"}],
        )
        MockOperator.partial(task_id="task_4").expand_kwargs([args_0, {"arg1": "y"}, {"arg2": "z"}])

    dr: DagRun = dag_maker.create_dagrun()
    tis = {(ti.task_id, ti.map_index): ti for ti in dr.task_instances}

    # task_2 is not expanded yet since it relies on one single XCom input.
    # task_3 and task_4 received a pure literal and can expanded right away.
    # task_4 relies on an XCom input in the list, but can also be expanded.
    assert sorted(map_index for (task_id, map_index) in tis if task_id == "task_2") == [-1]
    assert sorted(map_index for (task_id, map_index) in tis if task_id == "task_3") == [0, 1, 2]
    assert sorted(map_index for (task_id, map_index) in tis if task_id == "task_4") == [0, 1, 2]

    run_task_instance(tis[("task_0", -1)], args_0.operator)
    run_task_instance(tis[("task_1", -1)], args_list.operator)

    # With the upstreams available, everything should get expanded now.
    decision = dr.task_instance_scheduling_decisions()
    assert {(ti.task_id, ti.map_index): ti.state for ti in decision.schedulable_tis} == {
        ("task_2", 0): None,
        ("task_2", 1): None,
        ("task_2", 2): None,
        ("task_3", 0): None,
        ("task_3", 1): None,
        ("task_3", 2): None,
        ("task_4", 0): None,
        ("task_4", 1): None,
        ("task_4", 2): None,
    }


def test_mapped_skip_upstream_not_deadlock(dag_maker):
    with dag_maker() as dag:

        @dag.task
        def add_one(x: int):
            return x + 1

        @dag.task
        def say_hi():
            print("Hi")

        added_values = add_one.expand(x=[])
        added_more_values = add_one.expand(x=[])
        say_hi() >> added_values
        added_values >> added_more_values

    dr = dag_maker.create_dagrun()

    session = dag_maker.session
    tis = {ti.task_id: ti for ti in dr.task_instances}

    tis["say_hi"].state = TaskInstanceState.SUCCESS
    session.flush()

    dr.update_state(session=session)  # expands the mapped tasks
    dr.update_state(session=session)  # marks the task as skipped
    dr.update_state(session=session)  # marks dagrun as success
    assert dr.state == DagRunState.SUCCESS
    assert tis["add_one__1"].state == TaskInstanceState.SKIPPED


def test_schedulable_task_exist_when_rerun_removed_upstream_mapped_task(session, dag_maker):
    from airflow.sdk import task

    @task
    def do_something(i):
        return 1

    @task
    def do_something_else(i):
        return 1

    with dag_maker():
        nums = do_something.expand(i=[i + 1 for i in range(5)])
        do_something_else.expand(i=nums)

    dr = dag_maker.create_dagrun()

    tis = dr.get_task_instances()
    for ti in tis:
        if ti.task_id == "do_something_else":
            ti.map_index = 0
            task = ti.task
            for map_index in range(1, 5):
                ti_new = create_task_instance(
                    task,
                    run_id=dr.run_id,
                    map_index=map_index,
                    dag_version_id=ti.dag_version_id,
                )
                ti_new.region_id = ti.region_id
                session.add(ti_new)
                ti_new.dag_run = dr
        else:
            # run tasks "do_something" to get XCOMs for correct downstream length
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id))
    session.flush()

    tis = dr.get_task_instances()
    for ti in tis:
        if ti.task_id == "do_something":
            if ti.map_index > 2:
                ti.state = TaskInstanceState.REMOVED
            else:
                ti.state = TaskInstanceState.SUCCESS
            session.merge(ti)
    session.commit()
    # The Upstream is done with 2 removed tis and 3 success tis
    (tis, _) = dr.update_state()
    assert len(tis) == 3
    assert dr.state != DagRunState.FAILED


@pytest.mark.parametrize(
    ("partial_params", "mapped_params", "expected"),
    [
        pytest.param(None, [{"a": 1}], 1, id="simple"),
        pytest.param({"b": 2}, [{"a": 1}], 1, id="merge"),
        pytest.param({"b": 2}, [{"a": 1, "b": 3}], 1, id="override"),
    ],
)
def test_mapped_expand_against_params(dag_maker, partial_params, mapped_params, expected):
    with dag_maker():
        BaseOperator.partial(task_id="t", params=partial_params).expand(params=mapped_params)

    dr: DagRun = dag_maker.create_dagrun()
    decision = dr.task_instance_scheduling_decisions()
    assert len(decision.schedulable_tis) == expected


def test_mapped_task_group_expands(dag_maker, session):
    with dag_maker(session=session):

        @task_group
        def tg(x, y):
            return MockOperator(task_id="task_2", arg1=x, arg2=y)

        task_1 = BaseOperator(task_id="task_1")
        tg.expand(x=task_1.output, y=[1, 2, 3])

    dr: DagRun = dag_maker.create_dagrun()

    # Not expanding task_2 yet since it depends on result from task_1.
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert {(ti.task_id, ti.map_index, ti.state) for ti in decision.tis} == {
        ("task_1", -1, None),
        ("tg.task_2", -1, None),
    }

    # Simulate task_1 execution to produce the mapped length.
    (ti_1,) = decision.schedulable_tis
    assert ti_1.task_id == "task_1"
    ti_1.state = TaskInstanceState.SUCCESS
    push_mapped_length(ti_1, ["a", "b"], session=session)
    session.flush()

    # Now task_2 in mapped tagk group is expanded.
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert {(ti.task_id, ti.map_index, ti.state) for ti in decision.schedulable_tis} == {
        ("tg.task_2", 0, None),
        ("tg.task_2", 1, None),
        ("tg.task_2", 2, None),
        ("tg.task_2", 3, None),
        ("tg.task_2", 4, None),
        ("tg.task_2", 5, None),
    }


@pytest.mark.parametrize("rerun_length", [0, 1, 2, 3])
def test_mapped_task_rerun_with_different_length_of_args(session, dag_maker, rerun_length):
    @task
    def generate_mapping_args():
        context = get_current_context()
        if context["ti"].try_number == 1:
            args = [i for i in range(2)]
        else:
            args = [i for i in range(rerun_length)]
        return args

    @task
    def mapped_print_value(arg):
        return arg

    with dag_maker(session=session):
        args = generate_mapping_args()
        mapped_print_value.expand(arg=args)

    # First Run
    dr = dag_maker.create_dagrun()
    dag_maker.run_ti("generate_mapping_args", dr)

    decision = dr.task_instance_scheduling_decisions(session=session)
    for ti in decision.schedulable_tis:
        dag_maker.run_ti(ti.task_id, dr, map_index=ti.map_index)

    clear_task_instances(dr.get_task_instances(), session=session)

    # Second Run
    dag_maker.run_ti("generate_mapping_args", dr)

    # Check if the new mapped task instances are correctly scheduled
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert len(decision.schedulable_tis) == rerun_length
    assert all([ti.task_id == "mapped_print_value" for ti in decision.schedulable_tis])

    # Check if mapped task rerun successfully
    for ti in decision.schedulable_tis:
        dag_maker.run_ti(ti.task_id, dr, map_index=ti.map_index)
    query = select(TI).where(
        TI.dag_id == dr.dag_id,
        TI.run_id == dr.run_id,
        TI.task_id == "mapped_print_value",
        TI.state == TaskInstanceState.SUCCESS,
    )
    success_tis = session.execute(query).all()
    assert len(success_tis) == rerun_length


def test_mapped_task_length_reduction_rerun_downstream_not_deadlocked(session, dag_maker):
    @task
    def producer():
        context = get_current_context()
        if context["ti"].try_number == 1:
            return [i for i in range(3)]
        return [i for i in range(2)]

    @task
    def work(arg):
        return arg

    @task
    def finish(data):
        return sum(data)

    def _task_ids(tis):
        return [(ti.task_id, ti.map_index) for ti in tis]

    with dag_maker(session=session):
        produced = producer()
        mapped = work.expand(arg=produced)
        done = finish(produced)
        mapped >> done

    dr: DagRun = dag_maker.create_dagrun()

    # First run with 3 mapped task instances.
    dag_maker.run_ti("producer", dr)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("work", 0), ("work", 1), ("work", 2)]

    for ti in decision.schedulable_tis:
        dag_maker.run_ti(ti.task_id, dr, map_index=ti.map_index)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("finish", -1)]
    dag_maker.run_ti("finish", dr)

    # Clear and rerun with one fewer mapped task instance.
    clear_task_instances(dr.get_task_instances(session=session), session=session)

    dag_maker.run_ti("producer", dr)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("work", 0), ("work", 1)]

    mapped_states = session.execute(
        select(TI.map_index, TI.state)
        .where(TI.task_id == "work", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    ).all()
    assert mapped_states == [
        (0, State.NONE),
        (1, State.NONE),
        (2, TaskInstanceState.REMOVED),
    ]

    for ti in decision.schedulable_tis:
        dag_maker.run_ti(ti.task_id, dr, map_index=ti.map_index)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("finish", -1)]

    dag_maker.run_ti("finish", dr)
    finish_ti = dr.get_task_instance(task_id="finish", map_index=-1, session=session)
    assert finish_ti
    assert finish_ti.state == TaskInstanceState.SUCCESS


@pytest.mark.parametrize("trigger_rule", [TriggerRule.ALL_SUCCESS, TriggerRule.ONE_FAILED])
def test_mapped_task_length_reduction_marks_removed_for_downstream_in_same_pass(
    session, dag_maker, trigger_rule
):
    """
    Shrinking a mapped task mid-pass is visible to a downstream evaluated later in the same pass.

    The revise marks the surplus index REMOVED with a bulk UPDATE; the finished-row views taken
    at the start of the pass must reflect it, or the downstream counts a stale FAILED upstream.
    """

    @task
    def producer():
        if get_current_context()["ti"].try_number == 1:
            return [0, 1, 2]
        return [0, 1]

    @task
    def work(arg):
        return arg

    @task(trigger_rule=trigger_rule)
    def zreport():
        return None

    with dag_maker(session=session):
        work.expand(arg=producer()) >> zreport()

    dr = dag_maker.create_dagrun()
    dag_maker.run_ti("producer", dr)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert [(ti.task_id, ti.map_index) for ti in decision.schedulable_tis] == [
        ("work", 0),
        ("work", 1),
        ("work", 2),
    ]
    end_states = {0: TaskInstanceState.SUCCESS, 1: TaskInstanceState.SUCCESS, 2: TaskInstanceState.FAILED}
    for ti in decision.schedulable_tis:
        ti.set_state(end_states[ti.map_index], session=session)
    session.flush()

    # Clear work[0] together with its upstream producer, which now yields two items.
    clear_task_instances(
        [
            dr.get_task_instance("producer", session=session),
            dr.get_task_instance("work", map_index=0, session=session),
        ],
        session=session,
    )
    session.flush()
    dag_maker.run_ti("producer", dr)

    decision = dr.task_instance_scheduling_decisions(session=session)

    work_states = session.execute(
        select(TI.map_index, TI.state)
        .where(TI.task_id == "work", TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
        .order_by(TI.map_index)
    ).all()
    assert work_states == [
        (0, None),
        (1, TaskInstanceState.SUCCESS),
        (2, TaskInstanceState.REMOVED),
    ]
    # The downstream waits for work[0] instead of acting on the stale FAILED state of work[2].
    assert ("zreport", -1) not in [(ti.task_id, ti.map_index) for ti in decision.schedulable_tis]
    assert dr.get_task_instance("zreport", session=session).state is None

    def _get_state_of_ti(tis, task_id, map_index):
        return next(ti.state for ti in tis if ti.task_id == task_id and ti.map_index == map_index)

    assert _get_state_of_ti(decision.finished_tis, "work", 2) == TaskInstanceState.REMOVED
    assert _get_state_of_ti(decision.tis, "work", 2) == TaskInstanceState.REMOVED


def test_rerun_with_upstream_task_removed(session, dag_maker):
    def _task_ids(tis):
        return [(ti.task_id, ti.map_index) for ti in tis]

    with dag_maker("test", session=session):
        upstream_1 = EmptyOperator(task_id="upstream_1")
        upstream_2 = EmptyOperator(task_id="upstream_2")
        downstream = EmptyOperator(task_id="downstream")
        [upstream_1, upstream_2] >> downstream

    dr: DagRun = dag_maker.create_dagrun()

    dag_maker.run_ti("upstream_1", dr)
    dag_maker.run_ti("upstream_2", dr)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("downstream", -1)]

    dag_maker.run_ti("downstream", dr)
    dr.update_state(session=session)
    assert dr.state == DagRunState.SUCCESS

    # Rerun with upstream_1 removed
    with dag_maker("test", session=session, serialized=True) as dag:
        upstream_2 = EmptyOperator(task_id="upstream_2")
        downstream = EmptyOperator(task_id="downstream")
        upstream_2 >> downstream

    latest_version = DagVersion.get_latest_version(dag.dag_id)
    assert latest_version.version_number == 2

    clear_task_instances(
        dr.get_task_instances(session=session),
        session=session,
        run_on_latest_version=True,
    )

    upstream_1 = dr.get_task_instance(task_id="upstream_1", map_index=-1, session=session)
    assert upstream_1.state == TaskInstanceState.REMOVED

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("upstream_2", -1)]

    dag_maker.run_ti("upstream_2", dr)
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("downstream", -1)]

    dag_maker.run_ti("downstream", dr)
    dr.update_state(session=session)
    assert dr.state == DagRunState.SUCCESS


def test_operator_mapped_task_group_receives_value(dag_maker, session):
    with dag_maker(session=session):

        @task
        def t(value): ...

        @task_group
        def tg(va):
            # Each expanded group has one t1 and t2 each.
            t1 = t.override(task_id="t1")(va)
            t2 = t.override(task_id="t2")(t1)

            with pytest.raises(NotImplementedError) as ctx:
                t.override(task_id="t4").expand(value=va)
            assert str(ctx.value) == "operator expansion in an expanded task group is not yet supported"

            return t2

        # The group is mapped by 3.
        t2 = tg.expand(va=[["a", "b"], [4], ["z"]])

        # Aggregates results from task group.
        t.override(task_id="t3")(t2)

    dr: DagRun = dag_maker.create_dagrun()

    results = set()
    decision = dr.task_instance_scheduling_decisions(session=session)
    for ti in decision.schedulable_tis:
        results.add((ti.task_id, ti.map_index))
        ti.state = TaskInstanceState.SUCCESS
    session.flush()
    assert results == {("tg.t1", 0), ("tg.t1", 1), ("tg.t1", 2)}

    results.clear()
    decision = dr.task_instance_scheduling_decisions(session=session)
    for ti in decision.schedulable_tis:
        results.add((ti.task_id, ti.map_index))
        ti.state = TaskInstanceState.SUCCESS
    session.flush()
    assert results == {("tg.t2", 0), ("tg.t2", 1), ("tg.t2", 2)}

    results.clear()
    decision = dr.task_instance_scheduling_decisions(session=session)
    for ti in decision.schedulable_tis:
        results.add((ti.task_id, ti.map_index))
        ti.state = TaskInstanceState.SUCCESS
    session.flush()
    assert results == {("t3", -1)}


def test_mapping_against_empty_list(dag_maker, session):
    with dag_maker(session=session):

        @task
        def add_one(x: int):
            return x + 1

        @task
        def say_hi():
            print("Hi")

        @task
        def say_bye():
            print("Bye")

        added_values = add_one.expand(x=[])
        added_more_values = add_one.expand(x=[])
        added_more_more_values = add_one.expand(x=[])
        say_hi() >> say_bye() >> added_values
        added_values >> added_more_values >> added_more_more_values

    dr: DagRun = dag_maker.create_dagrun()

    tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
    say_hi_ti = tis["say_hi"]
    say_bye_ti = tis["say_bye"]
    say_hi_ti.state = TaskInstanceState.SUCCESS
    say_bye_ti.state = TaskInstanceState.SUCCESS
    session.merge(say_hi_ti)
    session.merge(say_bye_ti)
    session.flush()

    dr.update_state(session=session)
    dr.update_state(session=session)  # marks first empty mapped task as skipped
    dr.update_state(session=session)  # marks second empty mapped task as skipped
    dr.update_state(session=session)  # marks the third empty mapped task as skipped and dagrun as success
    tis = {ti.task_id: ti.state for ti in dr.get_task_instances(session=session)}
    assert tis["say_hi"] == TaskInstanceState.SUCCESS
    assert tis["say_bye"] == TaskInstanceState.SUCCESS
    assert tis["add_one"] == TaskInstanceState.SKIPPED
    assert tis["add_one__1"] == TaskInstanceState.SKIPPED
    assert tis["add_one__2"] == TaskInstanceState.SKIPPED
    assert dr.state == State.SUCCESS


def test_mapped_task_depends_on_past(dag_maker, session):
    with dag_maker(session=session):

        @task(depends_on_past=True)
        def print_value(value):
            print(value)

        print_value.expand_kwargs([{"value": i} for i in range(2)])

    dr1: DagRun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
    dr2: DagRun = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)

    # print_value in dr2 is not ready yet since the task depends on past.
    decision = dr2.task_instance_scheduling_decisions(session=session)
    assert len(decision.schedulable_tis) == 0

    # Run print_value in dr1.
    decision = dr1.task_instance_scheduling_decisions(session=session)
    assert len(decision.schedulable_tis) == 2
    for ti in decision.schedulable_tis:
        ti.state = TaskInstanceState.SUCCESS
    session.flush()

    # Now print_value in dr2 can run
    decision = dr2.task_instance_scheduling_decisions(session=session)
    assert len(decision.schedulable_tis) == 2
    for ti in decision.schedulable_tis:
        ti.state = TaskInstanceState.SUCCESS
    session.flush()

    # Both runs are finished now.
    decision = dr1.task_instance_scheduling_decisions(session=session)
    assert len(decision.unfinished_tis) == 0
    decision = dr2.task_instance_scheduling_decisions(session=session)
    assert len(decision.unfinished_tis) == 0


def test_xcom_map_skip_raised(dag_maker, session):
    result = None

    with dag_maker(session=session) as dag:
        # Note: this doesn't actually run this dag, the callbacks are for reference only.

        @dag.task()
        def push():
            return ["a", "b", "c"]

        @dag.task()
        def forward(value):
            return value

        @dag.task(trigger_rule=TriggerRule.ALL_DONE)
        def collect(value):
            nonlocal result
            result = list(value)

        def skip_c(v):
            ...
            # if v == "c":
            #     raise AirflowSkipException
            # return {"value": v}

        collect(value=forward.expand_kwargs(push().map(skip_c)))

    dr: DagRun = dag_maker.create_dagrun(session=session)

    def _task_ids(tis):
        return [(ti.task_id, ti.map_index) for ti in tis]

    # Check that when forward w/ map_index=2 ends up skipping, that the collect task can still be
    # scheduled!

    # Run "push".
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("push", -1)]
    ti = decision.schedulable_tis[0]
    ti.state = TaskInstanceState.SUCCESS
    push_mapped_length(ti, push.function(), session=session)
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [
        ("forward", 0),
        ("forward", 1),
        ("forward", 2),
    ]
    # Run "forward". "c"/index 2 is skipped. Runtime behaviour checked in test_xcom_map_raise_to_skip in
    # TaskSDK
    for ti, state in zip(
        decision.schedulable_tis,
        [TaskInstanceState.SUCCESS, TaskInstanceState.SUCCESS, TaskInstanceState.SKIPPED],
    ):
        ti.state = state
    session.flush()

    # Now "collect" should only get "a" and "b".
    decision = dr.task_instance_scheduling_decisions(session=session)
    assert _task_ids(decision.schedulable_tis) == [("collect", -1)]


def test_clearing_task_and_moving_from_non_mapped_to_mapped(dag_maker, session):
    """
    Test that clearing a task and moving from non-mapped to mapped clears existing
    references in XCom, TaskInstanceNote, TaskReschedule and
    RenderedTaskInstanceFields. To be able to test this, RenderedTaskInstanceFields
    was not used in the test since it would require that the task is expanded first.
    """
    from airflow.models.xcom import XComModel

    @task
    def printx(x):
        print(x)

    with dag_maker():
        printx.expand(x=[1])

    dr1: DagRun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
    ti = dr1.get_task_instances()[0]
    ti = session.scalar(
        select(TaskInstance).where(
            TaskInstance.dag_id == ti.dag_id,
            TaskInstance.task_id == ti.task_id,
            TaskInstance.run_id == ti.run_id,
            TaskInstance.map_index == ti.map_index,
        )
    )

    tr = TaskReschedule(
        ti_id=ti.id,
        start_date=timezone.datetime(2017, 1, 1),
        end_date=timezone.datetime(2017, 1, 2),
        reschedule_date=timezone.datetime(2017, 1, 1),
    )

    # mimicking a case where task moved from non-mapped to mapped
    # in that case, it would have map_index of -1 even though mapped
    ti.map_index = -1
    ti.note = "sample note"
    session.merge(ti)
    session.flush()
    # Purposely omitted RenderedTaskInstanceFields because the ti need
    # to be expanded but here we are mimicking and made it map_index -1
    session.add(tr)
    XComModel.set_for_attempt(task_instance_id=ti.id, key="test", value="value", session=session)
    session.commit()
    for table in [TaskInstanceNote, TaskReschedule, XComModel]:
        assert session.scalar(select(func.count()).select_from(table)) == 1
    dr1.task_instance_scheduling_decisions(session=session)
    for table in [TaskInstanceNote, TaskReschedule, XComModel]:
        assert session.scalar(select(func.count()).select_from(table)) == 0


def test_dagrun_with_note(dag_maker, session):
    with dag_maker():

        @task
        def the_task():
            print("Hi")

        the_task()

    dr: DagRun = dag_maker.create_dagrun()
    dr.note = "dag run with note"

    session.add(dr)
    session.commit()

    dr_note = session.scalar(select(DagRunNote).where(DagRunNote.dag_run_id == dr.id))
    assert dr_note.content == "dag run with note"

    session.delete(dr)
    session.commit()

    assert session.scalar(select(DagRun).where(DagRun.id == dr.id)) is None
    assert session.scalar(select(DagRunNote).where(DagRunNote.dag_run_id == dr.id)) is None


@pytest.mark.parametrize(
    ("dag_run_state", "on_failure_fail_dagrun"), [[DagRunState.SUCCESS, False], [DagRunState.FAILED, True]]
)
def test_teardown_failure_behaviour_on_dagrun(dag_maker, session, dag_run_state, on_failure_fail_dagrun):
    with dag_maker():

        @teardown(on_failure_fail_dagrun=on_failure_fail_dagrun)
        def teardowntask():
            print(1)

        @task
        def mytask():
            print(1)

        mytask() >> teardowntask()

    dr = dag_maker.create_dagrun()
    ti1 = dr.get_task_instance(task_id="mytask")
    td1 = dr.get_task_instance(task_id="teardowntask")
    ti1.state = State.SUCCESS
    td1.state = State.FAILED
    session.merge(ti1)
    session.merge(td1)
    session.flush()
    dr.update_state()
    session.flush()
    dr = session.scalar(select(DagRun))
    assert dr.state == dag_run_state


@pytest.mark.parametrize(
    ("dag_run_state", "on_failure_fail_dagrun"), [[DagRunState.SUCCESS, False], [DagRunState.FAILED, True]]
)
def test_teardown_failure_on_non_leaf_behaviour_on_dagrun(
    dag_maker, session, dag_run_state, on_failure_fail_dagrun
):
    with dag_maker():

        @teardown(on_failure_fail_dagrun=on_failure_fail_dagrun)
        def teardowntask():
            print(1)

        @teardown
        def teardowntask2():
            print(1)

        @task
        def mytask():
            print(1)

        mytask() >> teardowntask() >> teardowntask2()

    dr = dag_maker.create_dagrun()
    ti1 = dr.get_task_instance(task_id="mytask")
    td1 = dr.get_task_instance(task_id="teardowntask")
    td2 = dr.get_task_instance(task_id="teardowntask2")
    ti1.state = State.SUCCESS
    td1.state = State.FAILED
    td2.state = State.FAILED
    session.merge(ti1)
    session.merge(td1)
    session.merge(td2)
    session.flush()
    dr.update_state()
    session.flush()
    dr = session.scalar(select(DagRun))
    assert dr.state == dag_run_state


def test_work_task_failure_when_setup_teardown_are_successful(dag_maker, session):
    with dag_maker():

        @setup
        def setuptask():
            print(2)

        @teardown
        def teardown_task():
            print(1)

        @task
        def mytask():
            print(1)

        with setuptask() >> teardown_task():
            mytask()

    dr = dag_maker.create_dagrun()
    s1 = dr.get_task_instance(task_id="setuptask")
    td1 = dr.get_task_instance(task_id="teardown_task")
    t1 = dr.get_task_instance(task_id="mytask")
    s1.state = TaskInstanceState.SUCCESS
    td1.state = TaskInstanceState.SUCCESS
    t1.state = TaskInstanceState.FAILED
    session.merge(s1)
    session.merge(td1)
    session.merge(t1)
    session.flush()
    dr.update_state()
    session.flush()
    dr = session.scalar(select(DagRun))
    assert dr.state == DagRunState.FAILED


def test_failure_of_leaf_task_not_connected_to_teardown_task(dag_maker, session):
    with dag_maker():

        @setup
        def setuptask():
            print(2)

        @teardown
        def teardown_task():
            print(1)

        @task
        def mytask():
            print(1)

        setuptask()
        teardown_task()
        mytask()

    dr = dag_maker.create_dagrun()
    s1 = dr.get_task_instance(task_id="setuptask")
    td1 = dr.get_task_instance(task_id="teardown_task")
    t1 = dr.get_task_instance(task_id="mytask")
    s1.state = TaskInstanceState.SUCCESS
    td1.state = TaskInstanceState.SUCCESS
    t1.state = TaskInstanceState.FAILED
    session.merge(s1)
    session.merge(td1)
    session.merge(t1)
    session.flush()
    dr.update_state()
    session.flush()
    dr = session.scalar(select(DagRun))
    assert dr.state == DagRunState.FAILED


@pytest.mark.parametrize(
    ("input", "expected"),
    [
        (["s1 >> w1 >> t1"], {"w1"}),  # t1 ignored
        (["s1 >> w1 >> t1", "s1 >> t1"], {"w1"}),  # t1 ignored; properly wired to setup
        (["s1 >> w1"], {"w1"}),  # no teardown
        (["s1 >> w1 >> t1_"], {"t1_"}),  # t1_ is natural leaf and OFFD=True;
        (["s1 >> w1 >> t1_", "s1 >> t1_"], {"t1_"}),  # t1_ is natural leaf and OFFD=True; wired to setup
        (["s1 >> w1 >> t1_ >> w2", "s1 >> t1_"], {"w2"}),  # t1_ is not a natural leaf so excluded anyway
        (["t1 >> t2"], {"t2"}),  # all teardowns -- default to "leaves"
        (["w1 >> t1_ >> t2"], {"t1_"}),  # teardown to teardown
    ],
)
def test_tis_considered_for_state(dag_maker, session, input, expected):
    """
    We use a convenience notation to wire up test scenarios:

    t<num> -- teardown task
    t<num>_ -- teardown task with on_failure_fail_dagrun = True
    s<num> -- setup task
    w<num> -- work task (a.k.a. normal task)

    In the test input, each line is a statement. We'll automatically create the tasks and wire them up
    as indicated in the test input.
    """

    @teardown
    def teardown_task():
        print(1)

    @task
    def work_task():
        print(1)

    @setup
    def setup_task():
        print(1)

    def make_task(task_id, dag):
        """
        Task factory helper.

        Will give a setup, teardown, work, or teardown-with-dagrun-failure task depending on input.
        """
        if task_id.startswith("s"):
            factory = setup_task
        elif task_id.startswith("w"):
            factory = work_task
        elif task_id.endswith("_"):
            factory = teardown_task.override(on_failure_fail_dagrun=True)
        else:
            factory = teardown_task
        return dag.task_dict.get(task_id) or factory.override(task_id=task_id)()

    with dag_maker() as dag:
        for line in input:
            tasks = [make_task(x, dag_maker.dag) for x in line.split(" >> ")]
            reduce(lambda x, y: x >> y, tasks)

    dr = dag_maker.create_dagrun()
    tis = dr.task_instance_scheduling_decisions(session=session).tis
    tis_for_state = {x.task_id for x in dr._tis_for_dagrun_state(dag=dag, tis=tis)}
    assert tis_for_state == expected


@pytest.mark.parametrize(
    ("pattern", "run_id", "result"),
    [
        ["^[A-Z]", "ABC", True],
        ["^[A-Z]", "abc", False],
        ["^[0-9]", "123", True],
        # The below params tests that user configuration does not affect internally generated
        # run_ids
        ["", "scheduled__2023-01-01T00:00:00+00:00", True],
        ["", "manual__2023-01-01T00:00:00+00:00", True],
        ["", "asset_triggered__2023-01-01T00:00:00+00:00", True],
        ["", "scheduled_2023-01-01T00", False],
        ["", "manual_2023-01-01T00", False],
        ["", "asset_triggered_2023-01-01T00", False],
        ["^[0-9]", "scheduled__2023-01-01T00:00:00+00:00", True],
        ["^[0-9]", "manual__2023-01-01T00:00:00+00:00", True],
        ["^[a-z]", "asset_triggered__2023-01-01T00:00:00+00:00", True],
    ],
)
def test_dag_run_id_config(session, dag_maker, pattern, run_id, result):
    with conf_vars({("scheduler", "allowed_run_id_pattern"): pattern}):
        with dag_maker():
            pass
        run_type = DagRunType.from_run_id(run_id)
        if result:
            dag_maker.create_dagrun(run_id=run_id, run_type=run_type)
        else:
            with pytest.raises(ValueError, match=r"The run_id provided '.+' does not match regex pattern"):
                dag_maker.create_dagrun(run_id=run_id, run_type=run_type)


@pytest.mark.db_test
@pytest.mark.need_serialized_dag(False)
@pytest.mark.parametrize(
    "run_id",
    [
        "manual__..%2F..%2Fetc%2Fpasswd",
        "my..run",
        "..",
    ],
)
def test_dag_run_id_rejects_path_traversal(session, dag_maker, run_id):
    """run_id containing '..' should be rejected to prevent path traversal."""
    with dag_maker():
        pass
    with pytest.raises(ValueError, match=r"must not contain '\.\.'"):
        dag_maker.create_dagrun(run_id=run_id, run_type=DagRunType.MANUAL)


def _get_states(dr):
    """
    For a given dag run, get a dict of states.

    Example::
        {
            "my_setup": "success",
            "my_teardown": {0: "success", 1: "success", 2: "success"},
            "my_work": "failed",
        }
    """
    ti_dict = defaultdict(dict)
    for ti in dr.get_task_instances():
        if ti.map_index == -1:
            ti_dict[ti.task_id] = ti.state
        else:
            ti_dict[ti.task_id][ti.map_index] = ti.state
    return dict(ti_dict)


@pytest.mark.db_test
@pytest.mark.need_serialized_dag(False)
def test_teardown_and_fail_fast(dag_maker):
    """
    when fail_fast enabled, teardowns should run according to their setups.
    in this case, the second teardown skips because its setup skips.
    """
    from airflow.sdk import task as task_decorator
    from airflow.sdk.definitions.taskgroup import TaskGroup

    with dag_maker(fail_fast=True) as dag:
        for num in (1, 2):
            with TaskGroup(f"tg_{num}"):

                @task_decorator
                def my_setup():
                    print("setting up multiple things")
                    return [1, 2, 3]

                @task_decorator
                def my_work(val):
                    print(f"doing work with multiple things: {val}")
                    raise ValueError("this fails")
                    return val

                @task_decorator
                def my_teardown():
                    print("teardown")

                s = my_setup()
                t = my_teardown().as_teardown(setups=s)
                with t:
                    my_work(s)

    tg1, tg2 = dag.task_group.children.values()
    tg1 >> tg2

    dr = dag.test()
    states = _get_states(dr)
    assert states == {
        "tg_1.my_setup": "success",
        "tg_1.my_teardown": "success",
        "tg_1.my_work": "failed",
        "tg_2.my_setup": "skipped",
        "tg_2.my_teardown": "skipped",
        "tg_2.my_work": "skipped",
    }


def test_scheduling_decisions_mark_orphaned_finished_tis_removed(dag_maker, session):
    """
    A finished ti whose task no longer exists in the dag is marked REMOVED and excluded.

    Only the scheduled run is touched, neither another run of the Dag nor another Dag sharing
    the run_id and task_id loses its row.
    """
    with dag_maker("test_dag_1", session=session):
        EmptyOperator(task_id="stays")
        EmptyOperator(task_id="vanishes")
    dag_run_1 = dag_maker.create_dagrun()
    dag_run_1_later = dag_maker.create_dagrun_after(dag_run_1, run_id="later_run")
    with dag_maker("test_dag_2", session=session):
        EmptyOperator(task_id="vanishes")
    dag_run_2 = dag_maker.create_dagrun()
    assert dag_run_2.run_id == dag_run_1.run_id
    for run in (dag_run_1, dag_run_1_later, dag_run_2):
        for ti in run.get_task_instances(session=session):
            ti.state = TaskInstanceState.SUCCESS
    session.flush()

    del dag_run_1.dag.task_dict["vanishes"]
    decision = dag_run_1.task_instance_scheduling_decisions(session=session)

    assert len(decision.finished_tis) == 1
    finished_ti = decision.finished_tis[0]
    assert isinstance(finished_ti, FinishedTI)
    assert finished_ti.task_id == "stays"
    assert finished_ti.state == TaskInstanceState.SUCCESS
    assert finished_ti.task is dag_run_1.dag.task_dict["stays"]
    # The view carries the row's identity and coordinates so that trigger-rule evaluation
    # and the dag-callback re-fetch never need the full TaskInstance.
    stays = dag_run_1.get_task_instance("stays", session=session)
    assert (finished_ti.id, finished_ti.dag_id, finished_ti.run_id) == (
        stays.id,
        dag_run_1.dag_id,
        dag_run_1.run_id,
    )
    assert (finished_ti.region_id, finished_ti.region_index) == (stays.region_id, stays.region_index)
    assert finished_ti.dag_version_id == stays.dag_version_id
    # This read returns the ORM copy loaded in memory, and the assertion checks
    # that the bulk UPDATE also synchronised the session.
    assert dag_run_1.get_task_instance("vanishes", session=session).state == TaskInstanceState.REMOVED
    session.expire_all()
    # After expiring the session, the following reads hit the database,
    # and the assertions check what the UPDATE actually wrote.
    assert dag_run_1.get_task_instance("vanishes", session=session).state == TaskInstanceState.REMOVED
    assert dag_run_1_later.get_task_instance("vanishes", session=session).state == TaskInstanceState.SUCCESS
    assert dag_run_2.get_task_instance("vanishes", session=session).state == TaskInstanceState.SUCCESS


def test_scheduling_decisions_orphan_removal_covers_every_map_index_but_skips_removed_rows(
    dag_maker, session
):
    """Every index of an orphaned mapped task is marked REMOVED, rows already REMOVED are not rewritten."""

    @task
    def vanishes(arg): ...

    with dag_maker(session=session):
        EmptyOperator(task_id="stays")
        vanishes.expand(arg=[1, 2, 3])
    dr = dag_maker.create_dagrun()
    earlier = pendulum.datetime(2026, 1, 1, tz="UTC")
    with time_machine.travel(earlier, tick=False):
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.REMOVED if ti.map_index == 2 else TaskInstanceState.SUCCESS
        session.flush()

    del dr.dag.task_dict["vanishes"]
    later = earlier.add(hours=1)
    with time_machine.travel(later, tick=False):
        dr.task_instance_scheduling_decisions(session=session)

    session.expire_all()
    rows = session.execute(
        select(TI.map_index, TI.state, TI.updated_at)
        .where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id, TI.task_id == "vanishes")
        .order_by(TI.map_index)
    ).all()
    assert rows == [
        (0, TaskInstanceState.REMOVED, later),
        (1, TaskInstanceState.REMOVED, later),
        (2, TaskInstanceState.REMOVED, earlier),
    ]


class TestDagRunHandleDagCallback:
    """Test the execute_dag_callbacks method (only uses in dag.test)."""

    def test_callback_last_ti_preserves_region_and_projects_public_map_index(self, dag_maker, session):
        with dag_maker(serialized=True):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        region = DynamicRegion(dag_id=dr.dag_id, run_id=dr.run_id, node_id="loop")
        session.add(region)
        session.flush()
        ti.region_id, ti.region_index = region.id, 2
        session.flush()

        callback_ti = dr._build_callback_last_ti(ti, session=session)

        assert callback_ti.map_index == -1
        assert callback_ti.region_index == 2
        assert callback_ti.region_id == region.id

    def test_execute_dag_callbacks_success(self, dag_maker, session):
        """Test execute_dag_callbacks executes success callback with RuntimeTaskInstance context"""
        called = False
        context_received = None

        def on_success(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with dag_maker("test_dag", session=session, on_success_callback=on_success) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()

        dag.on_success_callback = on_success
        dag.has_on_success_callback = True

        dr.execute_dag_callbacks(
            dag,
            success=True,
            relevant_ti=dr.get_task_instance("test_task", session=session),
            reason="test_success",
            session=session,
        )

        assert called is True
        assert context_received is not None
        # Should have RuntimeTaskInstance context with template variables
        assert "dag_run" in context_received
        assert "logical_date" in context_received
        assert "reason" in context_received
        assert context_received["reason"] == "test_success"
        assert "ts" in context_received
        assert "params" in context_received

    def test_execute_dag_callbacks_failure(self, dag_maker, session):
        """Test execute_dag_callbacks executes failure callback with RuntimeTaskInstance context"""
        called = False
        context_received = None

        def on_failure(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with dag_maker("test_dag", session=session, on_failure_callback=on_failure) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()

        dag.on_failure_callback = on_failure
        dag.has_on_failure_callback = True

        dr.execute_dag_callbacks(
            dag,
            success=False,
            relevant_ti=dr.get_task_instance("test_task", session=session),
            reason="test_failure",
            session=session,
        )

        assert called is True
        assert context_received is not None
        # Should have RuntimeTaskInstance context with template variables
        assert "dag_run" in context_received
        assert "logical_date" in context_received
        assert "reason" in context_received
        assert context_received["reason"] == "test_failure"
        assert "ts" in context_received
        assert "params" in context_received

    def test_execute_dag_callbacks_multiple_callbacks(self, dag_maker, session):
        """Test execute_dag_callbacks executes multiple callbacks"""
        call_count = 0

        def on_failure_1(context):
            nonlocal call_count
            call_count += 1

        def on_failure_2(context):
            nonlocal call_count
            call_count += 1

        with dag_maker("test_dag", session=session, on_failure_callback=[on_failure_1, on_failure_2]) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()

        dag.on_failure_callback = [on_failure_1, on_failure_2]
        dag.has_on_failure_callback = True

        dr.execute_dag_callbacks(
            dag,
            success=False,
            relevant_ti=dr.get_task_instance("test_task", session=session),
            reason="test_failure",
            session=session,
        )

        assert call_count == 2

    def test_execute_dag_callbacks_context_has_correct_ti_info(self, dag_maker, session):
        """Test execute_dag_callbacks context contains correct task instance information"""
        context_received = None

        def on_failure(context):
            nonlocal context_received
            context_received = context

        with dag_maker("test_dag", session=session, on_failure_callback=on_failure) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1", retries=2)

        dr = dag_maker.create_dagrun()

        dag.on_failure_callback = on_failure
        dag.has_on_failure_callback = True

        dr.execute_dag_callbacks(
            dag,
            success=False,
            relevant_ti=dr.get_task_instance("test_task", session=session),
            reason="test_failure",
            session=session,
        )

        assert context_received is not None
        # Check that context contains correct task info
        assert context_received["ti"].task_id == "test_task"
        assert context_received["ti"].dag_id == "test_dag"
        assert context_received["ti"].run_id == dr.run_id

    @pytest.mark.parametrize("run_keeps_version", [True, False])
    def test_produce_dag_callback_stands_in_version_for_versionless_last_ti(
        self, dag_maker, session, run_keeps_version
    ):
        """A historical TI with dag_version_id=None still reaches the callback, under a stand-in version."""
        with dag_maker("test_dag", session=session) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()
        dr.dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        run_version_id = dr.created_dag_version_id
        ti = dr.get_task_instance("test_task", session=session)
        ti.dag_version_id = None
        if not run_keeps_version:
            dr.created_dag_version_id = None
        # Newer than the run's, so the two fallback sources are distinguishable.
        latest_version = DagVersion.write_dag(
            dag_id=dr.dag_id, bundle_name="dag_maker", version_number=2, session=session
        )
        session.flush()
        assert latest_version.id != run_version_id

        expected_version_id = run_version_id if run_keeps_version else latest_version.id

        callback = dr.produce_dag_callback(
            dag=dag, success=False, relevant_ti=ti, reason="task_failure", session=session
        )

        assert callback is not None
        assert callback.context_from_server is not None
        last_ti = callback.context_from_server.last_ti
        assert last_ti is not None
        assert last_ti.task_id == "test_task"
        assert last_ti.dag_version_id == expected_version_id

    def test_produce_dag_callback_drops_last_ti_when_dag_has_no_version(self, dag_maker, session):
        """With no version anywhere to stand in, the callback still fires without last_ti."""
        with dag_maker("test_dag", session=session) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()
        dr.dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        ti = dr.get_task_instance("test_task", session=session)
        ti.dag_version_id = None
        dr.created_dag_version_id = None
        session.flush()

        # Patched here, not as a decorator: dag_maker's setup needs the real lookup.
        with mock.patch.object(DagVersion, "get_latest_version", autospec=True, return_value=None):
            callback = dr.produce_dag_callback(
                dag=dag, success=False, relevant_ti=ti, reason="task_failure", session=session
            )

        assert callback is not None
        assert callback.context_from_server is not None
        assert callback.context_from_server.last_ti is None

    def test_execute_dag_callbacks_without_dag_version(self, dag_maker, session):
        """The execute=True path must also carry a TI with dag_version_id=None into the context."""
        context_received = None

        def on_failure(context):
            nonlocal context_received
            context_received = context

        with dag_maker("test_dag", session=session, on_failure_callback=on_failure) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()
        dr.dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        # dag_maker writes exactly one version, so the run's is also the latest one.
        expected_version_id = dr.created_dag_version_id
        ti = dr.get_task_instance("test_task", session=session)
        ti.dag_version_id = None
        dr.created_dag_version_id = None
        session.flush()

        dag.on_failure_callback = on_failure
        dag.has_on_failure_callback = True

        dr.produce_dag_callback(
            dag=dag,
            success=False,
            relevant_ti=ti,
            reason="task_failure",
            execute=True,
            session=session,
        )

        assert context_received is not None
        assert context_received["reason"] == "task_failure"
        assert context_received["ti"].task_id == "test_task"
        assert context_received["ti"].run_id == dr.run_id
        assert context_received["ti"].dag_version_id == expected_version_id

    @pytest.mark.parametrize("strip_dag_version", [False, True])
    def test_produce_dag_callback_preserves_callers_transaction(self, dag_maker, session, strip_dag_version):
        """Executing callbacks must not commit or close the session the caller handed in."""

        def on_failure(context):
            pass

        with dag_maker("test_dag", session=session, on_failure_callback=on_failure) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()
        dr.dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        # get_task_instance would otherwise default the session and close this one.
        ti = dr.get_task_instance("test_task", session=session)
        if strip_dag_version:
            ti.dag_version_id = None
            dr.created_dag_version_id = None
        session.flush()

        dag.on_failure_callback = on_failure
        dag.has_on_failure_callback = True

        with (
            mock.patch.object(Session, "commit", autospec=True) as mock_commit,
            mock.patch.object(Session, "close", autospec=True) as mock_close,
        ):
            dr.produce_dag_callback(
                dag=dag,
                success=False,
                relevant_ti=ti,
                reason="task_failure",
                execute=True,
                session=session,
            )

        assert mock_commit.mock_calls == []
        assert mock_close.mock_calls == []

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "expected_tags"),
        [
            pytest.param(
                "true", "team_alpha", {"dag_id": "test_dag", "team_name": "team_alpha"}, id="with_team"
            ),
            pytest.param("false", None, {"dag_id": "test_dag"}, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats.incr")
    def test_callback_exception_team_name_tag(
        self, mock_incr, multi_team, team_name, expected_tags, dag_maker, session
    ):
        def failing_callback(context):
            raise RuntimeError("boom")

        with dag_maker("test_dag", session=session, on_failure_callback=failing_callback) as dag:
            BashOperator(task_id="test_task", bash_command="echo 1")

        dr = dag_maker.create_dagrun()
        dag.on_failure_callback = failing_callback
        dag.has_on_failure_callback = True

        with (
            conf_vars({("core", "multi_team"): multi_team}),
            mock.patch("airflow.models.dag.DagModel.get_team_name", return_value=team_name),
        ):
            dr.execute_dag_callbacks(dag, success=False, session=session)

        mock_incr.assert_any_call("dag.callback_exceptions", tags=expected_tags)


_EXTERNAL_TRACE_ID = "11111111111111111111111111111111"
_EXTERNAL_SPAN_ID = "2222222222222222"


@pytest.mark.parametrize(
    ("conf", "expected_trace_id"),
    [
        pytest.param(
            {DAGRUN_PARENT_TRACE_CONTEXT_KEY: f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-01"},
            _EXTERNAL_TRACE_ID,
            id="traceparent-string",
        ),
        pytest.param(
            {
                DAGRUN_PARENT_TRACE_CONTEXT_KEY: {
                    "traceparent": f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-01"
                }
            },
            _EXTERNAL_TRACE_ID,
            id="carrier-dict",
        ),
        pytest.param({DAGRUN_PARENT_TRACE_CONTEXT_KEY: "not-a-traceparent"}, None, id="malformed"),
        # An unknown version prefix is accepted by the propagator's forward-compat parsing,
        # so a 99- traceparent still rides the external trace rather than being rejected.
        pytest.param(
            {DAGRUN_PARENT_TRACE_CONTEXT_KEY: f"99-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-01"},
            _EXTERNAL_TRACE_ID,
            id="future-version-prefix",
        ),
        pytest.param(
            {DAGRUN_PARENT_TRACE_CONTEXT_KEY: f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-zz"},
            None,
            id="almost-valid-bad-flag-string",
        ),
        pytest.param(
            {
                DAGRUN_PARENT_TRACE_CONTEXT_KEY: {
                    "traceparent": f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-zz"
                }
            },
            None,
            id="almost-valid-bad-flag-dict",
        ),
        pytest.param({DAGRUN_PARENT_TRACE_CONTEXT_KEY: 123}, None, id="non-str"),
        pytest.param({DAGRUN_PARENT_TRACE_CONTEXT_KEY: {"nope": "x"}}, None, id="dict-without-traceparent"),
        pytest.param({}, None, id="empty-conf"),
        pytest.param(None, None, id="no-conf"),
        pytest.param({"other": "x"}, None, id="unrelated-key"),
    ],
)
def test_parent_trace_context(conf, expected_trace_id):
    """Only a valid W3C traceparent (string or carrier dict) yields a parent context; else None."""
    from airflow.models.dagrun import parent_trace_context

    ctx = parent_trace_context(conf)
    if expected_trace_id is None:
        assert ctx is None
    else:
        span_ctx = otel_trace.get_current_span(ctx).get_span_context()
        assert span_ctx.is_valid
        assert format(span_ctx.trace_id, "032x") == expected_trace_id


@pytest.mark.parametrize(
    ("tracestate", "expected"),
    [
        pytest.param("foo=bar", "bar", id="str-preserved"),
        pytest.param(123, None, id="non-str-dropped"),
    ],
)
def test_parent_trace_context_tracestate(tracestate, expected):
    """A str tracestate rides alongside the traceparent; a non-str one is dropped, not raised."""
    from airflow.models.dagrun import parent_trace_context

    conf = {
        DAGRUN_PARENT_TRACE_CONTEXT_KEY: {
            "traceparent": f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-01",
            "tracestate": tracestate,
        }
    }
    span_ctx = otel_trace.get_current_span(parent_trace_context(conf)).get_span_context()
    assert format(span_ctx.trace_id, "032x") == _EXTERNAL_TRACE_ID
    assert span_ctx.trace_state.get("foo") == expected


@mock.patch("airflow.models.dagrun.TraceContextTextMapPropagator.extract", side_effect=ValueError("boom"))
def test_parent_trace_context_swallows_propagator_error(mock_extract):
    """A propagator failure degrades to a root trace instead of failing run creation."""
    from airflow.models.dagrun import parent_trace_context

    conf = {DAGRUN_PARENT_TRACE_CONTEXT_KEY: f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-01"}
    assert parent_trace_context(conf) is None


class TestDagRunTracing:
    """Tests for DagRun OpenTelemetry span behavior."""

    @pytest.fixture(autouse=True)
    def sdk_tracer_provider(self):
        """Patch the module-level tracer with one backed by a real SDK provider so spans have valid IDs.

        Also patch the provider that ``new_dagrun_trace_carrier`` consults so the
        head-sampling decision is made by a real SDK sampler (default
        parentbased_always_on -> SAMPLED) rather than the no-op ProxyTracerProvider
        that is otherwise active in the test process (which would honestly produce
        an unsampled carrier and suppress emission).
        """
        provider = TracerProvider()
        real_tracer = provider.get_tracer("airflow.models.dagrun")
        with (
            mock.patch("airflow.models.dagrun.tracer", real_tracer),
            mock.patch(
                "airflow._shared.observability.traces.trace.get_tracer_provider",
                return_value=provider,
            ),
        ):
            yield

    def test_context_carrier_set_on_init(self, dag_maker):
        """DagRun.__init__ should populate context_carrier with a W3C traceparent."""
        with dag_maker("test_tracing_init"):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun()

        assert dr.context_carrier is not None
        assert isinstance(dr.context_carrier, dict)
        assert "traceparent" in dr.context_carrier

    def test_context_carrier_unique_per_dagrun(self, dag_maker):
        """Each DagRun should get a distinct trace context."""
        with dag_maker("test_tracing_unique1"):
            EmptyOperator(task_id="t1")
        dr1 = dag_maker.create_dagrun()

        with dag_maker("test_tracing_unique2"):
            EmptyOperator(task_id="t1")
        dr2 = dag_maker.create_dagrun()

        assert dr1.context_carrier["traceparent"] != dr2.context_carrier["traceparent"]

    @pytest.mark.parametrize("final_state", [DagRunState.SUCCESS, DagRunState.FAILED])
    def test_emit_dagrun_span_called_on_completion(self, dag_maker, session, final_state):
        """_emit_dagrun_span should be called exactly once when a dag run finishes."""
        with dag_maker("test_tracing_emit", session=session) as dag:
            EmptyOperator(task_id="t1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = dr.get_task_instance("t1", session=session)
        ti.state = (
            TaskInstanceState.SUCCESS if final_state == DagRunState.SUCCESS else TaskInstanceState.FAILED
        )
        session.flush()

        dr.dag = dag

        with mock.patch.object(dr, "_emit_dagrun_span") as mock_emit:
            dr.update_state(session=session)

        mock_emit.assert_called_once_with(state=final_state)

    def test_emit_dagrun_span_not_called_while_running(self, dag_maker, session):
        """_emit_dagrun_span should not be called while the dag run is still running."""
        with dag_maker("test_tracing_no_emit_running", session=session) as dag:
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        tis = dr.get_task_instances(session=session)
        for ti in tis:
            if ti.task_id == "t1":
                ti.state = TaskInstanceState.SUCCESS
            else:
                ti.state = TaskInstanceState.RUNNING
        session.flush()

        dr.dag = dag

        with mock.patch.object(dr, "_emit_dagrun_span") as mock_emit:
            dr.update_state(session=session)

        mock_emit.assert_not_called()

    def test_emit_dagrun_span_uses_context_carrier_ids(self, dag_maker, session):
        """The emitted span should inherit trace_id/span_id from the context_carrier."""
        in_mem_exporter = InMemorySpanExporter()
        provider = TracerProvider(id_generator=OverrideableRandomIdGenerator())
        provider.add_span_processor(SimpleSpanProcessor(in_mem_exporter))
        test_tracer = provider.get_tracer("test")

        with dag_maker("test_tracing_ids", session=session) as dag:
            EmptyOperator(task_id="t1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = dr.get_task_instance("t1", session=session)
        ti.state = TaskInstanceState.SUCCESS
        session.flush()
        dr.dag = dag

        with mock.patch("airflow.models.dagrun.tracer", test_tracer):
            dr.update_state(session=session)

        spans = in_mem_exporter.get_finished_spans()
        assert len(spans) == 1
        span = spans[0]

        # Decode the expected trace_id/span_id from the stored context_carrier
        ctx = TraceContextTextMapPropagator().extract(dr.context_carrier)
        stored_span = otel_trace.get_current_span(context=ctx)
        stored_ctx = stored_span.get_span_context()

        assert span.context.trace_id == stored_ctx.trace_id
        assert span.context.span_id == stored_ctx.span_id

    @pytest.mark.parametrize("final_state", [DagRunState.SUCCESS, DagRunState.FAILED])
    def test_emit_dagrun_span_attributes_and_status(self, dag_maker, session, final_state):
        """The emitted span should have the correct name, attributes, and status code."""
        in_mem_exporter = InMemorySpanExporter()
        provider = TracerProvider(id_generator=OverrideableRandomIdGenerator())
        provider.add_span_processor(SimpleSpanProcessor(in_mem_exporter))
        test_tracer = provider.get_tracer("test")

        with dag_maker("test_tracing_attrs", session=session) as dag:
            EmptyOperator(task_id="t1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = dr.get_task_instance("t1", session=session)
        ti.state = (
            TaskInstanceState.SUCCESS if final_state == DagRunState.SUCCESS else TaskInstanceState.FAILED
        )
        session.flush()
        dr.dag = dag

        with mock.patch("airflow.models.dagrun.tracer", test_tracer):
            dr.update_state(session=session)

        spans = in_mem_exporter.get_finished_spans()
        assert len(spans) == 1
        span = spans[0]

        assert span.name == f"dag_run.{dr.dag_id}"
        assert span.attributes["airflow.dag_id"] == dr.dag_id
        assert span.attributes["airflow.dag_run.run_id"] == dr.run_id
        # run_type is set via the shared dagrun_trace_attributes helper
        assert span.attributes["airflow.dag_run.run_type"] == str(dr.run_type)

        expected_status = StatusCode.OK if final_state == DagRunState.SUCCESS else StatusCode.ERROR
        assert span.status.status_code == expected_status

    def test_dagrun_trace_attributes_helper(self, dag_maker, session):
        """The shared helper returns dag_id, run_id and run_type as airflow.* attributes."""
        from airflow.models.dagrun import dagrun_trace_attributes

        with dag_maker("test_trace_attrs_helper", session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        attrs = dagrun_trace_attributes(dr)
        assert attrs["airflow.dag_id"] == dr.dag_id
        assert attrs["airflow.dag_run.run_id"] == dr.run_id
        assert attrs["airflow.dag_run.run_type"] == str(dr.run_type)

    @pytest.mark.parametrize("carrier_value", [None, {}])
    def test_emit_dagrun_span_with_none_or_empty_carrier(self, dag_maker, session, carrier_value):
        """_emit_dagrun_span should emit a root span when context_carrier is None or empty.

        This happens for DagRuns created before OTel tracing was enabled, or whose
        context_carrier was cleared/backfilled to NULL. Per OTel spec, missing context
        results in a new root span rather than a crash.
        """
        in_mem_exporter = InMemorySpanExporter()
        provider = TracerProvider(id_generator=OverrideableRandomIdGenerator())
        provider.add_span_processor(SimpleSpanProcessor(in_mem_exporter))
        test_tracer = provider.get_tracer("test")

        with dag_maker("test_tracing_none_carrier", session=session) as dag:
            EmptyOperator(task_id="t1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = dr.get_task_instance("t1", session=session)
        ti.state = TaskInstanceState.SUCCESS
        session.flush()
        dr.dag = dag

        # Simulate a DagRun with missing context_carrier
        dr.context_carrier = carrier_value

        with mock.patch("airflow.models.dagrun.tracer", test_tracer):
            dr.update_state(session=session)

        # A root span should still be emitted
        spans = in_mem_exporter.get_finished_spans()
        if isinstance(carrier_value, dict):
            assert len(spans) == 1
            assert spans[0].name == f"dag_run.{dr.dag_id}"
        else:
            assert len(spans) == 0

    @pytest.mark.parametrize(
        ("dag_id", "trace_flag", "expected_spans"),
        [
            pytest.param("test_tracing_sampled", "01", 1, id="sampled-carrier-emits"),
            pytest.param("test_tracing_unsampled", "00", 0, id="unsampled-carrier-skips"),
        ],
    )
    def test_emit_dagrun_span_honors_carrier_sampling(
        self, dag_id, trace_flag, expected_spans, dag_maker, session
    ):
        """A SAMPLED carrier (flag 01) emits the dag_run span; an unsampled carrier (flag 00) is head-sampled out."""
        in_mem_exporter = InMemorySpanExporter()
        provider = TracerProvider(id_generator=OverrideableRandomIdGenerator())
        provider.add_span_processor(SimpleSpanProcessor(in_mem_exporter))
        test_tracer = provider.get_tracer("test")

        with dag_maker(dag_id, session=session) as dag:
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        dr.dag = dag
        traceparent = f"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-{trace_flag}"
        dr.context_carrier = {"traceparent": traceparent}

        with mock.patch("airflow.models.dagrun.tracer", test_tracer):
            dr._emit_dagrun_span(state=DagRunState.SUCCESS)

        assert len(in_mem_exporter.get_finished_spans()) == expected_spans

    @pytest.mark.db_test
    def test_context_carrier_includes_detail_level_from_conf(self, dag_maker):
        """DagRun created with TASK_SPAN_DETAIL_LEVEL_KEY in conf should encode the level in trace state."""
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

        from airflow._shared.observability.traces import (
            TASK_SPAN_DETAIL_LEVEL_KEY,
            get_task_span_detail_level,
        )

        with dag_maker("test_tracing_detail_level"):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(conf={TASK_SPAN_DETAIL_LEVEL_KEY: 2})

        ctx = TraceContextTextMapPropagator().extract(dr.context_carrier)
        from opentelemetry import trace

        span = trace.get_current_span(ctx)
        assert get_task_span_detail_level(span) == 2

    @pytest.mark.parametrize(
        ("conf", "expected"),
        [
            ({"airflow/trace_sampled": True}, True),
            ({"airflow/trace_sampled": False}, False),
            ({}, None),
            (None, None),
            ({"airflow/trace_sampled": "true"}, None),
            ({"airflow/trace_sampled": 1}, None),
            ({"other": True}, None),
        ],
    )
    def test_trace_sampled_override(self, conf, expected):
        """Only an explicit bool conf value is honored; anything else falls through to the sampler."""
        from airflow.models.dagrun import trace_sampled_override

        assert trace_sampled_override(conf) is expected

    @pytest.mark.parametrize("flag", [True, False])
    def test_context_carrier_honors_trace_sampled_conf(self, dag_maker, flag):
        """airflow/trace_sampled in conf forces the carrier's SAMPLED flag regardless of the sampler."""
        from opentelemetry import trace
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

        with dag_maker("test_trace_sampled_conf"):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(conf={"airflow/trace_sampled": flag})

        ctx = TraceContextTextMapPropagator().extract(dr.context_carrier)
        span_ctx = trace.get_current_span(ctx).get_span_context()
        assert span_ctx.trace_flags.sampled is flag

    @pytest.mark.parametrize(
        ("conf", "embeds"),
        [
            pytest.param(
                {DAGRUN_PARENT_TRACE_CONTEXT_KEY: f"00-{_EXTERNAL_TRACE_ID}-{_EXTERNAL_SPAN_ID}-01"},
                True,
                id="with-parent-conf-embeds",
            ),
            pytest.param(None, False, id="without-parent-conf-is-root"),
        ],
    )
    def test_context_carrier_parent_conf(self, dag_maker, conf, embeds):
        """The carrier rides the external trace only when the parent conf key is set; else a root trace."""
        with dag_maker("test_tracing_parent_conf"):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(conf=conf)

        ctx = TraceContextTextMapPropagator().extract(dr.context_carrier)
        trace_id = format(otel_trace.get_current_span(ctx).get_span_context().trace_id, "032x")
        if embeds:
            assert trace_id == _EXTERNAL_TRACE_ID
        else:
            assert trace_id != _EXTERNAL_TRACE_ID


def test_stats_tags_without_team_name(dag_maker):
    """stats_tags omits team_name when _team_name is not set."""
    with dag_maker("test_dag"):
        EmptyOperator(task_id="t1")
    dr = dag_maker.create_dagrun()
    assert dr.stats_tags == {"dag_id": "test_dag", "run_type": dr.run_type}


def test_stats_tags_with_team_name(dag_maker):
    """stats_tags includes team_name when _team_name is set."""
    with dag_maker("test_dag"):
        EmptyOperator(task_id="t1")
    dr = dag_maker.create_dagrun()
    dr._team_name = "my_team"
    assert dr.stats_tags == {"dag_id": "test_dag", "run_type": dr.run_type, "team_name": "my_team"}


def test_stats_tags_with_none_team_name(dag_maker):
    """stats_tags omits team_name when _team_name is None."""
    with dag_maker("test_dag"):
        EmptyOperator(task_id="t1")
    dr = dag_maker.create_dagrun()
    dr._team_name = None
    assert dr.stats_tags == {"dag_id": "test_dag", "run_type": dr.run_type}


def test_stats_tags_dag_tags_disabled_by_default(dag_maker, session):
    """With the flag off (the default), dag tags must not leak into metrics."""
    with dag_maker("disabled_tag_dag", tags=["production", "env:prod"], session=session):
        pass
    dr = dag_maker.create_dagrun()
    _ = dr.dag_model.tags
    assert dr.stats_tags == {"dag_id": "disabled_tag_dag", "run_type": dr.run_type}


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_without_dag_tags(dag_maker, session):
    with dag_maker("no_tags_dag", session=session):
        pass
    dr = dag_maker.create_dagrun()
    _ = dr.dag_model.tags
    assert dr.stats_tags == {"dag_id": "no_tags_dag", "run_type": dr.run_type}


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_with_standalone_dag_tag(dag_maker, session):
    with dag_maker("standalone_tag_dag", tags=["production"], session=session):
        pass
    dr = dag_maker.create_dagrun()
    _ = dr.dag_model.tags  # eager-load so _dag_tags_for_stats sees the tags
    tags = dr.stats_tags
    assert tags == {"dag_id": "standalone_tag_dag", "run_type": "manual", "production": ""}
    # run_type is the bare value, not a DagRunType enum (serializes as "manual", not "dagruntype.manual")
    assert type(tags["run_type"]) is str


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_with_key_value_dag_tag(dag_maker, session):
    with dag_maker("kv_tag_dag", tags=["env:staging"], session=session):
        pass
    dr = dag_maker.create_dagrun()
    _ = dr.dag_model.tags
    assert dr.stats_tags == {"dag_id": "kv_tag_dag", "run_type": dr.run_type, "env": "staging"}


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_builtin_keys_win_on_collision(dag_maker, session):
    with dag_maker("collision_dag", tags=["dag_id:sneaky"], session=session):
        pass
    dr = dag_maker.create_dagrun()
    _ = dr.dag_model.tags
    # built-in dag_id wins over the colliding "dag_id:sneaky" tag
    assert dr.stats_tags == {"dag_id": "collision_dag", "run_type": dr.run_type}


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_lazy_loads_dag_tags_when_not_eager_loaded(dag_maker, session):
    """When dag_model is not eager-loaded, stats_tags lazy-loads it in-session so tags still appear."""
    from sqlalchemy import inspect as sa_inspect

    with dag_maker("lazy_tag_dag", tags=["env:prod"], session=session):
        pass
    dr = dag_maker.create_dagrun()
    session.expire(dr, ["dag_model"])  # not eager-loaded
    assert "dag_model" in sa_inspect(dr).unloaded

    # lazy fallback loads dag_model.tags in-session, so the tags are still emitted
    assert dr.stats_tags == {"dag_id": "lazy_tag_dag", "run_type": dr.run_type, "env": "prod"}


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_get_running_dag_runs_to_examine_eager_loads_dag_tags(dag_maker, session):
    """With the flag on, the scheduler query eager-loads dag_model.tags so stats_tags fires no lazy load."""
    from sqlalchemy import inspect as sa_inspect

    with dag_maker("eager_tag_dag", tags=["env:prod"], session=session):
        pass
    dag_maker.create_dagrun(state=DagRunState.RUNNING)
    session.commit()

    dr = next(
        r
        for r in DagRun.get_running_dag_runs_to_examine(session=session, eagerly_load_dag_tags=True)
        if r.dag_id == "eager_tag_dag"
    )
    # dag_model and its tags are already populated — no lazy load needed at metric-emission time.
    assert "dag_model" not in sa_inspect(dr).unloaded
    assert "tags" not in sa_inspect(dr.dag_model).unloaded
    assert dr.stats_tags == {"dag_id": "eager_tag_dag", "run_type": dr.run_type, "env": "prod"}


def test_get_running_dag_runs_to_examine_does_not_starve_backfill_runs(dag_maker, session, monkeypatch):
    """A running backfill DagRun with no scheduling decision yet must not be starved out of the
    per-loop examine batch by ordinary running DagRuns, regardless of how far back in its backfill's
    own ordering it sits.

    Regression test for the scheduler ordering backfill DagRuns strictly behind every non-backfill
    DagRun (via `BackfillDagRun.sort_ordinal` nulls-first), which meant a backfill run could sit
    RUNNING indefinitely without ever having its task instances scheduled once the number of
    concurrently running non-backfill DagRuns met or exceeded `max_dagruns_per_loop_to_schedule`.
    """
    from airflow.models.backfill import Backfill, BackfillDagRun, ReprocessBehavior

    # Cap the per-loop examine batch well below the number of ordinary running DagRuns below, so the
    # old behavior (backfill always sorts last) would exclude the backfill DagRun from every batch.
    examine_limit = 5
    monkeypatch.setattr(DagRun, "DEFAULT_DAGRUNS_TO_EXAMINE", examine_limit)

    # Plenty of ordinary running DagRuns, each with a real last_scheduling_decision so none of them
    # compete on the nulls-first tier with the backfill run below.
    for i in range(examine_limit * 2):
        with dag_maker(f"busy_dag_{i}", schedule="@daily", session=session):
            pass
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        dr.last_scheduling_decision = pendulum.now("UTC")
    session.commit()

    # One backfill DagRun, freshly promoted to RUNNING: no scheduling decision has happened yet, and
    # its BackfillDagRun.sort_ordinal is deliberately large (deep in its own backfill's own ordering).
    with dag_maker("starved_backfill_dag", schedule="@daily", session=session) as dag:
        pass
    backfill = Backfill(
        dag_id=dag.dag_id,
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-10"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    session.add(backfill)
    session.flush()
    backfill_dr = dag_maker.create_dagrun(
        run_id="backfill__2021-01-10T00:00:00+00:00",
        run_type=DagRunType.BACKFILL_JOB,
        state=DagRunState.RUNNING,
        backfill_id=backfill.id,
    )
    backfill_dr.last_scheduling_decision = None
    session.add(
        BackfillDagRun(
            backfill_id=backfill.id,
            dag_run_id=backfill_dr.id,
            logical_date=backfill_dr.logical_date,
            sort_ordinal=999,
        )
    )
    session.commit()

    examined_dag_ids = {
        r.dag_id for r in DagRun.get_running_dag_runs_to_examine(session=session, eagerly_load_dag_tags=False)
    }
    assert "starved_backfill_dag" in examined_dag_ids


class TestClearPartitionRuns:
    """Direct unit tests for the clear_partition_runs model-layer function."""

    @pytest.fixture(autouse=True)
    def setup_partitioned_dag(self, dag_maker):

        clear_db_runs()
        clear_db_dags()
        with dag_maker(
            "test_cpr_dag",
            schedule=CronPartitionTimetable("0 0 * * *", timezone=pendulum.UTC),
            start_date=datetime.datetime(2026, 1, 1),
            catchup=True,
            serialized=True,
        ):
            EmptyOperator(task_id="t1")
        for day in (1, 2, 3):
            dag_maker.create_dagrun(
                run_id=f"cpr_run_{day}",
                state=DagRunState.SUCCESS,
                logical_date=None,
                partition_date=datetime.datetime(2026, 1, day, tzinfo=pendulum.UTC),
                partition_key=f"2026-01-0{day}T00:00:00",
            )
        dag_maker.sync_dagbag_to_db()
        self._serialized_dag = SerializedDagModel.get_dag("test_cpr_dag")
        yield
        clear_db_runs()
        clear_db_dags()

    def _get_run(self, run_id: str, session) -> DagRun:
        return session.scalar(select(DagRun).where(DagRun.run_id == run_id))

    def test_selector_run_id_clears_single_run(self, session):
        cleared, tis = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id="cpr_run_2",
            partition_key=None,
            partition_date_start=None,
            partition_date_end=None,
            clear_tis=False,
            dry_run=False,
            session=session,
        )

        assert cleared == 1
        assert tis == 0
        run = self._get_run("cpr_run_2", session)
        assert run.partition_key is None
        assert run.partition_date is None
        # Other runs untouched.
        run_1 = self._get_run("cpr_run_1", session)
        assert run_1.partition_key == "2026-01-01T00:00:00"

    def test_selector_partition_key_clears_matching_run(self, session):
        cleared, tis = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id=None,
            partition_key="2026-01-03T00:00:00",
            partition_date_start=None,
            partition_date_end=None,
            clear_tis=False,
            dry_run=False,
            session=session,
        )

        assert cleared == 1
        run = self._get_run("cpr_run_3", session)
        assert run.partition_key is None
        # Other runs untouched.
        run_1 = self._get_run("cpr_run_1", session)
        assert run_1.partition_key == "2026-01-01T00:00:00"

    def test_selector_date_window_clears_range(self, session):
        cleared, tis = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id=None,
            partition_key=None,
            partition_date_start=datetime.datetime(2026, 1, 2, tzinfo=pendulum.UTC),
            partition_date_end=datetime.datetime(2026, 1, 3, tzinfo=pendulum.UTC),
            clear_tis=False,
            dry_run=False,
            session=session,
        )

        assert cleared == 2
        run_2 = self._get_run("cpr_run_2", session)
        assert run_2.partition_key is None
        run_3 = self._get_run("cpr_run_3", session)
        assert run_3.partition_key is None
        # Out-of-range run untouched.
        run_1 = self._get_run("cpr_run_1", session)
        assert run_1.partition_key == "2026-01-01T00:00:00"

    def test_dry_run_returns_correct_count_without_db_changes(self, session):
        cleared, tis = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id=None,
            partition_key=None,
            partition_date_start=datetime.datetime(2026, 1, 1, tzinfo=pendulum.UTC),
            partition_date_end=datetime.datetime(2026, 1, 3, tzinfo=pendulum.UTC),
            clear_tis=False,
            dry_run=True,
            session=session,
        )

        assert cleared == 3
        assert tis == 0
        # DB unchanged.
        for run_id, expected_key in [
            ("cpr_run_1", "2026-01-01T00:00:00"),
            ("cpr_run_2", "2026-01-02T00:00:00"),
            ("cpr_run_3", "2026-01-03T00:00:00"),
        ]:
            run = self._get_run(run_id, session)
            assert run.partition_key == expected_key

    def test_cross_dag_isolation(self, dag_maker, session):
        """Runs from another dag sharing the same run_id are not affected."""

        bystander_dag_id = "test_cpr_bystander_dag"
        with dag_maker(
            bystander_dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone=pendulum.UTC),
            start_date=datetime.datetime(2026, 1, 1),
            serialized=True,
        ):
            EmptyOperator(task_id="t1")
        dag_maker.create_dagrun(
            run_id="cpr_run_2",
            state=DagRunState.SUCCESS,
            logical_date=None,
            partition_date=datetime.datetime(2026, 1, 2, tzinfo=pendulum.UTC),
            partition_key="bystander-key",
        )
        dag_maker.sync_dagbag_to_db()

        cleared, _ = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id="cpr_run_2",
            partition_key=None,
            partition_date_start=None,
            partition_date_end=None,
            clear_tis=False,
            dry_run=False,
            session=session,
        )

        assert cleared == 1
        bystander_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == bystander_dag_id, DagRun.run_id == "cpr_run_2")
        )
        assert bystander_run.partition_key == "bystander-key"

    def test_callback_called_once_per_matched_run_before_mutation(self, session):
        calls: list[tuple[str, bool, str | None]] = []

        def capture(run: DagRun, had_partition_fields: bool) -> None:
            calls.append((run.run_id, had_partition_fields, run.partition_key))

        clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id=None,
            partition_key=None,
            partition_date_start=datetime.datetime(2026, 1, 1, tzinfo=pendulum.UTC),
            partition_date_end=datetime.datetime(2026, 1, 3, tzinfo=pendulum.UTC),
            clear_tis=False,
            dry_run=False,
            session=session,
            on_run_matched=capture,
        )

        assert len(calls) == 3
        for run_id, had_partition_fields, old_partition_key in calls:
            assert had_partition_fields is True
            assert old_partition_key is not None, (
                f"run {run_id}: callback saw None partition_key (mutation before callback)"
            )

    def test_callback_had_partition_fields_false_for_already_cleared_run(self, dag_maker, session):
        dag_maker.create_dagrun(
            run_id="cpr_already_cleared",
            state=DagRunState.SUCCESS,
            logical_date=None,
            partition_date=None,
            partition_key=None,
        )
        dag_maker.sync_dagbag_to_db()

        calls: list[tuple[str, bool]] = []

        def capture(run: DagRun, had_partition_fields: bool) -> None:
            calls.append((run.run_id, had_partition_fields))

        clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_cpr_dag",
            run_id="cpr_already_cleared",
            partition_key=None,
            partition_date_start=None,
            partition_date_end=None,
            clear_tis=False,
            dry_run=False,
            session=session,
            on_run_matched=capture,
        )

        assert calls == [("cpr_already_cleared", False)]

    def test_chunk_boundary_at_cap(self, dag_maker, session):
        """2 DRs × 3 TIs = 6 TIs == chunk size → clear_task_instances called once."""

        clear_db_runs()
        clear_db_dags()
        with dag_maker(
            "test_cpr_chunk_at_cap",
            schedule=CronPartitionTimetable("0 0 * * *", timezone=pendulum.UTC),
            start_date=datetime.datetime(2024, 1, 1),
            catchup=True,
            serialized=True,
        ):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
            EmptyOperator(task_id="t3")
        for i in range(2):
            dag_maker.create_dagrun(
                run_id=f"cpr_cap_run_{i:04d}",
                state=DagRunState.SUCCESS,
                logical_date=None,
                partition_date=datetime.datetime(2024, 1, 1, tzinfo=pendulum.UTC)
                + datetime.timedelta(days=i),
                partition_key=f"cap-key-{i:04d}",
            )
        dag_maker.sync_dagbag_to_db()
        serialized_dag = SerializedDagModel.get_dag("test_cpr_chunk_at_cap")

        with (
            mock.patch("airflow.models.dagrun._TI_CHUNK_SIZE", 6),
            mock.patch(
                "airflow.models.taskinstance.clear_task_instances_for_runs", autospec=True
            ) as mock_cti,
        ):
            cleared, tis = clear_partition_runs(
                dag=serialized_dag,
                dag_id="test_cpr_chunk_at_cap",
                run_id=None,
                partition_key=None,
                partition_date_start=datetime.datetime(2024, 1, 1, tzinfo=pendulum.UTC),
                partition_date_end=datetime.datetime(2025, 12, 31, tzinfo=pendulum.UTC),
                clear_tis=True,
                dry_run=False,
                session=session,
            )

        assert cleared == 2
        assert [len(c.args[0]) for c in mock_cti.mock_calls] == [6]

    def test_chunk_boundary_over_cap(self, dag_maker, session):
        """3 DRs × 3 TIs = 9 TIs > chunk size 6 → two calls: [6, 3]."""

        clear_db_runs()
        clear_db_dags()
        with dag_maker(
            "test_cpr_chunk_over_cap",
            schedule=CronPartitionTimetable("0 0 * * *", timezone=pendulum.UTC),
            start_date=datetime.datetime(2024, 1, 1),
            catchup=True,
            serialized=True,
        ):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
            EmptyOperator(task_id="t3")
        for i in range(3):
            dag_maker.create_dagrun(
                run_id=f"cpr_over_run_{i:04d}",
                state=DagRunState.SUCCESS,
                logical_date=None,
                partition_date=datetime.datetime(2024, 1, 1, tzinfo=pendulum.UTC)
                + datetime.timedelta(days=i),
                partition_key=f"over-key-{i:04d}",
            )
        dag_maker.sync_dagbag_to_db()
        serialized_dag = SerializedDagModel.get_dag("test_cpr_chunk_over_cap")

        with (
            mock.patch("airflow.models.dagrun._TI_CHUNK_SIZE", 6),
            mock.patch(
                "airflow.models.taskinstance.clear_task_instances_for_runs", autospec=True
            ) as mock_cti,
        ):
            clear_partition_runs(
                dag=serialized_dag,
                dag_id="test_cpr_chunk_over_cap",
                run_id=None,
                partition_key=None,
                partition_date_start=datetime.datetime(2024, 1, 1, tzinfo=pendulum.UTC),
                partition_date_end=datetime.datetime(2025, 12, 31, tzinfo=pendulum.UTC),
                clear_tis=True,
                dry_run=False,
                session=session,
            )

        assert [len(c.args[0]) for c in mock_cti.mock_calls] == [6, 3]

    def test_date_window_with_dag_none_raises_value_error(self, session):
        """Date-window selector requires a loaded Dag; dag=None must raise ValueError."""
        with pytest.raises(ValueError, match="date-window selector requires"):
            clear_partition_runs(
                dag=None,
                dag_id="test_cpr_dag",
                run_id=None,
                partition_key=None,
                partition_date_start=datetime.datetime(2026, 1, 1, tzinfo=pendulum.UTC),
                partition_date_end=datetime.datetime(2026, 1, 3, tzinfo=pendulum.UTC),
                clear_tis=False,
                dry_run=False,
                session=session,
            )


@pytest.mark.db_test
class TestApplyPartitionDateWindowSubDay:
    """apply_partition_date_window preserves sub-day precision for hourly partitioned Dags."""

    @pytest.fixture(autouse=True)
    def setup_hourly_dag(self, dag_maker):
        clear_db_runs()
        clear_db_dags()
        with dag_maker(
            "test_subday_dag",
            schedule=CronPartitionTimetable("0 * * * *", timezone=pendulum.UTC),
            start_date=datetime.datetime(2026, 1, 1),
            catchup=True,
            serialized=True,
        ):
            EmptyOperator(task_id="t1")
        for hour in (6, 8, 10):
            dag_maker.create_dagrun(
                run_id=f"subday_run_{hour:02d}",
                state=DagRunState.SUCCESS,
                logical_date=None,
                partition_date=datetime.datetime(2026, 1, 1, hour, tzinfo=pendulum.UTC),
                partition_key=f"2026-01-01T{hour:02d}:00:00",
            )
        dag_maker.sync_dagbag_to_db()
        self._serialized_dag = SerializedDagModel.get_dag("test_subday_dag")
        yield
        clear_db_runs()
        clear_db_dags()

    def _get_run(self, run_id: str, session) -> DagRun:
        return session.scalar(select(DagRun).where(DagRun.run_id == run_id))

    def test_narrow_window_selects_only_matching_partition(self, session):
        """A one-hour window clears exactly the matching tick, not the entire day."""
        cleared, _ = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_subday_dag",
            run_id=None,
            partition_key=None,
            partition_date_start=datetime.datetime(2026, 1, 1, 8, tzinfo=pendulum.UTC),
            partition_date_end=datetime.datetime(2026, 1, 1, 8, tzinfo=pendulum.UTC),
            clear_tis=False,
            dry_run=False,
            session=session,
        )
        assert cleared == 1
        assert self._get_run("subday_run_06", session).partition_key == "2026-01-01T06:00:00"
        assert self._get_run("subday_run_08", session).partition_key is None
        assert self._get_run("subday_run_10", session).partition_key == "2026-01-01T10:00:00"

    def test_multi_hour_window_selects_range(self, session):
        """A window spanning 06:00–10:00 clears all three hourly partitions."""
        cleared, _ = clear_partition_runs(
            dag=self._serialized_dag,
            dag_id="test_subday_dag",
            run_id=None,
            partition_key=None,
            partition_date_start=datetime.datetime(2026, 1, 1, 6, tzinfo=pendulum.UTC),
            partition_date_end=datetime.datetime(2026, 1, 1, 10, tzinfo=pendulum.UTC),
            clear_tis=False,
            dry_run=False,
            session=session,
        )
        assert cleared == 3


class TestGetOrCreateDagrun:
    @pytest.fixture(autouse=True)
    def _clean_db(self):
        clear_db_runs()
        clear_db_dags()
        yield
        clear_db_runs()
        clear_db_dags()

    def test_none_logical_date_keeps_unrelated_runs(self, dag_maker, session):
        with dag_maker("test_get_or_create_dagrun", serialized=True):
            EmptyOperator(task_id="t1")
        dag_maker.create_dagrun(run_id="manual__existing", logical_date=None, state=DagRunState.SUCCESS)
        now = timezone.utcnow()

        created = get_or_create_dagrun(
            dag=dag_maker.serialized_dag,
            run_id="__airflow_temporary_run_x",
            logical_date=None,
            data_interval=None,
            run_after=now,
            conf=None,
            triggered_by=DagRunTriggeredByType.CLI,
            triggering_user_name=None,
            start_date=now,
            session=session,
        )

        assert created.run_id == "__airflow_temporary_run_x"
        run_ids = set(
            session.scalars(select(DagRun.run_id).where(DagRun.dag_id == "test_get_or_create_dagrun"))
        )
        assert run_ids == {"manual__existing", "__airflow_temporary_run_x"}
        existing_ti_count = session.scalar(
            select(func.count()).select_from(TaskInstance).where(TaskInstance.run_id == "manual__existing")
        )
        assert existing_ti_count == 1


def test_scheduling_decisions_do_not_redeserialize_the_dag_per_pass(dag_maker, session):
    with dag_maker(session=session, serialized=True):
        producer = EmptyOperator(task_id="producer")
        mapped = MockOperator.partial(task_id="mapped").expand(arg2=[1, 2])
        producer >> mapped >> EmptyOperator(task_id="reduce")
    dr = dag_maker.create_dagrun()
    dr.dag = DBDagBag().get_dag_for_run(dr, session=session)

    with mock.patch.object(
        DagSerialization, "from_dict", autospec=True, side_effect=DagSerialization.from_dict
    ) as read:
        for _ in range(3):
            dr.task_instance_scheduling_decisions(session=session)

    assert read.call_count == 0


def test_integrity_does_not_create_members_at_draining_gate_coordinates(completed_loop, dag_maker, session):
    dr, loop, complete_pass = completed_loop
    gates = {
        ti.region_index: ti
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == loop.gate_task_id
    }
    gates[5].state = State.RUNNING
    session.flush()
    clear_loop_task_instances([gates[3]], downstream=False, session=session)

    @task_group
    def body():
        (
            EmptyOperator(task_id="prepare")
            >> EmptyOperator(task_id="process")
            >> EmptyOperator(task_id="consume")
            >> EmptyOperator(task_id="new")
        )

    with dag_maker(serialized=True, session=session):
        create_loop(body, max_iterations=5, until=lambda loop: True)
    version = DagVersion.get_latest_version(dr.dag_id, session=session).id
    dr.dag = DBDagBag().get_dag(version_id=version, session=session)

    dr.verify_integrity(session=session, dag_version_id=version)

    assert gates[5].state == State.RESTARTING
    assert set(
        session.scalars(
            select(TaskInstance.region_index).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.run_id == dr.run_id,
                TaskInstance.task_id == "body.new",
            )
        )
    ) == {1, 2, 3}


def test_run_stays_running_after_clearing_a_gate_while_the_last_pass_is_running(completed_loop, session):
    dr, loop, _ = completed_loop
    gates = {
        ti.region_index: ti
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == loop.gate_task_id
    }
    assert sorted(gates) == [1, 2, 3, 4, 5], "Checking pre-conditions: every pass has a gate"
    # Pretend the last pass's gate is still running, so that clearing an earlier gate supersedes it and
    # leaves it RESTARTING until its worker acknowledges the termination.
    gates[5].state = State.RUNNING
    session.flush()
    clear_loop_task_instances([gates[3]], downstream=False, session=session)
    dr.dag = DBDagBag().get_dag_for_run(dr, session=session)

    assert gates[5].state == State.RESTARTING

    dr.update_state(session=session)

    assert dr.state == DagRunState.RUNNING


def test_run_stays_running_when_clearing_an_early_gate_restarts_a_running_body_task(completed_loop, session):
    dr, loop, _ = completed_loop
    members = {(ti.task_id, ti.region_index): ti for ti in dr.get_task_instances(session=session)}
    # `completed_loop` creates and completes every pass up front, but a real loop creates pass N + 1 only
    # when gate N completes. Remove pass 5 so that pass 4 is the last pass and is still in progress.
    for ti in [ti for (_, index), ti in members.items() if index == 5]:
        session.delete(ti)
    # Pass 4 is mid-flight: its `process` task is running and `consume` and the gate have not started.
    for task_id in ("body.consume", loop.gate_task_id):
        members[task_id, 4].state = None
    members["body.process", 4].state = State.RUNNING
    session.flush()
    assert {ti.region_index for ti in dr.get_task_instances(session=session)} == {1, 2, 3, 4}, (
        "Checking pre-conditions: pass 4 is the last pass"
    )
    # Clearing gate 2 supersedes passes 3 and 4: `prepare[4]` is archived and the running `process[4]`
    # goes RESTARTING, so it is left with no live upstream while it waits for its worker to acknowledge.
    clear_loop_task_instances(
        [members[loop.gate_task_id, 2]], downstream=False, dag_run_state=False, session=session
    )
    dr.dag = DBDagBag().get_dag_for_run(dr, session=session)

    assert members["body.process", 4].state == State.RESTARTING
    assert members["body.prepare", 4].working_set is None

    dr.update_state(session=session)

    assert dr.state == DagRunState.RUNNING


def test_rerun_gate_continues_while_superseded_later_passes_terminate(completed_loop, session):
    dr, loop, _ = completed_loop
    gates = {
        ti.region_index: ti
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == loop.gate_task_id
    }
    gates[5].state = State.RUNNING
    session.flush()
    clear_loop_task_instances([gates[3]], downstream=False, session=session)
    rerun = session.get(TaskInstance, gates[3].id)
    rerun.state = State.SUCCESS
    session.flush()
    group, _ = TaskCoordinateResolver(DBDagBag(), session).loop_context(rerun)

    dr.complete_loop_gate(rerun, group, State.SUCCESS, stop=False, reason=None, session=session)

    assert gates[5].state == State.RESTARTING
    assert session.scalars(
        select(TaskInstance.state).where(
            TaskInstance.dag_id == dr.dag_id,
            TaskInstance.run_id == dr.run_id,
            TaskInstance.task_id == "body.prepare",
            TaskInstance.region_index == 4,
        )
    ).all() == [None]


@pytest.mark.parametrize(
    ("index", "state", "stored"),
    [(5, State.SUCCESS, ["why"]), (5, State.FAILED, ["why"]), (3, State.SUCCESS, []), (3, State.FAILED, [])],
    ids=["last-success", "last-failed", "earlier-success", "earlier-failed"],
)
def test_complete_loop_gate_records_the_reason_only_without_a_later_pass(
    completed_loop, session, index, state, stored
):
    dr, loop, _ = completed_loop
    gate = next(
        ti
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == loop.gate_task_id and ti.region_index == index
    )
    resolver = TaskCoordinateResolver(DBDagBag(), session)
    group, _ = resolver.loop_context(gate)
    before = len(dr.get_task_instances(session=session))

    dr.complete_loop_gate(gate, group, state, stop=index == 5, reason="why", session=session)

    assert len(dr.get_task_instances(session=session)) == before
    assert (
        session.scalars(
            select(XComModelV2.value).where(
                XComModelV2.task_instance_id == gate.id, XComModelV2.key == LOOP_DECISION_REASON_KEY
            )
        ).all()
        == stored
    )


@pytest.fixture
def locked_dag_run_keys(session):
    locked: list[list[tuple[str, str]]] = []

    @event.listens_for(session, "do_orm_execute")
    def record_dag_run_locks(orm_execute_state):
        statement = orm_execute_state.statement
        if (
            getattr(statement, "_for_update_arg", None) is not None
            and DagRun.__table__ in statement.get_final_froms()
        ):
            locked.append(next(iter(statement.compile().params.values())))

    yield locked
    event.remove(session, "do_orm_execute", record_dag_run_locks)


@pytest.fixture
def two_runs(dag_maker, session):
    with dag_maker("lock_dag_runs"):
        EmptyOperator(task_id="task")
    dag_maker.create_dagrun(run_id="first", logical_date=DEFAULT_DATE)
    dag_maker.create_dagrun(run_id="second", logical_date=DEFAULT_DATE + datetime.timedelta(days=1))
    session.commit()
    return ("lock_dag_runs", "first"), ("lock_dag_runs", "second")


def test_lock_dag_runs_locks_each_run_once_per_transaction(session, two_runs, locked_dag_run_keys):
    first, second = two_runs

    lock_dag_runs(session, [second, first])
    lock_dag_runs(session, [first])
    lock_dag_runs(session, [first], refresh=True)
    session.commit()
    lock_dag_runs(session, [first])

    assert locked_dag_run_keys == [[first, second], [first], [first]]


@pytest.mark.backend("mysql", "postgres")
def test_lock_dag_runs_locks_again_after_a_savepoint_rolls_back(session, two_runs, locked_dag_run_keys):
    first, _ = two_runs

    savepoint = session.begin_nested()
    lock_dag_runs(session, [first])
    savepoint.rollback()
    lock_dag_runs(session, [first])

    assert locked_dag_run_keys == [[first], [first]]


@mock.patch.object(TI, "are_dependencies_met", autospec=True)
def test_task_instance_scheduling_decisions_skips_retry_not_yet_due(mock_deps_met, dag_maker, session):
    with dag_maker(session=session):
        EmptyOperator(task_id="retrying", retries=2, retry_delay=datetime.timedelta(minutes=10))
    dr = dag_maker.create_dagrun(session=session)
    ti = dr.get_task_instance("retrying", session=session)
    ti.try_number = 1
    ti.end_date = timezone.utcnow()
    ti.state = TaskInstanceState.UP_FOR_RETRY
    successor = ti.prepare_db_for_next_try(session)
    successor.retry_at = None
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)

    assert decision.schedulable_tis == []
    mock_deps_met.assert_not_called()
    assert successor.retry_at == ti.end_date + datetime.timedelta(minutes=10)

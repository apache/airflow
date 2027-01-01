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

import contextlib
import datetime
import functools
import json
import operator
import pathlib
import re
import threading
from typing import TYPE_CHECKING, cast
from unittest import mock
from unittest.mock import patch

import pendulum
import pytest
import sqlalchemy as sa
import time_machine
import uuid6
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from sqlalchemy import create_engine, delete, event, func, inspect as sa_inspect, select, text, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session, lazyload, load_only
from sqlalchemy.orm.attributes import set_committed_value
from sqlalchemy.orm.state import InstanceState
from sqlalchemy.pool import NullPool

from airflow import plugins_manager, settings
from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow._shared.observability.traces import new_dagrun_trace_carrier, new_task_run_carrier
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.asset import AssetProfile
from airflow.assets.manager import asset_manager
from airflow.exceptions import (
    AirflowException,
    AirflowSkipException,
    NotMapped,
)
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.listeners.listener import get_listener_manager
from airflow.models.asset import (
    AssetActive,
    AssetAliasModel,
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
    DagScheduleAssetReference,
    PartitionedAssetKeyLog,
)
from airflow.models.callback import Callback
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun, lock_dag_runs
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.log import Log
from airflow.models.pool import Pool
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import (
    TaskInstance,
    TaskInstance as TI,
    TaskInstanceNote,
    _stop_remaining_tasks,
    clear_loop_task_instances,
    clear_task_instances,
    find_relevant_relatives,
)
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.trigger import Trigger
from airflow.models.variable import Variable
from airflow.models.xcom import LazyXComSelectSequence, XComModel, XComModelV2, build_xcom_read_query
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    BaseOperator,
    BaseSensorOperator,
    ExceptionRetryPolicy,
    IdentityMapper,
    Metadata,
    PartitionedAssetTimetable,
    RetryRule,
    Variable as SdkVariable,
    task,
    task_group,
)
from airflow.sdk.api.datamodels._generated import AssetEventResponse, AssetResponse
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import (
    DAGRUN_CREATED_TIMING,
    DAGRUN_QUEUED_TIMING,
    BaseDeadlineReference,
    DeadlineReference,
    VariableInterval,
)
from airflow.sdk.definitions.param import process_params
from airflow.sdk.definitions.retry_policy import RetryAction
from airflow.sdk.definitions.taskgroup import TaskGroup
from airflow.sdk.exceptions import AirflowSensorTimeout
from airflow.sdk.execution_time.comms import AssetEventsResult, SetXCom
from airflow.sdk.execution_time.supervisor import InProcessTestSupervisor
from airflow.sdk.serde import serialize
from airflow.serialization.definitions.assets import SerializedAsset
from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.encoders import encode_deadline_reference, ensure_serialized_asset
from airflow.serialization.serialized_objects import OperatorSerialization, create_scheduler_operator
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.dependencies_deps import REQUEUEABLE_DEPS, RUNNING_DEPS
from airflow.ti_deps.dependencies_states import RUNNABLE_STATES
from airflow.ti_deps.deps.base_ti_dep import TIDepStatus
from airflow.ti_deps.deps.ready_to_reschedule import ReadyToRescheduleDep
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep, _UpstreamTIStates
from airflow.timetables.simple import PartitionedAtRuntime
from airflow.utils.session import create_session, provide_session
from airflow.utils.state import DagRunState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils import db
from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects, count_queries
from tests_common.test_utils.attempt_ownership import (
    COORDINATES,
    CURRENT_ID,
    HISTORY_ID,
    ownership_session as ownership_session,
)
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_runs
from tests_common.test_utils.mapping import expand_mapped_task_instances
from tests_common.test_utils.mock_operators import MockOperator
from tests_common.test_utils.taskinstance import (
    create_task_instance as _create_task_instance,
    run_task_instance,
)
from unit.models import DEFAULT_DATE

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from tests_common.pytest_plugin import DagMaker

pytestmark = [pytest.mark.db_test, pytest.mark.need_serialized_dag, pytest.mark.want_activate_assets]


@pytest.fixture
def test_pool():
    with create_session() as session:
        test_pool = Pool(pool="test_pool", slots=1, include_deferred=False)
        session.add(test_pool)
        session.flush()
        yield test_pool
        session.rollback()


@pytest.fixture
def task_reschedules_for_ti():
    def wrapper(ti):
        with create_session() as session:
            return session.scalars(TaskReschedule.stmt_for_task_instance(ti=ti, descending=False)).all()

    return wrapper


class CallbackWrapper:
    task_id: str | None = None
    dag_id: str | None = None
    logical_date: datetime.datetime | None = None
    task_state_in_callback: str | None = None
    callback_ran = False

    def wrap_task_instance(self, ti):
        self.task_id = ti.task_id
        self.dag_id = ti.dag_id
        self.logical_date = ti.logical_date
        self.task_state_in_callback = ""
        self.callback_ran = False

    def success_handler(self, context):
        self.callback_ran = True
        self.task_state_in_callback = context["ti"].state


@pytest.fixture(autouse=True)
def clean_db():
    db.clear_db_dags()
    db.clear_db_pools()
    db.clear_db_runs()
    db.clear_rendered_ti_fields()
    db.clear_db_task_reschedule()
    db.clear_db_assets()
    db.clear_db_xcom()
    db.clear_db_pakl()
    db.clear_db_apdr()
    db.clear_db_assets()
    db.clear_db_logs()


@pytest.mark.parametrize("bulk", [False, True])
@pytest.mark.parametrize(
    "index_fields", [{"region_index": 4}, {"map_index": 4}, {"map_index": 4, "region_index": 4}]
)
def test_canonical_region_index_is_persisted_for_new_task_instances(dag_maker, session, bulk, index_fields):
    with dag_maker(serialized=True) as dag:
        EmptyOperator(task_id="canonical")
    dr = dag_maker.create_dagrun()
    original = dr.task_instances[0]
    task = dag.get_task("canonical")
    kwargs = dict(task=task, run_id=dr.run_id, dag_version_id=original.dag_version_id, **index_fields)
    if bulk:
        row = TaskInstance.insert_mapping(**kwargs, dag_run=dr)
        session.bulk_insert_mappings(TaskInstance, [row])
    else:
        session.add(TaskInstance(**kwargs))
    session.flush()

    ti = session.scalar(select(TaskInstance).where(TaskInstance.region_index == 4))
    assert ti is not None
    assert ti.id != original.id
    assert ti.region_index == 4


@pytest.mark.parametrize("bulk", [False, True])
def test_conflicting_task_instance_index_names_are_rejected(dag_maker, bulk):
    with dag_maker(serialized=True) as dag:
        EmptyOperator(task_id="canonical")
    dr = dag_maker.create_dagrun()
    kwargs = dict(
        task=dag.get_task("canonical"),
        run_id=dr.run_id,
        dag_version_id=dr.task_instances[0].dag_version_id,
        map_index=2,
        region_index=3,
    )
    constructor = TaskInstance.insert_mapping if bulk else TaskInstance
    if bulk:
        kwargs["dag_run"] = dr
    with pytest.raises(ValueError, match="map_index.*region_index"):
        constructor(**kwargs)


@pytest.fixture
def legacy_mapped_ti(dag_maker, session):
    with dag_maker("legacy_mapping", serialized=True):
        MockOperator.partial(task_id="mapped").expand(arg2=[1])
    dr = dag_maker.create_dagrun()
    session.execute(delete(TI).where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id))
    session.execute(delete(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id))
    ti = TI(
        dag_maker.serialized_dag.get_task("mapped"),
        run_id=dr.run_id,
        dag_version_id=dr.created_dag_version_id,
        region_index=0,
        state=TaskInstanceState.SUCCESS,
    )
    session.add(ti)
    session.flush()
    return dr, ti


@pytest.mark.parametrize("whole_task", [False, True])
def test_legacy_width_one_clear_distinguishes_whole_task(dag_maker, session, legacy_mapped_ti, whole_task):
    dr, ti = legacy_mapped_ti
    old_id = ti.id

    dag_maker.serialized_dag.clear(
        task_ids=["mapped"] if whole_task else [("mapped", 0)], run_id=dr.run_id, session=session
    )
    session.flush()

    old = session.get(TI, old_id)
    assert old.working_set is None
    assert old.region_id.int == 0
    assert old.region_index == 0
    regions = session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).all()
    live_query = select(TI).where(TI.dag_id == dr.dag_id, TI.working_set.is_(True))
    if whole_task:
        assert old.archived_reason == "superseded"
        assert len(regions) == 1
        assert regions[0].node_id == "mapped"
        assert regions[0].forked_from_region_id is None
        placeholder = session.scalars(live_query).one()
        assert (placeholder.region_id, placeholder.region_index) == (regions[0].id, -1)
        dr.task_instance_scheduling_decisions(session=session)
        dr.task_instance_scheduling_decisions(session=session)
        live = session.scalars(live_query).one()
        assert live.region_id == regions[0].id
        assert live.region_index == 0
    else:
        assert old.archived_reason == "retry"
        assert not regions
        live = session.scalars(live_query).one()
        assert live.id != old_id
        assert live.region_id.int == 0
        assert live.region_index == 0


@pytest.mark.parametrize("state", [None, State.SCHEDULED, State.QUEUED, State.UP_FOR_RETRY])
def test_legacy_whole_clear_archives_pending_execution_in_place(dag_maker, session, legacy_mapped_ti, state):
    dr, ti = legacy_mapped_ti
    ti.state = state
    session.flush()
    old_id = ti.id

    dag_maker.serialized_dag.clear(task_ids=["mapped"], run_id=dr.run_id, session=session)
    session.flush()

    archived = session.get(TI, old_id)
    assert archived.archived_reason == "superseded"
    assert archived.working_set is None
    assert archived.state == state
    assert (archived.start_date, archived.end_date) == (None, None)


def test_legacy_whole_clear_on_latest_version_keeps_run_reset(dag_maker, session, legacy_mapped_ti):
    dr, _ = legacy_mapped_ti
    dr.state = DagRunState.SUCCESS
    session.flush()

    dag_maker.serialized_dag.clear(
        task_ids=["mapped"], run_id=dr.run_id, run_on_latest_version=True, session=session
    )
    session.flush()

    assert dr.state == DagRunState.QUEUED
    assert dr.clear_number == 1


@pytest.mark.parametrize("width", [1, 2])
def test_legacy_whole_clear_continues_try_numbers_of_archived_rows(dag_maker, session, width):
    with dag_maker("legacy_try_numbers", serialized=True):
        MockOperator.partial(task_id="mapped").expand(arg2=list(range(width)))
    dr = dag_maker.create_dagrun()
    session.execute(delete(TI).where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id))
    session.execute(delete(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id))
    session.add_all(
        TI(
            dag_maker.serialized_dag.get_task("mapped"),
            run_id=dr.run_id,
            dag_version_id=dr.created_dag_version_id,
            region_index=index,
            state=TaskInstanceState.SUCCESS,
        )
        for index in range(width)
    )
    session.flush()
    for legacy in session.scalars(select(TI).where(TI.dag_id == dr.dag_id)):
        legacy.try_number = 1
    session.flush()

    dag_maker.serialized_dag.clear(task_ids=["mapped"], run_id=dr.run_id, session=session)
    session.flush()
    dr.task_instance_scheduling_decisions(session=session)
    dr.task_instance_scheduling_decisions(session=session)

    live = session.scalars(select(TI).where(TI.dag_id == dr.dag_id, TI.working_set.is_(True))).all()
    assert sorted((ti.region_index, ti.try_number) for ti in live) == [(index, 2) for index in range(width)]


@pytest.mark.parametrize("replacement_task_id", ["mapped", "different"])
def test_legacy_reconciliation_does_not_revive_removed_mapping(
    dag_maker, session, legacy_mapped_ti, replacement_task_id
):
    dr, _ = legacy_mapped_ti
    dag_maker.serialized_dag.clear(task_ids=["mapped"], run_id=dr.run_id, session=session)
    session.commit()
    region = session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).one()

    with dag_maker(dr.dag_id, serialized=True):
        EmptyOperator(task_id=replacement_task_id)
    version = DagVersion.get_latest_version(dr.dag_id, session=session)
    dr.created_dag_version_id = version.id
    dr.dag = dag_maker.serialized_dag
    session.flush()

    dr.verify_integrity(dag_version_id=version.id, session=session)
    dr.verify_integrity(dag_version_id=version.id, session=session)
    dr.task_instance_scheduling_decisions(session=session)

    region_tis = session.scalars(select(TI).where(TI.region_id == region.id)).all()
    assert {ti.state for ti in region_tis} <= {TaskInstanceState.REMOVED}
    assert session.scalars(select(DynamicRegion).where(DynamicRegion.dag_id == dr.dag_id)).all() == [region]


def _delete_task_instances_from_another_connection(
    session: Session, dag_id: str, task_id: str | None = None
) -> bool:
    """Delete the Dag's task instances, or only a task's, on a second SQLite connection; False if it is locked."""
    engine = create_engine(session.get_bind().engine.url, connect_args={"timeout": 0}, poolclass=NullPool)
    table = TI.__table__
    statement = delete(table).where(table.c.dag_id == dag_id)
    if task_id is not None:
        statement = statement.where(table.c.task_id == task_id)
    try:
        with engine.begin() as connection:
            connection.execute(statement)
    except OperationalError as error:
        if "database is locked" not in str(error):
            raise
        return False
    finally:
        engine.dispose()
    return True


class TestTaskInstance:
    def setup_method(self):
        # We don't want to store any code for (test) dags created in this file
        with patch.object(settings, "STORE_DAG_CODE", False):
            yield

    @pytest.mark.need_serialized_dag(False)
    def test_set_task_dates(self, dag_maker):
        """
        Test that tasks properly take start/end dates from DAGs
        """
        with dag_maker("dag", end_date=DEFAULT_DATE + datetime.timedelta(days=10)) as dag:
            pass

        op1 = EmptyOperator(task_id="op_1")
        assert op1.start_date is None
        assert op1.end_date is None

        # dag should assign its dates to op1 because op1 has no dates
        dag.add_task(op1)
        dag_maker.create_dagrun()
        assert op1.start_date == dag.start_date
        assert op1.end_date == dag.end_date

        op2 = EmptyOperator(
            task_id="op_2",
            start_date=DEFAULT_DATE - datetime.timedelta(days=1),
            end_date=DEFAULT_DATE + datetime.timedelta(days=11),
        )

        # dag should assign its dates to op2 because they are more restrictive
        dag.add_task(op2)
        assert op2.start_date == dag.start_date
        assert op2.end_date == dag.end_date

        op3 = EmptyOperator(
            task_id="op_3",
            start_date=DEFAULT_DATE + datetime.timedelta(days=1),
            end_date=DEFAULT_DATE + datetime.timedelta(days=9),
        )
        # op3 should keep its dates because they are more restrictive
        dag.add_task(op3)
        assert op3.start_date == DEFAULT_DATE + datetime.timedelta(days=1)
        assert op3.end_date == DEFAULT_DATE + datetime.timedelta(days=9)

    @pytest.mark.need_serialized_dag(False)
    def test_set_dag(self, dag_maker):
        """
        Test assigning Operators to Dags, including deferred assignment
        """
        with dag_maker("dag") as dag:
            pass
        with dag_maker("dag2") as dag2:
            pass
        op = EmptyOperator(task_id="op_1")

        # no dag assigned
        assert not op.has_dag()
        with pytest.raises(RuntimeError):
            getattr(op, "dag")

        # no improper assignment
        with pytest.raises(TypeError):
            op.dag = 1

        op.dag = dag

        # no reassignment
        with pytest.raises(ValueError, match="can not be changed"):
            op.dag = dag2

        # but assigning the same dag is ok
        op.dag = dag

        assert op.dag is dag
        assert op in dag.tasks

    @pytest.mark.need_serialized_dag(False)
    def test_infer_dag(self, create_dummy_dag):
        op1 = EmptyOperator(task_id="test_op_1")
        op2 = EmptyOperator(task_id="test_op_2")

        dag, op3 = create_dummy_dag(task_id="test_op_3")

        _, op4 = create_dummy_dag("dag2", task_id="test_op_4")

        # double check dags
        assert [i.has_dag() for i in [op1, op2, op3, op4]] == [False, False, True, True]

        # can't combine operators with no dags
        with pytest.raises(
            ValueError, match="Tried to create relationships between tasks that don't have Dags yet"
        ):
            op1.set_downstream(op2)

        # op2 should infer dag from op1
        op1.dag = dag
        op1.set_downstream(op2)
        assert op2.dag is dag

        # can't assign across multiple DAGs
        with pytest.raises(RuntimeError):
            op1.set_downstream(op4)
        with pytest.raises(RuntimeError):
            op1.set_downstream([op3, op4])

    def test_bitshift_compose_operators(self, dag_maker):
        with dag_maker("dag"):
            op1 = EmptyOperator(task_id="test_op_1")
            op2 = EmptyOperator(task_id="test_op_2")
            op3 = EmptyOperator(task_id="test_op_3")

            op1 >> op2 << op3
        dag_maker.create_dagrun()
        # op2 should be downstream of both
        assert op2 in op1.downstream_list
        assert op2 in op3.downstream_list

    def test_init_on_load(self, create_task_instance):
        ti = create_task_instance()
        # ensure log is correctly created for ORM ti
        assert ti.log.name == "airflow.task"
        assert not ti.test_mode

    @patch.object(SerializedDAG, "get_concurrency_reached")
    def test_requeue_over_dag_concurrency(self, mock_concurrency_reached, create_task_instance):
        mock_concurrency_reached.return_value = True

        ti = create_task_instance(
            dag_id="test_requeue_over_dag_concurrency",
            task_id="test_requeue_over_dag_concurrency_op",
            max_active_runs=1,
            max_active_tasks=2,
            dagrun_state=State.QUEUED,
        )
        ti.run()
        assert ti.state == State.NONE

    def test_requeue_over_max_active_tis_per_dag(self, create_task_instance):
        ti = create_task_instance(
            dag_id="test_requeue_over_max_active_tis_per_dag",
            task_id="test_requeue_over_max_active_tis_per_dag_op",
            max_active_tis_per_dag=0,
            max_active_runs=1,
            max_active_tasks=2,
            dagrun_state=State.QUEUED,
            serialized=True,
        )

        ti.run()
        assert ti.state == State.NONE

    def test_requeue_over_max_active_tis_per_dagrun(self, create_task_instance):
        ti = create_task_instance(
            dag_id="test_requeue_over_max_active_tis_per_dagrun",
            task_id="test_requeue_over_max_active_tis_per_dagrun_op",
            max_active_tis_per_dagrun=0,
            max_active_runs=1,
            max_active_tasks=2,
            dagrun_state=State.QUEUED,
            serialized=True,
        )

        ti.run()
        assert ti.state == State.NONE

    def test_requeue_over_pool_concurrency(self, create_task_instance, test_pool):
        ti = create_task_instance(
            dag_id="test_requeue_over_pool_concurrency",
            task_id="test_requeue_over_pool_concurrency_op",
            max_active_tis_per_dag=0,
            max_active_runs=1,
            max_active_tasks=2,
            serialized=True,
        )
        with create_session() as session:
            test_pool.slots = 0
            session.flush()
            ti.run()
            assert ti.state == State.NONE

    @pytest.mark.usefixtures("test_pool")
    def test_not_requeue_non_requeueable_task_instance(self, dag_maker):
        # Use BaseSensorOperator because sensor got
        # one additional DEP in BaseSensorOperator().deps
        with dag_maker(dag_id="test_not_requeue_non_requeueable_task_instance"):
            task = BaseSensorOperator(
                task_id="test_not_requeue_non_requeueable_task_instance_op",
                pool="test_pool",
            )
        ti = dag_maker.create_dagrun(logical_date=timezone.utcnow()).task_instances[0]
        ti.state = State.QUEUED
        with create_session() as session:
            session.add(ti)

        all_deps = RUNNING_DEPS | {ReadyToRescheduleDep()}
        all_non_requeueable_deps = all_deps - REQUEUEABLE_DEPS
        patch_dict = {}
        for dep in all_non_requeueable_deps:
            class_name = dep.__class__.__name__
            dep_patch = patch(f"{dep.__module__}.{class_name}.{dep._get_dep_statuses.__name__}")
            method_patch = dep_patch.start()
            method_patch.return_value = iter([TIDepStatus("mock_" + class_name, True, "mock")])
            patch_dict[class_name] = (dep_patch, method_patch)

        for class_name, (dep_patch, method_patch) in patch_dict.items():
            method_patch.return_value = iter([TIDepStatus("mock_" + class_name, False, "mock")])
            run_task_instance(ti, task)
            assert ti.state == State.QUEUED
            dep_patch.return_value = TIDepStatus("mock_" + class_name, True, "mock")

        for dep_patch, _ in patch_dict.values():
            dep_patch.stop()

    def test_mark_non_runnable_task_as_success(self, create_task_instance):
        """
        test that running task with mark_success param update task state
        as SUCCESS without running task despite it fails dependency checks.
        """
        non_runnable_state = (set(State.task_states) - RUNNABLE_STATES - set(State.SUCCESS)).pop()
        ti = create_task_instance(
            dag_id="test_mark_non_runnable_task_as_success",
            task_id="test_mark_non_runnable_task_as_success_op",
            state=non_runnable_state,
        )
        ti.run(mark_success=True)
        assert ti.state == State.SUCCESS

    @pytest.mark.usefixtures("test_pool")
    def test_run_pooling_task(self, create_task_instance):
        """
        test that running a task in an existing pool update task state as SUCCESS.
        """
        ti = create_task_instance(
            dag_id="test_run_pooling_task",
            task_id="test_run_pooling_task_op",
            pool="test_pool",
            serialized=True,
        )

        ti.run()

        assert ti.state == State.SUCCESS

    @pytest.mark.usefixtures("test_pool")
    def test_pool_slots_property(self):
        """
        test that try to create a task with pool_slots less than 1
        """
        dag = DAG(dag_id="test_run_pooling_task", schedule=None)
        with pytest.raises(ValueError, match="pool slots .* cannot be less than 1"):
            EmptyOperator(
                task_id="test_run_pooling_task_op",
                dag=dag,
                pool="test_pool",
                pool_slots=0,
            )

    @provide_session
    def test_ti_updates_with_task(self, dag_maker, create_task_instance, *, session: Session):
        """
        test that updating the executor_config propagates to the TaskInstance DB
        """
        ti = create_task_instance(
            dag_id="test_run_pooling_task",
            task_id="test_run_pooling_task_op",
            executor_config={"foo": "bar"},
        )

        ti.run(session=session)
        executor_configs: Sequence[dict | None] = session.scalars(
            select(TaskInstance.executor_config).where(TaskInstance.dag_id == ti.dag_id)
        ).all()
        assert executor_configs == [{"foo": "bar"}]

        task2 = EmptyOperator(
            task_id="test_run_pooling_task_op2",
            executor_config={"bar": "baz"},
            start_date=timezone.datetime(2016, 2, 1, 0, 0, 0),
            dag=dag_maker.dag,
        )
        dag_maker.sync_dag_to_db()
        ti2 = _create_task_instance(task=task2, run_id=ti.run_id, dag_version_id=ti.dag_version_id)
        session.add(ti2)
        session.flush()

        run_task_instance(ti2, task2, session=session)
        # Ensure it's reloaded
        ti2.executor_config = None
        ti2.refresh_from_db(session=session)
        assert ti2.executor_config == {"bar": "baz"}
        session.rollback()

    def test_run_pooling_task_with_mark_success(self, create_task_instance):
        """
        test that running task in an existing pool with mark_success param
        update task state as SUCCESS without running task
        despite it fails dependency checks.
        """
        ti = create_task_instance(
            dag_id="test_run_pooling_task_with_mark_success",
            task_id="test_run_pooling_task_with_mark_success_op",
            serialized=True,
        )

        ti.run(mark_success=True)
        assert ti.state == State.SUCCESS

    def test_run_pooling_task_with_skip(self, dag_maker):
        """
        test that running task which returns AirflowSkipOperator will end
        up in a SKIPPED state.
        """

        def raise_skip_exception():
            raise AirflowSkipException

        with dag_maker(dag_id="test_run_pooling_task_with_skip", serialized=True):
            task = PythonOperator(
                task_id="test_run_pooling_task_with_skip",
                python_callable=raise_skip_exception,
            )

        ti = dag_maker.run_ti(task.task_id, dag_run_kwargs={"logical_date": timezone.utcnow()})
        assert ti.state == State.SKIPPED

    def test_retry_delay(self, dag_maker, time_machine, session):
        """
        Test that retry delays are respected
        """
        time_machine.move_to("2021-09-19 04:56:35", tick=False)
        with dag_maker():
            BashOperator(
                task_id="op",
                bash_command="exit 1",
                retries=1,
                retry_delay=datetime.timedelta(seconds=3),
            )

        def run_with_error(ti):
            with contextlib.suppress(AirflowException):
                dag_maker.run_ti(ti.task_id, ti.dag_run)
            current = ti.dag_run.get_task_instance(ti.task_id, session=session)
            session.refresh(current)
            return current

        ti = dag_maker.create_dagrun(logical_date=timezone.utcnow()).task_instances[0]
        ti.task = dag_maker.serialized_dag.get_task(ti.task_id)
        # first run -- up for retry
        ti = run_with_error(ti)
        assert ti.state == State.UP_FOR_RETRY
        assert ti.try_number == 2

        # second run -- still up for retry because retry_delay hasn't expired
        time_machine.shift(3)
        ti = run_with_error(ti)
        assert ti.state == State.UP_FOR_RETRY
        assert ti.try_number == 2

        # third run -- failed
        time_machine.shift(datetime.datetime.resolution)
        ti = run_with_error(ti)
        assert ti.state == State.FAILED
        assert ti.try_number == 2

    def test_retry_handling(self, dag_maker, session):
        """
        Test that task retries are handled properly
        """
        expected_rendered_ti_fields = {
            "env": None,
            "bash_command": "echo test_retry_handling; exit 1",
            "cwd": None,
        }

        with dag_maker(dag_id="test_retry_handling", session=session) as dag:
            BashOperator(
                task_id="op",
                bash_command="echo {{dag.dag_id}}; exit 1",
                retries=1,
                retry_delay=datetime.timedelta(seconds=0),
            )

        def run_with_error():
            with contextlib.suppress(AirflowException):
                dag_maker.run_ti(ti.task_id, dag_run)
            return dag_run.get_task_instance(ti.task_id, session=session)

        dag_run = dag_maker.create_dagrun(logical_date=timezone.utcnow())
        ti = dag_run.task_instances[0]
        assert ti.try_number == 0
        # first run -- up for retry
        ti = run_with_error()
        assert ti.state == State.UP_FOR_RETRY
        assert ti.try_number == 2

        # second run -- fail
        ti = run_with_error()
        assert ti.state == State.FAILED
        assert ti.try_number == 2

        # Clear the TI state since you can't run a task with a FAILED state without
        # clearing it first
        historical_ti = ti
        dag.clear()

        historical_ti.refresh_from_db()
        assert historical_ti.working_set is None
        assert historical_ti.state == State.FAILED
        assert historical_ti.try_number == 2

        ti = dag_run.get_task_instance("op", session=session)
        assert ti is not None
        assert ti.id != historical_ti.id
        assert ti.working_set is True
        assert ti.state is None
        assert ti.try_number == 3

        # third run -- up for retry
        ti = run_with_error()
        assert ti.state == State.UP_FOR_RETRY
        assert ti.try_number == 4

        # fourth run -- fail
        ti = run_with_error()
        assert ti.state == State.FAILED
        assert ti.try_number == 4
        historical_ti.refresh_from_db()
        assert historical_ti.try_number == 2
        assert RenderedTaskInstanceFields.get_templated_fields(ti) == expected_rendered_ti_fields

    @pytest.mark.parametrize("try_number", [1, 3, 50, 10000])
    @pytest.mark.parametrize(
        ("multiplier", "max_delay", "override"),
        [(1, None, None), (2, None, None), (3, 60, None), (2, 60, 7), (2, 60, 0)],
    )
    def test_prepare_next_try_preserves_retry_deadline(
        self, dag_maker, session, try_number, multiplier, max_delay, override
    ):
        with dag_maker():
            task = BashOperator(
                task_id="retry",
                bash_command="exit 1",
                retries=3,
                retry_delay=datetime.timedelta(seconds=30),
                retry_exponential_backoff=multiplier,
                max_retry_delay=datetime.timedelta(seconds=max_delay) if max_delay else None,
            )
        ti = dag_maker.create_dagrun(session=session).task_instances[0]
        ti.task = task
        ti.state = State.RUNNING
        ti.try_number = try_number
        ti.end_date = timezone.utcnow()
        ti.retry_delay_override = override
        old_id = ti.id
        deadline = ti.next_retry_datetime()

        ti = ti.prepare_db_for_next_try(session)
        ti.state = State.UP_FOR_RETRY
        session.flush()

        assert ti.id != old_id
        assert ti.try_number == try_number + 1
        assert ti.next_retry_datetime() == deadline
        history = session.scalar(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .where(TaskInstance.id == old_id)
            .execution_options(include_all_attempts=True)
        )
        assert history.try_number == try_number

    @time_machine.travel("2026-10-29 12:00:00+00:00", tick=False)
    def test_prepare_next_try_for_retry_stores_deadline_and_starts_empty(self, dag_maker, session):
        with dag_maker():
            task = BashOperator(
                task_id="retry",
                bash_command="exit 1",
                retries=3,
                retry_delay=datetime.timedelta(seconds=30),
            )
        ti = dag_maker.create_dagrun(session=session).task_instances[0]
        ti.task = task
        ti.try_number = 1
        ti.start_date = timezone.utcnow() - datetime.timedelta(minutes=5)
        ti.end_date = timezone.utcnow()
        ti.duration = 300.0
        ti.hostname = "worker-1"
        ti.unixname = "airflow"
        ti.pid = 1234
        ti.queued_dttm = ti.scheduled_dttm = ti.last_heartbeat_at = ti.start_date
        ti.state = State.UP_FOR_RETRY
        session.flush()

        successor = ti.prepare_db_for_next_try(session)
        session.flush()
        session.expire(successor)

        assert successor.retry_at == timezone.utcnow() + datetime.timedelta(seconds=30)
        assert successor.next_retry_datetime() == successor.retry_at
        assert successor.start_date is None
        assert successor.end_date is None
        assert successor.duration is None
        assert successor.hostname is None
        assert successor.unixname is None
        assert successor.pid is None
        assert successor.queued_dttm is None
        assert successor.scheduled_dttm is None
        assert successor.last_heartbeat_at is None

    def test_next_retry_datetime_without_stored_deadline_uses_previous_attempt(self, dag_maker, session):
        with dag_maker():
            task = BashOperator(
                task_id="retry",
                bash_command="exit 1",
                retries=3,
                retry_delay=datetime.timedelta(seconds=30),
            )
        ti = dag_maker.create_dagrun(session=session).task_instances[0]
        ti.task = task
        ti.try_number = 1
        failed_at = timezone.datetime(2026, 10, 29, 12)
        ti.end_date = failed_at
        ti.state = State.UP_FOR_RETRY
        successor = ti.prepare_db_for_next_try(session)
        successor.task = task
        # A row written before retry_at existed still carries the failed attempt's dates.
        successor.retry_at = None
        successor.end_date = failed_at + datetime.timedelta(days=1)
        session.flush()

        assert successor.next_retry_datetime() == failed_at + datetime.timedelta(seconds=30)

    @time_machine.travel("2026-11-16 12:00:00+00:00", tick=False)
    @pytest.mark.parametrize(
        ("state", "started", "ended"),
        [
            pytest.param(TaskInstanceState.RUNNING, True, False, id="running"),
            pytest.param(TaskInstanceState.QUEUED, False, False, id="never-started"),
            pytest.param(TaskInstanceState.RESTARTING, True, True, id="ended"),
        ],
    )
    @pytest.mark.parametrize(
        "change",
        [
            # Unchanged, only the reset itself stamps the rows.
            pytest.param(None, id="unchanged"),
            # Changed in memory and not flushed, as an executor may before declining to adopt.
            pytest.param({"queue": "elsewhere", "hostname": "other-worker"}, id="columns-in-memory"),
            pytest.param({"state": TaskInstanceState.SUCCESS}, id="success-in-memory"),
            pytest.param({"state": None}, id="no-state-in-memory"),
            pytest.param({"state": TaskInstanceState.UP_FOR_RETRY}, id="retry-in-memory"),
            # Written behind the session after the task instance was loaded.
            pytest.param("written-behind", id="success-written-behind"),
        ],
    )
    @pytest.mark.parametrize("mapped", [False, True], ids=["unmapped", "mapped"])
    def test_reset_orphaned_attempts_writes_the_rows_of_prepare_db_for_next_try(
        self, dag_maker, session, state, started, ended, change, mapped
    ):
        with dag_maker("test_reset_orphaned_attempts", session=session):
            if mapped:
                BashOperator.partial(task_id="mapped").expand(bash_command=["echo 0", "echo 1"])
            else:
                EmptyOperator(task_id="in_bulk")
                EmptyOperator(task_id="one_by_one")
        dag_run = dag_maker.create_dagrun(session=session)
        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        session.add(trigger)
        session.flush()
        now = timezone.utcnow()
        tis = dict(
            zip(
                ("in_bulk", "one_by_one"),
                sorted(
                    dag_run.get_task_instances(session=session), key=lambda ti: (ti.task_id, ti.map_index)
                ),
            )
        )
        assert [ti.map_index for ti in tis.values()] == ([0, 1] if mapped else [-1, -1])
        for ti in tis.values():
            ti.state = state
            ti.start_date = now - datetime.timedelta(seconds=30) if started else None
            ti.end_date = now - datetime.timedelta(seconds=10) if ended else None
            ti.duration = 20.0 if ended else None
            ti.hostname, ti.unixname, ti.pid = "worker", "airflow", 1234
            ti.queued_dttm = ti.scheduled_dttm = ti.last_heartbeat_at = now - datetime.timedelta(minutes=1)
            ti.queued_by_job_id = 7
            ti.external_executor_id = "worker-id"
            ti.trigger_id = trigger.id
            ti.trigger_timeout = now + datetime.timedelta(hours=1)
            ti.next_method = "resume"
            ti.next_kwargs = {"event": 1}
            ti.executor = "a_custom_executor"
            ti.executor_config = {"key": "value"}
            ti.max_tries = 3
            ti.retry_reason = "flaky"
            ti.retry_delay_override = 5.0
            ti.note = "needs a look"
            # Older than the reset, so the test sees both paths stamp the rows they write.
            ti.updated_at = now - datetime.timedelta(hours=1)
        session.flush()
        table = TaskInstance.__table__
        note_table = TaskInstanceNote.__table__

        def get_row(table, column, value):
            return session.execute(select(table).where(column == value)).mappings().one()

        before = {key: get_row(table, table.c.id, ti.id) for key, ti in tis.items()}
        notes_before = {key: get_row(note_table, note_table.c.ti_id, ti.id) for key, ti in tis.items()}

        def change_before_reset(ti):
            if change == "written-behind":
                session.execute(
                    update(TaskInstance)
                    .where(TaskInstance.id == ti.id)
                    .values(state=TaskInstanceState.SUCCESS, end_date=now - datetime.timedelta(seconds=1))
                    .execution_options(synchronize_session=False)
                )
            elif change:
                for name, value in change.items():
                    setattr(ti, name, value)

        def get_in_memory(ti):
            names = ("state", "start_date", "end_date", "duration", "working_set", "archived_reason")
            return {name: getattr(ti, name) for name in (*names, "trigger_id", "updated_at")}

        change_before_reset(tis["one_by_one"])
        successor = tis["one_by_one"].prepare_db_for_next_try(session)
        successor.state = None
        successor.clear_next_method_args()
        session.flush()
        change_before_reset(tis["in_bulk"])
        # The orphan query leaves them unloaded.
        not_loaded = {"executor_config", "next_method", "next_kwargs"}
        session.expire(tis["in_bulk"], list(not_loaded))
        TaskInstance._reset_orphaned_attempts([tis["in_bulk"]], session=session)

        assert get_in_memory(tis["in_bulk"]) == get_in_memory(tis["one_by_one"])
        if change != {"state": TaskInstanceState.UP_FOR_RETRY}:
            assert not_loaded <= sa_inspect(tis["in_bulk"]).unloaded
        session.expire_all()

        def get_changes(key):
            """Return how each attempt row and its note differ from the attempt before the reset."""
            attempts = (
                session.execute(
                    select(table)
                    .where(
                        table.c.run_id == dag_run.run_id,
                        table.c.task_id == before[key]["task_id"],
                        table.c.region_index == before[key]["region_index"],
                    )
                    .order_by(table.c.try_number)
                    .execution_options(include_all_attempts=True)
                )
                .mappings()
                .all()
            )
            assert len(attempts) == 2
            assert attempts[0]["id"] == before[key]["id"] != attempts[1]["id"]
            changes = []
            for attempt in attempts:
                note = get_row(note_table, note_table.c.ti_id, attempt["id"])
                changes.append(
                    (
                        {k: v for k, v in attempt.items() if k != "id" and v != before[key][k]},
                        {k: v for k, v in note.items() if k != "ti_id" and v != notes_before[key][k]},
                    )
                )
            return changes

        assert get_changes("in_bulk") == get_changes("one_by_one")

    @time_machine.travel("2026-11-16 12:00:00+00:00", tick=False)
    @mock.patch("airflow.models.taskinstance._RESET_BATCH_SIZE", 2)
    def test_reset_orphaned_attempts_in_several_batches(self, dag_maker, session):
        with dag_maker("test_reset_orphaned_attempts_in_several_batches", session=session):
            for i in range(4):
                EmptyOperator(task_id=f"task_{i}")
        dag_run = dag_maker.create_dagrun(session=session)
        now = timezone.utcnow()
        tis = sorted(dag_run.get_task_instances(session=session), key=lambda ti: ti.task_id)
        for i, ti in enumerate(tis):
            ti.state = TaskInstanceState.RUNNING
            ti.start_date = now - datetime.timedelta(seconds=10 * (i + 1))
            ti.note = f"note of {ti.task_id}"
        # Already ended: it keeps its end date and duration.
        tis[3].end_date, tis[3].duration = now - datetime.timedelta(seconds=5), 35.0
        session.flush()
        archived = {ti.task_id: (ti.id, ti.try_number) for ti in tis}

        TaskInstance._reset_orphaned_attempts(tis, session=session)

        # The objects hold the archived rows without loading them again.
        with count_queries() as result:
            in_memory = [(ti.working_set, ti.state, ti.end_date, ti.duration) for ti in tis]
        assert sum(result.values()) == 0
        assert in_memory == [
            (None, TaskInstanceState.FAILED, now, 10.0),
            (None, TaskInstanceState.FAILED, now, 20.0),
            (None, TaskInstanceState.FAILED, now, 30.0),
            (None, TaskInstanceState.FAILED, now - datetime.timedelta(seconds=5), 35.0),
        ]
        session.expire_all()
        assert [(ti.working_set, ti.state, ti.end_date, ti.duration) for ti in tis] == in_memory
        assert {
            ti.task_id: (ti.id != archived[ti.task_id][0], ti.try_number, ti.state, ti.note)
            for ti in dag_run.get_task_instances(session=session)
        } == {
            task_id: (True, try_number + 1, None, f"note of {task_id}")
            for task_id, (_, try_number) in archived.items()
        }

    def test_reset_orphaned_attempts_refuses_archived_attempts(self, dag_maker, session):
        with dag_maker("test_reset_orphaned_attempts_refuses_archived_attempts", session=session):
            EmptyOperator(task_id="task")
        ti = dag_maker.create_dagrun(session=session).get_task_instance("task", session=session)
        ti.state = TaskInstanceState.RUNNING
        session.flush()
        # Archived since it was loaded, as archive() would find it.
        session.execute(
            update(TaskInstance)
            .where(TaskInstance.id == ti.id)
            .values(working_set=None)
            .execution_options(synchronize_session=False)
        )

        with pytest.raises(ValueError, match="cannot be archived again"):
            TaskInstance._reset_orphaned_attempts([ti], session=session)

    def test_next_retry_datetime(self, dag_maker):
        delay = datetime.timedelta(seconds=30)
        max_delay = datetime.timedelta(minutes=60)

        with dag_maker(dag_id="fail_dag"):
            task = BashOperator(
                task_id="task_with_exp_backoff_and_max_delay",
                bash_command="exit 1",
                retries=3,
                retry_delay=delay,
                retry_exponential_backoff=2.0,
                max_retry_delay=max_delay,
            )
        ti = dag_maker.create_dagrun().task_instances[0]
        ti.task = task
        ti.end_date = pendulum.instance(timezone.utcnow())

        date = ti.next_retry_datetime()
        # between 30 * 2^0.5 and 30 * 2^1 (15 and 30)
        period = ti.end_date.add(seconds=30) - ti.end_date.add(seconds=15)
        assert date in period

        ti.try_number = 3
        date = ti.next_retry_datetime()
        # between 30 * 2^2 and 30 * 2^3 (120 and 240)
        period = ti.end_date.add(seconds=240) - ti.end_date.add(seconds=120)
        assert date in period

        ti.try_number = 5
        date = ti.next_retry_datetime()
        # between 30 * 2^4 and 30 * 2^5 (480 and 960)
        period = ti.end_date.add(seconds=960) - ti.end_date.add(seconds=480)
        assert date in period

        ti.try_number = 9
        date = ti.next_retry_datetime()
        assert date == ti.end_date + max_delay

        ti.try_number = 50
        date = ti.next_retry_datetime()
        assert date == ti.end_date + max_delay

    def test_next_retry_datetime_returns_max_for_overflow(self, dag_maker):
        delay = datetime.timedelta(seconds=30)
        max_delay = datetime.timedelta(minutes=60)

        with dag_maker(dag_id="fail_dag"):
            task = BashOperator(
                task_id="task_with_exp_backoff_and_max_delay",
                bash_command="exit 1",
                retries=3,
                retry_delay=delay,
                retry_exponential_backoff=2.0,
                max_retry_delay=max_delay,
            )
        ti = dag_maker.create_dagrun().task_instances[0]
        ti.task = task
        ti.end_date = pendulum.instance(timezone.utcnow())

        ti.try_number = 5000
        date = ti.next_retry_datetime()
        assert date == ti.end_date + max_delay

        ti.try_number = 50000
        date = ti.next_retry_datetime()
        assert date == ti.end_date + max_delay

    @pytest.mark.parametrize("seconds", [0, 0.5, 1])
    def test_next_retry_datetime_short_or_zero_intervals(self, dag_maker, seconds):
        delay = datetime.timedelta(seconds=seconds)
        max_delay = datetime.timedelta(minutes=60)

        with dag_maker(dag_id="fail_dag"):
            task = BashOperator(
                task_id="task_with_exp_backoff_and_short_or_zero_time_interval",
                bash_command="exit 1",
                retries=3,
                retry_delay=delay,
                retry_exponential_backoff=2.0,
                max_retry_delay=max_delay,
            )
        ti = dag_maker.create_dagrun().task_instances[0]
        ti.task = task
        ti.end_date = pendulum.instance(timezone.utcnow())

        date = ti.next_retry_datetime()
        assert date == ti.end_date + datetime.timedelta(seconds=1)

    def test_next_retry_datetime_with_custom_multiplier(self, dag_maker):
        delay = datetime.timedelta(minutes=4)

        with dag_maker(dag_id="fail_dag"):
            task = BashOperator(
                task_id="task_with_custom_multiplier",
                bash_command="exit 1",
                retries=3,
                retry_delay=delay,
                retry_exponential_backoff=5.0,
            )
        ti = dag_maker.create_dagrun().task_instances[0]
        ti.task = task
        ti.end_date = pendulum.instance(timezone.utcnow())

        ti.try_number = 1
        date = ti.next_retry_datetime()
        period = ti.end_date.add(seconds=1200) - ti.end_date.add(seconds=240)
        assert date in period

        ti.try_number = 2
        date = ti.next_retry_datetime()
        period = ti.end_date.add(seconds=6000) - ti.end_date.add(seconds=1200)
        assert date in period

    def test_next_retry_datetime_with_retry_delay_override(self, dag_maker):
        """When retry_delay_override is set (by a RetryPolicy), it takes precedence over the standard calculation."""
        with dag_maker(dag_id="fail_dag"):
            task = BashOperator(
                task_id="task_with_retry_override",
                bash_command="exit 1",
                retries=3,
                retry_delay=datetime.timedelta(minutes=5),
                retry_exponential_backoff=2.0,
            )
        ti = dag_maker.create_dagrun().task_instances[0]
        ti.task = task
        ti.end_date = pendulum.instance(timezone.utcnow())

        # Without override: uses exponential backoff (would be > 5 minutes)
        ti.retry_delay_override = None
        date_normal = ti.next_retry_datetime()
        assert date_normal > ti.end_date + datetime.timedelta(seconds=5)

        # With override: uses the exact override value (10 seconds)
        ti.retry_delay_override = 10.0
        date_override = ti.next_retry_datetime()
        assert date_override == ti.end_date + datetime.timedelta(seconds=10)

        # Override of 0 means retry immediately
        ti.retry_delay_override = 0.0
        date_zero = ti.next_retry_datetime()
        assert date_zero == ti.end_date

    @pytest.mark.usefixtures("test_pool")
    def test_mapped_task_reschedule_handling_clear_reschedules(self, dag_maker, task_reschedules_for_ti):
        """
        Test that mapped task reschedules clearing are handled properly
        """
        # Return values of the python sensor callable, modified during tests
        done = False
        fail = False

        def func():
            if fail:
                raise AirflowException()
            return done

        with dag_maker(dag_id="test_reschedule_handling", serialized=True) as dag:
            task = PythonSensor.partial(
                task_id="test_reschedule_handling_sensor",
                mode="reschedule",
                python_callable=func,
                retries=1,
                retry_delay=datetime.timedelta(seconds=0),
                pool="test_pool",
            ).expand(poke_interval=[0])
        ti = dag_maker.create_dagrun(logical_date=timezone.utcnow()).task_instances[0]

        def run_ti_and_assert(
            run_date,
            expected_start_date,
            expected_end_date,
            expected_duration,
            expected_state,
            expected_try_number,
            expected_task_reschedule_count,
        ):
            with time_machine.travel(run_date, tick=False):
                try:
                    run_task_instance(ti, task)
                except AirflowException:
                    if not fail:
                        raise
            ti.refresh_from_db()
            assert ti.state == expected_state
            assert ti.try_number == expected_try_number
            assert ti.start_date == expected_start_date
            assert ti.end_date == expected_end_date
            assert ti.duration == expected_duration
            assert len(task_reschedules_for_ti(ti)) == expected_task_reschedule_count

        date1 = timezone.utcnow()

        done, fail = False, False
        run_ti_and_assert(date1, date1, date1, 0, State.UP_FOR_RESCHEDULE, 0, 1)

        # Clear the task instance.
        dag.clear()
        archived = ti
        ti = archived.dag_run.get_task_instance(
            archived.task_id, map_index=archived.map_index, session=dag_maker.session
        )
        assert ti.id != archived.id
        assert ti.state == State.NONE
        assert ti.try_number == 1
        # The reschedules stay with the archived attempt and none carry over to the new one.
        assert len(task_reschedules_for_ti(archived)) == 1
        assert not task_reschedules_for_ti(ti)

    @pytest.mark.usefixtures("test_pool")
    def test_reschedule_handling_clear_reschedules(self, dag_maker, task_reschedules_for_ti):
        """
        Test that task reschedules clearing are handled properly
        """
        # Return values of the python sensor callable, modified during tests
        done = False
        fail = False

        def func():
            if fail:
                raise AirflowException()
            return done

        with dag_maker(dag_id="test_reschedule_handling", serialized=True) as dag:
            task = PythonSensor(
                task_id="test_reschedule_handling_sensor",
                poke_interval=0,
                mode="reschedule",
                python_callable=func,
                retries=1,
                retry_delay=datetime.timedelta(seconds=0),
                pool="test_pool",
            )
        ti = dag_maker.create_dagrun(logical_date=timezone.utcnow()).task_instances[0]
        assert ti.try_number == 0

        def run_ti_and_assert(
            run_date,
            expected_start_date,
            expected_end_date,
            expected_duration,
            expected_state,
            expected_try_number,
            expected_task_reschedule_count,
        ):
            with time_machine.travel(run_date, tick=False):
                try:
                    run_task_instance(ti, task)
                except AirflowException:
                    if not fail:
                        raise
            ti.refresh_from_db()
            assert ti.state == expected_state
            assert ti.try_number == expected_try_number
            assert ti.start_date == expected_start_date
            assert ti.end_date == expected_end_date
            assert ti.duration == expected_duration
            assert len(task_reschedules_for_ti(ti)) == expected_task_reschedule_count

        date1 = timezone.utcnow()

        done, fail = False, False
        run_ti_and_assert(date1, date1, date1, 0, State.UP_FOR_RESCHEDULE, 0, 1)

        # Clear the task instance.
        dag.clear()
        archived = ti
        ti = archived.dag_run.get_task_instance(
            archived.task_id, map_index=archived.map_index, session=dag_maker.session
        )
        assert ti.id != archived.id
        assert ti.state == State.NONE
        assert ti.try_number == 1
        # The reschedules stay with the archived attempt and none carry over to the new one.
        assert len(task_reschedules_for_ti(archived)) == 1
        assert not task_reschedules_for_ti(ti)

    def test_depends_on_past_catchup_true(self, dag_maker):
        class CustomOp(BaseOperator):
            def execute(self, context): ...

        with dag_maker(dag_id="test_depends_on_past", serialized=True, catchup=True):
            task = CustomOp(task_id="test_dop_task", depends_on_past=True)
        dag_maker.create_dagrun(
            state=State.FAILED,
            run_type=DagRunType.SCHEDULED,
        )

        run_date = task.start_date + datetime.timedelta(days=5)

        dr = dag_maker.create_dagrun(
            logical_date=run_date,
            run_type=DagRunType.SCHEDULED,
        )

        # depends_on_past prevents the run
        ti = dag_maker.run_ti(task.task_id, dr, ignore_depends_on_past=False)
        assert ti.state is None
        assert ti.try_number == 0

        # ignore first depends_on_past to allow the run
        ti = dag_maker.run_ti(task.task_id, dr, ignore_depends_on_past=True)
        assert ti.state == State.SUCCESS
        assert ti.try_number == 1

    def test_depends_on_past_catchup_false(self, dag_maker):
        class CustomOp(BaseOperator):
            def execute(self, context): ...

        with dag_maker(dag_id="test_depends_on_past_catchup_false", serialized=True, catchup=False):
            task = CustomOp(
                task_id="test_dop_task",
                depends_on_past=True,
            )

        dag_maker.create_dagrun(
            state=State.FAILED,
            run_type=DagRunType.SCHEDULED,
        )

        run_date = task.start_date + datetime.timedelta(days=5)

        dr = dag_maker.create_dagrun(
            logical_date=run_date,
            run_type=DagRunType.SCHEDULED,
        )

        ti = dr.task_instances[0]
        ti.task = task

        # With catchup=False, depends_on_past behavior is different:
        # The task ignores historical dependencies since catchup=False means
        # "only consider runs from now forward"
        dag_maker.run_ti(task.task_id, dr, ignore_depends_on_past=False)
        ti.refresh_from_db()

        # The task runs successfully even with depends_on_past=True because
        # catchup=False changes how historical dependencies are considered
        assert ti.state == State.SUCCESS

        # ignore_first_depends_on_past should still allow the run with catchup=False
        dag_maker.run_ti(task.task_id, dr, ignore_depends_on_past=True)
        ti.refresh_from_db()
        assert ti.state == State.SUCCESS

    # Parameterized tests to check for the correct firing
    # of the trigger_rule under various circumstances
    # Numeric fields are in order:
    #   successes, skipped, failed, upstream_failed, removed, done
    @pytest.mark.parametrize(
        (
            "trigger_rule",
            "upstream_setups",
            "upstream_states",
            "flag_upstream_failed",
            "expect_state",
            "expect_passed",
        ),
        [
            #
            # Tests for all_success
            #
            ["all_success", 0, _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, None, True],
            ["all_success", 0, _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, False],
            ["all_success", 0, _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["all_success", 0, _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, State.SKIPPED, False],
            #
            # Tests for one_success
            #
            ["one_success", 0, _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, None, True],
            ["one_success", 0, _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, True],
            ["one_success", 0, _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, None, True],
            ["one_success", 0, _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, True],
            ["one_success", 0, _UpstreamTIStates(0, 5, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            ["one_success", 0, _UpstreamTIStates(0, 4, 1, 0, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", 0, _UpstreamTIStates(0, 3, 1, 1, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", 0, _UpstreamTIStates(0, 4, 0, 1, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", 0, _UpstreamTIStates(0, 0, 5, 0, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", 0, _UpstreamTIStates(0, 0, 4, 1, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", 0, _UpstreamTIStates(0, 0, 0, 5, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            #
            # Tests for all_failed
            #
            ["all_failed", 0, _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            ["all_failed", 0, _UpstreamTIStates(0, 0, 5, 0, 0, 5, 0, 0), True, None, True],
            ["all_failed", 0, _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, State.SKIPPED, False],
            ["all_failed", 0, _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, State.SKIPPED, False],
            ["all_failed", 0, _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, State.SKIPPED, False],
            #
            # Tests for one_failed
            #
            ["one_failed", 0, _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            ["one_failed", 0, _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, False],
            ["one_failed", 0, _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, None, True],
            ["one_failed", 0, _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, False],
            ["one_failed", 0, _UpstreamTIStates(2, 3, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            #
            # Tests for done
            #
            ["all_done", 0, _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, None, True],
            ["all_done", 0, _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, False],
            ["all_done", 0, _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, None, False],
            ["all_done", 0, _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, False],
            #
            # Tests for all_done_setup_success: no upstream setups -> same as all_done
            #
            ["all_done_setup_success", 0, _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, None, True],
            ["all_done_setup_success", 0, _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, False],
            ["all_done_setup_success", 0, _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, None, False],
            ["all_done_setup_success", 0, _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, False],
            #
            # Tests for all_done_setup_success: with upstream setups -> different from all_done
            #
            # params:
            #   trigger_rule
            #   upstream_setups
            #   upstream_states
            #   flag_upstream_failed
            #   expect_state
            #   expect_passed
            # states: success, skipped, failed, upstream_failed, removed, done, success_setup, skipped_setup
            # all setups succeeded - one
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(6, 0, 0, 0, 0, 6, 1, 0),
                True,
                None,
                True,
                id="all setups succeeded - one",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(7, 0, 0, 0, 0, 7, 2, 0),
                True,
                None,
                True,
                id="all setups succeeded - two",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(5, 0, 1, 0, 0, 6, 0, 0),
                True,
                State.UPSTREAM_FAILED,
                False,
                id="setups failed - one",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(5, 0, 2, 0, 0, 7, 0, 0),
                True,
                State.UPSTREAM_FAILED,
                False,
                id="setups failed - two",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(5, 1, 0, 0, 0, 6, 0, 1),
                True,
                State.SKIPPED,
                False,
                id="setups skipped - one",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(5, 2, 0, 0, 0, 7, 0, 2),
                True,
                State.SKIPPED,
                False,
                id="setups skipped - two",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(5, 1, 1, 0, 0, 7, 0, 1),
                True,
                State.UPSTREAM_FAILED,
                False,
                id="one setup failed one setup skipped",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(6, 0, 1, 0, 0, 7, 1, 0),
                True,
                (True, None),  # is_teardown=True, expect_state=None
                True,
                id="is teardown one setup failed one setup success",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(6, 0, 1, 0, 0, 7, 1, 0),
                True,
                (False, "upstream_failed"),  # is_teardown=False, expect_state="upstream_failed"
                True,
                id="not teardown one setup failed one setup success",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(6, 1, 0, 0, 0, 7, 1, 1),
                True,
                (True, None),  # is_teardown=True, expect_state=None
                True,
                id="is teardown one setup success one setup skipped",
            ),
            pytest.param(
                "all_done_setup_success",
                2,
                _UpstreamTIStates(6, 1, 0, 0, 0, 7, 1, 1),
                True,
                (False, "skipped"),  # is_teardown=False, expect_state="skipped"
                True,
                id="not teardown one setup success one setup skipped",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(3, 0, 0, 0, 0, 3, 1, 0),
                True,
                None,
                False,
                id="not all done",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(3, 0, 1, 0, 0, 4, 1, 0),
                True,
                (True, None),  # is_teardown=True, expect_state=None
                False,
                id="is teardown not all done one failed",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(3, 0, 1, 0, 0, 4, 1, 0),
                True,
                (False, "upstream_failed"),  # is_teardown=False, expect_state="upstream_failed"
                False,
                id="not teardown not all done one failed",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(3, 1, 0, 0, 0, 4, 1, 0),
                True,
                (True, None),  # is_teardown=True, expect_state=None
                False,
                id="not all done one skipped",
            ),
            pytest.param(
                "all_done_setup_success",
                1,
                _UpstreamTIStates(3, 1, 0, 0, 0, 4, 1, 0),
                True,
                (False, "skipped"),  # is_teardown=False, expect_state="skipped'
                False,
                id="not all done one skipped",
            ),
        ],
    )
    def test_check_task_dependencies(
        self,
        monkeypatch,
        dag_maker,
        trigger_rule: str,
        upstream_setups: int,
        upstream_states: _UpstreamTIStates,
        flag_upstream_failed: bool,
        expect_state: State,
        expect_passed: bool,
    ):
        # this allows us to change the expected state depending on whether the
        # task is a teardown
        set_teardown = False
        if isinstance(expect_state, tuple):
            set_teardown, expect_state = expect_state
            assert isinstance(set_teardown, bool)

        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)

        # sanity checks
        s = upstream_states
        assert s.skipped >= s.skipped_setup
        assert s.success >= s.success_setup
        assert s.done == s.failed + s.success + s.removed + s.upstream_failed + s.skipped

        with dag_maker():
            downstream = EmptyOperator(task_id="downstream", trigger_rule=trigger_rule)
            if set_teardown:
                downstream.as_teardown()
            for i in range(5):
                task = EmptyOperator(task_id=f"work_{i}")
                task.set_downstream(downstream)
            for i in range(upstream_setups):
                task = EmptyOperator(task_id=f"setup_{i}").as_setup()
                task.set_downstream(downstream)
            assert task.start_date is not None
            run_date = task.start_date + datetime.timedelta(days=5)

        dr = dag_maker.create_dagrun(logical_date=run_date)
        dag_maker.session.commit()
        ti = dr.get_task_instance(downstream.task_id)
        ti.task = downstream

        dep_results = TriggerRuleDep()._evaluate_trigger_rule(
            ti=ti,
            dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
            session=dag_maker.session,
        )
        completed = all(dep.passed for dep in dep_results)

        ti = dr.get_task_instance(downstream.task_id)

        assert completed == expect_passed
        assert ti.state == expect_state

    # Parameterized tests to check for the correct firing
    # of the trigger_rule under various circumstances of mapped task
    # Numeric fields are in order:
    #   successes, skipped, failed, upstream_failed, done,remove
    # Does not work for database isolation mode because there is local test monkeypatching of upstream_failed
    # That never gets propagated to internal_api
    @pytest.mark.parametrize(
        ("trigger_rule", "upstream_states", "flag_upstream_failed", "expect_state", "expect_completed"),
        [
            #
            # Tests for all_success
            #
            ["all_success", _UpstreamTIStates(5, 0, 0, 0, 0, 0, 0, 0), True, None, True],
            ["all_success", _UpstreamTIStates(2, 0, 0, 0, 0, 0, 0, 0), True, None, False],
            ["all_success", _UpstreamTIStates(2, 0, 1, 0, 0, 0, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["all_success", _UpstreamTIStates(2, 1, 0, 0, 0, 0, 0, 0), True, State.SKIPPED, False],
            # ti.map_index >= success
            ["all_success", _UpstreamTIStates(3, 0, 0, 0, 2, 0, 0, 0), True, State.REMOVED, True],
            #
            # Tests for one_success
            #
            ["one_success", _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, None, True],
            ["one_success", _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, True],
            ["one_success", _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, None, True],
            ["one_success", _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, True],
            ["one_success", _UpstreamTIStates(0, 5, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            ["one_success", _UpstreamTIStates(0, 4, 1, 0, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", _UpstreamTIStates(0, 3, 1, 1, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", _UpstreamTIStates(0, 4, 0, 1, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", _UpstreamTIStates(0, 0, 5, 0, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", _UpstreamTIStates(0, 0, 4, 1, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            ["one_success", _UpstreamTIStates(0, 0, 0, 5, 0, 5, 0, 0), True, State.UPSTREAM_FAILED, False],
            #
            # Tests for all_failed
            #
            ["all_failed", _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            ["all_failed", _UpstreamTIStates(0, 0, 5, 0, 0, 5, 0, 0), True, None, True],
            ["all_failed", _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, State.SKIPPED, False],
            ["all_failed", _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, State.SKIPPED, False],
            ["all_failed", _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, State.SKIPPED, False],
            [
                "all_failed",
                _UpstreamTIStates(2, 1, 0, 0, 1, 4, 0, 0),
                True,
                State.SKIPPED,
                False,
            ],  # One removed
            #
            # Tests for one_failed
            #
            ["one_failed", _UpstreamTIStates(5, 0, 0, 0, 0, 0, 0, 0), True, None, False],
            ["one_failed", _UpstreamTIStates(2, 0, 0, 0, 0, 0, 0, 0), True, None, False],
            ["one_failed", _UpstreamTIStates(2, 0, 1, 0, 0, 0, 0, 0), True, None, True],
            ["one_failed", _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, False],
            ["one_failed", _UpstreamTIStates(2, 3, 0, 0, 0, 5, 0, 0), True, State.SKIPPED, False],
            [
                "one_failed",
                _UpstreamTIStates(2, 2, 0, 0, 1, 5, 0, 0),
                True,
                State.SKIPPED,
                False,
            ],  # One removed
            #
            # Tests for done
            #
            ["all_done", _UpstreamTIStates(5, 0, 0, 0, 0, 5, 0, 0), True, None, True],
            ["all_done", _UpstreamTIStates(2, 0, 0, 0, 0, 2, 0, 0), True, None, False],
            ["all_done", _UpstreamTIStates(2, 0, 1, 0, 0, 3, 0, 0), True, None, False],
            ["all_done", _UpstreamTIStates(2, 1, 0, 0, 0, 3, 0, 0), True, None, False],
        ],
    )
    def test_check_task_dependencies_for_mapped(
        self,
        monkeypatch,
        dag_maker,
        session,
        trigger_rule: str,
        upstream_states: _UpstreamTIStates,
        flag_upstream_failed: bool,
        expect_state: State,
        expect_completed: bool,
    ):
        from airflow.sdk import task

        @task
        def do_something(i):
            return 1

        @task(trigger_rule=trigger_rule)
        def do_something_else(i):
            return 1

        with dag_maker(dag_id="test_dag", session=session):
            nums = do_something.expand(i=[i + 1 for i in range(5)])
            do_something_else.expand(i=nums)

        dr = dag_maker.create_dagrun()
        dag_maker.session.commit()
        monkeypatch.setattr(_UpstreamTIStates, "calculate", lambda *_: upstream_states)
        ti = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.run_id == dr.run_id,
                TaskInstance.task_id == "do_something_else",
            )
        ).one()
        region_id = ti.region_id
        ti.map_index = 0
        base_task = ti.task

        for map_index in range(1, 5):
            ti = TaskInstance(
                base_task,
                run_id=dr.run_id,
                map_index=map_index,
                region_id=region_id,
                dag_version_id=ti.dag_version_id,
            )
            session.add(ti)
            ti.dag_run = dr
        session.flush()
        session.commit()
        downstream = ti.task
        ti = dr.get_task_instance(
            task_id="do_something_else", map_index=3, region_id=region_id, session=session
        )
        ti.task = downstream
        dep_results = TriggerRuleDep()._evaluate_trigger_rule(
            ti=ti,
            dep_context=DepContext(flag_upstream_failed=flag_upstream_failed),
            session=session,
        )
        completed = all(dep.passed for dep in dep_results)
        ti = dr.get_task_instance(
            task_id="do_something_else", map_index=3, region_id=region_id, session=session
        )

        assert completed == expect_completed
        assert ti.state == expect_state

    def test_respects_prev_dagrun_dep(self, dag_maker, session):
        with dag_maker("test_respects_prev_dagrun_dep", serialized=True) as dag:
            EmptyOperator(task_id="t")

        dr = dag_maker.create_dagrun(session=session)
        ti = dr.get_task_instance(task_id="t", session=session)

        # Operate on serialized task
        ti.task = dag.task_dict[ti.task_id]
        failing_status = [TIDepStatus("test fail status name", False, "test fail reason")]
        passing_status = [TIDepStatus("test pass status name", True, "test passing reason")]
        with patch(
            "airflow.ti_deps.deps.prev_dagrun_dep.PrevDagrunDep.get_dep_statuses", return_value=failing_status
        ):
            assert not ti.are_dependencies_met()
        with patch(
            "airflow.ti_deps.deps.prev_dagrun_dep.PrevDagrunDep.get_dep_statuses", return_value=passing_status
        ):
            assert ti.are_dependencies_met()

    def test_are_dependencies_met_does_not_mutate_shared_dep_context(self, dag_maker, session):
        """Verify that calling are_dependencies_met on an UP_FOR_RESCHEDULE TI does not
        mutate the caller's DepContext.deps set.  The scheduler shares one DepContext across
        all TIs in a loop, so mutation would leak ReadyToRescheduleDep into unrelated TIs."""
        with dag_maker("test_depctx_no_mutation", serialized=True):
            EmptyOperator(task_id="t")

        dr = dag_maker.create_dagrun(session=session)
        ti = dr.get_task_instance(task_id="t", session=session)
        ti.state = TaskInstanceState.UP_FOR_RESCHEDULE
        session.merge(ti)
        session.flush()

        dep_context = DepContext(deps=RUNNING_DEPS)
        original_deps = dep_context.deps.copy()

        ti.task = dr.dag.task_dict[ti.task_id]
        ti.are_dependencies_met(dep_context=dep_context, session=session)

        assert dep_context.deps == original_deps, (
            "DepContext.deps was mutated — ReadyToRescheduleDep leaked into the shared set"
        )

    @pytest.mark.parametrize(
        ("downstream_ti_state", "expected_are_dependents_done"),
        [
            (State.SUCCESS, True),
            (State.SKIPPED, True),
            (State.RUNNING, False),
            (State.FAILED, False),
            (State.NONE, False),
        ],
    )
    @provide_session
    def test_are_dependents_done(
        self,
        downstream_ti_state,
        expected_are_dependents_done,
        dag_maker,
        *,
        session: Session,
    ):
        with dag_maker():
            EmptyOperator(task_id="0") >> EmptyOperator(task_id="downstream_task")

        dr = dag_maker.create_dagrun()
        downstream_ti = dr.get_task_instance("downstream_task", session=session)

        downstream_ti.set_state(downstream_ti_state, session=session)
        session.flush()

        ti0 = dr.get_task_instance(task_id="0", session=session)
        assert ti0.are_dependents_done(session=session) == expected_are_dependents_done

    def test_xcom_push_flag(self, dag_maker):
        """
        Tests the option for Operators to push XComs
        """
        value = "hello"
        task_id = "test_no_xcom_push"

        with dag_maker(dag_id="test_xcom", serialized=True):
            # nothing saved to XCom
            PythonOperator(
                task_id=task_id,
                python_callable=lambda: value,
                do_xcom_push=False,
            )
        ti = dag_maker.run_ti(task_id, dag_run_kwargs={"logical_date": timezone.utcnow()})
        assert ti.xcom_pull(task_ids=task_id) is None

    def test_check_and_change_state_before_execution(self, create_task_instance, testing_dag_bundle):
        expected_external_executor_id = "banana"
        ti = create_task_instance(
            dag_id="test_check_and_change_state_before_execution",
            external_executor_id=expected_external_executor_id,
        )

        serialized_dag = SerializedDagModel.get(ti.task.dag.dag_id).dag
        ti.task = serialized_dag.get_task(ti.task_id)
        ti_from_deserialized_task = ti

        assert ti_from_deserialized_task.try_number == 0
        assert ti_from_deserialized_task.check_and_change_state_before_execution()
        # State should be running, and try_number column should be incremented
        assert ti_from_deserialized_task.external_executor_id == expected_external_executor_id
        assert ti_from_deserialized_task.state == State.RUNNING
        assert ti_from_deserialized_task.try_number == 0

    def test_check_and_change_state_before_execution_provided_id_overrides(
        self, create_task_instance, testing_dag_bundle
    ):
        expected_external_executor_id = "banana"
        ti = create_task_instance(
            dag_id="test_check_and_change_state_before_execution",
            external_executor_id="apple",
        )
        assert ti.external_executor_id == "apple"

        serialized_dag = SerializedDagModel.get(ti.task.dag.dag_id).dag
        ti.task = serialized_dag.get_task(ti.task_id)
        ti_from_deserialized_task = ti

        assert ti_from_deserialized_task.try_number == 0
        assert ti_from_deserialized_task.check_and_change_state_before_execution(
            external_executor_id=expected_external_executor_id
        )
        # State should be running, and try_number column should be incremented
        assert ti_from_deserialized_task.external_executor_id == expected_external_executor_id
        assert ti_from_deserialized_task.state == State.RUNNING
        assert ti_from_deserialized_task.try_number == 0

    def test_check_and_change_state_before_execution_with_exec_id(self, create_task_instance):
        expected_external_executor_id = "minions"
        ti = create_task_instance(dag_id="test_check_and_change_state_before_execution")
        assert ti.external_executor_id is None

        serialized_dag = SerializedDagModel.get(ti.task.dag.dag_id).dag
        ti.task = serialized_dag.get_task(ti.task_id)
        ti_from_deserialized_task = ti

        assert ti_from_deserialized_task.try_number == 0
        assert ti_from_deserialized_task.check_and_change_state_before_execution(
            external_executor_id=expected_external_executor_id
        )
        # State should be running, and try_number column should be unchanged
        assert ti_from_deserialized_task.external_executor_id == expected_external_executor_id
        assert ti_from_deserialized_task.state == State.RUNNING
        assert ti_from_deserialized_task.try_number == 0

    @provide_session
    def test_external_executor_id_accepts_long_values(self, create_task_instance, *, session: Session):
        """Test that external_executor_id can store values exceeding 250 characters."""
        # Kubernetes pod names and other executor IDs can exceed 250 chars
        long_executor_id = "k8s-pod-" + "a" * 300  # 308 characters total

        ti = create_task_instance(dag_id="test_long_external_executor_id")
        ti.external_executor_id = long_executor_id
        session.merge(ti)
        session.commit()

        # Verify the value persists without truncation
        ti.refresh_from_db()
        assert ti.external_executor_id == long_executor_id
        assert len(ti.external_executor_id) == 308

    def test_check_and_change_state_before_execution_dep_not_met(self, dag_maker):
        with dag_maker(dag_id="test_check_and_change_state_before_execution") as dag:
            task1 = EmptyOperator(task_id="task1")
            task2 = EmptyOperator(task_id="task2", start_date=DEFAULT_DATE)
            task1 >> task2
        dr = dag_maker.create_dagrun()
        ti2 = dr.get_task_instance("task2")
        ti2.refresh_from_task(dag.get_task("task2"))  # Need scheduler task for the check.
        assert not ti2.check_and_change_state_before_execution()

    def test_check_and_change_state_before_execution_dep_not_met_already_running(
        self, create_task_instance, testing_dag_bundle
    ):
        """Return False if the task instance state is running"""
        ti = create_task_instance(dag_id="test_check_and_change_state_before_execution")
        with create_session() as _:
            ti.state = State.RUNNING

        serialized_dag = SerializedDagModel.get(ti.task.dag.dag_id).dag
        ti.task = serialized_dag.get_task(ti.task_id)
        ti_from_deserialized_task = ti

        assert not ti_from_deserialized_task.check_and_change_state_before_execution()
        assert ti_from_deserialized_task.state == State.RUNNING
        assert ti_from_deserialized_task.external_executor_id is None

    def test_check_and_change_state_before_execution_dep_not_met_not_runnable_state(
        self, create_task_instance, testing_dag_bundle
    ):
        """Return False if the task instance state is failed"""
        ti = create_task_instance(dag_id="test_check_and_change_state_before_execution")
        with create_session() as _:
            ti.state = State.FAILED

        serialized_dag = SerializedDagModel.get(ti.task.dag.dag_id).dag
        ti.task = serialized_dag.get_task(ti.task_id)
        ti_from_deserialized_task = ti

        assert not ti_from_deserialized_task.check_and_change_state_before_execution()
        assert ti_from_deserialized_task.state == State.FAILED

    def test_try_number(self, create_task_instance):
        """
        Test the try_number accessor behaves in various running states
        """
        ti = create_task_instance(dag_id="test_try_number")
        # TI starts at 0.  It's only incremented by the scheduler.
        assert ti.try_number == 0
        ti.try_number = 2
        assert ti.try_number == 2
        ti.state = State.RUNNING
        assert ti.try_number == 2  # unaffected by state
        ti.state = State.SUCCESS
        assert ti.try_number == 2  # unaffected by state

    def test_get_num_active_task_instances(self, dag_maker, create_task_instance):
        session = settings.Session()

        ti1 = create_task_instance(
            dag_id="test_get_num_active_task_instances", task_id="task1", session=session
        )

        logical_date = DEFAULT_DATE + datetime.timedelta(days=1)
        dr = dag_maker.create_dagrun(
            logical_date=logical_date,
            run_type=DagRunType.MANUAL,
            state=None,
            run_id="2",
            session=session,
            data_interval=(logical_date, logical_date),
            run_after=logical_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        assert ti1 in session
        ti2 = dr.task_instances[0]
        ti2.task = ti1.task

        ti3 = create_task_instance(
            dag_id="test_get_num_active_task_instances_dummy", task_id="task2", session=session
        )
        assert ti3 in session
        assert ti1 in session

        ti1.state = State.RUNNING
        ti2.state = State.QUEUED
        ti3.state = State.RUNNING
        assert ti3 in session
        session.commit()

        assert ti1.get_num_active_task_instances(session=session) == 1
        assert ti2.get_num_active_task_instances(session=session) == 1
        assert ti3.get_num_active_task_instances(session=session) == 1

    def test_get_num_active_task_instances_per_dagrun(self, create_task_instance, dag_maker):
        session = settings.Session()

        with dag_maker(dag_id="test_dag"):
            MockOperator.partial(task_id="task_1").expand_kwargs([{"a": 1, "b": 2}, {"a": 3, "b": 4}])
            MockOperator.partial(task_id="task_2").expand_kwargs([{"a": 1, "b": 2}])
            MockOperator.partial(task_id="task_3").expand_kwargs([{"a": 1, "b": 2}])

        dr1 = dag_maker.create_dagrun(
            logical_date=timezone.utcnow(), state=DagRunState.RUNNING, run_id="run_id_1", session=session
        )
        tis1 = {(ti.task_id, ti.map_index): ti for ti in dr1.task_instances}
        print(f"tis1: {tis1}")

        dr2 = dag_maker.create_dagrun(
            logical_date=timezone.utcnow(), state=DagRunState.RUNNING, run_id="run_id_2", session=session
        )
        tis2 = {(ti.task_id, ti.map_index): ti for ti in dr2.task_instances}

        assert tis1[("task_1", 0)] in session
        assert tis1[("task_1", 1)] in session
        assert tis1[("task_2", 0)] in session
        assert tis1[("task_3", 0)] in session
        assert tis2[("task_1", 0)] in session
        assert tis2[("task_1", 1)] in session
        assert tis2[("task_2", 0)] in session
        assert tis2[("task_3", 0)] in session

        tis1[("task_1", 0)].state = State.RUNNING
        tis1[("task_1", 1)].state = State.QUEUED
        tis1[("task_2", 0)].state = State.RUNNING
        tis1[("task_3", 0)].state = State.RUNNING
        tis2[("task_1", 0)].state = State.RUNNING
        tis2[("task_1", 1)].state = State.QUEUED
        tis2[("task_2", 0)].state = State.RUNNING
        tis2[("task_3", 0)].state = State.RUNNING

        session.commit()

        assert tis1[("task_1", 0)].get_num_active_task_instances(session=session, same_dagrun=True) == 1
        assert tis1[("task_1", 1)].get_num_active_task_instances(session=session, same_dagrun=True) == 1
        assert tis1[("task_2", 0)].get_num_active_task_instances(session=session) == 2
        assert tis1[("task_3", 0)].get_num_active_task_instances(session=session, same_dagrun=True) == 1

        assert tis2[("task_1", 0)].get_num_active_task_instances(session=session, same_dagrun=True) == 1
        assert tis2[("task_1", 1)].get_num_active_task_instances(session=session, same_dagrun=True) == 1
        assert tis2[("task_2", 0)].get_num_active_task_instances(session=session) == 2
        assert tis2[("task_3", 0)].get_num_active_task_instances(session=session, same_dagrun=True) == 1

    def test_get_num_active_task_instances_includes_deferred(self, dag_maker, create_task_instance):
        """
        get_num_active_task_instances should count DEFERRED TIs.

        Regression test for https://github.com/apache/airflow/issues/61700
        """
        session = settings.Session()

        ti1 = create_task_instance(
            dag_id="test_get_num_active_task_instances_deferred", task_id="task1", session=session
        )

        logical_date = DEFAULT_DATE + datetime.timedelta(days=1)
        dr = dag_maker.create_dagrun(
            logical_date=logical_date,
            run_type=DagRunType.MANUAL,
            state=None,
            run_id="2",
            session=session,
            data_interval=(logical_date, logical_date),
            run_after=logical_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        ti2 = dr.task_instances[0]
        ti2.task = ti1.task

        ti1.state = TaskInstanceState.RUNNING
        ti2.state = TaskInstanceState.DEFERRED
        session.commit()

        # Both RUNNING and DEFERRED should be counted
        assert ti1.get_num_active_task_instances(session=session) == 2
        assert ti2.get_num_active_task_instances(session=session) == 2

    def test_log_url(self, create_task_instance):
        ti = create_task_instance(dag_id="my_dag", task_id="op", logical_date=timezone.datetime(2018, 1, 1))

        expected_url = "http://localhost:8080/dags/my_dag/runs/test/tasks/op"
        assert ti.log_url == expected_url

        ti.map_index = 1
        ti.try_number = 2
        session = settings.Session()
        session.merge(ti)
        session.commit()

        expected_url = "http://localhost:8080/dags/my_dag/runs/test/tasks/op/mapped/1?try_number=2"
        assert ti.log_url == expected_url

    @pytest.mark.parametrize(
        ("mapped", "mapped_path"),
        [
            pytest.param(False, "", id="loop_iteration"),
            pytest.param(True, "/mapped/1", id="mapped"),
            pytest.param(None, "", id="task_not_attached"),
        ],
    )
    def test_log_url_selects_a_task_instance_in_a_region_by_its_region(self, dag_maker, mapped, mapped_path):
        with dag_maker("my_dag", serialized=True):
            if mapped:
                BashOperator.partial(task_id="op").expand(bash_command=["echo 1", "echo 2"])
            else:
                EmptyOperator(task_id="op")
        ti = dag_maker.create_dagrun(run_id="test").task_instances[0]
        ti.region_id, ti.region_index, ti.try_number = uuid6.uuid7(), 1, 2
        if mapped is None:
            ti.task = None

        assert ti.log_url == (
            f"http://localhost:8080/dags/my_dag/runs/test/tasks/op{mapped_path}"
            f"?region_id={ti.region_id}&region_index=1&try_number=2"
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"inlets": [Asset(uri="file://some.txt")]},
            {"outlets": [Asset(uri="file://some.txt")]},
            {"on_success_callback": lambda *args, **kwargs: None},
            {"on_execute_callback": lambda *args, **kwargs: None},
        ],
    )
    def test_is_schedulable_task_empty_operator_evaluates_true(self, kwargs, create_task_instance):
        ti = create_task_instance(
            dag_id="my_dag", task_id="op", logical_date=timezone.datetime(2018, 1, 1), **kwargs
        )
        assert ti.is_schedulable

    @pytest.mark.parametrize(
        "kwargs",
        [
            {},
            {"on_failure_callback": lambda *args, **kwargs: None},
            {"on_skipped_callback": lambda *args, **kwargs: None},
            {"on_retry_callback": lambda *args, **kwargs: None},
        ],
    )
    def test_is_schedulable_task_empty_operator_evaluates_false(self, kwargs, create_task_instance):
        ti = create_task_instance(
            dag_id="my_dag", task_id="op", logical_date=timezone.datetime(2018, 1, 1), **kwargs
        )
        assert not ti.is_schedulable

    def test_is_schedulable_task_non_empty_operator(self):
        dag = DAG(dag_id="test_dag")

        regular_task = BashOperator(task_id="regular", bash_command="echo test", dag=dag)
        mapped_task = BashOperator.partial(task_id="mapped", dag=dag).expand(bash_command=["echo 1"])

        regular_ti = _create_task_instance(task=regular_task, dag_version_id=mock.MagicMock())
        mapped_ti = _create_task_instance(task=mapped_task, dag_version_id=mock.MagicMock())

        assert regular_ti.is_schedulable
        assert mapped_ti.is_schedulable

    def test_mark_success_url(self, create_task_instance):
        now = pendulum.now("Europe/Brussels")
        ti = create_task_instance(dag_id="dag", task_id="op", logical_date=now)

        expected_url = "http://localhost:8080/dags/dag/runs/test/tasks/op"
        assert ti.mark_success_url == expected_url

    def test_overwrite_params_with_dag_run_conf(self, create_task_instance):
        ti = create_task_instance()
        dag_run = ti.dag_run
        dag_run.conf = {"override": True}
        ti.task.params = {"override": False}

        params = process_params(ti.task.dag, ti.task, dag_run.conf, suppress_exception=False)
        assert params["override"] is True

    def test_overwrite_params_with_dag_run_none(self, create_task_instance):
        ti = create_task_instance()
        ti.task.params = {"override": False}

        params = process_params(ti.task.dag, ti.task, None, suppress_exception=False)
        assert params["override"] is False

    def test_overwrite_params_with_dag_run_conf_none(self, create_task_instance):
        ti = create_task_instance()
        dag_run = ti.dag_run
        ti.task.params = {"override": False}

        params = process_params(ti.task.dag, ti.task, dag_run.conf, suppress_exception=False)
        assert params["override"] is False

    def test_set_duration(self):
        task = EmptyOperator(task_id="op", email="test@test.test")
        ti = _create_task_instance(task=task, dag_version_id=mock.MagicMock())
        ti.start_date = datetime.datetime(2018, 10, 1, 1)
        ti.end_date = datetime.datetime(2018, 10, 1, 2)
        ti.set_duration()
        assert ti.duration == 3600

    def test_set_duration_empty_dates(self):
        task = EmptyOperator(task_id="op", email="test@test.test")
        ti = _create_task_instance(task=task, dag_version_id=mock.MagicMock())
        ti.set_duration()
        assert ti.duration is None

    @pytest.mark.backend("sqlite")
    @pytest.mark.parametrize(
        ("start_date", "end_date", "expected_duration"),
        [
            (
                timezone.datetime(2026, 6, 7, 12, 0, 1, 200000),
                timezone.datetime(2026, 6, 7, 12, 0, 3, 500000),
                2.3,
            ),
            (
                timezone.datetime(2026, 6, 7, 12, 0, 59, 200000),
                timezone.datetime(2026, 6, 7, 12, 1, 0, 500000),
                1.3,
            ),
            (
                timezone.datetime(2026, 6, 7, 12),
                timezone.datetime(2026, 6, 7, 13),
                3600.0,
            ),
        ],
    )
    def test_duration_expression_update_sqlite(
        self, create_task_instance, session, start_date, end_date, expected_duration
    ):
        ti = create_task_instance()
        ti.start_date = start_date
        session.flush()

        query = update(TI).where(TI.id == ti.id)
        session.execute(TI.duration_expression_update(end_date, query, session.get_bind()))
        ti.refresh_from_db(session=session)

        assert ti.end_date == end_date
        assert ti.duration == expected_duration

    def test_outlet_asset_extra(self, dag_maker: DagMaker, session: Session):
        from airflow.sdk.definitions.asset import Asset

        with dag_maker(schedule=None, serialized=True, session=session):

            @task(outlets=Asset("test_outlet_asset_extra_1"))
            def write1(*, outlet_events=None):
                if TYPE_CHECKING:
                    assert isinstance(outlet_events, dict)
                outlet_events[Asset("test_outlet_asset_extra_1")].extra = {
                    "foo": "bar",
                    "this": {"is": "nested", "value": 1},
                }

            write1()

            def _write2_post_execute(context, _):
                context["outlet_events"][Asset("test_outlet_asset_extra_2")].extra = {"x": 1}

            BashOperator(
                task_id="write2",
                bash_command=":",
                outlets=Asset("test_outlet_asset_extra_2"),
                post_execute=_write2_post_execute,
            )

        dr: DagRun = dag_maker.create_dagrun()
        for ti in dr.get_task_instances(session=session):
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        events: dict[str, AssetEvent] = dict(
            (str(row[0]), row[1]) for row in session.execute(select(AssetEvent.source_task_id, AssetEvent))
        )
        assert set(events) == {"write1", "write2"}

        assert events["write1"].source_dag_id == dr.dag_id
        assert events["write1"].source_run_id == dr.run_id
        assert events["write1"].source_task_id == "write1"
        assert events["write1"].asset.uri == "test_outlet_asset_extra_1"
        assert events["write1"].extra == {"foo": "bar", "this": {"is": "nested", "value": 1}}

        assert events["write2"].source_dag_id == dr.dag_id
        assert events["write2"].source_run_id == dr.run_id
        assert events["write2"].source_task_id == "write2"
        assert events["write2"].asset.uri == "test_outlet_asset_extra_2"
        assert events["write2"].extra == {"x": 1}

    def test_outlet_asset_extra_ignore_different(self, dag_maker, session):
        from airflow.sdk.definitions.asset import Asset

        with dag_maker(schedule=None, serialized=True, session=session):

            @task(outlets=Asset("test_outlet_asset_extra"))
            def write(*, outlet_events):
                outlet_events[Asset("test_outlet_asset_extra")].extra = {"one": 1}
                outlet_events[Asset("different_uri")].extra = {"foo": "bar"}  # Will be silently dropped.

            write()

        ti = dag_maker.run_ti("write")

        event = session.scalars(select(AssetEvent)).one()
        assert event.source_dag_id == ti.dag_id
        assert event.source_run_id == ti.run_id
        assert event.source_task_id == "write"
        assert event.extra == {"one": 1}

    def test_outlet_asset_alias(self, dag_maker, session):
        from airflow.sdk.definitions.asset import Asset

        asset_uri = "test_outlet_asset_alias_test_case_ds"
        alias_name_1 = "test_outlet_asset_alias_test_case_asset_alias_1"

        asm = AssetModel(id=1, uri=asset_uri)
        session.add_all([asm, AssetActive.for_asset(asm)])
        session.commit()

        with dag_maker(dag_id="producer_dag", schedule=None, serialized=True, session=session):

            @task(outlets=AssetAlias(alias_name_1))
            def producer(*, outlet_events):
                outlet_events[AssetAlias(alias_name_1)].add(Asset(asset_uri))

            producer()

        dr: DagRun = dag_maker.create_dagrun()

        for ti in dr.get_task_instances(session=session):
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        producer_events = session.execute(
            select(AssetEvent).where(AssetEvent.source_task_id == "producer")
        ).fetchall()

        assert len(producer_events) == 1

        producer_event = producer_events[0][0]
        assert producer_event.source_task_id == "producer"
        assert producer_event.source_dag_id == "producer_dag"
        assert producer_event.source_run_id == "test"
        assert producer_event.source_map_index == -1
        assert producer_event.asset.uri == asset_uri
        assert len(producer_event.source_aliases) == 1
        assert producer_event.extra == {}
        assert producer_event.source_aliases[0].name == alias_name_1

        asset_obj = session.scalar(select(AssetModel).where(AssetModel.uri == asset_uri))
        assert len(asset_obj.aliases) == 1
        assert asset_obj.aliases[0].name == alias_name_1

        asset_alias_obj = session.scalar(select(AssetAliasModel).where(AssetAliasModel.name == alias_name_1))
        assert len(asset_alias_obj.assets) == 1
        assert asset_alias_obj.assets[0].uri == asset_uri

    def test_outlet_multiple_asset_alias(self, dag_maker, session):
        from airflow.sdk.definitions.asset import Asset

        asset_uri = "test_outlet_maa_ds"
        asset_alias_name_1 = "test_outlet_maa_asset_alias_1"
        asset_alias_name_2 = "test_outlet_maa_asset_alias_2"
        asset_alias_name_3 = "test_outlet_maa_asset_alias_3"

        asm = AssetModel(id=1, uri=asset_uri)
        session.add_all([asm, AssetActive.for_asset(asm)])
        session.commit()

        with dag_maker(dag_id="producer_dag", schedule=None, serialized=True, session=session):

            @task(
                outlets=[
                    AssetAlias(asset_alias_name_1),
                    AssetAlias(asset_alias_name_2),
                    AssetAlias(asset_alias_name_3),
                ]
            )
            def producer(*, outlet_events):
                outlet_events[AssetAlias(asset_alias_name_1)].add(Asset(asset_uri))
                outlet_events[AssetAlias(asset_alias_name_2)].add(Asset(asset_uri))
                outlet_events[AssetAlias(asset_alias_name_3)].add(Asset(asset_uri), extra={"k": "v"})

            producer()

        dr: DagRun = dag_maker.create_dagrun()

        for ti in dr.get_task_instances(session=session):
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        producer_events = session.execute(
            select(AssetEvent).where(AssetEvent.source_task_id == "producer")
        ).fetchall()

        assert len(producer_events) == 2
        for row in producer_events:
            producer_event = row[0]
            assert producer_event.source_task_id == "producer"
            assert producer_event.source_dag_id == "producer_dag"
            assert producer_event.source_run_id == "test"
            assert producer_event.source_map_index == -1
            assert producer_event.asset.uri == asset_uri

            if not producer_event.extra:
                assert producer_event.extra == {}
                assert len(producer_event.source_aliases) == 2
                assert {alias.name for alias in producer_event.source_aliases} == {
                    asset_alias_name_1,
                    asset_alias_name_2,
                }
            else:
                assert producer_event.extra == {"k": "v"}
                assert len(producer_event.source_aliases) == 1
                assert producer_event.source_aliases[0].name == asset_alias_name_3

        asset_obj = session.scalar(select(AssetModel).where(AssetModel.uri == asset_uri))
        assert len(asset_obj.aliases) == 3
        assert {alias.name for alias in asset_obj.aliases} == {
            asset_alias_name_1,
            asset_alias_name_2,
            asset_alias_name_3,
        }

        asset_alias_objs = session.scalars(select(AssetAliasModel)).all()
        assert len(asset_alias_objs) == 3
        for asset_alias_obj in asset_alias_objs:
            assert len(asset_alias_obj.assets) == 1
            assert asset_alias_obj.assets[0].uri == asset_uri

    def test_outlet_asset_alias_through_metadata(self, dag_maker, session):
        asset_uri = "test_outlet_asset_alias_through_metadata_ds"
        asset_alias_name = "test_outlet_asset_alias_through_metadata_asset_alias"

        asm = AssetModel(id=1, uri="test_outlet_asset_alias_through_metadata_ds")
        session.add_all([asm, AssetActive.for_asset(asm)])
        session.commit()

        with dag_maker(dag_id="producer_dag", schedule=None, serialized=True, session=session):

            @task(outlets=AssetAlias(asset_alias_name))
            def producer(*, outlet_events):
                yield Metadata(Asset(asset_uri), extra={"key": "value"}, alias=AssetAlias(asset_alias_name))

            producer()

        dr: DagRun = dag_maker.create_dagrun()

        for ti in dr.get_task_instances(session=session):
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        producer_event = session.scalar(select(AssetEvent).where(AssetEvent.source_task_id == "producer"))

        assert producer_event.source_task_id == "producer"
        assert producer_event.source_dag_id == "producer_dag"
        assert producer_event.source_run_id == "test"
        assert producer_event.source_map_index == -1
        assert producer_event.asset.uri == asset_uri
        assert producer_event.extra == {"key": "value"}
        assert len(producer_event.source_aliases) == 1
        assert producer_event.source_aliases[0].name == asset_alias_name

        asset_obj = session.scalar(select(AssetModel).where(AssetModel.uri == asset_uri))
        assert len(asset_obj.aliases) == 1
        assert asset_obj.aliases[0].name == asset_alias_name

        asset_alias_obj = session.scalar(select(AssetAliasModel))
        assert len(asset_alias_obj.assets) == 1
        assert asset_alias_obj.assets[0].uri == asset_uri

    @pytest.mark.need_serialized_dag
    def test_outlet_asset_alias_asset_not_exists(self, dag_maker, session):
        asset_alias_name = "test_outlet_asset_alias_asset_not_exists_asset_alias"
        asset_uri = "does_not_exist"

        asset_model_chheck_stmt = select(AssetModel)
        asset_event_check_stmt = select(AssetEvent)

        assert session.scalar(asset_model_chheck_stmt) is None
        assert session.scalar(asset_event_check_stmt) is None

        with dag_maker(dag_id="producer_dag", schedule=None, session=session):

            @task(outlets=AssetAlias(asset_alias_name))
            def producer(*, outlet_events):
                outlet_events[AssetAlias(asset_alias_name)].add(Asset(asset_uri), extra={"key": "value"})

            producer()

        dag_maker.run_ti("producer")

        asset_model = session.scalars(asset_model_chheck_stmt).one()
        assert asset_model.uri == asset_uri
        assert asset_model.active is None, "dynamically created asset should be inactive"
        assert session.scalars(asset_event_check_stmt).one().uri == asset_uri

    def test_outlet_asset_alias_asset_inactive(self, dag_maker, session):
        asset1 = SerializedAsset("asset1", "asset1", "", {}, [])
        asset2 = SerializedAsset("asset2", "asset2", "", {}, [])
        asm1 = AssetModel.from_serialized(asset1)
        asm2 = AssetModel.from_serialized(asset2)
        session.add_all([asm1, asm2, AssetActive.for_asset(asm1)])
        session.flush()

        asset_alias_name = "alias_with_inactive_asset"

        with dag_maker(dag_id="producer_dag", schedule=None, session=session):

            @task(outlets=AssetAlias(asset_alias_name))
            def producer_without_inactive(*, outlet_events):
                outlet_events[AssetAlias(asset_alias_name)].add(asset1, extra={"key": "value1"})

            @task(outlets=AssetAlias(asset_alias_name))
            def producer_with_inactive(*, outlet_events):
                outlet_events[AssetAlias(asset_alias_name)].add(asset2, extra={"key": "value2"})

            producer_without_inactive() >> producer_with_inactive()

        dagrun = dag_maker.create_dagrun(session=session)
        dag_maker.run_ti("producer_without_inactive", dagrun, session=session)
        dag_maker.run_ti("producer_with_inactive", dagrun, session=session)

        producer_events = {
            e.source_task_id: e
            for e in session.scalars(select(AssetEvent).where(AssetEvent.source_dag_id == "producer_dag"))
        }
        assert set(producer_events) == {"producer_without_inactive", "producer_with_inactive"}

        assert producer_events["producer_without_inactive"].source_task_id == "producer_without_inactive"
        assert producer_events["producer_without_inactive"].source_dag_id == "producer_dag"
        assert producer_events["producer_without_inactive"].source_run_id == "test"
        assert producer_events["producer_without_inactive"].source_map_index == -1
        assert producer_events["producer_without_inactive"].asset.uri == "asset1"
        assert producer_events["producer_without_inactive"].extra == {"key": "value1"}
        assert len(producer_events["producer_without_inactive"].source_aliases) == 1
        assert producer_events["producer_without_inactive"].source_aliases[0].name == asset_alias_name

        assert producer_events["producer_with_inactive"].source_task_id == "producer_with_inactive"
        assert producer_events["producer_with_inactive"].source_dag_id == "producer_dag"
        assert producer_events["producer_with_inactive"].source_run_id == "test"
        assert producer_events["producer_with_inactive"].source_map_index == -1
        assert producer_events["producer_with_inactive"].asset.uri == "asset2"
        assert producer_events["producer_with_inactive"].extra == {"key": "value2"}
        assert len(producer_events["producer_with_inactive"].source_aliases) == 1
        assert producer_events["producer_with_inactive"].source_aliases[0].name == asset_alias_name

        asset_obj_1 = session.scalar(select(AssetModel).where(AssetModel.name == "asset1"))
        assert len(asset_obj_1.aliases) == 1
        assert asset_obj_1.aliases[0].name == asset_alias_name
        assert asset_obj_1.active is not None, "should stay active"

        asset_obj_2 = session.scalar(select(AssetModel).where(AssetModel.name == "asset2"))
        assert len(asset_obj_2.aliases) == 1
        assert asset_obj_2.aliases[0].name == asset_alias_name
        assert asset_obj_2.active is None, "should stay inactive"

        asset_alias_obj = session.scalar(select(AssetAliasModel))
        assert sorted(a.name for a in asset_alias_obj.assets) == ["asset1", "asset2"]

    def test_inlet_asset_extra(self, dag_maker, session, mock_supervisor_comms):
        from airflow.sdk.definitions.asset import Asset

        mock_supervisor_comms.send.return_value = AssetEventsResult(
            asset_events=[
                AssetEventResponse(
                    id=1,
                    created_dagruns=[],
                    timestamp=timezone.utcnow(),
                    extra={"from": f"write{i}"},
                    asset=AssetResponse(
                        name="test_inlet_asset_extra", uri="test_inlet_asset_extra", group="asset"
                    ),
                )
                for i in (1, 2, 3)
            ]
        )

        read_task_evaluated = False

        with dag_maker(schedule=None, serialized=True, session=session):

            @task(outlets=Asset("test_inlet_asset_extra"))
            def write(*, ti, outlet_events):
                outlet_events[Asset("test_inlet_asset_extra")].extra = {"from": ti.task_id}
                with pytest.raises(TypeError):
                    outlet_events["test_inlet_asset_extra"]

            @task(inlets=Asset("test_inlet_asset_extra"))
            def read(*, inlet_events):
                second_event = inlet_events[Asset("test_inlet_asset_extra")][1]
                assert second_event.asset.uri == "test_inlet_asset_extra"
                assert second_event.extra == {"from": "write2"}

                last_event = inlet_events[Asset("test_inlet_asset_extra")][-1]
                assert last_event.asset.uri == "test_inlet_asset_extra"
                assert last_event.extra == {"from": "write3"}

                with pytest.raises(KeyError):
                    inlet_events[Asset("does_not_exist")]
                with pytest.raises(IndexError):
                    inlet_events[Asset("test_inlet_asset_extra")][5]

                # TODO: Support slices.

                nonlocal read_task_evaluated
                read_task_evaluated = True

            [
                write.override(task_id="write1")(),
                write.override(task_id="write2")(),
                write.override(task_id="write3")(),
            ] >> read()

        dr: DagRun = dag_maker.create_dagrun()

        # Run "write1", "write2", and "write3" (in this order).
        decision = dr.task_instance_scheduling_decisions(session=session)
        for ti in sorted(decision.schedulable_tis, key=operator.attrgetter("task_id")):
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        # Run "read".
        decision = dr.task_instance_scheduling_decisions(session=session)
        for ti in decision.schedulable_tis:
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        # Should be done.
        assert not dr.task_instance_scheduling_decisions(session=session).schedulable_tis
        assert read_task_evaluated

    def test_inlet_unresolved_asset_alias(self, dag_maker, session, mock_supervisor_comms):
        asset_alias_name = "test_inlet_asset_extra_asset_alias"
        mock_supervisor_comms.send.return_value = AssetEventsResult(asset_events=[])

        asset_alias_model = AssetAliasModel(name=asset_alias_name)
        session.add(asset_alias_model)
        session.commit()

        with dag_maker(schedule=None, session=session):

            @task(inlets=AssetAlias(asset_alias_name))
            def read(*, inlet_events):
                with pytest.raises(IndexError):
                    inlet_events[AssetAlias(asset_alias_name)][0]

            read()

        dr: DagRun = dag_maker.create_dagrun()
        for ti in dr.get_task_instances(session=session):
            run_task_instance(ti, dag_maker.dag.get_task(ti.task_id), session=session)

        # Should be done.
        assert not dr.task_instance_scheduling_decisions(session=session).schedulable_tis

    def test_changing_of_asset_when_adrq_is_already_populated(self, dag_maker):
        """
        Test that when a task that produces asset has ran, that changing the consumer
        dag asset will not cause primary key blank-out
        """
        with dag_maker(schedule=None, serialized=False) as dag1:

            @task(outlets=Asset("test/1"))
            def test_task1():
                print(1)

            test_task1()

        dr1 = dag_maker.create_dagrun()
        test_task1 = dag1.get_task("test_task1")

        with dag_maker(dag_id="testdag", schedule=[Asset("test/1")]):

            @task
            def test_task2():
                print(1)

            test_task2()

        ti = dr1.get_task_instance(task_id="test_task1")
        run_task_instance(ti, dag1.get_task(ti.task_id))

        # Change the asset.
        with dag_maker(dag_id="testdag", schedule=[Asset("test2/1")]):

            @task
            def test_task2():
                print(1)

            test_task2()

    @staticmethod
    def _test_previous_dates_setup(
        schedule: str | datetime.timedelta | None,
        catchup: bool,
        scenario: list[TaskInstanceState],
        dag_maker,
    ) -> list:
        dag_id = "test_previous_dates"
        with dag_maker(dag_id=dag_id, schedule=schedule, catchup=catchup, serialized=True):
            task = EmptyOperator(task_id="task")

        def get_test_ti(logical_date: pendulum.DateTime, state: str) -> TI:
            dr = dag_maker.create_dagrun(
                run_id=f"test__{logical_date.isoformat()}",
                run_type=DagRunType.SCHEDULED,
                state=state,
                logical_date=logical_date,
                start_date=pendulum.now("UTC"),
            )
            ti = dr.task_instances[0]
            ti.task = task
            ti.set_state(state=State.SUCCESS, session=dag_maker.session)
            return ti

        date = cast("pendulum.DateTime", pendulum.parse("2019-01-01T00:00:00+00:00"))

        ret = []

        for idx, state in enumerate(scenario):
            new_date = date.add(days=idx)
            ti = get_test_ti(new_date, state)
            ret.append(ti)

        return ret

    _prev_dates_param_list = [
        pytest.param("0 0 * * * ", True, id="cron/catchup"),
        pytest.param("0 0 * * *", False, id="cron/no-catchup"),
        pytest.param(None, True, id="no-sched/catchup"),
        pytest.param(None, False, id="no-sched/no-catchup"),
        pytest.param(datetime.timedelta(days=1), True, id="timedelta/catchup"),
        pytest.param(datetime.timedelta(days=1), False, id="timedelta/no-catchup"),
    ]

    @pytest.mark.parametrize(("schedule", "catchup"), _prev_dates_param_list)
    def test_previous_ti(self, schedule, catchup, dag_maker) -> None:
        scenario = [State.SUCCESS, State.FAILED, State.SUCCESS]

        ti_list = self._test_previous_dates_setup(schedule, catchup, scenario, dag_maker)

        assert ti_list[0].get_previous_ti() is None

        assert ti_list[2].get_previous_ti().run_id == ti_list[1].run_id

        assert ti_list[2].get_previous_ti().run_id != ti_list[0].run_id

    @pytest.mark.parametrize(("schedule", "catchup"), _prev_dates_param_list)
    def test_previous_ti_success(self, schedule, catchup, dag_maker) -> None:
        scenario = [State.FAILED, State.SUCCESS, State.FAILED, State.SUCCESS]

        ti_list = self._test_previous_dates_setup(schedule, catchup, scenario, dag_maker)

        assert ti_list[0].get_previous_ti(state=State.SUCCESS) is None
        assert ti_list[1].get_previous_ti(state=State.SUCCESS) is None

        assert ti_list[3].get_previous_ti(state=State.SUCCESS).run_id == ti_list[1].run_id

        assert ti_list[3].get_previous_ti(state=State.SUCCESS).run_id != ti_list[2].run_id

    @provide_session
    def test_handle_failure_calls_listener(self, dag_maker, mocker, *, session: Session):
        class CustomOp(BaseOperator):
            def execute(self, context): ...

        start_date = timezone.datetime(2016, 6, 1)
        clear_db_runs()

        listener_callback_on_error = mocker.patch.object(
            get_listener_manager().pm.hook, "on_task_instance_failed", autospec=True
        )

        with dag_maker(dag_id="test_handle_failure", start_date=start_date, schedule=None) as dag:
            task1 = CustomOp(
                task_id="test_handle_failure_on_failure",
            )

        dag_maker.create_dagrun(session=session, run_type=DagRunType.MANUAL, start_date=start_date)

        logical_date = timezone.utcnow()
        dr = dag.create_dagrun(
            run_id="test2",
            run_type=DagRunType.MANUAL,
            logical_date=logical_date,
            state=DagRunState.RUNNING,
            start_date=logical_date - datetime.timedelta(hours=1),
            session=session,
            data_interval=(logical_date, logical_date),
            run_after=logical_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        dr.set_state(DagRunState.FAILED)
        ti1 = dr.get_task_instance(task1.task_id, session=session)
        ti1.task = task1

        ti1.state = State.FAILED
        error_message = "test failure handling"
        ti1.handle_failure(error_message)

        # check that the listener callback was called, and that it can access the error
        listener_callback_on_error.assert_called_once()
        callback_args = listener_callback_on_error.call_args.kwargs
        assert "error" in callback_args
        assert callback_args["error"] == error_message

    def test_handle_failure_updates_queued_task_updates_state(self, dag_maker):
        session = settings.Session()
        with dag_maker():
            task = EmptyOperator(task_id="mytask", retries=1)
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id)
        ti.state = State.QUEUED
        session.merge(ti)
        session.flush()
        assert ti.state == State.QUEUED
        ti.handle_failure("test queued ti", test_mode=True)
        assert ti.state == State.UP_FOR_RETRY

    def test_refresh_from_db_drops_pending_changes_of_a_deleted_row(self, dag_maker, session):
        with dag_maker():
            task = EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = State.RUNNING
        session.commit()
        with create_session(scoped=False) as other:
            other.execute(delete(TI).where(TI.id == ti.id))
        ti.hostname = "pending-change"

        assert ti.refresh_from_db(session=session) is False

        assert ti.state is None
        # A pending change would be flushed here as an update of the deleted row.
        session.commit()

    @pytest.mark.backend("sqlite")
    @pytest.mark.parametrize("retries", [0, 1], ids=["no_retries", "retries_left"])
    def test_handle_failure_skips_a_task_instance_deleted_while_its_listeners_run(
        self, dag_maker, session, mocker, retries
    ):
        """The listeners run without SQLite's write lock, so a delete that lands meanwhile is skipped."""
        with dag_maker(dag_id="test_handle_failure_deleted_during_listeners"):
            task = EmptyOperator(task_id="mytask", retries=retries)
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = State.RUNNING
        ti.try_number = 1
        session.commit()
        dag_id = ti.dag_id
        deleted_meanwhile: list[bool] = []

        def delete_while_failing(failing, error):
            deleted_meanwhile.append(_delete_task_instances_from_another_connection(session, dag_id))

        mocker.patch.object(TaskInstance, "notify_failure", autospec=True, side_effect=delete_while_failing)

        assert ti.handle_failure("boom", session=session) is ti
        session.commit()

        assert deleted_meanwhile == [True]
        remaining = session.scalars(
            select(TI).where(TI.dag_id == dag_id).execution_options(include_all_attempts=True)
        ).all()
        assert remaining == []

    @pytest.mark.backend("sqlite")
    def test_handle_failure_holds_the_sqlite_write_lock_from_the_claim_until_the_commit(
        self, dag_maker, session, mocker
    ):
        """SQLite has no row locks, so claiming the row must keep a delete out until the failure is saved."""
        with dag_maker(dag_id="test_handle_failure_sqlite_write_lock"):
            task = EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = State.RUNNING
        ti.try_number = 1
        session.commit()
        dag_id = ti.dag_id
        deleted_meanwhile: list[bool] = []

        def delete_before_saving(task_instance):
            deleted_meanwhile.append(_delete_task_instances_from_another_connection(session, dag_id))

        # The state is logged after the row is claimed and before it is saved.
        mocker.patch(
            "airflow.models.taskinstance._log_state", autospec=True, side_effect=delete_before_saving
        )

        ti.handle_failure("boom", session=session)

        assert deleted_meanwhile == [False]
        assert session.scalars(select(TI.state).where(TI.dag_id == dag_id)).all() == [State.FAILED]
        assert _delete_task_instances_from_another_connection(session, dag_id) is True

    @pytest.mark.backend("postgres")
    def test_handle_failure_saves_the_failure_without_the_dag_run_lock(self, dag_maker, session, mocker):
        """A clear locks the Dag run before the row, so saving a claimed row must not wait for the Dag run."""
        with dag_maker(dag_id="test_handle_failure_dag_run_lock"):
            task = EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = State.RUNNING
        ti.try_number = 1
        session.commit()

        with create_session(scoped=False) as clearing:

            def lock_the_dag_run_as_a_clear_does(task_instance):
                lock_dag_runs(clearing, [(dr.dag_id, dr.run_id)])

            # The state is logged after the row is claimed and before it is saved.
            mocker.patch(
                "airflow.models.taskinstance._log_state",
                autospec=True,
                side_effect=lock_the_dag_run_as_a_clear_does,
            )
            # Fails instead of hanging if saving the failure waits for the Dag run's lock.
            session.execute(text("SET LOCAL lock_timeout = '5s'"))
            try:
                ti.handle_failure("boom", session=session)
            finally:
                clearing.rollback()

        assert session.scalars(select(TI.state).where(TI.id == ti.id)).one() == State.FAILED

    def test_handle_failure_skips_a_deleted_task_instance(self, dag_maker, session):
        with dag_maker():
            task = EmptyOperator(task_id="mytask", retries=1)
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = State.RUNNING
        session.commit()
        with create_session(scoped=False) as other:
            other.execute(delete(TI).where(TI.id == ti.id))

        assert ti.handle_failure("deleted meanwhile", session=session) is ti
        session.commit()

        remaining = session.scalars(
            select(TI).where(TI.dag_id == ti.dag_id).execution_options(include_all_attempts=True)
        ).all()
        assert remaining == []

    def test_handle_failure_skips_a_task_instance_deleted_while_its_siblings_are_stopped(
        self, dag_maker, session
    ):
        """The commit that stops a running sibling releases the claim, so a delete after it is skipped."""
        dag_id = "test_handle_failure_fail_fast_deleted"
        with dag_maker(dag_id=dag_id, fail_fast=True):
            EmptyOperator(task_id="failing")
            EmptyOperator(task_id="sibling")
        dr = dag_maker.create_dagrun(session=session)
        tis = {ti.task_id: ti for ti in dr.task_instances}
        for ti in tis.values():
            ti.state = State.RUNNING
        session.commit()
        failing = tis["failing"]
        deleted = []

        def delete_failing_row(_session):
            if deleted:
                return
            deleted.append(failing.id)
            with create_session(scoped=False) as other:
                other.execute(delete(TI).where(TI.id == failing.id))

        event.listen(session, "after_commit", delete_failing_row)
        try:
            failing.handle_failure("boom", session=session)
        finally:
            event.remove(session, "after_commit", delete_failing_row)
        session.commit()

        session.expire_all()
        remaining = session.execute(select(TI.task_id, TI.state).where(TI.dag_id == dag_id)).all()
        assert remaining == [("sibling", State.FAILED)]

    def test_handle_failure_writes_the_failure_with_the_commit_that_stops_a_sibling(self, dag_maker, session):
        """That commit releases the failing row's lock, so it must also write the failure."""
        dag_id = "test_handle_failure_fail_fast_written"
        with dag_maker(dag_id=dag_id, fail_fast=True):
            EmptyOperator(task_id="failing")
            EmptyOperator(task_id="sibling")
        dr = dag_maker.create_dagrun(session=session)
        tis = {ti.task_id: ti for ti in dr.task_instances}
        for ti in tis.values():
            ti.state = State.RUNNING
        session.commit()
        failing = tis["failing"]
        committed_states = []

        def read_committed_states(_session):
            with create_session(scoped=False) as other:
                committed_states.append(
                    dict(other.execute(select(TI.task_id, TI.state).where(TI.dag_id == dag_id)).all())
                )

        event.listen(session, "after_commit", read_committed_states)
        try:
            failing.handle_failure("boom", session=session)
        finally:
            event.remove(session, "after_commit", read_committed_states)

        assert committed_states[0] == {"failing": State.FAILED, "sibling": State.FAILED}

    @pytest.mark.backend("sqlite")
    def test_handle_failure_leaves_the_siblings_of_a_task_instance_deleted_before_they_are_stopped(
        self, dag_maker, session, mocker
    ):
        """A failing row deleted after its reload is found by the claim, before a sibling is stopped."""
        dag_id = "test_handle_failure_fail_fast_deleted_before_stop"
        with dag_maker(dag_id=dag_id, fail_fast=True):
            EmptyOperator(task_id="failing")
            EmptyOperator(task_id="sibling")
        dr = dag_maker.create_dagrun(session=session)
        tis = {ti.task_id: ti for ti in dr.task_instances}
        for ti in tis.values():
            ti.state = State.RUNNING
        session.commit()
        failing = tis["failing"]
        deleted_meanwhile: list[bool] = []
        refresh_from_db = TaskInstance.refresh_from_db

        def delete_after_reloading(ti, **kwargs):
            reloaded = refresh_from_db(ti, **kwargs)
            if ti.id == failing.id and not deleted_meanwhile:
                deleted_meanwhile.append(
                    _delete_task_instances_from_another_connection(session, dag_id, task_id="failing")
                )
            return reloaded

        mocker.patch.object(
            TaskInstance, "refresh_from_db", autospec=True, side_effect=delete_after_reloading
        )

        assert failing.handle_failure("boom", session=session) is failing
        session.commit()

        assert deleted_meanwhile == [True]
        session.expire_all()
        remaining = session.execute(select(TI.task_id, TI.state).where(TI.dag_id == dag_id)).all()
        assert remaining == [("sibling", State.RUNNING)]

    @mock.patch("airflow.models.taskinstance._log_state", autospec=True)
    def test_handle_failure_logs_the_attempt_that_continues(self, mock_log_state, dag_maker, session):
        with dag_maker():
            task = EmptyOperator(task_id="mytask", retries=1)
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = State.RUNNING
        session.flush()

        retried = ti.handle_failure("test retry", session=session)

        assert retried.id != ti.id
        mock_log_state.assert_called_once_with(task_instance=retried)
        assert retried.state == State.UP_FOR_RETRY

    @patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_handle_failure_no_task(self, mock_get_backend, dag_maker):
        """
        When a task instance heartbeat timeout is detected for a DAG with a parse error,
        we need to be able to run handle_failure _without_ ti.task being set
        """
        mock_backend = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_backend

        session = settings.Session()
        with dag_maker():
            task = EmptyOperator(task_id="mytask", retries=1)
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.try_number += 1
        ti = session.merge(ti)
        ti.task = None
        ti.state = State.QUEUED
        session.flush()
        expected_stats_tags = {"dag_id": ti.dag_id, "task_id": ti.task_id, "run_type": dr.run_type}

        assert ti.task is None, "Check critical pre-condition"

        assert ti.state == State.QUEUED
        assert ti.try_number == 1

        ti = ti.handle_failure("test queued ti", test_mode=False)
        assert ti.state == State.UP_FOR_RETRY
        assert ti.try_number == 2

        mock_backend.incr.assert_any_call("ti_failures", tags=expected_stats_tags)
        mock_backend.incr.assert_any_call("operator_failures_EmptyOperator", tags=expected_stats_tags)
        mock_backend.incr.assert_any_call(
            "operator_failures", tags={**expected_stats_tags, "operator_name": "EmptyOperator"}
        )

    @pytest.mark.parametrize(
        ("retries", "expected_state"),
        [
            pytest.param(1, "up_for_retry", id="retry_left"),
            pytest.param(0, "failed", id="no_retry_left"),
        ],
    )
    @patch("airflow._shared.observability.metrics.stats._get_backend", autospec=True)
    def test_handle_failure_counts_the_finish_and_duration(
        self, mock_get_backend, dag_maker, time_machine, retries, expected_state
    ):
        mock_backend = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_backend
        start_date = timezone.datetime(2024, 10, 31, 11, 0, 0)
        time_machine.move_to(timezone.datetime(2024, 10, 31, 12, 0, 0), tick=False)

        session = settings.Session()
        with dag_maker():
            task = EmptyOperator(task_id="mytask", retries=retries)
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.try_number += 1
        ti = session.merge(ti)
        ti.task = task
        ti.state = State.RUNNING
        ti.start_date = start_date
        session.flush()
        expected_stats_tags = {"dag_id": ti.dag_id, "task_id": ti.task_id, "run_type": dr.run_type}

        ti = ti.handle_failure("boom", test_mode=False)

        assert ti.state == expected_state
        mock_backend.incr.assert_any_call("ti.finish", tags={**expected_stats_tags, "state": expected_state})
        mock_backend.timing.assert_any_call("task.duration", 60 * 60 * 1000, tags=expected_stats_tags)

    def test_handle_failure_task_undefined(self, create_task_instance):
        """
        When the loaded taskinstance does not use refresh_from_task, the task may be undefined.
        For example:
            the DAG file has been deleted before executing _execute_task_callbacks
        """
        ti = create_task_instance()
        del ti.task
        ti.handle_failure("test ti.task undefined")

    def test_handle_failure_fail_fast(self, dag_maker, session):
        start_date = timezone.datetime(2016, 6, 1)

        class CustomOp(BaseOperator):
            def execute(self, context): ...

        reg_states = [State.RUNNING, State.FAILED, State.QUEUED, State.SCHEDULED, State.DEFERRED]

        with dag_maker(
            dag_id="test_handle_failure_fail_fast",
            start_date=start_date,
            schedule=None,
            fail_fast=True,
        ):
            CustomOp(task_id="task1", trigger_rule="all_success")
            for i, _ in enumerate(reg_states):
                CustomOp(task_id=f"reg_Task{i}")
            CustomOp(task_id="fail_Task")

        logical_date = timezone.utcnow()
        dr = dag_maker.create_dagrun(
            run_id="test_ff",
            run_type=DagRunType.MANUAL,
            logical_date=logical_date,
            state=DagRunState.RUNNING,
            session=session,
            data_interval=(logical_date, logical_date),
            run_after=logical_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        dr.set_state(DagRunState.SUCCESS)

        tis = {ti.task_id: ti for ti in dr.task_instances}
        tis["task1"].state = State.SUCCESS
        for i, state in enumerate(reg_states):
            tis[f"reg_Task{i}"].state = state
        tis["fail_Task"].state = State.FAILED
        session.flush()

        tis["fail_Task"].handle_failure("test retry handling")
        assert {task_id: ti.state for task_id, ti in tis.items()} == {
            "task1": State.SUCCESS,
            "fail_Task": State.FAILED,
            "reg_Task0": State.FAILED,
            "reg_Task1": State.FAILED,
            "reg_Task2": State.SKIPPED,
            "reg_Task3": State.SKIPPED,
            "reg_Task4": State.SKIPPED,
        }

    @pytest.mark.parametrize("victim_state", [None, TaskInstanceState.SCHEDULED, TaskInstanceState.RUNNING])
    def test_stop_remaining_tasks_skips_task_removed_from_dag(self, dag_maker, session, victim_state):
        dag_id = "test_stop_remaining_tasks_skips_task_removed_from_dag"
        with dag_maker(dag_id=dag_id, fail_fast=True, serialized=True, session=session):
            EmptyOperator(task_id="boom")
            EmptyOperator(task_id="victim")
        dr = dag_maker.create_dagrun(session=session)
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
        tis["boom"].state = TaskInstanceState.FAILED
        tis["victim"].state = victim_state
        session.flush()

        # Re-parse without "victim"; the unversioned run resolves to this latest version.
        with dag_maker(dag_id=dag_id, fail_fast=True, serialized=True, session=session):
            EmptyOperator(task_id="boom")
        latest_dag = DBDagBag().get_dag_for_run(dag_run=dr, session=session)
        assert "victim" not in latest_dag.task_dict

        _stop_remaining_tasks(task_instance=tis["boom"], dag=latest_dag, session=session)

        assert tis["victim"].state == victim_state

    def test_stop_remaining_tasks_leaves_finished_tis_unchanged(self, dag_maker, session):
        with dag_maker(
            dag_id="test_stop_remaining_tasks_leaves_finished_tis_unchanged",
            fail_fast=True,
            serialized=True,
            session=session,
        ):
            for task_id in ("boom", "upstream_failed", "removed", "no_state"):
                EmptyOperator(task_id=task_id)
        dr = dag_maker.create_dagrun(session=session)
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
        tis["boom"].state = TaskInstanceState.FAILED
        tis["upstream_failed"].state = TaskInstanceState.UPSTREAM_FAILED
        tis["removed"].state = TaskInstanceState.REMOVED
        tis["no_state"].state = None
        session.flush()

        _stop_remaining_tasks(task_instance=tis["boom"], dag=dag_maker.serialized_dag, session=session)

        assert {task_id: ti.state for task_id, ti in tis.items()} == {
            "boom": TaskInstanceState.FAILED,
            "upstream_failed": TaskInstanceState.UPSTREAM_FAILED,
            "removed": TaskInstanceState.REMOVED,
            "no_state": TaskInstanceState.SKIPPED,
        }

    def test_retries_on_other_exceptions(self, dag_maker):
        def fail():
            raise AirflowException("maybe this will pass?")

        with dag_maker(dag_id="test_retries_on_other_exceptions"):
            task = PythonOperator(
                task_id="test_raise_other_exception",
                python_callable=fail,
                retries=1,
            )
        ti = dag_maker.create_dagrun(logical_date=timezone.utcnow()).task_instances[0]
        with contextlib.suppress(AirflowException):
            run_task_instance(ti, task)
        assert ti.state == State.UP_FOR_RETRY

    def test_set_state_up_for_retry(self, create_task_instance):
        ti = create_task_instance(state=State.RUNNING)

        start_date = timezone.utcnow()
        ti.start_date = start_date

        ti.set_state(State.UP_FOR_RETRY)
        assert ti.state == State.UP_FOR_RETRY
        assert ti.start_date == start_date, "Start date should have been left alone"
        assert ti.start_date < ti.end_date
        assert ti.duration > 0

    def test_refresh_from_db(self, create_task_instance):
        run_date = timezone.utcnow()
        hybrid_props = ["rendered_map_index", "task_display_name"]
        expected_values = {
            "task_id": "test_refresh_from_db_task",
            "dag_id": "test_refresh_from_db_dag",
            "run_id": "test",
            "region_id": uuid6.uuid7(),
            "region_index": -1,
            "start_date": run_date + datetime.timedelta(days=1),
            "end_date": run_date + datetime.timedelta(days=1, seconds=1, milliseconds=234),
            "duration": 1.234,
            "state": State.SUCCESS,
            "try_number": 1,
            "max_tries": 1,
            "hostname": "some_unique_hostname",
            "id": uuid6.uuid7(),
            "unixname": "some_unique_unixname",
            "pool": "some_fake_pool_id",
            "pool_slots": 25,
            "queue": "some_queue_id",
            "priority_weight": 123,
            "operator": "some_custom_operator",
            "custom_operator_name": "some_custom_operator",
            "is_stub": False,
            "queued_dttm": run_date + datetime.timedelta(hours=1),
            "scheduled_dttm": run_date + datetime.timedelta(hours=1),
            "rendered_map_index": None,
            "queued_by_job_id": 321,
            "pid": 123,
            "last_heartbeat_at": run_date + datetime.timedelta(hours=1, seconds=4),
            "executor": "some_executor",
            "executor_config": {"Some": {"extra": "information"}},
            "external_executor_id": "some_executor_id",
            "trigger_timeout": None,
            "trigger_id": None,
            "next_kwargs": None,
            "next_method": None,
            "updated_at": None,
            "task_display_name": "Test Refresh from DB Task",
            "dag_version_id": mock.ANY,
            "context_carrier": {},
            "retry_delay_override": 60.0,
            "retry_reason": "Rate limit, backing off",
            "retry_at": None,
            "working_set": True,
            "archived_reason": None,
        }
        # Make sure we aren't missing any new value in our expected_values list.
        expected_keys = {f"task_instance.{key}" for key in expected_values}
        assert {str(c) for c in TI.__table__.columns} == expected_keys, (
            "Please add all non-foreign values of TaskInstance to this list. "
            "This prevents refresh_from_db() from missing a field."
        )

        ti = create_task_instance(
            task_id=expected_values["task_id"],
            task_display_name=expected_values["task_display_name"],
            dag_id=expected_values["dag_id"],
        )
        for key, expected_value in expected_values.items():
            if key not in hybrid_props:
                setattr(ti, key, expected_value)
        with create_session() as session:
            session.merge(ti)
            session.commit()

        mock_task = mock.MagicMock(spec=SerializedBaseOperator)
        mock_task.task_id = expected_values["task_id"]
        mock_task.dag_id = expected_values["dag_id"]

        ti = TI(task=mock_task, run_id="test", dag_version_id=ti.dag_version_id)
        ti.id = expected_values["id"]
        ti.refresh_from_db()
        for key, expected_value in expected_values.items():
            assert hasattr(ti, key), f"Key {key} is missing in the TaskInstance."
            # refresh_from_db looks the row up by id, so id is its input rather than something it loads.
            if key not in hybrid_props and key != "id":
                assert getattr(ti, key) == expected_value, (
                    f"Key: {key} had different values. Make sure it loads it in the refresh refresh_from_db()"
                )

    def test_operator_field_with_serialization(self, create_task_instance):
        ti = create_task_instance()
        assert ti.task.task_type == "EmptyOperator"
        assert ti.task.operator_name == "EmptyOperator"

        # Verify that ti.operator field renders correctly "without" Serialization
        assert ti.operator == "EmptyOperator"

        serialized_op = OperatorSerialization.serialize_operator(ti.task)
        deserialized_op = OperatorSerialization.deserialize_operator(serialized_op)
        assert deserialized_op.task_type == "EmptyOperator"
        # Verify that ti.operator field renders correctly "with" Serialization
        ser_ti = TI(task=deserialized_op, run_id=None, dag_version_id=ti.dag_version_id)
        assert ser_ti.operator == "EmptyOperator"
        assert ser_ti.task.operator_name == "EmptyOperator"

    def test_clear_db_references(self, session, create_task_instance):
        tables = [RenderedTaskInstanceFields, XComModel]
        ti = create_task_instance()
        ti.note = "sample note"

        session.merge(ti)
        session.commit()
        for table in [RenderedTaskInstanceFields]:
            session.add(table(ti, render_templates=False))
        XComModel.set(key="key", value="value", task_id=ti.task_id, dag_id=ti.dag_id, run_id=ti.run_id)
        session.commit()
        for table in tables:
            assert session.scalar(select(func.count()).select_from(table)) == 1

        ti_note = session.scalar(select(TaskInstanceNote).where(TaskInstanceNote.ti_id == ti.id))
        assert ti_note.content == "sample note"

        ti.clear_db_references(session)
        for table in tables:
            assert session.scalar(select(func.count()).select_from(table)) == 0

        assert session.scalar(select(TaskInstanceNote).where(TaskInstanceNote.ti_id == ti.id)) is None

    def test_skipped_task_call_on_skipped_callback(self, dag_maker):
        def raise_skip_exception():
            raise AirflowSkipException

        on_skipped_callback_function = mock.Mock(
            __call__=mock.MagicMock(),
            __name__="on_skipped_callback_function",
        )

        on_success_callback_function = mock.Mock(
            __call__=mock.MagicMock(),
            __name__="on_success_callback_function",
        )

        with dag_maker(dag_id="test_skipped_task", serialized=True):
            task = PythonOperator(
                task_id="test_skipped_task",
                python_callable=raise_skip_exception,
                on_skipped_callback=on_skipped_callback_function,
                on_success_callback=on_success_callback_function,
            )
        dr = dag_maker.create_dagrun(logical_date=timezone.utcnow())
        ti = dr.task_instances[0]
        run_task_instance(ti, task)
        assert ti.state == State.SKIPPED
        on_skipped_callback_function.assert_called_once()
        on_success_callback_function.assert_not_called()

    def test_task_instance_history_is_created_when_ti_goes_for_retry(self, dag_maker, session):
        with dag_maker(serialized=True):
            task = BashOperator(
                task_id="test_history_tab",
                bash_command="ech",
                retries=1,
                retry_delay=datetime.timedelta(seconds=2),
            )

        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        try_id = ti.id
        with pytest.raises(AirflowException):
            run_task_instance(ti, task)
        ti = session.scalar(select(TaskInstance))
        # the ti.id should be different from the previous one
        assert ti.id != try_id
        assert ti.state == State.UP_FOR_RETRY
        assert session.scalar(select(func.count()).select_from(TaskInstance)) == 1
        tih = session.scalars(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .execution_options(include_all_attempts=True)
        ).all()
        assert len(tih) == 1
        # the new try_id should be different from what's recorded in tih
        assert tih[0].id == try_id

    def test_record_ti_stamps_end_date_when_unset_for_non_finished_state(self, dag_maker, session):
        """record_ti() must fill in end_date/duration when archiving a non-finished TI with end_date=None."""
        archive_time = pendulum.datetime(2024, 6, 15, 12, 0, 0, tz="UTC")
        start = pendulum.datetime(2024, 6, 15, 11, 50, 0, tz="UTC")

        with dag_maker(serialized=True):
            EmptyOperator(task_id="test_record_ti_fallback")

        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        ti.state = TaskInstanceState.RUNNING
        ti.start_date = start
        ti.end_date = None
        session.flush()

        with time_machine.travel(archive_time, tick=False):
            ti.archive(reason="retry", session=session)
        session.flush()

        tih = session.scalars(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .execution_options(include_all_attempts=True)
        ).one()
        assert tih.state == str(TaskInstanceState.FAILED)
        assert tih.end_date == archive_time
        assert tih.duration == (archive_time - start).total_seconds()

    @pytest.mark.parametrize(
        ("first_ti", "second_ti"),
        [
            pytest.param(
                ("dag_1", "run_1", "task_1", -1),
                ("dag_2", "run_1", "task_1", -1),
                id="tasks_with_different_dags",
            ),
            pytest.param(
                ("dag_1", "run_1", "task_1", -1),
                ("dag_1", "run_2", "task_1", -1),
                id="tasks_with_different_runs",
            ),
            # There are no cases with equal dag_id/run_id because create_task_instance()
            # creates a DagRun each time, and DagRun has a unique (dag_id, run_id) constraint.
        ],
    )
    def test_get_task_instance_disambiguates_by_dag_id_and_run_id(
        self, create_task_instance, session, first_ti, second_ti
    ):
        dag_id_1, run_id_1, task_id_1, map_index_1 = first_ti
        dag_id_2, run_id_2, task_id_2, map_index_2 = second_ti

        ti1 = create_task_instance(
            dag_id=dag_id_1,
            run_id=run_id_1,
            task_id=task_id_1,
            map_index=map_index_1,
            session=session,
        )
        ti2 = create_task_instance(
            dag_id=dag_id_2,
            run_id=run_id_2,
            task_id=task_id_2,
            map_index=map_index_2,
            session=session,
        )

        # Regression setup for #64957: if dag_id is ignored, this lookup key becomes ambiguous.
        if dag_id_1 != dag_id_2:
            ambiguous_count = session.scalar(
                select(func.count())
                .select_from(TI)
                .filter_by(run_id=run_id_1, task_id=task_id_1, map_index=map_index_1)
            )
            assert ambiguous_count == 2, "Setup failure: expected two TIs matching without dag_id filter"

        # This case does not target the original regression directly (run_id was already filtered),
        # but we keep it as defense-in-depth against future changes.
        found_1 = TI.get_task_instance(
            dag_id=dag_id_1,
            run_id=run_id_1,
            task_id=task_id_1,
            map_index=map_index_1,
            session=session,
        )
        found_2 = TI.get_task_instance(
            dag_id=dag_id_2,
            run_id=run_id_2,
            task_id=task_id_2,
            map_index=map_index_2,
            session=session,
        )

        assert found_1 is not None
        assert found_2 is not None

        assert found_1.id == ti1.id
        assert found_2.id == ti2.id

        # Keep dag_id assertions explicit to document the regression intent (#64957):
        # get_task_instance() must disambiguate identical run/task/map_index by dag_id.
        assert found_1.dag_id == dag_id_1
        assert found_2.dag_id == dag_id_2

    @pytest.mark.execution_timeout(10)
    @pytest.mark.parametrize(
        ("map_indexes", "expected"),
        [
            pytest.param(None, {-1: 2, 0: 5, 1: 6}, id="all-indexes"),
            pytest.param((0,), {0: 5}, id="selected-current-index"),
            pytest.param((1,), {1: 6}, id="selected-archived-index"),
            pytest.param((), {}, id="empty-indexes"),
            pytest.param((99,), {}, id="missing-index"),
        ],
    )
    def test_get_last_try_numbers_includes_current_and_archived_attempts(
        self, ownership_session, map_indexes, expected
    ):
        session = ownership_session
        attempt = session.get(TaskInstance, CURRENT_ID)
        assert attempt is not None
        for map_index, number, working_set in ((0, 4, None), (0, 5, True), (1, 6, None)):
            session.execute(
                sa.insert(TaskInstance.__table__).values(
                    id=uuid6.uuid7(),
                    dag_id=attempt.dag_id,
                    task_id=attempt.task_id,
                    run_id=attempt.run_id,
                    region_index=map_index,
                    try_number=number,
                    working_set=working_set,
                    state=TaskInstanceState.FAILED,
                    max_tries=5,
                    pool=attempt.pool,
                    pool_slots=attempt.pool_slots,
                )
            )

        result = TaskInstance.get_last_try_numbers(
            dag_id=attempt.dag_id,
            task_id=attempt.task_id,
            run_id=attempt.run_id,
            map_indexes=map_indexes,
            session=session,
        )

        assert result == expected

    @pytest.mark.execution_timeout(10)
    def test_archival_preserves_attempt_and_children_and_returns_successor(self, ownership_session):
        session = ownership_session
        attempt = session.get(TaskInstance, CURRENT_ID)
        original_try = attempt.try_number
        attempt.state = TaskInstanceState.UP_FOR_RETRY

        successor = attempt.prepare_db_for_next_try(session)
        session.flush()

        assert attempt.id == CURRENT_ID
        assert attempt.try_number == original_try
        assert attempt.working_set is None
        assert attempt.state == TaskInstanceState.FAILED
        assert attempt.end_date is not None
        assert successor.id != CURRENT_ID
        assert successor.try_number == original_try + 1
        assert successor.working_set is True
        assert successor.state == TaskInstanceState.UP_FOR_RETRY
        assert successor.end_date is None
        assert (
            session.scalar(
                sa.select(sa.func.count())
                .select_from(TaskInstance)
                .execution_options(include_all_attempts=True)
            )
            == 3
        )
        assert session.scalar(sa.text("SELECT ti_id FROM task_reschedule")) is not None
        for owner, expected in [(attempt, 1), (successor, 0)]:
            query = build_xcom_read_query(
                producer_ids=sa.select(TaskInstance.id).where(TaskInstance.id == owner.id)
            )
            assert len(session.scalars(query.execution_options(include_all_attempts=True)).all()) == expected
        XComModel.set_for_attempt(task_instance_id=attempt.id, key="late", value=1, session=session)
        assert XComModelV2.get_for_attempt(successor.id, "late", session=session) is None

        with pytest.raises(ValueError, match="archived"):
            attempt.prepare_db_for_next_try(session)

        assert (
            session.scalar(
                sa.select(sa.func.count())
                .select_from(TaskInstance)
                .execution_options(include_all_attempts=True)
            )
            == 3
        )
        assert successor.working_set is True

    def test_archival_carries_the_note_to_the_successor(self, ownership_session):
        session = ownership_session
        attempt = session.get(TaskInstance, CURRENT_ID)
        attempt.note = "needs a look"
        session.flush()

        successor = attempt.prepare_db_for_next_try(session)
        session.flush()
        session.expire_all()

        assert session.get(TaskInstance, successor.id).note == "needs a look"
        assert session.get(TaskInstance, CURRENT_ID).note == "needs a look"

    def test_completing_a_restart_carries_the_note_to_the_successor(self, ownership_session):
        session = ownership_session
        attempt = session.get(TaskInstance, CURRENT_ID)
        attempt.state = TaskInstanceState.RESTARTING
        attempt.note = "cleared while running"
        session.flush()

        successor = attempt.complete_restart(session=session)
        session.expire_all()

        assert session.get(TaskInstance, successor.id).note == "cleared while running"

    @pytest.mark.parametrize(
        ("map_index", "deleted"),
        [
            pytest.param(None, True, id="all-map-indexes"),
            pytest.param(COORDINATES["map_index"], True, id="matching-map-index"),
            pytest.param(5, False, id="other-map-index"),
        ],
    )
    def test_delete_attempts_removes_current_and_archived_attempts_with_their_data(
        self, ownership_session, map_index, deleted
    ):
        session = ownership_session
        for attempt_id in (CURRENT_ID, HISTORY_ID):
            XComModel.set_for_attempt(task_instance_id=attempt_id, key="owned", value=1, session=session)
            RenderedTaskInstanceFields.set_for_attempt(
                task_instance_id=attempt_id, rendered_fields={"owned": 1}, session=session
            )
        session.commit()

        TaskInstance.delete_attempts(
            dag_id=COORDINATES["dag_id"],
            run_id=COORDINATES["run_id"],
            task_id=COORDINATES["task_id"],
            map_index=map_index,
            session=session,
        )
        session.commit()

        expected = set() if deleted else {CURRENT_ID, HISTORY_ID}
        assert (
            set(session.scalars(select(TaskInstance.id).execution_options(include_all_attempts=True)))
            == expected
        )
        assert set(session.scalars(select(XComModelV2.task_instance_id))) == expected
        assert set(session.scalars(select(RenderedTaskInstanceFields.task_instance_id))) == expected

    def test_orm_statements_ignore_archived_attempts_unless_asked(self, ownership_session):
        session = ownership_session
        session.expunge_all()
        include_all_attempts = {"include_all_attempts": True}

        assert set(session.scalars(select(TaskInstance.id))) == {CURRENT_ID}
        assert session.scalar(select(func.min(TaskInstance.try_number))) == 2
        assert session.scalar(select(TaskInstance.id).where(TaskInstance.id == HISTORY_ID)) is None
        assert set(session.scalars(select(TaskInstance.id).execution_options(**include_all_attempts))) == {
            CURRENT_ID,
            HISTORY_ID,
        }
        assert session.scalar(
            select(TaskInstance.id)
            .where(TaskInstance.id == HISTORY_ID)
            .execution_options(**include_all_attempts)
        )

    def test_primary_key_lookups_see_archived_attempts(self, ownership_session):
        session = ownership_session
        session.expunge_all()

        archived = session.get(TaskInstance, HISTORY_ID)

        assert archived is not None
        assert archived.working_set is None
        archived.state = TaskInstanceState.SKIPPED
        merged = session.merge(archived)
        assert merged is archived

    def test_bulk_update_ignores_archived_attempts(self, ownership_session):
        session = ownership_session

        updated = session.execute(update(TaskInstance).values(pid=99)).rowcount

        assert updated == 1
        pids = {
            row.id: row.pid
            for row in session.execute(
                select(TaskInstance.id, TaskInstance.pid).execution_options(include_all_attempts=True)
            )
        }
        assert pids[CURRENT_ID] == 99
        assert pids[HISTORY_ID] != 99

    def test_archived_attempt_loads_through_relationships_and_refresh(self, ownership_session):
        session = ownership_session
        archived = session.get(TaskInstance, HISTORY_ID, execution_options={"include_all_attempts": True})
        archived.note = "kept"
        session.flush()
        session.expire_all()

        note = session.scalar(select(TaskInstanceNote).where(TaskInstanceNote.ti_id == HISTORY_ID))
        assert note.task_instance.id == HISTORY_ID
        archived.refresh_from_db(session=session)
        assert archived.working_set is None

    def test_filter_for_tis_selects_only_the_current_attempt(self, ownership_session):
        session = ownership_session
        historical = session.get(TaskInstance, HISTORY_ID)

        selected = session.scalars(select(TaskInstance.id).where(TaskInstance.filter_for_tis([historical])))

        assert list(selected) == [CURRENT_ID]

    @pytest.mark.execution_timeout(10)
    def test_historical_attempt_keeps_its_identity_and_projectable_shape(self, ownership_session):
        session = ownership_session
        historical = session.get(TaskInstance, HISTORY_ID)

        historical.refresh_from_db(session=session)

        assert historical.id == HISTORY_ID
        assert historical.try_number == 1
        assert historical.working_set is None
        assert historical.trigger_id is None
        assert historical.dag_version_id is None
        assert historical.dag_version is None

    @pytest.mark.execution_timeout(10)
    def test_running_clear_waits_for_restart_acknowledgement(self, ownership_session):
        session = ownership_session
        attempt = session.get(TaskInstance, CURRENT_ID)
        attempt.external_executor_id = "old-executor"

        (current,) = clear_task_instances([attempt], session, dag_run_state=False)

        assert current is attempt
        assert current.state == TaskInstanceState.RESTARTING
        assert current.working_set is True
        assert (
            session.scalar(
                sa.select(sa.func.count())
                .select_from(TaskInstance)
                .execution_options(include_all_attempts=True)
            )
            == 2
        )
        successor = current.complete_restart(session=session)
        assert successor.state is None
        assert successor.external_executor_id is None
        assert current.id == CURRENT_ID
        assert current.working_set is None
        assert (
            session.scalar(
                sa.select(sa.func.count())
                .select_from(TaskInstance)
                .execution_options(include_all_attempts=True)
            )
            == 3
        )
        with pytest.raises(ValueError, match="current restarting"):
            current.complete_restart(session=session)

    @pytest.mark.execution_timeout(10)
    @pytest.mark.parametrize("historical_state", [TaskInstanceState.RUNNING, TaskInstanceState.QUEUED])
    def test_pool_capacity_and_current_queries_ignore_history(self, ownership_session, historical_state):
        session = ownership_session
        current = session.get(TaskInstance, CURRENT_ID)
        historical = session.get(TaskInstance, HISTORY_ID)
        historical.state = historical_state
        historical.pool_slots = 8
        current.pool_slots = 1
        pool = session.scalar(sa.select(Pool).where(Pool.pool == current.pool))
        if pool is None:
            pool = Pool(pool=current.pool, slots=10, include_deferred=False)
            session.add(pool)
        session.flush()

        stats = Pool.slots_stats(session=session)[current.pool]
        found = TaskInstance.get_task_instance(
            current.dag_id, current.run_id, current.task_id, current.map_index, session=session
        )
        run_tasks = DagRun.fetch_task_instances(current.dag_id, current.run_id, session=session)

        assert stats["running"] == 1
        assert stats["queued"] == 0
        assert found is current
        assert run_tasks == [current]
        session.expire(current.dag_run, ["task_instances"])
        assert current.dag_run.task_instances == [current]

    @pytest.mark.execution_timeout(10)
    @pytest.mark.parametrize(
        ("delete_method", "deleted_attempt"),
        [
            pytest.param("orm", "archived", id="archived-orm"),
            pytest.param("orm", "current", id="current-orm"),
            pytest.param("bulk", "archived", id="archived-bulk"),
            pytest.param("bulk", "current", id="current-bulk"),
            pytest.param("dagrun", None, id="dagrun"),
        ],
    )
    def test_deleting_attempts_cascades_only_their_owned_data(
        self, ownership_session, delete_method, deleted_attempt
    ):
        session = ownership_session
        archived = session.get(TaskInstance, CURRENT_ID)
        current = archived.prepare_db_for_next_try(session)
        for attempt in (archived, current):
            XComModel.set_for_attempt(task_instance_id=attempt.id, key="deletion", value=1, session=session)
            RenderedTaskInstanceFields.set_for_attempt(
                task_instance_id=attempt.id, rendered_fields={"owner": str(attempt.id)}, session=session
            )
        session.flush()

        if delete_method == "dagrun":
            session.delete(archived.dag_run)
            session.flush()

            assert session.scalar(sa.select(sa.func.count()).select_from(TaskInstance)) == 0
            for name in (
                "xcom_v1",
                "xcom_v2",
                "rtif_v1",
                "rtif_v2",
                "legacy_task_data_owner",
                "task_reschedule",
            ):
                assert session.scalar(sa.text(f"SELECT count(*) FROM {name}")) == 0
            return

        target, retained = (archived, current) if deleted_attempt == "archived" else (current, archived)
        if delete_method == "orm":
            session.delete(target)
        else:
            session.execute(
                sa.delete(TaskInstance)
                .where(TaskInstance.id == target.id)
                .execution_options(include_all_attempts=True)
            )
        session.flush()
        session.expire_all()

        assert session.get(TaskInstance, target.id) is None
        assert session.get(TaskInstance, retained.id) is not None
        assert session.get(TaskInstance, HISTORY_ID) is not None
        assert XComModelV2.get_for_attempt(target.id, "deletion", session=session) is None
        assert XComModelV2.get_for_attempt(retained.id, "deletion", session=session) is not None
        assert (
            session.scalar(
                select(RenderedTaskInstanceFields.id).where(
                    RenderedTaskInstanceFields.task_instance_id == target.id
                )
            )
            is None
        )
        assert (
            session.scalar(
                select(RenderedTaskInstanceFields.id).where(
                    RenderedTaskInstanceFields.task_instance_id == retained.id
                )
            )
            is not None
        )
        for name in ("xcom_v1", "rtif_v1", "legacy_task_data_owner", "task_reschedule"):
            assert session.scalar(sa.text(f"SELECT count(*) FROM {name}")) == int(
                deleted_attempt == "current"
            )
        assert session.scalars(select(TaskInstanceNote.ti_id)).all() == [retained.id]

    @pytest.mark.execution_timeout(10)
    def test_coordinate_xcom_reads_choose_current_producer_and_exact_try_reads_history(
        self, ownership_session
    ):
        session = ownership_session
        attempt = session.get(TaskInstance, CURRENT_ID)
        successor = attempt.prepare_db_for_next_try(session)
        XComModel.set_for_attempt(
            task_instance_id=successor.id, key="return_value", value="new", session=session
        )

        current = XComModel.get_many(run_id=attempt.run_id, dag_ids=attempt.dag_id, task_ids=attempt.task_id)
        old = XComModel.get_many(
            run_id=attempt.run_id,
            dag_ids=attempt.dag_id,
            task_ids=attempt.task_id,
            try_number=attempt.try_number,
        )

        assert session.scalars(current).one().task_instance_id == successor.id
        assert session.scalars(old).one().value == {"legacy": True}


@pytest.mark.parametrize("pool_override", [None, "test_pool2"])
@pytest.mark.parametrize("queue_by_policy", [None, "forced_queue"])
def test_refresh_from_task(pool_override, queue_by_policy, monkeypatch):
    default_queue = "test_queue"
    expected_queue = queue_by_policy or default_queue
    if queue_by_policy:
        # Apply a dummy cluster policy to check if it is always applied
        def mock_policy(task_instance: TaskInstance, dag_run=None):
            task_instance.queue = queue_by_policy

        monkeypatch.setattr("airflow.models.taskinstance.task_instance_mutation_hook", mock_policy)

    sdk_task = EmptyOperator(
        task_id="empty",
        queue=default_queue,
        pool="test_pool1",
        pool_slots=3,
        priority_weight=10,
        run_as_user="test",
        retries=30,
        executor_config={"KubernetesExecutor": {"image": "myCustomDockerImage"}},
    )
    ser_task = create_scheduler_operator(sdk_task)
    ti = TI(ser_task, run_id=None, dag_version_id=mock.MagicMock())
    ti.refresh_from_task(ser_task, pool_override=pool_override)

    assert ti.queue == expected_queue

    if pool_override:
        assert ti.pool == pool_override
    else:
        assert ti.pool == sdk_task.pool

    assert ti.pool_slots == sdk_task.pool_slots
    assert ti.priority_weight == ser_task.weight_rule.get_weight(ti)
    assert ti.run_as_user == sdk_task.run_as_user
    assert ti.max_tries == sdk_task.retries
    assert ti.executor_config == sdk_task.executor_config
    assert ti.operator == EmptyOperator.__name__

    # Test that refresh_from_task does not reset ti.max_tries
    expected_max_tries = sdk_task.retries + 10
    ti.max_tries = expected_max_tries
    ti.refresh_from_task(ser_task)
    assert ti.max_tries == expected_max_tries


@pytest.mark.parametrize(
    ("weight_rule", "expected_weight"),
    [
        pytest.param("downstream", 10 + 5, id="downstream-sums-descendants"),
        pytest.param("upstream", 10, id="upstream-no-ancestors"),
        pytest.param("absolute", 10, id="absolute-self-only"),
    ],
)
def test_refresh_from_task_with_non_serialized_operator(weight_rule, expected_weight):
    """Regression: TaskInstance must work with non-serialized operators whose weight_rule is a WeightRule enum."""
    with DAG(dag_id="test_dag"):
        root = EmptyOperator(task_id="root", priority_weight=10, weight_rule=weight_rule)
        child = EmptyOperator(task_id="child", priority_weight=5)
        root >> child

    ti = TI(root, run_id=None, dag_version_id=mock.MagicMock())

    assert ti.priority_weight == expected_weight


def test_defer_task_returns_false_when_no_start_from_trigger(create_task_instance):
    session = mock.MagicMock()
    ti = create_task_instance(
        dag_id="test_defer_task",
        task_id="test_defer_task_op",
    )
    assert not ti.defer_task(session=session)


def test_defer_task_returns_false_when_no_start_trigger_args(create_task_instance):
    session = mock.MagicMock()
    ti = create_task_instance(
        dag_id="test_defer_task",
        task_id="test_defer_task",
        start_from_trigger=True,
    )
    assert not ti.defer_task(session=session)


def test_defer_task(create_task_instance):
    from airflow.models.trigger import Trigger
    from airflow.triggers.base import StartTriggerArgs

    session = mock.MagicMock()
    ti = create_task_instance(
        dag_id="test_defer_task",
        task_id="test_defer_task_op",
        start_from_trigger=True,
        start_trigger_args=StartTriggerArgs(
            trigger_cls="trigger_cls",
            next_method="next_method",
            trigger_kwargs={"key": "value"},
        ),
    )
    assert ti.defer_task(session=session)

    # Check that session.add was called with a Trigger
    assert session.add.call_count == 1
    trigger_row = session.add.call_args[0][0]
    assert isinstance(trigger_row, Trigger)
    assert trigger_row.classpath == "trigger_cls"
    assert trigger_row.kwargs == {"key": "value"}
    assert (trigger_row.dag_id, trigger_row.used_by_ref) == ("test_defer_task", {"ti_id": str(ti.id)})

    # Check that session.flush was called
    session.flush.assert_called_once()

    # Check that TaskInstance state was updated
    assert ti.state == TaskInstanceState.DEFERRED
    assert ti.trigger_id == trigger_row.id
    assert ti.next_method == "next_method"
    assert ti.next_kwargs == {}

    # Check trigger_timeout is set (should be None since no timeout provided)
    assert ti.trigger_timeout is None


def test_defer_task_stringifies_non_json_next_kwargs(create_task_instance):
    from airflow.serialization.enums import stringify_encoding_keys
    from airflow.triggers.base import StartTriggerArgs

    session = mock.Mock(spec=["add", "flush"])
    delay = datetime.timedelta(minutes=5)
    start_at = timezone.utcnow()
    ti = create_task_instance(
        dag_id="test_defer_task_stringifies_non_json_next_kwargs",
        task_id="test_defer_task_stringifies_non_json_next_kwargs_op",
        start_from_trigger=True,
        start_trigger_args=StartTriggerArgs(
            trigger_cls="trigger_cls",
            next_method="next_method",
            trigger_kwargs={"key": "value"},
            next_kwargs={"start_at": start_at, "delay": delay},
        ),
    )

    assert ti.defer_task(session=session)
    json.dumps(ti.next_kwargs)
    assert ti.next_kwargs == stringify_encoding_keys(ti.start_trigger_args.next_kwargs)


def test_defer_task_with_trigger_timeout(create_task_instance):
    from airflow.models.trigger import Trigger
    from airflow.triggers.base import StartTriggerArgs

    session = mock.MagicMock()
    timeout = datetime.timedelta(hours=1)
    ti = create_task_instance(
        dag_id="test_defer_task_with_trigger_timeout",
        task_id="test_defer_task_with_trigger_timeout_op",
        start_from_trigger=True,
        start_trigger_args=StartTriggerArgs(
            trigger_cls="trigger_cls",
            next_method="next_method",
            trigger_kwargs={"key": "value"},
            timeout=timeout,
        ),
    )

    # Save start_date to calculate expected trigger_timeout
    now = timezone.utcnow()
    ti.start_date = now

    ti.defer_task(session=session)

    # Check session interactions
    assert session.add.call_count == 1
    trigger_row = session.add.call_args[0][0]
    assert isinstance(trigger_row, Trigger)
    session.flush.assert_called_once()

    # TaskInstance fields
    assert ti.state == TaskInstanceState.DEFERRED
    assert ti.trigger_id == trigger_row.id
    assert ti.next_method == "next_method"
    assert ti.next_kwargs == {}

    # Check trigger_timeout is set correctly (within a small tolerance)
    expected_timeout = now + timeout
    assert abs((ti.trigger_timeout - expected_timeout).total_seconds()) < 5


@pytest.mark.parametrize(
    ("initial_state", "initial_try_number", "expected_try_number"),
    [
        (None, 0, 1),
        (None, 3, 3),
        (TaskInstanceState.UP_FOR_RETRY, 3, 3),
        (TaskInstanceState.DEFERRED, 1, 1),
        (TaskInstanceState.UP_FOR_RESCHEDULE, 5, 5),
    ],
)
def test_defer_task_initializes_only_first_attempt(
    create_task_instance, session, initial_state, initial_try_number, expected_try_number
):
    from airflow.triggers.base import StartTriggerArgs

    ti = create_task_instance(
        dag_id="test_defer_task_try_number",
        task_id="test_defer_task_try_number_op",
        start_from_trigger=True,
        start_trigger_args=StartTriggerArgs(
            trigger_cls="trigger_cls",
            next_method="next_method",
            trigger_kwargs={},
        ),
    )
    ti.state = initial_state
    ti.try_number = initial_try_number
    ti.defer_task(session=session)
    assert ti.try_number == expected_try_number


def _defer_ti_in_testing_bundle(create_task_instance, session, *, with_team):
    """Create a deferrable TI whose Dag belongs to the ``testing`` bundle, then defer it."""
    from sqlalchemy import update

    from airflow.models.dag import DagModel
    from airflow.models.dagbundle import DagBundleModel
    from airflow.models.team import Team
    from airflow.triggers.base import StartTriggerArgs

    bundle = session.get(DagBundleModel, "testing")
    bundle.teams = [session.get(Team, "testing")] if with_team else []
    session.flush()

    ti = create_task_instance(
        dag_id="test_defer_team",
        task_id="op",
        start_from_trigger=True,
        start_trigger_args=StartTriggerArgs(
            trigger_cls="airflow.triggers.testing.SuccessTrigger",
            next_method="execute_complete",
            trigger_kwargs={"moment": "2024-01-01"},
        ),
        session=session,
    )
    session.execute(
        update(DagModel).where(DagModel.dag_id == "test_defer_team").values(bundle_name="testing")
    )
    session.flush()

    ti.defer_task(session=session)
    return ti


@pytest.mark.db_test
@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize(
    ("with_team", "expected_team_name"),
    [
        pytest.param(True, "testing", id="bundle-mapped-to-team"),
        pytest.param(False, None, id="bundle-without-team"),
    ],
)
def test_defer_task_populates_trigger_team_name(
    create_task_instance, session, testing_dag_bundle, testing_team, with_team, expected_team_name
):
    from airflow.models.trigger import Trigger

    _defer_ti_in_testing_bundle(create_task_instance, session, with_team=with_team)

    trigger = session.scalars(select(Trigger)).one()
    assert trigger.team_name == expected_team_name


@pytest.mark.db_test
@conf_vars({("core", "multi_team"): "False"})
def test_defer_task_skips_trigger_team_name_when_multi_team_disabled(
    create_task_instance, session, testing_dag_bundle, testing_team
):
    from airflow.models.trigger import Trigger

    _defer_ti_in_testing_bundle(create_task_instance, session, with_team=True)

    trigger = session.scalars(select(Trigger)).one()
    assert trigger.team_name is None


@pytest.mark.parametrize(
    ("queues_enabled", "expected_queue"),
    [
        pytest.param(True, "policy_queue", id="queues-enabled"),
        pytest.param(False, None, id="queues-disabled"),
    ],
)
def test_defer_task_registers_trigger_under_task_instance_queue(
    create_task_instance, session, queues_enabled, expected_queue
):
    from airflow.models.trigger import Trigger
    from airflow.triggers.base import StartTriggerArgs

    ti = create_task_instance(
        dag_id="test_defer_task_trigger_queue",
        task_id="test_defer_task_trigger_queue_op",
        start_from_trigger=True,
        start_trigger_args=StartTriggerArgs(
            trigger_cls="trigger_cls",
            next_method="next_method",
            trigger_kwargs={},
        ),
        session=session,
    )
    # What a task_instance_mutation_hook does: the task keeps the queue from the Dag file.
    ti.queue = "policy_queue"

    with conf_vars({("triggerer", "queues_enabled"): str(queues_enabled)}):
        ti.defer_task(session=session)

    assert session.get(Trigger, ti.trigger_id).queue == expected_queue


class TestTaskInstanceRelationships:
    @pytest.mark.parametrize(
        "attr",
        ["rendered_task_instance_fields", "hitl_detail"],
    )
    def test_noload_relationships_raise_without_joinedload(self, dag_maker, session, attr):
        """Accessing lazy='raise' relationships without joinedload should raise."""
        from sqlalchemy.exc import InvalidRequestError

        with dag_maker("test_dag", session=session):
            EmptyOperator(task_id="task_1")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task_1")
        session.merge(ti)
        session.commit()

        loaded_ti = session.scalar(select(TaskInstance).where(TaskInstance.id == ti.id))

        with pytest.raises(InvalidRequestError):
            getattr(loaded_ti, attr)


def _mapped_length_count(session) -> int:
    return session.scalar(
        select(func.count()).select_from(XComModel).where(XComModel.mapped_length.is_not(None))
    )


class TestTaskInstanceRecordMappedLengthXComPush:
    """Test TI.xcom_push() correctly records return value lengths for task-mapping."""

    def setup_class(self):
        """Ensure we start fresh."""
        with create_session() as session:
            session.execute(delete(XComModelV2))

    @pytest.mark.parametrize("xcom_value", [[1, 2, 3], {"a": 1, "b": 2}, "abc"])
    def test_not_recorded_if_leaf(self, dag_maker, xcom_value):
        """Return value should not be recorded if there are no downstreams."""
        with dag_maker(dag_id="test_not_recorded_for_unused", serialized=False) as dag:

            @dag.task()
            def push_something():
                return xcom_value

            push_something()

        ti = next(ti for ti in dag_maker.create_dagrun().task_instances if ti.task_id == "push_something")
        run_task_instance(ti, dag.get_task(ti.task_id))

        assert _mapped_length_count(dag_maker.session) == 0

    @pytest.mark.parametrize("xcom_value", [[1, 2, 3], {"a": 1, "b": 2}, "abc"])
    def test_not_recorded_if_not_used(self, dag_maker, xcom_value):
        """Return value should not be recorded if no downstreams are mapped."""
        with dag_maker(dag_id="test_not_recorded_for_unused", serialized=False) as dag:

            @dag.task()
            def push_something():
                return xcom_value

            @dag.task()
            def completely_different():
                pass

            push_something() >> completely_different()

        ti = next(ti for ti in dag_maker.create_dagrun().task_instances if ti.task_id == "push_something")
        run_task_instance(ti, dag.get_task(ti.task_id))

        assert _mapped_length_count(dag_maker.session) == 0

    @pytest.mark.parametrize("xcom_1", [[1, 2, 3], {"a": 1, "b": 2}, "abc"])
    @pytest.mark.parametrize("xcom_4", [[1, 2, 3], {"a": 1, "b": 2}])
    def test_not_recorded_if_irrelevant(self, dag_maker, xcom_1, xcom_4):
        """Return value should only be recorded if a mapped downstream uses the it."""
        with dag_maker(dag_id="test_not_recorded_for_unused") as dag:

            @dag.task()
            def push_1():
                return xcom_1

            @dag.task()
            def push_2():
                return [-1, -2]

            @dag.task()
            def push_3():
                return ["x", "y"]

            @dag.task()
            def push_4():
                return xcom_4

            @dag.task()
            def show(arg1, arg2):
                print(arg1, arg2)

            @task_group()
            def tg(arg):
                show(arg1=task_3, arg2=arg)

            task_3 = push_3()
            show.partial(arg1=push_1()).expand(arg2=push_2())
            tg.expand(arg=push_4())

        dr = dag_maker.create_dagrun()

        dag_maker.run_ti("push_1", dr)
        assert _mapped_length_count(dag_maker.session) == 0

        dag_maker.run_ti("push_2", dr)
        assert _mapped_length_count(dag_maker.session) == 1

        dag_maker.run_ti("push_3", dr)
        assert _mapped_length_count(dag_maker.session) == 1

        dag_maker.run_ti("push_4", dr)
        assert _mapped_length_count(dag_maker.session) == 2


def _run_in_order(dag_maker, dag_run, session, task_ids) -> None:
    """Run the schedulable task instances of each of ``task_ids``, one task after the other."""
    for task_id in task_ids:
        dag_run.refresh_from_db(session=session)
        for ti in dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis:
            if ti.task_id == task_id:
                dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        session.flush()


class TestMappedTaskInstanceReceiveValue:
    @pytest.mark.parametrize(
        ("literal", "expected_outputs"),
        [
            pytest.param([1, 2, 3], [1, 2, 3], id="list"),
            pytest.param({"a": 1, "b": 2}, [("a", 1), ("b", 2)], id="dict"),
        ],
    )
    def test_map_literal(self, literal, expected_outputs, dag_maker, session):
        outputs = []

        with dag_maker(dag_id="literal", session=session) as dag:

            @dag.task
            def show(value):
                outputs.append(value)

            show.expand(value=literal)

        dag_run = dag_maker.create_dagrun()
        mapped_tis = session.scalars(
            select(TI)
            .where(TI.task_id == "show", TI.dag_id == dag_run.dag_id, TI.run_id == dag_run.run_id)
            .order_by(TI.map_index)
        ).all()
        assert len(mapped_tis) == len(literal)

        for ti in sorted(mapped_tis, key=operator.attrgetter("map_index")):
            ti.refresh_from_task(dag_maker.serialized_dag.get_task("show"))
            run_task_instance(ti, dag_maker.dag.get_task("show"))
        assert outputs == expected_outputs

    @pytest.mark.parametrize(
        ("upstream_return", "expected_outputs"),
        [
            pytest.param([1, 2, 3], [1, 2, 3], id="list"),
            pytest.param({"a": 1, "b": 2}, [("a", 1), ("b", 2)], id="dict"),
        ],
    )
    def test_map_xcom(self, upstream_return, expected_outputs, dag_maker, session):
        outputs = []

        with dag_maker(dag_id="xcom", session=session, serialized=True) as dag:

            @dag.task
            def emit():
                return upstream_return

            @dag.task
            def show(value):
                outputs.append(value)

            show.expand(value=emit())

        dag_run = dag_maker.create_dagrun()
        emit_ti = dag_run.get_task_instance("emit", session=session)
        emit_ti.refresh_from_task(dag_maker.serialized_dag.get_task("emit"))
        dag_maker.run_ti(emit_ti.task_id, dag_run=dag_run, session=session)

        show_task = dag_maker.serialized_dag.get_task("show")
        mapped_tis, max_map_index = expand_mapped_task_instances(show_task, dag_run.run_id, session=session)
        assert max_map_index + 1 == len(mapped_tis) == len(upstream_return)

        for ti in sorted(mapped_tis, key=operator.attrgetter("map_index")):
            ti.refresh_from_task(show_task)
            dag_maker.run_ti(ti.task_id, dag_run=dag_run, map_index=ti.map_index, session=session)
        assert outputs == expected_outputs

    @pytest.mark.parametrize("width", [20, 200])
    def test_map_xcom_wide_batched_expand(self, dag_maker, session, width):
        """Expansion and subsequent DagRun access use bounded queries at either width."""
        from sqlalchemy.orm.base import NO_VALUE

        upstream_return = list(range(width))

        with dag_maker(dag_id="xcom_wide", session=session, serialized=True) as dag:

            @dag.task
            def emit():
                return upstream_return

            @dag.task
            def show(value):
                return value

            show.expand(value=emit())

        dag_run = dag_maker.create_dagrun()
        emit_ti = dag_run.get_task_instance("emit", session=session)
        emit_ti.refresh_from_task(dag_maker.serialized_dag.get_task("emit"))
        dag_maker.run_ti(emit_ti.task_id, dag_run=dag_run, session=session)

        show_task = dag_maker.serialized_dag.get_task("show")
        with assert_queries_count(10):
            mapped_tis, max_map_index = expand_mapped_task_instances(
                show_task, dag_run.run_id, session=session
            )

        assert len(mapped_tis) == width
        assert max_map_index + 1 == width
        assert sorted(ti.map_index for ti in mapped_tis) == list(range(width))

        for ti in mapped_tis:
            assert ti.state is None
            assert ti in session
            assert ti.task is not None
            assert sa_inspect(ti).attrs.dag_run.loaded_value is not NO_VALUE

        persisted = session.scalars(
            select(TI)
            .where(TI.task_id == "show", TI.dag_id == dag_run.dag_id, TI.run_id == dag_run.run_id)
            .order_by(TI.map_index)
        ).all()
        assert [ti.map_index for ti in persisted] == list(range(width))

        # dag_run priming means get_dagrun() is a cache hit: zero SELECTs against dag_run.
        dag_run_selects = []

        def _on_cursor_execute(conn, cursor, statement, parameters, context, executemany):
            normalized = " ".join(statement.lower().split())
            if "select" in normalized and "from dag_run" in normalized:
                dag_run_selects.append(statement)

        event.listen(session.bind, "after_cursor_execute", _on_cursor_execute)
        try:
            for ti in mapped_tis:
                returned = ti.get_dagrun(session=session)
                assert returned.run_id == dag_run.run_id
        finally:
            event.remove(session.bind, "after_cursor_execute", _on_cursor_execute)
        assert dag_run_selects == [], (
            f"get_dagrun() on primed mapped TIs issued {len(dag_run_selects)} dag_run SELECT(s); "
            "the relationship priming should make these cache hits"
        )

    def test_revise_map_indexes_grow_batched(self, dag_maker, session):
        """``DagRun._revise_map_indexes_if_mapped`` adds the new TIs via the batched path.

        Simulates a mid-run length grow: expand once at a narrow width, then re-run the
        revise path after the upstream XCom has grown, and assert the additional indexes
        are created contiguously without losing any existing ones. Also pins the revise
        call's query count.
        """
        from airflow.models.xcom import XComModel

        with dag_maker(dag_id="xcom_revise", session=session, serialized=True) as dag:

            @dag.task
            def emit():
                return [1, 2, 3]

            @dag.task
            def show(value):
                return value

            show.expand(value=emit())

        dag_run = dag_maker.create_dagrun()
        emit_ti = dag_run.get_task_instance("emit", session=session)
        emit_ti.refresh_from_task(dag_maker.serialized_dag.get_task("emit"))
        dag_maker.run_ti(emit_ti.task_id, dag_run=dag_run, session=session)

        show_task = dag_maker.serialized_dag.get_task("show")
        mapped_tis, max_map_index = expand_mapped_task_instances(show_task, dag_run.run_id, session=session)
        assert len(mapped_tis) == 3
        assert max_map_index == 2

        # Grow the upstream's pushed length 3 -> 5 by rewriting the return-value XCom.
        XComModel.set(
            key="return_value",
            value=[1, 2, 3, 4, 5],
            dag_id=dag_run.dag_id,
            task_id="emit",
            run_id=dag_run.run_id,
            mapped_length=5,
            session=session,
        )
        session.flush()

        with assert_queries_count(5, margin=1):
            new_tis, _ = dag_run._revise_map_indexes_if_mapped(
                mapped_tis[0],
                session=session,
            )
        # Only the two brand-new indexes (3, 4) are created, contiguous and usable.
        assert sorted(ti.map_index for ti in new_tis) == [3, 4]
        for ti in new_tis:
            assert ti.task is not None
            assert ti in session

        persisted = session.scalars(
            select(TI)
            .where(TI.task_id == "show", TI.dag_id == dag_run.dag_id, TI.run_id == dag_run.run_id)
            .order_by(TI.map_index)
        ).all()
        assert [ti.map_index for ti in persisted] == [0, 1, 2, 3, 4]

    def test_map_literal_cross_product(self, dag_maker, session):
        """Test a mapped task with literal cross product args expand properly."""
        outputs = []

        with dag_maker(dag_id="product_same_types", session=session, serialized=True) as dag:

            @dag.task
            def show(a, b):
                outputs.append((a, b))

            show.expand(a=[2, 4, 8], b=[5, 10])

        dag_run = dag_maker.create_dagrun()

        show_task = dag.get_task("show")
        assert show_task.get_parse_time_mapped_ti_count() == 6
        mapped_tis, max_map_index = expand_mapped_task_instances(show_task, dag_run.run_id, session=session)
        assert len(mapped_tis) == 0  # Expanded at parse!
        assert max_map_index == 5

        tis = session.scalars(
            select(TaskInstance)
            .where(
                TaskInstance.dag_id == dag.dag_id,
                TaskInstance.task_id == "show",
                TaskInstance.run_id == dag_run.run_id,
            )
            .order_by(TaskInstance.map_index)
        ).all()
        for ti in tis:
            ti.refresh_from_task(show_task)
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        assert outputs == [(2, 5), (2, 10), (4, 5), (4, 10), (8, 5), (8, 10)]

    def test_iterate_literal_cross_product(self, dag_maker, session):
        """Test an iterated task with literal cross product args properly."""
        outputs = []

        with dag_maker(dag_id="product_same_types", session=session, serialized=True) as dag:

            @dag.task
            def show(a, b):
                outputs.append((a, b))

            show.iterate(a=[2, 4, 8], b=[5, 10])

        dag_run = dag_maker.create_dagrun()

        show_task = dag.get_task("show")
        with pytest.raises(NotMapped):
            show_task.get_parse_time_mapped_ti_count()
        with pytest.raises(NotMapped):
            expand_mapped_task_instances(show_task, dag_run.run_id, session=session)

        tis = session.scalars(
            select(TaskInstance)
            .where(
                TaskInstance.dag_id == dag.dag_id,
                TaskInstance.task_id == "show",
                TaskInstance.run_id == dag_run.run_id,
            )
            .order_by(TaskInstance.map_index)
        ).all()
        for ti in tis:
            ti.refresh_from_task(show_task)
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        # The iterations run concurrently in worker threads, so the order they append in is not fixed.
        assert sorted(outputs) == [(2, 5), (2, 10), (4, 5), (4, 10), (8, 5), (8, 10)]

    @pytest.mark.parametrize(
        ("upstream_is_iterated", "trigger_rule", "expected_received", "expected_states"),
        [
            pytest.param(False, "all_success", [], {TaskInstanceState.SKIPPED}, id="expand-all_success"),
            pytest.param(
                False, "none_failed", [10, 30], {TaskInstanceState.SUCCESS}, id="expand-none_failed"
            ),
            pytest.param(
                True, "all_success", [10, 30], {TaskInstanceState.SUCCESS}, id="iterate-all_success"
            ),
            pytest.param(
                True, "none_failed", [10, 30], {TaskInstanceState.SUCCESS}, id="iterate-none_failed"
            ),
        ],
    )
    def test_skipped_item_downstream_expand_and_iterate(
        self, dag_maker, session, upstream_is_iterated, trigger_rule, expected_received, expected_states
    ):
        """
        One skipped item of a mapped upstream skips an ``all_success`` downstream task; one skipped
        iteration stays inside the iterated task, which succeeds, so the downstream task runs.

        Either way the downstream task runs over the items that produced a value, the skipped one
        left out.
        """
        received = []

        with dag_maker(dag_id=f"skipped_item_{trigger_rule}", session=session, serialized=True):

            @task
            def produce(x):
                if x == 2:
                    raise AirflowSkipException("nothing to do for this item")
                return x * 10

            @task(trigger_rule=trigger_rule)
            def consume(value):
                received.append(value)

            produced = produce.iterate(x=[1, 2, 3]) if upstream_is_iterated else produce.expand(x=[1, 2, 3])
            consume.expand(value=produced)

        dag_run = dag_maker.create_dagrun()
        _run_in_order(dag_maker, dag_run, session, ("produce", "consume"))
        dag_run.refresh_from_db(session=session)
        dag_run.task_instance_scheduling_decisions(session=session)
        session.flush()

        consume_states = {
            ti.state
            for ti in session.scalars(
                select(TaskInstance).where(
                    TaskInstance.run_id == dag_run.run_id, TaskInstance.task_id == "consume"
                )
            )
        }
        assert sorted(received) == expected_received
        assert consume_states == expected_states

    def test_partial_skip_leaves_a_join_with_a_failed_upstream_to_the_trigger_rule(self, dag_maker, session):
        """
        A join after an iterated task with a skipped iteration and a failed task is ``upstream_failed``.

        The skipped iteration decides nothing about the join: the scheduler does, from the states of
        both upstream tasks, so the failure of the other one makes the join ``upstream_failed``. Had
        the iterated task skipped the join itself, the join would be ``skipped`` and the Dag run
        could succeed despite the failure.
        """
        ran = []

        with dag_maker(dag_id="partial_skip_join", session=session, serialized=True):

            @task
            def produce(x):
                if x == 2:
                    raise AirflowSkipException("nothing to do for this item")
                return x * 10

            @task
            def fail():
                """Set to failed by the test, the way a run of it that raised would leave it."""

            @task
            def join(values, _):
                ran.append(list(values))

            join(produce.iterate(x=[1, 2, 3]), fail())

        dag_run = dag_maker.create_dagrun()
        _run_in_order(dag_maker, dag_run, session, ("produce",))
        dag_run.get_task_instance("fail", session=session).set_state(
            TaskInstanceState.FAILED, session=session
        )
        session.commit()
        _run_in_order(dag_maker, dag_run, session, ("join",))

        states = {
            ti.task_id: ti.state
            for ti in session.scalars(select(TaskInstance).where(TaskInstance.run_id == dag_run.run_id))
        }
        assert ran == []
        assert states == {
            "produce": TaskInstanceState.SUCCESS,
            "fail": TaskInstanceState.FAILED,
            "join": TaskInstanceState.UPSTREAM_FAILED,
        }

    @pytest.mark.parametrize("upstream_is_iterated", [False, True], ids=["expand", "iterate"])
    def test_empty_input_skips_like_expand(self, dag_maker, session, upstream_is_iterated):
        """Over an empty input the task is skipped and an ``all_success`` downstream task with it."""
        ran = []

        with dag_maker(dag_id="empty_input", session=session, serialized=True):

            @task
            def produce(x):
                ran.append(x)
                return x

            @task
            def consume(values):
                ran.append(values)

            produced = produce.iterate(x=[]) if upstream_is_iterated else produce.expand(x=[])
            consume(produced)

        dag_run = dag_maker.create_dagrun()
        _run_in_order(dag_maker, dag_run, session, ("produce", "consume"))
        dag_run.refresh_from_db(session=session)
        dag_run.task_instance_scheduling_decisions(session=session)
        session.flush()

        states = {
            ti.task_id: ti.state
            for ti in session.scalars(select(TaskInstance).where(TaskInstance.run_id == dag_run.run_id))
        }
        assert ran == []
        assert states == {"produce": TaskInstanceState.SKIPPED, "consume": TaskInstanceState.SKIPPED}

    def test_iterate_in_task_group_reaches_downstream(self, dag_maker, session):
        """An iterated task in a TaskGroup pushes its results for its own task id, where downstream reads them."""
        received = []

        with dag_maker(dag_id="iterate_in_task_group", session=session, serialized=True) as dag:
            with TaskGroup("group"):

                @task
                def produce(x):
                    return x * 10

                @task
                def consume(value):
                    received.append(value)

                consume.expand(value=produce.iterate(x=[1, 2, 3]))

        assert sorted(dag.task_dict) == ["group.consume", "group.produce"]
        dag_run = dag_maker.create_dagrun()
        _run_in_order(dag_maker, dag_run, session, ("group.produce", "group.consume"))

        assert sorted(received) == [10, 20, 30]

    def test_iterate_in_a_loop_is_read_from_outside_the_loop_and_by_the_next_pass(self, session):
        """
        An iterated task's result names the loop pass that pushed it: a task outside the loop reads the
        items of every pass, and the next pass reads the previous one's through ``loop.previous``.
        """
        seen: dict[str, list] = {}

        @task_group
        def body():
            @task
            def inputs(**context):
                return [context["loop"].index * 10 + 1, context["loop"].index * 10 + 2]

            @task
            def remember_previous(**context):
                previous = context["loop"].previous
                seen.setdefault("previous", []).append(None if previous is None else list(previous))

            @task
            def double(x):
                return x * 2

            remember_previous() >> double.iterate(x=inputs())

        @task
        def outside(results):
            seen["outside"] = [list(result) for result in results]

        with DAG("iterate_in_a_loop", schedule=None) as dag:
            loop = create_loop(body, max_iterations=2)
            outside(loop["double"].output)
        sync_dag_to_db(dag)

        assert dag.test().state == DagRunState.SUCCESS
        assert seen == {"previous": [None, [22, 24]], "outside": [[22, 24], [42, 44]]}

    @pytest.mark.parametrize("items", [[1, 2, 3], [1, 3, 2]], ids=["permission-first", "value-first"])
    @pytest.mark.parametrize(
        ("with_policy", "expected_state", "expected_exception"),
        [
            pytest.param(True, TaskInstanceState.FAILED, PermissionError, id="policy-fails-it"),
            pytest.param(False, TaskInstanceState.UP_FOR_RETRY, ExceptionGroup, id="no-policy-retries"),
        ],
    )
    def test_iterate_retry_policy_decides_on_the_indexed_tasks_exception(
        self, dag_maker, session, with_policy, expected_state, expected_exception, items
    ):
        """
        A retry policy rule on an indexed task's exception decides the iterated task's outcome, as for any
        task, whichever indexed task fails first: the outcome is decided once every indexed task has run.
        """
        policy = ExceptionRetryPolicy(rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL)])

        with dag_maker(dag_id=f"iterate_retry_policy_{with_policy}", session=session, serialized=True):
            # One indexed task at a time, so the items fail in the order given.
            @task(retries=2, retry_policy=policy if with_policy else None, iteration_concurrency=1)
            def produce(x):
                if x == 2:
                    raise PermissionError("not allowed")
                if x == 3:
                    raise ValueError("flaky")
                return x

            produce.iterate(x=items)

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        # run_ti re-raises the task's error once its outcome is recorded.
        with pytest.raises(expected_exception):
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert ti.state == expected_state

    @pytest.mark.parametrize("items", [[2], [2, 3]], ids=["one-failure", "two-failures"])
    def test_iterate_retry_policy_reschedules_whatever_the_number_of_failed_indexed_tasks(
        self, dag_maker, session, items
    ):
        """A RESCHEDULE rule every failed indexed task matches reschedules the task, without using a try."""
        policy = ExceptionRetryPolicy(
            rules=[RetryRule(exception=ValueError, action=RetryAction.RESCHEDULE, max_reschedules=5)]
        )

        with dag_maker(dag_id=f"iterate_reschedule_{len(items)}", session=session, serialized=True):

            @task(retries=2, retry_policy=policy, iteration_concurrency=1)
            def produce(x):
                raise ValueError(f"no capacity for {x}")

            produce.iterate(x=items)

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        # run_ti re-raises the task's error once its outcome is recorded.
        with pytest.raises(ValueError, match="no capacity for"):
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert ti.state == TaskInstanceState.UP_FOR_RESCHEDULE
        assert ti.try_number == 1

    def test_iterate_resumes_from_checkpoints_after_a_retry_policy_reschedule(self, dag_maker, session):
        """
        A rescheduled iterated task runs again under the same try number and resumes like a retry:
        the indexed task that succeeded does not run again.
        """
        runs = []
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ValueError,
                    action=RetryAction.RESCHEDULE,
                    retry_delay=datetime.timedelta(0),
                    max_reschedules=5,
                )
            ]
        )

        with dag_maker(dag_id="iterate_reschedule_resumes", session=session, serialized=True):

            @task(retries=2, retry_policy=policy, iteration_concurrency=1)
            def produce(x, ti=None):
                runs.append((x, ti.try_number))
                if runs.count((2, 1)) == 1:
                    raise ValueError("no capacity yet")
                return x

            produce.iterate(x=[1, 2])

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        # run_ti re-raises the task's error once its outcome is recorded.
        with pytest.raises(ValueError, match="no capacity yet"):
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)
        assert ti.state == TaskInstanceState.UP_FOR_RESCHEDULE

        dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert ti.state == TaskInstanceState.SUCCESS
        assert ti.try_number == 1
        assert runs == [(1, 1), (2, 1), (2, 1)]

    def test_iterate_resumes_from_the_checkpoints_of_two_retry_policy_reschedules_in_a_row(
        self, dag_maker, session
    ):
        """
        Rescheduled twice under the same try number, the iterated task resumes each time from the
        checkpoints of every attempt before it: an indexed task runs again only until it succeeds.
        """
        runs = []
        # The attempt (1, 2, 3) on which each item stops failing.
        succeeds_on = {1: 1, 2: 2, 3: 3}
        attempt = {"number": 0}
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ValueError,
                    action=RetryAction.RESCHEDULE,
                    retry_delay=datetime.timedelta(0),
                    max_reschedules=5,
                )
            ]
        )

        with dag_maker(dag_id="iterate_two_reschedules", session=session, serialized=True):
            # One indexed task at a time, so the runs are recorded in the order of the items.
            @task(retries=2, retry_policy=policy, iteration_concurrency=1)
            def produce(x, ti=None):
                runs.append((x, ti.try_number))
                if attempt["number"] < succeeds_on[x]:
                    raise ValueError("no capacity yet")
                return x

            produce.iterate(x=[1, 2, 3])

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        for number in (1, 2):
            attempt["number"] = number
            # run_ti re-raises the task's error once its outcome is recorded.
            with pytest.raises(ValueError, match="no capacity yet"):
                dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
            ti.refresh_from_db(session=session)
            assert ti.state == TaskInstanceState.UP_FOR_RESCHEDULE
            assert ti.try_number == 1

        attempt["number"] = 3
        dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert ti.state == TaskInstanceState.SUCCESS
        assert ti.try_number == 1
        assert runs == [(1, 1), (2, 1), (3, 1), (2, 1), (3, 1), (3, 1)]

    def test_iterate_sensor_timeout_fails_without_retry(self, dag_maker, session):
        """A poke-mode sensor timing out inside .iterate() fails the task, as it does outside."""
        with dag_maker(dag_id="iterate_sensor_timeout", session=session, serialized=True):

            @task(retries=2)
            def produce(x):
                if x == 2:
                    raise AirflowSensorTimeout("poked for too long")
                raise ValueError("flaky")

            produce.iterate(x=[1, 2])

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        # run_ti re-raises the task's error once its outcome is recorded.
        with pytest.raises(AirflowSensorTimeout):
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert ti.state == TaskInstanceState.FAILED

    def test_iterate_retry_keeps_the_extra_xcoms_of_indexed_tasks_that_already_succeeded(
        self, dag_maker, session
    ):
        """
        The runner deletes every XCom of the task before a retry. An indexed task skipped on the retry
        because it already succeeded is not run again and gets its other pushed keys back from its
        checkpoint, with their values.
        """
        runs = []

        with dag_maker(dag_id="iterate_extra_xcoms", session=session, serialized=True):
            # One indexed task at a time: several sync indexed tasks pushing concurrently under dag_maker's
            # in-process supervisor race on it, which is a separate problem.
            @task(retries=1, retry_delay=datetime.timedelta(0), iteration_concurrency=1)
            def produce(x, ti=None):
                runs.append((x, ti.try_number))
                ti.xcom_push(key="foo", value=f"foo-of-{x}")
                if x == 2 and ti.try_number == 1:
                    raise ValueError("flaky on the first attempt")
                return x

            produce.iterate(x=[1, 2])

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        # run_ti re-raises the task's error once its outcome is recorded.
        with pytest.raises(ValueError, match="flaky on the first attempt"):
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        session.flush()
        dag_run.refresh_from_db(session=session)
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        session.flush()

        ti = dag_run.get_task_instance("produce", session=session)
        assert ti.state == TaskInstanceState.SUCCESS
        assert ti.try_number == 2
        # The indexed task that succeeded on the first attempt is replayed from its checkpoint, not run.
        assert runs == [(1, 1), (2, 1), (2, 2)]
        values = {
            row.key: XComModel.deserialize_value(row)
            for row in session.execute(
                select(XComModel.key, XComModel.value).where(
                    XComModel.dag_id == "iterate_extra_xcoms",
                    XComModel.run_id == dag_run.run_id,
                    XComModel.task_id == "produce",
                )
            )
        }
        assert values["foo_0"] == "foo-of-1"
        assert values["foo_1"] == "foo-of-2"
        assert values["return_value_0"] == 1
        assert values["return_value_1"] == 2

    def _run_iterated_attempt(self, dag_maker, dag_run, session, *, fails: bool) -> TaskInstance:
        """Run the one schedulable task instance of ``dag_run``; ``fails`` when it raises."""
        dag_run.refresh_from_db(session=session)
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        if fails:
            # run_ti re-raises the task's error once its outcome is recorded.
            with pytest.raises(ValueError, match="flaky"):
                dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        else:
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        session.flush()
        return dag_run.get_task_instance("produce", session=session)

    def test_iterate_clear_keeping_the_task_state_resumes_a_failed_attempt_and_reruns_a_complete_one(
        self, dag_maker, session
    ):
        """
        A clear with ``keep_task_state`` after a failed attempt replays the checkpoints: only the indexed
        task that failed runs again. After an attempt whose indexed tasks all finished, the completion
        marker makes the next clear run every indexed task again, as their results were handed on.
        """
        runs = []
        failing = {2}

        with dag_maker(dag_id="iterate_clear_keep_task_state", session=session, serialized=True):
            # One indexed task at a time, so the runs are recorded in the order of the items.
            @task(retries=0, iteration_concurrency=1)
            def produce(x, ti=None):
                runs.append((x, ti.try_number))
                if x in failing:
                    raise ValueError("flaky")
                return x

            produce.iterate(x=[1, 2, 3])

        dag_run = dag_maker.create_dagrun()
        ti = self._run_iterated_attempt(dag_maker, dag_run, session, fails=True)
        assert ti.state == TaskInstanceState.FAILED

        failing.clear()
        clear_task_instances([ti], session, dag_run_state=False, keep_task_state=True)
        ti = self._run_iterated_attempt(dag_maker, dag_run, session, fails=False)
        assert ti.state == TaskInstanceState.SUCCESS
        # The indexed tasks that succeeded on the first attempt are replayed from their checkpoints.
        assert runs == [(1, 1), (2, 1), (3, 1), (2, 2)]

        runs.clear()
        clear_task_instances([ti], session, dag_run_state=False, keep_task_state=True)
        ti = self._run_iterated_attempt(dag_maker, dag_run, session, fails=False)
        assert ti.state == TaskInstanceState.SUCCESS
        assert runs == [(1, 3), (2, 3), (3, 3)]

    def test_iterate_clear_without_keeping_the_task_state_reruns_every_indexed_task(self, dag_maker, session):
        """A clear discards the checkpoints by default: after a failed attempt every indexed task runs again."""
        runs = []
        failing = {2}

        with dag_maker(dag_id="iterate_clear_discards_task_state", session=session, serialized=True):

            @task(retries=0, iteration_concurrency=1)
            def produce(x, ti=None):
                runs.append((x, ti.try_number))
                if x in failing:
                    raise ValueError("flaky")
                return x

            produce.iterate(x=[1, 2, 3])

        dag_run = dag_maker.create_dagrun()
        ti = self._run_iterated_attempt(dag_maker, dag_run, session, fails=True)
        assert ti.state == TaskInstanceState.FAILED

        failing.clear()
        clear_task_instances([ti], session, dag_run_state=False)
        ti = self._run_iterated_attempt(dag_maker, dag_run, session, fails=False)

        assert ti.state == TaskInstanceState.SUCCESS
        assert runs == [(1, 1), (2, 1), (3, 1), (1, 2), (2, 2), (3, 2)]

    def test_iterate_concurrent_sync_indexed_tasks_share_the_in_process_supervisor(self, dag_maker, session):
        """
        Under the in-process supervisor (dag.test(), dag_maker) sync indexed tasks make SDK calls from worker
        threads; they must not race on it: every indexed task's XCom push and read goes through.
        """
        with dag_maker(dag_id="iterate_in_process_comms", session=session, serialized=True):

            @task(iteration_concurrency=4)
            def produce(x, ti=None):
                for n in range(5):
                    ti.xcom_push(key=f"k{n}", value=x)
                    ti.xcom_pull(task_ids="produce", key=f"k{n}_0")
                return x

            produce.iterate(x=list(range(8)))

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert ti.state == TaskInstanceState.SUCCESS
        keys = set(
            session.scalars(
                select(XComModel.key).where(
                    XComModel.dag_id == "iterate_in_process_comms",
                    XComModel.run_id == dag_run.run_id,
                    XComModel.task_id == "produce",
                )
            )
        )
        assert {f"return_value_{i}" for i in range(8)} <= keys
        assert {f"k{n}_{i}" for n in range(5) for i in range(8)} <= keys

    def test_iterate_concurrent_sync_indexed_tasks_read_variables_while_a_sibling_is_served(
        self, dag_maker, session
    ):
        """
        Under the in-process supervisor, an indexed task's Variable lookup must not miss while a sibling's
        request is served: hiding the comms from the whole process sent it to the fallback secrets
        backends, which do not have a Variable stored in the metadata database.

        The supervisor holds indexed task 0's XCom push until indexed task 1 has read the Variable, so
        the lookup always happens while another request is being served.
        """
        Variable.set(key="iterate_db_variable", value="v", session=session)
        session.commit()
        serving = threading.Event()
        looked_up = threading.Event()
        handle_request = InProcessTestSupervisor._handle_request

        def hold_the_push_of_index_0(self, msg, log, req_id):
            if isinstance(msg, SetXCom) and msg.key == "hold_0":
                serving.set()
                looked_up.wait(timeout=30)
            return handle_request(self, msg, log, req_id)

        with dag_maker(dag_id="iterate_in_process_variables", session=session, serialized=True):

            @task(iteration_concurrency=2)
            def read(x, ti=None):
                if x == 0:
                    ti.xcom_push(key="hold", value=x)
                    return x
                assert serving.wait(timeout=30), "indexed task 0's request was never served"
                value = SdkVariable.get("iterate_db_variable")
                looked_up.set()
                assert value == "v"
                return x

            read.iterate(x=[0, 1])

        dag_run = dag_maker.create_dagrun()
        (ti,) = dag_run.task_instance_scheduling_decisions(session=session).schedulable_tis
        with mock.patch.object(InProcessTestSupervisor, "_handle_request", hold_the_push_of_index_0):
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)
        ti.refresh_from_db(session=session)

        assert looked_up.is_set()
        assert ti.state == TaskInstanceState.SUCCESS

    def test_map_in_group(self, tmp_path: pathlib.Path, dag_maker, session):
        out = tmp_path.joinpath("out")
        out.touch()

        with dag_maker(dag_id="in_group", session=session, serialized=True) as dag:

            @dag.task
            def envs():
                return [{"VAR1": "FOO"}, {"VAR1": "BAR"}]

            @dag.task
            def cmds():
                return [f'echo "hello $VAR1" >> {out}', f'echo "goodbye $VAR1" >> {out}']

            with TaskGroup(group_id="dynamic"):
                BashOperator.partial(task_id="bash", do_xcom_push=False).expand(
                    env=envs(),
                    bash_command=cmds(),
                )

        dag_run: DagRun = dag_maker.create_dagrun()
        original_tis = {ti.task_id: ti for ti in dag_run.get_task_instances(session=session)}

        for task_id in ["dynamic.envs", "dynamic.cmds"]:
            ti = original_tis[task_id]
            ti.refresh_from_task(dag.get_task(task_id))
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)

        bash_task = dag.get_task("dynamic.bash")
        mapped_bash_tis, max_map_index = expand_mapped_task_instances(
            bash_task, dag_run.run_id, session=session
        )
        assert max_map_index == 3  # 2 * 2 mapped tasks.
        for ti in sorted(mapped_bash_tis, key=operator.attrgetter("map_index")):
            ti.refresh_from_task(bash_task)
            dag_maker.run_ti(ti.task_id, map_index=ti.map_index, dag_run=dag_run, session=session)

        with out.open() as f:
            out_lines = [line.strip() for line in f]
        assert out_lines == ["hello FOO", "goodbye FOO", "hello BAR", "goodbye BAR"]

    def test_xcom_pull_unmapped_task(self, dag_maker, session):
        """
        Test that xcom_pull from unmapped task returns single deserialized value.

        For unmapped tasks with map_index < 0, xcom_pull should return the single value,
        not a LazyXComSelectSequence.
        """

        with dag_maker(dag_id="test_xcom_unmapped", session=session):
            upstream = PythonOperator(
                task_id="unmapped_task",
                python_callable=lambda: {"key": "value"},
            )
            downstream = PythonOperator(
                task_id="downstream",
                python_callable=lambda: None,
            )
            upstream >> downstream

        dag_run = dag_maker.create_dagrun(logical_date=timezone.utcnow())

        # Run upstream task to push xcom
        dag_maker.run_ti("unmapped_task", dag_run=dag_run, session=session)

        # Get downstream task instance
        ti_downstream = dag_run.get_task_instance("downstream", session=session)
        ti_downstream.task = dag_maker.dag.task_dict["downstream"]

        # Pull xcom - should return single dict value, not LazyXComSelectSequence
        result = ti_downstream.xcom_pull(task_ids="unmapped_task", session=session)
        assert isinstance(result, dict), f"Expected dict for unmapped task, got {type(result)}"
        assert result == {"key": "value"}

    def test_xcom_pull_single_value_query_is_bounded(self, dag_maker, session):
        """Pulling one value from one task must ask the database for one row."""
        with dag_maker(dag_id="test_xcom_pull_bounded", session=session):
            upstream = PythonOperator(task_id="unmapped_task", python_callable=lambda: {"key": "value"})
            downstream = PythonOperator(task_id="downstream", python_callable=lambda: None)
            upstream >> downstream

        dag_run = dag_maker.create_dagrun(logical_date=timezone.utcnow())
        dag_maker.run_ti("unmapped_task", dag_run=dag_run, session=session)

        ti_downstream = dag_run.get_task_instance("downstream", session=session)
        ti_downstream.task = dag_maker.dag.task_dict["downstream"]

        with capture_orm_selects("xcom_v2") as statements:
            result = ti_downstream.xcom_pull(task_ids="unmapped_task", session=session)

        assert result == {"key": "value"}
        assert statements, "expected xcom_pull to query the xcom table"
        for sql in statements:
            assert re.search(r"\bLIMIT 1\b", sql), f"xcom_pull is not bounded to one row: {sql}"

    def test_xcom_pull_returns_lazy_sequence_for_mapped_xcom(self, dag_maker, session):
        """
        Test that xcom_pull returns LazyXComSelectSequence when XComs are mapped (map_index >= 0)
        and map_indexes is not specified.
        """

        with dag_maker(dag_id="test_xcom_mapped_values", session=session):

            @task
            def push_values(val):
                return val

            upstream = push_values.expand(val=[2, 4])
            downstream = PythonOperator(
                task_id="downstream",
                python_callable=lambda: None,
            )
            upstream >> downstream

        dag_run = dag_maker.create_dagrun(logical_date=timezone.utcnow())
        dag_maker.run_ti(upstream.operator.task_id, map_index=0, dag_run=dag_run, session=session)
        dag_maker.run_ti(upstream.operator.task_id, map_index=1, dag_run=dag_run, session=session)

        ti_downstream = dag_run.get_task_instance("downstream", session=session)
        ti_downstream.task = dag_maker.dag.task_dict["downstream"]

        result = ti_downstream.xcom_pull(task_ids=upstream.operator.task_id, session=session)
        assert isinstance(result, LazyXComSelectSequence), (
            f"Expected LazyXComSelectSequence for mapped XComs, got {type(result)}"
        )


def test_expand_non_templated_field(dag_maker, session):
    """Test expand on non-templated fields sets upstream deps properly."""

    class SimpleBashOperator(BashOperator):
        template_fields = ()

    with dag_maker(dag_id="product_same_types", session=session) as dag:

        @dag.task
        def get_extra_env():
            return [{"foo": "bar"}, {"foo": "biz"}]

        SimpleBashOperator.partial(task_id="echo", bash_command="echo $FOO").expand(env=get_extra_env())

    dag_maker.create_dagrun()

    echo_task = dag.get_task("echo")
    assert "get_extra_env" in echo_task.upstream_task_ids


def test_taskinstance_with_note(create_task_instance, session):
    ti: TaskInstance = create_task_instance(session=session)
    ti.note = "ti with note"

    session.add(ti)
    session.commit()

    ti_note: TaskInstanceNote = session.scalar(
        select(TaskInstanceNote).where(TaskInstanceNote.ti_id == ti.id)
    )
    assert ti_note.content == "ti with note"

    session.delete(ti)
    session.commit()

    assert session.scalar(select(TaskInstance).where(TaskInstance.id == ti.id)) is None
    assert session.scalar(select(TaskInstanceNote).where(TaskInstanceNote.ti_id == ti.id)) is None


def test__refresh_from_db_should_not_increment_try_number(dag_maker, session):
    with dag_maker():
        BashOperator(task_id="hello", bash_command="hi")
    dag_maker.create_dagrun(state="success")
    ti = session.scalar(select(TaskInstance))
    session.get(TaskInstance, ti.id).try_number += 1
    session.commit()
    assert ti.task_id == "hello"  # just to confirm...
    assert ti.try_number == 1  # starts out as 1
    ti.refresh_from_db()
    assert ti.try_number == 1  # stays 1


@pytest.mark.parametrize("archived", [False, True], ids=["current", "historical"])
def test_delete_dagversion_restricted_when_taskinstance_exists(dag_maker, session, archived):
    """
    Ensure that deleting a DagVersion with existing TaskInstance references is restricted (ON DELETE RESTRICT).
    """

    with dag_maker(dag_id="test_dag_restrict", session=session) as dag:
        EmptyOperator(task_id="task1")
    dag_maker.create_dagrun(session=session)

    version = session.scalar(select(DagVersion).where(DagVersion.dag_id == dag.dag_id))
    assert version is not None

    ti = session.scalars(select(TaskInstance).where(TaskInstance.dag_version_id == version.id)).first()
    assert ti is not None
    if archived:
        ti.state = TaskInstanceState.SUCCESS
        ti.archive(reason="retry", session=session)
        assert ti.dag_version_id == version.id

    session.delete(version)
    with pytest.raises(IntegrityError):
        session.commit()


@pytest.mark.parametrize(
    ("normal_tasks", "mapped_tasks", "expected"),
    [
        # 4 is just a regular task so it depends on all its upstreams.
        pytest.param(["4"], [], {"1", "2", "3"}, id="nonmapped"),
        # 3 is a mapped; it depends on all tis of the mapped upstream 2.
        pytest.param(["3"], [], {"1", "2"}, id="mapped-whole"),
        # Every ti of a mapped task depends on all tis of the mapped upstream.
        pytest.param([], [("3", 1)], {"1", "2"}, id="mapped-one"),
        # Same as the (non-group) unmapped case, d depends on all upstreams.
        pytest.param(["d"], [], {"a", "b", "c"}, id="group-nonmapped"),
        # This specifies c tis in ALL mapped task groups, so all b tis are needed.
        pytest.param(["c"], [], {"a", "b"}, id="group-mapped-whole"),
        # This only specifies one c ti, so only one b ti from the same mapped instance is returned.
        pytest.param([], [("c", 1)], {"a", ("b", 1)}, id="group-mapped-one"),
    ],
)
def test_find_relevant_relatives(dag_maker, session, normal_tasks, mapped_tasks, expected):
    # 1 -> 2[] -> 3[] -> 4
    #
    # a -> " b --> c " -> d
    #      "== g[] =="
    with dag_maker(session=session) as dag:
        t1 = EmptyOperator(task_id="1")
        t2 = MockOperator.partial(task_id="2").expand(arg1=["x", "y"])
        t3 = MockOperator.partial(task_id="3").expand(arg1=["x", "y"])
        t4 = EmptyOperator(task_id="4")
        t1 >> t2 >> t3 >> t4

        ta = EmptyOperator(task_id="a")

        @task_group(prefix_group_id=False)
        def g(v):
            tb = MockOperator(task_id="b", arg1=v)
            tc = MockOperator(task_id="c", arg1=v)
            tb >> tc

        td = EmptyOperator(task_id="d")
        ta >> g.expand(v=["x", "y", "z"]) >> td

    dr = dag_maker.create_dagrun(state="success")

    result = find_relevant_relatives(
        normal_tasks=normal_tasks,
        mapped_tasks=mapped_tasks,
        direction="upstream",
        dag=dag,
        run_id=dr.run_id,
        session=session,
    )
    assert result == expected


def test_find_relevant_relatives_with_non_mapped_task_as_tuple(dag_maker, session):
    """Test that specifying a non-mapped task as a tuple doesn't raise NotMapped exception."""
    # t1 -> t2 (non-mapped) -> t3
    with dag_maker(session=session) as dag:
        t1 = EmptyOperator(task_id="t1")
        t2 = EmptyOperator(task_id="t2")
        t3 = EmptyOperator(task_id="t3")
        t1 >> t2 >> t3

    dr = dag_maker.create_dagrun(state="success")

    # Specifying t2 as a tuple (t2, 0) even though it's not mapped should not raise NotMapped
    # It should treat t2 as a normal task and return its upstream t1
    result = find_relevant_relatives(
        normal_tasks=[],
        mapped_tasks=[("t2", 0)],
        direction="upstream",
        dag=dag,
        run_id=dr.run_id,
        session=session,
    )
    # Should return t1 as the upstream of t2
    assert result == {"t1"}


def test_register_asset_changes_in_db_no_outlets_is_a_noop(dag_maker, session):
    """A task with no outlets and no outlet events must not issue any queries."""
    with dag_maker(dag_id="no_outlets", schedule=None, session=session):
        EmptyOperator(task_id="hi")
    dr = dag_maker.create_dagrun(session=session)
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    with assert_queries_count(0):
        TaskInstance.register_asset_changes_in_db(
            ti=ti,
            task_outlets=[],
            outlet_events=[],
            session=session,
        )


@pytest.mark.backend("postgres", "mysql")
def test_register_asset_changes_in_db_alias_asset_created_concurrently(dag_maker, session):
    """Another writer creates the alias-emitted asset after our lookup missed it."""
    alias = AssetAlias("race_alias")
    with dag_maker(dag_id="alias_race", schedule=None, session=session):
        EmptyOperator(task_id="hi", outlets=[alias])
    dr = dag_maker.create_dagrun(session=session)
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    real_register = asset_manager.register_asset_change
    calls = 0

    def _register_after_asset_appears(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            with create_session() as other:
                other.add(AssetModel(name="race_asset", uri="s3://bucket/race_asset", group="asset"))
            return None
        return real_register(**kwargs)

    with mock.patch.object(
        asset_manager, "register_asset_change", side_effect=_register_after_asset_appears, autospec=True
    ):
        TaskInstance.register_asset_changes_in_db(
            ti=ti,
            task_outlets=[AssetProfile(name="race_alias", type="AssetAlias")],
            outlet_events=[
                {
                    "source_alias_name": "race_alias",
                    "dest_asset_key": {"name": "race_asset", "uri": "s3://bucket/race_asset"},
                    "dest_asset_extra": {},
                    "extra": {},
                }
            ],
            session=session,
        )
    session.commit()

    assert session.scalar(select(func.count()).select_from(AssetModel)) == 1
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == "alias_race"))
    assert event is not None
    assert [a.name for a in event.source_aliases] == ["race_alias"]


def _emit_assets_through_alias(ti, alias_name: str, assets: Iterable[tuple[str, str]], *, session) -> None:
    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[AssetProfile(name=alias_name, type="AssetAlias")],
        outlet_events=[
            {
                "source_alias_name": alias_name,
                "dest_asset_key": {"name": name, "uri": uri},
                "dest_asset_extra": {},
                "extra": {"index": index},
            }
            for index, (name, uri) in enumerate(assets)
        ],
        session=session,
    )
    session.commit()


def _get_emitted_assets(session, **filters) -> list[tuple[str, str]]:
    return [
        (name, uri)
        for name, uri in session.execute(
            select(AssetModel.name, AssetModel.uri)
            .join(AssetEvent, AssetEvent.asset_id == AssetModel.id)
            .filter_by(**filters)
            .order_by(AssetEvent.id)
        )
    ]


@pytest.mark.parametrize("reference", ["schedule", "inlets", "outlets"])
@pytest.mark.parametrize(
    ("dag_state", "is_skipped"),
    [
        pytest.param({"is_stale": False}, True, id="active"),
        pytest.param({"is_paused": True}, True, id="paused"),
        pytest.param({"is_stale": True}, False, id="stale"),
        # Import errors are no exception: they stay set on a Dag that is removed while broken.
        pytest.param({"is_stale": True, "has_import_errors": True}, False, id="stale-with-import-error"),
    ],
)
def test_register_asset_changes_in_db_alias_skips_asset_conflicting_with_referenced_asset(
    dag_maker, session, caplog, reference, dag_state, is_skipped
):
    """An alias-emitted asset is skipped only if a non-stale Dag references the active asset holding its name."""
    referenced = ("taken_name", "s3://bucket/taken_uri")
    with dag_maker(dag_id="alias_conflict", schedule=None, session=session):
        EmptyOperator(task_id="hi", outlets=[AssetAlias("conflict_alias")])
    [ti] = dag_maker.create_dagrun(session=session).get_task_instances(session=session)
    assets = {reference: [Asset(*referenced)]}
    with dag_maker(dag_id="references_asset", schedule=assets.get("schedule"), session=session):
        EmptyOperator(task_id="hi", inlets=assets.get("inlets", []), outlets=assets.get("outlets", []))
    session.execute(update(DagModel).where(DagModel.dag_id == "references_asset").values(**dag_state))
    session.commit()

    skipped = ("taken_name", "s3://bucket/other_uri")
    _emit_assets_through_alias(ti, "conflict_alias", [skipped, skipped, referenced], session=session)

    if not is_skipped:
        assert _get_emitted_assets(session) == [skipped, skipped, referenced]
        assert [e["event"] for e in caplog if e["log_level"] == "error"] == []
        assert session.scalars(select(Log).where(Log.event == "alias asset event skipped")).all() == []
        return
    assert _get_emitted_assets(session) == [referenced]
    message = (
        'Skipping event for asset "Asset(name=taken_name, uri=s3://bucket/other_uri)" '
        "from asset aliases conflict_alias: "
        'name is used by active asset "Asset(name=taken_name, uri=s3://bucket/taken_uri)"'
    )
    assert [e["event"] for e in caplog if e["log_level"] == "error"] == [message]
    [audit_log] = session.scalars(select(Log).where(Log.event == "alias asset event skipped"))
    assert audit_log.extra == message
    assert audit_log.task_instance_id == ti.id
    assert (
        audit_log.dag_id,
        audit_log.task_id,
        audit_log.run_id,
        audit_log.map_index,
        audit_log.try_number,
    ) == ("alias_conflict", "hi", ti.run_id, ti.map_index, ti.try_number)


@pytest.mark.parametrize(
    ("candidate", "candidate_exists", "expected_reason"),
    [
        pytest.param(
            ("a_name", "s3://bucket/new_uri"),
            False,
            'name is used by active asset "Asset(name=a_name, uri=s3://bucket/a_uri)"',
            id="name-taken",
        ),
        pytest.param(
            ("new_name", "s3://bucket/a_uri"),
            False,
            'URI is used by active asset "Asset(name=a_name, uri=s3://bucket/a_uri)"',
            id="uri-taken",
        ),
        pytest.param(
            ("a_name", "s3://bucket/b_uri"),
            False,
            'name is used by active asset "Asset(name=a_name, uri=s3://bucket/a_uri)"; '
            'URI is used by active asset "Asset(name=b_name, uri=s3://bucket/b_uri)"',
            id="name-and-uri-taken",
        ),
        pytest.param(
            ("a_name", "s3://bucket/new_uri"),
            True,
            'name is used by active asset "Asset(name=a_name, uri=s3://bucket/a_uri)"',
            id="existing-conflicting-row",
        ),
    ],
)
def test_register_asset_changes_in_db_alias_skips_conflicting_name_or_uri(
    dag_maker, session, candidate, candidate_exists, expected_reason
):
    referenced = {("a_name", "s3://bucket/a_uri"), ("b_name", "s3://bucket/b_uri")}
    with dag_maker(dag_id="alias_conflict", schedule=None, session=session):
        EmptyOperator(task_id="hi", outlets=[AssetAlias("conflict_alias")])
    [ti] = dag_maker.create_dagrun(session=session).get_task_instances(session=session)
    with dag_maker(
        dag_id="references_assets", schedule=[Asset(name, uri) for name, uri in referenced], session=session
    ):
        EmptyOperator(task_id="hi")
    if candidate_exists:
        session.add(AssetModel(name=candidate[0], uri=candidate[1], group="asset"))
    session.commit()

    _emit_assets_through_alias(ti, "conflict_alias", [candidate], session=session)

    assert _get_emitted_assets(session) == []
    assets = {(asset.name, asset.uri): asset for asset in session.scalars(select(AssetModel))}
    assert assets.keys() == (referenced | {candidate} if candidate_exists else referenced)
    assert not any(asset.aliases for asset in assets.values())
    audit_message = session.scalar(select(Log.extra).where(Log.event == "alias asset event skipped"))
    assert audit_message.endswith(f"from asset aliases conflict_alias: {expected_reason}")


def test_register_asset_changes_in_db_alias_ignores_referenced_inactive_asset(dag_maker, session):
    """A referenced asset that is not active does not hold its name, even if an alias-only asset does."""
    alias_only = ("taken_name", "s3://bucket/alias_only_uri")
    with dag_maker(dag_id="alias_producer", schedule=None, session=session):
        EmptyOperator(task_id="hi", outlets=[AssetAlias("conflict_alias")])
    [ti] = dag_maker.create_dagrun(session=session).get_task_instances(session=session)
    session.commit()
    _emit_assets_through_alias(ti, "conflict_alias", [alias_only], session=session)
    SchedulerJobRunner(job=Job())._update_asset_orphanage(session=session)
    session.commit()

    # ``activate_assets`` in ``dag_maker`` would try to activate a second asset with this name and hit the
    # unique index.
    with dag_maker(
        dag_id="references_asset",
        schedule=[Asset("taken_name", "s3://bucket/inactive_uri")],
        activate_assets=False,
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()
    active_uris = session.scalars(select(AssetActive.uri).where(AssetActive.name == "taken_name")).all()
    assert active_uris == ["s3://bucket/alias_only_uri"]
    referenced_uris = session.scalars(
        select(AssetModel.uri)
        .join(DagScheduleAssetReference, DagScheduleAssetReference.asset_id == AssetModel.id)
        .where(DagScheduleAssetReference.dag_id == "references_asset")
    ).all()
    assert referenced_uris == ["s3://bucket/inactive_uri"]

    emitted = ("taken_name", "s3://bucket/new_uri")
    _emit_assets_through_alias(ti, "conflict_alias", [emitted], session=session)

    assert _get_emitted_assets(session) == [alias_only, emitted]
    assert session.scalars(select(Log).where(Log.event == "alias asset event skipped")).all() == []


@pytest.mark.parametrize(
    "assets_per_run",
    [
        pytest.param(
            [[("daily_report", f"s3://bucket/{day}.csv")] for day in range(3)],
            id="same-name-new-uri",
        ),
        pytest.param(
            [[(f"daily_report_{day}", "s3://bucket/report.csv")] for day in range(3)],
            id="same-uri-new-name",
        ),
        pytest.param(
            [[("daily_report", f"s3://bucket/{day}-{part}.csv") for part in ("a", "b")] for day in range(3)],
            id="conflict-within-one-run",
        ),
    ],
)
@pytest.mark.parametrize(
    "asset_ref",
    [
        pytest.param(None, id="no-ref"),
        pytest.param(Asset.ref(name="daily_report"), id="name-ref"),
        pytest.param(Asset.ref(uri="s3://bucket/report.csv"), id="uri-ref"),
    ],
)
def test_register_asset_changes_in_db_alias_only_assets_do_not_conflict(
    dag_maker, session, asset_ref, assets_per_run
):
    """Assets known only through an alias or a ref keep emitting events and triggering Dags on the alias."""
    with dag_maker(dag_id="alias_producer", schedule=None, session=session):
        EmptyOperator(task_id="hi", outlets=[AssetAlias("daily_alias")])
    tis = [
        dag_maker.create_dagrun(run_id=f"run_{i}", logical_date=None, session=session).get_task_instances(
            session=session
        )[0]
        for i in range(len(assets_per_run))
    ]
    with dag_maker(dag_id="alias_consumer", schedule=AssetAlias("daily_alias"), session=session):
        EmptyOperator(task_id="hi")
    if asset_ref is not None:
        with dag_maker(dag_id="ref_consumer", schedule=asset_ref, session=session):
            EmptyOperator(task_id="hi")
    session.commit()
    scheduler = SchedulerJobRunner(job=Job())

    for ti, assets in zip(tis, assets_per_run):
        _emit_assets_through_alias(ti, "daily_alias", assets, session=session)

        assert _get_emitted_assets(session, source_run_id=ti.run_id) == assets
        ready_dags, _ = DagModel.dags_needing_dagruns(session)
        assert "alias_consumer" in {dag.dag_id for dag in ready_dags}

        session.execute(delete(AssetDagRunQueue))
        # The scheduler activates the assets linked to the alias, which makes them hold their name and URI.
        scheduler._update_asset_orphanage(session=session)
        session.commit()
        assert session.scalar(select(func.count()).select_from(AssetActive)) == 1

    assert session.scalars(select(Log).where(Log.event == "alias asset event skipped")).all() == []


def test_register_asset_changes_in_db_alias_replaces_outlet_asset(dag_maker, session):
    """A task that switches its outlet from an asset to an alias can keep using the name of that asset."""
    with DAG(dag_id="alias_producer", schedule=None) as dag:
        EmptyOperator(task_id="hi", outlets=[Asset("daily_report", "s3://bucket/0.csv")])
    sync_dag_to_db(dag, session=session)
    SchedulerJobRunner(job=Job())._update_asset_orphanage(session=session)
    session.commit()
    assert session.execute(select(AssetActive.name, AssetActive.uri)).all() == [
        ("daily_report", "s3://bucket/0.csv")
    ]

    with dag_maker(dag_id="alias_producer", schedule=None, session=session):
        EmptyOperator(task_id="hi", outlets=[AssetAlias("daily_alias")])
    [ti] = dag_maker.create_dagrun(session=session).get_task_instances(session=session)
    emitted = ("daily_report", "s3://bucket/1.csv")
    _emit_assets_through_alias(ti, "daily_alias", [emitted], session=session)

    assert _get_emitted_assets(session) == [emitted]


def test_when_dag_run_has_partition_then_asset_does(dag_maker, session):
    asset = Asset(name="hello")
    with dag_maker(dag_id="asset_event_tester", schedule=PartitionedAtRuntime()) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(partition_key="abc123", session=session)
    assert dr.partition_key == "abc123"
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[],
        session=session,
    )
    actual_event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert actual_event.partition_key == "abc123"
    assert not session.scalar(select(PartitionedAssetKeyLog))
    assert not session.scalar(select(AssetPartitionDagRun))


def test_when_dag_run_has_partition_and_downstreams_listening_then_tables_populated(
    dag_maker,
    session,
):
    asset = Asset(name="hello")
    with dag_maker(dag_id="asset_event_tester", schedule=PartitionedAtRuntime(), session=session) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dag1_id = dag.dag_id
    dr = dag_maker.create_dagrun(partition_key="abc123", session=session)
    assert dr.partition_key == "abc123"
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    with dag_maker(
        dag_id="asset_event_listener",
        schedule=PartitionedAssetTimetable(
            assets=Asset(name="hello"), default_partition_mapper=IdentityMapper()
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[],
        session=session,
    )
    session.commit()
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag1_id))
    assert event.partition_key == "abc123"
    pakl = session.scalar(select(PartitionedAssetKeyLog))
    apdr = session.scalar(select(AssetPartitionDagRun))
    assert pakl.asset_event_id == event.id
    assert pakl.asset_partition_dag_run_id == apdr.id
    assert pakl.source_partition_key == "abc123"
    assert pakl.target_dag_id == "asset_event_listener"


def test_runtime_partition_key_does_not_backfill_dag_run_when_none(dag_maker, session):
    """Task-emitted partition_key lands on the AssetEvent but does NOT back-fill DagRun.partition_key.

    DagRun.partition_key (provenance) is set by the scheduler / trigger side, not by task
    runtime emission. A run that started with partition_key=None should remain None even when
    a task emits an outlet event carrying its own key.
    """
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_backfill", schedule=None) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(session=session)
    assert dr.partition_key is None
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "us"},
        ],
        session=session,
    )
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert event.partition_key == "us"
    session.refresh(dr)
    assert dr.partition_key is None


@pytest.mark.backend("sqlite")
def test_runtime_partition_key_backfill_does_not_deadlock_on_sqlite(dag_maker, session):
    """Regression test for the SQLite ``database is locked`` deadlock.

    This happens when a second connection is used to trigger while
    ``register_asset_changes_in_db`` was writing.

    The asset event is now created inline on the caller's session (see
    ``AssetManager.register_asset_change``) instead of opening a side session, so
    on file-based SQLite (the default ``-b sqlite`` test backend) there is no
    longer a second connection competing for the same RESERVED lock.
    """
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_backfill_sqlite", schedule=PartitionedAtRuntime()) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(session=session)
    assert dr.partition_key is None
    [ti] = dr.get_task_instances(session=session)

    # Must not raise "sqlite3.OperationalError: database is locked."
    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "us"},
        ],
        session=session,
    )
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert event.partition_key == "us"
    session.refresh(dr)
    assert dr.partition_key is None


def test_runtime_partition_key_does_not_overwrite_scheduler_partition(dag_maker, session):
    """Task-emitted key lands on the AssetEvent but does NOT overwrite a scheduler-set DagRun.partition_key."""
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_no_overwrite", schedule=PartitionedAtRuntime()) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(partition_key="scheduler-key", session=session)
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "task-key"},
        ],
        session=session,
    )
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert event.partition_key == "task-key"
    session.refresh(dr)
    assert dr.partition_key == "scheduler-key"


def test_runtime_partition_keys_fan_out_to_one_event_per_key(dag_maker, session):
    """Multiple distinct runtime keys produce one AssetEvent each; DagRun.partition_key stays None."""
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_fan_out", schedule=None) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(session=session)
    assert dr.partition_key is None
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "us"},
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "eu"},
        ],
        session=session,
    )
    events = session.scalars(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id)).all()
    assert {e.partition_key for e in events} == {"us", "eu"}
    session.refresh(dr)
    assert dr.partition_key is None


def test_runtime_partition_key_inherits_dag_run_key_when_event_has_no_key(dag_maker, session):
    """An outlet event without partition_key inherits DagRun.partition_key as the routing pointer.

    When a task emits an outlet event that carries no explicit partition_key, the resulting
    AssetEvent should inherit the DagRun's partition_key so that downstream partitioned consumers
    can still be routed correctly.
    """
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_none", schedule=PartitionedAtRuntime()) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(partition_key="from-run", session=session)
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {"x": 1}},
        ],
        session=session,
    )
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert event.partition_key == "from-run"


def test_runtime_partition_key_mixed_events_for_same_asset(dag_maker, session):
    """One event with an explicit key + one without produce two AssetEvents (explicit key + inherited run key)."""
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_mixed", schedule=PartitionedAtRuntime()) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(partition_key="from-run", session=session)
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "us"},
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}},
        ],
        session=session,
    )
    events = session.scalars(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id)).all()
    assert {e.partition_key for e in events} == {"us", "from-run"}
    session.refresh(dr)
    assert dr.partition_key == "from-run"


def test_runtime_partition_key_event_stays_none_when_no_key_and_no_run_key(dag_maker, session):
    """Task has no partition_key and run has no partition_key -> event.partition_key is None.

    Pins the `is not None` guard: both sides are None so effective_pk stays None and no
    routing pointer is written to the AssetEvent.
    """
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_both_none", schedule=None) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(session=session)
    assert dr.partition_key is None
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}},
        ],
        session=session,
    )
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert event.partition_key is None


def test_runtime_partition_key_does_not_backfill_partitioned_at_runtime_run(dag_maker, session):
    """Task-emitted key lands on AssetEvent but does NOT back-fill DagRun.partition_key on a PartitionedAtRuntime run.

    Provenance contract: DagRun.partition_key is set only at run-creation/trigger time.
    A PartitionedAtRuntime Dag triggered via REST without a partition_key starts with
    partition_key=None. Even when a task discovers a partition at runtime and emits an
    outlet event carrying an explicit key, DagRun.partition_key must remain None — the
    key belongs to the AssetEvent, not to the run's provenance.
    """
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_pk_par_backfill", schedule=PartitionedAtRuntime()) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    dr = dag_maker.create_dagrun(session=session)
    assert dr.partition_key is None
    [ti] = dr.get_task_instances(session=session)

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "2025-01-01"},
        ],
        session=session,
    )
    event = session.scalar(select(AssetEvent).where(AssetEvent.source_dag_id == dag.dag_id))
    assert event.partition_key == "2025-01-01"
    session.refresh(dr)
    assert dr.partition_key is None


def test_when_runtime_partition_keys_and_downstreams_listening_then_tables_populated(
    dag_maker,
    session,
):
    """Runtime-emitted fan-out populates PartitionedAssetKeyLog + AssetPartitionDagRun per key."""
    asset = Asset(name="hello")
    with dag_maker(dag_id="rt_producer", schedule=None, session=session) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])
    producer_dag_id = dag.dag_id
    dr = dag_maker.create_dagrun(session=session)
    assert dr.partition_key is None
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    with dag_maker(
        dag_id="rt_consumer",
        schedule=PartitionedAssetTimetable(
            assets=Asset(name="hello"), default_partition_mapper=IdentityMapper()
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[ensure_serialized_asset(asset).asprofile()],
        outlet_events=[
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "us"},
            {"dest_asset_key": {"name": "hello", "uri": "hello"}, "extra": {}, "partition_key": "eu"},
        ],
        session=session,
    )
    session.commit()
    events = session.scalars(select(AssetEvent).where(AssetEvent.source_dag_id == producer_dag_id)).all()
    assert {e.partition_key for e in events} == {"us", "eu"}
    pakls = session.scalars(select(PartitionedAssetKeyLog)).all()
    apdrs = session.scalars(select(AssetPartitionDagRun)).all()
    assert {p.source_partition_key for p in pakls} == {"us", "eu"}
    assert {p.target_partition_key for p in pakls} == {"us", "eu"}
    assert {p.target_dag_id for p in pakls} == {"rt_consumer"}
    assert {a.partition_key for a in apdrs} == {"us", "eu"}
    assert {a.target_dag_id for a in apdrs} == {"rt_consumer"}


async def empty_callback_for_deadline():
    """Used in deadline tests to confirm that Deadlines and DeadlineAlerts function correctly."""
    pass


@pytest.mark.parametrize(
    "use_variable_interval",
    [
        pytest.param(False, id="fixed_timedelta_interval"),
        pytest.param(True, id="variable_interval"),
    ],
)
def test_clear_task_instances_recalculates_dagrun_queued_deadlines(dag_maker, session, use_variable_interval):
    """Test that clearing tasks recalculates all (and only) DAGRUN_QUEUED_AT deadlines.

    Since Airflow 3.3 the ``deadline_alert.interval`` column is JSON (a serialized ``timedelta``
    or ``VariableInterval``), so the recalculation must decode it instead of passing the raw value
    to ``timedelta()``. Storing the interval via ``serialize`` here mirrors production and covers
    both interval kinds.
    """
    variable_key = "deadline_interval_key"
    variable_seconds = 3600

    with dag_maker(
        dag_id="test_recalculate_deadlines",
        schedule=datetime.timedelta(days=1),
    ) as dag:
        EmptyOperator(task_id="task_1")

    dag_run = dag_maker.create_dagrun()
    # Set the task to SUCCESS state
    ti = dag_run.get_task_instance("task_1", session=session)
    ti.set_state(TaskInstanceState.SUCCESS, session=session)

    original_queued_at = timezone.utcnow() - datetime.timedelta(hours=2)
    dag_run.queued_at = original_queued_at
    session.flush()

    serialized_dag_id = session.scalar(
        select(SerializedDagModel.id).where(SerializedDagModel.dag_id == dag.dag_id)
    )

    if use_variable_interval:
        queued_interval = VariableInterval(variable_key)
        queued_resolved = datetime.timedelta(seconds=variable_seconds)
        # Both DAGRUN_QUEUED_AT deadlines resolve to the same interval from the Variable.
        queued_configs = [
            (DeadlineReference.DAGRUN_QUEUED_AT, queued_interval, queued_resolved),
            (DeadlineReference.DAGRUN_QUEUED_AT, queued_interval, queued_resolved),
        ]
    else:
        queued_configs = [
            (
                DeadlineReference.DAGRUN_QUEUED_AT,
                datetime.timedelta(hours=1),
                datetime.timedelta(hours=1),
            ),
            (
                DeadlineReference.DAGRUN_QUEUED_AT,
                datetime.timedelta(hours=2),
                datetime.timedelta(hours=2),
            ),
        ]

    # (reference type, interval stored on the alert, timedelta it resolves to)
    deadline_configs = queued_configs + [
        (DeadlineReference.FIXED_DATETIME, datetime.timedelta(hours=1), datetime.timedelta(hours=1)),
    ]

    expected_resolved_by_alert = {}
    for deadline_type, stored_interval, resolved_interval in deadline_configs:
        if deadline_type == DeadlineReference.DAGRUN_QUEUED_AT:
            reference = DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference()
            deadline_time = dag_run.queued_at + resolved_interval
        else:  # FIXED_DATETIME
            future_date = timezone.utcnow() + datetime.timedelta(days=7)
            reference = DeadlineReference.FIXED_DATETIME(future_date).serialize_reference()
            deadline_time = future_date + resolved_interval

        deadline_alert = DeadlineAlertModel(
            serialized_dag_id=serialized_dag_id,
            reference=reference,
            interval=serialize(stored_interval),
            callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
        )
        session.add(deadline_alert)
        session.flush()
        expected_resolved_by_alert[deadline_alert.id] = resolved_interval

        deadline = Deadline(
            dagrun_id=dag_run.id,
            deadline_alert_id=deadline_alert.id,
            deadline_time=deadline_time,
            callback=AsyncCallback(empty_callback_for_deadline),
            dag_id=dag_run.dag_id,
        )
        session.add(deadline)

    session.flush()

    deadlines_before = session.scalars(select(Deadline).where(Deadline.dagrun_id == dag_run.id)).all()
    deadline_times_by_alert = {
        deadline.deadline_alert_id: deadline.deadline_time for deadline in deadlines_before
    }

    tis = session.scalars(select(TI).where(TI.dag_id == dag.dag_id, TI.run_id == dag_run.run_id)).all()

    # VariableInterval.resolve() reads the Airflow Variable during recalculation.
    with (
        mock.patch.object(Variable, "get", return_value=str(variable_seconds))
        if use_variable_interval
        else contextlib.nullcontext()
    ) as mock_variable_get:
        clear_task_instances(tis, session)

    if use_variable_interval:
        # See resolve_deadline_alert_interval() for why the caller's session has to be forwarded.
        assert mock_variable_get.call_args_list == [
            mock.call(variable_key, session=session),
            mock.call(variable_key, session=session),
        ]

    dag_run = session.scalar(select(DagRun).where(DagRun.id == dag_run.id))
    assert dag_run.queued_at > original_queued_at

    deadlines_after = session.scalars(select(Deadline).where(Deadline.dagrun_id == dag_run.id)).all()
    assert len(deadlines_after) == 3

    # Verify exactly 2 DAGRUN_QUEUED_AT deadlines were recalculated, FIXED_DATETIME was not
    recalculated_count = 0
    for deadline in deadlines_after:
        if deadline.deadline_time != deadline_times_by_alert[deadline.deadline_alert_id]:
            recalculated_count += 1
            expected_time = dag_run.queued_at + expected_resolved_by_alert[deadline.deadline_alert_id]
            assert deadline.deadline_time == expected_time

    assert recalculated_count == 2


@pytest.mark.parametrize(
    ("reference_kind", "is_execution_started"),
    [
        pytest.param("builtin", True, id="builtin"),
        pytest.param("custom_execution_started", True, id="custom-execution-started"),
        pytest.param("custom_same_name", False, id="custom-same-name"),
    ],
)
@pytest.mark.parametrize(
    ("run_state", "missed", "should_remove"),
    [
        pytest.param(DagRunState.FAILED, False, True, id="failed-unmissed"),
        pytest.param(DagRunState.SUCCESS, False, True, id="successful-unmissed"),
        pytest.param(DagRunState.RUNNING, False, False, id="running-unmissed"),
        pytest.param(DagRunState.FAILED, True, False, id="failed-missed"),
    ],
)
def test_clear_task_instances_removes_stale_execution_start_deadlines(
    dag_maker,
    session,
    run_state,
    missed,
    should_remove,
    reference_kind,
    is_execution_started,
):
    with dag_maker(
        dag_id="test_clear_start_date_deadlines",
        session=session,
    ):
        EmptyOperator(task_id="task_1")

    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("task_1", session=session)
    ti.set_state(TaskInstanceState.FAILED, session=session)

    original_start_date = timezone.utcnow() - datetime.timedelta(minutes=10)
    dag_run.start_date = original_start_date
    dag_run.state = run_state

    serialized_dag_id = session.scalar(
        select(SerializedDagModel.id).where(
            SerializedDagModel.dag_version_id == dag_run.created_dag_version_id
        )
    )
    assert serialized_dag_id is not None

    reference = encode_deadline_reference(DeadlineReference.DAGRUN_EXECUTION_STARTED)
    if reference_kind == "custom_execution_started":
        reference = {
            "reference_type": "CustomExecutionStartedDeadline",
            "evaluation_timing": "DAGRUN_EXECUTION_STARTED",
            "__class_path": "custom.references.CustomExecutionStartedDeadline",
        }
    elif reference_kind == "custom_same_name":
        reference = {
            "reference_type": "DagRunExecutionStartedDeadline",
            "evaluation_timing": "DAGRUN_CREATED",
            "__class_path": "custom.references.DagRunExecutionStartedDeadline",
        }

    interval = datetime.timedelta(minutes=30)
    deadline_alert = DeadlineAlertModel(
        serialized_dag_id=serialized_dag_id,
        reference=reference,
        interval=serialize(interval),
        callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
    )
    session.add(deadline_alert)
    session.flush()

    original_deadline_time = original_start_date + interval
    deadline = Deadline(
        dagrun_id=dag_run.id,
        deadline_alert_id=deadline_alert.id,
        deadline_time=original_deadline_time,
        callback=AsyncCallback(empty_callback_for_deadline),
        dag_id=dag_run.dag_id,
    )
    deadline.missed = missed
    session.add(deadline)
    session.flush()

    deadline_id = deadline.id
    callback_id = deadline.callback_id

    clear_task_instances([ti], session)
    session.flush()
    session.refresh(dag_run)

    deadlines = session.scalars(select(Deadline).where(Deadline.dagrun_id == dag_run.id)).all()
    callback_ids = session.scalars(select(Callback.id).where(Callback.id == callback_id)).all()

    if should_remove and is_execution_started:
        assert dag_run.state == DagRunState.QUEUED
        assert dag_run.start_date is None
        assert deadlines == []
        assert callback_ids == []
    else:
        assert [record.id for record in deadlines] == [deadline_id]
        assert deadlines[0].deadline_time == original_deadline_time
        assert deadlines[0].missed == missed
        assert callback_ids == [callback_id]


@pytest.mark.parametrize(
    "run_state",
    [DagRunState.FAILED, DagRunState.SUCCESS],
)
def test_clear_task_instances_replaces_execution_started_deadline_when_cleared_to_running(
    dag_maker, session, run_state
):
    with dag_maker(
        dag_id="test_clear_execution_started_deadline_to_running",
        session=session,
    ):
        EmptyOperator(task_id="task_1")

    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("task_1", session=session)
    ti.set_state(TaskInstanceState.FAILED, session=session)

    restarted_at = timezone.utcnow()
    original_start_date = restarted_at - datetime.timedelta(minutes=10)
    interval = datetime.timedelta(minutes=30)

    dag_run.start_date = original_start_date
    dag_run.state = run_state

    serialized_dag_id = session.scalar(
        select(SerializedDagModel.id).where(
            SerializedDagModel.dag_version_id == dag_run.created_dag_version_id
        )
    )
    assert serialized_dag_id is not None

    deadline_alert = DeadlineAlertModel(
        serialized_dag_id=serialized_dag_id,
        reference=encode_deadline_reference(DeadlineReference.DAGRUN_EXECUTION_STARTED),
        interval=serialize(interval),
        callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
    )
    session.add(deadline_alert)
    session.flush()

    original_deadline = Deadline(
        dagrun_id=dag_run.id,
        deadline_alert_id=deadline_alert.id,
        deadline_time=original_start_date + interval,
        callback=AsyncCallback(empty_callback_for_deadline),
        dag_id=dag_run.dag_id,
    )
    original_deadline.missed = False
    session.add(original_deadline)
    session.flush()

    original_deadline_id = original_deadline.id
    original_callback_id = original_deadline.callback_id
    alert_id = deadline_alert.id

    with time_machine.travel(restarted_at, tick=False):
        clear_task_instances(
            [ti],
            session,
            dag_run_state=DagRunState.RUNNING,
        )
        session.flush()

    session.refresh(dag_run)

    assert dag_run.state == DagRunState.RUNNING
    assert dag_run.start_date == restarted_at

    replacement = session.scalars(select(Deadline).where(Deadline.dagrun_id == dag_run.id)).one()

    assert replacement.id != original_deadline_id
    assert replacement.deadline_alert_id == alert_id
    assert replacement.deadline_time == restarted_at + interval
    assert replacement.missed is False
    assert replacement.callback_id != original_callback_id

    assert session.scalar(select(Callback.id).where(Callback.id == original_callback_id)) is None


def test_clear_task_instances_skips_deadline_with_unresolvable_interval(dag_maker, session):
    """A variable-backed interval that cannot be resolved must not abort the clear.

    ``SerializedVariableInterval.resolve()`` raises ``ValueError`` when the Airflow Variable is
    missing or is not an integer, and that happens while the DAG run is being cleared. The clear
    should still go through, leaving the unresolvable deadline at its old time.
    """
    with dag_maker(
        dag_id="test_recalculate_deadlines_unresolvable",
        schedule=datetime.timedelta(days=1),
    ) as dag:
        EmptyOperator(task_id="task_1")

    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("task_1", session=session)
    ti.set_state(TaskInstanceState.SUCCESS, session=session)

    original_queued_at = timezone.utcnow() - datetime.timedelta(hours=2)
    dag_run.queued_at = original_queued_at
    session.flush()

    serialized_dag_id = session.scalar(
        select(SerializedDagModel.id).where(SerializedDagModel.dag_id == dag.dag_id)
    )

    deadline_alert = DeadlineAlertModel(
        serialized_dag_id=serialized_dag_id,
        reference=DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference(),
        interval=serialize(VariableInterval("missing_deadline_interval_key")),
        callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
    )
    session.add(deadline_alert)
    session.flush()

    original_deadline_time = original_queued_at + datetime.timedelta(hours=1)
    session.add(
        Deadline(
            dagrun_id=dag_run.id,
            deadline_alert_id=deadline_alert.id,
            deadline_time=original_deadline_time,
            callback=AsyncCallback(empty_callback_for_deadline),
            dag_id=dag_run.dag_id,
        )
    )
    session.flush()

    tis = session.scalars(select(TI).where(TI.dag_id == dag.dag_id, TI.run_id == dag_run.run_id)).all()

    with (
        mock.patch.object(
            Variable, "get", side_effect=KeyError("missing_deadline_interval_key")
        ) as mock_variable_get,
        mock.patch("airflow.models.taskinstance.log") as mock_log,
    ):
        clear_task_instances(tis, session)

    dag_run = session.scalar(select(DagRun).where(DagRun.id == dag_run.id))
    assert dag_run.queued_at > original_queued_at

    deadline = session.scalar(select(Deadline).where(Deadline.dagrun_id == dag_run.id))
    assert deadline.deadline_time == original_deadline_time

    # The alert decoded fine and the Variable lookup is what raised, so this is still covering
    # an unresolvable interval rather than an earlier failure that lands in the same except.
    mock_variable_get.assert_called_once_with("missing_deadline_interval_key", session=session)

    assert mock_log.warning.call_count == 1
    msg, *args = mock_log.warning.call_args.args
    assert "Error while recalculating deadline" in msg
    assert args[0] == deadline.id


@pytest.mark.parametrize(
    ("timing", "should_recalculate"),
    [
        pytest.param(DAGRUN_QUEUED_TIMING, True, id="queued"),
        pytest.param(DAGRUN_CREATED_TIMING, False, id="created"),
    ],
)
def test_clear_task_instances_recalculates_custom_queued_deadlines(
    dag_maker, session, monkeypatch, timing, should_recalculate
):
    """Test that clearing tasks recalculates custom deadlines registered as queued-anchored."""
    # An offset of its own, so the new deadline can only come from the reference's own evaluation
    # and not from the queued_at the built-in reference would return.
    offset = datetime.timedelta(minutes=30)

    class CustomReference(BaseDeadlineReference):
        evaluation_timing = timing

        def _evaluate_with(self, *, session, dagrun):
            return dagrun.queued_at + offset

    reference = encode_deadline_reference(CustomReference())
    # Decoding the alert to resolve its interval goes through the plugin registry, which is where
    # a custom reference has to be registered for the scheduler to resolve it at all.
    monkeypatch.setattr(
        plugins_manager,
        "get_deadline_references_plugins",
        lambda: {reference["__class_path"]: CustomReference},
    )

    with dag_maker(
        dag_id="test_recalculate_custom_deadlines",
        schedule=datetime.timedelta(days=1),
    ) as dag:
        EmptyOperator(task_id="task_1")

    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("task_1", session=session)
    ti.set_state(TaskInstanceState.SUCCESS, session=session)

    original_queued_at = timezone.utcnow() - datetime.timedelta(hours=2)
    dag_run.queued_at = original_queued_at
    session.flush()

    interval = datetime.timedelta(hours=1)
    deadline_alert = DeadlineAlertModel(
        serialized_dag_id=session.scalar(
            select(SerializedDagModel.id).where(SerializedDagModel.dag_id == dag.dag_id)
        ),
        reference=reference,
        interval=serialize(interval),
        callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
    )
    session.add(deadline_alert)
    session.flush()

    original_deadline_time = original_queued_at + offset + interval
    session.add(
        Deadline(
            dagrun_id=dag_run.id,
            deadline_alert_id=deadline_alert.id,
            deadline_time=original_deadline_time,
            callback=AsyncCallback(empty_callback_for_deadline),
            dag_id=dag_run.dag_id,
        )
    )
    session.flush()

    tis = session.scalars(select(TI).where(TI.dag_id == dag.dag_id, TI.run_id == dag_run.run_id)).all()
    clear_task_instances(tis, session)

    dag_run = session.scalar(select(DagRun).where(DagRun.id == dag_run.id))
    deadline = session.scalar(select(Deadline).where(Deadline.dagrun_id == dag_run.id))

    if should_recalculate:
        assert deadline.deadline_time == dag_run.queued_at + offset + interval
    else:
        assert deadline.deadline_time == original_deadline_time


def test_clear_task_instances_skips_deadline_whose_reference_raises(dag_maker, session, monkeypatch):
    """A clear must survive a custom reference that raises while it is being re-anchored.

    The evaluation is the Dag author's own code and is reached straight from the clear API, so
    anything it raises would otherwise surface there as an HTTP 500.
    """

    class RaisingReference(BaseDeadlineReference):
        evaluation_timing = DAGRUN_QUEUED_TIMING

        def _evaluate_with(self, *, session, dagrun):
            raise RuntimeError("deliberate failure inside a custom deadline reference")

    reference = encode_deadline_reference(RaisingReference())
    monkeypatch.setattr(
        plugins_manager,
        "get_deadline_references_plugins",
        lambda: {reference["__class_path"]: RaisingReference},
    )

    with dag_maker(
        dag_id="test_recalculate_raising_reference",
        schedule=datetime.timedelta(days=1),
    ) as dag:
        EmptyOperator(task_id="task_1")

    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("task_1", session=session)
    ti.set_state(TaskInstanceState.SUCCESS, session=session)

    original_queued_at = timezone.utcnow() - datetime.timedelta(hours=2)
    dag_run.queued_at = original_queued_at
    session.flush()

    interval = datetime.timedelta(hours=1)
    deadline_alert = DeadlineAlertModel(
        serialized_dag_id=session.scalar(
            select(SerializedDagModel.id).where(SerializedDagModel.dag_id == dag.dag_id)
        ),
        reference=reference,
        interval=serialize(interval),
        callback_def=serialize(AsyncCallback(empty_callback_for_deadline)),
    )
    session.add(deadline_alert)
    session.flush()

    original_deadline_time = original_queued_at + interval
    session.add(
        Deadline(
            dagrun_id=dag_run.id,
            deadline_alert_id=deadline_alert.id,
            deadline_time=original_deadline_time,
            callback=AsyncCallback(empty_callback_for_deadline),
            dag_id=dag_run.dag_id,
        )
    )
    session.flush()

    tis = session.scalars(select(TI).where(TI.dag_id == dag.dag_id, TI.run_id == dag_run.run_id)).all()

    with mock.patch("airflow.models.taskinstance.log") as mock_log:
        clear_task_instances(tis, session)

    dag_run = session.scalar(select(DagRun).where(DagRun.id == dag_run.id))
    assert dag_run.queued_at > original_queued_at

    deadline = session.scalar(select(Deadline).where(Deadline.dagrun_id == dag_run.id))
    assert deadline.deadline_time == original_deadline_time

    assert mock_log.warning.call_count == 1
    msg, *args = mock_log.warning.call_args.args
    assert "Error while recalculating deadline" in msg
    assert args[0] == deadline.id


def test_get_dagrun_loaded_but_none_returns_dagrun(dag_maker, session):
    """
    Test that `get_dagrun()` fetches `DagRun` from DB when the `dag_run`
    relationship is marked as loaded but unset (`None`).
    """
    with dag_maker(dag_id="test_get_dagrun_loaded_none"):
        EmptyOperator(task_id="test_task")

    dr = dag_maker.create_dagrun(state=State.RUNNING)

    ti = dr.get_task_instance(task_id="test_task", session=session)

    # Simulate relationship being loaded but unset
    set_committed_value(ti, "dag_run", None)

    dr_from_ti = ti.get_dagrun(session=session)

    assert dr_from_ti is not None
    assert dr_from_ti == dr


def _load_ti(dr, session, *, lazy=False):
    query = select(TI).where(TI.dag_id == dr.dag_id, TI.run_id == dr.run_id)
    if lazy:
        query = query.options(lazyload(TI.dag_run))
    return session.scalars(query).one()


def _load_ti_and_lazy_load_dag_run(dr, session):
    ti = _load_ti(dr, session, lazy=True)
    assert ti.dag_run.run_id == dr.run_id
    return ti


def _load_ti_and_expire(dr, session):
    ti = _load_ti(dr, session)
    session.expire(ti)
    return ti


def _load_ti_and_detach(dr, session, *, lazy=False):
    ti = _load_ti(dr, session, lazy=lazy)
    session.expunge(ti)
    return ti


def _build_transient_ti(dr, session):
    ti = _load_ti(dr, session)
    return TI(dr.dag.get_task("test_task"), dag_version_id=ti.dag_version_id, run_id=dr.run_id)


@pytest.mark.parametrize(
    ("make_ti", "dag_run_selects"),
    [
        pytest.param(_load_ti, 0, id="joined"),
        pytest.param(_load_ti_and_lazy_load_dag_run, 0, id="lazy-loaded"),
        pytest.param(functools.partial(_load_ti, lazy=True), 1, id="not-loaded"),
        pytest.param(_load_ti_and_expire, 1, id="expired"),
        pytest.param(_load_ti_and_detach, 0, id="detached-loaded"),
        pytest.param(functools.partial(_load_ti_and_detach, lazy=True), 1, id="detached-not-loaded"),
        pytest.param(_build_transient_ti, 1, id="transient"),
    ],
)
def test_get_dagrun_reads_the_loaded_dag_run_without_building_attribute_states(
    dag_maker, session, make_ti, dag_run_selects
):
    """
    ``get_dagrun()`` returns the loaded ``dag_run`` and queries the run only when it is not loaded.

    The condition was rewritten, so every loader state is checked against the behaviour on main. It must
    not build ``InstanceState.attrs``, a state for every attribute of the task instance.
    """
    with dag_maker(dag_id="test_get_dagrun_loaded_states", session=session):
        EmptyOperator(task_id="test_task")
    dr = dag_maker.create_dagrun(state=State.RUNNING)
    session.commit()
    session.expunge_all()
    ti = make_ti(dr, session)

    with (
        capture_orm_selects("dag_run") as statements,
        mock.patch.object(InstanceState, "attrs", new_callable=mock.PropertyMock) as mock_attrs,
    ):
        returned = ti.get_dagrun(session=session)

    assert (returned.dag_id, returned.run_id) == (dr.dag_id, dr.run_id)
    # Returned without a query when loaded, and kept on the task instance when queried.
    assert returned is ti.__dict__["dag_run"]
    # An expired task instance also reloads its own row, which joins dag_run.
    run_selects = [sql for sql in statements if " FROM dag_run " in sql]
    assert len(run_selects) == dag_run_selects, statements
    mock_attrs.assert_not_called()


class TestMakeTaskCarrier:
    """Tests for the _make_task_carrier helper."""

    @pytest.fixture(autouse=True)
    def sdk_tracer_provider(self):
        provider = TracerProvider()
        real_tracer = provider.get_tracer("airflow.models.taskinstance")
        with (
            mock.patch("airflow.models.taskinstance.tracer", real_tracer),
            mock.patch("airflow._shared.observability.traces.tracer", real_tracer),
        ):
            yield

    def test_make_task_carrier_returns_traceparent(self):
        carrier = new_task_run_carrier(new_dagrun_trace_carrier())
        assert isinstance(carrier, dict)
        assert "traceparent" in carrier

    def test_make_task_carrier_child_of_parent(self):
        parent_carrier = new_dagrun_trace_carrier()
        child_carrier = new_task_run_carrier(parent_carrier)

        propagator = TraceContextTextMapPropagator()
        parent_trace_id = (
            trace.get_current_span(context=propagator.extract(parent_carrier)).get_span_context().trace_id
        )
        child_trace_id = (
            trace.get_current_span(context=propagator.extract(child_carrier)).get_span_context().trace_id
        )
        assert child_trace_id == parent_trace_id
        assert child_trace_id != 0

    def test_make_task_carrier_with_none_carrier(self):
        carrier = new_task_run_carrier(None)
        assert isinstance(carrier, dict)
        assert "traceparent" in carrier


@pytest.mark.parametrize("is_stub", [True, False])
def test_refresh_from_task_copies_is_stub(is_stub):
    """ti_run gates on the row, so the flag has to travel from the task to the TaskInstance."""
    ser_task = create_scheduler_operator(EmptyOperator(task_id="empty"))
    ser_task.is_stub = is_stub

    ti = TI(ser_task, run_id=None, dag_version_id=mock.MagicMock())

    assert ti.is_stub is is_stub


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("decorator", "expected"),
    [pytest.param(task.stub, True, id="stub"), pytest.param(task, False, id="regular")],
)
def test_scheduled_task_instances_carry_is_stub(dag_maker, decorator, expected):
    """A scheduled row carries the flag, whichever of the two write paths filled it in."""
    with dag_maker("test_scheduled_is_stub", serialized=True):

        @decorator
        def transform(country: str): ...

        transform("uk")

    (ti,) = dag_maker.create_dagrun().get_task_instances()

    assert ti.is_stub is expected


@pytest.mark.db_test
@pytest.mark.parametrize("is_stub", [True, False])
def test_insert_mapping_carries_is_stub(dag_maker, session, is_stub):
    """The scheduler bulk-inserts rows from this mapping, so the flag has to be in it."""
    with dag_maker("test_insert_mapping_is_stub"):
        EmptyOperator(task_id="t1")
    session.flush()

    op = create_scheduler_operator(dag_maker.dag.get_task("t1"))
    op.is_stub = is_stub
    dag_run = mock.MagicMock()
    dag_run.context_carrier = new_dagrun_trace_carrier()

    mapping = TaskInstance.insert_mapping(
        run_id="test_run",
        task=op,
        map_index=0,
        dag_version_id=None,
        dag_run=dag_run,
    )

    assert mapping["is_stub"] is is_stub


@pytest.mark.db_test
def test_insert_mapping_includes_context_carrier(dag_maker, session):
    """insert_mapping should include a context_carrier with a traceparent derived from the dag run."""
    provider = TracerProvider()
    real_tracer = provider.get_tracer("airflow.models.taskinstance")
    with (
        mock.patch("airflow.models.taskinstance.tracer", real_tracer),
        mock.patch("airflow._shared.observability.traces.tracer", real_tracer),
    ):
        with dag_maker("test_insert_mapping_carrier"):
            EmptyOperator(task_id="t1")
        session.flush()

        # Get the scheduler-side operator (has a proper PriorityWeightStrategy, not the enum weight_rule).
        op = create_scheduler_operator(dag_maker.dag.get_task("t1"))

        # Mock the DagRun to avoid inserting into the dag_run table (schema migrations may be pending).
        dag_run = mock.MagicMock()
        dag_run.context_carrier = new_dagrun_trace_carrier()

        mapping = TaskInstance.insert_mapping(
            run_id="test_run",
            task=op,
            map_index=0,
            dag_version_id=None,
            dag_run=dag_run,
        )

    assert "context_carrier" in mapping
    assert mapping["context_carrier"] is not None
    assert "traceparent" in mapping["context_carrier"]


@pytest.mark.db_test
def test_clear_task_instances_resets_context_carrier(dag_maker, session):
    """clear_task_instances should assign fresh context carriers to both the TI and its dag run."""
    provider = TracerProvider()
    real_tracer = provider.get_tracer("airflow.models.taskinstance")
    with (
        mock.patch("airflow.models.taskinstance.tracer", real_tracer),
        mock.patch("airflow._shared.observability.traces.tracer", real_tracer),
    ):
        with dag_maker("test_clear_carrier"):
            EmptyOperator(task_id="t1")
        dag_run = dag_maker.create_dagrun()
        ti = dag_run.get_task_instance("t1", session=session)
        ti.state = TaskInstanceState.SUCCESS
        # Set an explicit carrier so we can verify it changes.
        ti.context_carrier = {"traceparent": "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaa0001-bbbbbbbbbbbbbbbb-01"}
        session.flush()

        original_ti_traceparent = ti.context_carrier["traceparent"]
        original_dr_traceparent = dag_run.context_carrier["traceparent"]

        clear_task_instances([ti], session)

    ti = dag_run.get_task_instance("t1", session=session)
    assert ti.context_carrier["traceparent"] != original_ti_traceparent
    assert dag_run.context_carrier["traceparent"] != original_dr_traceparent


@pytest.mark.db_test
@pytest.mark.parametrize(
    "state", [TaskInstanceState.SUCCESS, TaskInstanceState.FAILED, TaskInstanceState.SKIPPED]
)
def test_set_state_clears_retry_policy_columns_when_leaving_up_for_retry(dag_maker, session, state):
    """A retry marked terminal by hand never runs, so it must not keep the previous attempt's values."""
    with dag_maker("test_set_state_retry_policy_columns"):
        EmptyOperator(task_id="t1")
    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("t1", session=session)
    ti.state = TaskInstanceState.UP_FOR_RETRY
    ti.retry_reason = "rate limit"
    ti.retry_delay_override = 300.0
    session.flush()

    ti.set_state(state, session=session)

    assert ti.retry_reason is None
    assert ti.retry_delay_override is None


@pytest.mark.db_test
def test_set_state_keeps_retry_policy_columns_while_up_for_retry(dag_maker, session):
    """next_retry_datetime() reads the override while the task waits, so a re-set must not clear it."""
    with dag_maker("test_set_state_keeps_retry_policy_columns"):
        EmptyOperator(task_id="t1")
    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("t1", session=session)
    ti.state = TaskInstanceState.RUNNING
    ti.retry_reason = "rate limit"
    ti.retry_delay_override = 300.0
    session.flush()

    ti.set_state(TaskInstanceState.UP_FOR_RETRY, session=session)

    assert ti.retry_reason == "rate limit"
    assert ti.retry_delay_override == 300.0


@pytest.mark.db_test
def test_clear_task_instances_clears_retry_policy_columns(dag_maker, session):
    """Neither column may survive the clear."""
    with dag_maker("test_clear_retry_policy_columns"):
        EmptyOperator(task_id="t1")
    dag_run = dag_maker.create_dagrun()
    ti = dag_run.get_task_instance("t1", session=session)
    ti.state = TaskInstanceState.FAILED
    ti.retry_reason = "auth error, do not retry"
    ti.retry_delay_override = 300.0
    session.flush()
    old_id = ti.id

    clear_task_instances([ti], session)
    session.flush()
    session.expire_all()

    # The archived try keeps its own values, so the reset cannot move above the archive.
    archived = session.get(TI, old_id)
    assert archived.working_set is None
    assert archived.retry_reason == "auth error, do not retry"
    assert archived.retry_delay_override == 300.0

    successor = dag_run.get_task_instance("t1", session=session)
    assert successor.id != old_id
    assert successor.retry_reason is None
    assert successor.retry_delay_override is None


@pytest.mark.db_test
def test_clear_task_instances_preserves_detail_level(dag_maker, session):
    """clear_task_instances should produce a new context_carrier that keeps the detail level from dag run conf."""
    from airflow._shared.observability.traces import (
        TASK_SPAN_DETAIL_LEVEL_KEY,
        get_task_span_detail_level,
    )

    with dag_maker("test_clear_preserves_level"):
        EmptyOperator(task_id="t1")
    dag_run = dag_maker.create_dagrun(conf={TASK_SPAN_DETAIL_LEVEL_KEY: 2})
    ti = dag_run.get_task_instance("t1", session=session)
    ti.state = TaskInstanceState.SUCCESS
    session.flush()

    clear_task_instances([ti], session)

    new_ctx = TraceContextTextMapPropagator().extract(dag_run.context_carrier)
    span = trace.get_current_span(new_ctx)
    assert get_task_span_detail_level(span) == 2


@pytest.mark.db_test
@pytest.mark.parametrize("flag", [True, False])
def test_clear_task_instances_honors_trace_sampled_conf(dag_maker, session, flag):
    """The regenerated carrier honors the airflow/trace_sampled override from dag run conf."""
    with dag_maker("test_clear_trace_sampled"):
        EmptyOperator(task_id="t1")
    dag_run = dag_maker.create_dagrun(conf={"airflow/trace_sampled": flag})
    ti = dag_run.get_task_instance("t1", session=session)
    ti.state = TaskInstanceState.SUCCESS
    session.flush()

    clear_task_instances([ti], session)

    new_ctx = TraceContextTextMapPropagator().extract(dag_run.context_carrier)
    span_ctx = trace.get_current_span(new_ctx).get_span_context()
    assert span_ctx.trace_flags.sampled is flag


@pytest.mark.db_test
def test_clear_task_instances_keeps_external_parent_trace(dag_maker, session):
    """The regenerated carrier keeps riding the external trace from airflow/dagrun_parent_trace_context."""
    external_trace_id = "11111111111111111111111111111111"
    with dag_maker("test_clear_parent_trace"):
        EmptyOperator(task_id="t1")
    dag_run = dag_maker.create_dagrun(
        conf={"airflow/dagrun_parent_trace_context": f"00-{external_trace_id}-2222222222222222-01"}
    )
    ti = dag_run.get_task_instance("t1", session=session)
    ti.state = TaskInstanceState.SUCCESS
    session.flush()

    clear_task_instances([ti], session)

    new_ctx = TraceContextTextMapPropagator().extract(dag_run.context_carrier)
    span_ctx = trace.get_current_span(new_ctx).get_span_context()
    assert format(span_ctx.trace_id, "032x") == external_trace_id


@pytest.mark.db_test
def test_task_instance_repr_does_not_raise_for_deferred_columns(dag_maker, session):
    """``TaskInstance.__repr__`` must survive *any* deferred column it reads.

    Regression test for issue #67813: the scheduler's orphaned-task adoption loaded
    TaskInstances via ``load_only`` and then called ``repr(ti)`` on detached instances.
    ``__repr__`` reads ``map_index`` and ``state`` (among others); on a detached instance
    a column that was not loaded raises ``DetachedInstanceError``. ``__repr__`` is used in
    logging and must degrade gracefully — printing ``<deferred>`` — instead of crashing.
    """
    with dag_maker("test_repr_deferred_columns", session=session):
        EmptyOperator(task_id="op1")
    dr = dag_maker.create_dagrun()
    ti = dr.get_task_instance(task_id="op1", session=session)
    ti.state = State.QUEUED
    session.commit()
    ti_id = ti.id

    # Reload the row with ``map_index`` and ``state`` left as deferred columns, then detach
    # the instance so that touching them would otherwise require a (now-impossible) DB load.
    session.expunge_all()
    reloaded = session.scalar(
        select(TaskInstance)
        .where(TaskInstance.id == ti_id)
        .options(load_only(TaskInstance.dag_id, TaskInstance.task_id, TaskInstance.run_id))
    )
    session.expunge(reloaded)
    unloaded = sa_inspect(reloaded).unloaded
    assert "map_index" in unloaded
    assert "state" in unloaded

    result = repr(reloaded)  # would raise DetachedInstanceError without the guard

    assert "<deferred>" in result
    assert "[queued]" not in result


@pytest.fixture
def display_coordinates_tis(dag_maker, session):
    @task_group
    def body():
        EmptyOperator(task_id="step") >> PythonOperator.partial(
            task_id="inner_mapped", python_callable=list
        ).expand(op_kwargs=[{}, {}])

    with dag_maker("display_coordinates", serialized=True) as dag:
        PythonOperator.partial(task_id="mapped", python_callable=list).expand(op_kwargs=[{}, {}])
        EmptyOperator(task_id="plain")
        loop = create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    tis = {(ti.task_id, ti.region_index): ti for ti in dr.task_instances}
    loop_region = DynamicRegion.get_or_create(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id=loop.group_id, session=session
    )
    inner_region = DynamicRegion.get_or_create(
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        node_id="body.inner_mapped",
        parent_region_id=loop_region.id,
        parent_region_index=2,
        session=session,
    )
    # Keyed by iteration: `step` carries it as its own index, `inner_mapped` carries a map index instead.
    for task_id, region, index in (("body.step", loop_region, 2), ("body.inner_mapped", inner_region, 1)):
        tis[task_id, 2] = TaskInstance(
            dag.get_task(task_id),
            run_id=dr.run_id,
            dag_version_id=dr.created_dag_version_id,
            region_id=region.id,
            region_index=index,
        )
    return tis


@pytest.mark.parametrize(
    ("key", "include_unmapped", "expected"),
    [
        pytest.param(("mapped", 1), False, {"map_index": 1}, id="mapped task outside a loop"),
        pytest.param(("plain", -1), False, {}, id="unmapped task"),
        pytest.param(("plain", -1), True, {"map_index": -1}, id="unmapped task, index requested"),
        pytest.param(("body.step", 2), False, {"iteration": 2}, id="unmapped loop-body task"),
    ],
)
def test_display_coordinates(display_coordinates_tis, key, include_unmapped, expected):
    ti = display_coordinates_tis[key]
    assert ti.get_display_coordinates(include_unmapped=include_unmapped) == expected


def test_display_coordinates_of_a_mapped_loop_body_task_keep_the_region(display_coordinates_tis):
    ti = display_coordinates_tis["body.inner_mapped", 2]
    assert ti.get_display_coordinates() == {"region_id": str(ti.region_id), "region_index": 1}


@pytest.mark.parametrize(
    ("key", "attached", "shows_map_index"),
    [
        pytest.param(("mapped", 1), True, True, id="mapped task outside a loop"),
        pytest.param(("mapped", 1), False, False, id="detached mapped task outside a loop"),
        pytest.param(("body.inner_mapped", 2), True, False, id="mapped loop-body task"),
    ],
)
def test_display_coordinates_without_the_task_definition(
    display_coordinates_tis, session, key, attached, shows_map_index
):
    ti = display_coordinates_tis[key]
    session.add(ti)
    session.flush()
    if not attached:
        session.expunge(ti)
    ti.task = None

    coordinates = ti.get_display_coordinates()

    if shows_map_index:
        assert coordinates == {"map_index": 1}
    else:
        assert coordinates == {"region_id": str(ti.region_id), "region_index": 1}


def test_mapped_task_outside_a_loop_is_described_by_its_map_index(display_coordinates_tis):
    ti = display_coordinates_tis["mapped", 1]
    note = TaskInstanceNote(content="note")
    note.task_instance = ti
    assert "map_index=1 " in repr(ti)
    assert "map_index=1 " in repr(note) + " "
    assert "region_id" not in repr(ti) + repr(note)


class TestTaskInstanceStatsTagsTeamName:
    def test_stats_tags_without_team_name(self, dag_maker, session):
        """stats_tags should not include team_name when the dag run has no team_name."""
        with dag_maker("test_dag"):
            EmptyOperator(task_id="my_task")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("my_task", session=session)
        tags = ti.stats_tags
        assert "team_name" not in tags
        assert tags == {"dag_id": "test_dag", "task_id": "my_task", "run_type": dr.run_type}

    def test_stats_tags_with_team_name(self, dag_maker, session):
        """stats_tags takes team_name from the dag run's stats_tags."""
        with dag_maker("test_dag"):
            EmptyOperator(task_id="my_task")
        dr = dag_maker.create_dagrun()
        dr._team_name = "my_team"
        ti = dr.get_task_instance("my_task", session=session)
        tags = ti.stats_tags
        assert tags["team_name"] == "my_team"
        assert tags == {
            "dag_id": "test_dag",
            "task_id": "my_task",
            "team_name": "my_team",
            "run_type": dr.run_type,
        }

    def test_stats_tags_with_none_team_name(self, dag_maker, session):
        """stats_tags should not include team_name when the dag run's team_name is None."""
        with dag_maker("test_dag"):
            EmptyOperator(task_id="my_task")
        dr = dag_maker.create_dagrun()
        dr._team_name = None
        ti = dr.get_task_instance("my_task", session=session)
        tags = ti.stats_tags
        assert "team_name" not in tags

    @conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
    def test_stats_tags_match_worker_tag_set(self, dag_maker, session):
        """Task metrics are tagged from RuntimeTaskInstance.stats_tags on the worker and from
        TaskInstance.stats_tags on the scheduler and the API server; both must produce the same tag set.
        The worker side is asserted in test_task_runner.py
        (test_stats_tags_with_standalone_and_key_value_tags); this guards the scheduler side against drift:
        dag tags + dag_id + task_id + run_type.
        """
        with dag_maker("parity_dag", tags=["env:prod", "production"], session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("t1", session=session)
        tags = ti.stats_tags
        assert tags == {
            "dag_id": "parity_dag",
            "task_id": "t1",
            "run_type": "manual",
            "env": "prod",
            "production": "",
        }
        # run_type must be the bare value (not a DagRunType enum) so it serializes identically to
        # the worker side, e.g. "manual" not "dagruntype.manual".
        assert type(tags["run_type"]) is str

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(
                "my_team",
                {
                    "dag_id": "test_dag",
                    "task_id": "my_task",
                    "team_name": "my_team",
                    "queue": "default",
                    "run_type": "manual",
                },
                id="with_team",
            ),
            pytest.param(
                None,
                {"dag_id": "test_dag", "task_id": "my_task", "queue": "default", "run_type": "manual"},
                id="without_team",
            ),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats.timing")
    def test_emit_state_change_metric_includes_team_name(
        self, mock_timing, team_name, expected_tags, dag_maker, session
    ):
        with dag_maker("test_dag"):
            EmptyOperator(task_id="my_task")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("my_task", session=session)
        ti.state = TaskInstanceState.SCHEDULED
        ti.scheduled_dttm = timezone.utcnow()
        if team_name:
            dr._team_name = team_name
        session.merge(ti)
        session.flush()

        ti.emit_state_change_metric(TaskInstanceState.QUEUED)

        mock_timing.assert_called_once_with(
            "task.scheduled_duration",
            mock.ANY,
            tags=expected_tags,
        )

    def test_emit_state_change_metric_names_unsupported_state(self, dag_maker, session):
        with dag_maker("test_dag"):
            EmptyOperator(task_id="my_task")
        ti = dag_maker.create_dagrun().get_task_instance("my_task", session=session)

        with pytest.raises(NotImplementedError) as ctx:
            ti.emit_state_change_metric(TaskInstanceState.SUCCESS)

        assert str(ctx.value) == "no metric emission setup for state success"


@pytest.mark.parametrize("retries", [0, 1])
@pytest.mark.parametrize("listener_raises", [False, True])
def test_failure_listener_receives_failed_try_before_rotation(
    dag_maker, session, mocker, retries, listener_raises
):
    with dag_maker(session=session) as dag:
        EmptyOperator(task_id="task", retries=retries)
    dr = dag_maker.create_dagrun()
    ti = dr.get_task_instance("task", session=session)
    ti.task = dag.get_task("task")
    ti.try_number = 1
    ti.state = State.RUNNING
    ti.external_executor_id = "previous-worker"
    session.commit()
    original_id = ti.id
    received = []

    def record_failure(previous_state, task_instance, error):
        received.append(
            (task_instance.id, task_instance.try_number, task_instance.state, previous_state, error)
        )
        if listener_raises:
            raise RuntimeError("listener failed")

    mocker.patch.object(
        get_listener_manager().hook, "on_task_instance_failed", autospec=True, side_effect=record_failure
    )

    ti = ti.handle_failure("worker lost", session=session)

    expected_state = State.UP_FOR_RETRY if retries else State.FAILED
    assert received == [(original_id, 1, expected_state, State.RUNNING, "worker lost")]
    ti.refresh_from_db(session=session)
    assert ti.state == expected_state
    if retries:
        assert ti.id != original_id
        assert ti.try_number == 2
        history = session.scalar(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .where(TaskInstance.id == original_id)
            .execution_options(include_all_attempts=True)
        )
        assert history.try_number == 1
        assert history.state == State.FAILED
        assert history.external_executor_id == "previous-worker"
        assert ti.external_executor_id is None
    else:
        assert ti.id == original_id
        assert ti.try_number == 1
        assert ti.external_executor_id == "previous-worker"


def test_archive_decides_from_the_state_committed_after_the_lock(completed_loop, session):
    dr, loop, _ = completed_loop
    stale = next(
        ti
        for ti in dr.get_task_instances(session=session)
        if ti.task_id == "body.consume" and ti.region_index == 3
    )
    stale.state, stale.start_date, stale.end_date = State.QUEUED, None, None
    session.flush()
    session.execute(
        update(TaskInstance)
        .where(TaskInstance.id == stale.id)
        .values(state=State.RUNNING, start_date=timezone.utcnow())
        .execution_options(synchronize_session=False)
    )

    stale.archive(reason="superseded", session=session)

    session.refresh(stale)
    assert (stale.working_set, stale.state) == (None, State.FAILED)
    assert stale.start_date is not None
    assert stale.end_date is not None


def test_mapped_archival_ack_uses_fork_facts_when_definition_is_missing(loop_run, session):
    dr, dag, loop, root, tis, iteration = loop_run
    archiving = next(
        ti for ti in tis if ti.task_id == "body.process" and iteration(ti) == 4 and ti.region_index == 0
    )
    archiving.state = State.RUNNING
    session.flush()
    gate = next(ti for ti in tis if ti.task_id == loop.gate_task_id and ti.region_index == 3)
    clear_loop_task_instances([gate], downstream=False, session=session)
    session.execute(
        delete(SerializedDagModel).where(SerializedDagModel.dag_version_id == archiving.dag_version_id)
    )
    session.flush()
    session.expire_all()
    assert DBDagBag().get_dag(archiving.dag_version_id, session=session) is None
    archiving_id = archiving.id

    archiving.complete_restart(session=session)

    archived = session.get(TaskInstance, archiving_id)
    assert (archived.working_set, archived.archived_reason) == (None, "superseded")

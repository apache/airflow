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
import logging
import math
import os
import random
import re
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Generator, Iterable
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast
from unittest import mock
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import pendulum
import psutil
import pytest
import time_machine
from sqlalchemy import Delete, delete, event as sa_event, false, func, inspect, select, text, update
from sqlalchemy.dialects import mysql
from sqlalchemy.exc import IntegrityError, InvalidRequestError, OperationalError
from sqlalchemy.orm import Session, joinedload
from sqlalchemy.sql import Subquery, visitors

from airflow import settings
from airflow._shared.logging.types import Logger
from airflow._shared.module_loading import qualname
from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow._shared.observability.metrics.metrics_registry import MetricsRegistry
from airflow._shared.timezones import timezone
from airflow.api.common.delete_dag import delete_dag
from airflow.api_fastapi.auth.tokens import JWTGenerator
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskInstance as TIDataModel
from airflow.assets.manager import AssetManager
from airflow.callbacks.callback_requests import (
    DagCallbackRequest,
    DagRunContext,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.callbacks.database_callback_sink import DatabaseCallbackSink
from airflow.dag_processing.collection import AssetModelOperation, DagModelOperation
from airflow.dag_processing.dagbag import DagBag, sync_bag_to_db
from airflow.dag_processing.maintenance import cleanup_processor_metadata
from airflow.exceptions import AirflowException, DeserializationError, TaskNotFound
from airflow.executors.base_executor import BaseExecutor
from airflow.executors.executor_constants import MOCK_EXECUTOR
from airflow.executors.executor_loader import ExecutorLoader
from airflow.executors.executor_utils import ExecutorName
from airflow.executors.local_executor import LocalExecutor
from airflow.executors.workloads import ExecuteTask, WorkloadType
from airflow.executors.workloads.types import TaskInstanceUuid
from airflow.jobs.job import EXECUTOR_JOB_TYPE, Job, JobState, run_job
from airflow.jobs.scheduler_job_runner import (
    _PARTITION_PASS_LOG_INTERVAL_SECONDS,
    _PARTITION_SNAPSHOT_REFRESH_SECONDS,
    CANDIDATE_BATCHES,
    EXAMINATION_SKIP_CLOCK_SLACK,
    MAX_PARTITION_CLAIM_REFILLS_PER_LOOP,
    MAX_TI_REFILL_QUERIES_PER_LOOP,
    TASK_STUCK_IN_QUEUED_RESCHEDULE_EVENT,
    TI_METRIC_STATES,
    ConcurrencyMap,
    SchedulerJobRunner,
    _associate_asset_events_with_dag_run,
    _PartitionRing,
)
from airflow.listeners.listener import get_listener_manager
from airflow.models.asset import (
    AssetActive,
    AssetAliasModel,
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
    AssetWatcherModel,
    DagScheduleAssetReference,
    PartitionedAssetKeyLog,
)
from airflow.models.backfill import Backfill, BackfillDagRun, ReprocessBehavior, _create_backfill
from airflow.models.callback import Callback, CallbackKey, ExecutorCallback
from airflow.models.connection_test import (
    ConnectionTestKey,
    ConnectionTestRequest,
    ConnectionTestState,
)
from airflow.models.dag import DagModel, get_last_dagrun, infer_automated_data_interval
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import CachedDBDagBag
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.dagwarning import DagWarning
from airflow.models.db_callback_request import DbCallbackRequest
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.dynamic_region import SENTINEL_REGION_ID, DynamicRegion
from airflow.models.hitl import HITLDetail
from airflow.models.log import Log, resolve_team_name
from airflow.models.pool import Pool, PoolStats
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import TaskInstance, clear_task_instances, has_start_from_trigger
from airflow.models.team import Team
from airflow.models.trigger import Trigger, handle_event_submit
from airflow.partition_mappers.base import (
    PartitionMapper as CorePartitionMapper,
    RollupMapper as CoreRollupMapper,
)
from airflow.partition_mappers.identity import IdentityMapper as CoreIdentityMapper
from airflow.partition_mappers.temporal import (
    FanOutMapper as CoreFanOutMapper,
    StartOfDayMapper as CoreStartOfDayMapper,
    StartOfHourMapper as CoreStartOfHourMapper,
    StartOfWeekMapper as CoreStartOfWeekMapper,
)
from airflow.partition_mappers.wait_policy import WaitPolicy
from airflow.partition_mappers.window import (
    DayWindow as CoreDayWindow,
    HourWindow as CoreHourWindow,
    WeekWindow as CoreWeekWindow,
)
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    AssetAndTimeSchedule,
    AssetWatcher,
    CronPartitionTimetable,
    CronTriggerTimetable,
    FixedKeyMapper,
    HourWindow,
    IdentityMapper,
    MinimumCount,
    Param,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
    task,
    task_group,
)
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback
from airflow.sdk.definitions.deadline import (
    DeadlineAlert as SDKDeadlineAlert,
    DeadlineReference,
)
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable, PartitionedAssetTimetable
from airflow.serialization.definitions import dag as serialized_dag_definitions
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.encoders import ensure_serialized_asset
from airflow.serialization.serialized_objects import LazyDeserializedDAG
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable, compute_rollup_fingerprint
from airflow.timetables.simple import (
    AssetTriggeredTimetable as CoreAssetTriggeredTimetable,
    PartitionedAssetTimetable as CorePartitionedAssetTimetable,
    PartitionedAtRuntime,
)
from airflow.triggers.base import AssetTriggerEvent, StartTriggerArgs, TriggerEvent
from airflow.utils.event_scheduler import EventScheduler
from airflow.utils.log.task_log_address import prepare_task_log_contexts
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.sqlalchemy import CommitProhibitorGuard, get_dialect_name, prohibit_commit, with_row_locks
from airflow.utils.state import CallbackState, DagRunState, DagSchedulingState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.pytest_plugin import AIRFLOW_ROOT_PATH
from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects, count_queries
from tests_common.test_utils.config import conf_vars, env_vars
from tests_common.test_utils.dag import create_scheduler_dag, sync_dag_to_db, sync_dags_to_db
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_backfills,
    clear_db_callbacks,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_deadline,
    clear_db_import_errors,
    clear_db_jobs,
    clear_db_pools,
    clear_db_runs,
    clear_db_teams,
    clear_db_triggers,
    set_default_pool_slots,
)
from tests_common.test_utils.mapping import push_mapped_length
from tests_common.test_utils.mock_executor import MockExecutor
from tests_common.test_utils.mock_operators import CustomOperator, MockOperator
from tests_common.test_utils.taskinstance import create_task_instance, run_task_instance
from unit.listeners import dag_listener
from unit.models import TEST_DAGS_FOLDER

if TYPE_CHECKING:
    from tests_common.pytest_plugin import DagMaker

pytestmark = pytest.mark.db_test

PERF_DAGS_FOLDER = AIRFLOW_ROOT_PATH / "dev" / "airflow_perf" / "dags"
ELASTIC_DAG_FILE = os.path.join(PERF_DAGS_FOLDER, "elastic_dag.py")

TEST_DAG_FOLDER = os.environ["AIRFLOW__CORE__DAGS_FOLDER"]
EXAMPLE_STANDARD_DAGS_FOLDER = (
    AIRFLOW_ROOT_PATH
    / "providers"
    / "standard"
    / "src"
    / "airflow"
    / "providers"
    / "standard"
    / "example_dags"
)


@contextmanager
def assert_no_asset_event_materialization(session: Session) -> Generator[None, None, None]:
    """Assert a scheduler operation does not select full AssetEvent entities."""
    materializing_queries = []

    def track_orm_execute(orm_execute_state):
        if orm_execute_state.is_select and any(
            description.get("expr") is AssetEvent
            for description in orm_execute_state.statement.column_descriptions
        ):
            materializing_queries.append(orm_execute_state.statement)

    sa_event.listen(session, "do_orm_execute", track_orm_execute)
    try:
        yield
    finally:
        sa_event.remove(session, "do_orm_execute", track_orm_execute)

    assert materializing_queries == []


@contextmanager
def track_loaded_task_instances() -> Generator[list[UUID], None, None]:
    """Collect the ids of the task instances loaded as ORM objects while the context is active."""
    loaded: list[UUID] = []

    def record(ti: TaskInstance, _context) -> None:
        loaded.append(ti.id)

    sa_event.listen(TaskInstance, "load", record)
    try:
        yield loaded
    finally:
        sa_event.remove(TaskInstance, "load", record)


DEFAULT_DATE = timezone.datetime(2016, 1, 1)
DEFAULT_LOGICAL_DATE = timezone.coerce_datetime(DEFAULT_DATE)
TRY_NUMBER = 1

# Output already on a callback row before an executor event arrives for it.
PRIOR_OUTPUT = "reported by the supervisor"


def get_callback_ti(ti):
    return TIDataModel.model_validate(ti, from_attributes=True).model_copy(
        update={"region_id": None, "region_index": None}
    )


def _attempt_states(ti, session):
    attempts = session.scalars(
        select(TaskInstance)
        .where(TaskInstance.dag_id == ti.dag_id, TaskInstance.task_id == ti.task_id)
        .execution_options(include_all_attempts=True)
        .order_by(TaskInstance.try_number)
    )
    return [(attempt.try_number, attempt.state, attempt.working_set) for attempt in attempts]


@pytest.fixture(scope="class")
def disable_load_example():
    with conf_vars({("core", "load_examples"): "false"}):
        with env_vars({"AIRFLOW__CORE__LOAD_EXAMPLES": "false"}):
            yield


# Patch the MockExecutor into the dict of known executors in the Loader
@contextlib.contextmanager
def _loader_mock(mock_executors):
    with mock.patch("airflow.executors.executor_loader.ExecutorLoader.load_executor") as loader_mock:
        # The executors are mocked, so cannot be loaded/imported. Mock load_executor and return the
        # correct object for the given input executor name.
        loader_mock.side_effect = lambda *x: {
            ("default_exec",): mock_executors[0],
            (None,): mock_executors[0],
            ("secondary_exec",): mock_executors[1],
        }[x]
        yield


@pytest.fixture
def create_dagrun(session):
    def _create_dagrun(
        dag: SerializedDAG,
        *,
        logical_date: datetime.datetime,
        data_interval: DataInterval,
        run_type: DagRunType,
        state: DagRunState = DagRunState.RUNNING,
        start_date: datetime.datetime | None = None,
    ) -> DagRun:
        run_after = logical_date or timezone.utcnow()
        run_id = DagRun.generate_run_id(
            run_type=run_type,
            logical_date=logical_date,
            run_after=run_after,
        )
        return dag.create_dagrun(
            run_id=run_id,
            logical_date=logical_date,
            data_interval=data_interval,
            run_after=run_after,
            run_type=run_type,
            state=state,
            start_date=start_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )

    return _create_dagrun


def task_maker(
    dag_maker,
    session,
    dag_id: str,
    task_num: int,
    max_active_tasks: int,
    running_num: int,
    run_id: str | None = None,
):
    dag_tasks = {}

    with dag_maker(dag_id=dag_id):
        for i in range(task_num):
            # Assign priority weight to certain tasks.
            if (i % 10) == 0:  # 0, 10, 20, 30, 40, 50, ...
                weight = int(i / 2)
                dag_tasks[f"op{i}"] = EmptyOperator(
                    task_id=f"dummy{i}", priority_weight=weight, pool="test_pool1"
                )
            else:
                # No executor specified, runs on default executor
                dag_tasks[f"op{i}"] = EmptyOperator(task_id=f"dummy{i}", pool="test_pool2")

    # 'create_dagrun' uses a kwargs dict to check whether parameters
    # are present. Do the same for simplicity.
    # 'logical_date' is used to create the 'run_id'. Set it to 'now',
    # in order to get distinct run ids, if a value isn't provided.
    kwargs = {
        "run_type": DagRunType.SCHEDULED,
        "logical_date": timezone.utcnow(),
    }

    if run_id is not None:
        kwargs["run_id"] = run_id

    dag_run = dag_maker.create_dagrun(**kwargs)

    tis_list = []
    for i in range(task_num):
        ti = dag_run.get_task_instance(dag_tasks[f"op{i}"].task_id, session=session)
        # e.g.
        #  If running_num is 2, then for i=0 and i=1, state will be RUNNING.
        #  If running_num is 0, then state will be SCHEDULED for all.
        ti.state = State.RUNNING if i < running_num else State.SCHEDULED
        ti.dag_model.max_active_tasks = max_active_tasks
        # Add to the list.
        tis_list.append(ti)

    session.flush()

    return tis_list


def _clean_db():
    clear_db_dags()
    clear_db_runs()
    clear_db_backfills()
    clear_db_pools()
    clear_db_import_errors()
    clear_db_jobs()
    clear_db_assets()
    clear_db_deadline()
    clear_db_callbacks()
    clear_db_triggers()


def make_start_from_trigger_task(task_id: str, **kwargs) -> MockOperator:
    task = MockOperator(task_id=task_id, **kwargs)
    task.start_from_trigger = True
    task.start_trigger_args = StartTriggerArgs(
        trigger_cls="airflow.triggers.testing.SuccessTrigger",
        next_method="execute_complete",
    )
    return task


def mark_scheduled(dag_run: DagRun, task_instances: Iterable[TaskInstance] | None = None) -> None:
    """Mark TIs SCHEDULED like ``DagRun.schedule_tis``, which flags those that start from the triggerer."""
    dag = dag_run.dag
    assert dag is not None
    for ti in dag_run.task_instances if task_instances is None else task_instances:
        ti.state = TaskInstanceState.SCHEDULED
        ti.start_from_trigger_pending = has_start_from_trigger(dag.get_task(ti.task_id)) or None


def make_pool_stats(
    pool: str = "default_pool",
    total: int | float = 128,
    running: int = 0,
    queued: int = 0,
    deferred: int = 0,
    scheduled: int = 0,
) -> dict[str, PoolStats]:
    return {
        pool: PoolStats(
            total=total,
            running=running,
            queued=queued,
            deferred=deferred,
            scheduled=scheduled,
            open=total - running - queued,
        )
    }


def _get_connection_id(session: Session) -> int:
    if session.get_bind().dialect.name == "postgresql":
        return session.execute(text("SELECT pg_backend_pid()")).scalar_one()
    return session.execute(text("SELECT CONNECTION_ID()")).scalar_one()


def _is_waiting_for_lock(waiter_id: int, blocker_id: int) -> bool:
    with settings.get_engine().connect() as probe:
        if probe.dialect.name == "postgresql":
            blocked = text("SELECT CAST(:blocker AS integer) = ANY(pg_blocking_pids(:waiter))")
            return bool(probe.execute(blocked, {"waiter": waiter_id, "blocker": blocker_id}).scalar())
        # Only that the waiter waits for a row lock: CI runs MySQL with performance_schema off, so
        # performance_schema.data_lock_waits cannot name the blocking transaction there.
        waiting = text(
            "SELECT count(*) > 0 FROM information_schema.innodb_trx "
            "WHERE trx_mysql_thread_id = :waiter AND trx_state = 'LOCK WAIT'"
        )
        return bool(probe.execute(waiting, {"waiter": waiter_id}).scalar())


def _queue_and_enqueue(runner: SchedulerJobRunner, session: Session) -> int:
    """Queue task instances and enqueue their workloads in one transaction, without the commit in between."""
    queued_tis, _ = runner._critical_section_queue_task_instances(session=session)
    runner._enqueue_workloads(queued_tis, session=session)
    return len(queued_tis)


def assign_executor_to_team(executor: MagicMock, team_name: str) -> None:
    # ExecutorLoader.load_executor sets the team on both; the scheduler reads it from the name.
    executor.team_name = team_name
    executor.name.team_name = team_name


@patch.dict(
    ExecutorLoader.executors, {MOCK_EXECUTOR: f"{MockExecutor.__module__}.{MockExecutor.__qualname__}"}
)
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
class TestSchedulerJob:
    @pytest.mark.parametrize("region_kind", ["sentinel", "mapped", "loop"])
    def test_queued_retry_count_uses_exact_try_identity(self, dag_maker, session, region_kind):
        with dag_maker(session=session):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        if region_kind != "sentinel":
            region = DynamicRegion(
                dag_id=dr.dag_id, run_id=dr.run_id, node_id="task" if region_kind == "mapped" else "loop"
            )
            session.add(region)
            session.flush()
            ti.region_id, ti.region_index = region.id, 2
        event = TASK_STUCK_IN_QUEUED_RESCHEDULE_EVENT
        session.add_all(
            [
                Log(event=event, task_instance=ti),
                Log(event=event, task_instance=ti.key),
                Log(event=event, task_instance=ti.key, task_instance_id=uuid4()),
                Log(event=event, task_instance=ti.key, task_instance_id=uuid4()),
            ]
        )
        session.flush()

        count = SchedulerJobRunner(Job())._get_num_times_stuck_in_queued(ti, session=session)

        assert count == (2 if region_kind == "sentinel" else 1)
        archived_id = ti.id
        ti.state = TaskInstanceState.SUCCESS
        successor = ti.prepare_db_for_next_try(session)
        session.flush()
        assert successor.id != archived_id
        session.add(Log(event=event, task_instance=successor.key, task_instance_id=archived_id))
        session.flush()

        assert SchedulerJobRunner(Job())._get_num_times_stuck_in_queued(successor, session=session) == 0

    @pytest.fixture(autouse=True)
    def per_test(self) -> Generator:
        _clean_db()
        self.job_runner: SchedulerJobRunner | None = None

        yield

        _clean_db()

    @pytest.fixture(autouse=True)
    def set_instance_attrs(self) -> Generator:
        # Speed up some tests by not running the tasks, just look at what we
        # enqueue!
        self.null_exec: MockExecutor | None = MockExecutor()
        yield
        self.null_exec = None

    @pytest.fixture
    def team_bundle(self, testing_team, testing_dag_bundle, session):
        team = session.merge(testing_team)
        bundle = session.scalar(select(DagBundleModel).where(DagBundleModel.name == "testing"))
        bundle.teams.append(team)
        session.flush()
        return bundle

    @pytest.fixture
    def mock_executors(self):
        mock_jwt_generator = MagicMock(spec=JWTGenerator)
        mock_jwt_generator.generate.return_value = "mock-token"

        default_executor = mock.MagicMock(
            spec=BaseExecutor, name="DefaultExecutor", slots_available=8, slots_occupied=0
        )
        default_executor.name = ExecutorName(alias="default_exec", module_path="default.exec.module.path")
        default_executor.jwt_generator = mock_jwt_generator
        default_executor.team_name = None  # Global executor
        default_executor.sentry_integration = ""
        default_executor._drain_events_with_task_ids.return_value = {}, {}
        default_executor.overrides_get_health.return_value = False
        second_executor = mock.MagicMock(
            spec=BaseExecutor, name="SeconadaryExecutor", slots_available=8, slots_occupied=0
        )
        second_executor.name = ExecutorName(alias="secondary_exec", module_path="secondary.exec.module.path")
        second_executor.jwt_generator = mock_jwt_generator
        second_executor.team_name = None  # Global executor
        second_executor.sentry_integration = ""
        second_executor._drain_events_with_task_ids.return_value = {}, {}
        second_executor.overrides_get_health.return_value = False

        # TODO: Task-SDK Make it look like a bound method. Needed until we remove the old queue_workload
        # interface from executors
        default_executor.queue_workload.__func__ = BaseExecutor.queue_workload
        second_executor.queue_workload.__func__ = BaseExecutor.queue_workload

        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.init_executors") as executors_mock:
            executors_mock.return_value = [default_executor, second_executor]
            yield [default_executor, second_executor]

    @pytest.fixture
    def mock_executor(self, mock_executors):
        default_executor = mock_executors[0]
        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.init_executors") as loader_mock:
            loader_mock.return_value = mock_executors
            yield default_executor

    def test_ranked_admission_joins_exact_task_uuid(self, dag_maker, session):
        with dag_maker(max_active_tasks=1):
            task = EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        scheduled = dr.task_instances[0]
        scheduled.state = TaskInstanceState.SCHEDULED
        region = DynamicRegion(dag_id=dr.dag_id, run_id=dr.run_id, node_id=task.task_id)
        session.add(region)
        session.flush()
        sibling = TaskInstance(
            task=task, run_id=dr.run_id, dag_version_id=scheduled.dag_version_id, region_id=region.id
        )
        sibling.state = TaskInstanceState.SUCCESS
        session.add(sibling)
        scheduled.dag_model.is_paused = False
        session.flush()
        runner = SchedulerJobRunner(Job())

        selected = session.scalars(runner._build_schedulable_tis_query(set(), set(), set(), set(), 10)).all()

        assert [ti.id for ti in selected] == [scheduled.id]

    def test_is_alive(self):
        scheduler_job = Job(heartrate=10, state=State.RUNNING)
        self.job_runner = SchedulerJobRunner(scheduler_job)
        assert scheduler_job.is_alive()

        scheduler_job.latest_heartbeat = timezone.utcnow() - datetime.timedelta(seconds=20)
        assert scheduler_job.is_alive()

        scheduler_job.latest_heartbeat = timezone.utcnow() - datetime.timedelta(seconds=31)
        assert not scheduler_job.is_alive()

        # test because .seconds was used before instead of total_seconds
        # internal repr of datetime is (days, seconds)
        scheduler_job.latest_heartbeat = timezone.utcnow() - datetime.timedelta(days=1)
        assert not scheduler_job.is_alive()

        scheduler_job.state = State.SUCCESS
        scheduler_job.latest_heartbeat = timezone.utcnow() - datetime.timedelta(seconds=10)
        assert not scheduler_job.is_alive(), "Completed jobs even with recent heartbeat should not be alive"

    @patch("airflow.jobs.scheduler_job_runner.ExecutorLoader.get_default_executor")
    @patch("airflow.jobs.scheduler_job_runner.ExecutorLoader.init_executors")
    def test_executor_loaded_in_scheduler_job(self, mock_init_executors, mock_default_executor):
        mock_local_executor = LocalExecutor()
        mock_default_executor.return_value = mock_local_executor
        mock_init_executors.return_value = [mock_local_executor]

        scheduler_job = SchedulerJobRunner(Job())

        assert scheduler_job.executor == mock_local_executor
        assert scheduler_job.executors == [mock_local_executor]

    def test_scheduler_dag_bag_is_bounded(self):
        """The scheduler's Dag cache must evict, or it retains every version it has ever seen."""
        from cachetools import LRUCache

        job_runner = SchedulerJobRunner(Job())

        assert isinstance(job_runner.scheduler_dag_bag, CachedDBDagBag)
        assert isinstance(job_runner.scheduler_dag_bag._dags, LRUCache)
        assert job_runner.scheduler_dag_bag._dags.maxsize == 512
        # Reported separately from the API server's cache, not folded into it.
        assert job_runner.scheduler_dag_bag._stats_prefix == "scheduler.dag_bag"

    @pytest.mark.parametrize(
        "heartrate",
        [10, 5],
    )
    def test_heartrate(self, heartrate):
        with conf_vars({("scheduler", "scheduler_heartbeat_sec"): str(heartrate)}):
            scheduler_job = Job()
            _ = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
            assert scheduler_job.heartrate == heartrate

    def test_no_orphan_process_will_be_left(self):
        current_process = psutil.Process()
        old_children = current_process.children(recursive=True)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
        )
        run_job(scheduler_job, execute_callable=self.job_runner._execute)

        # Remove potential noise created by previous tests.
        current_children = set(current_process.children(recursive=True)) - set(old_children)
        assert not current_children

    def test_only_idle_no_dags_exits_after_n_idle_runs(self, caplog, configure_testing_dag_bundle):
        num_runs = 5
        with caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"):
            with configure_testing_dag_bundle(os.devnull):
                executor = MockExecutor(do_update=False)
                scheduler_job = Job()
                self.job_runner = SchedulerJobRunner(
                    job=scheduler_job,
                    num_runs=num_runs,
                    only_idle=True,
                    executors=[executor],
                )
                run_job(scheduler_job, execute_callable=self.job_runner._execute)

        match = re.search(r"\((\d+) idle, (\d+) total\)", caplog.text)
        assert match, f"Expected exit log '(N idle, M total)' in: {caplog.text}"
        idle_runs_val, total_runs_val = int(match.group(1)), int(match.group(2))
        assert total_runs_val == num_runs, "With no DAGs, total loop count should equal num_runs"
        assert idle_runs_val == num_runs, "With no DAGs, all runs are idle; idle count should equal num_runs"

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_only_idle_with_dag_exits_after_n_idle_runs(self, caplog, dag_maker, session):
        num_runs = 5
        with dag_maker(dag_id="test_only_idle_one_task", fileloc="test_only_idle_one_task.py"):
            EmptyOperator(task_id="dummy")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.RUNNING)
        ti = dr.get_task_instance("dummy", session=session)
        ti.state = State.SCHEDULED
        session.merge(ti)
        session.commit()

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job,
            num_runs=num_runs,
            only_idle=True,
            executors=[executor],
        )
        with caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"):
            run_job(scheduler_job, execute_callable=self.job_runner._execute)

        match = re.search(r"\((\d+) idle, (\d+) total\)", caplog.text)
        assert match, f"Expected exit log '(N idle, M total)' in: {caplog.text}"
        idle_runs_val, total_runs_val = int(match.group(1)), int(match.group(2))
        assert total_runs_val >= num_runs, "Total loop count should be at least num_runs"
        assert idle_runs_val == num_runs, "Scheduler exits when idle run count reaches num_runs"
        assert total_runs_val > idle_runs_val, "Some runs should not be idle"

    @mock.patch("airflow.models.task_coordinates.TaskCoordinateResolver.find_task", autospec=True)
    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events(self, mock_get_backend, mock_task_callback, mock_find_task, dag_maker):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events"
        task_id_1 = "dummy_task"

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task1 = EmptyOperator(task_id=task_id_1)
        ti1 = dag_maker.create_dagrun().get_task_instance(task1.task_id)

        mock_stats.incr.reset_mock()

        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock(spec=TaskCallbackRequest)
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[executor])
        ti1.state = State.QUEUED
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.FAILED, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.FAILED
        self.job_runner.executor.callback_sink.send.assert_not_called()
        # An ordinary task is named without looking up its definition.
        mock_find_task.assert_not_called()

        # ti in success state
        ti1.state = State.SUCCESS
        session.merge(ti1)
        session.commit()
        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.SUCCESS
        self.job_runner.executor.callback_sink.send.assert_not_called()
        mock_stats.incr.assert_has_calls(
            [
                mock.call(
                    "scheduler.tasks.killed_externally",
                    tags={"dag_id": dag_id, "task_id": ti1.task_id},
                ),
                mock.call(
                    "operator_failures_EmptyOperator",
                    tags={"dag_id": dag_id, "task_id": ti1.task_id, "run_type": "manual"},
                ),
                mock.call(
                    "ti_failures", tags={"dag_id": dag_id, "task_id": ti1.task_id, "run_type": "manual"}
                ),
            ],
            any_order=True,
        )

    @pytest.mark.parametrize(
        ("multi_team", "expected_team_tags"),
        [
            pytest.param("true", {"team_name": "testing"}, id="with_team"),
            pytest.param("false", {}, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats.incr")
    def test_process_executor_events_failure_metrics_team_name(
        self, mock_incr, multi_team, expected_team_tags, dag_maker, session, team_bundle
    ):
        with dag_maker("failure_dag", bundle_name="testing", session=session):
            EmptyOperator(task_id="task")
        ti = dag_maker.create_dagrun(run_id="test_run").get_task_instance("task", session=session)
        ti.state = State.QUEUED
        session.merge(ti)
        session.commit()

        executor = MockExecutor(do_update=False)
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.FAILED, None

        with conf_vars({("core", "multi_team"): multi_team}):
            self.job_runner = SchedulerJobRunner(job=Job(), executors=[executor])
            self.job_runner._process_executor_events(executor=executor, session=session)

        expected_tags = {
            "dag_id": "failure_dag",
            "task_id": "task",
            "run_type": "manual",
            **expected_team_tags,
        }
        mock_incr.assert_any_call("ti_failures", tags=expected_tags)
        mock_incr.assert_any_call(
            "operator_failures", tags={**expected_tags, "operator_name": "EmptyOperator"}
        )

    @pytest.mark.parametrize("executor_state", [State.SUCCESS, State.FAILED])
    @pytest.mark.parametrize(
        ("missing_definition", "max_tries", "expected_max_tries", "retry_eligible"),
        [
            pytest.param(None, 3, 6, True, id="available-exhausted"),
            pytest.param(None, 8, 6, True, id="available-remaining"),
            pytest.param("dag", 3, 4, False, id="missing-dag-exhausted"),
            pytest.param("dag", 8, 8, True, id="missing-dag-remaining"),
            pytest.param("task", 3, 4, False, id="missing-task-exhausted"),
            pytest.param("task", 8, 8, True, id="missing-task-remaining"),
        ],
    )
    @pytest.mark.parametrize("bookkeeping", ["current", "other_scheduler", "still_running"])
    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest", spec=TaskCallbackRequest)
    def test_process_executor_events_restarting_cleared_task(
        self,
        mock_task_callback,
        dag_maker,
        mocker,
        caplog,
        executor_state,
        missing_definition,
        bookkeeping,
        max_tries,
        expected_max_tries,
        retry_eligible,
    ):
        """
        A terminal executor event confirms that the cleared workload has stopped, regardless of its exit status.

        The clear must then archive the retiring attempt and allocate its replacement, even if retries were
        exhausted, the task definition disappeared, or scheduler bookkeeping still considers the workload active.
        The replacement gets a fresh retry budget when the task is available, or preserves the existing budget
        with enough room for the cleared run otherwise. Repeated events must not allocate another attempt.

        This guards against #55045, where cleared tasks remained RESTARTING after executor termination.
        """
        dag_id = "test_restarting_max_tries"
        task_id = "test_task"

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/", max_active_runs=1):
            task1 = EmptyOperator(
                task_id=task_id,
                retries=2,
                retry_delay=timedelta(days=1),
                on_failure_callback=print,
                on_retry_callback=print,
            )
        ti1 = dag_maker.create_dagrun().get_task_instance(task1.task_id)

        ti1.state = TaskInstanceState.RUNNING
        ti1.try_number = 4  # Already tried 4 times
        ti1.max_tries = max_tries
        ti1 = session.merge(ti1)
        session.commit()

        retiring_id = ti1.id
        retiring_key = ti1.key
        clear_task_instances([ti1], session=session)
        clear_task_instances([ti1], session=session)
        session.commit()
        assert ti1.id == retiring_id
        assert ti1.key == retiring_key
        # Verify task is in RESTARTING state and eligible for retry
        assert ti1.state == TaskInstanceState.RESTARTING
        assert ti1.is_eligible_to_retry() is True, "RESTARTING should bypass max_tries"

        # Set up scheduler and executor
        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock(spec=TaskCallbackRequest)
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        if bookkeeping == "other_scheduler":
            ti1.queued_by_job_id = -1
            session.commit()
        elif bookkeeping == "still_running":
            executor.running.add(TaskInstanceUuid(retiring_id))
        if missing_definition == "dag":
            mocker.patch.object(
                job_runner.scheduler_dag_bag, "get_dag_for_run", autospec=True, return_value=None
            )
        elif missing_definition == "task":
            mocker.patch.object(
                SerializedDAG, "get_task", autospec=True, side_effect=TaskNotFound("Task was removed")
            )

        # Simulate executor reporting task completion (this triggers the bug scenario)
        executor.event_buffer[TaskInstanceUuid(retiring_id)] = executor_state, None

        # Process the executor event
        with caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"):
            job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)

        completion_logs = [
            message for message in caplog.messages if message.startswith("TaskInstance Finished:")
        ]
        assert len(completion_logs) == 1
        assert f"ti_id={retiring_id}," in completion_logs[0]
        assert "state=restarting," in completion_logs[0]
        assert f"executor_state={executor_state}, try_number=4, max_tries={max_tries}," in completion_logs[0]
        replacement = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.task_id == task_id,
            )
        )
        assert replacement.state is None, "Replacement should be ready to schedule after termination"
        assert replacement.id != retiring_id
        assert replacement.try_number == 5
        mock_task_callback.assert_not_called()

        # Verify max_tries was adjusted to allow retry
        assert replacement.max_tries == expected_max_tries, (
            f"max_tries should be adjusted to {expected_max_tries}, got {replacement.max_tries}"
        )
        assert replacement.is_eligible_to_retry() is retry_eligible

        history = session.scalars(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .where(TaskInstance.dag_id == dag_id)
            .execution_options(include_all_attempts=True)
        ).one()
        assert (history.id, history.try_number, history.state) == (retiring_id, 4, State.FAILED)
        assert history.max_tries == max_tries
        assert history.end_date is not None
        replacement_id = replacement.id
        executor.event_buffer[TaskInstanceUuid(retiring_id)] = executor_state, None
        job_runner._process_executor_events(executor=executor, session=session)
        replacement.refresh_from_db(session=session)
        assert (replacement.id, replacement.try_number, replacement.state) == (replacement_id, 5, None)
        assert (
            session.scalar(
                select(func.count())
                .select_from(TaskInstance)
                .where(TaskInstance.dag_id == dag_id)
                .execution_options(include_all_attempts=True)
            )
            == 2
        )

    def test_executor_terminal_event_survives_locked_row(self, dag_maker, session):
        if session.bind.dialect.name == "sqlite":
            pytest.skip("SQLite has no row locks")
        with dag_maker(serialized=True):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        ti.state = State.RUNNING
        session.flush()
        clear_task_instances([ti], session=session)
        session.commit()
        archiving_id = ti.id
        executor = MockExecutor(do_update=False)
        executor.event_buffer[TaskInstanceUuid(archiving_id)] = State.SUCCESS, "terminated"
        runner = SchedulerJobRunner(Job(), executors=[executor])

        def process():
            with create_session(scoped=False) as other:
                runner._process_executor_events(executor=executor, session=other)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with create_session(scoped=False) as locker:
                locker.scalar(
                    select(TaskInstance.id).where(TaskInstance.id == archiving_id).with_for_update()
                )
                future = pool.submit(process)
                try:
                    future.result(timeout=5)
                    assert executor.event_buffer == {
                        TaskInstanceUuid(archiving_id): (State.SUCCESS, "terminated")
                    }
                    session.refresh(ti)
                    assert ti.state == State.RESTARTING
                finally:
                    locker.rollback()

        runner._process_executor_events(executor=executor, session=session)

        assert not executor.event_buffer
        session.refresh(ti)
        assert (ti.working_set, ti.archived_reason) == (None, "retry")
        successor = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == dr.dag_id, TaskInstance.working_set.is_(True))
        ).one()
        assert successor.state is None
        executor.event_buffer[TaskInstanceUuid(archiving_id)] = State.SUCCESS, "duplicate"
        runner._process_executor_events(executor=executor, session=session)
        assert not executor.event_buffer

    @pytest.mark.parametrize(
        ("region_index", "requeued"),
        [pytest.param(-1, False, id="unmapped"), pytest.param(0, True, id="regional")],
    )
    def test_executor_event_waits_for_a_locked_dagrun_only_for_regional_task_instances(
        self, dag_maker, session, region_index, requeued
    ):
        if session.bind.dialect.name == "sqlite":
            pytest.skip("SQLite has no row locks")
        with dag_maker(serialized=True):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        ti.state = State.RUNNING
        ti.region_index = region_index
        session.commit()
        key = TaskInstanceUuid(ti.id)
        executor = MockExecutor(do_update=False)
        executor.event_buffer[key] = State.RUNNING, "external-id"
        runner = SchedulerJobRunner(Job(), executors=[executor])

        with create_session(scoped=False) as locker:
            locker.scalar(select(DagRun.id).where(DagRun.id == dr.id).with_for_update())
            with create_session(scoped=False) as other:
                runner._process_executor_events(executor=executor, session=other)
            locker.rollback()

        assert (key in executor.event_buffer) is requeued

    @pytest.mark.parametrize(
        ("region_index", "waits"),
        [pytest.param(-1, False, id="unmapped"), pytest.param(0, True, id="regional")],
    )
    @pytest.mark.parametrize("state", [State.RUNNING, State.RESTARTING])
    def test_heartbeat_scan_waits_for_a_locked_dagrun_only_for_regional_task_instances(
        self, dag_maker, session, state, region_index, waits
    ):
        if session.bind.dialect.name == "sqlite":
            pytest.skip("SQLite has no row locks")
        with dag_maker(serialized=True):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        runner = SchedulerJobRunner(Job(), executors=[MockExecutor(do_update=False)])
        session.add(runner.job)
        session.flush()
        ti.state = state
        ti.region_index = region_index
        ti.last_heartbeat_at = DEFAULT_DATE
        ti.queued_by_job_id = runner.job.id
        session.commit()

        with create_session(scoped=False) as locker:
            locker.scalar(select(DagRun.id).where(DagRun.id == dr.id).with_for_update())
            found = runner._find_task_instances_without_heartbeats(session=session)
            assert [row.id for row in found] == ([] if waits else [ti.id])
        session.commit()

        assert [row.id for row in runner._find_task_instances_without_heartbeats(session=session)] == [ti.id]

    @pytest.mark.parametrize("event_state", [State.QUEUED, State.RUNNING])
    def test_restarting_waits_for_terminal_executor_event(self, dag_maker, session, event_state):
        with dag_maker(dag_id="restart_waits_for_termination"):
            EmptyOperator(task_id="task")
        ti = dag_maker.create_dagrun().get_task_instance("task", session=session)
        ti.state, ti.try_number = State.RESTARTING, 3
        old_id = ti.id
        session.commit()
        executor = MockExecutor(do_update=False)
        executor.event_buffer[TaskInstanceUuid(ti.id)] = event_state, "worker"
        runner = SchedulerJobRunner(Job(), executors=[executor])

        runner._process_executor_events(executor=executor, session=session)

        session.flush()
        session.refresh(ti)
        assert (ti.id, ti.try_number, ti.state) == (old_id, 3, State.RESTARTING)
        assert ti.external_executor_id == "worker"
        assert (
            session.scalar(
                select(func.count())
                .select_from(TaskInstance)
                .where(TaskInstance.working_set.is_(None))
                .where(TaskInstance.dag_id == ti.dag_id)
                .execution_options(include_all_attempts=True)
            )
            == 0
        )

    @pytest.mark.parametrize("event_state", [State.QUEUED, State.RUNNING, State.SUCCESS, State.FAILED])
    @pytest.mark.parametrize("include_current", [False, True])
    @pytest.mark.parametrize("uuid_keys", [False, True])
    def test_retired_attempt_events_do_not_modify_replacement(
        self, dag_maker, session, event_state, include_current, uuid_keys, monkeypatch, caplog
    ):
        with dag_maker(dag_id="retired_attempt_event"):
            EmptyOperator(task_id="task")
        ti = dag_maker.create_dagrun().get_task_instance("task", session=session)
        ti.try_number = 1
        ti.state = State.RUNNING
        retired_id = ti.id
        monkeypatch.setattr(MockExecutor, "supports_task_instance_uuid", uuid_keys)
        executor = MockExecutor(do_update=False)
        executor._register_task(ti)
        retired_key = executor.get_task_key(ti)
        retired_coordinates = ti.key
        clear_task_instances([ti], session=session)
        replacement = ti.complete_restart(session=session)
        replacement.state = State.QUEUED
        replacement.external_executor_id = "replacement"
        session.flush()
        if include_current:
            executor._register_task(replacement)
            executor.event_buffer[executor.get_task_key(replacement)] = State.RUNNING, "current_worker"
        executor.event_buffer[retired_key] = event_state, "retired_worker"
        runner = SchedulerJobRunner(Job(), executors=[executor])

        runner._process_executor_events(executor=executor, session=session)
        session.flush()
        session.refresh(ti)
        session.refresh(replacement)

        assert (ti.id, ti.try_number, ti.state, ti.working_set) == (retired_id, 1, State.FAILED, None)
        assert replacement.state == State.QUEUED
        assert replacement.try_number == 2
        assert replacement.external_executor_id == ("current_worker" if include_current else "replacement")
        assert any(
            "Received executor event" in record.message
            and str(retired_id) in record.message
            and str(retired_coordinates) in record.message
            for record in caplog.records
        )
        assert any(
            "Discarding executor event" in record.message
            and str(retired_id) in record.message
            and str(retired_coordinates) in record.message
            for record in caplog.records
        )
        if include_current:
            assert not any(
                "Discarding executor event" in record.message and str(replacement.id) in record.message
                for record in caplog.records
            )

    def test_executor_event_with_nonprocessable_state_is_not_queried(
        self, dag_maker, session, mocker, caplog
    ):
        with dag_maker(dag_id="nonprocessable_executor_event"):
            EmptyOperator(task_id="task")
        ti = dag_maker.create_dagrun().get_task_instance("task", session=session)
        executor = MockExecutor(do_update=False)
        executor._register_task(ti)
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.UP_FOR_RETRY, None
        scalars = mocker.patch.object(session, "scalars", autospec=True)
        runner = SchedulerJobRunner(Job(), executors=[executor])

        runner._process_executor_events(executor=executor, session=session)

        assert any(
            "Received executor event" in record.message
            and str(ti.id) in record.message
            and str(ti.key) in record.message
            for record in caplog.records
        )
        assert not any("Discarding executor event" in record.message for record in caplog.records)
        scalars.assert_not_called()

    @pytest.mark.parametrize("ti_fate", ["live", "missing", "archived"])
    def test_executor_event_for_unreturned_task_instance_is_requeued_only_when_live(
        self, dag_maker, session, mocker, caplog, ti_fate
    ):
        with dag_maker(dag_id="unreturned_executor_event"):
            EmptyOperator(task_id="task")
        ti = dag_maker.create_dagrun().get_task_instance("task", session=session)
        ti.state = State.RUNNING
        session.commit()
        ti_id = ti.id
        key = TaskInstanceUuid(ti_id)
        executor = MockExecutor(do_update=False)
        executor.event_buffer[key] = State.RUNNING, "external-id"
        runner = SchedulerJobRunner(Job(), executors=[executor])
        real_scalars = session.scalars

        def skip_locked_row(*args, **kwargs):
            if scalars.call_count > 1:
                return real_scalars(*args, **kwargs)
            match ti_fate:
                case "missing":
                    session.execute(delete(TaskInstance).where(TaskInstance.id == ti_id))
                case "archived":
                    session.execute(
                        update(TaskInstance).where(TaskInstance.id == ti_id).values(working_set=None)
                    )
            return iter(())

        scalars = mocker.patch.object(session, "scalars", autospec=True, side_effect=skip_locked_row)

        returned = runner._process_executor_events(executor=executor, session=session)

        discarded = any("Discarding executor event" in record.message for record in caplog.records)
        if ti_fate == "live":
            assert returned == 0
            assert executor.event_buffer == {key: (State.RUNNING, "external-id")}
            assert not discarded

            runner._process_executor_events(executor=executor, session=session)

            assert not executor.event_buffer
            assert ti.external_executor_id == "external-id"
        else:
            assert not executor.event_buffer
            assert discarded

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events_with_no_callback(self, mock_get_backend, mock_task_callback, dag_maker):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events_with_no_callback"
        task_id = "test_task"
        run_id = "test_run"

        mock_stats.incr.reset_mock()
        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock(spec=TaskCallbackRequest)
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task1 = EmptyOperator(task_id=task_id, retries=1)
        ti1 = dag_maker.create_dagrun(
            run_id=run_id, logical_date=DEFAULT_DATE + timedelta(hours=1)
        ).get_task_instance(task1.task_id)

        mock_stats.incr.reset_mock()

        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock()
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        ti1.state = State.QUEUED
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.FAILED, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.FAILED
        successor = ti1.dag_run.get_task_instance(task1.task_id, session=session)
        assert successor.id != ti1.id
        assert successor.state == State.UP_FOR_RETRY
        self.job_runner.executor.callback_sink.send.assert_not_called()

        # ti in success state
        session.execute(
            update(TaskInstance)
            .where(TaskInstance.id == ti1.id)
            .values(state=State.SUCCESS)
            .execution_options(include_all_attempts=True)
        )
        session.commit()
        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.SUCCESS
        self.job_runner.executor.callback_sink.send.assert_not_called()
        mock_stats.incr.assert_has_calls(
            [
                mock.call(
                    "scheduler.tasks.killed_externally",
                    tags={"dag_id": dag_id, "task_id": task_id},
                ),
                mock.call(
                    "operator_failures_EmptyOperator",
                    tags={"dag_id": dag_id, "task_id": task_id, "run_type": "manual"},
                ),
                mock.call("ti_failures", tags={"dag_id": dag_id, "task_id": task_id, "run_type": "manual"}),
            ],
            any_order=True,
        )

    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_enqueue_executor_callbacks_only_selects_pending_state(self, dag_maker, session):
        def test_callback():
            pass

        def create_callback_in_state(state: CallbackState):
            callback = Deadline(
                deadline_time=timezone.utcnow(),
                callback=SyncCallback(test_callback),
                dagrun_id=dag_run.id,
                deadline_alert_id=None,
            ).callback
            callback.state = state
            callback.data["dag_run_id"] = dag_run.id
            callback.data["dag_id"] = dag_run.dag_id
            return callback

        with dag_maker(dag_id="test_callback_states"):
            pass
        dag_run = dag_maker.create_dagrun()

        scheduled_callback = create_callback_in_state(CallbackState.SCHEDULED)
        pending_callback = create_callback_in_state(CallbackState.PENDING)
        queued_callback = create_callback_in_state(CallbackState.QUEUED)
        running_callback = create_callback_in_state(CallbackState.RUNNING)
        session.add_all([scheduled_callback, pending_callback, queued_callback, running_callback])
        session.flush()

        scheduler_job = Job()
        scheduler_job.id = 42
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Verify initial state before calling _enqueue_executor_callbacks
        assert session.get(ExecutorCallback, pending_callback.id).state == CallbackState.PENDING

        self.job_runner._enqueue_executor_callbacks(session)
        # PENDING should progress to QUEUED after _enqueue_executor_callbacks
        assert session.get(ExecutorCallback, pending_callback.id).state == CallbackState.QUEUED
        assert pending_callback.queued_at == DEFAULT_DATE
        assert pending_callback.queued_by_job_id == 42

        # Other callbacks should remain in their original states
        assert session.get(ExecutorCallback, scheduled_callback.id).state == CallbackState.SCHEDULED
        assert session.get(ExecutorCallback, queued_callback.id).state == CallbackState.QUEUED
        assert session.get(ExecutorCallback, running_callback.id).state == CallbackState.RUNNING
        assert scheduled_callback.queued_at is None
        assert running_callback.queued_by_job_id is None

    @staticmethod
    def _create_executor_callback(dag_run, *, state, queued_at, queued_by_job_id):
        def test_callback():
            pass

        callback = Deadline(
            deadline_time=timezone.utcnow(),
            callback=SyncCallback(test_callback),
            dagrun_id=dag_run.id,
            deadline_alert_id=None,
        ).callback
        callback.state = state
        callback.queued_at = queued_at
        callback.queued_by_job_id = queued_by_job_id
        callback.data["dag_id"] = dag_run.dag_id
        return callback

    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_get_callbacks_stuck_in_queued(self, dag_maker, session):
        with dag_maker(dag_id="test_stuck_callbacks"):
            pass
        dag_run = dag_maker.create_dagrun()

        timeout = timedelta(seconds=300)
        old = timezone.utcnow() - timeout - timedelta(seconds=1)
        create = functools.partial(self._create_executor_callback, dag_run)
        stuck = create(state=CallbackState.QUEUED, queued_at=old, queued_by_job_id=42)
        not_yet_timed_out = create(
            state=CallbackState.QUEUED, queued_at=timezone.utcnow() - timeout, queued_by_job_id=42
        )
        other_scheduler = create(state=CallbackState.QUEUED, queued_at=old, queued_by_job_id=43)
        running = create(state=CallbackState.RUNNING, queued_at=old, queued_by_job_id=42)
        session.add_all([stuck, not_yet_timed_out, other_scheduler, running])
        session.flush()

        scheduler_job = Job()
        scheduler_job.id = 42
        job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=0)
        job_runner._task_queued_timeout = 300

        assert list(job_runner._get_callbacks_stuck_in_queued(session)) == [stuck]

    @pytest.mark.parametrize(
        ("db_state", "revoke_side_effect", "expected_state", "expected_output", "expect_revoke"),
        [
            pytest.param(
                CallbackState.QUEUED,
                None,
                CallbackState.FAILED,
                "Callback was in queued state for longer than 300 seconds",
                True,
                id="revoked",
            ),
            pytest.param(
                CallbackState.QUEUED,
                NotImplementedError,
                CallbackState.QUEUED,
                None,
                True,
                id="executor_cannot_revoke",
            ),
            pytest.param(
                CallbackState.RUNNING, None, CallbackState.RUNNING, None, False, id="started_running"
            ),
        ],
    )
    @time_machine.travel(DEFAULT_DATE, tick=False)
    @mock.patch.object(SchedulerJobRunner, "_get_callbacks_stuck_in_queued", autospec=True)
    def test_handle_callbacks_stuck_in_queued(
        self,
        mock_get_callbacks_stuck_in_queued,
        dag_maker,
        session,
        mock_executors,
        db_state,
        revoke_side_effect,
        expected_state,
        expected_output,
        expect_revoke,
    ):
        with dag_maker(dag_id="test_stuck_callbacks"):
            pass
        dag_run = dag_maker.create_dagrun()
        stuck = self._create_executor_callback(
            dag_run,
            state=db_state,
            queued_at=timezone.utcnow() - timedelta(seconds=301),
            queued_by_job_id=42,
        )
        session.add(stuck)
        session.flush()
        # The row is selected as QUEUED and the supervisor starts it before the handler writes.
        mock_get_callbacks_stuck_in_queued.return_value = [stuck]
        mock_executors[0].revoke_workload.side_effect = revoke_side_effect

        scheduler_job = Job()
        scheduler_job.id = 42
        job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=0, executors=mock_executors)
        job_runner._task_queued_timeout = 300
        job_runner._handle_callbacks_stuck_in_queued(session=session)

        if expect_revoke:
            mock_executors[0].revoke_workload.assert_called_once_with(stuck)
        else:
            mock_executors[0].revoke_workload.assert_not_called()
        session.refresh(stuck)
        assert stuck.state == expected_state
        assert stuck.output == expected_output

    @pytest.mark.parametrize(
        ("db_state", "event_state", "event_info", "expected_state", "expected_output"),
        [
            pytest.param(
                CallbackState.RUNNING,
                CallbackState.SUCCESS,
                None,
                CallbackState.SUCCESS,
                PRIOR_OUTPUT,
                id="running-advances-on-success",
            ),
            pytest.param(
                CallbackState.QUEUED,
                CallbackState.FAILED,
                "worker died",
                CallbackState.FAILED,
                "worker died",
                id="queued-advances-when-the-supervisor-never-reported",
            ),
            pytest.param(
                CallbackState.SUCCESS,
                CallbackState.FAILED,
                "worker died",
                CallbackState.SUCCESS,
                PRIOR_OUTPUT,
                id="terminal-row-keeps-its-state-and-output",
            ),
            pytest.param(
                CallbackState.SCHEDULED,
                CallbackState.FAILED,
                "worker died",
                CallbackState.SCHEDULED,
                PRIOR_OUTPUT,
                id="never-enqueued-row-is-left-alone",
            ),
        ],
    )
    def test_process_executor_events_only_advances_callbacks_still_in_flight(
        self, dag_maker, session, db_state, event_state, event_info, expected_state, expected_output
    ):
        """
        The executor event is a fallback behind PATCH /callbacks/{id}/state.

        Both write terminal callback state, so the first writer wins: once a row is terminal, a
        later executor event must not replace the outcome the supervisor reported, nor its output.
        """

        def test_callback():
            pass

        with dag_maker(dag_id="test_callback_forward_only"):
            pass
        dag_run = dag_maker.create_dagrun()

        callback = Deadline(
            deadline_time=timezone.utcnow(),
            callback=SyncCallback(test_callback),
            dagrun_id=dag_run.id,
            deadline_alert_id=None,
        ).callback
        callback.state = db_state
        callback.output = PRIOR_OUTPUT
        callback.data["dag_run_id"] = dag_run.id
        callback.data["dag_id"] = dag_run.dag_id
        session.add(callback)
        session.flush()

        executor = MockExecutor(do_update=False)
        self.job_runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.event_buffer[CallbackKey(str(callback.id))] = event_state, event_info

        self.job_runner._process_executor_events(executor=executor, session=session)

        # Flush before expiring: the scheduler must not commit, so an unflushed change would be
        # discarded by expire_all() and every case would read as "not advanced".
        session.flush()
        session.expire_all()
        stored = session.get(ExecutorCallback, callback.id)
        assert stored.state == expected_state
        assert stored.output == expected_output

    def test_process_executor_events_does_not_overwrite_a_concurrent_terminal_report(
        self, dag_maker, session
    ):
        """
        The supervisor can report through the API between the scheduler's read and its write.

        The in-flight check reads an ORM snapshot, so it cannot see that. Here the row is moved to
        SUCCESS behind the session's back, leaving the snapshot saying RUNNING while the database
        says otherwise -- the same divergence a committed `PATCH /callbacks/{id}/state` produces,
        and the reason the write itself has to carry the in-flight predicate.
        """

        def test_callback():
            pass

        with dag_maker(dag_id="test_callback_concurrent_report"):
            pass
        dag_run = dag_maker.create_dagrun()

        callback = Deadline(
            deadline_time=timezone.utcnow(),
            callback=SyncCallback(test_callback),
            dagrun_id=dag_run.id,
            deadline_alert_id=None,
        ).callback
        callback.state = CallbackState.RUNNING
        callback.data["dag_run_id"] = dag_run.id
        callback.data["dag_id"] = dag_run.dag_id
        session.add(callback)
        session.flush()

        session.execute(
            update(Callback)
            .where(Callback.id == callback.id)
            .values(state=CallbackState.SUCCESS, output=PRIOR_OUTPUT)
            .execution_options(synchronize_session=False)
        )
        assert callback.state == CallbackState.RUNNING, "snapshot must still be stale"

        executor = MockExecutor(do_update=False)
        self.job_runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.event_buffer[CallbackKey(str(callback.id))] = CallbackState.FAILED, "worker died"

        self.job_runner._process_executor_events(executor=executor, session=session)

        session.flush()
        session.expire_all()
        stored = session.get(ExecutorCallback, callback.id)
        assert stored.state == CallbackState.SUCCESS
        assert stored.output == PRIOR_OUTPUT

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events_with_callback(
        self, mock_get_backend, mock_task_callback, dag_maker, session
    ):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events_with_callback"
        task_id_1 = "dummy_task"

        with dag_maker(dag_id=dag_id, fileloc="/test_path1/") as dag:
            EmptyOperator(task_id=task_id_1, on_failure_callback=lambda x: print("hi"))
        dr = dag_maker.create_dagrun()
        ti1 = dr.task_instances[0]

        mock_stats.incr.reset_mock()

        task_callback = mock.MagicMock()
        mock_task_callback.return_value = task_callback
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti1.state = State.QUEUED
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.FAILED, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db()
        assert ti1.state == State.FAILED
        mock_task_callback.assert_called_once_with(
            filepath=dag.relative_fileloc,
            ti=mock.ANY,
            bundle_name="dag_maker",
            bundle_version=None,
            version_data=None,
            msg=f"Executor {executor} reported that the task instance "
            f"<TaskInstance: test_process_executor_events_with_callback.dummy_task test [queued] ti_id={ti1.id}> "
            "finished with state failed, but the task instance's state attribute is queued. "
            "Learn more: https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#task-state-changed-externally",
            context_from_server=mock.ANY,
            task_callback_type=TaskInstanceState.FAILED,
        )
        self.job_runner.executor.callback_sink.send.assert_called_once_with(task_callback)
        self.job_runner.executor.callback_sink.reset_mock()
        mock_stats.incr.assert_any_call(
            "scheduler.tasks.killed_externally",
            tags={
                "dag_id": "test_process_executor_events_with_callback",
                "task_id": "dummy_task",
            },
        )

    @pytest.mark.parametrize(
        "callback_kwargs",
        [
            pytest.param({"on_failure_callback": lambda context: None}, id="on_failure_callback"),
            pytest.param({"email": "test@example.com"}, id="email"),
        ],
    )
    def test_process_executor_events_callback_for_running_ti_with_retries_moves_it_to_retry(
        self, callback_kwargs, dag_maker, session
    ):
        """Sending the callback must not close the session and detach the TI before its retry is set up."""
        with dag_maker(dag_id="executor_event_running_ti_with_retries", fileloc="/test_path1/"):
            EmptyOperator(task_id="task", retries=1, **callback_kwargs)
        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        executor = MockExecutor(do_update=False)
        executor.callback_sink = DatabaseCallbackSink()
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        ti.state = State.RUNNING
        ti.try_number = 1
        ti.queued_by_job_id = scheduler_job.id
        session.merge(ti)
        session.commit()
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.SUCCESS, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        session.commit()

        session.expire_all()
        assert _attempt_states(ti, session) == [
            (1, State.FAILED, None),
            (2, State.UP_FOR_RETRY, True),
        ]
        assert session.scalar(select(func.count()).select_from(DbCallbackRequest)) == 1

    def test_process_executor_events_dag_lookup_failure_keeps_session_for_rest_of_batch(
        self, dag_maker, session
    ):
        """A failed Dag lookup must not close the session and detach the rest of the batch."""
        with dag_maker(dag_id="executor_event_dag_lookup_failure"):
            EmptyOperator(task_id="first", retries=1)
            EmptyOperator(task_id="second", retries=1)
        dr = dag_maker.create_dagrun()
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        for ti in dr.task_instances:
            ti.state = State.RUNNING
            ti.try_number = 1
            ti.queued_by_job_id = scheduler_job.id
            session.merge(ti)
            executor.event_buffer[TaskInstanceUuid(ti.id)] = State.SUCCESS, None
        session.commit()
        real_get_dag_for_run = self.job_runner.scheduler_dag_bag.get_dag_for_run
        lookup_errors = [AirflowException("Dag lookup failed")]

        def get_dag_for_run(*, dag_run, session):
            if lookup_errors:
                raise lookup_errors.pop()
            return real_get_dag_for_run(dag_run=dag_run, session=session)

        with mock.patch.object(
            self.job_runner.scheduler_dag_bag, "get_dag_for_run", autospec=True, side_effect=get_dag_for_run
        ):
            self.job_runner._process_executor_events(executor=executor, session=session)
        session.commit()

        session.expire_all()
        live_states = sorted(
            session.scalars(select(TaskInstance.state).where(TaskInstance.dag_id == dr.dag_id))
        )
        assert live_states == [State.SUCCESS, State.UP_FOR_RETRY]

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    def test_process_executor_events_callback_for_removed_mapped_task(
        self, mock_task_callback, dag_maker, session
    ):
        dag_id = "executor_event_removed_mapped"
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/", serialized=True):
            BashOperator.partial(
                task_id="mapped", bash_command="true", on_failure_callback=lambda x: print("hi")
            ).expand(env=[{"a": "1"}, {"a": "2"}])
        dr = dag_maker.create_dagrun()
        ti = next(ti for ti in dr.task_instances if ti.region_index == 1)
        ti_id = ti.id
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/", serialized=True):
            EmptyOperator(task_id="other")
        ti.dag_version_id = DagVersion.get_latest_version(dag_id, session=session).id
        ti.state = State.QUEUED
        dr.bundle_version = "pinned-bundle-version"
        session.commit()
        executor = MockExecutor(do_update=False)
        job_runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.event_buffer[TaskInstanceUuid(ti_id)] = State.FAILED, None

        job_runner._process_executor_events(executor=executor, session=session)

        session.expire_all()
        assert session.get(TaskInstance, ti_id).state == State.FAILED
        assert mock_task_callback.call_args.kwargs["ti"].map_index == 1

    @pytest.mark.parametrize("warm", [False, True], ids=["cold_dag_bag", "warm_dag_bag"])
    def test_process_executor_events_names_a_mapped_task_by_its_map_index(
        self, dag_maker, session, caplog, warm
    ):
        with dag_maker(dag_id="executor_event_mapped_log", fileloc="/test_path1/", serialized=True):
            BashOperator.partial(task_id="mapped", bash_command="true").expand(
                env=[{"n": str(n)} for n in range(5)]
            )
        tis = list(dag_maker.create_dagrun().task_instances)
        for ti in tis:
            ti.state = State.RUNNING
        ids = [ti.id for ti in tis]
        version_id = tis[0].dag_version_id
        session.commit()
        session.expunge_all()
        executor = MockExecutor(do_update=False)
        job_runner = SchedulerJobRunner(Job(), executors=[executor])
        for ti_id in ids:
            executor.event_buffer[TaskInstanceUuid(ti_id)] = State.SUCCESS, None
        job_runner.scheduler_dag_bag._dags.clear()
        if warm:
            job_runner.scheduler_dag_bag.get_dag(version_id, session=session)
            session.expunge_all()

        with (
            caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"),
            capture_orm_selects("serialized_dag") as dag_selects,
        ):
            job_runner._process_executor_events(executor=executor, session=session)

        finished = [m for m in caplog.messages if m.startswith("TaskInstance Finished:")]
        assert {m.split("map_index=")[1].split(",")[0] for m in finished} == {"0", "1", "2", "3", "4"}
        assert all("region_id" not in m for m in finished)
        # Naming the tasks must not load the Dag again for each instance of the run.
        assert len(dag_selects) <= (0 if warm else 1)

    @pytest.mark.parametrize(
        ("ti_state", "event_state"),
        [
            (State.SUCCESS, State.SUCCESS),
            (State.FAILED, State.FAILED),
            (State.UP_FOR_RETRY, State.FAILED),
            (State.SKIPPED, State.RESTARTING),
            # The worker exits with success once the task defers.
            (State.DEFERRED, State.SUCCESS),
        ],
    )
    def test_process_executor_events_logs_finished_task_instances_from_columns(
        self, dag_maker, session, caplog, ti_state, event_state
    ):
        with dag_maker(dag_id="executor_event_finished", serialized=True):
            for i in range(3):
                EmptyOperator(task_id=f"t{i}")
        tis = dag_maker.create_dagrun().task_instances
        for ti in tis:
            ti.state = ti_state
        ids = [ti.id for ti in tis]
        tries = {str(ti.id): (ti.try_number, ti.max_tries) for ti in tis}
        session.commit()
        session.expunge_all()
        executor = MockExecutor(do_update=False)
        job_runner = SchedulerJobRunner(Job(), executors=[executor])
        for ti_id in ids:
            executor.event_buffer[TaskInstanceUuid(ti_id)] = event_state, None

        with (
            caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"),
            track_loaded_task_instances() as loaded,
            assert_queries_count(1, session=session),
        ):
            assert job_runner._process_executor_events(executor=executor, session=session) == 0

        assert loaded == []
        assert executor.event_buffer == {}
        finished = {
            message.split("ti_id=")[1].split(",")[0]: message
            for message in caplog.messages
            if message.startswith("TaskInstance Finished:")
        }
        assert finished.keys() == {str(ti_id) for ti_id in ids}
        for ti_id, message in finished.items():
            assert f", map_index=-1, ti_id={ti_id}," in message
            assert f", state={ti_state}, executor={executor}, executor_state={event_state}," in message
            try_number, max_tries = tries[ti_id]
            assert f", try_number={try_number}, max_tries={max_tries}," in message
        assert set(session.scalars(select(TaskInstance.state).where(TaskInstance.id.in_(ids)))) == {ti_state}

    def test_process_executor_events_loads_only_task_instances_an_event_may_change(self, dag_maker, session):
        with dag_maker(dag_id="executor_event_mixed", serialized=True):
            EmptyOperator(task_id="done")
            EmptyOperator(task_id="queued")
            EmptyOperator(task_id="late_start")
            BashOperator.partial(task_id="mapped", bash_command="true").expand(env=[{"n": "0"}])
        dr = dag_maker.create_dagrun()
        tis = {ti.task_id: ti for ti in dr.task_instances}
        tis["done"].state = State.SUCCESS
        tis["queued"].state = State.QUEUED
        # A late "started" event still records the external executor id.
        tis["late_start"].state = State.SUCCESS
        tis["mapped"].state = State.SUCCESS
        ids = {task_id: ti.id for task_id, ti in tis.items()}
        session.commit()
        session.expunge_all()
        executor = MockExecutor(do_update=False)
        job_runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.event_buffer[TaskInstanceUuid(ids["done"])] = State.SUCCESS, None
        executor.event_buffer[TaskInstanceUuid(ids["queued"])] = State.FAILED, None
        executor.event_buffer[TaskInstanceUuid(ids["late_start"])] = State.RUNNING, "external-id"
        executor.event_buffer[TaskInstanceUuid(ids["mapped"])] = State.SUCCESS, None

        with track_loaded_task_instances() as loaded:
            job_runner._process_executor_events(executor=executor, session=session)
            session.flush()

        # The mapped instance is loaded because its log line names it from its task definition.
        assert set(loaded) == {ids["queued"], ids["late_start"], ids["mapped"]}
        assert executor.event_buffer == {}
        session.expunge_all()
        current = {
            ti.task_id: ti
            for ti in session.scalars(select(TaskInstance).where(TaskInstance.run_id == dr.run_id))
        }
        assert current["done"].state == State.SUCCESS
        assert current["queued"].state == State.FAILED
        assert current["late_start"].external_executor_id == "external-id"
        assert current["mapped"].state == State.SUCCESS

    @pytest.mark.parametrize(
        ("event_state", "ti_state", "region_id", "expected"),
        [
            pytest.param(State.SUCCESS, State.SUCCESS, SENTINEL_REGION_ID, True, id="finished"),
            pytest.param(State.FAILED, State.UP_FOR_RETRY, SENTINEL_REGION_ID, True, id="retry"),
            pytest.param(State.SUCCESS, State.DEFERRED, SENTINEL_REGION_ID, True, id="deferred"),
            pytest.param(State.SUCCESS, State.UP_FOR_RESCHEDULE, SENTINEL_REGION_ID, True, id="rescheduled"),
            pytest.param(State.QUEUED, State.SUCCESS, SENTINEL_REGION_ID, False, id="queued-event"),
            pytest.param(State.RUNNING, State.SUCCESS, SENTINEL_REGION_ID, False, id="running-event"),
            pytest.param(State.SUCCESS, State.SCHEDULED, SENTINEL_REGION_ID, False, id="scheduled-ti"),
            pytest.param(State.SUCCESS, State.QUEUED, SENTINEL_REGION_ID, False, id="queued-ti"),
            pytest.param(State.FAILED, State.RUNNING, SENTINEL_REGION_ID, False, id="running-ti"),
            pytest.param(State.SUCCESS, State.RESTARTING, SENTINEL_REGION_ID, False, id="restarting-ti"),
            pytest.param(State.SUCCESS, State.SUCCESS, uuid4(), False, id="regional-ti"),
        ],
    )
    def test_is_event_only_logged(self, event_state, ti_state, region_id, expected):
        row = SimpleNamespace(state=ti_state, region_id=region_id)

        assert SchedulerJobRunner._is_event_only_logged(event_state, row) is expected

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.parametrize(
        ("committed_state", "concurrent_state", "consumed_while_locked"),
        [
            pytest.param(State.SUCCESS, State.SUCCESS, True, id="finished"),
            pytest.param(State.QUEUED, State.SUCCESS, False, id="finishing"),
            # The trigger fired: the event is the success of the worker exiting after defer().
            pytest.param(State.DEFERRED, State.SCHEDULED, True, id="deferred-to-scheduled"),
            pytest.param(State.DEFERRED, State.QUEUED, True, id="deferred-to-queued"),
            # The event is the success of the earlier sensor run, which must not fail the next poke.
            pytest.param(State.UP_FOR_RESCHEDULE, State.SCHEDULED, True, id="rescheduled-to-scheduled"),
        ],
    )
    def test_process_executor_events_with_task_instance_locked_elsewhere(
        self, dag_maker, session, committed_state, concurrent_state, consumed_while_locked
    ):
        with dag_maker(dag_id="executor_event_locked_elsewhere", serialized=True):
            EmptyOperator(task_id="t")
        ti = dag_maker.create_dagrun().task_instances[0]
        ti.state = committed_state
        session.commit()
        ti_id = ti.id
        key = TaskInstanceUuid(ti_id)
        executor = MockExecutor(do_update=False)
        job_runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.event_buffer[key] = State.SUCCESS, None
        mysql = get_dialect_name(session) == "mysql"

        with create_session(scoped=False) as other_session:
            # Another transaction, such as the worker reporting its state, holds the row lock and has not
            # committed its write yet.
            other_session.execute(
                update(TaskInstance).where(TaskInstance.id == ti_id).values(state=concurrent_state)
            )
            # A wait would raise a lock error after a second instead of blocking the test.
            if mysql:
                session.execute(text("SET SESSION innodb_lock_wait_timeout = 1"))
            else:
                session.execute(text("SET LOCAL lock_timeout = '1s'"))
            try:
                job_runner._process_executor_events(executor=executor, session=session)
            finally:
                if mysql:
                    session.execute(text("SET SESSION innodb_lock_wait_timeout = DEFAULT"))
                session.rollback()
            if consumed_while_locked:
                # The committed state already makes the event a log line, so it is consumed without the lock.
                assert executor.event_buffer == {}
            else:
                # An event that may fail the task instance goes back to the executor for the next loop
                # instead of acting on the committed state.
                assert executor.event_buffer == {key: (State.SUCCESS, None)}
            other_session.commit()

        job_runner._process_executor_events(executor=executor, session=session)
        session.commit()

        assert executor.event_buffer == {}
        assert session.scalar(select(TaskInstance.state).where(TaskInstance.id == ti_id)) == concurrent_state

    def test_process_executor_events_drains_connection_test_events(self, dag_maker, session):
        """Connection-test events in the event_buffer are drained without being treated as callbacks."""
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ct_key = ConnectionTestKey(id=str(uuid4()))
        executor.event_buffer[ct_key] = (ConnectionTestState.SUCCESS, None)

        with mock.patch.object(session, "get", wraps=session.get) as spy_get:
            self.job_runner._process_executor_events(executor=executor, session=session)
            callback_lookups = [c for c in spy_get.call_args_list if c.args and c.args[0] is Callback]
            assert callback_lookups == []

    @pytest.mark.parametrize("key", ["not-a-workload-key", uuid4()])
    def test_process_executor_events_raises_on_unknown_key_type(self, session, key):
        """An unrecognised key must fail loudly, matching run_workload and state_class_for_key."""
        executor = MockExecutor(do_update=False)
        self.job_runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.event_buffer[key] = (TaskInstanceState.SUCCESS, None)

        with pytest.raises(TypeError, match="Unknown workload key type in event buffer"):
            self.job_runner._process_executor_events(executor=executor, session=session)

    @pytest.mark.parametrize("retries", [0, 2])
    def test_missing_gate_definition_executor_success_uses_failure_policy(
        self, dag_maker, session, mocker, retries
    ):
        @task_group
        def body():
            EmptyOperator(task_id="terminal")

        with dag_maker(serialized=True, default_args={"retries": retries}, session=session):
            loop = create_loop(body, max_iterations=3)
        dr = dag_maker.create_dagrun()
        gate = next(ti for ti in dr.task_instances if ti.task_id == loop.gate_task_id)
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        mocker.patch.object(runner.scheduler_dag_bag, "get_dag_for_run", autospec=True, return_value=None)
        gate.state = State.RUNNING
        gate.try_number = 1
        gate.queued_by_job_id = scheduler_job.id
        session.commit()
        original_id = gate.id
        callback = mocker.patch.object(executor, "send_callback", autospec=True)
        executor.event_buffer[TaskInstanceUuid(gate.id)] = State.SUCCESS, None

        runner._process_executor_events(executor=executor, session=session)

        gate = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.run_id == dr.run_id,
                TaskInstance.task_id == loop.gate_task_id,
                TaskInstance.working_set.is_(True),
            )
        )
        assert gate.state == (State.UP_FOR_RETRY if retries else State.FAILED)
        assert (gate.id != original_id) is bool(retries)
        callback.assert_not_called()
        if retries:
            archived = session.scalar(
                select(TaskInstance)
                .where(TaskInstance.id == original_id)
                .execution_options(include_all_attempts=True)
            )
            assert archived.working_set is None
        assert len(dr.get_task_instances(session=session)) == 2

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_event_missing_dag(
        self, mock_get_backend, mock_task_callback, dag_maker, caplog
    ):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events_with_callback"
        task_id_1 = "dummy_task"

        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task1 = EmptyOperator(task_id=task_id_1, on_failure_callback=lambda x: print("hi"))
        ti1 = dag_maker.create_dagrun().get_task_instance(task1.task_id)

        mock_stats.incr.reset_mock()

        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock()
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        self.job_runner.scheduler_dag_bag = mock.MagicMock()
        self.job_runner.scheduler_dag_bag.get_dag_for_run.side_effect = Exception("failed")

        session = settings.Session()

        ti1.state = State.QUEUED
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.FAILED, None
        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db()
        assert ti1.state == State.FAILED

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events_ti_requeued(
        self, mock_get_backend, mock_task_callback, dag_maker, caplog
    ):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events_ti_requeued"
        task_id_1 = "dummy_task"

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task1 = EmptyOperator(task_id=task_id_1)
        ti1 = dag_maker.create_dagrun().get_task_instance(task1.task_id)

        mock_stats.incr.reset_mock()

        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock()
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        # ti is queued with another try number - do not fail it
        ti1.state = State.QUEUED
        ti1.queued_by_job_id = scheduler_job.id
        ti1.try_number = 2
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(uuid4())] = State.SUCCESS, None

        with caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"):
            self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.QUEUED
        self.job_runner.executor.callback_sink.send.assert_not_called()

        # ti is queued by another scheduler - do not fail it
        ti1.state = State.QUEUED
        ti1.queued_by_job_id = scheduler_job.id - 1
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.QUEUED
        self.job_runner.executor.callback_sink.send.assert_not_called()

        # ti is queued by this scheduler but it is handed back to the executor - do not fail it
        ti1.state = State.QUEUED
        ti1.queued_by_job_id = 1
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None
        executor.has_task = mock.MagicMock(return_value=True)

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.QUEUED
        self.job_runner.executor.callback_sink.send.assert_not_called()
        # Only the processed-events counter should have fired across all three sub-tests;
        # no killed_externally mismatch metric should appear.
        assert all(c.args[0] == "scheduler.executor_events.processed" for c in mock_stats.incr.call_args_list)

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events_stale_success_when_scheduled_after_defer(
        self, mock_get_backend, mock_task_callback, dag_maker
    ):
        """
        Trigger moved TI to scheduled (resume after defer) before executor success from defer exit arrived.

        Regression for https://github.com/apache/airflow/issues/66374 — must not treat as state mismatch.
        """
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events_stale_success_scheduled_after_defer"
        task_id_1 = "dummy_task"

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task1 = EmptyOperator(task_id=task_id_1)
        ti1 = dag_maker.create_dagrun().get_task_instance(task1.task_id)

        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock()
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti1.state = State.SCHEDULED
        ti1.next_method = "execute_callback"
        ti1.queued_by_job_id = scheduler_job.id
        ti1.try_number = 1
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None
        executor.has_task = mock.MagicMock(return_value=False)
        mock_stats.incr.reset_mock()

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.SCHEDULED
        self.job_runner.executor.callback_sink.send.assert_not_called()
        # Stale success from defer exit must not trigger a mismatch metric —
        # only the standard processed-events counter should fire.
        mock_stats.incr.assert_called_once_with("scheduler.executor_events.processed", count=1)

        # Without next_method, scheduled + stale success is still a mismatch (e.g. external kill).
        ti1.next_method = None
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None
        mock_stats.incr.reset_mock()

        self.job_runner._process_executor_events(executor=executor, session=session)
        mock_stats.incr.assert_any_call(
            "scheduler.tasks.killed_externally",
            tags={"dag_id": dag_id, "task_id": ti1.task_id},
        )

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events_stale_success_when_queued_after_defer(
        self, mock_get_backend, mock_task_callback, dag_maker
    ):
        """
        Trigger moved TI to queued (resume after defer) before executor success from defer exit arrived.

        Regression for https://github.com/apache/airflow/issues/67287 — must not treat as state mismatch.
        The fix for #66374 (#66431) covered the scheduled-state variant; this covers the queued-state variant.
        """
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        dag_id = "test_process_executor_events_stale_success_queued_after_defer"
        task_id_1 = "dummy_task"

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task1 = EmptyOperator(task_id=task_id_1)
        ti1 = dag_maker.create_dagrun().get_task_instance(task1.task_id)

        executor = MockExecutor(do_update=False)
        task_callback = mock.MagicMock()
        mock_task_callback.return_value = task_callback
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti1.state = State.QUEUED
        ti1.next_method = "execute_callback"
        ti1.queued_by_job_id = scheduler_job.id
        ti1.try_number = 1
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None
        executor.has_task = mock.MagicMock(return_value=False)
        mock_stats.incr.reset_mock()

        self.job_runner._process_executor_events(executor=executor, session=session)
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.QUEUED
        self.job_runner.executor.callback_sink.send.assert_not_called()
        # Stale success from defer exit must not trigger a mismatch metric —
        # only the standard processed-events counter should fire.
        mock_stats.incr.assert_called_once_with("scheduler.executor_events.processed", count=1)

        # Without next_method, queued + stale success is still a mismatch (e.g. external kill).
        ti1.next_method = None
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.SUCCESS, None
        mock_stats.incr.reset_mock()

        self.job_runner._process_executor_events(executor=executor, session=session)
        mock_stats.incr.assert_any_call(
            "scheduler.tasks.killed_externally",
            tags={"dag_id": dag_id, "task_id": ti1.task_id},
        )

    @mock.patch("airflow.jobs.scheduler_job_runner.TaskCallbackRequest")
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_process_executor_events_multiple_try_numbers_keeps_current(
        self, mock_get_backend, mock_task_callback, dag_maker, caplog
    ):
        dag_id = "test_process_executor_events_multiple_try_numbers_warns"
        task_id = "dummy_task"

        session = settings.Session()
        with dag_maker(dag_id=dag_id, fileloc="/test_path1/"):
            task = EmptyOperator(task_id=task_id)
        ti = dag_maker.create_dagrun().get_task_instance(task.task_id)

        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        mock_stats.incr.reset_mock()

        ti.state = State.QUEUED
        ti.try_number = 2
        session.merge(ti)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(uuid4())] = State.RUNNING, "first_executor_id"
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.RUNNING, "second_executor_id"

        with caplog.at_level(logging.INFO, logger="airflow.jobs.scheduler_job_runner"):
            self.job_runner._process_executor_events(executor=executor, session=session)

        session.flush()
        ti.refresh_from_db(session=session)
        assert ti.external_executor_id == "second_executor_id"
        mock_task_callback.assert_not_called()
        # Only the processed-events counter should fire; duplicate try_number events
        # must not trigger any error/mismatch metrics.
        mock_stats.incr.assert_called_once_with("scheduler.executor_events.processed", count=2)

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_process_executor_events_with_asset_events(self, session, dag_maker):
        """
        Test that _process_executor_events handles asset events without DetachedInstanceError.

        Regression test for scheduler crashes when task callbacks are built with
        consumed_asset_events that weren't eager-loaded. Exercises both
        ``AssetEvent.asset`` and ``AssetEvent.source_aliases`` so that missing
        either loader option on the TI query surfaces as a ``DetachedInstanceError``
        when the callback's ``DRDataModel`` is built.
        """
        asset1 = Asset(uri="test://asset1", name="test_asset_executor", group="test_group")
        asset_model = AssetModel(name=asset1.name, uri=asset1.uri, group=asset1.group)
        asset_alias = AssetAliasModel(name="test_alias_executor", group="test_group")
        session.add_all([asset_model, asset_alias])
        session.flush()

        with dag_maker(dag_id="test_executor_events_with_assets", schedule=[asset1], fileloc="/test_path1/"):
            EmptyOperator(task_id="dummy_task", on_failure_callback=lambda ctx: None)

        dag = dag_maker.dag
        sync_dag_to_db(dag)
        DagVersion.get_latest_version(dag.dag_id)

        dr = dag_maker.create_dagrun()

        # Create asset event with an attached source alias so the lazy-loaded
        # AssetEvent.source_aliases relationship is non-empty and must be
        # eager-loaded to survive a detached ORM instance in the callback.
        asset_event = AssetEvent(
            asset_id=asset_model.id,
            source_task_id="upstream_task",
            source_dag_id="upstream_dag",
            source_run_id="upstream_run",
            source_map_index=-1,
        )
        asset_event.source_aliases.append(asset_alias)
        session.add(asset_event)
        session.flush()
        dr.consumed_asset_events.append(asset_event)
        session.add(dr)
        session.flush()

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti1 = dr.get_task_instance("dummy_task")
        ti1.state = State.QUEUED
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.FAILED, None

        # This should not raise DetachedInstanceError
        self.job_runner._process_executor_events(executor=executor, session=session)

        ti1.refresh_from_db(session=session)
        assert ti1.state == State.FAILED

        # Verify callback was created with asset event data including aliases
        self.job_runner.executor.callback_sink.send.assert_called_once()
        callback_request = self.job_runner.executor.callback_sink.send.call_args.args[0]
        assert callback_request.context_from_server is not None
        events = callback_request.context_from_server.dag_run.consumed_asset_events
        assert len(events) == 1
        assert events[0].asset.uri == asset1.uri
        assert [alias.name for alias in events[0].source_aliases] == [asset_alias.name]

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_schedule_dag_run_with_asset_event(self, session: Session, dag_maker: DagMaker):
        """
        Verify that scheduler can build DagRunContext for a timed-out Dag run
        with consumed asset events without raising DetachedInstanceError.
        """
        asset1 = Asset(uri="test://asset1", name="test_asset_executor", group="test_group")
        asset_model = AssetModel(name=asset1.name, uri=asset1.uri, group=asset1.group)
        session.add(asset_model)
        session.flush()

        with dag_maker(
            dag_id="test_executor_events_with_assets",
            schedule=[asset1],
            fileloc="/test_path1/",
            dagrun_timeout=timedelta(minutes=1),
            on_failure_callback=lambda ctx: None,
        ):
            EmptyOperator(task_id="dummy_task")

        dag = dag_maker.dag
        sync_dag_to_db(dag)
        DagVersion.get_latest_version(dag.dag_id)

        # Create Dag run that is guaranteed to time out
        dr = dag_maker.create_dagrun(
            start_date=timezone.utcnow() - timedelta(days=1),
            state=DagRunState.RUNNING,
        )

        # Create asset event and attach to dag run
        asset_event = AssetEvent(
            asset_id=asset_model.id,
            source_task_id="upstream_task",
            source_dag_id="upstream_dag",
            source_run_id="upstream_run",
            source_map_index=-1,
        )
        session.add(asset_event)
        session.flush()
        dr.consumed_asset_events.append(asset_event)
        session.add(dr)
        session.flush()

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti1 = dr.get_task_instance("dummy_task")
        if TYPE_CHECKING:
            assert isinstance(ti1, TaskInstance)
        ti1.state = State.FAILED
        session.merge(ti1)
        session.commit()

        executor.event_buffer[TaskInstanceUuid(ti1.id)] = State.FAILED, None

        callback = self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        assert callback is not None
        assert callback.is_failure_callback
        assert callback.msg == "timed_out"

        context = callback.context_from_server
        assert context is not None

        if TYPE_CHECKING:
            assert isinstance(context.dag_run, DagRun)
        events = context.dag_run.consumed_asset_events
        assert len(events) == 1
        assert events[0].asset is not None
        assert events[0].source_aliases is not None

    def test_execute_task_instances_is_paused_wont_execute(self, session, dag_maker):
        dag_id = "SchedulerJobTest.test_execute_task_instances_is_paused_wont_execute"
        task_id_1 = "dummy_task"

        with dag_maker(dag_id=dag_id, session=session) as dag:
            EmptyOperator(task_id=task_id_1)
        assert isinstance(dag, SerializedDAG)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        dr1 = dag_maker.create_dagrun(run_type=DagRunType.BACKFILL_JOB)
        (ti1,) = dr1.task_instances
        ti1.state = State.SCHEDULED

        _queue_and_enqueue(self.job_runner, session)
        session.flush()
        ti1.refresh_from_db(session=session)
        assert ti1.state == State.SCHEDULED
        session.rollback()

    def test_execute_task_instances_for_draining_dag(self, session, dag_maker):
        with dag_maker(dag_id="test_execute_task_instances_for_draining_dag", session=session) as dag:
            EmptyOperator(task_id="task")
        assert isinstance(dag, SerializedDAG)

        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        (task_instance,) = dag_run.task_instances
        task_instance.state = State.SCHEDULED
        dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        dag_model.set_scheduling_state(DagSchedulingState.DRAINING)
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        _queue_and_enqueue(self.job_runner, session)
        session.flush()

        task_instance.refresh_from_db(session=session)
        assert task_instance.state == State.QUEUED

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_find_and_purge_task_instances_without_heartbeats_with_asset_events(
        self, session, dag_maker, create_dagrun
    ):
        """
        Test that heartbeat purge succeeds when DagRun has consumed_asset_events.

        Regression test for DetachedInstanceError when building TaskCallbackRequest
        with asset event data after session expunge.
        """
        asset1 = Asset(uri="test://asset1", name="test_asset", group="test_group")
        asset_model = AssetModel(name=asset1.name, uri=asset1.uri, group=asset1.group)
        session.add(asset_model)
        session.flush()

        with dag_maker(dag_id="test_heartbeat_with_assets", schedule=[asset1]):
            EmptyOperator(task_id="dummy_task")

        dag = dag_maker.dag
        scheduler_dag = sync_dag_to_db(dag)
        dag_v = DagVersion.get_latest_version(dag.dag_id)

        data_interval = infer_automated_data_interval(scheduler_dag.timetable, DEFAULT_LOGICAL_DATE)
        dag_run = create_dagrun(
            scheduler_dag,
            logical_date=DEFAULT_DATE,
            run_type=DagRunType.SCHEDULED,
            data_interval=data_interval,
        )

        # Create asset alias and event with full relationships
        asset_alias = AssetAliasModel(name="test_alias", group="test_group")
        session.add(asset_alias)
        session.flush()

        asset_event = AssetEvent(
            asset_id=asset_model.id,
            source_task_id="upstream_task",
            source_dag_id="upstream_dag",
            source_run_id="upstream_run",
            source_map_index=-1,
        )
        session.add(asset_event)
        session.flush()

        # Attach alias to event and event to dag run
        asset_event.source_aliases.append(asset_alias)
        dag_run.consumed_asset_events.append(asset_event)
        session.add_all([asset_event, dag_run])
        session.flush()

        executor = MockExecutor()
        scheduler_job = Job()
        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.load_executor") as loader_mock:
            loader_mock.return_value = executor
            self.job_runner = SchedulerJobRunner(job=scheduler_job)

            ti = dag_run.get_task_instance("dummy_task")
            assert ti is not None  # sanity check: dag_maker.create_dagrun created the TI

            ti.state = State.RUNNING
            ti.last_heartbeat_at = timezone.utcnow() - timedelta(minutes=6)
            ti.start_date = timezone.utcnow() - timedelta(minutes=10)
            ti.queued_by_job_id = scheduler_job.id
            ti.dag_version = dag_v
            session.merge(ti)
            session.flush()

            executor.running.add(TaskInstanceUuid(ti.id))

            tis_without_heartbeats = self.job_runner._find_task_instances_without_heartbeats(session=session)
            assert len(tis_without_heartbeats) == 1
            ti_from_query = tis_without_heartbeats[0]
            ti_key = ti_from_query.key

            # Detach all ORM objects to mirror scheduler behaviour after session closes
            session.expunge_all()

            # This should not raise DetachedInstanceError now that eager loads are in place
            self.job_runner._purge_task_instances_without_heartbeats(tis_without_heartbeats, session=session)
            assert ti_key not in executor.running

        executor.callback_sink.send.assert_called_once()
        callback_request = executor.callback_sink.send.call_args.args[0]
        assert callback_request.context_from_server is not None
        assert len(callback_request.context_from_server.dag_run.consumed_asset_events) == 1
        consumed_event = callback_request.context_from_server.dag_run.consumed_asset_events[0]
        assert consumed_event.asset.uri == asset1.uri
        assert len(consumed_event.source_aliases) == 1
        assert consumed_event.source_aliases[0].name == "test_alias"

    # @pytest.mark.usefixtures("mock_executor")
    def test_execute_task_instances_backfill_tasks_will_execute(self, dag_maker):
        """
        Tests that backfill tasks won't get executed.
        """
        dag_id = "SchedulerJobTest.test_execute_task_instances_backfill_tasks_will_execute"
        task_id_1 = "dummy_task"

        with dag_maker(dag_id=dag_id):
            EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[self.null_exec])
        session = settings.Session()

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.BACKFILL_JOB)

        ti1 = dr1.get_task_instance(task_id_1, session=session)
        ti1.state = State.SCHEDULED
        session.merge(ti1)
        session.flush()
        assert dr1.run_type == DagRunType.BACKFILL_JOB

        _queue_and_enqueue(self.job_runner, session)
        session.flush()
        ti1.refresh_from_db()
        assert ti1.state == TaskInstanceState.QUEUED
        session.rollback()

    def test_setup_callback_sink_standalone_dag_processor(self, mock_executors):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        self.job_runner._execute()

        assert isinstance(self.job_runner.executor.callback_sink, DatabaseCallbackSink)

    def test_setup_callback_sink_standalone_dag_processor_multiple_executors(self, mock_executors):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        self.job_runner._execute()

        for executor in self.job_runner.executors:
            assert isinstance(executor.callback_sink, DatabaseCallbackSink)

    def test_executor_start_called(self, mock_executors):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        self.job_runner._execute()

        self.job_runner.executor.start.assert_called_once()
        for executor in self.job_runner.executors:
            executor.start.assert_called_once()

    def test_executor_job_id_assigned(self, mock_executors, configure_testing_dag_bundle):
        with configure_testing_dag_bundle(os.devnull):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
            self.job_runner._execute()

            assert self.job_runner.executor.job_id == scheduler_job.id
            for executor in self.job_runner.executors:
                assert executor.job_id == scheduler_job.id

    def test_executor_heartbeat(self, mock_executors, configure_testing_dag_bundle):
        with configure_testing_dag_bundle(os.devnull):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
            self.job_runner._execute()

            for executor in self.job_runner.executors:
                executor.heartbeat.assert_called_once()

    def test_executor_heartbeat_emits_timer(self, mock_executors, configure_testing_dag_bundle):
        with configure_testing_dag_bundle(os.devnull):
            mock_executors[0].team_name = "team_a"
            mock_executors[1].team_name = None
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
            with patch("airflow.jobs.scheduler_job_runner.stats.timer") as mock_timer:
                self.job_runner._execute()

            heartbeat_calls = [
                timer_call
                for timer_call in mock_timer.call_args_list
                if timer_call.args and timer_call.args[0] == "scheduler.executor_heartbeat_duration"
            ]
            assert len(heartbeat_calls) == len(self.job_runner.executors)
            for executor, timer_call in zip(self.job_runner.executors, heartbeat_calls):
                expected_tags = {"executor": type(executor).__name__}
                if executor.team_name:
                    expected_tags["team_name"] = executor.team_name
                assert timer_call.kwargs.get("tags") == expected_tags

    def test_executor_events_processed(self, mock_executors, configure_testing_dag_bundle):
        with configure_testing_dag_bundle(os.devnull):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
            self.job_runner._execute()

            for executor in self.job_runner.executors:
                executor._drain_events_with_task_ids.assert_called_once()

    @patch("traceback.extract_stack")
    def test_executor_debug_dump(self, patch_traceback_extract_stack, mock_executors):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        self.job_runner._debug_dump(1, mock.MagicMock())

        for executor in self.job_runner.executors:
            executor.debug_dump.assert_called_once()

        patch_traceback_extract_stack.assert_called()

    def test_find_executable_task_instances_backfill(self, dag_maker):
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_backfill"
        task_id_1 = "dummy"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            task1 = EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dr_non_backfill = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr_backfill = dag_maker.create_dagrun_after(
            dr_non_backfill, run_type=DagRunType.BACKFILL_JOB, state=State.RUNNING
        )

        ti_backfill = dr_backfill.get_task_instance(task1.task_id)
        ti_non_backfill = dr_non_backfill.get_task_instance(task1.task_id)

        ti_backfill.state = State.SCHEDULED
        ti_non_backfill.state = State.SCHEDULED

        session.merge(dr_backfill)
        session.merge(ti_backfill)
        session.merge(ti_non_backfill)
        session.flush()

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert len(queued_tis) == 2
        assert {x.key for x in queued_tis} == {ti_non_backfill.key, ti_backfill.key}
        session.rollback()

    def test_executable_task_instances_no_per_ti_queries(self, dag_maker, session):
        """Guard against an N+1 when enqueuing task instances.

        ``ExecuteTask.make()`` reads ``ti.dag_run.created_dag_version.version_data`` to ship the
        run's pinned bundle manifest. ``dag_run`` is eager-joined and ``created_dag_version`` is a
        single batched ``selectin``, so the number of queries in
        ``_select_task_instances_to_queue_or_defer`` must be independent of how many task instances are
        in the batch. If a future change lazy-loads ``dag_run``/``created_dag_version`` per TI, the
        count would scale with the task count and this test fails.
        """
        scheduler_job = Job()
        runner = SchedulerJobRunner(job=scheduler_job)
        self.job_runner = runner

        def _measure(dag_id: str, num_tasks: int) -> int:
            with dag_maker(dag_id=dag_id, max_active_tasks=64, session=session):
                for i in range(num_tasks):
                    EmptyOperator(task_id=f"t{i}")
            dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
            for ti in dr.task_instances:
                ti.state = State.SCHEDULED
            session.flush()
            with count_queries(session=session) as result:
                runner._select_task_instances_to_queue_or_defer(64, make_pool_stats(), set(), session=session)
            session.rollback()
            return sum(result.values())

        one_task = _measure("q_count_one", 1)
        many_tasks = _measure("q_count_many", 10)

        assert one_task == many_tasks, (
            f"query count scaled with task-instance count ({one_task} -> {many_tasks}); "
            "likely a per-TI lazy load (N+1) of dag_run/created_dag_version"
        )

    def test_find_executable_task_instances_mysql_hint_only_applies_to_inner_query(self, dag_maker, session):
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_mysql_hint_only_applies_to_inner_query"
        task_id = "dummy"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            task = EmptyOperator(task_id=task_id)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti = dag_run.get_task_instance(task.task_id)
        ti.state = State.SCHEDULED
        session.merge(ti)
        session.flush()

        captured_queries = []

        def capture_locked_query(query, **kwargs):
            captured_queries.append(query)
            return query

        with mock.patch("airflow.jobs.scheduler_job_runner.with_row_locks", side_effect=capture_locked_query):
            queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

        assert {queued_ti.key for queued_ti in queued_tis} == {ti.key}
        compiled_query = str(captured_queries[0].compile(dialect=mysql.dialect()))
        assert compiled_query.count("USE INDEX (ti_state)") == 1

    def test_acquire_pool_capacity_does_not_count_scheduled_task_instances(self, dag_maker, session):
        with dag_maker(dag_id="pool_capacity_without_scheduled", session=session):
            EmptyOperator(task_id="running", pool="a")
            EmptyOperator(task_id="scheduled", pool="a", pool_slots=2)
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        states = {"running": State.RUNNING, "scheduled": State.SCHEDULED}
        for ti in dr.get_task_instances(session=session):
            ti.state = states[ti.task_id]
        session.add(Pool(pool="a", slots=4, description="a", include_deferred=False))
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job())

        pools, _, _ = self.job_runner._acquire_pool_capacity(32, session=session)

        assert pools["a"]["scheduled"] == 0
        assert pools["a"]["open"] == 3
        assert pools["a"]["running"] == 1

    def test_find_executable_task_instances_pool(self, dag_maker):
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_pool"
        task_id_1 = "dummy"
        task_id_2 = "dummydummy"
        session = settings.Session()
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id_1, pool="a", priority_weight=2)
            EmptyOperator(task_id=task_id_2, pool="b", priority_weight=1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)

        tis = [
            dr1.get_task_instance(task_id_1, session=session),
            dr1.get_task_instance(task_id_2, session=session),
            dr2.get_task_instance(task_id_1, session=session),
            dr2.get_task_instance(task_id_2, session=session),
        ]
        tis.sort(key=lambda ti: ti.key)
        for ti in tis:
            ti.state = State.SCHEDULED
            session.merge(ti)
        pool = Pool(pool="a", slots=1, description="haha", include_deferred=False)
        pool2 = Pool(pool="b", slots=100, description="haha", include_deferred=False)
        session.add(pool)
        session.add(pool2)
        session.flush()

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )
        session.flush()
        assert len(res) == 3
        res_keys = []
        for ti in res:
            res_keys.append(ti.key)
        assert tis[0].key in res_keys
        assert tis[2].key in res_keys
        assert tis[3].key in res_keys
        session.rollback()

    def test_selection_logs_the_candidates_at_debug_level(self, dag_maker, session, caplog):
        with dag_maker(dag_id="selection_logs", session=session):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = State.SCHEDULED
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job())

        with caplog.at_level(logging.DEBUG, logger="airflow.jobs.scheduler_job_runner"):
            queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

        assert len(queued_tis) == 2
        assert {"event": "2 tasks up for execution", "log_level": "info"} in caplog
        assert {"event": re.compile(r"^Tasks up for execution:\n"), "log_level": "debug"} in caplog
        run_counts = re.compile(r"^Dag run .+ has \d+/\d+ running and queued tasks$")
        assert {"event": run_counts, "log_level": "debug"} in caplog
        assert {"event": run_counts, "log_level": "info"} not in caplog

    @pytest.mark.parametrize(
        ("include_deferred", "expected_states_after_second_pass"),
        [
            pytest.param(
                True,
                [TaskInstanceState.DEFERRED, TaskInstanceState.SCHEDULED],
                id="deferred-task-keeps-the-slot",
            ),
            pytest.param(
                False,
                [TaskInstanceState.DEFERRED, TaskInstanceState.DEFERRED],
                id="deferral-releases-the-slot",
            ),
        ],
    )
    def test_find_executable_task_instances_pool_defers_start_from_trigger(
        self, dag_maker, session, include_deferred, expected_states_after_second_pass
    ):
        with dag_maker(dag_id="test_start_from_trigger_pool", session=session):
            for task_id in ("task_1", "task_2"):
                make_start_from_trigger_task(task_id, pool="a")
        self.job_runner = SchedulerJobRunner(job=Job())

        dr = dag_maker.create_dagrun()
        mark_scheduled(dr)
        session.add(Pool(pool="a", slots=1, description="", include_deferred=include_deferred))
        session.flush()

        # The first pass defers one task with the only slot; the second shows whether that task still holds it.
        states_after_each_pass = []
        for _ in range(2):
            pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
            queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                max_tis, pools, starved_pools, session=session
            )
            session.flush()
            assert queued_tis == []
            states_after_each_pass.append(sorted(ti.state for ti in dr.get_task_instances(session=session)))

        assert states_after_each_pass == [
            [TaskInstanceState.DEFERRED, TaskInstanceState.SCHEDULED],
            expected_states_after_second_pass,
        ]

    def test_find_executable_task_instances_queues_start_from_trigger_resumed_by_trigger(
        self, dag_maker, session
    ):
        with dag_maker(dag_id="test_start_from_trigger_resumed", session=session):
            make_start_from_trigger_task("task")
        self.job_runner = SchedulerJobRunner(job=Job())

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        mark_scheduled(dr, [ti])
        ti.next_method = "execute_complete"
        session.flush()

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        assert [queued_ti.key for queued_ti in queued_tis] == [ti.key]

    def test_select_task_instances_to_queue_or_defer_defers_start_from_trigger_within_max_active_tis_per_dag(
        self, dag_maker, session
    ):
        with dag_maker(dag_id="test_start_from_trigger_max_active_tis_per_dag", session=session):
            make_start_from_trigger_task("task", max_active_tis_per_dag=1)
        self.job_runner = SchedulerJobRunner(job=Job())
        dr1 = dag_maker.create_dagrun()
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)
        for dr in (dr1, dr2):
            mark_scheduled(dr, [dr.get_task_instance("task", session=session)])
        session.flush()

        self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        session.flush()
        session.expire_all()

        states = sorted(ti.state for dr in (dr1, dr2) for ti in dr.get_task_instances(session=session))
        assert states == [TaskInstanceState.DEFERRED, TaskInstanceState.SCHEDULED]

    def test_select_task_instances_to_queue_or_defer_defers_start_from_trigger_within_max_active_tis_per_dagrun(
        self, dag_maker, session
    ):
        class StartFromTriggerOperator(MockOperator):
            start_from_trigger = True
            start_trigger_args = StartTriggerArgs(
                trigger_cls="airflow.triggers.testing.SuccessTrigger",
                next_method="execute_complete",
            )

        with dag_maker(dag_id="test_start_from_trigger_max_active_tis_per_dagrun", session=session):
            StartFromTriggerOperator.partial(task_id="task", max_active_tis_per_dagrun=1).expand(arg1=[1, 2])
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        mark_scheduled(dr, dr.get_task_instances(session=session))
        session.flush()

        self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        session.flush()
        session.expire_all()

        assert sorted(ti.state for ti in dr.get_task_instances(session=session)) == [
            TaskInstanceState.DEFERRED,
            TaskInstanceState.SCHEDULED,
        ]

    @pytest.mark.parametrize(
        ("max_tis", "max_start_from_trigger_tis", "expected_queries", "expected_queued", "expected_deferred"),
        [
            pytest.param(1, 1, [(1, False), (1, True)], ["queued"], ["deferred"], id="past-executor-slots"),
            pytest.param(1, 0, [(1, False)], ["queued"], [], id="no-start-from-trigger-budget"),
            pytest.param(0, 1, [(1, True)], [], ["deferred"], id="executors-full"),
        ],
    )
    @mock.patch.object(
        SchedulerJobRunner,
        "_build_schedulable_tis_query",
        autospec=True,
        side_effect=SchedulerJobRunner._build_schedulable_tis_query,
    )
    def test_select_task_instances_to_queue_or_defer_selects_start_from_trigger_with_its_own_query(
        self,
        mock_build_schedulable_tis_query,
        dag_maker,
        session,
        max_tis,
        max_start_from_trigger_tis,
        expected_queries,
        expected_queued,
        expected_deferred,
    ):
        with dag_maker(dag_id="test_start_from_trigger_own_query", session=session):
            for task_id, priority_weight in (("queued", 4), ("no_slot_1", 3), ("no_slot_2", 2)):
                EmptyOperator(task_id=task_id, priority_weight=priority_weight)
            make_start_from_trigger_task("deferred", priority_weight=1)
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        mark_scheduled(dr)
        session.flush()

        queued_tis, num_deferred_tis = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis,
            make_pool_stats(),
            set(),
            max_start_from_trigger_tis=max_start_from_trigger_tis,
            session=session,
        )
        session.flush()
        session.expire_all()

        # The query for all TIs only fetches as many TIs as there are executor slots, whatever waits to be
        # deferred; the one limited to TIs with start_from_trigger finds the TI to defer behind the others.
        assert [
            (call.args[5], call.kwargs["only_start_from_trigger"])
            for call in mock_build_schedulable_tis_query.call_args_list
        ] == expected_queries
        assert ([ti.task_id for ti in queued_tis], num_deferred_tis) == (
            expected_queued,
            len(expected_deferred),
        )
        states = {ti.task_id: ti.state for ti in dr.get_task_instances(session=session)}
        assert {task_id for task_id, state in states.items() if state == TaskInstanceState.DEFERRED} == set(
            expected_deferred
        )
        assert states["no_slot_1"] == states["no_slot_2"] == TaskInstanceState.SCHEDULED

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_do_scheduling_defers_start_from_trigger_when_executors_are_full(
        self, dag_maker, mock_executor, session
    ):
        with dag_maker(dag_id="test_start_from_trigger_executors_full", session=session):
            EmptyOperator(task_id="queued")
            make_start_from_trigger_task("deferred")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        run_id = dr.run_id
        mark_scheduled(dr)
        session.flush()
        for executor in self.job_runner.executors:
            executor.slots_available = 0
            executor.slots_occupied = self.job_runner._parallelism

        assert self.job_runner._do_scheduling(session) == 1

        states = session.execute(
            select(TaskInstance.task_id, TaskInstance.state).where(
                TaskInstance.dag_id == "test_start_from_trigger_executors_full", TaskInstance.run_id == run_id
            )
        ).all()
        assert dict(states) == {"queued": TaskInstanceState.SCHEDULED, "deferred": TaskInstanceState.DEFERRED}

    @pytest.mark.parametrize(
        ("free_executor_slots", "has_start_from_trigger_tis", "expected_selection"),
        [
            pytest.param(0, False, None, id="executors-full"),
            pytest.param(2, False, (2, 0), id="executors-nearly-full"),
            pytest.param(0, True, (0, 16), id="executors-full-start-from-trigger-waiting"),
            pytest.param(2, True, (2, 14), id="executors-nearly-full-start-from-trigger-waiting"),
            pytest.param(32, True, (16, 0), id="executors-not-limiting"),
        ],
    )
    @mock.patch.object(
        SchedulerJobRunner, "_select_task_instances_to_queue_or_defer", autospec=True, return_value=([], 0)
    )
    @mock.patch.object(
        SchedulerJobRunner, "_acquire_pool_capacity", autospec=True, return_value=({}, 16, set())
    )
    @mock.patch.object(SchedulerJobRunner, "_has_start_from_trigger_tis", autospec=True)
    def test_critical_section_splits_the_selection_between_executor_slots_and_start_from_trigger(
        self,
        mock_has_start_from_trigger_tis,
        mock_acquire_pool_capacity,
        mock_select_task_instances_to_queue_or_defer,
        mock_executor,
        session,
        free_executor_slots,
        has_start_from_trigger_tis,
        expected_selection,
    ):
        mock_has_start_from_trigger_tis.return_value = has_start_from_trigger_tis
        scheduler_job = Job()
        scheduler_job.max_tis_per_query = 16
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        mock_executor.slots_occupied = self.job_runner._parallelism - free_executor_slots

        assert self.job_runner._critical_section_queue_task_instances(session=session) == ([], 0)

        # Executor slots don't limit the selection, so whether TIs with start_from_trigger wait doesn't matter.
        assert mock_has_start_from_trigger_tis.called is (free_executor_slots < 16)
        if expected_selection is None:
            mock_acquire_pool_capacity.assert_not_called()
            mock_select_task_instances_to_queue_or_defer.assert_not_called()
        else:
            max_tis, max_start_from_trigger_tis = expected_selection
            mock_acquire_pool_capacity.assert_called_once_with(
                self.job_runner, max_tis + max_start_from_trigger_tis, session=session
            )
            mock_select_task_instances_to_queue_or_defer.assert_called_once_with(
                self.job_runner,
                max_tis,
                {},
                set(),
                max_start_from_trigger_tis=max_start_from_trigger_tis,
                session=session,
            )

    @pytest.mark.parametrize(
        ("next_method", "is_paused", "dag_run_state", "expected"),
        [
            pytest.param(None, False, DagRunState.RUNNING, True, id="waits-for-deferral"),
            pytest.param("execute_complete", False, DagRunState.RUNNING, False, id="resumed-by-trigger"),
            pytest.param(None, True, DagRunState.RUNNING, False, id="paused-dag"),
            pytest.param(None, False, DagRunState.QUEUED, False, id="dag-run-not-running"),
        ],
    )
    def test_has_start_from_trigger_tis(
        self, dag_maker, session, next_method, is_paused, dag_run_state, expected
    ):
        with dag_maker(dag_id="test_has_start_from_trigger_tis", session=session):
            EmptyOperator(task_id="queued")
            make_start_from_trigger_task("deferred")
        dr = dag_maker.create_dagrun(state=dag_run_state)
        mark_scheduled(dr)
        ti = dr.get_task_instance("deferred", session=session)
        ti.next_method = next_method
        ti.dag_model.is_paused = is_paused
        session.flush()

        assert SchedulerJobRunner(job=Job())._has_start_from_trigger_tis(session=session) is expected

    def test_defer_start_from_trigger_tis_inserts_the_triggers_at_the_next_flush(self, dag_maker, session):
        with dag_maker(dag_id="test_defer_start_from_trigger_tis_batch", session=session):
            make_start_from_trigger_task("task_1")
            make_start_from_trigger_task("task_2")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        tis = sorted(dr.task_instances, key=lambda ti: ti.task_id)
        mark_scheduled(dr, tis)
        session.flush()

        assert self.job_runner._defer_start_from_trigger_tis(tis, session=session) == 2

        assert [ti.trigger_id for ti in tis] == [None, None]
        session.flush()
        assert [(ti.state, ti.start_from_trigger_pending) for ti in tis] == [
            (TaskInstanceState.DEFERRED, None)
        ] * 2
        assert None not in {ti.trigger_id for ti in tis}

    @mock.patch.object(TaskInstance, "defer_task", autospec=True)
    def test_defer_start_from_trigger_tis_fails_a_ti_that_cannot_be_deferred(
        self, mock_defer_task, dag_maker, session
    ):
        def defer_task(ti, *, team_name, session):
            if ti.task_id == "broken":
                raise RuntimeError("Cannot create the trigger")
            ti.state = TaskInstanceState.DEFERRED
            return True

        mock_defer_task.side_effect = defer_task
        with dag_maker(dag_id="test_defer_start_from_trigger_tis_failure", session=session):
            make_start_from_trigger_task("broken")
            make_start_from_trigger_task("deferred")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        tis = sorted(dr.task_instances, key=lambda ti: ti.task_id)
        mark_scheduled(dr, tis)
        session.flush()

        assert self.job_runner._defer_start_from_trigger_tis(tis, session=session) == 1
        session.flush()
        session.expire_all()

        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
        assert {task_id: ti.state for task_id, ti in tis.items()} == {
            "broken": TaskInstanceState.FAILED,
            "deferred": TaskInstanceState.DEFERRED,
        }
        assert (tis["broken"].start_from_trigger_pending, tis["broken"].end_date is not None) == (None, True)
        logs = session.scalars(select(Log).where(Log.event == "failed to defer")).all()
        assert [(log.task_id, log.extra) for log in logs] == [
            ("broken", "Failed to defer to the triggerer: Cannot create the trigger")
        ]

    @mock.patch.object(
        TaskInstance,
        "defer_task",
        autospec=True,
        side_effect=OperationalError("any_statement", "any_params", Exception("any_orig")),
    )
    def test_defer_start_from_trigger_tis_raises_db_errors(self, mock_defer_task, dag_maker, session):
        with dag_maker(dag_id="test_defer_start_from_trigger_tis_db_error", session=session):
            make_start_from_trigger_task("task")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        ti.state = TaskInstanceState.SCHEDULED
        session.flush()

        with pytest.raises(OperationalError):
            self.job_runner._defer_start_from_trigger_tis([ti], session=session)

    def test_defer_start_from_trigger_tis_leaves_a_task_no_longer_started_from_trigger_to_queue(
        self, dag_maker, session
    ):
        with dag_maker(dag_id="test_defer_start_from_trigger_tis_changed_task", session=session):
            EmptyOperator(task_id="task")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        ti.state = TaskInstanceState.SCHEDULED
        # The TI was created from a Dag version where the task started from the triggerer.
        ti.start_from_trigger_pending = True
        session.flush()

        self.job_runner._defer_start_from_trigger_tis([ti], session=session)
        session.flush()
        session.expire_all()

        ti = dr.get_task_instance("task", session=session)
        assert (ti.state, ti.start_from_trigger_pending, ti.trigger_id) == (
            TaskInstanceState.SCHEDULED,
            None,
            None,
        )

    @mock.patch.object(CachedDBDagBag, "get_dag_for_run", autospec=True, return_value=None)
    def test_defer_start_from_trigger_tis_fails_the_ti_when_its_dag_is_not_found(
        self, mock_get_dag_for_run, dag_maker, session
    ):
        with dag_maker(dag_id="test_defer_start_from_trigger_tis_dag_not_found", session=session):
            make_start_from_trigger_task("task")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        mark_scheduled(dr, [ti])
        session.flush()

        self.job_runner._defer_start_from_trigger_tis([ti], session=session)
        session.flush()
        session.expire_all()

        ti = dr.get_task_instance("task", session=session)
        assert (ti.state, ti.start_from_trigger_pending, ti.trigger_id) == (
            TaskInstanceState.FAILED,
            None,
            None,
        )
        logs = session.scalars(select(Log).where(Log.event == "failed to defer")).all()
        assert [(log.task_id, log.extra) for log in logs] == [
            ("task", "Cannot find the task to defer it to the triggerer")
        ]

    @pytest.mark.parametrize(
        ("cached_team_names", "expected_team_name", "expect_team_lookup"),
        [
            pytest.param({"test_defer_start_from_trigger_tis_team": "team_a"}, "team_a", False, id="cached"),
            pytest.param({}, "team_b", True, id="cache-lookup-failed"),
        ],
    )
    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch.object(DagModel, "get_team_name", autospec=True, return_value="team_b")
    @mock.patch.object(SchedulerJobRunner, "_get_team_names_for_dag_ids", autospec=True)
    def test_defer_start_from_trigger_tis_uses_the_cached_team_name(
        self,
        mock_get_team_names_for_dag_ids,
        mock_get_team_name,
        dag_maker,
        session,
        cached_team_names,
        expected_team_name,
        expect_team_lookup,
    ):
        mock_get_team_names_for_dag_ids.return_value = cached_team_names
        clear_db_teams()
        session.add_all([Team(name="team_a"), Team(name="team_b")])
        with dag_maker(dag_id="test_defer_start_from_trigger_tis_team", session=session):
            make_start_from_trigger_task("task")
        self.job_runner = SchedulerJobRunner(job=Job())
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task", session=session)
        ti.state = TaskInstanceState.SCHEDULED
        session.flush()

        self.job_runner._defer_start_from_trigger_tis([ti], session=session)
        session.flush()

        assert ti.state == TaskInstanceState.DEFERRED
        assert session.get(Trigger, ti.trigger_id).team_name == expected_team_name
        assert mock_get_team_name.called is expect_team_lookup

    @conf_vars({("core", "multi_team"): "true"})
    def test_find_executable_task_instances_pool_team_enforcement(self, dag_maker, session):
        """Tasks using a pool owned by another team are not scheduled."""
        clear_db_teams()
        clear_db_dag_bundles()

        team_a = Team(name="team_a")
        team_b = Team(name="team_b")
        session.add_all([team_a, team_b])
        session.flush()

        bundle_a = DagBundleModel(name="bundle_a")
        bundle_a.teams.append(team_a)
        bundle_b = DagBundleModel(name="bundle_b")
        bundle_b.teams.append(team_b)
        session.add_all([bundle_a, bundle_b])
        session.flush()

        # Pool owned by team_a
        pool_a = Pool(pool="pool_a", slots=10, include_deferred=False, team_name="team_a")
        # Shared pool (no team)
        pool_shared = Pool(pool="pool_shared", slots=10, include_deferred=False)
        session.add_all([pool_a, pool_shared])
        session.flush()

        # DAG in team_a using pool_a (allowed)
        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            EmptyOperator(task_id="task_a", pool="pool_a")
        dr_a = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti_a = dr_a.get_task_instance("task_a", session=session)
        ti_a.state = State.SCHEDULED
        session.merge(ti_a)

        # DAG in team_b using pool_a (should be blocked)
        with dag_maker(dag_id="dag_b_cross", bundle_name="bundle_b", session=session):
            EmptyOperator(task_id="task_cross", pool="pool_a")
        dr_b = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti_b = dr_b.get_task_instance("task_cross", session=session)
        ti_b.state = State.SCHEDULED
        session.merge(ti_b)

        # DAG in team_b using shared pool (allowed)
        with dag_maker(dag_id="dag_b_shared", bundle_name="bundle_b", session=session):
            EmptyOperator(task_id="task_shared", pool="pool_shared")
        dr_b2 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti_b2 = dr_b2.get_task_instance("task_shared", session=session)
        ti_b2.state = State.SCHEDULED
        session.merge(ti_b2)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )
        queued_keys = {ti.key for ti in res}

        # team_a task using its own pool: allowed
        assert ti_a.key in queued_keys
        # team_b task using team_a's pool: blocked
        assert ti_b.key not in queued_keys
        # team_b task using shared pool: allowed
        assert ti_b2.key in queued_keys
        session.rollback()

    @pytest.mark.parametrize(
        ("state", "total_executed_ti"),
        [
            (DagRunState.SUCCESS, 0),
            (DagRunState.FAILED, 0),
            (DagRunState.RUNNING, 2),
            (DagRunState.QUEUED, 0),
        ],
    )
    def test_find_executable_task_instances_only_running_dagruns(
        self, state, total_executed_ti, dag_maker, session
    ):
        """Test that only task instances of 'running' dagruns are executed"""
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_only_running_dagruns"
        task_id_1 = "dummy"
        task_id_2 = "dummydummy"

        with dag_maker(dag_id=dag_id, session=session):
            EmptyOperator(task_id=task_id_1)
            EmptyOperator(task_id=task_id_2)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(state=state)

        tis = dr.task_instances
        for ti in tis:
            ti.state = State.SCHEDULED
            session.merge(ti)
        session.flush()
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        session.flush()
        assert total_executed_ti == len(res)

    def test_find_executable_task_instances_order_logical_date(self, dag_maker):
        """
        Test that task instances follow logical_date order priority. If two dagruns with
        different logical dates are scheduled, tasks with earliest dagrun logical date will first
        be executed
        """
        dag_id_1 = "SchedulerJobTest.test_find_executable_task_instances_order_logical_date-a"
        dag_id_2 = "SchedulerJobTest.test_find_executable_task_instances_order_logical_date-b"
        task_id = "task-a"
        session = settings.Session()
        with dag_maker(dag_id=dag_id_1, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id)
        dr1 = dag_maker.create_dagrun(logical_date=DEFAULT_DATE + timedelta(hours=1))

        with dag_maker(dag_id=dag_id_2, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id)
        dr2 = dag_maker.create_dagrun()

        dr1 = session.merge(dr1, load=False)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        tis = dr1.task_instances + dr2.task_instances
        for ti in tis:
            ti.state = State.SCHEDULED
            session.merge(ti)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        session.flush()
        assert [ti.key for ti in res] == [tis[1].key]
        session.rollback()

    def test_find_executable_task_instances_order_priority(self, dag_maker):
        dag_id_1 = "SchedulerJobTest.test_find_executable_task_instances_order_priority-a"
        dag_id_2 = "SchedulerJobTest.test_find_executable_task_instances_order_priority-b"
        task_id = "task-a"
        session = settings.Session()
        with dag_maker(dag_id=dag_id_1, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id, priority_weight=1)
        dr1 = dag_maker.create_dagrun()

        with dag_maker(dag_id=dag_id_2, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id, priority_weight=4)
        dr2 = dag_maker.create_dagrun()

        dr1 = session.merge(dr1, load=False)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        tis = dr1.task_instances + dr2.task_instances
        for ti in tis:
            ti.state = State.SCHEDULED
            session.merge(ti)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        session.flush()
        assert [ti.key for ti in res] == [tis[1].key]
        session.rollback()

    def test_find_executable_task_instances_executor(self, dag_maker, mock_executors):
        """
        Test that tasks for all executors are set to queued, if space allows it
        """
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_executor"

        with dag_maker(dag_id=dag_id):
            op1 = EmptyOperator(task_id="dummy1")  # No executor specified, runs on default executor
            op2 = EmptyOperator(task_id="dummy2", executor="default_exec")
            op3 = EmptyOperator(task_id="dummy3", executor="default.exec.module.path")
            op4 = EmptyOperator(task_id="dummy4", executor="secondary_exec")
            op5 = EmptyOperator(task_id="dummy5", executor="secondary.exec.module.path")

        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti1 = dag_run.get_task_instance(op1.task_id, session=session)
        ti2 = dag_run.get_task_instance(op2.task_id, session=session)
        ti3 = dag_run.get_task_instance(op3.task_id, session=session)
        ti4 = dag_run.get_task_instance(op4.task_id, session=session)
        ti5 = dag_run.get_task_instance(op5.task_id, session=session)

        tis_tuple = (ti1, ti2, ti3, ti4, ti5)
        for ti in tis_tuple:
            ti.state = State.SCHEDULED

        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )

        assert len(res) == 5
        res_ti_keys = [res_ti.key for res_ti in res]
        for ti in tis_tuple:
            assert ti.key in res_ti_keys

    @conf_vars({("core", "multi_team"): "true"})
    def test_find_executable_task_instances_executor_with_teams(self, dag_maker, mock_executors, session):
        """
        Test that tasks are correctly routed to team-specific executors when multi-team is enabled
        """
        clear_db_teams()
        clear_db_dag_bundles()

        team1 = Team(name="team_a")
        team2 = Team(name="team_b")
        session.add_all([team1, team2])
        session.flush()

        bundle1 = DagBundleModel(name="bundle_a")
        bundle2 = DagBundleModel(name="bundle_b")
        bundle1.teams.append(team1)
        bundle2.teams.append(team2)
        session.add_all([bundle1, bundle2])
        session.flush()

        assign_executor_to_team(mock_executors[0], "team_a")
        assign_executor_to_team(mock_executors[1], "team_b")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            op1 = EmptyOperator(task_id="task_a_default")  # No explicit executor - should use team's default
            op2 = EmptyOperator(
                task_id="task_a_explicit", executor="default_exec"
            )  # Team-specific explicit executor
        dr1 = dag_maker.create_dagrun()

        with dag_maker(dag_id="dag_b", bundle_name="bundle_b", session=session):
            op3 = EmptyOperator(task_id="task_b_default")  # Team b's default
            op4 = EmptyOperator(task_id="task_b_explicit", executor="secondary_exec")  # Team b explicit
        dr2 = dag_maker.create_dagrun()

        # DAG with no team (global)
        with dag_maker(dag_id="dag_global", session=session):
            op5 = EmptyOperator(task_id="task_global")  # Global task - any executor
        dr3 = dag_maker.create_dagrun()

        tis = [
            dr1.get_task_instance(op1.task_id, session=session),
            dr1.get_task_instance(op2.task_id, session=session),
            dr2.get_task_instance(op3.task_id, session=session),
            dr2.get_task_instance(op4.task_id, session=session),
            dr3.get_task_instance(op5.task_id, session=session),
        ]

        for ti in tis:
            ti.state = State.SCHEDULED
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )

        # All tasks should be queued since they have valid executor mappings
        assert len(res) == 5

        # Verify that each task is routed to the correct executor
        executor_to_tis = self.job_runner._executor_to_workloads(res, session)

        # Team pi tasks should go to mock_executors[0] (configured for team_pi)
        a_tis_in_executor = [ti for ti in executor_to_tis.get(mock_executors[0], []) if ti.dag_id == "dag_a"]
        assert len(a_tis_in_executor) == 2

        # Team rho tasks should go to mock_executors[1] (configured for team_rho)
        b_tis_in_executor = [ti for ti in executor_to_tis.get(mock_executors[1], []) if ti.dag_id == "dag_b"]
        assert len(b_tis_in_executor) == 2

        # Global task should go to the default executor (self.job_runner.executor)
        global_tis_in_executor = [
            ti for ti in executor_to_tis.get(self.job_runner.executor, []) if ti.dag_id == "dag_global"
        ]
        assert len(global_tis_in_executor) == 1

        # Verify no cross-contamination: team pi tasks should not be in team rho executor and vice versa
        a_tis_in_wrong_executor = [
            ti for ti in executor_to_tis.get(mock_executors[1], []) if ti.dag_id == "dag_a"
        ]
        assert len(a_tis_in_wrong_executor) == 0

        b_tis_in_wrong_executor = [
            ti for ti in executor_to_tis.get(mock_executors[0], []) if ti.dag_id == "dag_b"
        ]
        assert len(b_tis_in_wrong_executor) == 0

    @conf_vars(
        {
            ("scheduler", "max_tis_per_query"): "100",
            ("scheduler", "max_dagruns_to_create_per_loop"): "10",
            ("scheduler", "max_dagruns_per_loop_to_schedule"): "20",
            ("core", "parallelism"): "100",
            ("core", "max_active_tasks_per_dag"): "4",
            ("core", "max_active_runs_per_dag"): "10",
            ("core", "default_pool_task_slot_count"): "64",
        }
    )
    def test_max_active_tasks_per_dr_limit_applied_in_task_query(self, dag_maker, mock_executors):
        scheduler_job = Job()
        scheduler_job.max_tis_per_query = 100
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        self.job_runner.executor.slots_available = 70
        self.job_runner.executor.parallelism = 100
        session = settings.Session()

        session.add(Pool(pool="test_pool1", slots=64, description="with_slots1", include_deferred=False))
        session.add(Pool(pool="test_pool2", slots=64, description="with_slots2", include_deferred=False))
        session.flush()

        # Use the same run_id.
        task_maker(
            dag_maker,
            session,
            dag_id="dag_1300_tasks",
            task_num=1300,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )
        task_maker(
            dag_maker,
            session,
            dag_id="dag_1200_tasks",
            task_num=1200,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )
        task_maker(
            dag_maker,
            session,
            dag_id="dag_1100_tasks",
            task_num=1100,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )
        task_maker(
            dag_maker,
            session,
            dag_id="dag_100_tasks",
            task_num=100,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )
        task_maker(
            dag_maker,
            session,
            dag_id="dag_90_tasks",
            task_num=90,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )
        task_maker(
            dag_maker,
            session,
            dag_id="dag_80_tasks",
            task_num=80,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )

        count = 0
        iterations = 0

        from airflow.configuration import conf

        task_num = conf.getint("core", "max_active_tasks_per_dag") * 6

        # 6 dags * 4 = 24.
        assert task_num == 24

        queued_tis = None
        while count < task_num:
            pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(
                self.job_runner.executor.slots_available, session=session
            )
            queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                max_tis, pools, starved_pools, session=session
            )
            count += len(queued_tis)
            iterations += 1

        assert iterations == 1
        assert count == task_num

        assert queued_tis is not None

        dag_counts = Counter(ti.dag_id for ti in queued_tis)

        # Tasks from all 6 dags should have been queued.
        assert len(dag_counts) == 6
        assert dag_counts == {
            "dag_1300_tasks": 4,
            "dag_1200_tasks": 4,
            "dag_1100_tasks": 4,
            "dag_100_tasks": 4,
            "dag_90_tasks": 4,
            "dag_80_tasks": 4,
        }, "Count for each dag_id should be 4 but it isn't"

    @conf_vars(
        {
            ("scheduler", "max_tis_per_query"): "100",
            ("scheduler", "max_dagruns_to_create_per_loop"): "10",
            ("scheduler", "max_dagruns_per_loop_to_schedule"): "20",
            ("core", "parallelism"): "100",
            ("core", "max_active_tasks_per_dag"): "4",
            ("core", "max_active_runs_per_dag"): "10",
            ("core", "default_pool_task_slot_count"): "64",
        }
    )
    def test_max_active_tasks_per_dr_limit_partial_capacity(self, dag_maker, mock_executors):
        scheduler_job = Job()
        scheduler_job.max_tis_per_query = 100
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        self.job_runner.executor.parallelism = 100
        self.job_runner.executor.slots_available = 70
        session = settings.Session()

        session.add(Pool(pool="test_pool1", slots=64, description="with_slots1", include_deferred=False))
        session.add(Pool(pool="test_pool2", slots=64, description="with_slots2", include_deferred=False))
        session.flush()

        # This dag_run will have 2 RUNNING tasks and 10 SCHEDULED tasks.
        task_maker(
            dag_maker,
            session,
            dag_id="dag_12_tasks",
            task_num=12,
            max_active_tasks=4,
            running_num=2,
            run_id="run1",
        )

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(
            self.job_runner.executor.slots_available, session=session
        )
        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        assert queued_tis is not None
        # Only 2 tasks should have been queued.
        assert len(queued_tis) == 2

        dag_counts = Counter(ti.dag_id for ti in queued_tis)

        assert len(dag_counts) == 1
        assert dag_counts == {
            "dag_12_tasks": 2,
        }, "There should be only 1 dag_id with count 2 but that isn't the case"

    @conf_vars(
        {
            ("scheduler", "max_tis_per_query"): "100",
            ("scheduler", "max_dagruns_to_create_per_loop"): "10",
            ("scheduler", "max_dagruns_per_loop_to_schedule"): "20",
            ("core", "parallelism"): "100",
            ("core", "max_active_tasks_per_dag"): "4",
            ("core", "max_active_runs_per_dag"): "10",
            ("core", "default_pool_task_slot_count"): "64",
        }
    )
    def test_max_active_tasks_per_dr_limit_starvation_filter_ordering(self, dag_maker, mock_executors):
        scheduler_job = Job()
        scheduler_job.max_tis_per_query = 100
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        self.job_runner.executor.parallelism = 100
        self.job_runner.executor.slots_available = 50
        session = settings.Session()

        # Add 2 pools, one starved and one with available slots.
        session.add(Pool(pool="test_pool1", slots=0, description="starved_no_slots", include_deferred=False))
        session.add(Pool(pool="test_pool2", slots=64, description="with_slots", include_deferred=False))
        session.flush()

        # All tasks in SCHEDULED state.
        task_maker(
            dag_maker,
            session,
            dag_id="dag_12_tasks",
            task_num=12,
            max_active_tasks=4,
            running_num=0,
            run_id="run1",
        )

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(
            self.job_runner.executor.slots_available, session=session
        )
        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        assert queued_tis is not None
        # 4 tasks should have been queued.
        assert len(queued_tis) == 4

        for ti in queued_tis:
            # The dag has 12 tasks. 'dummy0' has priority weight 0,
            # 'dummy10' has priority 5 and everything else has priority 1.
            # Tasks 'dummy0' and 'dummy10' belong to a starved pool.
            # If the starved pool had any available slots, 'dummy10' would be
            # the 1st task to be queued.
            assert ti.task_id != "dummy10"
            assert ti.priority_weight != 5
            assert ti.priority_weight == 1

        dag_counts = Counter(ti.dag_id for ti in queued_tis)

        assert len(dag_counts) == 1
        assert dag_counts == {
            "dag_12_tasks": 4,
        }, "There should be only 1 dag_id with count 4 but that isn't the case"

    def test_find_executable_task_instances_order_priority_with_pools(self, dag_maker):
        """
        The scheduler job should pick tasks with higher priority for execution
        even if different pools are involved.
        """
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_order_priority_with_pools"

        session.add(Pool(pool="pool1", slots=32, include_deferred=False))
        session.add(Pool(pool="pool2", slots=32, include_deferred=False))

        with dag_maker(dag_id=dag_id, max_active_tasks=2):
            op1 = EmptyOperator(task_id="dummy1", priority_weight=1, pool="pool1")
            op2 = EmptyOperator(task_id="dummy2", priority_weight=2, pool="pool2")
            op3 = EmptyOperator(task_id="dummy3", priority_weight=3, pool="pool1")

        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti1 = dag_run.get_task_instance(op1.task_id, session=session)
        ti2 = dag_run.get_task_instance(op2.task_id, session=session)
        ti3 = dag_run.get_task_instance(op3.task_id, session=session)

        ti1.state = State.SCHEDULED
        ti2.state = State.SCHEDULED
        ti3.state = State.SCHEDULED

        session.flush()

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        assert len(res) == 2
        assert ti3.key == res[0].key
        assert ti2.key == res[1].key

        session.rollback()

    def test_find_executable_task_instances_order_logical_date_and_priority(self, dag_maker):
        dag_id_1 = "SchedulerJobTest.test_find_executable_task_instances_order_logical_date_and_priority-a"
        dag_id_2 = "SchedulerJobTest.test_find_executable_task_instances_order_logical_date_and_priority-b"
        task_id = "task-a"
        session = settings.Session()
        with dag_maker(dag_id=dag_id_1, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id, priority_weight=1)
        dr1 = dag_maker.create_dagrun()

        with dag_maker(dag_id=dag_id_2, max_active_tasks=16, session=session):
            EmptyOperator(task_id=task_id, priority_weight=4)
        dr2 = dag_maker.create_dagrun(logical_date=DEFAULT_DATE + timedelta(hours=1))

        dr1 = session.merge(dr1, load=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        tis = dr1.task_instances + dr2.task_instances
        for ti in tis:
            ti.state = State.SCHEDULED
            session.merge(ti)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        session.flush()
        assert [ti.key for ti in res] == [tis[1].key]
        session.rollback()

    def test_find_executable_task_instances_in_default_pool(self, dag_maker, mock_executor):
        set_default_pool_slots(1)

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_in_default_pool"
        with dag_maker(dag_id=dag_id):
            op1 = EmptyOperator(task_id="dummy1")
            op2 = EmptyOperator(task_id="dummy2")
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)

        session = settings.Session()

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED, state=State.RUNNING)

        ti1 = dr1.get_task_instance(op1.task_id, session=session)
        ti2 = dr2.get_task_instance(op2.task_id, session=session)
        ti1.state = State.SCHEDULED
        ti2.state = State.SCHEDULED

        session.flush()

        # Two tasks w/o pool up for execution and our default pool size is 1
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(total=1), set(), session=session
        )
        assert len(res) == 1

        ti2.state = State.RUNNING
        session.flush()

        # One task w/o pool up for execution and one task running
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(total=1, running=1), set(), session=session
        )
        assert len(res) == 0

        session.rollback()
        session.close()

    def test_queued_task_instances_fails_with_missing_dag(self, dag_maker, session):
        """Check that task instances of missing DAGs are failed"""
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_not_in_dagbag"
        task_id_1 = "dummy"
        task_id_2 = "dummydummy"

        with dag_maker(dag_id=dag_id, session=session, default_args={"max_active_tis_per_dag": 1}):
            EmptyOperator(task_id=task_id_1)
            EmptyOperator(task_id=task_id_2)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner.scheduler_dag_bag = mock.MagicMock()
        self.job_runner.scheduler_dag_bag.get_dag_for_run.return_value = None

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        tis = dr.task_instances
        for ti in tis:
            ti.state = State.SCHEDULED
            session.merge(ti)
        session.flush()
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        session.flush()
        assert len(res) == 0
        tis = dr.get_task_instances(session=session)
        assert len(tis) == 2
        assert all(ti.state == State.FAILED for ti in tis)

    def test_nonexistent_pool(self, dag_maker):
        dag_id = "SchedulerJobTest.test_nonexistent_pool"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            EmptyOperator(task_id="dummy_wrong_pool", pool="this_pool_doesnt_exist")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dr = dag_maker.create_dagrun()

        ti = dr.task_instances[0]
        ti.state = State.SCHEDULED
        session.merge(ti)
        session.commit()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        session.flush()
        assert len(res) == 0
        session.rollback()

    def test_infinite_pool(self, dag_maker):
        dag_id = "SchedulerJobTest.test_infinite_pool"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            EmptyOperator(task_id="dummy", pool="infinite_pool")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        ti.state = State.SCHEDULED
        session.merge(ti)
        infinite_pool = Pool(
            pool="infinite_pool",
            slots=-1,
            description="infinite pool",
            include_deferred=False,
        )
        session.add(infinite_pool)
        session.commit()

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )
        session.flush()
        assert len(res) == 1
        session.rollback()

    def test_not_enough_pool_slots(self, caplog, dag_maker):
        dag_id = "SchedulerJobTest.test_test_not_enough_pool_slots"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            EmptyOperator(task_id="cannot_run", pool="some_pool", pool_slots=4)
            EmptyOperator(task_id="can_run", pool="some_pool", pool_slots=1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        dr = dag_maker.create_dagrun()
        ti = dr.task_instances[0]
        ti.state = State.SCHEDULED
        session.merge(ti)
        ti = dr.task_instances[1]
        ti.state = State.SCHEDULED
        session.merge(ti)
        some_pool = Pool(pool="some_pool", slots=2, description="my pool", include_deferred=False)
        session.add(some_pool)
        session.commit()
        cannot_run_ti_id = next(t for t in dr.task_instances if t.task_id == "cannot_run").id
        with caplog.at_level(logging.WARNING):
            self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats("some_pool", total=2), set(), session=session
            )
            assert (
                f"Not executing <TaskInstance: "
                f"SchedulerJobTest.test_test_not_enough_pool_slots.cannot_run test [scheduled] "
                f"ti_id={cannot_run_ti_id}>. "
                "Requested pool slots (4) are greater than total pool slots: '2' for pool: some_pool"
                in caplog.text
            )

        assert (
            session.scalar(
                select(func.count())
                .select_from(TaskInstance)
                .where(TaskInstance.dag_id == dag_id, TaskInstance.state == State.SCHEDULED)
            )
            == 1
        )
        assert (
            session.scalar(
                select(func.count())
                .select_from(TaskInstance)
                .where(TaskInstance.dag_id == dag_id, TaskInstance.state == State.QUEUED)
            )
            == 1
        )

        session.flush()
        session.rollback()

    def test_find_executable_task_instances_none(self, dag_maker):
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_none"
        task_id_1 = "dummy"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert len(queued_tis) == 0
        session.rollback()

    def test_tis_for_queued_dagruns_are_not_run(self, dag_maker):
        """
        This tests that tis from queued dagruns are not queued
        """
        dag_id = "test_tis_for_queued_dagruns_are_not_run"
        task_id_1 = "dummy"

        with dag_maker(dag_id):
            task1 = EmptyOperator(task_id=task_id_1)
        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        ti1 = dr1.get_task_instance(task1.task_id)
        ti2 = dr2.get_task_instance(task1.task_id)
        ti1.state = State.SCHEDULED
        ti2.state = State.SCHEDULED
        session.merge(ti1)
        session.merge(ti2)
        session.flush()
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )

        assert len(res) == 1
        assert ti2.key == res[0].key
        ti1.refresh_from_db()
        ti2.refresh_from_db()
        assert ti1.state == State.SCHEDULED
        assert ti2.state == State.QUEUED

    @pytest.mark.parametrize("active_state", [TaskInstanceState.RUNNING, TaskInstanceState.QUEUED])
    def test_find_executable_task_instances_concurrency(self, dag_maker, active_state, session):
        """
        We verify here that, with varying amounts of queued / running / scheduled tasks,
        the correct number of TIs are queued
        """
        dag_id = "check_MAT_dag"
        with dag_maker(dag_id=dag_id, max_active_tasks=2, session=session):
            EmptyOperator(task_id="task_1")
            EmptyOperator(task_id="task_2")
            EmptyOperator(task_id="task_3")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="run_1", session=session)
        dr2 = dag_maker.create_dagrun_after(
            dr1, run_type=DagRunType.SCHEDULED, run_id="run_2", session=session
        )
        dr3 = dag_maker.create_dagrun_after(
            dr2, run_type=DagRunType.SCHEDULED, run_id="run_3", session=session
        )

        # set 2 tis in dr1 to running
        # no more can be queued
        t1, t2, t3 = dr1.get_task_instances(session=session)
        t1.state = active_state
        t2.state = active_state
        t3.state = State.SCHEDULED
        session.merge(t1)
        session.merge(t2)
        session.merge(t3)
        # set 1 ti from dr2 to running
        # one can be queued
        t1, t2, t3 = dr2.get_task_instances(session=session)
        t1.state = active_state
        t2.state = State.SCHEDULED
        t3.state = State.SCHEDULED
        session.merge(t1)
        session.merge(t2)
        session.merge(t3)
        # set 0 tis from dr3 to running
        # two can be queued
        t1, t2, t3 = dr3.get_task_instances(session=session)
        t1.state = State.SCHEDULED
        t2.state = State.SCHEDULED
        t3.state = State.SCHEDULED
        session.merge(t1)
        session.merge(t2)
        session.merge(t3)

        session.flush()

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        queued_runs = Counter([x.run_id for x in queued_tis])
        assert queued_runs["run_1"] == 0
        assert queued_runs["run_2"] == 1
        assert queued_runs["run_3"] == 2

        session.commit()
        session.scalars(select(TaskInstance)).all()

        # now we still have max tis running so no more will be queued
        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert queued_tis == []

        session.rollback()

    # TODO: This is a hack, I think I need to just remove the setting and have it on always
    def test_find_executable_task_instances_max_active_tis_per_dag(self, dag_maker):
        dag_id = "SchedulerJobTest.test_find_executable_task_instances_max_active_tis_per_dag"
        with dag_maker(dag_id=dag_id, max_active_tasks=16):
            task1 = EmptyOperator(task_id="dummy", max_active_tis_per_dag=2)
            task2 = EmptyOperator(task_id="dummy2")

        executor = MockExecutor(do_update=True)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        session = settings.Session()

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)
        dr3 = dag_maker.create_dagrun_after(dr2, run_type=DagRunType.SCHEDULED)

        ti1_1 = dr1.get_task_instance(task1.task_id)
        ti2 = dr1.get_task_instance(task2.task_id)

        ti1_1.state = State.SCHEDULED
        ti2.state = State.SCHEDULED
        session.merge(ti1_1)
        session.merge(ti2)
        session.flush()

        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.load_executor") as loader_mock:
            loader_mock.side_effect = executor.get_mock_loader_side_effect()
            res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

            assert len(res) == 2

            ti1_1.state = State.RUNNING
            ti2.state = State.RUNNING
            ti1_2 = dr2.get_task_instance(task1.task_id)
            ti1_2.state = State.SCHEDULED
            session.merge(ti1_1)
            session.merge(ti2)
            session.merge(ti1_2)
            session.flush()

            res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

            assert len(res) == 1

            ti1_2.state = State.RUNNING
            ti1_3 = dr3.get_task_instance(task1.task_id)
            ti1_3.state = State.SCHEDULED
            session.merge(ti1_2)
            session.merge(ti1_3)
            session.flush()

            res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

            assert len(res) == 0

            ti1_1.state = State.SCHEDULED
            ti1_2.state = State.SCHEDULED
            ti1_3.state = State.SCHEDULED
            session.merge(ti1_1)
            session.merge(ti1_2)
            session.merge(ti1_3)
            session.flush()

            res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

            assert len(res) == 2

            ti1_1.state = State.RUNNING
            ti1_2.state = State.SCHEDULED
            ti1_3.state = State.SCHEDULED
            session.merge(ti1_1)
            session.merge(ti1_2)
            session.merge(ti1_3)
            session.flush()

            res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

            assert len(res) == 1
            session.rollback()

    def test_find_executable_task_instances_max_active_tis_per_dag_deferred_blocks(self, dag_maker, session):
        """
        A DEFERRED TI should count against max_active_tis_per_dag.

        When one TI is deferred, no additional TI of the same task should be
        scheduled if the limit is already reached.
        Regression test for https://github.com/apache/airflow/issues/61700
        """
        dag_id = "SchedulerJobTest.test_max_active_tis_per_dag_deferred_blocks"
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id="deferrable_task", max_active_tis_per_dag=1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="run_1", session=session)
        dr2 = dag_maker.create_dagrun_after(
            dr1, run_type=DagRunType.SCHEDULED, run_id="run_2", session=session
        )

        # DR1's TI is deferred (waiting on a trigger)
        ti1 = dr1.get_task_instance(task1.task_id, session=session)
        ti1.state = TaskInstanceState.DEFERRED
        session.merge(ti1)

        # DR2's TI is scheduled and wants to run
        ti2 = dr2.get_task_instance(task1.task_id, session=session)
        ti2.state = State.SCHEDULED
        session.merge(ti2)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        # ti2 should be blocked because ti1 is deferred and counts as active
        assert len(res) == 0
        session.rollback()

    def test_find_executable_task_instances_max_active_tis_per_dag_deferred_plus_running(
        self, dag_maker, session
    ):
        """
        Deferred + running TIs together fill the max_active_tis_per_dag limit.

        With max_active_tis_per_dag=2 and one RUNNING + one DEFERRED, a third
        SCHEDULED TI should be blocked.
        """
        dag_id = "SchedulerJobTest.test_max_active_tis_per_dag_deferred_plus_running"
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id="task", max_active_tis_per_dag=2)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="run_1", session=session)
        dr2 = dag_maker.create_dagrun_after(
            dr1, run_type=DagRunType.SCHEDULED, run_id="run_2", session=session
        )
        dr3 = dag_maker.create_dagrun_after(
            dr2, run_type=DagRunType.SCHEDULED, run_id="run_3", session=session
        )

        ti1 = dr1.get_task_instance(task1.task_id, session=session)
        ti1.state = TaskInstanceState.RUNNING
        session.merge(ti1)

        ti2 = dr2.get_task_instance(task1.task_id, session=session)
        ti2.state = TaskInstanceState.DEFERRED
        session.merge(ti2)

        ti3 = dr3.get_task_instance(task1.task_id, session=session)
        ti3.state = State.SCHEDULED
        session.merge(ti3)
        session.flush()

        # 1 running + 1 deferred = 2, which equals the limit
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert len(res) == 0
        session.rollback()

    def test_find_executable_task_instances_max_active_tis_per_dag_deferred_with_room(
        self, dag_maker, session
    ):
        """
        With max_active_tis_per_dag=2 and only 1 deferred, one more TI
        should be allowed to schedule.
        """
        dag_id = "SchedulerJobTest.test_max_active_tis_per_dag_deferred_with_room"
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id="task", max_active_tis_per_dag=2)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="run_1", session=session)
        dr2 = dag_maker.create_dagrun_after(
            dr1, run_type=DagRunType.SCHEDULED, run_id="run_2", session=session
        )
        dr3 = dag_maker.create_dagrun_after(
            dr2, run_type=DagRunType.SCHEDULED, run_id="run_3", session=session
        )

        ti1 = dr1.get_task_instance(task1.task_id, session=session)
        ti1.state = TaskInstanceState.DEFERRED
        session.merge(ti1)

        ti2 = dr2.get_task_instance(task1.task_id, session=session)
        ti2.state = State.SCHEDULED
        session.merge(ti2)

        ti3 = dr3.get_task_instance(task1.task_id, session=session)
        ti3.state = State.SCHEDULED
        session.merge(ti3)
        session.flush()

        # 1 deferred -> room for 1 more (limit is 2)
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert len(res) == 1
        session.rollback()

    def test_find_executable_task_instances_deferred_does_not_block_different_task(self, dag_maker, session):
        """
        A DEFERRED TI of task A should NOT block task B from scheduling.

        max_active_tis_per_dag is per-task, not per-DAG.
        """
        dag_id = "SchedulerJobTest.test_deferred_does_not_block_different_task"
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task_a = EmptyOperator(task_id="task_a", max_active_tis_per_dag=1)
            task_b = EmptyOperator(task_id="task_b")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="run_1", session=session)
        dr2 = dag_maker.create_dagrun_after(
            dr1, run_type=DagRunType.SCHEDULED, run_id="run_2", session=session
        )

        # task_a in DR1 is deferred
        ti_a1 = dr1.get_task_instance(task_a.task_id, session=session)
        ti_a1.state = TaskInstanceState.DEFERRED
        session.merge(ti_a1)

        # task_a in DR2 is scheduled (should be blocked by deferred ti_a1)
        ti_a2 = dr2.get_task_instance(task_a.task_id, session=session)
        ti_a2.state = State.SCHEDULED
        session.merge(ti_a2)

        # task_b in DR1 is scheduled (should NOT be blocked)
        ti_b1 = dr1.get_task_instance(task_b.task_id, session=session)
        ti_b1.state = State.SCHEDULED
        session.merge(ti_b1)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        queued_task_ids = [ti.task_id for ti in res]
        # task_b should be queued, task_a should be blocked
        assert "task_b" in queued_task_ids
        assert "task_a" not in queued_task_ids
        session.rollback()

    def test_find_executable_task_instances_deferred_to_success_unblocks(self, dag_maker, session):
        """
        When a deferred TI completes (SUCCESS), the next TI should be unblocked.
        """
        dag_id = "SchedulerJobTest.test_deferred_to_success_unblocks"
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id="task", max_active_tis_per_dag=1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="run_1", session=session)
        dr2 = dag_maker.create_dagrun_after(
            dr1, run_type=DagRunType.SCHEDULED, run_id="run_2", session=session
        )

        ti1 = dr1.get_task_instance(task1.task_id, session=session)
        ti2 = dr2.get_task_instance(task1.task_id, session=session)

        # Step 1: ti1 is deferred, ti2 scheduled -> ti2 blocked
        ti1.state = TaskInstanceState.DEFERRED
        ti2.state = State.SCHEDULED
        session.merge(ti1)
        session.merge(ti2)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert len(res) == 0

        # Step 2: ti1 completes -> ti2 should be unblocked
        ti1.state = TaskInstanceState.SUCCESS
        session.merge(ti1)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        assert len(res) == 1
        assert res[0].key == ti2.key
        session.rollback()

    def test_find_executable_task_instances_max_active_tis_per_dagrun_deferred(self, dag_maker, session):
        """
        DEFERRED TIs should also count against max_active_tis_per_dagrun.

        With max_active_tis_per_dagrun=1 and 2 mapped instances in the same
        dagrun, if one is deferred, the other should be blocked.
        """
        dag_id = "SchedulerJobTest.test_max_active_tis_per_dagrun_deferred"
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task_a = EmptyOperator.partial(task_id="task_a", max_active_tis_per_dagrun=1).expand_kwargs(
                [{"inputs": 1}, {"inputs": 2}]
            )
            EmptyOperator(task_id="task_b")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)

        ti_a0 = dr.get_task_instance(task_a.task_id, session=session, map_index=0)
        ti_a1 = dr.get_task_instance(task_a.task_id, session=session, map_index=1)

        ti_a0.state = TaskInstanceState.DEFERRED
        ti_a1.state = State.SCHEDULED
        session.merge(ti_a0)
        session.merge(ti_a1)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        queued_task_ids = [(ti.task_id, ti.map_index) for ti in res]
        # ti_a1 should be blocked, task_b may be queued
        assert ("task_a", 1) not in queued_task_ids
        session.rollback()

    def test_concurrency_map_counts(self, dag_maker, session):
        states_in_first_run = {
            "running": TaskInstanceState.RUNNING,
            "queued": TaskInstanceState.QUEUED,
            "deferred": TaskInstanceState.DEFERRED,
            "awaiting_input": TaskInstanceState.AWAITING_INPUT,
            "scheduled": TaskInstanceState.SCHEDULED,
            "success": TaskInstanceState.SUCCESS,
        }
        with dag_maker(dag_id="limited", session=session):
            for task_id in states_in_first_run:
                EmptyOperator(task_id=task_id, max_active_tis_per_dag=16)
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="first", session=session)
        second_run = dag_maker.create_dagrun_after(
            first_run, run_type=DagRunType.SCHEDULED, run_id="second", session=session
        )
        for ti in first_run.get_task_instances(session=session):
            ti.state = states_in_first_run[ti.task_id]
        second_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
        selected = second_run.get_task_instance("queued", session=session)
        selected.state = TaskInstanceState.SCHEDULED
        with dag_maker(dag_id="other", session=session):
            EmptyOperator(task_id="running")
        other_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, run_id="other", session=session)
        other_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
        session.flush()
        concurrency_map = ConcurrencyMap()
        concurrency_map.load(session=session)

        # Only running and queued task instances count for their Dag run.
        assert concurrency_map.dag_run_active_tasks_map == {
            ("limited", "first"): 2,
            ("limited", "second"): 1,
            ("other", "other"): 1,
        }

        # Counted before the Dag's counts are loaded: still SCHEDULED in the database.
        concurrency_map.add_selected_task_instance(selected)

        assert concurrency_map.dag_run_active_tasks_map["limited", "second"] == 2
        # Loaded on first use. Deferred and awaiting input task instances count for their task, as well as
        # the selected one.
        assert {
            task_id: concurrency_map.get_task_counts("limited", task_id, "first", session=session)
            for task_id in states_in_first_run
        } == {
            "running": (2, 1),
            "queued": (2, 1),
            "deferred": (1, 1),
            "awaiting_input": (1, 1),
            "scheduled": (0, 0),
            "success": (0, 0),
        }
        assert concurrency_map.get_task_counts("limited", "queued", "second", session=session) == (2, 1)

        # A refill candidate query can bring back a Dag already loaded: its counts are not added again.
        concurrency_map.load_task_counts(["limited", "other"], session=session)

        assert concurrency_map.get_task_counts("limited", "queued", "second", session=session) == (2, 1)
        assert concurrency_map.get_task_counts("other", "running", "other", session=session) == (1, 1)

        concurrency_map.load(session=session)

        assert concurrency_map.get_task_counts("limited", "queued", "second", session=session) == (1, 0)

    def test_concurrency_map_load_hints_ti_state_index_on_mysql(self):
        session = mock.create_autospec(Session, instance=True)

        ConcurrencyMap().load(session=session)

        statement = session.execute.call_args.args[0]
        assert "FROM task_instance USE INDEX (ti_state)" in str(statement.compile(dialect=mysql.dialect()))

    @pytest.mark.parametrize(
        ("task_limit", "expected_queued", "expected_counted_dags"),
        [
            pytest.param(
                1,
                ["no_limits", "refill_a", "refill_b"],
                [{"first_a", "first_b"}, {"refill_a", "refill_b"}],
                id="limited",
            ),
            pytest.param(None, ["first_a", "first_b", "no_limits"], [], id="unlimited"),
        ],
    )
    def test_select_task_instances_to_queue_counts_tasks_at_most_once_per_candidate_query(
        self, dag_maker, session, task_limit, expected_queued, expected_counted_dags
    ):
        # The first candidate query brings "first_*" and "no_limits"; with a limit, "first_*" are at it, so
        # the batch of 3 is refilled with "refill_*", which have limits too but room left.
        dag_ids = ("first_a", "first_b", "no_limits", "refill_a", "refill_b")
        for dag_id, priority_weight in zip(dag_ids, (10, 10, 10, 1, 1)):
            with dag_maker(dag_id=dag_id, session=session):
                EmptyOperator(
                    task_id="task",
                    priority_weight=priority_weight,
                    max_active_tis_per_dag=None if dag_id == "no_limits" else task_limit,
                )
            dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
            dag_run.get_task_instance("task", session=session).state = TaskInstanceState.SCHEDULED
            if dag_id.startswith("first"):
                running_run = dag_maker.create_dagrun_after(
                    dag_run, run_type=DagRunType.SCHEDULED, session=session
                )
                running_run.get_task_instance("task", session=session).state = TaskInstanceState.RUNNING
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job())

        with capture_orm_selects("task_instance") as statements:
            queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                3, make_pool_stats(), set(), session=session
            )

        assert sorted(ti.dag_id for ti in queued_tis) == expected_queued
        task_count_statements = [
            statement
            for statement in statements
            if "GROUP BY task_instance.dag_id, task_instance.task_id, task_instance.run_id" in statement
        ]
        counted_dags = []
        for statement in task_count_statements:
            dag_ids_in = re.search(r"task_instance\.dag_id IN \(([^)]*)\)", statement)
            counted_dags.append(
                {dag_id.strip("'") for dag_id in dag_ids_in[1].split(", ")} if dag_ids_in else set()
            )
        assert counted_dags == expected_counted_dags
        session.rollback()

    def test_find_executable_task_instances_deferred_does_not_affect_max_active_tasks(
        self, dag_maker, session
    ):
        """
        Deferred TIs should NOT count toward max_active_tasks.

        max_active_tasks is about worker-level parallelism, while deferred tasks
        don't consume worker slots. With max_active_tasks=2 and 1 deferred TI,
        2 more SCHEDULED TIs should be allowed.
        """
        dag_id = "SchedulerJobTest.test_deferred_does_not_affect_max_active_tasks"
        with dag_maker(dag_id=dag_id, max_active_tasks=2, session=session):
            EmptyOperator(task_id="task_1")
            EmptyOperator(task_id="task_2")
            EmptyOperator(task_id="task_3")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        t1, t2, t3 = sorted(dr.get_task_instances(session=session), key=lambda t: t.task_id)

        t1.state = TaskInstanceState.DEFERRED
        t2.state = State.SCHEDULED
        t3.state = State.SCHEDULED
        session.merge(t1)
        session.merge(t2)
        session.merge(t3)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        # Deferred doesn't count toward max_active_tasks=2, so both scheduled can run
        assert len(res) == 2
        session.rollback()

    def test_change_state_for_executable_task_instances_no_tis_with_state(self, dag_maker):
        dag_id = "SchedulerJobTest.test_change_state_for__no_tis_with_state"
        task_id_1 = "dummy"
        with dag_maker(dag_id=dag_id, max_active_tasks=2):
            task1 = EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)
        dr3 = dag_maker.create_dagrun_after(dr2, run_type=DagRunType.SCHEDULED)

        ti1 = dr1.get_task_instance(task1.task_id)
        ti2 = dr2.get_task_instance(task1.task_id)
        ti3 = dr3.get_task_instance(task1.task_id)
        ti1.state = State.RUNNING
        ti2.state = State.RUNNING
        ti3.state = State.RUNNING
        session.merge(ti1)
        session.merge(ti2)
        session.merge(ti3)

        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            100, make_pool_stats(), set(), session=session
        )
        assert len(res) == 0

        session.rollback()

    def test_find_executable_task_instances_not_enough_pool_slots_for_first(self, dag_maker):
        set_default_pool_slots(1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_not_enough_pool_slots_for_first"
        with dag_maker(dag_id=dag_id):
            op1 = EmptyOperator(task_id="dummy1", priority_weight=2, pool_slots=2)
            op2 = EmptyOperator(task_id="dummy2", priority_weight=1, pool_slots=1)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti1 = dr1.get_task_instance(op1.task_id, session=session)
        ti2 = dr1.get_task_instance(op2.task_id, session=session)
        ti1.state = State.SCHEDULED
        ti2.state = State.SCHEDULED
        session.flush()

        # Schedule ti with lower priority,
        # because the one with higher priority is limited by a concurrency limit
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(total=1), set(), session=session
        )
        assert len(res) == 1
        assert res[0].key == ti2.key

        session.rollback()

    def test_find_executable_task_instances_not_enough_dag_concurrency_for_first(self, dag_maker):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id_1 = (
            "SchedulerJobTest.test_find_executable_task_instances_not_enough_dag_concurrency_for_first-a"
        )
        dag_id_2 = (
            "SchedulerJobTest.test_find_executable_task_instances_not_enough_dag_concurrency_for_first-b"
        )

        with dag_maker(dag_id=dag_id_1, max_active_tasks=1):
            op1a = EmptyOperator(task_id="dummy1-a", priority_weight=2)
            op1b = EmptyOperator(task_id="dummy1-b", priority_weight=2)
        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        with dag_maker(dag_id=dag_id_2):
            op2 = EmptyOperator(task_id="dummy2", priority_weight=1)
        dr2 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti1a = dr1.get_task_instance(op1a.task_id, session=session)
        ti1b = dr1.get_task_instance(op1b.task_id, session=session)
        ti2 = dr2.get_task_instance(op2.task_id, session=session)
        ti1a.state = State.RUNNING
        ti1b.state = State.SCHEDULED
        ti2.state = State.SCHEDULED
        session.flush()

        # Schedule ti with lower priority,
        # because the one with higher priority is limited by a concurrency limit
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        assert len(res) == 1
        assert res[0].key == ti2.key

        session.rollback()

    def test_find_executable_task_instances_not_enough_task_concurrency_for_first(self, dag_maker):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_not_enough_task_concurrency_for_first"

        with dag_maker(dag_id=dag_id):
            op1a = EmptyOperator(task_id="dummy1-a", priority_weight=2, max_active_tis_per_dag=1)
            op1b = EmptyOperator(task_id="dummy1-b", priority_weight=1)
        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)

        ti1a = dr1.get_task_instance(op1a.task_id, session=session)
        ti1b = dr1.get_task_instance(op1b.task_id, session=session)
        ti2a = dr2.get_task_instance(op1a.task_id, session=session)
        ti1a.state = State.RUNNING
        ti1b.state = State.SCHEDULED
        ti2a.state = State.SCHEDULED
        session.flush()

        # Schedule ti with lower priority,
        # because the one with higher priority is limited by a concurrency limit
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        assert len(res) == 1
        assert res[0].key == ti1b.key

        session.rollback()

    def test_find_executable_task_instances_skips_dag_that_cannot_be_deserialized(
        self, dag_maker, caplog, session
    ):
        bad_dag_id = (
            "SchedulerJobTest.test_find_executable_task_instances_skips_dag_that_cannot_be_deserialized-bad"
        )
        good_dag_id = (
            "SchedulerJobTest.test_find_executable_task_instances_skips_dag_that_cannot_be_deserialized-good"
        )

        with dag_maker(dag_id=bad_dag_id):
            bad_task = EmptyOperator(task_id="bad_task", priority_weight=2, max_active_tis_per_dag=1)
        bad_run_1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        bad_run_2 = dag_maker.create_dagrun_after(bad_run_1, run_type=DagRunType.SCHEDULED)

        with dag_maker(dag_id=good_dag_id):
            good_task = EmptyOperator(task_id="good_task", priority_weight=1)
        good_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        bad_running_ti = bad_run_1.get_task_instance(bad_task.task_id, session=session)
        bad_scheduled_ti = bad_run_2.get_task_instance(bad_task.task_id, session=session)
        good_scheduled_ti = good_run.get_task_instance(good_task.task_id, session=session)
        bad_running_ti.state = TaskInstanceState.RUNNING
        bad_scheduled_ti.state = TaskInstanceState.SCHEDULED
        good_scheduled_ti.state = TaskInstanceState.SCHEDULED
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        get_dag_for_run = self.job_runner.scheduler_dag_bag.get_dag_for_run

        def fail_for_bad_dag(dag_run, session):
            if dag_run.dag_id == bad_dag_id:
                raise DeserializationError(bad_dag_id) from RuntimeError("Variable not found")
            return get_dag_for_run(dag_run=dag_run, session=session)

        caplog.clear()
        with (
            caplog.at_level("ERROR", logger="airflow.jobs.scheduler_job_runner"),
            patch.object(self.job_runner.scheduler_dag_bag, "get_dag_for_run", side_effect=fail_for_bad_dag),
        ):
            result, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                1, make_pool_stats(), set(), session=session
            )

        assert [ti.key for ti in result] == [good_scheduled_ti.key]
        assert bad_scheduled_ti.state == TaskInstanceState.SCHEDULED
        assert any(bad_dag_id in record.getMessage() for record in caplog.records)

        session.rollback()

    def test_find_executable_task_instances_starves_run_not_whole_dag_on_deserialization_error(
        self, dag_maker, caplog, session
    ):
        """A deserialization failure must starve only the affected Dag run.

        Starving ``(dag_id, task_id)`` would also block the same task in healthy runs of the
        same Dag, and every task of the broken run would try to load and log the Dag again.
        """
        dag_id = (
            "SchedulerJobTest.test_find_executable_task_instances_starves_run_not_whole_dag_"
            "on_deserialization_error"
        )
        with dag_maker(dag_id=dag_id):
            first_task = EmptyOperator(task_id="first_task", priority_weight=2, max_active_tis_per_dag=1)
            second_task = EmptyOperator(task_id="second_task", priority_weight=1, max_active_tis_per_dag=1)

        older_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        newer_run = dag_maker.create_dagrun_after(older_run, run_type=DagRunType.SCHEDULED)

        for operator in (first_task, second_task):
            older_run.get_task_instance(operator.task_id, session=session).state = TaskInstanceState.SCHEDULED
            newer_run.get_task_instance(operator.task_id, session=session).state = TaskInstanceState.SCHEDULED
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        get_dag_for_run = self.job_runner.scheduler_dag_bag.get_dag_for_run

        def fail_for_older_run(dag_run, session):
            if dag_run.run_id == older_run.run_id:
                raise DeserializationError(dag_id) from RuntimeError("Variable not found")
            return get_dag_for_run(dag_run=dag_run, session=session)

        caplog.clear()
        with (
            caplog.at_level("ERROR", logger="airflow.jobs.scheduler_job_runner"),
            patch.object(
                self.job_runner.scheduler_dag_bag, "get_dag_for_run", side_effect=fail_for_older_run
            ),
        ):
            result, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                1, make_pool_stats(), set(), session=session
            )

        assert [ti.run_id for ti in result] == [newer_run.run_id]
        selected_task_id = result[0].task_id
        session.expire_all()
        assert (
            newer_run.get_task_instance(selected_task_id, session=session).state == TaskInstanceState.QUEUED
        )
        assert (
            older_run.get_task_instance(first_task.task_id, session=session).state
            == TaskInstanceState.SCHEDULED
        )
        # The failure is logged once for the starved run, not once per task in that run.
        assert sum(dag_id in record.getMessage() for record in caplog.records) == 1

        session.rollback()

    def test_find_executable_task_instances_reraises_db_errors_from_dag_load(self, dag_maker, session):
        """DBAPIError while loading a Dag must propagate for transaction retry handling."""
        from sqlalchemy.exc import DBAPIError

        with dag_maker(dag_id="db_error_dag_load"):
            EmptyOperator(task_id="task", max_active_tis_per_dag=1)
        run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        run.get_task_instance("task", session=session).state = TaskInstanceState.SCHEDULED
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        with patch.object(
            self.job_runner.scheduler_dag_bag,
            "get_dag_for_run",
            side_effect=DBAPIError("select 1", None, Exception("connection lost")),
        ):
            with pytest.raises(DBAPIError):
                self.job_runner._select_task_instances_to_queue_or_defer(
                    1, make_pool_stats(), set(), session=session
                )

        session.rollback()

    @pytest.fixture
    def interleaved_blocked_and_runnable_tis(self, dag_maker, session):
        """
        Create SCHEDULED TIs ordered so each 3-row candidate page holds one runnable TI until the last.

        Candidate order: blocked_0, runnable_0, blocked_1 | blocked_2, runnable_1, blocked_3 |
        blocked_4, runnable_2, runnable_3. Blocked TIs are at their ``max_active_tis_per_dag`` limit.
        """
        with dag_maker(dag_id="interleaved_blocked_and_runnable", session=session):
            blocked_tasks = [
                EmptyOperator(task_id=f"blocked_{index}", priority_weight=weight, max_active_tis_per_dag=1)
                for index, weight in enumerate((9, 7, 6, 4, 3))
            ]
            runnable_tasks = [
                EmptyOperator(task_id=f"runnable_{index}", priority_weight=weight)
                for index, weight in enumerate((8, 5, 2, 1))
            ]
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        second_run = dag_maker.create_dagrun_after(first_run, run_type=DagRunType.SCHEDULED)
        for blocked_task in blocked_tasks:
            first_run.get_task_instance(blocked_task.task_id, session=session).state = State.RUNNING
            second_run.get_task_instance(blocked_task.task_id, session=session).state = State.SCHEDULED
        for runnable_task in runnable_tasks:
            first_run.get_task_instance(runnable_task.task_id, session=session).state = State.SCHEDULED
        session.flush()

    @pytest.mark.usefixtures("interleaved_blocked_and_runnable_tis")
    @pytest.mark.parametrize(
        ("executor_slots", "expected_task_ids"),
        [
            pytest.param(8, ["runnable_0", "runnable_1", "runnable_2"], id="fills_batch_up_to_max_tis"),
            pytest.param(2, ["runnable_0", "runnable_1"], id="executor_slots_shared_across_queries"),
        ],
    )
    def test_select_task_instances_to_queue_refills_batch_after_concurrency_rejection(
        self, mock_executors, session, executor_slots, expected_task_ids
    ):
        self.job_runner = SchedulerJobRunner(job=Job())
        self.job_runner.executor.slots_available = executor_slots

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            3, make_pool_stats(), set(), session=session
        )

        assert [ti.task_id for ti in queued_tis] == expected_task_ids

    @pytest.mark.usefixtures("interleaved_blocked_and_runnable_tis")
    @mock.patch("airflow.jobs.scheduler_job_runner.MAX_TI_REFILL_QUERIES_PER_LOOP", 1)
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_select_task_instances_to_queue_stops_at_refill_query_limit(self, mock_get_backend, session):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        self.job_runner = SchedulerJobRunner(job=Job())

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            3, make_pool_stats(), set(), session=session
        )

        assert [ti.task_id for ti in queued_tis] == ["runnable_0", "runnable_1"]
        mock_stats.incr.assert_any_call("scheduler.critical_section_refill_limit_reached")

    def test_select_task_instances_to_queue_does_not_cap_queries_before_first_selection(
        self, dag_maker, session
    ):
        """More blocked candidates than the refill cap must not hide a lower-priority runnable TI."""
        self.job_runner = SchedulerJobRunner(job=Job())
        with dag_maker(dag_id="blocked_tis_exceed_refill_cap", session=session):
            blocked_tasks = [
                EmptyOperator(task_id=f"blocked_{index}", priority_weight=10, max_active_tis_per_dag=1)
                for index in range(MAX_TI_REFILL_QUERIES_PER_LOOP + 2)
            ]
            runnable_task = EmptyOperator(task_id="runnable", priority_weight=1)
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        second_run = dag_maker.create_dagrun_after(first_run, run_type=DagRunType.SCHEDULED)
        for blocked_task in blocked_tasks:
            first_run.get_task_instance(blocked_task.task_id, session=session).state = State.RUNNING
            second_run.get_task_instance(blocked_task.task_id, session=session).state = State.SCHEDULED
        runnable_ti = second_run.get_task_instance(runnable_task.task_id, session=session)
        runnable_ti.state = State.SCHEDULED
        session.flush()

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )

        assert [ti.key for ti in queued_tis] == [runnable_ti.key]

    def test_select_task_instances_to_queue_finds_runnable_hidden_by_max_active_tasks_window(
        self, dag_maker, session
    ):
        """Blocked TIs filling a run's ``max_active_tasks`` window must not hide its runnable TIs."""
        self.job_runner = SchedulerJobRunner(job=Job())
        with dag_maker(
            dag_id="blocked_tis_fill_max_active_tasks_window", max_active_tasks=2, session=session
        ):
            blocked_tasks = [
                EmptyOperator(task_id=f"blocked_{index}", priority_weight=weight, max_active_tis_per_dag=1)
                for index, weight in enumerate((3, 2))
            ]
            runnable_task = EmptyOperator(task_id="runnable", priority_weight=1)
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        second_run = dag_maker.create_dagrun_after(first_run, run_type=DagRunType.SCHEDULED)
        for blocked_task in blocked_tasks:
            first_run.get_task_instance(blocked_task.task_id, session=session).state = State.RUNNING
            second_run.get_task_instance(blocked_task.task_id, session=session).state = State.SCHEDULED
        runnable_ti = second_run.get_task_instance(runnable_task.task_id, session=session)
        runnable_ti.state = State.SCHEDULED
        session.flush()

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )

        assert [ti.key for ti in queued_tis] == [runnable_ti.key]

    def test_select_task_instances_to_queue_preserves_priority_across_dag_runs(
        self, dag_maker, mock_executors, session
    ):
        with dag_maker(dag_id="multiple_runs", max_active_tasks=2, session=session):
            EmptyOperator(task_id="running")
            EmptyOperator(task_id="fills_run", priority_weight=100)
            EmptyOperator(task_id="blocked_in_run", priority_weight=99)
            EmptyOperator(task_id="other_run", priority_weight=98)
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        second_run = dag_maker.create_dagrun_after(first_run, run_type=DagRunType.SCHEDULED)

        with dag_maker(dag_id="lower_priority", session=session):
            EmptyOperator(task_id="competitor", priority_weight=1)
        competing_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        first_run.get_task_instance("running", session=session).state = State.RUNNING
        fills_run_ti = first_run.get_task_instance("fills_run", session=session)
        fills_run_ti.state = State.SCHEDULED
        first_run.get_task_instance("blocked_in_run", session=session).state = State.SCHEDULED
        other_run_ti = second_run.get_task_instance("other_run", session=session)
        other_run_ti.state = State.SCHEDULED
        competing_run.get_task_instance("competitor", session=session).state = State.SCHEDULED
        session.flush()

        expected_keys = [fills_run_ti.key, other_run_ti.key]
        pools = make_pool_stats(total=3, running=1)
        self.job_runner = SchedulerJobRunner(job=Job())
        queued_tis = []
        # Allow another pass so this checks priority, not whether one pass fills the batch.
        for _ in range(2):
            max_tis = int(pools["default_pool"]["open"])
            if not max_tis:
                break
            queued_tis_per_pass, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                max_tis, pools, set(), session=session
            )
            queued_tis.extend(queued_tis_per_pass)

        assert [ti.key for ti in queued_tis] == expected_keys

    def test_build_schedulable_tis_query_excludes_only_starved_dag_run(self, dag_maker, session):
        with dag_maker(dag_id="starved_run", session=session):
            EmptyOperator(task_id="task")
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        second_run = dag_maker.create_dagrun_after(first_run, run_type=DagRunType.SCHEDULED)
        for dag_run in (first_run, second_run):
            dag_run.get_task_instance("task", session=session).state = State.SCHEDULED
        session.flush()

        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(
            set(), {("starved_run", first_run.run_id)}, set(), set(), 32
        )

        assert [ti.run_id for ti in session.scalars(query)] == [second_run.run_id]

    @mock.patch.object(SchedulerJobRunner, "_build_schedulable_tis_query", autospec=True)
    def test_select_task_instances_to_queue_excludes_locked_rows_no_longer_scheduled(
        self, mock_build_query, dag_maker, mock_executors, session, caplog
    ):
        with dag_maker(dag_id="locked_rows_state", session=session):
            EmptyOperator(task_id="scheduled_in_bulk")
            EmptyOperator(task_id="marked_success")
        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        tis = {ti.task_id: ti for ti in dag_run.get_task_instances(session=session)}
        tis["marked_success"].state = State.SCHEDULED
        session.flush()
        # Update the rows but not the TIs in the session, so the session keeps no state for
        # "scheduled_in_bulk" and SCHEDULED for "marked_success".
        for task_id, state in (("scheduled_in_bulk", State.SCHEDULED), ("marked_success", State.SUCCESS)):
            session.execute(
                update(TaskInstance)
                .where(TaskInstance.id == tis[task_id].id)
                .values(state=state)
                .execution_options(synchronize_session=False)
            )
        # Returns both rows, as a locking read does for a row the ranking subquery saw as SCHEDULED in the
        # statement's snapshot and that was marked success before the lock. SQLite cannot reproduce that.
        mock_build_query.return_value = select(TaskInstance).where(TaskInstance.dag_id == "locked_rows_state")
        self.job_runner = SchedulerJobRunner(job=Job())

        with caplog.at_level(logging.DEBUG, logger="airflow.jobs.scheduler_job_runner"):
            queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

        assert [ti.task_id for ti in queued_tis] == ["scheduled_in_bulk"]
        assert {"event": "Skipped locked task instances that are no longer SCHEDULED", "count": 1} in caplog

    @pytest.mark.backend("postgres", "mysql")
    # The scheduler locks with SKIP LOCKED, so the bug needs the writer to commit after the statement takes
    # its snapshot and before it locks the row, a window a test cannot time. With SKIP LOCKED patched out,
    # the selection waits on the writer's lock instead, so the commit always lands in that window. The test
    # covers how the locking read treats that commit, not the locking options the scheduler runs with.
    @mock.patch(
        "airflow.jobs.scheduler_job_runner.with_row_locks",
        autospec=True,
        side_effect=lambda query, **kwargs: with_row_locks(query, **{**kwargs, "skip_locked": False}),
    )
    def test_select_task_instances_to_queue_skips_a_task_instance_moved_out_of_scheduled_while_it_runs(
        self, mock_with_row_locks, dag_maker, mock_executors, session
    ):
        with dag_maker(dag_id="state_changed_while_selecting", session=session):
            EmptyOperator(task_id="unchanged")
            EmptyOperator(task_id="marked_success")
        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        ti_ids = {}
        for ti in dag_run.get_task_instances(session=session):
            ti.state = State.SCHEDULED
            ti_ids[ti.task_id] = ti.id
        session.commit()
        runner = SchedulerJobRunner(job=Job())
        selector_ids: list[int] = []

        def select_task_instances() -> list[str]:
            with create_session(scoped=False) as selector:
                selector_ids.append(_get_connection_id(selector))
                # Held by the selector's session from before the update below, with their SCHEDULED state.
                tis_in_session = selector.scalars(
                    select(TaskInstance).where(TaskInstance.id.in_(ti_ids.values()))
                ).all()
                assert {ti.id for ti in tis_in_session if ti in selector} == set(ti_ids.values())
                queued_tis, _ = runner._select_task_instances_to_queue_or_defer(
                    32, make_pool_stats(), set(), session=selector
                )
                selector.rollback()
                return [ti.task_id for ti in queued_tis]

        with ThreadPoolExecutor(max_workers=1) as pool, create_session(scoped=False) as writer:
            writer_id = _get_connection_id(writer)
            # The selection reads both task instances from its snapshot, then waits on these locks.
            writer.scalars(
                select(TaskInstance.id).where(TaskInstance.id.in_(ti_ids.values())).with_for_update()
            ).all()
            future = pool.submit(select_task_instances)
            deadline = time.monotonic() + 30
            while not (selector_ids and _is_waiting_for_lock(selector_ids[0], writer_id)):
                if future.done():
                    pytest.fail(f"the selection did not wait on the writer's locks: {future.result()}")
                assert time.monotonic() < deadline, "the selection did not wait on the writer's locks"
                # MySQL refreshes information_schema.innodb_trx only after it has gone unread for 100ms,
                # so polling faster keeps returning the state from before the selection waited.
                time.sleep(0.2)
            # A user marks one of the task instances success while the selection runs.
            writer.execute(
                update(TaskInstance)
                .where(TaskInstance.id == ti_ids["marked_success"])
                .values(state=TaskInstanceState.SUCCESS)
            )
            writer.commit()

            assert future.result(timeout=30) == ["unchanged"]

    def test_build_schedulable_tis_query_joins_full_rows_to_a_few_batches_of_ids(self):
        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(set(), set(), set(), set(), 7)

        (candidates,) = {
            element
            for element in visitors.iterate(query)
            if isinstance(element, Subquery) and element.name == "candidates"
        }
        (ranked,) = candidates.element.get_final_froms()
        assert set(ranked.c.keys()) == {
            "id",
            "row_num",
            "dr_max_active_tasks",
            "priority_weight_for_ordering",
            "logical_date_for_ordering",
            "region_index_for_ordering",
        }
        sql = str(candidates.element.compile(compile_kwargs={"literal_binds": True}))
        assert re.search(rf"LIMIT {7 * CANDIDATE_BATCHES}$", sql)

    @staticmethod
    def _schedule_one_task_per_dag_run(dag_maker, session, dag_ids_and_priorities):
        for dag_id, priority in dag_ids_and_priorities:
            with dag_maker(dag_id=dag_id, session=session):
                EmptyOperator(task_id="task", priority_weight=priority)
            dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
            dag_run.get_task_instance("task", session=session).state = State.SCHEDULED

    def test_build_schedulable_tis_query_keeps_the_highest_priority_candidates(self, dag_maker, session):
        # Dag ids sort lowest priority first, the order in which the ranking returns its rows (by Dag
        # run), so a LIMIT without the candidates subquery's ORDER BY would keep the lowest priorities.
        priorities = range(1, CANDIDATE_BATCHES + 2)
        self._schedule_one_task_per_dag_run(dag_maker, session, ((f"p{p:03d}", p) for p in priorities))
        session.flush()

        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(set(), set(), set(), set(), 1)

        assert [ti.dag_id for ti in session.scalars(query)] == [f"p{priorities[-1]:03d}"]

    def test_build_schedulable_tis_query_keeps_the_top_task_instances_of_a_dag_run(self, dag_maker, session):
        with dag_maker(dag_id="one_run", session=session):
            for priority in range(1, 7):
                EmptyOperator(task_id=f"p{priority}", priority_weight=priority)
        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        for ti in dag_run.get_task_instances(session=session):
            ti.state = State.SCHEDULED
        session.flush()

        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(set(), set(), set(), set(), 3)

        assert [ti.task_id for ti in session.scalars(query)] == ["p6", "p5", "p4"]

    @staticmethod
    def _select_while_locked(query, locked_ti_ids, attribute: str = "dag_id") -> list[str]:
        """Run the selection in another thread while another transaction holds ``locked_ti_ids`` locked."""

        def select_candidates():
            with create_session(scoped=False) as selecting:
                locked_query = with_row_locks(query, of=TaskInstance, session=selecting, skip_locked=True)
                return [getattr(ti, attribute) for ti in selecting.scalars(locked_query)]

        with ThreadPoolExecutor(max_workers=1) as pool, create_session(scoped=False) as locker:
            locker.execute(
                select(TaskInstance.id).where(TaskInstance.id.in_(locked_ti_ids)).with_for_update()
            ).all()
            future = pool.submit(select_candidates)
            try:
                # Fails instead of hanging if the selection waits for the locked rows.
                return future.result(timeout=10)
            finally:
                locker.rollback()

    @pytest.mark.backend("postgres", "mysql")
    def test_build_schedulable_tis_query_replaces_candidates_locked_by_other_transactions(
        self, dag_maker, session
    ):
        # CANDIDATE_BATCHES Dag runs of one candidate each (one batch of candidates per locked one, plus
        # the replacement), all locked but the lowest-priority one.
        priorities = range(CANDIDATE_BATCHES, 0, -1)
        self._schedule_one_task_per_dag_run(dag_maker, session, ((f"p{p}", p) for p in priorities))
        session.commit()
        locked = session.scalars(select(TaskInstance.id).where(TaskInstance.dag_id != "p1")).all()
        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(set(), set(), set(), set(), 1)

        assert self._select_while_locked(query, locked) == ["p1"]

    @pytest.mark.backend("postgres", "mysql")
    def test_build_schedulable_tis_query_replaces_a_locked_candidate_from_the_same_dag_run(
        self, dag_maker, session
    ):
        with dag_maker(dag_id="one_run", session=session):
            EmptyOperator(task_id="p2", priority_weight=2)
            EmptyOperator(task_id="p1", priority_weight=1)
        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        for ti in dag_run.get_task_instances(session=session):
            ti.state = State.SCHEDULED
        session.commit()
        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(set(), set(), set(), set(), 1)

        locked = [dag_run.get_task_instance("p2", session=session).id]
        assert self._select_while_locked(query, locked, attribute="task_id") == ["p1"]

    @pytest.mark.backend("postgres", "mysql")
    def test_build_schedulable_tis_query_leaves_candidates_for_other_dag_runs_when_one_is_locked(
        self, dag_maker, session
    ):
        with dag_maker(dag_id="locked", session=session):
            for i in range(CANDIDATE_BATCHES):
                EmptyOperator(task_id=f"task_{i}", priority_weight=2)
        locked_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        locked = locked_run.get_task_instances(session=session)
        for ti in locked:
            ti.state = State.SCHEDULED
        self._schedule_one_task_per_dag_run(dag_maker, session, [("unlocked", 1)])
        session.commit()
        query = SchedulerJobRunner(job=Job())._build_schedulable_tis_query(set(), set(), set(), set(), 1)

        assert self._select_while_locked(query, [ti.id for ti in locked]) == ["unlocked"]

    def test_find_executable_task_instances_task_concurrency_per_dagrun_for_first(self, dag_maker):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_task_concurrency_per_dagrun_for_first"

        with dag_maker(dag_id=dag_id):
            op1a = EmptyOperator(task_id="dummy1-a", priority_weight=2, max_active_tis_per_dagrun=1)
            op1b = EmptyOperator(task_id="dummy1-b", priority_weight=1)
        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)

        ti1a = dr1.get_task_instance(op1a.task_id, session=session)
        ti1b = dr1.get_task_instance(op1b.task_id, session=session)
        ti2a = dr2.get_task_instance(op1a.task_id, session=session)
        ti1a.state = State.RUNNING
        ti1b.state = State.SCHEDULED
        ti2a.state = State.SCHEDULED
        session.flush()

        # Schedule ti with higher priority,
        # because it's running in a different DAG run with 0 active tis
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        assert len(res) == 1
        assert res[0].key == ti2a.key

        session.rollback()

    def test_find_executable_task_instances_not_enough_task_concurrency_per_dagrun_for_first(self, dag_maker):
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = (
            "SchedulerJobTest"
            ".test_find_executable_task_instances_not_enough_task_concurrency_per_dagrun_for_first"
        )

        with dag_maker(dag_id=dag_id):
            op1a = EmptyOperator.partial(
                task_id="dummy1-a", priority_weight=2, max_active_tis_per_dagrun=1
            ).expand_kwargs([{"inputs": 1}, {"inputs": 2}])
            op1b = EmptyOperator(task_id="dummy1-b", priority_weight=1)
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti1a0 = dr.get_task_instance(op1a.task_id, session=session, map_index=0)
        ti1a1 = dr.get_task_instance(op1a.task_id, session=session, map_index=1)
        ti1b = dr.get_task_instance(op1b.task_id, session=session)
        ti1a0.state = State.RUNNING
        ti1a1.state = State.SCHEDULED
        ti1b.state = State.SCHEDULED
        session.flush()

        # Schedule ti with lower priority,
        # because the one with higher priority is limited by a concurrency limit
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1, make_pool_stats(), set(), session=session
        )
        assert len(res) == 1
        assert res[0].key == ti1b.key

        session.rollback()

    def test_find_executable_task_instances_negative_open_pool_slots(self, dag_maker):
        """
        Pools with negative open slots should not block other pools.
        Negative open slots can happen when reducing the number of total slots in a pool
        while tasks are running in that pool.
        """
        set_default_pool_slots(0)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        pool1 = Pool(pool="pool1", slots=1, include_deferred=False)
        pool2 = Pool(pool="pool2", slots=1, include_deferred=False)

        session.add(pool1)
        session.add(pool2)

        dag_id = "SchedulerJobTest.test_find_executable_task_instances_negative_open_pool_slots"
        with dag_maker(dag_id=dag_id):
            op1 = EmptyOperator(task_id="op1", pool="pool1")
            op2 = EmptyOperator(task_id="op2", pool="pool2", pool_slots=2)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti1 = dr1.get_task_instance(op1.task_id, session=session)
        ti2 = dr1.get_task_instance(op2.task_id, session=session)
        ti1.state = State.SCHEDULED
        ti2.state = State.RUNNING
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            1,
            {
                **make_pool_stats(total=0),
                **make_pool_stats("pool1", total=1),
                **make_pool_stats("pool2", total=1, running=2),
            },
            set(),
            session=session,
        )
        assert len(res) == 1
        assert res[0].key == ti1.key

        session.rollback()

    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_emit_pool_starving_tasks_metrics(self, mock_get_backend, dag_maker):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dag_id = "SchedulerJobTest.test_emit_pool_starving_tasks_metrics"
        with dag_maker(dag_id=dag_id):
            op = EmptyOperator(task_id="op", pool_slots=2)

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)

        ti = dr.get_task_instance(op.task_id, session=session)
        ti.state = State.SCHEDULED

        set_default_pool_slots(1)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(total=1), set(), session=session
        )
        assert len(res) == 0

        mock_stats.gauge.assert_has_calls(
            [
                mock.call("scheduler.tasks.starving", 1),
                mock.call(f"pool.starving_tasks.{Pool.DEFAULT_POOL_NAME}", 1),
                mock.call("pool.starving_tasks", 1, tags={"pool_name": Pool.DEFAULT_POOL_NAME}),
            ],
            any_order=True,
        )
        mock_stats.gauge.reset_mock()

        set_default_pool_slots(2)
        session.flush()

        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(total=2), set(), session=session
        )
        assert len(res) == 1

        mock_stats.gauge.assert_has_calls(
            [
                mock.call("scheduler.tasks.starving", 0),
                mock.call(f"pool.starving_tasks.{Pool.DEFAULT_POOL_NAME}", 0),
                mock.call("pool.starving_tasks", 0, tags={"pool_name": Pool.DEFAULT_POOL_NAME}),
            ],
            any_order=True,
        )

        session.rollback()
        session.close()

    @pytest.mark.parametrize(
        ("multi_team", "expected_tags"),
        [
            pytest.param("true", {"pool_name": "team_pool", "team_name": "team_a"}, id="with_team"),
            pytest.param("false", {"pool_name": "team_pool"}, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_emit_pool_metrics_team_name(self, mock_get_backend, multi_team, expected_tags, session):
        """Pool metrics include team_name only when multi_team is enabled."""
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        clear_db_teams()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        pool = Pool(pool="team_pool", slots=5, include_deferred=False, team_name="team_a")
        session.add(pool)
        session.flush()

        with conf_vars({("core", "multi_team"): multi_team}):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job)
            self.job_runner._emit_pool_metrics(session=session)

        mock_stats.gauge.assert_any_call("pool.open_slots", mock.ANY, tags=expected_tags)
        mock_stats.gauge.assert_any_call("pool.queued_slots", mock.ANY, tags=expected_tags)
        mock_stats.gauge.assert_any_call("pool.running_slots", mock.ANY, tags=expected_tags)

    @pytest.mark.parametrize(
        ("multi_team", "expected_tags"),
        [
            pytest.param(
                "true",
                {"queue": "default", "dag_id": "ti_gauge_dag", "task_id": "task1", "team_name": "ti_team"},
                id="with_team",
            ),
            pytest.param(
                "false",
                {"queue": "default", "dag_id": "ti_gauge_dag", "task_id": "task1"},
                id="without_team",
            ),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_emit_ti_metrics_team_name(self, mock_get_backend, multi_team, expected_tags, dag_maker, session):
        """TI gauge metrics include team_name only when multi_team is enabled."""
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        clear_db_teams()

        team = Team(name="ti_team")
        session.add(team)
        session.flush()

        clear_db_dag_bundles()

        bundle = DagBundleModel(name="ti_bundle")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="ti_gauge_dag", bundle_name="ti_bundle", session=session):
            EmptyOperator(task_id="task1")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instances(session=session)[0]
        ti.state = State.RUNNING
        session.flush()

        with conf_vars({("core", "multi_team"): multi_team}):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job)
            self.job_runner._emit_ti_metrics(session=session)

        mock_stats.gauge.assert_any_call("ti.running", mock.ANY, tags=expected_tags)

    def test_enqueue_task_instances_with_queued_state(self, dag_maker, session):
        dag_id = "SchedulerJobTest.test_enqueue_task_instances_with_queued_state"
        task_id_1 = "dummy"
        session = settings.Session()
        with dag_maker(dag_id=dag_id, start_date=DEFAULT_DATE, session=session):
            task1 = EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        dr1 = dag_maker.create_dagrun()
        ti1 = dr1.get_task_instance(task1.task_id, session=session)

        with patch.object(BaseExecutor, "queue_workload") as mock_queue_workload:
            self.job_runner._enqueue_task_instances_with_queued_state(
                [ti1], executor=self.job_runner.executor, session=session
            )

        assert mock_queue_workload.called
        session.rollback()

    def test_select_task_instances_to_queue_sets_external_executor_id(self, dag_maker, session):
        """external_executor_id is written to the DB in the same UPDATE that sets state=QUEUED."""
        dag_id = "SchedulerJobTest.test_executable_sets_external_executor_id"
        session = settings.Session()
        with dag_maker(dag_id=dag_id, start_date=DEFAULT_DATE, session=session):
            EmptyOperator(task_id="a_task_pre_assign")
            EmptyOperator(task_id="b_task_regular")

        class PreAssigningExecutor(MockExecutor):
            pre_assigns_external_executor_id = True
            mock_module_path = "mock.pre_assigning.executor"
            mock_alias = "pre_assigning_executor"

        regular_exec = MockExecutor()
        assert regular_exec.pre_assigns_external_executor_id is False, "Pre-condition"

        pre_assigning_exec = PreAssigningExecutor()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=(regular_exec, pre_assigning_exec))

        dr = dag_maker.create_dagrun()
        ti_pre_assign = dr.get_task_instance("a_task_pre_assign", session=session)
        ti_regular = dr.get_task_instance("b_task_regular", session=session)

        ti_regular.state = State.SCHEDULED
        ti_regular.executor = regular_exec.name.module_path
        ti_pre_assign.state = State.SCHEDULED
        ti_pre_assign.executor = pre_assigning_exec.name.module_path
        session.flush()

        returned_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        returned_tis.sort(key=lambda ti: ti.task_id)

        assert len(returned_tis) == 2

        # In-memory object (post make_transient) should carry the UUID
        assert returned_tis[0].id == ti_pre_assign.id
        assert returned_tis[0].external_executor_id is not None
        assert UUID(returned_tis[0].external_executor_id), "is valid uuid"

        # DB row should also have it (the whole point — survives a crash)
        db_value = session.scalar(
            select(TaskInstance.external_executor_id).where(TaskInstance.id == ti_pre_assign.id)
        )
        assert db_value == returned_tis[0].external_executor_id

        # In mixed-executor mode, only TIs routed to a pre-assigning executor get an external_executor_id.
        assert returned_tis[1].id == ti_regular.id
        assert returned_tis[1].external_executor_id is None

        session.rollback()

    @pytest.mark.parametrize("state", [State.FAILED, State.SUCCESS])
    def test_enqueue_task_instances_sets_ti_state_to_None_if_dagrun_in_finish_state(self, state, dag_maker):
        """This tests that task instances whose dagrun is in finished state are not queued"""
        dag_id = "SchedulerJobTest.test_enqueue_task_instances_with_queued_state"
        task_id_1 = "dummy"
        session = settings.Session()
        with dag_maker(dag_id=dag_id, start_date=DEFAULT_DATE, session=session):
            task1 = EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(state=state)
        ti = dr1.get_task_instance(task1.task_id, session=session)
        ti.state = State.SCHEDULED
        session.merge(ti)
        session.commit()

        with patch.object(BaseExecutor, "queue_workload") as mock_queue_workload:
            self.job_runner._enqueue_task_instances_with_queued_state(
                [ti], executor=self.job_runner.executor, session=session
            )
        session.flush()
        ti.refresh_from_db(session=session)
        assert ti.state == State.NONE
        mock_queue_workload.assert_not_called()

    def test_enqueue_task_instances_skips_ti_without_dag_version_id(self, dag_maker, session, caplog):
        """Task instances without dag_version_id are not enqueued and an error is logged."""
        dag_id = "SchedulerJobTest.test_enqueue_task_instances_skips_ti_without_dag_version_id"
        task_id_1 = "dummy"
        session = settings.Session()
        with dag_maker(dag_id=dag_id, start_date=DEFAULT_DATE, session=session):
            task1 = EmptyOperator(task_id=task_id_1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        dr1 = dag_maker.create_dagrun()
        ti = dr1.get_task_instance(task1.task_id, session=session)
        ti.state = State.SCHEDULED
        ti.dag_version_id = None
        session.merge(ti)
        session.commit()

        with patch.object(BaseExecutor, "queue_workload") as mock_queue_workload:
            with caplog.at_level("WARNING", logger="airflow.jobs.scheduler_job_runner"):
                self.job_runner._enqueue_task_instances_with_queued_state(
                    [ti], executor=self.job_runner.executor, session=session
                )

        mock_queue_workload.assert_not_called()
        assert any(
            "does not have a dag_version_id set, cannot be enqueued" in rec.message for rec in caplog.records
        )
        session.rollback()

    @pytest.mark.parametrize(
        ("task1_exec", "task2_exec"),
        [
            ("default_exec", "default_exec"),
            ("default_exec", "secondary_exec"),
            ("secondary_exec", "secondary_exec"),
        ],
    )
    @pytest.mark.usefixtures("mock_executors")
    def test_critical_section_queue_task_instances(self, task1_exec, task2_exec, dag_maker, session):
        dag_id = "SchedulerJobTest.test_execute_task_instances"
        # important that len(tasks) is less than max_active_tasks
        # because before scheduler._execute_task_instances would only
        # check the num tasks once so if max_active_tasks was 3,
        # we could execute arbitrarily many tasks in the second run
        with dag_maker(dag_id=dag_id, max_active_tasks=3, session=session):
            task1 = EmptyOperator(task_id="t1", executor=task1_exec)
            task2 = EmptyOperator(task_id="t2", executor=task2_exec)
            task3 = EmptyOperator(task_id="t3", executor=task2_exec)
            task4 = EmptyOperator(task_id="t4", executor=task2_exec)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # create first dag run with 3 running tasks

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)

        dr1_ti1 = dr1.get_task_instance(task1.task_id, session=session)
        dr1_ti2 = dr1.get_task_instance(task2.task_id, session=session)
        dr1_ti3 = dr1.get_task_instance(task3.task_id, session=session)
        dr1_ti4 = dr1.get_task_instance(task4.task_id, session=session)
        dr1_ti1.state = State.RUNNING
        dr1_ti2.state = State.RUNNING
        dr1_ti3.state = State.RUNNING
        dr1_ti4.state = State.SCHEDULED
        session.flush()

        def _count_tis(states):
            return session.scalar(
                select(func.count(TaskInstance.task_id)).where(
                    TaskInstance.dag_id == dag_id,
                    TaskInstance.state.in_(states),
                )
            )

        assert dr1.state == State.RUNNING
        assert _count_tis([TaskInstanceState.RUNNING]) == 3

        # create second dag run
        dr2 = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED, session=session)
        dr2_ti1 = dr2.get_task_instance(task1.task_id, session=session)
        dr2_ti2 = dr2.get_task_instance(task2.task_id, session=session)
        dr2_ti3 = dr2.get_task_instance(task3.task_id, session=session)
        dr2_ti4 = dr2.get_task_instance(task4.task_id, session=session)
        # manually set to scheduled so we can pick them up
        dr2_ti1.state = State.SCHEDULED
        dr2_ti2.state = State.SCHEDULED
        dr2_ti3.state = State.SCHEDULED
        dr2_ti4.state = State.SCHEDULED
        session.flush()

        assert dr2.state == State.RUNNING

        num_queued = _queue_and_enqueue(self.job_runner, session)
        assert num_queued == 3

        # check that max_active_tasks is respected
        assert _count_tis([TaskInstanceState.RUNNING, TaskInstanceState.QUEUED]) == 6

        # this doesn't really tell us anything since we set these values manually, but hey
        dr1_counter = Counter(x.state for x in dr1.get_task_instances(session=session))
        assert dr1_counter[State.RUNNING] == 3
        assert dr1_counter[State.SCHEDULED] == 1

        # this is the more meaningful bit
        # three of dr2's tasks should be queued since that's max active tasks
        # and max active tasks is evaluated per-dag-run
        dr2_counter = Counter(x.state for x in dr2.get_task_instances(session=session))
        assert dr2_counter[State.QUEUED] == 3
        assert dr2_counter[State.SCHEDULED] == 1

        num_queued = _queue_and_enqueue(self.job_runner, session)
        assert num_queued == 0

    @mock.patch.object(ExecuteTask, "make", autospec=True, wraps=ExecuteTask.make)
    def test_workloads_are_built_after_the_queued_state_is_committed(self, mock_make, dag_maker, session):
        with dag_maker(dag_id="build_after_commit", session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        (ti,) = dr.get_task_instances(session=session)
        ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])
        committed_states = []

        def read_committed_state(ti, **kwargs):
            # A separate connection only sees committed rows, and the same commit releases the lock.
            with create_session(scoped=False) as other_session:
                committed_states.append(
                    other_session.scalar(select(TaskInstance.state).where(TaskInstance.id == ti.id))
                )
            return mock.DEFAULT

        mock_make.side_effect = read_committed_state

        assert self.job_runner._do_scheduling(session) == 1
        assert committed_states == [TaskInstanceState.QUEUED]

    @pytest.mark.parametrize("fails", [False, True], ids=["sent", "sending-fails"])
    @mock.patch.object(TaskInstance, "emit_state_change_metric", autospec=True)
    def test_queued_metrics_are_emitted_after_the_queued_state_is_committed(
        self, mock_emit, fails, dag_maker, session
    ):
        with dag_maker(dag_id="metrics_after_commit", session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        (ti,) = dr.get_task_instances(session=session)
        ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])
        committed_states = []

        def read_committed_state(ti, new_state):
            # A separate connection only sees committed rows, and the same commit releases the lock.
            with create_session(scoped=False) as other_session:
                committed_states.append(
                    other_session.scalar(select(TaskInstance.state).where(TaskInstance.id == ti.id))
                )
            if fails:
                raise RuntimeError("metrics backend down")

        mock_emit.side_effect = read_committed_state

        if fails:
            with pytest.raises(RuntimeError, match="metrics backend down"):
                self.job_runner._do_scheduling(session)
            session.rollback()
        else:
            assert self.job_runner._do_scheduling(session) == 1

        mock_emit.assert_called_once_with(mock.ANY, TaskInstanceState.QUEUED)
        assert committed_states == [TaskInstanceState.QUEUED]
        expected_state = TaskInstanceState.SCHEDULED if fails else TaskInstanceState.QUEUED
        assert dr.get_task_instance("t1", session=session).state == expected_state
        assert len(self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK]) == (0 if fails else 1)

    @pytest.mark.parametrize(
        ("error", "raised"),
        [
            pytest.param(RuntimeError("boom"), True, id="error"),
            pytest.param(SystemExit(0), True, id="shutdown"),
            pytest.param(
                OperationalError("lock", params=None, orig=RuntimeError("55P03")),
                False,
                id="lock-not-available",
            ),
        ],
    )
    @mock.patch.object(ExecuteTask, "make", autospec=True, wraps=ExecuteTask.make)
    def test_queued_task_instances_go_back_to_scheduled_when_enqueuing_fails(
        self, mock_make, error, raised, dag_maker, session
    ):
        with dag_maker(dag_id="enqueue_fails", session=session):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        # Like CeleryExecutor: external_executor_id is set with the QUEUED state.
        self.null_exec.pre_assigns_external_executor_id = True
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])
        # The first workload reaches the executor's queue before the second one fails.
        mock_make.side_effect = [mock.DEFAULT, error]

        if raised:
            with pytest.raises(type(error)):
                self.job_runner._do_scheduling(session)
            # As create_session() does when the error leaves the scheduler loop.
            session.rollback()
        else:
            assert self.job_runner._do_scheduling(session) == 0

        assert mock_make.call_count == 2
        assert not self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK]
        assert {
            (ti.task_id, ti.state, ti.queued_by_job_id, ti.queued_dttm, ti.external_executor_id)
            for ti in dr.get_task_instances(session=session)
        } == {
            ("t1", TaskInstanceState.SCHEDULED, None, None, None),
            ("t2", TaskInstanceState.SCHEDULED, None, None, None),
        }

    @mock.patch.object(SchedulerJobRunner, "_reset_task_instances_to_scheduled", autospec=True)
    @mock.patch.object(ExecuteTask, "make", autospec=True, wraps=ExecuteTask.make)
    def test_failed_reset_keeps_the_workloads_and_raises_the_original_error(
        self, mock_make, mock_reset, dag_maker, session
    ):
        with dag_maker(dag_id="reset_fails", session=session):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])
        mock_make.side_effect = [mock.DEFAULT, RuntimeError("boom")]
        mock_reset.side_effect = RuntimeError("cannot reset")

        with pytest.raises(RuntimeError, match="boom"):
            self.job_runner._do_scheduling(session)
        session.rollback()

        mock_reset.assert_called_once()
        # Still QUEUED by this scheduler: the workload already built is kept, to be sent as usual.
        assert len(self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK]) == 1
        assert {ti.state for ti in dr.get_task_instances(session=session)} == {TaskInstanceState.QUEUED}

    @pytest.mark.parametrize("raised", [True, False], ids=["duplicate-row", "lock-not-available"])
    def test_batch_is_reset_when_flushing_the_executor_writes_fails(self, raised, dag_maker, session):
        with dag_maker(dag_id="flush_fails", session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        (ti,) = dr.get_task_instances(session=session)
        ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        queue_workload = self.null_exec.queue_workload

        def queue_workload_and_write(workload, session):
            # Like the EdgeExecutor, which writes its edge_job rows here.
            queue_workload(workload, session)
            if raised:
                session.add(Pool(pool="default_pool", slots=1, include_deferred=False))
            else:
                session.add(Log(event="queued"))

                def lock_not_available(*args, **kwargs):
                    raise OperationalError("flush", params=None, orig=RuntimeError("55P03"))

                sa_event.listen(session, "before_flush", lock_not_available, once=True)

        self.null_exec.queue_workload = queue_workload_and_write
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        if raised:
            with pytest.raises(IntegrityError):
                self.job_runner._do_scheduling(session)
            session.rollback()
        else:
            assert self.job_runner._do_scheduling(session) == 0

        assert dr.get_task_instance("t1", session=session).state == TaskInstanceState.SCHEDULED
        assert not self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK]

    @pytest.mark.parametrize("supports_uuid", [True, False], ids=["keyed-by-id", "keyed-by-coordinates"])
    @mock.patch.object(ExecuteTask, "make", autospec=True, wraps=ExecuteTask.make)
    def test_enqueuing_failure_discards_mapped_workloads_by_the_executor_key(
        self, mock_make, supports_uuid, dag_maker, session
    ):
        class CoordinateKeyedExecutor(MockExecutor):
            supports_task_instance_uuid = False

        with dag_maker(dag_id="mapped_enqueue_fails", session=session):
            MockOperator.partial(task_id="mapped").expand(arg1=[1, 2])
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        dr.task_instance_scheduling_decisions(session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        executor = MockExecutor() if supports_uuid else CoordinateKeyedExecutor()
        self.job_runner = SchedulerJobRunner(job=job, executors=[executor])
        # The workload of the first mapped task instance is queued, keyed like the executor keys it.
        mock_make.side_effect = [mock.DEFAULT, RuntimeError("boom")]

        with pytest.raises(RuntimeError, match="boom"):
            self.job_runner._do_scheduling(session)
        session.rollback()

        assert not executor.executor_queues[WorkloadType.EXECUTE_TASK]
        assert {ti.state for ti in dr.get_task_instances(session=session)} == {TaskInstanceState.SCHEDULED}

    @mock.patch.object(ExecuteTask, "make", autospec=True, wraps=ExecuteTask.make)
    def test_enqueuing_failure_discards_the_workloads_of_every_executor(self, mock_make, dag_maker, session):
        with dag_maker(dag_id="enqueue_fails_two_executors", session=session):
            EmptyOperator(task_id="t1", executor="executor_b", priority_weight=2)
            EmptyOperator(task_id="t2", executor="executor_a", priority_weight=1)
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
            ti.external_executor_id = "previous-id"
        job = Job()
        session.add(job)
        session.commit()
        executor_a, executor_b = MockExecutor(), MockExecutor()
        executor_a.name = ExecutorName(module_path="path.to.ExecutorA", alias="executor_a")
        executor_b.name = ExecutorName(module_path="path.to.ExecutorB", alias="executor_b")
        # Only executor_a's task instances get an external_executor_id with the QUEUED state.
        executor_a.pre_assigns_external_executor_id = True
        self.job_runner = SchedulerJobRunner(job=job, executors=[executor_a, executor_b])
        # t1's workload reaches the queue of executor_b, the second executor, before t2's fails.
        mock_make.side_effect = [mock.DEFAULT, RuntimeError("boom")]

        with pytest.raises(RuntimeError, match="boom"):
            self.job_runner._do_scheduling(session)
        session.rollback()

        assert [call.args[0].task_id for call in mock_make.call_args_list] == ["t1", "t2"]
        assert not executor_a.executor_queues[WorkloadType.EXECUTE_TASK]
        assert not executor_b.executor_queues[WorkloadType.EXECUTE_TASK]
        assert {
            (ti.task_id, ti.state, ti.external_executor_id) for ti in dr.get_task_instances(session=session)
        } == {
            ("t1", TaskInstanceState.SCHEDULED, "previous-id"),
            ("t2", TaskInstanceState.SCHEDULED, None),
        }

    @staticmethod
    def _schedule_dag_runs_with_a_mapped_task(dag_maker, session, num_runs: int = 2) -> list[DagRun]:
        with dag_maker(dag_id="mapped_runs", session=session):
            MockOperator.partial(task_id="mapped").expand(arg1=[1, 2])
            EmptyOperator(task_id="plain")
        dag_runs = [dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)]
        while len(dag_runs) < num_runs:
            dag_runs.append(
                dag_maker.create_dagrun_after(dag_runs[-1], run_type=DagRunType.SCHEDULED, session=session)
            )
        for dr in dag_runs:
            dr.task_instance_scheduling_decisions(session=session)
            for ti in dr.get_task_instances(session=session):
                # Mapped task instances have a region, which their log address is read from.
                assert (ti.region_id != SENTINEL_REGION_ID) == (ti.task_id == "mapped")
                ti.state = TaskInstanceState.SCHEDULED
        return dag_runs

    @staticmethod
    def _delete_dag_run(dr: DagRun) -> None:
        with create_session(scoped=False) as other_session:
            # Fail instead of hanging if the scheduler's transaction holds a lock this needs.
            if get_dialect_name(other_session) == "postgresql":
                other_session.execute(text("SET LOCAL lock_timeout = '5s'"))
            other_session.execute(
                delete(DagRun).where(DagRun.dag_id == dr.dag_id, DagRun.run_id == dr.run_id)
            )

    def _enqueued_task_instance_ids(self) -> set[UUID]:
        assert self.null_exec is not None
        return {
            workload.ti.id
            for workload in self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK].values()
            if isinstance(workload, ExecuteTask)
        }

    @mock.patch.object(
        SchedulerJobRunner,
        "_enqueue_workloads",
        autospec=True,
        wraps=SchedulerJobRunner._enqueue_workloads,
    )
    def test_task_instances_changed_after_they_are_queued_are_not_enqueued(
        self, mock_enqueue, dag_maker, session
    ):
        deleted_run, kept_run = self._schedule_dag_runs_with_a_mapped_task(dag_maker, session)
        job, other_job = Job(), Job()
        session.add_all([job, other_job])
        session.commit()
        kept_tis = kept_run.get_task_instances(session=session)
        marked_success = next(ti.id for ti in kept_tis if ti.task_id == "plain")
        adopted, still_queued = sorted((ti.id for ti in kept_tis if ti.task_id == "mapped"), key=str)
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        def change_the_batch_after_the_commit(*args, **kwargs):
            self._delete_dag_run(deleted_run)
            with create_session(scoped=False) as other_session:
                other_session.execute(
                    update(TaskInstance)
                    .where(TaskInstance.id == marked_success)
                    .values(state=TaskInstanceState.SUCCESS)
                )
                other_session.execute(
                    update(TaskInstance)
                    .where(TaskInstance.id == adopted)
                    .values(queued_by_job_id=other_job.id)
                )
            return mock.DEFAULT

        mock_enqueue.side_effect = change_the_batch_after_the_commit

        assert self.job_runner._do_scheduling(session) == 1
        assert self._enqueued_task_instance_ids() == {still_queued}

    @mock.patch(
        "airflow.jobs.scheduler_job_runner.prepare_task_log_contexts",
        autospec=True,
        wraps=prepare_task_log_contexts,
    )
    @pytest.mark.parametrize("num_deleted", [1, 2], ids=["one-run-deleted", "two-runs-deleted"])
    def test_task_instances_deleted_while_their_workloads_are_built_are_not_enqueued(
        self, mock_prepare, num_deleted, dag_maker, session
    ):
        *deleted_runs, kept_run = self._schedule_dag_runs_with_a_mapped_task(
            dag_maker, session, num_runs=num_deleted + 1
        )
        job = Job()
        session.add(job)
        session.commit()
        kept_ids = {ti.id for ti in kept_run.get_task_instances(session=session)}
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        def delete_dag_runs_while_building(*args, **kwargs):
            for dr in deleted_runs:
                self._delete_dag_run(dr)
            return mock.DEFAULT

        mock_prepare.side_effect = delete_dag_runs_while_building

        assert self.job_runner._do_scheduling(session) == len(kept_ids)
        # The task instances without a region of the deleted Dag runs are dropped with the mapped ones.
        assert self._enqueued_task_instance_ids() == kept_ids
        assert mock_prepare.call_count == 1

    @mock.patch(
        "airflow.jobs.scheduler_job_runner.prepare_task_log_contexts",
        autospec=True,
        wraps=prepare_task_log_contexts,
    )
    def test_dag_deleted_while_workloads_are_built_with_a_pinned_bundle_version(
        self, mock_prepare, dag_maker, session
    ):
        with dag_maker(dag_id="pinned_bundle", session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        (ti,) = dr.get_task_instances(session=session)
        ti.state = TaskInstanceState.SCHEDULED
        dr.bundle_version = "v1"
        dr.created_dag_version.bundle_version = "v1"
        dr.created_dag_version.version_data = {"manifest": "v1"}
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        def delete_dag_while_building(*args, **kwargs):
            with create_session(scoped=False) as other_session:
                delete_dag("pinned_bundle", session=other_session)
            return mock.DEFAULT

        mock_prepare.side_effect = delete_dag_while_building

        # Everything ExecuteTask.make() reads was loaded with the batch, so building does not fail. The
        # workload is sent, and the server rejects the start of the deleted task instance.
        assert self.job_runner._do_scheduling(session) == 1
        (workload,) = self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK].values()
        assert (workload.bundle_info.version, workload.bundle_info.version_data) == ("v1", {"manifest": "v1"})

    @pytest.mark.parametrize(
        "error",
        [SystemExit(0), OperationalError("commit", params=None, orig=RuntimeError("connection lost"))],
        ids=["shutdown", "connection-lost"],
    )
    def test_batch_is_not_put_back_after_its_final_commit(self, error, dag_maker, session):
        with dag_maker(dag_id="fails_after_commit", session=session):
            EmptyOperator(task_id="t1")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        (ti,) = dr.get_task_instances(session=session)
        ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])
        queued_tis, _ = self.job_runner._critical_section_queue_task_instances(session=session)
        session.commit()
        guard = mock.create_autospec(CommitProhibitorGuard, instance=True)

        def commit_then_fail():
            session.commit()
            raise error

        guard.commit.side_effect = commit_then_fail

        with pytest.raises(type(error)):
            self.job_runner._enqueue_workloads_or_reset(queued_tis, guard=guard, session=session)

        assert dr.get_task_instance("t1", session=session).state == TaskInstanceState.QUEUED
        assert len(self.null_exec.executor_queues[WorkloadType.EXECUTE_TASK]) == 1

    @pytest.mark.backend("postgres", "mysql")
    def test_enqueuing_does_not_wait_for_task_instance_row_locks(self, dag_maker, session):
        with dag_maker(dag_id="locked_elsewhere", session=session):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])
        queued_tis, _ = self.job_runner._critical_section_queue_task_instances(session=session)
        session.commit()
        mysql = get_dialect_name(session) == "mysql"

        with create_session(scoped=False) as other_session:
            # Another transaction holds the row lock of one task instance of the batch.
            other_session.scalars(
                select(TaskInstance.id).where(TaskInstance.id == queued_tis[0].id).with_for_update()
            ).all()
            # A wait would raise a lock error after a second instead of blocking the test.
            if mysql:
                session.execute(text("SET SESSION innodb_lock_wait_timeout = 1"))
            else:
                session.execute(text("SET LOCAL lock_timeout = '1s'"))
            try:
                assert self.job_runner._enqueue_workloads(queued_tis, session=session) == 2
            finally:
                if mysql:
                    session.execute(text("SET SESSION innodb_lock_wait_timeout = DEFAULT"))
                session.rollback()
                other_session.rollback()

        assert self._enqueued_task_instance_ids() == {ti.id for ti in queued_tis}

    @pytest.mark.backend("postgres", "mysql")
    @mock.patch.object(ExecuteTask, "make", autospec=True, wraps=ExecuteTask.make)
    def test_reset_skips_a_task_instance_locked_elsewhere_and_keeps_its_workload(
        self, mock_make, dag_maker, session
    ):
        with dag_maker(dag_id="reset_locked_elsewhere", session=session):
            EmptyOperator(task_id="t1", priority_weight=2)
            EmptyOperator(task_id="t2", priority_weight=1)
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SCHEDULED
        job = Job()
        session.add(job)
        session.commit()
        t1_id = dr.get_task_instance("t1", session=session).id
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        with create_session(scoped=False) as other_session:
            # If the reset waited for the lock, this releases it after 10 s instead of blocking the test,
            # and t1 would be reset too.
            release = threading.Timer(10, other_session.rollback)

            def lock_t1_then_fail(ti, **kwargs):
                if ti.task_id == "t1":
                    return mock.DEFAULT
                # Another transaction holds t1 while the batch is reset.
                other_session.scalars(
                    select(TaskInstance.id).where(TaskInstance.id == t1_id).with_for_update()
                ).all()
                release.start()
                raise RuntimeError("boom")

            mock_make.side_effect = lock_t1_then_fail
            try:
                with pytest.raises(RuntimeError, match="boom"):
                    self.job_runner._do_scheduling(session)
            finally:
                release.cancel()
                other_session.rollback()
                session.rollback()

        assert {ti.task_id: ti.state for ti in dr.get_task_instances(session=session)} == {
            "t1": TaskInstanceState.QUEUED,
            "t2": TaskInstanceState.SCHEDULED,
        }
        # t1 is still QUEUED by this scheduler: its workload is kept, to be sent as usual.
        assert self._enqueued_task_instance_ids() == {t1_id}

    @pytest.mark.parametrize(
        "pre_assigns", [False, True], ids=["executor-id-kept", "pre-assigned-id-cleared"]
    )
    def test_reset_task_instances_to_scheduled_leaves_the_ones_that_changed(
        self, pre_assigns, dag_maker, session
    ):
        with dag_maker(dag_id="reset_queued", session=session):
            EmptyOperator(task_id="unchanged")
            EmptyOperator(task_id="running")
            EmptyOperator(task_id="queued_by_other_job")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, session=session)
        job, other_job = Job(), Job()
        session.add_all([job, other_job])
        session.flush()
        tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
        queued_dttm = timezone.utcnow()
        for ti in tis.values():
            ti.state = TaskInstanceState.QUEUED
            ti.queued_dttm = queued_dttm
            ti.queued_by_job_id = job.id
            ti.external_executor_id = "executor-id"
        tis["running"].state = TaskInstanceState.RUNNING
        tis["queued_by_other_job"].queued_by_job_id = other_job.id
        session.flush()
        self.null_exec.pre_assigns_external_executor_id = pre_assigns
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        assert self.job_runner._reset_task_instances_to_scheduled(list(tis.values()), session=session) == {
            tis["unchanged"].id
        }

        session.expire_all()
        assert {
            (ti.task_id, ti.state, ti.queued_by_job_id, ti.queued_dttm, ti.external_executor_id)
            for ti in dr.get_task_instances(session=session)
        } == {
            ("unchanged", TaskInstanceState.SCHEDULED, None, None, None if pre_assigns else "executor-id"),
            ("running", TaskInstanceState.RUNNING, job.id, queued_dttm, "executor-id"),
            ("queued_by_other_job", TaskInstanceState.QUEUED, other_job.id, queued_dttm, "executor-id"),
        }

    def test_execute_task_instances_limit_second_executor(self, dag_maker, mock_executors):
        dag_id = "SchedulerJobTest.test_execute_task_instances_limit"
        task_id_1 = "dummy_task"
        task_id_2 = "dummy_task_2"
        session = settings.Session()
        # important that len(tasks) is less than max_active_tasks
        # because before scheduler._execute_task_instances would only
        # check the num tasks once so if max_active_tasks was 3,
        # we could execute arbitrarily many tasks in the second run
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id=task_id_1, executor="default_exec")
            task2 = EmptyOperator(task_id=task_id_2, executor="secondary_exec")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        def _create_dagruns():
            dagrun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.RUNNING)
            yield dagrun
            for _ in range(3):
                dagrun = dag_maker.create_dagrun_after(
                    dagrun,
                    run_type=DagRunType.SCHEDULED,
                    state=State.RUNNING,
                )
                yield dagrun

        tis1 = []
        tis2 = []
        for dr in _create_dagruns():
            ti1 = dr.get_task_instance(task1.task_id, session=session)
            tis1.append(ti1)
            ti2 = dr.get_task_instance(task2.task_id, session=session)
            tis2.append(ti2)
            ti1.state = State.SCHEDULED
            ti2.state = State.SCHEDULED
            session.flush()
        scheduler_job.max_tis_per_query = 6
        # First pass we'll grab 6 of the 8 tasks (limited by max_tis_per_query)
        res = _queue_and_enqueue(self.job_runner, session)
        assert res == 6
        session.flush()
        for ti in tis1[:3] + tis2[:3]:
            ti.refresh_from_db(session=session)
            assert ti.state == TaskInstanceState.QUEUED
        for ti in tis1[3:] + tis2[3:]:
            ti.refresh_from_db(session=session)
            assert ti.state == TaskInstanceState.SCHEDULED

        # The remaining TIs are queued
        res = _queue_and_enqueue(self.job_runner, session)
        assert res == 2
        session.flush()

        for ti in tis1 + tis2:
            ti.refresh_from_db(session=session)
            assert ti.state == State.QUEUED

    @pytest.mark.parametrize(
        ("task1_exec", "task2_exec"),
        [
            ("default_exec", "default_exec"),
            ("default_exec", "secondary_exec"),
            ("secondary_exec", "secondary_exec"),
        ],
    )
    def test_execute_task_instances_limit(self, task1_exec, task2_exec, dag_maker, mock_executors):
        dag_id = "SchedulerJobTest.test_execute_task_instances_limit"
        task_id_1 = "dummy_task"
        task_id_2 = "dummy_task_2"
        session = settings.Session()
        # important that len(tasks) is less than max_active_tasks
        # because before scheduler._execute_task_instances would only
        # check the num tasks once so if max_active_tasks was 3,
        # we could execute arbitrarily many tasks in the second run
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id=task_id_1, executor=task1_exec)
            task2 = EmptyOperator(task_id=task_id_2, executor=task2_exec)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        def _create_dagruns():
            dagrun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.RUNNING)
            yield dagrun
            for _ in range(3):
                dagrun = dag_maker.create_dagrun_after(
                    dagrun,
                    run_type=DagRunType.SCHEDULED,
                    state=State.RUNNING,
                )
                yield dagrun

        tis = []
        for dr in _create_dagruns():
            ti1 = dr.get_task_instance(task1.task_id, session=session)
            tis.append(ti1)
            ti2 = dr.get_task_instance(task2.task_id, session=session)
            tis.append(ti2)
            ti1.state = State.SCHEDULED
            ti2.state = State.SCHEDULED
            session.flush()
        scheduler_job.max_tis_per_query = 2

        total_enqueued = _queue_and_enqueue(self.job_runner, session)
        assert total_enqueued == 2

    def test_execute_task_instances_limit_slots(self, dag_maker, mock_executors):
        dag_id = "SchedulerJobTest.test_execute_task_instances_limit"
        task_id_1 = "dummy_task"
        task_id_2 = "dummy_task_2"
        session = settings.Session()
        # important that len(tasks) is less than max_active_tasks
        # because before scheduler._execute_task_instances would only
        # check the num tasks once so if max_active_tasks was 3,
        # we could execute arbitrarily many tasks in the second run
        with dag_maker(dag_id=dag_id, max_active_tasks=16, session=session):
            task1 = EmptyOperator(task_id=task_id_1, executor="default_exec")
            task2 = EmptyOperator(task_id=task_id_2, executor="secondary_exec")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        def _create_dagruns():
            dagrun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.RUNNING)
            yield dagrun
            for _ in range(3):
                dagrun = dag_maker.create_dagrun_after(
                    dagrun,
                    run_type=DagRunType.SCHEDULED,
                    state=State.RUNNING,
                )
                yield dagrun

        tis = []
        for dr in _create_dagruns():
            ti1 = dr.get_task_instance(task1.task_id, session=session)
            tis.append(ti1)
            ti2 = dr.get_task_instance(task2.task_id, session=session)
            tis.append(ti2)
            ti1.state = State.SCHEDULED
            ti2.state = State.SCHEDULED
            session.flush()

        scheduler_job.max_tis_per_query = 8
        self.job_runner.executor.slots_available = 2  # Limit only the default executor to 2 slots.
        # Check that we don't "overfill" an executor when the max tis per query is larger than slots
        # available. Of the 8 tasks returned by the query, the default executor will only take 2 and the
        # secondary executor will take 4 (since only 4 of the 8 TIs in the result will be for that executor)
        res = _queue_and_enqueue(self.job_runner, session)
        assert res == 6

        self.job_runner.executor.slots_available = 6  # The default executor has more slots freed now and
        # will take the other two TIs.
        res = _queue_and_enqueue(self.job_runner, session)
        assert res == 2

    def test_execute_task_instances_unlimited(self, dag_maker, mock_executor):
        """Test that max_tis_per_query=0 is unlimited"""
        dag_id = "SchedulerJobTest.test_execute_task_instances_unlimited"
        task_id_1 = "dummy_task"
        task_id_2 = "dummy_task_2"
        session = settings.Session()

        with dag_maker(dag_id=dag_id, max_active_tasks=1024, session=session):
            task1 = EmptyOperator(task_id=task_id_1)
            task2 = EmptyOperator(task_id=task_id_2)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        def _create_dagruns():
            dagrun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.RUNNING)
            yield dagrun
            for _ in range(19):
                dagrun = dag_maker.create_dagrun_after(
                    dagrun,
                    run_type=DagRunType.SCHEDULED,
                    state=State.RUNNING,
                )
                yield dagrun

        for dr in _create_dagruns():
            ti1 = dr.get_task_instance(task1.task_id, session=session)
            ti2 = dr.get_task_instance(task2.task_id, session=session)
            ti1.state = State.SCHEDULED
            ti2.state = State.SCHEDULED
            session.flush()
        scheduler_job.max_tis_per_query = 0
        self.job_runner.executor.parallelism = 32
        self.job_runner.executor.slots_available = 31

        res = _queue_and_enqueue(self.job_runner, session)
        # 20 dag runs * 2 tasks each = 40, but limited by number of slots available
        assert res == 31
        session.rollback()

    @pytest.mark.parametrize(
        ("task1_exec", "task2_exec"),
        [
            ("default_exec", "default_exec"),
            ("default_exec", "secondary_exec"),
            ("secondary_exec", "secondary_exec"),
        ],
    )
    def test_execute_task_instances_unlimited_multiple_executors(
        self, task1_exec, task2_exec, dag_maker, mock_executors
    ):
        """Test that max_tis_per_query=0 is unlimited"""
        dag_id = "SchedulerJobTest.test_execute_task_instances_unlimited"
        task_id_1 = "dummy_task"
        task_id_2 = "dummy_task_2"
        session = settings.Session()

        with dag_maker(dag_id=dag_id, max_active_tasks=1024, session=session):
            task1 = EmptyOperator(task_id=task_id_1, executor=task1_exec)
            task2 = EmptyOperator(task_id=task_id_2, executor=task2_exec)

        scheduler_job = Job()
        with conf_vars({("core", "parallelism"): "40"}):
            # 40 dag runs * 2 tasks each = 80. Two executors have capacity for 61 concurrent jobs, but they
            # together respect core.parallelism and will not run more in aggregate then that allows.
            self.job_runner = SchedulerJobRunner(job=scheduler_job)

        def _create_dagruns():
            dagrun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.RUNNING)
            yield dagrun
            for _ in range(40):
                dagrun = dag_maker.create_dagrun_after(
                    dagrun,
                    run_type=DagRunType.SCHEDULED,
                    state=State.RUNNING,
                )
                yield dagrun

        for dr in _create_dagruns():
            ti1 = dr.get_task_instance(task1.task_id, session=session)
            ti2 = dr.get_task_instance(task2.task_id, session=session)
            ti1.state = State.SCHEDULED
            ti2.state = State.SCHEDULED
            session.flush()
        scheduler_job.max_tis_per_query = 0
        for executor in mock_executors:
            executor.parallelism = 32
            executor.slots_available = 31

        total_enqueued = 0
        total_enqueued += _queue_and_enqueue(self.job_runner, session)

        if task1_exec != task2_exec:
            # Two executors will execute up to core parallelism
            assert total_enqueued == 40
        else:
            # A single executor will only run up to its available slots
            assert total_enqueued == 31
        session.rollback()

    @conf_vars({("scheduler", "parsing_cleanup_interval"): "123"})
    @mock.patch.object(EventScheduler, "call_regular_interval", autospec=True)
    def test_dag_processor_maintenance_runs_on_the_parsing_cleanup_interval(self, call_regular_interval):
        scheduler_job = Job()
        scheduler_job.heartbeat = mock.create_autospec(scheduler_job.heartbeat)
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
        )

        self.job_runner._run_scheduler_loop()

        call_regular_interval.assert_any_call(mock.ANY, 123.0, cleanup_processor_metadata, non_fatal=True)

    @mock.patch.object(EventScheduler, "call_regular_interval", autospec=True)
    def test_partition_wait_warnings_run_every_minute_without_stopping_scheduling(
        self, call_regular_interval
    ):
        scheduler_job = Job()
        scheduler_job.heartbeat = mock.create_autospec(scheduler_job.heartbeat)
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
        )

        self.job_runner._run_scheduler_loop()

        call_regular_interval.assert_any_call(
            mock.ANY, 60.0, self.job_runner._asset_partition_wait_monitor.check, non_fatal=True
        )

    @conf_vars({("scheduler", "task_queued_timeout_check_interval"): "123"})
    @mock.patch.object(EventScheduler, "call_regular_interval", autospec=True)
    def test_stuck_callback_sweep_runs_on_the_queued_timeout_check_interval(self, call_regular_interval):
        scheduler_job = Job()
        scheduler_job.heartbeat = mock.create_autospec(scheduler_job.heartbeat)
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
        )

        self.job_runner._run_scheduler_loop()

        call_regular_interval.assert_any_call(
            mock.ANY, 123.0, self.job_runner._handle_callbacks_stuck_in_queued, non_fatal=True
        )

    @mock.patch.object(EventScheduler, "call_regular_interval", autospec=True)
    def test_partition_cap_callback_registered_non_fatal(self, call_regular_interval):
        scheduler_job = Job()
        scheduler_job.heartbeat = mock.create_autospec(scheduler_job.heartbeat)
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
        )

        self.job_runner._run_scheduler_loop()

        call_regular_interval.assert_any_call(
            mock.ANY, 60.0, self.job_runner._report_partition_cap_backlog, non_fatal=True
        )

    @mock.patch.object(EventScheduler, "call_regular_interval", autospec=True)
    def test_paused_dag_sweep_registered_non_fatal(self, call_regular_interval):
        scheduler_job = Job()
        scheduler_job.heartbeat = mock.create_autospec(scheduler_job.heartbeat)
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
        )

        self.job_runner._run_scheduler_loop()

        call_regular_interval.assert_any_call(
            mock.ANY, 60.0, self.job_runner._update_dag_run_state_for_paused_dags, non_fatal=True
        )

    def test_adopt_or_reset_orphaned_tasks(self, dag_maker, session):
        with dag_maker("test_execute_helper_reset_orphaned_tasks", session=session):
            op1 = EmptyOperator(task_id="op1")

        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti.state = State.QUEUED
        ti.queued_by_job_id = scheduler_job.id
        session.flush()

        dr2 = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED)
        ti2 = dr2.get_task_instance(task_id=op1.task_id, session=session)
        ti2.state = State.QUEUED
        ti2.queued_by_job_id = scheduler_job.id
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=0)
        self.job_runner.adopt_or_reset_orphaned_tasks()

        ti = dr.get_task_instance(task_id=op1.task_id, session=session)

        assert ti.state == State.NONE

        ti2 = dr2.get_task_instance(task_id=op1.task_id, session=session)
        assert ti2.state == State.NONE, "Tasks run by Backfill Jobs should be treated the same"

    def test_adopt_or_reset_orphaned_tasks_loads_state_for_reset_logging(
        self, dag_maker, session, mock_executor
    ):
        with dag_maker("test_adopt_or_reset_orphaned_tasks_loads_state_for_reset_logging", session=session):
            op1 = EmptyOperator(task_id="op1")

        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti.state = State.QUEUED
        ti.queued_by_job_id = scheduler_job.id
        session.commit()
        session.expunge_all()

        def refuse_adoption(tis):
            assert len(tis) == 1
            # ``repr(ti)`` in the reset path reads both ``state`` and ``region_index``; the query
            # must load both so the reset log stays accurate (and never lazy-loads on detach).
            unloaded = inspect(tis[0]).unloaded
            assert "state" not in unloaded
            assert "region_index" not in unloaded
            # repr must render the real state, not the ``<deferred>`` fallback.
            assert "queued" in repr(tis[0])
            return tis

        mock_executor.try_adopt_task_instances.side_effect = refuse_adoption

        self.job_runner = SchedulerJobRunner(job=Job(), num_runs=0)

        assert self.job_runner.adopt_or_reset_orphaned_tasks(session=session) == 1

    def test_adopt_or_reset_orphaned_tasks_multiple_executors(self, dag_maker, mock_executors):
        """
        Test that with multiple executors configured tasks are sorted correctly and handed off to the
        correct executor for adoption.
        """
        session = settings.Session()
        with dag_maker("test_execute_helper_reset_orphaned_tasks_multiple_executors"):
            op1 = EmptyOperator(task_id="op1")
            op2 = EmptyOperator(task_id="op2", executor="default_exec")
            op3 = EmptyOperator(task_id="op3", executor="secondary_exec")

        dr = dag_maker.create_dagrun()
        scheduler_job = Job()
        session.add(scheduler_job)
        session.commit()
        ti1 = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti2 = dr.get_task_instance(task_id=op2.task_id, session=session)
        ti3 = dr.get_task_instance(task_id=op3.task_id, session=session)
        tis = [ti1, ti2, ti3]
        for ti in tis:
            ti.state = State.QUEUED
            ti.queued_by_job_id = scheduler_job.id
        session.commit()

        new_scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=new_scheduler_job, num_runs=0)

        self.job_runner.adopt_or_reset_orphaned_tasks()

        # Default executor is called for ti1 (no explicit executor override uses default) and ti2 (where we
        # explicitly marked that for execution by the default executor)
        try:
            mock_executors[0].try_adopt_task_instances.assert_called_once_with([ti1, ti2])
        except AssertionError:
            # The order of the TIs given to try_adopt_task_instances is not consistent, so check the other
            # order first before allowing AssertionError to fail the test
            mock_executors[0].try_adopt_task_instances.assert_called_once_with([ti2, ti1])

        # Second executor called for ti3
        mock_executors[1].try_adopt_task_instances.assert_called_once_with([ti3])

    def test_adopt_sets_last_heartbeat_on_adopt(self, dag_maker, session, mock_executor):
        with dag_maker("test_adopt_sets_last_heartbeat_on_adopt", session=session):
            op1 = EmptyOperator(task_id="op1")

        old_scheduler_job = Job()
        session.add(old_scheduler_job)
        session.flush()

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        ti = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti.state = State.QUEUED
        ti.queued_by_job_id = old_scheduler_job.id
        ti.last_heartbeat_at = None
        session.commit()

        # Executor adopts all TIs (returns empty list to reset), so TI is adopted
        mock_executor.try_adopt_task_instances.return_value = []

        new_scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=new_scheduler_job, num_runs=0)
        self.job_runner.adopt_or_reset_orphaned_tasks(session=session)

        ti.refresh_from_db(session=session)
        assert ti.state == State.QUEUED
        assert ti.queued_by_job_id == new_scheduler_job.id
        assert ti.last_heartbeat_at is not None

    def test_adopt_sets_dagrun_conf_when_none(self, dag_maker, session, mock_executor):
        with dag_maker("test_adopt_sets_dagrun_conf_when_none", session=session):
            op1 = EmptyOperator(task_id="op1")

        old_scheduler_job = Job()
        session.add(old_scheduler_job)
        session.flush()

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        # Ensure conf starts as None
        dr.conf = None
        session.merge(dr)
        session.flush()
        dr = session.scalar(select(DagRun).where(DagRun.id == dr.id))
        assert dr.conf is None

        ti = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti.state = State.QUEUED
        ti.queued_by_job_id = old_scheduler_job.id
        session.commit()

        # Executor adopts all TIs (returns empty list to reset), so TI is adopted
        mock_executor.try_adopt_task_instances.return_value = []

        new_scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=new_scheduler_job, num_runs=0)
        self.job_runner.adopt_or_reset_orphaned_tasks(session=session)

        # DagRun.conf should be set to {} on adoption when it was None
        session.refresh(dr)
        assert dr.conf == {}

    @pytest.mark.parametrize("adopt", [False, True], ids=["reset", "adopt"])
    def test_adopt_or_reset_orphaned_tasks_queries_do_not_grow_with_orphans(self, dag_maker, session, adopt):
        class AdoptingExecutor(MockExecutor):
            def try_adopt_task_instances(self, tis):
                # Columns that adoption code of remote executors reads, besides the routing and the
                # adoption bookkeeping of the scheduler.
                self.adopted = tis
                self.read = [(ti.queue, ti.queued_by_job_id) for ti in tis]
                return []

        query_counts = []
        for num_runs, num_tasks in ((1, 1), (5, 3)):
            with dag_maker(f"test_orphans_{adopt}_{num_runs}", session=session):
                for i in range(num_tasks):
                    EmptyOperator(task_id=f"task_{i}")
            old_job = Job()
            session.add(old_job)
            session.flush()
            dag_run = dag_maker.create_dagrun(run_type=DagRunType.MANUAL)
            dag_runs = [dag_run]
            for _ in range(num_runs - 1):
                dag_run = dag_maker.create_dagrun_after(dag_run, run_type=DagRunType.MANUAL)
                dag_runs.append(dag_run)
            orphans = [ti for dag_run in dag_runs for ti in dag_run.get_task_instances(session=session)]
            for ti in orphans:
                ti.state = State.RUNNING
                ti.queued_by_job_id = old_job.id
            session.commit()
            # Load the orphans the way the scheduler does, not from the identity map.
            session.expunge_all()
            # Running, so the next iteration does not treat the task instances it adopted as orphans.
            new_job = Job(state=JobState.RUNNING)
            session.add(new_job)
            session.flush()
            executor = AdoptingExecutor() if adopt else MockExecutor()
            self.job_runner = SchedulerJobRunner(job=new_job, executors=[executor])

            # Counted on the engine, so statements flushed by the session count too.
            with count_queries() as result:
                num_reset = self.job_runner.adopt_or_reset_orphaned_tasks(session=session)
            if adopt:
                # Left to the executors that read them, as before.
                assert all(
                    {"executor_config", "next_method", "next_kwargs"} <= inspect(ti).unloaded
                    for ti in executor.adopted
                )
            session.commit()

            query_counts.append(sum(result.values()))
            current = [ti for dag_run in dag_runs for ti in dag_run.get_task_instances(session=session)]
            assert len(current) == num_runs * num_tasks
            if adopt:
                assert num_reset == 0
                assert {(ti.state, ti.queued_by_job_id) for ti in current} == {(State.RUNNING, new_job.id)}
            else:
                assert num_reset == num_runs * num_tasks
                assert {(ti.state, ti.try_number) for ti in current} == {(None, 1)}

        assert query_counts[0] == query_counts[1]

    @time_machine.travel("2026-11-16 12:00:00+00:00", tick=False)
    @mock.patch("airflow.jobs.scheduler_job_runner._ADOPTED_TI_UPDATE_CHUNK_SIZE", 2)
    def test_adopt_or_reset_orphaned_tasks_records_adoption_per_batch(self, dag_maker, session):
        with dag_maker("test_adopt_or_reset_orphaned_tasks_records_adoption_per_batch", session=session):
            for i in range(5):
                EmptyOperator(task_id=f"task_{i}")
        old_job = Job()
        session.add(old_job)
        session.flush()
        dag_run = dag_maker.create_dagrun(run_type=DagRunType.MANUAL)
        heartbeat = timezone.utcnow() - datetime.timedelta(minutes=1)
        for ti in dag_run.get_task_instances(session=session):
            ti.state = State.RUNNING
            ti.queued_by_job_id = old_job.id
            # Two task instances without a heartbeat, as queued ones or ones from Airflow 2.
            ti.last_heartbeat_at = None if ti.task_id in ("task_0", "task_1") else heartbeat
        session.commit()
        new_job = Job(state=JobState.RUNNING)
        session.add(new_job)
        session.flush()

        class AdoptingExecutor(MockExecutor):
            def try_adopt_task_instances(self, tis):
                return []

        self.job_runner = SchedulerJobRunner(job=new_job, executors=[AdoptingExecutor()])
        updates = []

        def capture_task_instance_updates(conn, cursor, statement, parameters, context, executemany):
            if statement.startswith("UPDATE task_instance"):
                updates.append(executemany)

        engine = session.get_bind()
        sa_event.listen(engine, "before_cursor_execute", capture_task_instance_updates)
        try:
            assert self.job_runner.adopt_or_reset_orphaned_tasks(session=session) == 0
        finally:
            sa_event.remove(engine, "before_cursor_execute", capture_task_instance_updates)

        # One statement for each batch of 2, none per row.
        assert updates == [False, False, False]
        now = timezone.utcnow()
        expected = {f"task_{i}": (new_job.id, now if i < 2 else heartbeat, now) for i in range(5)}

        def get_adoption(tis):
            return {ti.task_id: (ti.queued_by_job_id, ti.last_heartbeat_at, ti.updated_at) for ti in tis}

        adopted = dag_run.get_task_instances(session=session)
        assert get_adoption(adopted) == expected
        assert not any(session.is_modified(ti) for ti in adopted)
        session.expire_all()
        assert get_adoption(dag_run.get_task_instances(session=session)) == expected

    def test_purge_without_heartbeat_skips_when_missing_dag_version(self, dag_maker, session, caplog):
        with dag_maker("test_purge_without_heartbeat_skips_when_missing_dag_version", session=session):
            EmptyOperator(task_id="task")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        ti = dag_run.get_task_instance(task_id="task", session=session)
        ti.state = TaskInstanceState.RUNNING
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(hours=1)
        # Simulate missing dag_version (legacy Airflow 2 task)
        ti.dag_version_id = None
        session.merge(ti)
        session.commit()

        with caplog.at_level("INFO", logger="airflow.jobs.scheduler_job_runner"):
            self.job_runner._purge_task_instances_without_heartbeats([ti], session=session)

        # dag_version_id should be backfilled from the latest DagVersion in the DB
        # (dag_maker creates one) and the callback should be sent
        assert any("Backfilled dag_version_id" in rec.message for rec in caplog.records)
        mock_executor.send_callback.assert_called_once()

    @pytest.mark.parametrize(
        ("multi_team", "expected_tags"),
        [
            pytest.param(
                "true",
                {"dag_id": "heartbeat_dag", "task_id": "task", "team_name": "hb_team"},
                id="with_team",
            ),
            pytest.param(
                "false",
                {"dag_id": "heartbeat_dag", "task_id": "task"},
                id="without_team",
            ),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats.incr")
    def test_purge_heartbeat_killed_metric_team_name(
        self, mock_incr, multi_team, expected_tags, dag_maker, session
    ):
        clear_db_teams()
        team = Team(name="hb_team")
        session.add(team)
        session.flush()

        clear_db_dag_bundles()
        bundle = DagBundleModel(name="hb_bundle")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker("heartbeat_dag", bundle_name="hb_bundle", session=session):
            EmptyOperator(task_id="task")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        mock_executor = MagicMock()
        mock_executor.name = ExecutorName(module_path="mock.executor.module.path")
        mock_executor.team_name = None
        scheduler_job = Job()

        ti = dag_run.get_task_instance(task_id="task", session=session)
        ti.state = TaskInstanceState.RUNNING
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(hours=1)
        session.merge(ti)
        session.commit()

        with conf_vars({("core", "multi_team"): multi_team}):
            self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])
            self.job_runner._purge_task_instances_without_heartbeats([ti], session=session)

        mock_incr.assert_any_call("task_instances_without_heartbeats_killed", tags=expected_tags)
        mock_incr.assert_any_call("ti_failures", tags={**expected_tags, "run_type": "manual"})

    @staticmethod
    def mock_failure_callback(context):
        pass

    @conf_vars({("scheduler", "num_stuck_in_queued_retries"): "2"})
    def test_handle_stuck_queued_tasks_multiple_attempts(self, dag_maker, session, mock_executors):
        """Verify that tasks stuck in queued will be rescheduled up to N times."""
        with dag_maker("test_fail_stuck_queued_tasks_multiple_executors"):
            EmptyOperator(task_id="op1", on_failure_callback=TestSchedulerJob.mock_failure_callback)
            EmptyOperator(task_id="op2", executor="default_exec")

        def _queue_tasks(tis):
            for ti in tis:
                ti.state = "queued"
                ti.queued_dttm = timezone.utcnow()
            session.commit()

        run_id = str(uuid4())
        dr = dag_maker.create_dagrun(run_id=run_id)

        tis = dr.get_task_instances(session=session)
        _queue_tasks(tis=tis)
        scheduler_job = Job()
        scheduler = SchedulerJobRunner(job=scheduler_job, num_runs=0)
        # job_runner._reschedule_stuck_task = MagicMock()
        scheduler._task_queued_timeout = -300  # always in violation of timeout

        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()
        # If the task gets stuck in queued once, we reset it to scheduled
        tis = dr.get_task_instances(session=session)
        assert [x.state for x in tis] == ["scheduled", "scheduled"]
        assert [x.queued_dttm for x in tis] == [None, None]

        _queue_tasks(tis=tis)
        log_events = [
            x.event for x in session.scalars(select(Log).where(Log.run_id == run_id).order_by(Log.id)).all()
        ]
        assert log_events == [
            "stuck in queued reschedule",
            "stuck in queued reschedule",
        ]

        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()

        log_events = [
            x.event for x in session.scalars(select(Log).where(Log.run_id == run_id).order_by(Log.id)).all()
        ]
        assert log_events == [
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
        ]
        mock_executors[0].fail.assert_not_called()
        tis = dr.get_task_instances(session=session)
        assert [x.state for x in tis] == ["scheduled", "scheduled"]
        _queue_tasks(tis=tis)

        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()
        log_events = [
            x.event for x in session.scalars(select(Log).where(Log.run_id == run_id).order_by(Log.id)).all()
        ]
        assert log_events == [
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued tries exceeded",
            "stuck in queued tries exceeded",
        ]

        mock_executors[
            0
        ].send_callback.assert_called_once()  # this should only be called for the task that has a callback
        states = [x.state for x in dr.get_task_instances(session=session)]
        assert states == ["failed", "failed"]
        mock_executors[0].fail.assert_called()

    @conf_vars({("scheduler", "num_stuck_in_queued_retries"): "2"})
    def test_handle_stuck_queued_tasks_reschedule_sensors(self, dag_maker, session, mock_executors):
        """Reschedule sensors go in and out of running repeatedly using the same try_number
        Make sure that they get three attempts per reschedule, not 3 attempts per try_number"""
        with dag_maker("test_fail_stuck_queued_tasks_multiple_executors"):
            EmptyOperator(task_id="op1", on_failure_callback=TestSchedulerJob.mock_failure_callback)
            EmptyOperator(task_id="op2", executor="default_exec")

        def _queue_tasks(tis):
            for ti in tis:
                ti.state = "queued"
                ti.queued_dttm = timezone.utcnow()
            session.commit()

        def _add_running_event(tis):
            for ti in tis:
                updated_entry = Log(
                    dttm=timezone.utcnow(),
                    dag_id=ti.dag_id,
                    task_id=ti.task_id,
                    map_index=ti.map_index,
                    event="running",
                    run_id=ti.run_id,
                    try_number=ti.try_number,
                )
                session.add(updated_entry)

        run_id = str(uuid4())
        dr = dag_maker.create_dagrun(run_id=run_id)

        tis = dr.get_task_instances(session=session)
        _queue_tasks(tis=tis)
        scheduler_job = Job()
        scheduler = SchedulerJobRunner(job=scheduler_job, num_runs=0)
        # job_runner._reschedule_stuck_task = MagicMock()
        scheduler._task_queued_timeout = -300  # always in violation of timeout

        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()
        # If the task gets stuck in queued once, we reset it to scheduled
        tis = dr.get_task_instances(session=session)
        assert [x.state for x in tis] == ["scheduled", "scheduled"]
        assert [x.queued_dttm for x in tis] == [None, None]

        _queue_tasks(tis=tis)
        log_events = [
            x.event for x in session.scalars(select(Log).where(Log.run_id == run_id).order_by(Log.id)).all()
        ]
        assert log_events == [
            "stuck in queued reschedule",
            "stuck in queued reschedule",
        ]

        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()

        log_events = [
            x.event for x in session.scalars(select(Log).where(Log.run_id == run_id).order_by(Log.id)).all()
        ]
        assert log_events == [
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
        ]
        mock_executors[0].fail.assert_not_called()
        tis = dr.get_task_instances(session=session)
        assert [x.state for x in tis] == ["scheduled", "scheduled"]

        _add_running_event(tis)  # This should "reset" the count of stuck queued

        for _ in range(3):  # Should be able to be stuck 3 more times before failing
            _queue_tasks(tis=tis)
            with _loader_mock(mock_executors):
                scheduler._handle_tasks_stuck_in_queued()
            tis = dr.get_task_instances(session=session)

        log_events = [
            x.event for x in session.scalars(select(Log).where(Log.run_id == run_id).order_by(Log.id)).all()
        ]
        assert log_events == [
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "running",
            "running",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued reschedule",
            "stuck in queued tries exceeded",
            "stuck in queued tries exceeded",
        ]

        mock_executors[
            0
        ].send_callback.assert_called_once()  # this should only be called for the task that has a callback
        states = [x.state for x in dr.get_task_instances(session=session)]
        assert states == ["failed", "failed"]
        mock_executors[0].fail.assert_called()

    def test_revoke_task_not_imp_tolerated(self, dag_maker, session, caplog):
        """Test that if executor no implement revoke_task then we don't blow up."""
        with dag_maker("test_fail_stuck_queued_tasks"):
            op1 = EmptyOperator(task_id="op1")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task_id=op1.task_id, session=session)
        ti.state = State.QUEUED
        ti.queued_dttm = timezone.utcnow() - timedelta(minutes=15)
        session.commit()

        class NoRevokeExecutor(BaseExecutor):
            pass

        assert "revoke_task" in BaseExecutor.__dict__
        assert "revoke_task" not in NoRevokeExecutor.__dict__
        scheduler_job = Job()
        job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=0, executors=[NoRevokeExecutor()])
        job_runner._task_queued_timeout = 300
        job_runner._handle_tasks_stuck_in_queued()

    def test_executor_end_called(self, mock_executors):
        """
        Test to make sure executor.end gets called with a successful scheduler loop run
        """
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        run_job(scheduler_job, execute_callable=self.job_runner._execute)
        self.job_runner.executor.end.assert_called_once()

    def test_executor_end_called_multiple_executors(self, mock_executors):
        """
        Test to make sure executor.end gets called on all executors with a successful scheduler loop run
        """
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        run_job(scheduler_job, execute_callable=self.job_runner._execute)
        self.job_runner.executor.end.assert_called_once()
        for executor in self.job_runner.executors:
            executor.end.assert_called_once()

    def test_cleanup_methods_all_called(self):
        """
        Test to make sure all cleanup methods are called when the scheduler loop has an exception
        """
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(
            job=scheduler_job, num_runs=1, executors=[mock.MagicMock(slots_available=8)]
        )
        self.job_runner._run_scheduler_loop = mock.MagicMock(side_effect=RuntimeError("oops"))
        self.job_runner.executor.end = mock.MagicMock(side_effect=RuntimeError("triple oops"))

        with pytest.raises(RuntimeError, match="oops"):
            run_job(scheduler_job, execute_callable=self.job_runner._execute)

        self.job_runner.executor.end.assert_called_once()

    def test_cleanup_methods_all_called_multiple_executors(self, mock_executors):
        """
        Test to make sure all cleanup methods are called when the scheduler loop has an exception
        """
        scheduler_job = Job()

        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1)
        self.job_runner._run_scheduler_loop = mock.MagicMock(side_effect=RuntimeError("oops"))
        self.job_runner.executor.end = mock.MagicMock(side_effect=RuntimeError("triple oops"))

        with pytest.raises(RuntimeError, match="oops"):
            run_job(scheduler_job, execute_callable=self.job_runner._execute)

        for executor in self.job_runner.executors:
            executor.end.assert_called_once()

    def test_queued_dagruns_stops_creating_when_max_active_is_reached(self, dag_maker, session):
        """This tests that _create_dag_runs stops creating once max_active_runs is reached"""
        with dag_maker(max_active_runs=10) as dag:
            EmptyOperator(task_id="mytask")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        orm_dag = session.get(DagModel, dag.dag_id)
        assert orm_dag is not None
        for _num in range(20):
            self.job_runner._create_dag_runs([orm_dag], session)
        drs = session.scalars(select(DagRun)).all()
        assert len(drs) == 10

        for dr in drs:
            dr.state = State.RUNNING
            session.merge(dr)
        session.commit()
        assert session.scalar(select(func.count(DagRun.state)).where(DagRun.state == State.RUNNING)) == 10
        for _ in range(20):
            self.job_runner._create_dag_runs([orm_dag], session)
        assert session.scalar(select(func.count()).select_from(DagRun)) == 10
        assert session.scalar(select(func.count(DagRun.state)).where(DagRun.state == State.RUNNING)) == 10
        assert session.scalar(select(func.count(DagRun.state)).where(DagRun.state == State.QUEUED)) == 0
        assert orm_dag.next_dagrun_create_after is not None

    def test_runs_are_created_after_max_active_runs_was_reached(self, dag_maker, session):
        """
        Test that when creating runs once max_active_runs is reached the runs does not stick
        """
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        # Use catchup=True to ensure proper run creation behavior after max_active_runs is no longer reached
        with dag_maker(max_active_runs=1, session=session, catchup=True) as dag:
            # Need to use something that doesn't immediately get marked as success by the scheduler
            BashOperator(task_id="task", bash_command="true")

        dag_run = dag_maker.create_dagrun(state=State.RUNNING, session=session, run_type=DagRunType.SCHEDULED)

        # Reach max_active_runs
        for _ in range(3):
            self.job_runner._do_scheduling(session)

        # Complete dagrun
        # Add dag_run back in to the session (_do_scheduling does an expunge_all)
        dag_run = session.merge(dag_run)
        session.refresh(dag_run)
        dag_run.get_task_instance(task_id="task", session=session).state = State.SUCCESS

        # create new run
        for _ in range(3):
            self.job_runner._do_scheduling(session)

        # Assert that new runs has created
        dag_runs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(dag_runs) == 2

    def test_dagrun_timeout_verify_max_active_runs(self, dag_maker, session):
        """
        Test if a dagrun will not be scheduled if max_dag_runs
        has been reached and dagrun_timeout is not reached
        """
        with dag_maker(
            dag_id="test_scheduler_verify_max_active_runs_and_dagrun_timeout",
            start_date=DEFAULT_DATE,
            max_active_runs=1,
            dagrun_timeout=datetime.timedelta(seconds=60),
            on_failure_callback=lambda ctx: None,
        ) as dag:
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        orm_dag = session.get(DagModel, dag.dag_id)
        assert orm_dag is not None

        self.job_runner._create_dag_runs([orm_dag], session)
        self.job_runner._start_queued_dagruns(session)

        drs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(drs) == 1
        dr = drs[0]

        assert isinstance(orm_dag.next_dagrun_create_after, datetime.datetime)
        assert isinstance(orm_dag.next_dagrun, datetime.datetime)
        assert isinstance(orm_dag.next_dagrun_data_interval_start, datetime.datetime)
        assert isinstance(orm_dag.next_dagrun_data_interval_end, datetime.datetime)

        # Should be scheduled as dagrun_timeout has passed
        dr.start_date = timezone.utcnow() - datetime.timedelta(days=1)
        session.flush()

        callback = self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        session.refresh(dr)
        assert dr.state == State.FAILED
        session.refresh(orm_dag)
        assert isinstance(orm_dag.next_dagrun, datetime.datetime)
        assert isinstance(orm_dag.next_dagrun_data_interval_start, datetime.datetime)
        assert isinstance(orm_dag.next_dagrun_data_interval_end, datetime.datetime)
        assert isinstance(orm_dag.next_dagrun_create_after, datetime.datetime)

        expected_callback = DagCallbackRequest(
            filepath=dr.dag.relative_fileloc,
            dag_id=dr.dag_id,
            is_failure_callback=True,
            run_id=dr.run_id,
            bundle_name=orm_dag.bundle_name,
            bundle_version=orm_dag.bundle_version,
            context_from_server=DagRunContext(
                dag_run=dr,
                last_ti=get_callback_ti(dr.get_task_instance("dummy", session=session)),
            ),
            msg="timed_out",
        )

        # Verify dag failure callback request is sent
        assert callback == expected_callback

        session.rollback()
        session.close()

    def test_dagrun_timeout_fails_run(self, dag_maker):
        """
        Test if a dagrun will be set failed if timeout, even without max_active_runs
        """
        session = settings.Session()
        with dag_maker(
            dag_id="test_scheduler_fail_dagrun_timeout",
            dagrun_timeout=datetime.timedelta(seconds=60),
            on_failure_callback=lambda ctx: None,
            session=session,
        ):
            EmptyOperator(task_id="dummy")

        dr = dag_maker.create_dagrun(start_date=timezone.utcnow() - datetime.timedelta(days=1))

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        callback = self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        session.refresh(dr)
        assert dr.state == State.FAILED

        assert isinstance(callback, DagCallbackRequest)
        assert callback.dag_id == dr.dag_id
        assert callback.run_id == dr.run_id
        assert callback.msg == "timed_out"

        session.rollback()
        session.close()

    def test_dagrun_timeout_skips_running_task_with_end_date_and_duration(self, dag_maker):
        """A task still running when its Dag run times out must be skipped with an end_date and duration."""
        session = settings.Session()
        with dag_maker(
            dag_id="test_scheduler_dagrun_timeout_running_task",
            dagrun_timeout=datetime.timedelta(seconds=60),
            session=session,
        ):
            EmptyOperator(task_id="dummy")

        now = timezone.utcnow().replace(microsecond=0)
        dr = dag_maker.create_dagrun(start_date=now - datetime.timedelta(days=1))
        ti = dr.get_task_instance("dummy", session=session)
        ti.state = TaskInstanceState.RUNNING
        ti.start_date = now - datetime.timedelta(minutes=10)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with time_machine.travel(now, tick=False):
            self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        session.refresh(ti)
        assert ti.state == TaskInstanceState.SKIPPED
        assert ti.end_date == now
        assert ti.duration == 600.0

        session.rollback()
        session.close()

    def test_dagrun_timeout_skips_unstarted_task_with_start_and_end_date(self, dag_maker):
        """A task that never started gets start_date == end_date and a zero duration, like other skips."""
        session = settings.Session()
        with dag_maker(
            dag_id="test_scheduler_dagrun_timeout_unstarted_task",
            dagrun_timeout=datetime.timedelta(seconds=60),
            session=session,
        ):
            EmptyOperator(task_id="dummy")

        now = timezone.utcnow().replace(microsecond=0)
        dr = dag_maker.create_dagrun(start_date=now - datetime.timedelta(days=1))
        ti = dr.get_task_instance("dummy", session=session)
        ti.state = None
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with time_machine.travel(now, tick=False):
            self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        session.refresh(ti)
        assert ti.state == TaskInstanceState.SKIPPED
        assert ti.start_date == now
        assert ti.end_date == now
        assert ti.duration == 0.0

        session.rollback()
        session.close()

    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_dagrun_timeout_duration_metric_has_run_type(self, mock_get_backend, dag_maker):
        """
        The ``dagrun.duration.failed`` metric emitted when a Dag run times out must carry the
        ``run_type`` tag, matching the metric emitted on normal Dag run completion via
        ``DagRun._emit_duration_stats_for_finished_state``.
        """
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        session = settings.Session()
        with dag_maker(
            dag_id="test_dagrun_timeout_duration_metric",
            dagrun_timeout=datetime.timedelta(seconds=60),
            session=session,
        ):
            EmptyOperator(task_id="dummy")

        dr = dag_maker.create_dagrun(start_date=timezone.utcnow() - datetime.timedelta(days=1))

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        session.refresh(dr)
        assert dr.state == State.FAILED

        mock_stats.timing.assert_any_call(
            "dagrun.duration.failed",
            mock.ANY,
            tags={"dag_id": dr.dag_id, "run_type": dr.run_type},
        )

        session.rollback()
        session.close()

    @mock.patch.object(DagRun, "produce_dag_callback", autospec=True)
    def test_dagrun_timeout_without_on_failure_callback_produces_no_callback(
        self, mock_produce_dag_callback, dag_maker
    ):
        """A timed-out run of a Dag without on_failure_callback must not build a callback request."""
        session = settings.Session()
        with dag_maker(
            dag_id="test_scheduler_dagrun_timeout_no_callback",
            dagrun_timeout=datetime.timedelta(seconds=60),
            session=session,
        ):
            EmptyOperator(task_id="dummy")

        dr = dag_maker.create_dagrun(start_date=timezone.utcnow() - datetime.timedelta(days=1))

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        callback = self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        session.refresh(dr)
        assert dr.state == State.FAILED
        assert callback is None
        mock_produce_dag_callback.assert_not_called()

        session.rollback()
        session.close()

    def test_dagrun_timeout_fails_run_and_update_next_dagrun(self, dag_maker):
        """
        Test that dagrun timeout fails run and update the next dagrun
        """
        session = settings.Session()
        # Explicitly set catchup=True as test specifically expects runs to be created in date order
        with dag_maker(
            max_active_runs=1,
            dag_id="test_scheduler_fail_dagrun_timeout",
            dagrun_timeout=datetime.timedelta(seconds=60),
            catchup=True,
        ):
            EmptyOperator(task_id="dummy")

        dr = dag_maker.create_dagrun(start_date=timezone.utcnow() - datetime.timedelta(days=1))
        # check that next_dagrun is dr.logical_date
        assert dag_maker.dag_model.next_dagrun == dr.logical_date
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._schedule_dag_run(dr, session)
        session.flush()
        session.refresh(dr)
        assert dr.state == State.FAILED
        # check that next_dagrun_create_after has been updated by calculate_dagrun_date_fields
        assert dag_maker.dag_model.next_dagrun_create_after == dr.logical_date + timedelta(days=1)
        # check that no running/queued runs yet
        assert (
            session.scalar(
                select(func.count())
                .select_from(DagRun)
                .where(DagRun.state.in_([DagRunState.RUNNING, DagRunState.QUEUED]))
            )
            == 0
        )

    @pytest.mark.parametrize(
        ("state", "expected_callback_msg"), [(State.SUCCESS, "success"), (State.FAILED, "task_failure")]
    )
    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_callbacks_are_called(self, state, expected_callback_msg, dag_maker, session):
        """
        Test if DagRun is successful, and if Success callbacks is defined, it is sent to DagFileProcessor.
        """
        with dag_maker(
            dag_id="test_dagrun_callbacks_are_called",
            on_success_callback=lambda x: print("success"),
            on_failure_callback=lambda x: print("failed"),
            session=session,
        ) as dag:
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("dummy", session=session)
        ti.set_state(state, session=session)
        session.flush()

        self.job_runner._do_scheduling(session)

        expected_callback = DagCallbackRequest(
            filepath=dag.relative_fileloc,
            dag_id=dr.dag_id,
            is_failure_callback=bool(state == State.FAILED),
            run_id=dr.run_id,
            msg=expected_callback_msg,
            bundle_name="dag_maker",
            bundle_version=None,
            context_from_server=DagRunContext(
                dag_run=dr,
                last_ti=get_callback_ti(ti),
            ),
        )

        # Verify dag failure callback request is sent to file processor
        self.job_runner.executor.callback_sink.send.assert_called_once_with(expected_callback)
        session.rollback()
        session.close()

    @pytest.mark.parametrize(
        ("state", "expected_callback_msg"), [(State.SUCCESS, "success"), (State.FAILED, "task_failure")]
    )
    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_plugins_are_notified(
        self, state, expected_callback_msg, dag_maker, session, listener_manager
    ):
        """
        Test if DagRun is successful, and if Success callbacks is defined, it is sent to DagFileProcessor.
        """
        with dag_maker(
            dag_id="test_dagrun_callbacks_are_called",
            on_success_callback=lambda x: print("success"),
            on_failure_callback=lambda x: print("failed"),
            session=session,
        ):
            EmptyOperator(task_id="dummy")

        dag_listener.clear()
        listener_manager(dag_listener)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        dr = dag_maker.create_dagrun()

        ti = dr.get_task_instance("dummy", session=session)
        ti.set_state(state, session=session)

        self.job_runner._do_scheduling(session)

        assert len(dag_listener.success) or len(dag_listener.failure)

        dag_listener.success = []
        dag_listener.failure = []

        session.rollback()

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_timeout_callbacks_are_stored_in_database(self, dag_maker, session):
        with dag_maker(
            dag_id="test_dagrun_timeout_callbacks_are_stored_in_database",
            on_failure_callback=lambda x: print("failed"),
            dagrun_timeout=timedelta(hours=1),
            session=session,
        ) as dag:
            EmptyOperator(task_id="empty")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner.executor.callback_sink = DatabaseCallbackSink()

        dr = dag_maker.create_dagrun(start_date=DEFAULT_DATE)

        self.job_runner._do_scheduling(session)

        callback = (
            session.scalars(select(DbCallbackRequest).order_by(DbCallbackRequest.id.desc()))
            .first()
            .get_callback_request()
        )

        expected_callback = DagCallbackRequest(
            filepath=dag.relative_fileloc,
            dag_id=dr.dag_id,
            is_failure_callback=True,
            run_id=dr.run_id,
            msg="timed_out",
            bundle_name="dag_maker",
            bundle_version=None,
            context_from_server=DagRunContext(
                dag_run=dr,
                last_ti=get_callback_ti(dr.get_task_instance("empty", session=session)),
            ),
        )

        assert callback == expected_callback

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_callbacks_commited_before_sent(self, dag_maker):
        """
        Tests that before any callbacks are sent to the processor, the session is committed. This ensures
        that the dagrun details are up to date when the callbacks are run.
        """
        with dag_maker(dag_id="test_dagrun_callbacks_commited_before_sent"):
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._send_dag_callbacks_to_processor = mock.Mock()
        self.job_runner._schedule_dag_run = mock.Mock()

        dr = dag_maker.create_dagrun()
        session = settings.Session()

        ti = dr.get_task_instance("dummy")
        ti.set_state(State.SUCCESS, session=session)

        with mock.patch("airflow.jobs.scheduler_job_runner.prohibit_commit") as mock_guard:
            mock_guard.return_value.__enter__.return_value.commit.side_effect = session.commit

            def mock_schedule_dag_run(*args, **kwargs):
                mock_guard.reset_mock()
                return mock.create_autospec(DagCallbackRequest, instance=True)

            def mock_send_dag_callbacks_to_processor(*args, **kwargs):
                mock_guard.return_value.__enter__.return_value.commit.assert_called()

            self.job_runner._send_dag_callbacks_to_processor.side_effect = (
                mock_send_dag_callbacks_to_processor
            )
            self.job_runner._schedule_dag_run.side_effect = mock_schedule_dag_run

            self.job_runner._do_scheduling(session)

        # Verify dag failure callback request is sent to file processor
        self.job_runner._send_dag_callbacks_to_processor.assert_called_once()
        # and mock_send_dag_callbacks_to_processor has asserted the callback was sent after a commit

        session.rollback()
        session.close()

    @pytest.mark.parametrize("state", [State.SUCCESS, State.FAILED])
    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_callbacks_are_not_added_when_callbacks_are_not_defined(self, state, dag_maker, session):
        """
        Test if no on_*_callback are defined on DAG, Callbacks not registered and sent to DAG Processor
        """
        with dag_maker(
            dag_id="test_dagrun_callbacks_are_not_added_when_callbacks_are_not_defined",
            session=session,
        ):
            BashOperator(task_id="test_task", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._send_dag_callbacks_to_processor = mock.Mock()

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("test_task", session=session)
        ti.set_state(state, session=session)

        self.job_runner._do_scheduling(session)

        # No callback is built when no callbacks are set on the Dag, so nothing is sent
        self.job_runner._send_dag_callbacks_to_processor.assert_not_called()

        session.rollback()

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_do_scheduling_skips_dag_lookup_for_runs_without_callback(self, dag_maker, session):
        """The callback loop does not load the Dag for runs that produced no callback."""
        with dag_maker(
            dag_id="test_do_scheduling_skips_dag_lookup_for_runs_without_callback", session=session
        ):
            EmptyOperator(task_id="dummy")
        dag_maker.create_dagrun()
        self.job_runner = SchedulerJobRunner(job=Job())

        with (
            mock.patch.object(self.job_runner, "_schedule_dag_run", autospec=True, return_value=None),
            mock.patch.object(self.job_runner, "_send_dag_callbacks_to_processor", autospec=True) as send,
            mock.patch.object(self.job_runner.scheduler_dag_bag, "get_dag_for_run", autospec=True) as get_dag,
        ):
            self.job_runner._do_scheduling(session)

        get_dag.assert_not_called()
        send.assert_not_called()
        session.rollback()

    @pytest.mark.parametrize(("state", "msg"), [[State.SUCCESS, "success"], [State.FAILED, "task_failure"]])
    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_callbacks_are_added_when_callbacks_are_defined(self, state, msg, dag_maker):
        """
        Test if on_*_callback are defined on DAG, Callbacks ARE registered and sent to DAG Processor
        """
        with dag_maker(
            dag_id="test_dagrun_callbacks_are_added_when_callbacks_are_defined",
            on_failure_callback=lambda: True,
            on_success_callback=lambda: True,
        ):
            BashOperator(task_id="test_task", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._send_dag_callbacks_to_processor = mock.Mock()

        session = settings.Session()
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("test_task")
        ti.set_state(state, session=session)

        self.job_runner._do_scheduling(session)

        # Verify Callback is set (i.e is None) when no callbacks are set on DAG
        self.job_runner._send_dag_callbacks_to_processor.assert_called_once()
        call_args = self.job_runner._send_dag_callbacks_to_processor.call_args.args
        assert call_args[0].dag_id == dr.dag_id
        assert call_args[1] is not None
        assert call_args[1].msg == msg
        session.rollback()
        session.close()

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_dagrun_notify_called_success(self, dag_maker, listener_manager):
        with dag_maker(
            dag_id="test_dagrun_notify_called",
            on_success_callback=lambda x: print("success"),
            on_failure_callback=lambda x: print("failed"),
        ):
            EmptyOperator(task_id="dummy")

        dag_listener.clear()
        listener_manager(dag_listener)

        executor = MockExecutor(do_update=False)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        session = settings.Session()
        dr = dag_maker.create_dagrun()

        ti = dr.get_task_instance("dummy")
        ti.set_state(State.SUCCESS, session=session)

        self.job_runner._do_scheduling(session)

        assert dag_listener.success[0].dag_id == dr.dag_id
        assert dag_listener.success[0].run_id == dr.run_id
        assert dag_listener.success[0].state == DagRunState.SUCCESS

    def test_do_not_schedule_removed_task(self, dag_maker, session):
        """Test that scheduler doesn't schedule task instances for tasks removed from DAG."""
        interval = datetime.timedelta(days=1)
        dag_id = "test_scheduler_do_not_schedule_removed_task"

        # Create initial DAG with a task
        with dag_maker(
            dag_id=dag_id,
            schedule=interval,
            start_date=DEFAULT_DATE,
        ):
            EmptyOperator(task_id="dummy")

        # Create a dagrun for the initial DAG
        dr = dag_maker.create_dagrun()
        assert dr is not None

        # Verify the task instance was created
        initial_tis = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == dag_id, TaskInstance.task_id == "dummy")
        ).all()
        assert len(initial_tis) == 1

        # Update the DAG to remove the task (simulate DAG file change)
        with dag_maker(
            dag_id=dag_id,
            schedule=interval,
            start_date=DEFAULT_DATE,
        ):
            pass  # No tasks in the DAG now

        # Create a new dagrun for the updated DAG
        dr2 = dag_maker.create_dagrun(logical_date=DEFAULT_DATE + interval, run_id="test_run_2")
        assert dr2 is not None

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Try to find executable task instances - should not find any for the removed task
        res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )

        # Should be empty because the task no longer exists in the DAG
        assert res == []

        # Verify no new task instances were created for the removed task in the new dagrun
        new_tis = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.task_id == "dummy",
                TaskInstance.run_id == "test_run_2",
            )
        ).all()
        assert len(new_tis) == 0

    @pytest.mark.parametrize(
        ("ti_states", "run_state"),
        [
            (["failed", "success"], "failed"),
            (["success", "success"], "success"),
        ],
    )
    def test_dagrun_state_correct(self, ti_states, run_state, dag_maker, session):
        """
        DagRuns with one failed and one incomplete root task -> FAILED
        """
        with dag_maker():

            @task
            def my_task(): ...

            for _ in ti_states:
                my_task()
        dr = dag_maker.create_dagrun(state="running", triggered_by=DagRunTriggeredByType.TIMETABLE)
        for idx, state in enumerate(ti_states):
            dr.task_instances[idx].state = state
        session.commit()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._do_scheduling(session)
        assert (
            session.scalars(select(DagRun).where(DagRun.dag_id == dr.dag_id, DagRun.run_id == dr.run_id))
            .one()
            .state
            == run_state
        )

    def test_dagrun_root_after_dagrun_unfinished(self, mock_executor, testing_dag_bundle):
        """
        DagRuns with one successful and one future root task -> SUCCESS

        Noted: the DagRun state could be still in running state during CI.
        """
        dagbag = DagBag(TEST_DAG_FOLDER)
        sync_bag_to_db(dagbag, "testing", None)
        dag_id = "test_dagrun_states_root_future"

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=2)
        run_job(scheduler_job, execute_callable=self.job_runner._execute)

        first_run = DagRun.find(dag_id=dag_id)[0]
        ti_ids = [(ti.task_id, ti.state) for ti in first_run.get_task_instances()]

        assert ti_ids == [("current", State.SUCCESS)]
        assert first_run.state in [State.SUCCESS, State.RUNNING]

    def test_scheduler_start_date(self, testing_dag_bundle):
        """
        Test that the scheduler respects start_dates, even when DAGs have run
        """
        dagbag = DagBag(TEST_DAG_FOLDER)
        with create_session() as session:
            dag_id = "test_start_date_scheduling"
            dag = dagbag.get_dag(dag_id)

            # Deactivate other dags in this file
            other_dag = dagbag.get_dag("test_task_start_date_scheduling")
            other_dag.is_paused_upon_creation = True

            scheduler_dag, _ = sync_dags_to_db([dag, other_dag])
            scheduler_dag.clear()
            assert scheduler_dag.start_date > datetime.datetime.now(timezone.utc)

            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[self.null_exec])

            run_job(scheduler_job, execute_callable=self.job_runner._execute)

            # zero tasks ran
            assert len(session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag_id)).all()) == 0
            session.commit()
            assert self.null_exec.sorted_tasks == []

            # previously, running this backfill would kick off the Scheduler
            # because it would take the most recent run and start from there
            # That behavior still exists, but now it will only do so if after the
            # start date
            data_interval_end = DEFAULT_DATE + timedelta(days=1)
            scheduler_dag.create_dagrun(
                state="success",
                triggered_by=DagRunTriggeredByType.TIMETABLE,
                run_id="abc123",
                logical_date=DEFAULT_DATE,
                run_type=DagRunType.BACKFILL_JOB,
                data_interval=DataInterval(DEFAULT_DATE, data_interval_end),
                run_after=data_interval_end,
            )
            # one task "ran"
            assert len(session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag_id)).all()) == 1
            session.commit()

            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[self.null_exec])

            run_job(scheduler_job, execute_callable=self.job_runner._execute)

            # still one task
            assert len(session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag_id)).all()) == 1
            session.commit()
            assert self.null_exec.sorted_tasks == []

    def test_scheduler_task_start_date_catchup_true(self, testing_dag_bundle):
        """
        Test that with catchup=True, the scheduler respects task start dates that are different from DAG start dates
        """
        dagbag = DagBag(
            dag_folder=os.path.join(settings.DAGS_FOLDER, "test_scheduler_dags.py"),
        )
        dag_id = "test_task_start_date_scheduling"
        dag = dagbag.get_dag(dag_id)
        # Explicitly set catchup=True
        dag.catchup = True
        dag.is_paused_upon_creation = False
        dagbag.bag_dag(dag=dag)

        # Deactivate other dags in this file
        other_dag = dagbag.get_dag("test_start_date_scheduling")
        other_dag.is_paused_upon_creation = True
        dagbag.bag_dag(dag=other_dag)

        sync_bag_to_db(dagbag, "testing", None)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=3, executors=[self.null_exec])

        run_job(scheduler_job, execute_callable=self.job_runner._execute)

        session = settings.Session()
        ti1s = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == dag_id, TaskInstance.task_id == "dummy1")
        ).all()
        ti2s = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == dag_id, TaskInstance.task_id == "dummy2")
        ).all()

        # With catchup=True, future task start dates are respected
        assert len(ti1s) == 0, "Expected no instances for dummy1 (start date in future with catchup=True)"
        assert len(ti2s) >= 2, "Expected multiple instances for dummy2"
        for ti in ti2s:
            assert ti.state == State.SUCCESS

    def test_scheduler_task_start_date_catchup_false(self, testing_dag_bundle):
        """
        Test that with catchup=False, the scheduler ignores task start dates and schedules for the most recent interval
        """
        dagbag = DagBag(
            dag_folder=os.path.join(settings.DAGS_FOLDER, "test_scheduler_dags.py"),
        )
        dag_id = "test_task_start_date_scheduling"
        dag = dagbag.get_dag(dag_id)
        dag.catchup = False
        dag.is_paused_upon_creation = False
        dagbag.bag_dag(dag=dag)

        # Deactivate other dags in this file
        other_dag = dagbag.get_dag("test_start_date_scheduling")
        other_dag.is_paused_upon_creation = True
        dagbag.bag_dag(dag=other_dag)

        sync_bag_to_db(dagbag, "testing", None)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=3, executors=[self.null_exec])

        run_job(scheduler_job, execute_callable=self.job_runner._execute)

        session = settings.Session()
        ti1s = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == dag_id, TaskInstance.task_id == "dummy1")
        ).all()
        ti2s = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == dag_id, TaskInstance.task_id == "dummy2")
        ).all()

        # With catchup=False, future task start dates are ignored
        assert len(ti1s) >= 1, "Expected instances for dummy1 (ignoring future start date with catchup=False)"
        assert len(ti2s) >= 1, "Expected instances for dummy2"

        # Check that both tasks are scheduled for the same recent interval
        if ti1s and ti2s:
            recent_ti1 = ti1s[0]
            recent_ti2 = ti2s[0]
            assert recent_ti1.logical_date == recent_ti2.logical_date, (
                "Both tasks should be scheduled for the same interval"
            )

    def test_scheduler_multiprocessing(self):
        """
        Test that the scheduler can successfully queue multiple dags in parallel
        """
        dagbag = DagBag(TEST_DAG_FOLDER)
        dag_ids = [
            "test_start_date_scheduling",
            "test_task_start_date_scheduling",
        ]
        for dag_id in dag_ids:
            dag = dagbag.get_dag(dag_id)
            if not dag:
                raise ValueError(f"could not find dag {dag_id}")
            create_scheduler_dag(dag).clear()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[self.null_exec])

        run_job(scheduler_job, execute_callable=self.job_runner._execute)

        # zero tasks ran
        dag_id = "test_start_date_scheduling"
        session = settings.Session()
        assert len(session.scalars(select(TaskInstance).where(TaskInstance.dag_id == dag_id)).all()) == 0

    def test_scheduler_verify_pool_full(self, dag_maker, mock_executor):
        """
        Test task instances not queued when pool is full
        """
        with dag_maker(dag_id="test_scheduler_verify_pool_full"):
            BashOperator(
                task_id="dummy",
                pool="test_scheduler_verify_pool_full",
                bash_command="echo hi",
            )

        session = settings.Session()
        pool = Pool(pool="test_scheduler_verify_pool_full", slots=1, include_deferred=False)
        session.add(pool)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Create 2 dagruns, which will create 2 task instances.
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        self.job_runner._schedule_dag_run(dr, session)
        dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.RUNNING)
        self.job_runner._schedule_dag_run(dr, session)
        session.flush()
        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        task_instances_list, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        assert len(task_instances_list) == 1

    @pytest.mark.need_serialized_dag
    def test_scheduler_verify_pool_full_2_slots_per_task(self, dag_maker, session, mock_executor):
        """
        Test task instances not queued when pool is full.

        Variation with non-default pool_slots
        """
        # Explicitly set catchup=True as tests expect runs to be created in date order
        with dag_maker(
            dag_id="test_scheduler_verify_pool_full_2_slots_per_task",
            start_date=DEFAULT_DATE,
            session=session,
            catchup=True,
        ):
            BashOperator(
                task_id="dummy",
                pool="test_scheduler_verify_pool_full_2_slots_per_task",
                pool_slots=2,
                bash_command="echo hi",
            )

        pool = Pool(pool="test_scheduler_verify_pool_full_2_slots_per_task", slots=6, include_deferred=False)
        session.add(pool)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Create 5 dagruns, which will create 5 task instances.
        def _create_dagruns():
            dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
            yield dr
            for _ in range(4):
                dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED)
                yield dr

        for dr in _create_dagruns():
            self.job_runner._schedule_dag_run(dr, session)

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        task_instances_list, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        # As tasks require 2 slots, only 3 can fit into 6 available
        assert len(task_instances_list) == 3

    @pytest.mark.need_serialized_dag
    def test_scheduler_keeps_scheduling_pool_full(self, dag_maker, mock_executor):
        """
        Test task instances in a pool that isn't full keep getting scheduled even when a pool is full.
        """
        session = settings.Session()
        pool_p1 = Pool(pool="test_scheduler_keeps_scheduling_pool_full_p1", slots=1, include_deferred=False)
        pool_p2 = Pool(pool="test_scheduler_keeps_scheduling_pool_full_p2", slots=10, include_deferred=False)
        session.add(pool_p1)
        session.add(pool_p2)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # We'll use this to create 30 dagruns for each DAG.
        # To increase the chances the TIs from the "full" pool will get
        # retrieved first, we schedule all TIs from the first dag first.
        def _create_dagruns(dag: SerializedDAG):
            next_info = dag.next_dagrun_info(last_automated_run_info=None)
            assert next_info is not None
            for i in range(30):
                yield dag.create_dagrun(
                    run_id=f"scheduled_{i}",
                    run_type=DagRunType.SCHEDULED,
                    logical_date=next_info.logical_date,
                    data_interval=next_info.data_interval,
                    run_after=next_info.run_after,
                    state=DagRunState.RUNNING,
                    triggered_by=DagRunTriggeredByType.TEST,
                    session=session,
                )
                next_info = dag.next_dagrun_info(last_automated_run_info=next_info)
                if next_info is None:
                    break

        with dag_maker(
            dag_id="test_scheduler_keeps_scheduling_pool_full_d1",
            start_date=DEFAULT_DATE,
        ) as dag_d1:
            BashOperator(
                task_id="test_scheduler_keeps_scheduling_pool_full_t1",
                pool="test_scheduler_keeps_scheduling_pool_full_p1",
                bash_command="echo hi",
            )
        for dr in _create_dagruns(dag_d1):
            self.job_runner._schedule_dag_run(dr, session)

        with dag_maker(
            dag_id="test_scheduler_keeps_scheduling_pool_full_d2",
            start_date=DEFAULT_DATE,
        ) as dag_d2:
            BashOperator(
                task_id="test_scheduler_keeps_scheduling_pool_full_t2",
                pool="test_scheduler_keeps_scheduling_pool_full_p2",
                bash_command="echo hi",
            )
        for dr in _create_dagruns(dag_d2):
            self.job_runner._schedule_dag_run(dr, session)

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(2, session=session)
        self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )
        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(2, session=session)
        task_instances_list2, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        # Make sure we get TIs from a non-full pool in the 2nd list
        assert len(task_instances_list2) > 0
        assert all(
            task_instance.pool != "test_scheduler_keeps_scheduling_pool_full_p1"
            for task_instance in task_instances_list2
        )

    def test_scheduler_verify_priority_and_slots(self, dag_maker, mock_executor):
        """
        Test task instances with higher priority are not queued
        when pool does not have enough slots.

        Though tasks with lower priority might be executed.
        """
        with dag_maker(dag_id="test_scheduler_verify_priority_and_slots"):
            # Medium priority, not enough slots
            BashOperator(
                task_id="test_scheduler_verify_priority_and_slots_t0",
                pool="test_scheduler_verify_priority_and_slots",
                pool_slots=2,
                priority_weight=2,
                bash_command="echo hi",
            )
            # High priority, occupies first slot
            BashOperator(
                task_id="test_scheduler_verify_priority_and_slots_t1",
                pool="test_scheduler_verify_priority_and_slots",
                pool_slots=1,
                priority_weight=3,
                bash_command="echo hi",
            )
            # Low priority, occupies second slot
            BashOperator(
                task_id="test_scheduler_verify_priority_and_slots_t2",
                pool="test_scheduler_verify_priority_and_slots",
                pool_slots=1,
                priority_weight=1,
                bash_command="echo hi",
            )

        session = settings.Session()
        pool = Pool(pool="test_scheduler_verify_priority_and_slots", slots=2, include_deferred=False)
        session.add(pool)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun()
        for ti in dr.task_instances:
            ti.state = State.SCHEDULED
            session.merge(ti)
        session.flush()

        pools, max_tis, starved_pools = self.job_runner._acquire_pool_capacity(32, session=session)
        task_instances_list, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            max_tis, pools, starved_pools, session=session
        )

        # Only second and third
        assert len(task_instances_list) == 2

        ti0 = session.scalars(
            select(TaskInstance).where(TaskInstance.task_id == "test_scheduler_verify_priority_and_slots_t0")
        ).first()
        assert ti0.state == State.SCHEDULED

        ti1 = session.scalars(
            select(TaskInstance).where(TaskInstance.task_id == "test_scheduler_verify_priority_and_slots_t1")
        ).first()
        assert ti1.state == State.QUEUED

        ti2 = session.scalars(
            select(TaskInstance).where(TaskInstance.task_id == "test_scheduler_verify_priority_and_slots_t2")
        ).first()
        assert ti2.state == State.QUEUED

    def test_verify_integrity_if_dag_not_changed(self, dag_maker, session):
        # CleanUp
        session.execute(
            delete(SerializedDagModel).where(
                SerializedDagModel.dag_id == "test_verify_integrity_if_dag_not_changed"
            ),
            execution_options={"synchronize_session": False},
        )

        with dag_maker(dag_id="test_verify_integrity_if_dag_not_changed") as dag:
            BashOperator(task_id="dummy", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        session = settings.Session()
        orm_dag = dag_maker.dag_model
        assert orm_dag is not None

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._create_dag_runs([orm_dag], session)

        drs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(drs) == 1
        dr = drs[0]

        # Verify that DagRun.verify_integrity is not called
        with mock.patch("airflow.jobs.scheduler_job_runner.DagRun.verify_integrity") as mock_verify_integrity:
            self.job_runner._schedule_dag_run(dr, session)
            mock_verify_integrity.assert_not_called()
        session.flush()

        tis_count = session.scalar(
            select(func.count(TaskInstance.task_id)).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.logical_date == dr.logical_date,
                TaskInstance.task_id == dr.dag.tasks[0].task_id,
                TaskInstance.state == State.SCHEDULED,
            )
        )
        assert tis_count == 1

        latest_dag_version = DagVersion.get_latest_version(dr.dag_id, session=session)
        for ti in dr.task_instances:
            assert ti.dag_version_id == latest_dag_version.id

        session.rollback()
        session.close()

    def test_verify_integrity_if_dag_changed(self, dag_maker):
        # CleanUp
        with create_session() as session:
            session.execute(
                delete(SerializedDagModel).where(
                    SerializedDagModel.dag_id == "test_verify_integrity_if_dag_changed"
                ),
                execution_options={"synchronize_session": False},
            )

        with dag_maker(dag_id="test_verify_integrity_if_dag_changed", serialized=False) as dag:
            BashOperator(task_id="dummy", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        session = settings.Session()
        orm_dag = dag_maker.dag_model
        assert orm_dag is not None
        SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="testing")
        assert orm_dag.bundle_version is None

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._create_dag_runs([orm_dag], session)
        drs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(drs) == 1
        dr = drs[0]

        self.job_runner._schedule_dag_run(dag_run=dr, session=session)
        assert len(self.job_runner.scheduler_dag_bag.get_dag_for_run(dr, session).tasks) == 1
        dag_version_1 = DagVersion.get_latest_version(dr.dag_id, session=session)
        assert dr.dag_versions[-1].id == dag_version_1.id

        # Now let's say the DAG got updated (new task got added)
        BashOperator(task_id="bash_task_1", dag=dag, bash_command="echo hi")
        SerializedDagModel.write_dag(
            LazyDeserializedDAG.from_dag(dag), bundle_name="testing", session=session
        )
        session.commit()
        dag_version_2 = DagVersion.get_latest_version(dr.dag_id, session=session)
        assert dag_version_2 != dag_version_1

        self.job_runner._schedule_dag_run(dr, session)
        session.commit()

        drs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(drs) == 1
        dr = drs[0]
        assert dr.dag_versions[-1].id == dag_version_2.id
        assert len(self.job_runner.scheduler_dag_bag.get_dag_for_run(dr, session).tasks) == 2

        tis_count = session.scalar(
            select(func.count(TaskInstance.task_id)).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.logical_date == dr.logical_date,
                TaskInstance.state == State.SCHEDULED,
            )
        )
        assert tis_count == 2

        latest_dag_version = DagVersion.get_latest_version(dr.dag_id, session=session)
        assert dr.dag_versions[-1].id == latest_dag_version.id

        session.rollback()
        session.close()

    @mock.patch.object(DagRun, "verify_integrity", autospec=True, side_effect=DagRun.verify_integrity)
    @mock.patch.object(DagModel, "get_dagmodel", autospec=True, side_effect=DagModel.get_dagmodel)
    @mock.patch.object(
        DagRun,
        "check_version_id_exists_in_dr",
        autospec=True,
        side_effect=DagRun.check_version_id_exists_in_dr,
    )
    @mock.patch.object(
        DagVersion, "get_latest_version", autospec=True, side_effect=DagVersion.get_latest_version
    )
    def test_schedule_all_dag_runs_reads_dag_models_and_versions_once(
        self,
        mock_get_latest_version,
        mock_check_version,
        mock_get_dagmodel,
        mock_verify_integrity,
        dag_maker,
        session,
    ):
        with dag_maker("batched_unchanged", serialized=False, session=session):
            BashOperator(task_id="task", bash_command="echo 1")
        first_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        second_run = dag_maker.create_dagrun_after(first_run, run_type=DagRunType.SCHEDULED)
        with dag_maker("batched_changed", serialized=False, session=session) as changed_dag:
            BashOperator(task_id="task", bash_command="echo 1")
        changed_run = dag_maker.create_dagrun()
        BashOperator(task_id="added", bash_command="echo 1", dag=changed_dag)
        SerializedDagModel.write_dag(
            LazyDeserializedDAG.from_dag(changed_dag), bundle_name=dag_maker.bundle_name, session=session
        )
        run_ids = [first_run.id, second_run.id, changed_run.id]
        session.commit()
        # Load the runs fresh, as _do_scheduling does.
        session.expunge_all()
        dag_runs = session.scalars(select(DagRun).where(DagRun.id.in_(run_ids)).order_by(DagRun.id)).all()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        for spy in (mock_get_latest_version, mock_check_version, mock_get_dagmodel, mock_verify_integrity):
            spy.reset_mock()

        with prohibit_commit(session) as guard:
            self.job_runner._schedule_all_dag_runs(guard, dag_runs, session=session)

        mock_get_latest_version.assert_not_called()
        mock_check_version.assert_not_called()
        mock_get_dagmodel.assert_not_called()
        # Only the run of the changed Dag goes through verify_integrity, which adds the new task.
        assert [call.args[0].id for call in mock_verify_integrity.call_args_list] == [changed_run.id]
        assert {
            (ti.run_id, ti.task_id): ti.state
            for ti in session.scalars(
                select(TaskInstance).where(TaskInstance.dag_id.in_(["batched_unchanged", "batched_changed"]))
            )
        } == {
            (first_run.run_id, "task"): State.SCHEDULED,
            (second_run.run_id, "task"): State.SCHEDULED,
            (changed_run.run_id, "task"): State.SCHEDULED,
            (changed_run.run_id, "added"): State.SCHEDULED,
        }

    @mock.patch.object(
        SchedulerJobRunner,
        "_get_latest_dag_versions",
        autospec=True,
        side_effect=SchedulerJobRunner._get_latest_dag_versions,
    )
    def test_schedule_all_dag_runs_reads_latest_versions_only_for_unversioned_runs(
        self, mock_get_latest_dag_versions, dag_maker, session
    ):
        with dag_maker("batched_versioned", serialized=False, session=session):
            BashOperator(task_id="task", bash_command="echo 1")
        versioned_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        versioned_run.bundle_version = "v1-sha"
        with dag_maker("batched_unversioned", serialized=False, session=session):
            BashOperator(task_id="task", bash_command="echo 1")
        unversioned_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])

        with prohibit_commit(session) as guard:
            self.job_runner._schedule_all_dag_runs(guard, [versioned_run, unversioned_run], session=session)

        mock_get_latest_dag_versions.assert_called_once_with({"batched_unversioned"}, session=session)

    def test_get_latest_dag_versions_and_find_runs_on_them(self, dag_maker, session):
        with dag_maker("versions_changed", serialized=False, session=session) as changed_dag:
            task = BashOperator(task_id="task", bash_command="echo 1")
        old_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        new_run = dag_maker.create_dagrun_after(old_run, run_type=DagRunType.SCHEDULED)
        archived_run = dag_maker.create_dagrun_after(new_run, run_type=DagRunType.SCHEDULED)
        task.bash_command = "echo 2"
        SerializedDagModel.write_dag(
            LazyDeserializedDAG.from_dag(changed_dag), bundle_name=dag_maker.bundle_name, session=session
        )
        session.commit()
        new_version_id = DagVersion.get_latest_version("versions_changed", session=session).id
        session.execute(
            update(TaskInstance)
            .where(
                TaskInstance.run_id.in_([new_run.run_id, archived_run.run_id]),
                TaskInstance.dag_id == "versions_changed",
            )
            .values(dag_version_id=new_version_id)
        )
        # Like check_version_id_exists_in_dr, an archived attempt on the version counts.
        archived_ti = archived_run.get_task_instance("task", session=session)
        archived_ti.state = State.SUCCESS
        archived_ti.archive(reason="retry", session=session)
        with dag_maker("versions_unchanged", serialized=False, session=session):
            BashOperator(task_id="task", bash_command="echo 1")
        unchanged_run = dag_maker.create_dagrun()
        session.commit()

        latest_versions = SchedulerJobRunner._get_latest_dag_versions(
            {"versions_changed", "versions_unchanged", "no_such_dag"}, session=session
        )
        runs_on_latest = SchedulerJobRunner._find_runs_on_dag_versions(
            [old_run.id, new_run.id, archived_run.id, unchanged_run.id],
            latest_versions,
            session=session,
        )

        assert latest_versions == {
            dag_id: DagVersion.get_latest_version(dag_id, session=session).id
            for dag_id in ("versions_changed", "versions_unchanged")
        }
        assert runs_on_latest == {new_run.id, archived_run.id, unchanged_run.id}

    @pytest.mark.parametrize(
        ("states", "expected"),
        [
            pytest.param(
                {"a": TaskInstanceState.RUNNING, "b": TaskInstanceState.SUCCESS}, True, id="running"
            ),
            pytest.param(
                {"a": TaskInstanceState.SCHEDULED, "b": TaskInstanceState.QUEUED},
                True,
                id="scheduled-and-queued",
            ),
            pytest.param(
                {"a": TaskInstanceState.DEFERRED, "b": TaskInstanceState.FAILED}, True, id="deferred"
            ),
            pytest.param(
                {"a": TaskInstanceState.AWAITING_INPUT, "b": TaskInstanceState.FAILED},
                True,
                id="awaiting-input",
            ),
            pytest.param(
                {"a": TaskInstanceState.RUNNING, "b": TaskInstanceState.RESTARTING},
                False,
                id="restarting",
            ),
            pytest.param({"a": TaskInstanceState.RUNNING, "b": None}, False, id="waiting"),
            pytest.param(
                {"a": TaskInstanceState.RUNNING, "b": TaskInstanceState.UP_FOR_RETRY},
                False,
                id="up-for-retry",
            ),
            pytest.param(
                {"a": TaskInstanceState.RUNNING, "b": TaskInstanceState.UP_FOR_RESCHEDULE},
                False,
                id="up-for-reschedule",
            ),
            pytest.param(
                {"a": TaskInstanceState.SUCCESS, "b": TaskInstanceState.UPSTREAM_FAILED},
                False,
                id="all-finished",
            ),
            pytest.param({}, False, id="no-task-instances"),
        ],
    )
    @time_machine.travel(pendulum.datetime(2026, 1, 1, 12, tz="UTC"), tick=False)
    def test_find_runs_that_cannot_progress(self, dag_maker, session, states, expected):
        with dag_maker("in_flight_states", session=session):
            for task_id in states:
                EmptyOperator(task_id=task_id)
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        for task_id, state in states.items():
            dag_run.get_task_instance(task_id, session=session).state = state
        session.flush()
        dag_run.last_scheduling_decision = timezone.utcnow() + timedelta(minutes=1)
        dag_run.scheduled_by_job_id = 1
        session.flush()

        found = SchedulerJobRunner._find_runs_that_cannot_progress([dag_run.id], session=session)

        assert found == ({dag_run.id} if expected else set())

    @pytest.mark.parametrize("column", ["updated_at", "scheduled_dttm"])
    @pytest.mark.parametrize(
        ("seconds_after_decision", "expected"),
        [
            pytest.param(-6, True, id="before-the-slack"),
            # A clock behind the scheduler's, or a commit that came later.
            pytest.param(-5, False, id="at-the-slack"),
            pytest.param(-3, False, id="within-the-slack"),
            pytest.param(1, False, id="after-the-decision"),
        ],
    )
    @time_machine.travel(pendulum.datetime(2026, 1, 1, 12, tz="UTC"), tick=False)
    def test_find_runs_that_cannot_progress_leaves_runs_with_a_task_changed_since(
        self, dag_maker, session, column, seconds_after_decision, expected
    ):
        """A finished task instance that changed, or a task instance scheduled, since the decision less the slack."""
        with dag_maker("changed_since", session=session):
            EmptyOperator(task_id="done") >> EmptyOperator(task_id="running")
            EmptyOperator(task_id="queued")
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        dag_run.get_task_instance("done", session=session).state = TaskInstanceState.SUCCESS
        dag_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
        dag_run.get_task_instance("queued", session=session).state = TaskInstanceState.QUEUED
        session.flush()
        dag_run.last_scheduling_decision = timezone.utcnow() + timedelta(minutes=1)
        dag_run.scheduled_by_job_id = 1
        session.flush()
        session.execute(
            update(TaskInstance)
            .where(
                TaskInstance.dag_id == dag_run.dag_id,
                TaskInstance.task_id == ("done" if column == "updated_at" else "queued"),
            )
            .values({column: dag_run.last_scheduling_decision + timedelta(seconds=seconds_after_decision)})
        )

        found = SchedulerJobRunner._find_runs_that_cannot_progress([dag_run.id], session=session)

        assert found == ({dag_run.id} if expected else set())

    @time_machine.travel(pendulum.datetime(2026, 1, 1, 12, tz="UTC"), tick=False)
    def test_find_runs_that_cannot_progress_compares_each_run_with_its_own_decision(self, dag_maker, session):
        """No bound shared by the whole batch, such as the earliest or latest decision less the slack."""
        now = timezone.utcnow()
        dag_runs = []
        for name, decision, finished_at in (
            ("recent_decision", now, now - timedelta(seconds=6)),
            ("old_decision", now - timedelta(minutes=1), now - timedelta(seconds=30)),
        ):
            with dag_maker(name, session=session):
                EmptyOperator(task_id="done") >> EmptyOperator(task_id="running")
            dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
            dag_run.get_task_instance("done", session=session).state = TaskInstanceState.SUCCESS
            dag_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
            session.flush()
            dag_run.last_scheduling_decision = decision
            dag_run.scheduled_by_job_id = 1
            session.execute(
                update(TaskInstance)
                .where(TaskInstance.dag_id == name, TaskInstance.task_id == "done")
                .values(updated_at=finished_at)
            )
            dag_runs.append(dag_run)
        session.flush()

        found = SchedulerJobRunner._find_runs_that_cannot_progress(
            [dag_run.id for dag_run in dag_runs], session=session
        )

        # The task instance of "old_decision" finished after that run's last examination.
        assert found == {dag_runs[0].id}

    @pytest.mark.parametrize(
        "case", ["never-examined", "upstream-failed-after-examination", "last-examination-failed"]
    )
    def test_find_runs_that_cannot_progress_leaves_runs_that_may_have_changed(self, dag_maker, session, case):
        with dag_maker("in_flight_changed", session=session):
            EmptyOperator(task_id="upstream") >> EmptyOperator(task_id="downstream")
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        dag_run.get_task_instance("upstream", session=session).state = TaskInstanceState.SUCCESS
        dag_run.get_task_instance("downstream", session=session).state = TaskInstanceState.RUNNING
        session.flush()
        if case == "last-examination-failed":
            # Raised after recording the examination, so no scheduling job is left on the run.
            dag_run.last_scheduling_decision = timezone.utcnow()
            session.execute(
                update(TaskInstance)
                .where(TaskInstance.dag_id == dag_run.dag_id)
                .values(updated_at=dag_run.last_scheduling_decision - timedelta(minutes=1))
            )
        elif case == "upstream-failed-after-examination":
            dag_run.last_scheduling_decision = timezone.utcnow()
            dag_run.scheduled_by_job_id = 1
            # Marked failed by hand after the last examination.
            session.execute(
                update(TaskInstance)
                .where(TaskInstance.dag_id == dag_run.dag_id, TaskInstance.task_id == "upstream")
                .values(
                    state=TaskInstanceState.FAILED,
                    updated_at=dag_run.last_scheduling_decision + timedelta(seconds=1),
                )
            )
        session.flush()

        assert SchedulerJobRunner._find_runs_that_cannot_progress([dag_run.id], session=session) == set()

    def test_find_runs_that_cannot_progress_ignores_archived_attempts(self, dag_maker, session):
        with dag_maker("in_flight_archived", session=session):
            EmptyOperator(task_id="running")
            EmptyOperator(task_id="superseded")
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        dag_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
        # A superseded attempt that never started is archived with its waiting state.
        dag_run.get_task_instance("superseded", session=session).archive(reason="superseded", session=session)
        session.flush()
        dag_run.last_scheduling_decision = timezone.utcnow()
        dag_run.scheduled_by_job_id = 1
        session.flush()

        assert SchedulerJobRunner._find_runs_that_cannot_progress([dag_run.id], session=session) == {
            dag_run.id
        }

    @mock.patch.object(DagRun, "update_state", autospec=True, side_effect=DagRun.update_state)
    def test_schedule_all_dag_runs_skips_examining_runs_that_cannot_progress(
        self, mock_update_state, dag_maker, session
    ):
        def make_run(dag_id, states, *, dag_kwargs=None, **run_kwargs):
            with dag_maker(dag_id, serialized=False, session=session, **(dag_kwargs or {})) as dag:
                for task_id in states:
                    BashOperator(task_id=task_id, bash_command="echo 1")
            dag_run = dag_maker.create_dagrun(
                state=DagRunState.RUNNING, start_date=timezone.utcnow(), **run_kwargs
            )
            for task_id, state in states.items():
                dag_run.get_task_instance(task_id, session=session).state = state
            return dag, dag_run

        in_flight_states = {"running": TaskInstanceState.RUNNING, "done": TaskInstanceState.SUCCESS}
        _, in_flight_run = make_run("exam_in_flight", in_flight_states)
        _, versioned_run = make_run("exam_versioned", in_flight_states)
        versioned_run.bundle_version = "v1-sha"
        _, versioned_run_without_version = make_run("exam_versioned_without_version", in_flight_states)
        versioned_run_without_version.bundle_version = "v1-sha"
        # Its Dag version was removed, so it runs on the latest version, which no longer has the running task.
        versioned_run_without_version.created_dag_version_id = None
        with dag_maker("exam_versioned_without_version", serialized=False, session=session):
            BashOperator(task_id="done", bash_command="echo 1")
        _, deferred_run = make_run(
            "exam_deferred", {"deferred": TaskInstanceState.DEFERRED, "done": TaskInstanceState.SUCCESS}
        )
        _, rescheduled_run = make_run("exam_rescheduled", in_flight_states)
        _, waiting_run = make_run("exam_waiting", {"running": TaskInstanceState.RUNNING, "waiting": None})
        changed_dag, changed_run = make_run("exam_changed", in_flight_states)
        BashOperator(task_id="added", bash_command="echo 1", dag=changed_dag)
        SerializedDagModel.write_dag(
            LazyDeserializedDAG.from_dag(changed_dag), bundle_name=dag_maker.bundle_name, session=session
        )
        _, timed_out_run = make_run(
            "exam_timed_out", in_flight_states, dag_kwargs={"dagrun_timeout": timedelta(seconds=60)}
        )
        timed_out_run.start_date = timezone.utcnow() - timedelta(minutes=5)
        _, future_run = make_run(
            "exam_future", in_flight_states, logical_date=timezone.utcnow() + timedelta(days=1)
        )
        with dag_maker("exam_upstream_failed", serialized=False, session=session):
            BashOperator(task_id="done", bash_command="echo 1") >> BashOperator(
                task_id="running", bash_command="echo 1"
            )
        upstream_failed_run = dag_maker.create_dagrun(state=DagRunState.RUNNING, start_date=timezone.utcnow())
        for task_id, state in in_flight_states.items():
            upstream_failed_run.get_task_instance(task_id, session=session).state = state
        dag_runs = [
            in_flight_run,
            versioned_run,
            versioned_run_without_version,
            deferred_run,
            rescheduled_run,
            waiting_run,
            changed_run,
            timed_out_run,
            future_run,
            upstream_failed_run,
        ]
        session.flush()
        examined_at = timezone.utcnow()
        for dag_run in dag_runs:
            dag_run.last_scheduling_decision = examined_at
            dag_run.scheduled_by_job_id = 1
        session.execute(update(TaskInstance).values(updated_at=examined_at - timedelta(minutes=1)))
        # Scheduled again after the last examination, for example by a trigger resuming it.
        rescheduled_run.get_task_instance("running", session=session).scheduled_dttm = (
            examined_at + timedelta(seconds=1)
        )
        session.flush()
        # Marked failed by hand after the last examination, while its downstream runs.
        session.execute(
            update(TaskInstance)
            .where(TaskInstance.dag_id == "exam_upstream_failed", TaskInstance.task_id == "done")
            .values(state=TaskInstanceState.FAILED, updated_at=examined_at + timedelta(seconds=1))
        )
        session.commit()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        self.job_runner.job.id = 42

        with prohibit_commit(session) as guard:
            self.job_runner._schedule_all_dag_runs(guard, dag_runs, session=session)

        assert [call.args[0].id for call in mock_update_state.call_args_list] == [
            versioned_run_without_version.id,
            rescheduled_run.id,
            waiting_run.id,
            changed_run.id,
            upstream_failed_run.id,
        ]
        for dag_run in (in_flight_run, versioned_run, deferred_run):
            assert dag_run.state == DagRunState.RUNNING
            assert dag_run.scheduled_by_job_id == 42
            assert dag_run.last_scheduling_decision > examined_at
        assert (
            versioned_run_without_version.get_task_instance("running", session=session).state
            == TaskInstanceState.REMOVED
        )
        assert versioned_run_without_version.state == DagRunState.SUCCESS
        # Checking the integrity of the run whose Dag changed added a task instance ready at once.
        assert changed_run.get_task_instance("added", session=session).state == TaskInstanceState.SCHEDULED
        assert timed_out_run.state == DagRunState.FAILED
        assert timed_out_run.get_task_instance("running", session=session).state == TaskInstanceState.SKIPPED
        # Not examined yet: the run keeps its turn.
        assert future_run.last_scheduling_decision == examined_at
        assert upstream_failed_run.state == DagRunState.FAILED
        assert (
            upstream_failed_run.get_task_instance("running", session=session).state
            == TaskInstanceState.UPSTREAM_FAILED
        )

    def test_schedule_all_dag_runs_examines_a_run_whose_task_instance_finished_during_the_loop(
        self, dag_maker, session
    ):
        with dag_maker("exam_finished_during_loop", serialized=False, session=session):
            BashOperator(task_id="running", bash_command="echo 1")
            BashOperator(task_id="finishing", bash_command="echo 1")
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING, start_date=timezone.utcnow())
        for task_id in ("running", "finishing"):
            dag_run.get_task_instance(task_id, session=session).state = TaskInstanceState.RUNNING
        session.flush()
        dag_run.last_scheduling_decision = timezone.utcnow()
        dag_run.scheduled_by_job_id = 1
        session.commit()
        find_runs = SchedulerJobRunner._find_runs_that_cannot_progress

        with time_machine.travel(timezone.utcnow() + timedelta(minutes=1), tick=False) as traveller:

            def find_runs_then_finish_a_task_instance(run_ids, *, session):
                found = find_runs(run_ids, session=session)
                # Another process finishes a task instance after the query, then the loop takes long.
                session.execute(
                    update(TaskInstance)
                    .where(TaskInstance.dag_id == dag_run.dag_id, TaskInstance.task_id == "finishing")
                    .values(state=TaskInstanceState.SUCCESS, updated_at=timezone.utcnow())
                )
                traveller.shift(EXAMINATION_SKIP_CLOCK_SLACK * 2)
                return found

            self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
            with (
                mock.patch.object(
                    SchedulerJobRunner,
                    "_find_runs_that_cannot_progress",
                    autospec=True,
                    side_effect=find_runs_then_finish_a_task_instance,
                ),
                prohibit_commit(session) as guard,
            ):
                self.job_runner._schedule_all_dag_runs(guard, [dag_run], session=session)
            session.flush()

        # Skipped this time, but the finished task instance is newer than the recorded examination.
        assert SchedulerJobRunner._find_runs_that_cannot_progress([dag_run.id], session=session) == set()

    @pytest.mark.parametrize("deferred", [False, True], ids=["sibling-scheduled", "deferred-sibling-resumed"])
    @mock.patch.object(DagRun, "update_state", autospec=True, side_effect=DagRun.update_state)
    def test_do_scheduling_fails_in_flight_tis_once_no_task_is_left_to_schedule(
        self, mock_update_state, dag_maker, session, deferred
    ):
        """An upstream marked failed by hand fails its running downstream when nothing else is to schedule."""
        with dag_maker("upstream_marked_failed", schedule=None, session=session):
            BashOperator(task_id="done", bash_command="echo 1") >> BashOperator(
                task_id="running", bash_command="echo 1"
            )
            # Sorts after "running": the check stops at the first task instance, in task id order, whose
            # dependencies are met.
            BashOperator(task_id="sibling", bash_command="echo 1")
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING, start_date=timezone.utcnow())

        def get_state(task_id):
            session.expire_all()
            return dag_run.get_task_instance(task_id, session=session).state

        start = timezone.utcnow()
        with time_machine.travel(start, tick=False) as traveller:

            def run_loop_at(seconds):
                traveller.move_to(start + timedelta(seconds=seconds))
                mock_update_state.reset_mock()
                self.job_runner._do_scheduling(session)
                return mock_update_state.call_count

            dag_run.get_task_instance("done", session=session).state = TaskInstanceState.SUCCESS
            dag_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
            if deferred:
                dag_run.get_task_instance("sibling", session=session).state = TaskInstanceState.DEFERRED
            dag_run.last_scheduling_decision = start
            session.flush()
            dag_run.get_task_instance("done", session=session).set_state(
                TaskInstanceState.FAILED, session=session
            )
            job = Job()
            session.add(job)
            session.commit()
            self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

            # Examined in full: it schedules the sibling, or the deferred sibling keeps the check from running.
            # More than EXAMINATION_SKIP_CLOCK_SLACK after the hand mark, so the mark alone does not make the next
            # examination full.
            assert run_loop_at(10) == 1
            assert get_state("running") == TaskInstanceState.RUNNING
            if deferred:
                # Skipped while the sibling stays deferred, as main does not run the check either.
                assert run_loop_at(11) == 0
                assert get_state("running") == TaskInstanceState.RUNNING
                # The trigger fired.
                traveller.move_to(start + timedelta(seconds=12))
                sibling = dag_run.get_task_instance("sibling", session=session)
                handle_event_submit(TriggerEvent({}), task_instance=sibling, session=session)
                session.commit()
            else:
                assert get_state("sibling") == TaskInstanceState.QUEUED

            assert run_loop_at(13) == 1

        assert get_state("running") == TaskInstanceState.UPSTREAM_FAILED

    @mock.patch.object(DagRun, "update_state", autospec=True, side_effect=DagRun.update_state)
    def test_do_scheduling_examines_a_run_in_full_once_after_scheduling_its_tasks(
        self, mock_update_state, dag_maker, session
    ):
        with dag_maker("scheduled_then_skipped", schedule=None, session=session):
            BashOperator(task_id="task", bash_command="echo 1")
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING, start_date=timezone.utcnow())
        job = Job()
        session.add(job)
        session.commit()
        self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

        start = timezone.utcnow()
        examinations = []
        with time_machine.travel(start, tick=False) as traveller:
            # Further apart than EXAMINATION_SKIP_CLOCK_SLACK.
            for seconds in (0, 10, 20):
                traveller.move_to(start + timedelta(seconds=seconds))
                mock_update_state.reset_mock()
                self.job_runner._do_scheduling(session)
                examinations.append(mock_update_state.call_count)
                session.expire_all()

        # Scheduling the task skips the check of the task instances in flight, so the next examination is full.
        assert examinations == [1, 1, 0]
        assert dag_run.get_task_instance("task", session=session).state == TaskInstanceState.QUEUED

    @mock.patch.object(DagRun, "update_state", autospec=True, side_effect=DagRun.update_state)
    def test_do_scheduling_examines_a_run_in_full_after_an_examination_that_failed(
        self, mock_update_state, dag_maker, session
    ):
        with dag_maker("examination_failed", schedule=None, session=session):
            BashOperator(task_id="done", bash_command="echo 1") >> BashOperator(
                task_id="running", bash_command="echo 1"
            )
        dag_run = dag_maker.create_dagrun(state=DagRunState.RUNNING, start_date=timezone.utcnow())

        start = timezone.utcnow()
        with time_machine.travel(start, tick=False) as traveller:
            dag_run.get_task_instance("done", session=session).state = TaskInstanceState.SUCCESS
            dag_run.get_task_instance("running", session=session).state = TaskInstanceState.RUNNING
            dag_run.last_scheduling_decision = start
            dag_run.scheduled_by_job_id = 1
            session.flush()
            dag_run.get_task_instance("done", session=session).set_state(
                TaskInstanceState.FAILED, session=session
            )
            job = Job()
            session.add(job)
            session.commit()
            self.job_runner = SchedulerJobRunner(job=job, executors=[self.null_exec])

            # More than EXAMINATION_SKIP_CLOCK_SLACK after the hand mark.
            traveller.move_to(start + timedelta(seconds=10))
            with mock.patch.object(
                DagRun, "task_instance_scheduling_decisions", autospec=True, side_effect=RuntimeError
            ):
                self.job_runner._do_scheduling(session)
            assert mock_update_state.call_count == 1
            session.expire_all()
            # Still ordered after the runs examined before it.
            assert dag_run.last_scheduling_decision == start + timedelta(seconds=10)

            traveller.move_to(start + timedelta(seconds=20))
            mock_update_state.reset_mock()
            self.job_runner._do_scheduling(session)

        assert mock_update_state.call_count == 1
        session.expire_all()
        assert (
            dag_run.get_task_instance("running", session=session).state == TaskInstanceState.UPSTREAM_FAILED
        )

    def test_verify_integrity_updates_dag_version_for_waiting_tasks(self, dag_maker, session):
        with dag_maker("test_version_update_with_waiting_task", serialized=False, session=session) as dag:
            upstream = BashOperator(task_id="upstream", bash_command="echo upstream")
            downstream = BashOperator(task_id="downstream", bash_command="echo downstream")
            BashOperator(task_id="finished", bash_command="echo finished")
            upstream >> downstream

        dr = dag_maker.create_dagrun()
        assert dr.bundle_version is None
        upstream_ti = dr.get_task_instance("upstream", session=session)
        upstream_ti.state = State.RUNNING
        downstream_ti = dr.get_task_instance("downstream", session=session)
        assert downstream_ti.state is None
        original_version_id = downstream_ti.dag_version_id
        finished_ti = dr.get_task_instance("finished", session=session)
        finished_ti.state = State.SUCCESS
        assert finished_ti.dag_version_id == original_version_id
        session.commit()

        downstream.bash_command = "echo updated downstream"
        SerializedDagModel.write_dag(
            LazyDeserializedDAG.from_dag(dag), bundle_name=dag_maker.bundle_name, session=session
        )
        session.commit()
        latest_version_id = DagVersion.get_latest_version(dr.dag_id, session=session).id
        assert latest_version_id != original_version_id

        self.job_runner = SchedulerJobRunner(job=Job())
        self.job_runner._schedule_dag_run(dr, session)
        session.commit()

        session.refresh(upstream_ti)
        session.refresh(downstream_ti)
        session.refresh(finished_ti)
        assert upstream_ti.dag_version_id == latest_version_id
        assert downstream_ti.state is None
        assert downstream_ti.dag_version_id == latest_version_id
        assert finished_ti.state == State.SUCCESS
        assert finished_ti.dag_version_id == original_version_id

        upstream_ti.state = State.SUCCESS
        session.commit()
        self.job_runner._schedule_dag_run(dr, session)
        session.commit()

        session.refresh(downstream_ti)
        assert downstream_ti.state == State.SCHEDULED
        assert downstream_ti.dag_version_id == latest_version_id

    @pytest.mark.parametrize(
        ("new_length", "expected_states"),
        [
            (1, {0: TaskInstanceState.SCHEDULED, 1: TaskInstanceState.REMOVED}),
            (3, dict.fromkeys(range(3), TaskInstanceState.SCHEDULED)),
        ],
    )
    def test_verify_integrity_keeps_mapped_tis_while_cleared_producer_reruns(
        self, dag_maker, session, new_length, expected_states
    ):
        with dag_maker("test_cleared_mapped_producer", session=session):
            size = EmptyOperator(task_id="size")
            MockOperator.partial(task_id="mapped").expand(arg1=size.output)
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        assert dr.bundle_version is None
        size_ti = dr.get_task_instance("size", session=session)
        size_ti.state = TaskInstanceState.SUCCESS
        push_mapped_length(size_ti, [1, 2], session=session)
        dr.task_instance_scheduling_decisions(session=session)
        for ti in dr.get_task_instances(session=session):
            ti.state = TaskInstanceState.SUCCESS
        session.flush()
        clear_task_instances(dr.get_task_instances(session=session), session)

        with dag_maker("test_cleared_mapped_producer", session=session):
            size = EmptyOperator(task_id="size")
            MockOperator.partial(task_id="mapped").expand(arg1=size.output)
            EmptyOperator(task_id="added")

        self.job_runner = SchedulerJobRunner(job=Job())
        self.job_runner._schedule_dag_run(dr, session)

        tis = dr.get_task_instances(session=session)
        assert "added" in {ti.task_id for ti in tis}
        assert {ti.map_index: ti.state for ti in tis if ti.task_id == "mapped"} == {0: None, 1: None}

        size_ti = dr.get_task_instance("size", session=session)
        size_ti.state = TaskInstanceState.SUCCESS
        push_mapped_length(size_ti, list(range(new_length)), session=session)
        self.job_runner._schedule_dag_run(dr, session)
        session.expire_all()

        tis = dr.get_task_instances(session=session)
        assert {ti.map_index: ti.state for ti in tis if ti.task_id == "mapped"} == expected_states

    def test_verify_integrity_not_called_for_versioned_bundles(self, dag_maker, session):
        with dag_maker("test_verify_integrity_if_dag_not_changed") as dag:
            BashOperator(task_id="dummy", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        orm_dag = dag_maker.dag_model
        assert orm_dag is not None
        self.job_runner._create_dag_runs([orm_dag], session)

        drs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(drs) == 1
        dr = drs[0]
        # Simulate versioned bundle by adding a version to dr.bundle_version
        dr.bundle_version = "1"
        session.merge(dr)
        session.commit()
        drs = session.scalars(select(DagRun).options(joinedload(DagRun.task_instances))).unique().all()
        dr = drs[0]
        assert dr.bundle_version == "1"
        dag_version_1 = DagVersion.get_latest_version(dr.dag_id, session=session)

        # Now let's say the DAG got updated (new task got added)
        BashOperator(task_id="bash_task_1", dag=dag_maker.dag, bash_command="echo hi")
        sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
        session.commit()
        dag_version_2 = DagVersion.get_latest_version(dr.dag_id, session=session)
        assert dag_version_2 != dag_version_1

        # Verify that DagRun.verify_integrity is not called
        with mock.patch("airflow.jobs.scheduler_job_runner.DagRun.verify_integrity") as mock_verify_integrity:
            self.job_runner._schedule_dag_run(dr, session)
            mock_verify_integrity.assert_not_called()

    @pytest.mark.need_serialized_dag
    def test_retry_still_in_executor(self, dag_maker, session):
        """
        Checks if the scheduler does not put a task in limbo, when a task is retried
        but is still present in the executor.
        """
        executor = MockExecutor(do_update=False)

        with dag_maker(
            dag_id="test_retry_still_in_executor",
            schedule="@once",
            session=session,
        ) as dag:
            dag_task1 = BashOperator(
                task_id="test_retry_handling_op",
                bash_command="exit 1",
                retries=1,
            )
        dag_maker.dag_model.calculate_dagrun_date_fields(dag, reference_run=None)

        @provide_session
        def do_schedule(*, session: Session = NEW_SESSION):
            # Use a empty file since the above mock will return the
            # expected DAGs. Also specify only a single file so that it doesn't
            # try to schedule the above DAG repeatedly.
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[executor])

            scheduler_job.heartrate = 0
            # Since the DAG is not in the directory watched by scheduler job,
            # it would've been marked as deleted and not being scheduled.
            with mock.patch.object(DagModel, "deactivate_deleted_dags"):
                with mock.patch(
                    "airflow.executors.executor_loader.ExecutorLoader.load_executor"
                ) as loader_mock:
                    loader_mock.side_effect = executor.get_mock_loader_side_effect()
                    run_job(scheduler_job, execute_callable=self.job_runner._execute)

        do_schedule()
        with create_session() as session:
            ti = session.scalars(
                select(TaskInstance).where(
                    TaskInstance.dag_id == "test_retry_still_in_executor",
                    TaskInstance.task_id == "test_retry_handling_op",
                )
            ).first()
        assert ti is not None, "Task not created by scheduler"

        def run_with_error(ti, ignore_ti_state=False):
            ti.refresh_from_task(dag_maker.serialized_dag.get_task(dag_task1.task_id))
            with contextlib.suppress(AirflowException):
                run_task_instance(ti, dag_task1, ignore_ti_state=ignore_ti_state)

        assert ti.try_number == 1

        # At this point, scheduler has tried to schedule the task once and
        # heartbeated the executor once, which moved the state of the task from
        # SCHEDULED to QUEUED and then to SCHEDULED, to fail the task execution
        # we need to ignore the TaskInstance state as SCHEDULED is not a valid state to start
        # executing task.
        def get_current_ti():
            session.expire_all()
            return session.scalar(
                select(TaskInstance).where(
                    TaskInstance.dag_id == "test_retry_still_in_executor",
                    TaskInstance.task_id == "test_retry_handling_op",
                )
            )

        run_with_error(ti, ignore_ti_state=True)
        ti = get_current_ti()
        assert ti.state == State.UP_FOR_RETRY
        assert ti.try_number == 2

        ti.refresh_from_db(lock_for_update=True, session=session)
        ti.state = State.SCHEDULED
        session.merge(ti)
        session.commit()

        # To verify that task does get re-queued.
        executor.do_update = True
        do_schedule()
        ti = get_current_ti()
        assert ti.try_number == 2
        assert ti.state == State.SUCCESS

    def test_adopt_or_reset_orphaned_tasks_nothing(self):
        """Try with nothing."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        assert self.job_runner.adopt_or_reset_orphaned_tasks(session=session) == 0

    @pytest.mark.parametrize(
        "adoptable_state",
        list(sorted(State.adoptable_states)),
    )
    def test_adopt_or_reset_resettable_tasks(self, dag_maker, adoptable_state, session):

        dag_id = "test_adopt_or_reset_adoptable_tasks_" + adoptable_state.name
        with dag_maker(dag_id=dag_id, schedule="@daily"):
            task_id = dag_id + "_task"
            EmptyOperator(task_id=task_id)
        old_job = Job()
        session.add(old_job)
        session.commit()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.MANUAL)
        ti = dr1.get_task_instances(session=session)[0]
        ti.state = adoptable_state
        ti.queued_by_job_id = old_job.id
        old_ti_id = ti.id
        old_try_number = ti.try_number
        session.merge(ti)
        session.merge(dr1)
        session.commit()

        num_reset_tis = self.job_runner.adopt_or_reset_orphaned_tasks(session=session)
        assert num_reset_tis == 1

        ti.refresh_from_db(session=session)
        assert ti.id == old_ti_id
        assert ti.working_set is None
        current = dr1.get_task_instance(task_id, session=session)
        assert current.id != old_ti_id
        assert (
            session.scalar(
                select(TaskInstance)
                .where(TaskInstance.working_set.is_(None))
                .where(
                    TaskInstance.dag_id == ti.dag_id,
                    TaskInstance.task_id == ti.task_id,
                    TaskInstance.run_id == ti.run_id,
                    TaskInstance.map_index == ti.map_index,
                    TaskInstance.try_number == old_try_number,
                    TaskInstance.id == old_ti_id,
                )
                .execution_options(include_all_attempts=True)
            )
            is not None
        )

    @pytest.mark.parametrize("ti_state", [TaskInstanceState.QUEUED, TaskInstanceState.SCHEDULED])
    def test_process_executor_events_queued_ti_retry_preserves_history(self, ti_state, dag_maker, session):
        """
        Regression test for #65366 / #67238.

        When an executor reports FAILED for a TI that is QUEUED or SCHEDULED
        (killed externally before it could start), the scheduler calls handle_failure()
        which must call prepare_db_for_next_try() so that TaskInstanceHistory is recorded
        with the correct hostname and start_date.
        """
        dag_id = "test_queued_ti_retry_history"
        task_id = "dummy"
        hostname = "worker-node-42"
        external_executor_id = "previous-worker"

        with dag_maker(dag_id=dag_id, fileloc="/test_path/"):
            task = EmptyOperator(task_id=task_id, retries=2)

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)
        ti.state = ti_state
        ti.hostname = hostname
        ti.external_executor_id = external_executor_id
        ti.start_date = DEFAULT_DATE
        ti.try_number = 1
        ti.max_tries = 2
        session.merge(ti)
        session.commit()

        old_ti_id = ti.id

        executor = MockExecutor(do_update=False)
        executor.event_buffer[TaskInstanceUuid(ti.id)] = TaskInstanceState.FAILED, None

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[executor])
        self.job_runner._process_executor_events(executor=executor, session=session)

        session.expire_all()
        ti.refresh_from_db(session=session)
        successor = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.task_id == task_id,
            )
        )

        assert successor.state == State.UP_FOR_RETRY
        assert successor.try_number == 2
        assert successor.id != old_ti_id, "prepare_db_for_next_try must assign a new UUID"
        assert successor.external_executor_id is None
        assert (ti.id, ti.state, ti.working_set) == (old_ti_id, State.FAILED, None)

        tih = session.scalar(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .where(TaskInstance.id == old_ti_id)
            .execution_options(include_all_attempts=True)
        )
        assert tih is not None, "TaskInstanceHistory must be created for non-RUNNING retry"
        assert tih.try_number == 1
        assert tih.hostname == hostname
        assert tih.external_executor_id == external_executor_id
        assert tih.start_date == DEFAULT_DATE

    def test_adopt_or_reset_orphaned_tasks_external_triggered_dag(self, dag_maker, session):
        dag_id = "test_reset_orphaned_tasks_external_triggered_dag"
        with dag_maker(dag_id=dag_id, schedule="@daily"):
            task_id = dag_id + "_task"
            EmptyOperator(task_id=task_id)

        old_job = Job()
        session.add(old_job)
        session.flush()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.MANUAL)
        ti = dr1.get_task_instances(session=session)[0]
        ti.state = State.QUEUED
        ti.queued_by_job_id = old_job.id
        session.merge(ti)
        session.merge(dr1)
        session.commit()

        num_reset_tis = self.job_runner.adopt_or_reset_orphaned_tasks(session=session)
        assert num_reset_tis == 1

    def test_adopt_or_reset_orphaned_tasks_backfill_dag(self, dag_maker):
        dag_id = "test_adopt_or_reset_orphaned_tasks_backfill_dag"
        with dag_maker(dag_id=dag_id, schedule="@daily"):
            task_id = dag_id + "_task"
            EmptyOperator(task_id=task_id)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        session.add(scheduler_job)
        session.flush()

        dr1 = dag_maker.create_dagrun(run_type=DagRunType.BACKFILL_JOB)

        ti = dr1.get_task_instances(session=session)[0]
        ti.state = State.SCHEDULED
        session.merge(ti)
        session.merge(dr1)
        session.flush()

        assert dr1.run_type == DagRunType.BACKFILL_JOB
        assert self.job_runner.adopt_or_reset_orphaned_tasks(session=session) == 0
        session.rollback()

    def test_reset_orphaned_tasks_no_orphans(self, dag_maker):
        dag_id = "test_reset_orphaned_tasks_no_orphans"
        with dag_maker(dag_id=dag_id, schedule="@daily"):
            task_id = dag_id + "_task"
            EmptyOperator(task_id=task_id)

        scheduler_job = Job()
        scheduler_job.state = "running"
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        session.add(scheduler_job)
        session.flush()

        dr1 = dag_maker.create_dagrun()
        tis = dr1.get_task_instances(session=session)
        tis[0].state = State.RUNNING
        tis[0].queued_by_job_id = scheduler_job.id
        session.merge(dr1)
        session.merge(tis[0])
        session.flush()

        assert self.job_runner.adopt_or_reset_orphaned_tasks(session=session) == 0
        tis[0].refresh_from_db()
        assert tis[0].state == State.RUNNING

    def test_reset_orphaned_tasks_non_running_dagruns(self, dag_maker):
        """Ensure orphaned tasks with non-running dagruns are not reset."""
        dag_id = "test_reset_orphaned_tasks_non_running_dagruns"
        with dag_maker(dag_id=dag_id, schedule="@daily"):
            task_id = dag_id + "_task"
            EmptyOperator(task_id=task_id)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        session.add(scheduler_job)
        session.flush()

        dr1 = dag_maker.create_dagrun()
        dr1.state = State.QUEUED
        tis = dr1.get_task_instances(session=session)
        assert len(tis) == 1
        tis[0].state = State.SCHEDULED
        session.merge(dr1)
        session.merge(tis[0])
        session.flush()

        assert self.job_runner.adopt_or_reset_orphaned_tasks(session=session) == 0
        session.rollback()

    def test_adopt_or_reset_orphaned_tasks_stale_scheduler_jobs(self, dag_maker):
        # todo: this fails
        dag_id = "test_adopt_or_reset_orphaned_tasks_stale_scheduler_jobs"
        with dag_maker(dag_id=dag_id, schedule="@daily"):
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        session = settings.Session()
        scheduler_job.state = State.RUNNING
        scheduler_job.latest_heartbeat = timezone.utcnow()
        session.add(scheduler_job)

        old_job = Job()
        old_job_runner = SchedulerJobRunner(job=old_job)
        old_job_runner.job.state = State.RUNNING
        old_job_runner.job.latest_heartbeat = timezone.utcnow() - timedelta(minutes=15)
        session.add(old_job)
        session.flush()

        dr1 = dag_maker.create_dagrun(
            run_type=DagRunType.SCHEDULED,
            logical_date=DEFAULT_DATE,
            start_date=timezone.utcnow(),
        )

        ti1, ti2 = dr1.get_task_instances(session=session)
        dr1.state = State.RUNNING
        ti1.state = State.QUEUED
        ti1.queued_by_job_id = old_job.id
        session.merge(dr1)
        session.merge(ti1)

        ti2.state = State.QUEUED
        ti2.queued_by_job_id = scheduler_job.id
        session.merge(ti2)
        session.flush()

        num_reset_tis = self.job_runner.adopt_or_reset_orphaned_tasks(session=session)

        assert num_reset_tis == 1

        session.refresh(ti1)
        assert ti1.state == State.FAILED
        current = dr1.get_task_instance(ti1.task_id, session=session)
        assert current.id != ti1.id
        assert current.state is None
        session.refresh(ti2)
        assert ti2.state == State.QUEUED
        session.rollback()

    def test_adopt_or_reset_orphaned_tasks_only_fails_scheduler_jobs(self, caplog):
        """Make sure we only set SchedulerJobs to failed, not all jobs"""
        session = settings.Session()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        scheduler_job.state = State.RUNNING
        scheduler_job.latest_heartbeat = timezone.utcnow()
        session.add(scheduler_job)
        session.flush()

        old_job = Job()
        self.job_runner = SchedulerJobRunner(job=old_job)
        old_job.state = State.RUNNING
        old_job.latest_heartbeat = timezone.utcnow() - timedelta(minutes=15)
        session.add(old_job)
        session.flush()

        old_task_job = Job(state=State.RUNNING)
        old_task_job.latest_heartbeat = timezone.utcnow() - timedelta(minutes=15)
        session.add(old_task_job)
        session.flush()

        with caplog.at_level("INFO", logger="airflow.jobs.scheduler_job_runner"):
            self.job_runner.adopt_or_reset_orphaned_tasks(session=session)
        session.expire_all()

        assert old_job.state == State.FAILED
        assert old_task_job.state == State.RUNNING
        assert "Marked 1 SchedulerJob instances as failed" in caplog.messages

    def test_adopt_or_reset_orphaned_tasks_fails_stale_executor_jobs(self):
        """A stale ExecutorJob row gets marked failed with an end_date, a fresh one is left alone."""
        session = settings.Session()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        stale_executor_job = Job(job_type=EXECUTOR_JOB_TYPE, state=State.RUNNING)
        stale_executor_job.latest_heartbeat = timezone.utcnow() - timedelta(minutes=15)
        session.add(stale_executor_job)

        fresh_executor_job = Job(job_type=EXECUTOR_JOB_TYPE, state=State.RUNNING)
        fresh_executor_job.latest_heartbeat = timezone.utcnow()
        session.add(fresh_executor_job)
        session.flush()

        self.job_runner.adopt_or_reset_orphaned_tasks(session=session)
        session.expire_all()

        assert stale_executor_job.state == State.FAILED
        assert stale_executor_job.end_date is not None
        assert fresh_executor_job.state == State.RUNNING
        assert fresh_executor_job.end_date is None

    def test_should_update_dag_next_dagrun(self, session, dag_maker):
        """We should always update next_dagrun after scheduler creates a new dag run."""
        with dag_maker(schedule="0 0 * * *"):
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        with patch("airflow.models.dag.DagModel.calculate_dagrun_date_fields") as mock_calc:
            self.job_runner._create_dag_runs(dag_models=[dag_maker.dag_model], session=session)
        assert mock_calc.called

    @pytest.mark.parametrize(
        "expected",
        [
            DagRunInfo(
                run_after=pendulum.now(),
                data_interval=None,
                partition_date=None,
                partition_key="helloooooo",
            ),
            DagRunInfo(
                run_after=pendulum.now(),
                data_interval=DataInterval(pendulum.today(), pendulum.today()),
                partition_date=None,
                partition_key=None,
            ),
        ],
    )
    @patch("airflow.timetables.base.Timetable.next_run_info_from_dag_model")
    @patch("airflow.serialization.definitions.dag.SerializedDAG.create_dagrun")
    def test_should_use_info_from_timetable(self, mock_create, mock_next, expected, session, dag_maker):
        """We should always update next_dagrun after scheduler creates a new dag run."""
        mock_next.return_value = expected
        with dag_maker(schedule="0 0 * * *"):
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        self.job_runner._create_dag_runs(dag_models=[dag_maker.dag_model], session=session)
        kwargs = mock_create.call_args.kwargs
        actual = DagRunInfo(
            run_after=kwargs["run_after"],
            data_interval=kwargs["data_interval"],
            partition_key=kwargs["partition_key"],
            partition_date=None,
        )
        assert actual == expected

    @pytest.mark.parametrize("timed_out", [False, True], ids=["finished", "timed_out"])
    @pytest.mark.parametrize(
        ("run_type", "expected"),
        [
            (DagRunType.MANUAL, True),
            (DagRunType.SCHEDULED, True),
            (DagRunType.BACKFILL_JOB, False),
            (DagRunType.ASSET_TRIGGERED, True),
            (DagRunType.OPERATOR_TRIGGERED, True),
            (DagRunType.ASSET_MATERIALIZATION, True),
        ],
        ids=[
            DagRunType.MANUAL.name,
            DagRunType.SCHEDULED.name,
            DagRunType.BACKFILL_JOB.name,
            DagRunType.ASSET_TRIGGERED.name,
            DagRunType.OPERATOR_TRIGGERED.name,
            DagRunType.ASSET_MATERIALIZATION.name,
        ],
    )
    @mock.patch.object(SchedulerJobRunner, "_set_exceeds_max_active_runs", autospec=True)
    def test_exceeds_max_active_runs_recomputed_for_finished_non_backfill_runs(
        self, mock_set_exceeds_max_active_runs, run_type, expected, timed_out, session, dag_maker
    ):
        """
        Test that the scheduler recomputes the exceeds_max_non_backfill flag when a run finishes
        or times out.

        Backfill runs are the exception because the flag does not count them.
        """
        with dag_maker(
            schedule="*/1 * * * *",
            max_active_runs=3,
            dagrun_timeout=datetime.timedelta(seconds=60),
        ):
            EmptyOperator(task_id="dummy")

        run = dag_maker.create_dagrun(
            run_id="run",
            run_type=run_type,
            logical_date=DEFAULT_DATE,
            start_date=timezone.utcnow() - datetime.timedelta(days=1) if timed_out else timezone.utcnow(),
            state=State.SUCCESS,
            session=session,
        )

        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        # ensure terminal state; otherwise the run type is moot
        run.state = DagRunState.FAILED
        for ti in run.get_task_instances(session=session):
            ti.state = "failed"
        session.flush()

        self.job_runner._schedule_dag_run(
            dag_run=run,
            session=session,
        )
        assert mock_set_exceeds_max_active_runs.call_count == expected

    def test_create_dag_runs(self, dag_maker):
        """
        Test various invariants of _create_dag_runs.

        - That the run created has the creating_job_id set
        - That the run created is on QUEUED State
        - That dag_model has next_dagrun
        """
        with dag_maker(dag_id="test_create_dag_runs") as dag:
            EmptyOperator(task_id="dummy")

        dag_model = dag_maker.dag_model

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        with create_session() as session:
            self.job_runner._create_dag_runs([dag_model], session)

        dr = session.scalars(select(DagRun).where(DagRun.dag_id == dag.dag_id)).one()
        assert dr.state == State.QUEUED
        assert dr.start_date is None
        assert dr.creating_job_id == scheduler_job.id

    def test_do_scheduling_creates_task_instances_for_scheduler_created_mapped_run(self, dag_maker, session):
        """A Dag run the scheduler creates itself (not via dag_maker.create_dagrun()) for a
        dynamically mapped task must get its mapped TaskInstances created.

        Only reproducible through the real CommitProhibitorGuard installed by _do_scheduling:
        other tests in this file exercise _create_dagruns_for_dags/_schedule_all_dag_runs
        directly with the plain session cast as the guard (`cast("CommitProhibitorGuard",
        session)`), which never installs the real before_commit listener.
        """
        with dag_maker(dag_id="test_scheduled_mapped_task", schedule="@once", session=session):
            BashOperator.partial(task_id="mapped", bash_command="true").expand(env=[{"n": "1"}, {"n": "2"}])

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._do_scheduling(session)

        dr = session.scalars(select(DagRun).where(DagRun.dag_id == "test_scheduled_mapped_task")).one()
        tis = dr.get_task_instances(session=session)
        assert sorted(ti.map_index for ti in tis) == [0, 1]

    def test_associate_asset_events_with_dag_run_keeps_relationship_coherent(self, session, dag_maker):
        with dag_maker(dag_id="asset-event-association"):
            pass
        dag_run = dag_maker.create_dagrun()
        asset = AssetModel(name="association-asset", uri="association-asset", group="asset")
        session.add(asset)
        session.flush()
        asset_events = [AssetEvent(asset_id=asset.id) for _ in range(2)]
        session.add_all(asset_events)
        session.flush()
        asset_event_ids = {event.id for event in asset_events}
        assert dag_run.consumed_asset_events == []

        with assert_queries_count(1, session=session):
            consumed = _associate_asset_events_with_dag_run(
                dag_run=dag_run,
                asset_event_ids_select=select(AssetEvent.id.label("event_id")).where(
                    AssetEvent.id.in_(asset_event_ids)
                ),
                session=session,
            )

        assert consumed == len(asset_events)
        assert {event.id for event in dag_run.consumed_asset_events} == asset_event_ids

    @pytest.mark.need_serialized_dag
    @pytest.mark.parametrize(
        ("second_event_id", "second_event_offset"),
        [
            pytest.param(2000, timedelta(minutes=1), id="later-id-later-timestamp"),
            pytest.param(2000, timedelta(minutes=-1), id="later-id-earlier-timestamp"),
            pytest.param(500, timedelta(minutes=1), id="earlier-id-later-timestamp"),
        ],
    )
    @mock.patch("airflow.jobs.scheduler_job_runner._associate_asset_events_with_dag_run", autospec=True)
    def test_asset_event_queued_during_association_waits_for_next_run(
        self, mock_associate_asset_events, second_event_id, second_event_offset, session, dag_maker
    ):
        asset = Asset(name="event-queued-during-association")
        with dag_maker(
            dag_id="event-queued-during-association-consumer",
            schedule=AssetTriggeredTimetable(assets=asset, batch_asset_events=True),
            catchup=True,
            session=session,
        ):
            pass
        dag_model = dag_maker.dag_model
        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
        first_timestamp = timezone.utcnow()
        first_event = AssetEvent(id=1000, asset_id=asset_id, timestamp=first_timestamp)
        session.add(first_event)
        session.flush()
        session.add(
            AssetDagRunQueue(
                target_dag_id=dag_model.dag_id,
                asset_id=asset_id,
                asset_event_id=first_event.id,
            )
        )
        session.flush()

        second_timestamp = first_timestamp + second_event_offset
        second_event_ids = []

        def queue_second_event_then_associate(*, dag_run, asset_event_ids_select, session):
            if not second_event_ids:
                second_event = AssetEvent(id=second_event_id, asset_id=asset_id, timestamp=second_timestamp)
                session.add(second_event)
                session.flush()
                second_event_ids.append(second_event.id)
                session.add(
                    AssetDagRunQueue(
                        target_dag_id=dag_model.dag_id,
                        asset_id=asset_id,
                        asset_event_id=second_event.id,
                    )
                )
                session.flush()
            return _associate_asset_events_with_dag_run(
                dag_run=dag_run,
                asset_event_ids_select=asset_event_ids_select,
                session=session,
            )

        mock_associate_asset_events.side_effect = queue_second_event_then_associate
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)

        first_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).one()
        assert [event.id for event in first_run.consumed_asset_events] == [first_event.id]
        assert first_run.run_after == first_timestamp
        assert (
            session.scalars(
                select(AssetDagRunQueue.asset_event_id).where(
                    AssetDagRunQueue.target_dag_id == dag_model.dag_id
                )
            ).all()
            == second_event_ids
        )

        self.job_runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)

        runs = session.scalars(
            select(DagRun).where(DagRun.dag_id == dag_model.dag_id).order_by(DagRun.id)
        ).all()
        assert len(runs) == 2
        assert [event.id for event in runs[1].consumed_asset_events] == second_event_ids
        assert runs[1].run_after == second_timestamp

    @pytest.mark.need_serialized_dag
    @conf_vars({("scheduler", "batch_asset_events"): "True"})
    def test_create_dag_runs_assets(self, session, dag_maker):
        """
        Test various invariants of _create_dag_runs.

        - That the run created has the creating_job_id set
        - That the run created is on QUEUED State
        - That dag_model has next_dagrun
        """
        asset1 = Asset(uri="test://asset1", name="test_asset", group="test_group")
        asset2 = Asset(uri="test://asset2", name="test_asset_2", group="test_group")

        with dag_maker(dag_id="assets-1", start_date=timezone.utcnow(), session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=[asset1])
        dr1 = dag_maker.create_dagrun(
            run_id="run1",
            logical_date=(DEFAULT_DATE + timedelta(days=100)),
            data_interval=(DEFAULT_DATE + timedelta(days=10), DEFAULT_DATE + timedelta(days=11)),
        )
        dr2 = dag_maker.create_dagrun(
            run_id="run2",
            logical_date=(DEFAULT_DATE + timedelta(days=101)),
            data_interval=(DEFAULT_DATE + timedelta(days=5), DEFAULT_DATE + timedelta(days=6)),
        )

        asset1_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset1.uri))

        # Consumer Dags are created before the events, so the events fall within their window.
        with dag_maker(dag_id="assets-consumer-multiple", schedule=[asset1, asset2]):
            pass
        dag2 = dag_maker.dag
        with dag_maker(dag_id="assets-consumer-single", schedule=[asset1]):
            pass
        dag3 = dag_maker.dag

        base = session.scalar(
            select(DagScheduleAssetReference.created_at).where(
                DagScheduleAssetReference.dag_id == dag3.dag_id
            )
        )
        event1 = AssetEvent(
            asset_id=asset1_id,
            source_task_id="task",
            source_dag_id=dr1.dag_id,
            source_run_id=dr1.run_id,
            source_map_index=-1,
            timestamp=base + timedelta(seconds=1),
        )
        event2 = AssetEvent(
            asset_id=asset1_id,
            source_task_id="task",
            source_dag_id=dr2.dag_id,
            source_run_id=dr2.run_id,
            source_map_index=-1,
            timestamp=base + timedelta(seconds=2),
        )
        session.add_all([event1, event2])
        session.flush()  # assign event ids so the ADRQ rows can reference them

        session = dag_maker.session
        session.add_all(
            [
                AssetDagRunQueue(asset_id=asset1_id, target_dag_id=dag2.dag_id, asset_event_id=event1.id),
                AssetDagRunQueue(asset_id=asset1_id, target_dag_id=dag3.dag_id, asset_event_id=event1.id),
                AssetDagRunQueue(asset_id=asset1_id, target_dag_id=dag3.dag_id, asset_event_id=event2.id),
            ]
        )
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        with create_session() as session:
            with assert_no_asset_event_materialization(session):
                self.job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)

        def dict_from_obj(obj):
            """Get dict of column attrs from SqlAlchemy object."""
            return {k.key: obj.__dict__.get(k) for k in obj.__mapper__.column_attrs}

        # dag3 should be triggered since it only depends on asset1, and it's been queued
        created_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag3.dag_id)).one()
        assert created_run.state == State.QUEUED
        assert created_run.start_date is None

        # we don't have __eq__ defined on AssetEvent because... given the fact that in the future
        # we may register events from other systems, asset_id + timestamp might not be enough PK
        assert list(map(dict_from_obj, created_run.consumed_asset_events)) == list(
            map(dict_from_obj, [event1, event2])
        )
        assert created_run.data_interval_start is None
        assert created_run.data_interval_end is None
        # dag2 ADRQ record should still be there since the dag run was *not* triggered
        assert (
            session.scalars(
                select(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == dag2.dag_id)
            ).one()
            is not None
        )
        # dag2 should not be triggered since it depends on both asset 1  and 2
        assert session.scalars(select(DagRun).where(DagRun.dag_id == dag2.dag_id)).one_or_none() is None
        # dag3 ADRQ record should be deleted since the dag run was triggered
        assert (
            session.scalars(
                select(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == dag3.dag_id)
            ).one_or_none()
            is None
        )

        assert created_run.creating_job_id == scheduler_job.id

    @mock.patch.object(SchedulerJobRunner, "_get_current_dag", autospec=True)
    def test_create_dag_runs_asset_triggered_uses_behavior_flag(self, mock_get_current_dag):
        dag_model = SimpleNamespace(dag_id="custom-asset-triggered")
        dag = SimpleNamespace(
            dag_id=dag_model.dag_id,
            timetable=SimpleNamespace(asset_triggered=True),
        )
        mock_get_current_dag.return_value = dag
        session = MagicMock(spec=["get_bind", "scalars"])
        session.get_bind.return_value.dialect.name = "postgresql"
        session.scalars.return_value.all.return_value = []
        runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])

        runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)

        session.scalars.assert_called_once()

    @pytest.mark.need_serialized_dag
    @pytest.mark.parametrize(
        ("catchup", "expects_old_event"),
        [
            pytest.param(False, False, id="catchup-off-ignores-backlog"),
            pytest.param(True, True, id="catchup-on-consumes-backlog"),
        ],
    )
    @conf_vars({("scheduler", "batch_asset_events"): "True"})
    def test_new_asset_triggered_dag_backlog_gated_by_catchup(
        self, catchup, expects_old_event, session, dag_maker
    ):
        """catchup gates whether a newly-subscribed asset-triggered Dag consumes its backlog.

        With catchup off (the default) the Dag consumes only events with a queue row (i.e. those
        emitted after it began scheduling on the asset). With catchup on, the first triggered run
        also consumes the pre-subscription backlog -- every not-yet-consumed event for the Dag's
        assets -- selected directly by the scheduler (no queue row required, no time window).
        """
        asset = Asset(uri="test://asset-historical", name="hist_asset", group="test_group")

        # Producer + a historical event that exists BEFORE any consumer subscribes.
        with dag_maker(dag_id="historical-producer", start_date=timezone.utcnow(), session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=[asset])
        producer_run = dag_maker.create_dagrun(run_id="producer-run")
        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))

        def _make_event(timestamp):
            return AssetEvent(
                asset_id=asset_id,
                source_task_id="task",
                source_dag_id=producer_run.dag_id,
                source_run_id=producer_run.run_id,
                source_map_index=-1,
                timestamp=timestamp,
            )

        old_event = _make_event(timezone.utcnow() - timedelta(days=1))
        session.add(old_event)
        session.commit()

        # Consumer subscribes now: catchup=True backfills a queue row for old_event (the
        # pre-subscription backlog); catchup=False backfills nothing.
        with dag_maker(dag_id="historical-consumer", schedule=[asset], catchup=catchup, session=session):
            pass
        consumer_dag = dag_maker.dag

        # A post-subscription event always gets its own queue row.
        new_event = _make_event(timezone.utcnow())
        session.add(new_event)
        session.flush()
        session.add(
            AssetDagRunQueue(
                asset_id=asset_id,
                target_dag_id=consumer_dag.dag_id,
                asset_event_id=new_event.id,
            )
        )
        session.commit()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        with create_session() as session:
            self.job_runner._create_dagruns_for_dags(session, session)

        created_run = session.scalars(select(DagRun).where(DagRun.dag_id == consumer_dag.dag_id)).one()
        assert created_run.state == State.QUEUED
        expected = {new_event.id} | ({old_event.id} if expects_old_event else set())
        assert {e.id for e in created_run.consumed_asset_events} == expected

    @pytest.mark.need_serialized_dag
    @conf_vars({("scheduler", "batch_asset_events"): "True"})
    def test_asset_events_out_of_order_are_both_consumed(self, session, dag_maker):
        """Regression test for GH-54659.

        Two events for the same asset can become visible out of timestamp order (for example a
        long-running producer commits an "older" event after a "newer" one). Under the old
        created_at/timestamp watermark the older event could be stranded below the watermark and
        never consumed. With consume-by-reference every event referenced by an ADRQ row is
        consumed, regardless of the order in which the timestamps became visible.
        """
        asset = Asset(uri="test://asset-ooo", name="ooo_asset", group="test_group")

        with dag_maker(dag_id="ooo-producer", start_date=timezone.utcnow(), session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=[asset])
        producer_run = dag_maker.create_dagrun(run_id="producer-run")

        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))

        with dag_maker(dag_id="ooo-consumer", schedule=[asset]):
            pass
        consumer_dag = dag_maker.dag

        base = timezone.utcnow()

        def _make_event(timestamp):
            return AssetEvent(
                asset_id=asset_id,
                source_task_id="task",
                source_dag_id=producer_run.dag_id,
                source_run_id=producer_run.run_id,
                source_map_index=-1,
                timestamp=timestamp,
            )

        # The "newer" event is registered (and gets its lower id) BEFORE the "older" one, so
        # insertion order and timestamp order disagree.
        newer_event = _make_event(base + timedelta(seconds=10))
        session.add(newer_event)
        session.flush()
        older_event = _make_event(base + timedelta(seconds=1))
        session.add(older_event)
        session.flush()

        session.add_all(
            [
                AssetDagRunQueue(
                    asset_id=asset_id, target_dag_id=consumer_dag.dag_id, asset_event_id=newer_event.id
                ),
                AssetDagRunQueue(
                    asset_id=asset_id, target_dag_id=consumer_dag.dag_id, asset_event_id=older_event.id
                ),
            ]
        )
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        with create_session() as session:
            self.job_runner._create_dagruns_for_dags(session, session)

        created_run = session.scalars(select(DagRun).where(DagRun.dag_id == consumer_dag.dag_id)).one()
        assert created_run.state == State.QUEUED
        # Neither event is stranded: both are consumed by the single run.
        assert {e.id for e in created_run.consumed_asset_events} == {newer_event.id, older_event.id}
        # All ADRQ rows for the dag are cleared once consumed.
        assert (
            session.scalars(
                select(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == consumer_dag.dag_id)
            ).all()
            == []
        )

    @pytest.mark.need_serialized_dag
    def test_create_dag_runs_asset_triggered_skips_stale_triggered_date(self, session, dag_maker):
        asset = Asset(uri="test://asset-for-stale-trigger-date", name="asset-for-stale-trigger-date")
        with dag_maker(dag_id="asset-consumer-stale-trigger-date", schedule=[asset], session=session):
            pass
        dag_model = dag_maker.dag_model
        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))

        event = AssetEvent(asset_id=asset_id, timestamp=timezone.utcnow())
        session.add(event)
        session.flush()
        session.add(
            AssetDagRunQueue(target_dag_id=dag_model.dag_id, asset_id=asset_id, asset_event_id=event.id)
        )
        session.flush()

        # Simulate another scheduler consuming ADRQ rows after we computed triggered_date_by_dag.
        session.execute(delete(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id))
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        self.job_runner._create_dag_runs_asset_triggered(
            dag_models=[dag_model],
            session=session,
        )

        # We do not create a new DagRun since the ADRQ has already been consumed
        assert session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).one_or_none() is None

    @pytest.mark.need_serialized_dag
    @pytest.mark.parametrize(
        ("locked_index", "expected_consumed_indexes", "expected_queued_indexes"),
        [
            # The skipped row has a higher event ID than any locked row, so it is
            # outside the bound and left queued for the next scheduling loop.
            pytest.param(0, {0}, {1}, id="skipped-row-newer"),
            # The skipped row has a lower event ID than the locked row, so it is
            # within the bound and its event is consumed, but the row is left for
            # whoever holds it, since the cleanup only deletes rows it can lock.
            pytest.param(1, {0, 1}, {0}, id="skipped-row-older"),
        ],
    )
    def test_create_dag_runs_asset_triggered_deletes_only_locked_adrq_rows(
        self,
        session: Session,
        dag_maker,
        locked_index: int,
        expected_consumed_indexes: set[int],
        expected_queued_indexes: set[int],
    ):
        assets = [Asset("asset-delete-selected-1"), Asset("asset-delete-selected-2")]
        with dag_maker(
            dag_id="asset-consumer-delete-selected", schedule=assets[0] | assets[1], session=session
        ):
            pass
        dag_model = dag_maker.dag_model
        asset_ids = [
            session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.name)) for asset in assets
        ]
        now = timezone.utcnow()
        events = []
        for i, asset_id in enumerate(asset_ids):
            # Flush one by one so event IDs follow list order.
            event = AssetEvent(asset_id=asset_id, timestamp=now + timedelta(seconds=i))
            session.add(event)
            session.flush()
            events.append(event)
        session.add_all(
            AssetDagRunQueue(asset_id=e.asset_id, target_dag_id=dag_model.dag_id, asset_event_id=e.id)
            for e in events
        )
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        def _lock_only_selected_asset(query, **_):
            # Simulate SKIP LOCKED skipping the other row, e.g. held by another transaction.
            return query.where(AssetDagRunQueue.asset_id == asset_ids[locked_index])

        with patch("airflow.jobs.scheduler_job_runner.with_row_locks", side_effect=_lock_only_selected_asset):
            self.job_runner._create_dag_runs_asset_triggered(
                dag_models=[dag_model],
                session=session,
            )

        runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
        assert {e.id for run in runs for e in run.consumed_asset_events} == {
            events[i].id for i in expected_consumed_indexes
        }
        queued_asset_ids = session.scalars(
            select(AssetDagRunQueue.asset_id).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id)
        ).all()
        assert set(queued_asset_ids) == {asset_ids[i] for i in expected_queued_indexes}

    @pytest.mark.need_serialized_dag
    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.usefixtures("disable_load_example")
    @pytest.mark.parametrize("gated", [False, True], ids=["triggered", "gated"])
    def test_create_dag_runs_asset_does_not_wait_on_rows_locked_elsewhere(
        self, session: Session, dag_maker, gated
    ):
        assets = [Asset("asset-locked-elsewhere-1"), Asset("asset-locked-elsewhere-2")]
        logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
        condition = assets[0] | assets[1]
        schedule = (
            AssetAndTimeSchedule(
                timetable=CronTriggerTimetable("* * * * *", timezone="UTC"), assets=condition
            )
            if gated
            else condition
        )
        with dag_maker(dag_id="asset-consumer-locked-elsewhere", schedule=schedule, session=session):
            EmptyOperator(task_id="dummy_task")
        dag_model = dag_maker.dag_model
        dag_id = dag_model.dag_id
        events = []
        for asset in assets:
            asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.name))
            event = AssetEvent(asset_id=asset_id, timestamp=logical_date)
            session.add(event)
            session.flush()
            session.add(AssetDagRunQueue(asset_id=asset_id, target_dag_id=dag_id, asset_event_id=event.id))
            events.append(event)
        if gated:
            dag_model.next_dagrun = logical_date
            dag_model.next_dagrun_data_interval = (logical_date, logical_date)
            dag_model.next_dagrun_create_after = logical_date
        session.commit()
        runner = SchedulerJobRunner(Job(), executors=[MockExecutor(do_update=False)])

        def create_dag_runs():
            with create_session(scoped=False) as other:
                runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", other), other)

        with ThreadPoolExecutor(max_workers=1) as pool, create_session(scoped=False) as locker:
            # Hold the older row, as a queued event DELETE endpoint would.
            locker.execute(
                delete(AssetDagRunQueue).where(
                    AssetDagRunQueue.target_dag_id == dag_id,
                    AssetDagRunQueue.asset_event_id == events[0].id,
                )
            )
            future = pool.submit(create_dag_runs)
            try:
                future.result(timeout=10)
            finally:
                locker.rollback()

        assert session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_id))
        # The cleanup removed only the row it could lock.
        queued_event_ids = session.scalars(
            select(AssetDagRunQueue.asset_event_id).where(AssetDagRunQueue.target_dag_id == dag_id)
        ).all()
        assert queued_event_ids == [events[0].id]

    @pytest.mark.need_serialized_dag
    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.parametrize("batch_asset_events", [True, False])
    def test_create_dag_runs_when_concurrent_asset_events_created(
        self, session: Session, dag_maker, caplog, batch_asset_events
    ):

        ASSET_EVENT_COUNT = 30
        asset = Asset(name="test_asset")
        with dag_maker(
            dag_id="consumer",
            schedule=AssetTriggeredTimetable(assets=asset, batch_asset_events=batch_asset_events),
            max_active_runs=ASSET_EVENT_COUNT,
            session=session,
        ):
            pass
        dag_model = dag_maker.dag_model
        # Capture the dag_id as a plain string in the main thread. The worker threads must not
        # touch this ORM object: it is bound to the main thread's session, which the loop below
        # commits (and thus expires) concurrently, so any attribute access from a worker would
        # load against another thread's session.
        consumer_dag_id = dag_model.dag_id
        with dag_maker(dag_id="asset-producer", start_date=timezone.utcnow(), session=session):
            BashOperator(task_id="simulate-asset-outlet", bash_command="echo 1")
        dag_maker.create_dagrun(run_id="asset-producer-run")
        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
        futures = []
        consumed_asset_events = []
        asset_event_metadata: list[tuple[int, datetime.datetime]] = []

        def create_asset_events(sleep):

            with create_session() as session:
                # Re-fetch the DagModel in this thread's own session so all ORM access stays
                # thread-local.
                dag = session.get(DagModel, consumer_dag_id)
                now = timezone.utcnow()
                asset_manager = AssetManager()
                # The event is now created inline on the caller's session (atomic), rather than in
                # a side session, so build it directly here.
                asset_event = AssetEvent(asset_id=asset_id, timestamp=now)
                session.add(asset_event)
                session.flush()
                event_id = asset_event.id
                time.sleep(sleep)  # widen the race window between event creation and queueing
                # A single dialect-agnostic helper now performs insert-or-ignore keyed on
                # (target_dag_id, asset_event_id).
                asset_manager._queue_dagruns_nonpartitioned(
                    asset_id=asset_id,
                    dags_to_queue={dag},
                    event=asset_event,
                    session=session,
                )

            return event_id, now.isoformat()

        with (
            ThreadPoolExecutor(max_workers=3) as executor,
            caplog.at_level(
                "WARNING",
                logger="airflow.jobs.scheduler_job_runner",
            ),
        ):
            for i in range(ASSET_EVENT_COUNT):
                # Deterministically alternate between fast (0s) and slow (2s) workers so the
                # test reliably exercises both code paths without relying on RNG.
                future = executor.submit(create_asset_events, i % 3)
                futures.append(future)
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])
            seen_dr_ids: set[int] = set()
            for future in as_completed(futures, timeout=120):
                asset_event_metadata.append(future.result())
                self.job_runner._create_dag_runs_asset_triggered(
                    dag_models=[dag_model],
                    session=session,
                )
                session.commit()
                all_drs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
                for dr in all_drs:
                    if dr.id not in seen_dr_ids:
                        seen_dr_ids.add(dr.id)
                        consumed_asset_events += dr.consumed_asset_events
        total_consumed_asset_events = len(consumed_asset_events)
        assert total_consumed_asset_events == ASSET_EVENT_COUNT
        assert len({event.id for event in consumed_asset_events}) == total_consumed_asset_events, (
            "Expected no duplicated Asset event consumed"
        )

    @pytest.mark.need_serialized_dag
    def test_create_dag_runs_asset_alias_with_asset_event_attached(self, session, dag_maker):
        """
        Test Dag Run trigger on AssetAlias includes the corresponding AssetEvent in `consumed_asset_events`.
        """

        # Simulate an Asset created at runtime, and it is not an active asset
        asset1 = Asset(uri="test://asset1", name="test_asset", group="test_group")
        # Create an AssetAlias, and the Asset will be attached to this AssetAlias
        asset_alias = AssetAlias(name="test_asset_alias_with_asset_event", group="test_group")

        # Add it to the DB so the event can be created from this Asset
        asm = AssetModel(name=asset1.name, uri=asset1.uri, group=asset1.group)
        session.add(asm)

        asam = AssetAliasModel(name=asset_alias.name, group=asset_alias.group)

        # Simulate a Producer dag attach an asset event at runtime to an AssetAlias
        # Don't use outlets here because the needs to associate an asset alias with an asset event in the association table
        with dag_maker(dag_id="asset-alias-producer", start_date=timezone.utcnow(), session=session):
            BashOperator(task_id="simulate-asset-alias-outlet", bash_command="echo 1")
        dr = dag_maker.create_dagrun(run_id="asset-alias-producer-run")

        asset1_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset1.uri))

        # Create an AssetEvent, which is associated with the Asset, and it is attached to the AssetAlias
        event = AssetEvent(
            asset_id=asset1_id,
            source_task_id="simulate-asset-alias-outlet",
            source_dag_id=dr.dag_id,
            source_run_id=dr.run_id,
            source_map_index=-1,
        )
        # Attach the Asset and the AssetEvent to the Asset Alias
        asam.assets.append(asm)
        asam.asset_events.append(event)

        session.add_all([asam, event])
        session.flush()

        # Create the Consumer DAG and Trigger it with scheduler
        with dag_maker(dag_id="asset-alias-consumer", schedule=[asset_alias]):
            pass
        consumer_dag = dag_maker.dag

        session = dag_maker.session
        session.add_all(
            [
                AssetDagRunQueue(
                    asset_id=asset1_id, target_dag_id=consumer_dag.dag_id, asset_event_id=event.id
                ),
            ]
        )
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        with create_session() as session:
            self.job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)

        def dict_from_obj(obj):
            """Get dict of column attrs from SqlAlchemy object."""
            return {k.key: obj.__dict__.get(k) for k in obj.__mapper__.column_attrs}

        created_run = session.scalars(select(DagRun).where(DagRun.dag_id == consumer_dag.dag_id)).one()
        assert created_run.state == State.QUEUED
        assert created_run.start_date is None

        # The AssetEvent should be included in the consumed_asset_events when the consumer DAG is
        # triggered on AssetAlias
        assert list(map(dict_from_obj, created_run.consumed_asset_events)) == list(
            map(dict_from_obj, [event])
        )
        assert created_run.data_interval_start is None
        assert created_run.data_interval_end is None
        assert created_run.creating_job_id == scheduler_job.id

    @pytest.mark.parametrize(
        ("multi_team", "expect_team_tag"),
        [
            pytest.param("true", True, id="with_team"),
            pytest.param("false", False, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_asset_triggered_dagruns_respects_team_name(
        self, mock_get_backend, multi_team, expect_team_tag, session, dag_maker
    ):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        suffix = "with_team" if expect_team_tag else "without_team"

        team_name = f"team_asset_trig_{suffix}"
        team = Team(name=team_name)
        session.add(team)
        session.flush()

        bundle_name = f"bundle_asset_trig_{suffix}"
        bundle = DagBundleModel(name=bundle_name)
        bundle.teams.append(team)
        session.add(bundle)
        session.commit()

        asset_name = f"test_team_asset_{suffix}"
        asset = Asset(uri=f"test://{asset_name}", name=asset_name, group="test_group")
        with dag_maker(dag_id=f"producer_{suffix}", bundle_name=bundle_name, session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=[asset])
        dr = dag_maker.create_dagrun()

        with dag_maker(
            dag_id=f"consumer_{suffix}", schedule=[asset], bundle_name=bundle_name, session=session
        ):
            pass
        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
        event = AssetEvent(
            asset_id=asset_id,
            source_task_id="task",
            source_dag_id=dr.dag_id,
            source_run_id=dr.run_id,
            source_map_index=-1,
        )
        session.add(event)
        # flush here to assign the event id referenced by the ADRQ row
        session.flush()
        session.add(
            AssetDagRunQueue(asset_id=asset_id, target_dag_id=f"consumer_{suffix}", asset_event_id=event.id)
        )
        session.flush()

        with conf_vars({("core", "multi_team"): multi_team}):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
            self.job_runner._create_dagruns_for_dags(session, session)

        if expect_team_tag:
            mock_stats.incr.assert_any_call("asset.triggered_dagruns", tags={"team_name": team_name})
        else:
            mock_stats.incr.assert_any_call("asset.triggered_dagruns")

    @pytest.mark.need_serialized_dag
    @pytest.mark.parametrize(
        ("disable", "enable"),
        [
            pytest.param({"is_stale": True}, {"is_stale": False}, id="active"),
            pytest.param({"is_paused": True}, {"is_paused": False}, id="paused"),
        ],
    )
    def test_no_create_dag_runs_when_dag_disabled(self, session, dag_maker, disable, enable):
        asset = Asset(uri="test://asset_1", name="test_asset_1", group="test_group")
        with dag_maker(dag_id="consumer", schedule=[asset], session=session):
            pass
        with dag_maker(dag_id="producer", schedule="@daily", session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=asset)
        asset_manger = AssetManager()

        asset_id = session.scalars(
            select(AssetModel.id).where(AssetModel.uri == asset.uri, AssetModel.name == asset.name)
        ).one()
        ase_q = select(AssetEvent).where(AssetEvent.asset_id == asset_id).order_by(AssetEvent.timestamp)
        adrq_q = select(AssetDagRunQueue).where(
            AssetDagRunQueue.asset_id == asset_id, AssetDagRunQueue.target_dag_id == "consumer"
        )

        # Simulate the consumer DAG being disabled.
        session.execute(update(DagModel).where(DagModel.dag_id == "consumer").values(**disable))

        # An ADRQ is not scheduled although an event is emitted.
        dr1: DagRun = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        asset_manger.register_asset_change(
            task_instance=dr1.get_task_instance("task", session=session),
            asset=asset,
            session=session,
        )
        session.flush()
        assert session.scalars(ase_q).one().source_run_id == dr1.run_id
        if "is_stale" in disable:
            assert session.scalars(adrq_q).one_or_none() is not None
        else:
            assert session.scalars(adrq_q).one_or_none() is None

        # Simulate the consumer DAG being enabled.
        session.execute(update(DagModel).where(DagModel.dag_id == "consumer").values(**enable))

        # An ADRQ should be scheduled for the new event, but not the previous one.
        dr2: DagRun = dag_maker.create_dagrun_after(dr1, run_type=DagRunType.SCHEDULED)
        asset_manger.register_asset_change(
            task_instance=dr2.get_task_instance("task", session=session),
            asset=asset,
            session=session,
        )
        session.flush()
        assert [e.source_run_id for e in session.scalars(ase_q)] == [dr1.run_id, dr2.run_id]
        # ADRQ rows are per asset event now. A stale dag still enqueues while disabled (asserted
        # above), so both events stay queued; a paused dag never enqueued the first event, so only
        # the second remains.
        expected_adrqs = 2 if "is_stale" in disable else 1
        adrqs = session.scalars(adrq_q).all()
        assert len(adrqs) == expected_adrqs
        assert all(adrq.target_dag_id == "consumer" for adrq in adrqs)

    @pytest.mark.need_serialized_dag
    @pytest.mark.parametrize("and_condition", [False, True], ids=["single-asset", "and-condition"])
    def test_no_create_dag_runs_when_asset_event_already_consumed(
        self, session: Session, dag_maker, and_condition
    ):
        assets = [Asset(name="asset_a"), Asset(name="asset_b")] if and_condition else [Asset(name="asset_a")]
        with dag_maker(dag_id="consumer", schedule=assets, session=session):
            pass
        dag_model = dag_maker.dag_model
        events = [
            AssetEvent(
                asset_id=session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri)),
                timestamp=timezone.utcnow(),
            )
            for asset in assets
        ]
        session.add_all(events)
        session.flush()
        prior_run = dag_maker.create_dagrun(
            run_id="prior-consuming-run",
            logical_date=DEFAULT_DATE,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
        )
        # The first event was already consumed by an earlier run, but is still queued.
        prior_run.consumed_asset_events.append(events[0])
        session.add_all(
            AssetDagRunQueue(asset_id=event.asset_id, target_dag_id=dag_model.dag_id, asset_event_id=event.id)
            for event in events
        )
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor(do_update=False)])
        self.job_runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)

        runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
        assert [r.run_id for r in runs] == ["prior-consuming-run"]
        # The stale row is dequeued even though no run is created; a fresh one stays.
        queued = session.scalars(
            select(AssetDagRunQueue.asset_event_id).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id)
        ).all()
        assert queued == [event.id for event in events[1:]]

    @time_machine.travel(DEFAULT_DATE + datetime.timedelta(days=1, seconds=9), tick=False)
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_start_dagruns(self, mock_get_backend, dag_maker, session):
        """
        Test that _start_dagrun:

        - moves runs to RUNNING State
        - emit the right DagRun metrics
        """
        from airflow.models.dag import get_last_dagrun

        with dag_maker(dag_id="test_start_dag_runs") as dag:
            EmptyOperator(task_id="dummy")

        dag_model = dag_maker.dag_model

        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._create_dag_runs([dag_model], session)
        self.job_runner._start_queued_dagruns(session)

        dr = session.scalars(select(DagRun).where(DagRun.dag_id == dag.dag_id)).first()
        # Assert dr state is running
        assert dr.state == State.RUNNING

        mock_stats.timing.assert_has_calls(
            [
                mock.call(
                    "dagrun.schedule_delay.test_start_dag_runs",
                    datetime.timedelta(seconds=9),
                ),
                mock.call(
                    "dagrun.schedule_delay",
                    datetime.timedelta(seconds=9),
                    tags={"dag_id": "test_start_dag_runs"},
                ),
            ]
        )

        assert get_last_dagrun(dag.dag_id, session).creating_job_id == scheduler_job.id

    def test_extra_operator_links_not_loaded_in_scheduler_loop(self, dag_maker):
        """
        Test that Operator links are not loaded inside the Scheduling Loop (that does not include
        DagFileProcessorProcess) especially the critical loop of the Scheduler.

        This is to avoid running User code in the Scheduler and prevent any deadlocks
        """
        with dag_maker(dag_id="test_extra_operator_links_not_loaded_in_scheduler") as dag:
            # This CustomOperator has Extra Operator Links registered via plugins
            _ = CustomOperator(task_id="custom_task")

        custom_task = dag.task_dict["custom_task"]
        # Test that custom_task has >= 1 Operator Links (after de-serialization)
        assert custom_task.operator_extra_links

        session = settings.Session()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        self.job_runner._do_scheduling(session=session)
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        # assert len(self.job_runner.scheduler_dag_bag._dags) == 1  # sanity check
        # Get serialized dag
        dr = DagRun.find(dag_id=dag.dag_id)[0]
        s_dag_2 = self.job_runner.scheduler_dag_bag.get_dag_for_run(dr, session=session)
        custom_task = s_dag_2.task_dict["custom_task"]
        # Test that custom_task has no Operator Links (after de-serialization) in the Scheduling Loop
        assert not custom_task.operator_extra_links

    def test_scheduler_create_dag_runs_does_not_raise_error_when_no_serdag(self, caplog, dag_maker):
        """
        Test that scheduler._create_dag_runs does not raise an error when the DAG does not exist
        in serialized_dag table
        """
        with dag_maker(dag_id="test_scheduler_create_dag_runs_does_not_raise_error", serialized=False):
            EmptyOperator(
                task_id="dummy",
            )

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        caplog.set_level("FATAL")
        caplog.clear()
        with (
            create_session() as session,
            caplog.at_level(
                "ERROR",
                logger="airflow.jobs.scheduler_job_runner",
            ),
        ):
            self._clear_serdags(dag_id=dag_maker.dag.dag_id, session=session)
            self.job_runner._create_dag_runs([dag_maker.dag_model], session)
            scheduler_messages = [
                record.message for record in caplog.records if record.levelno >= logging.ERROR
            ]
            assert scheduler_messages == ["Dag not found in serialized_dag table"]

    def _clear_serdags(self, dag_id, session):
        SDM = SerializedDagModel
        sdms = session.scalars(select(SDM).where(SDM.dag_id == dag_id))
        for sdm in sdms:
            session.delete(sdm)
        session.commit()

    def test_scheduler_create_dag_runs_does_not_crash_on_deserialization_error(self, caplog, dag_maker):
        """
        Test that scheduler._create_dag_runs does not crash when DAG deserialization fails.
        This is a guardrail to ensure the scheduler continues processing other DAGs even if
        one DAG has a deserialization error.
        """
        with dag_maker(dag_id="test_scheduler_create_dag_runs_deserialization_error"):
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        caplog.set_level("FATAL")
        caplog.clear()
        with (
            create_session() as session,
            caplog.at_level(
                "ERROR",
                logger="airflow.jobs.scheduler_job_runner",
            ),
            patch(
                "airflow.models.serialized_dag.SerializedDagModel.get",
                side_effect=Exception("Simulated deserialization error"),
            ),
        ):
            self.job_runner._create_dag_runs([dag_maker.dag_model], session)
            scheduler_messages = [
                record.message for record in caplog.records if record.levelno >= logging.ERROR
            ]
            assert any("Failed to deserialize DAG" in msg for msg in scheduler_messages), (
                f"Expected deserialization error log, got: {scheduler_messages}"
            )

    def test_schedule_all_dag_runs_does_not_crash_on_single_dag_run_error(self, dag_maker, caplog, session):
        """Test that _schedule_all_dag_runs continues processing other DAG runs
        when one DAG run raises an exception during scheduling.

        Previously, _schedule_all_dag_runs used a list comprehension that would
        abort entirely if any single _schedule_dag_run call raised, crashing
        the entire scheduler and stopping scheduling for ALL DAGs.

        While the specific scenario used to reproduce this (a TaskInstance with
        state=UP_FOR_RETRY and end_date=NULL) is nearly impossible under normal
        operation, the lack of per-dag-run fault isolation means ANY unexpected
        exception from ANY dag run would have the same catastrophic effect.
        """
        # Create two DAGs with running DAG runs
        with dag_maker(dag_id="good_dag", schedule="@once"):
            EmptyOperator(task_id="good_task")
        good_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        with dag_maker(dag_id="bad_dag", schedule="@once"):
            EmptyOperator(task_id="bad_task")
        bad_run = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        good_callback = mock.create_autospec(DagCallbackRequest, instance=True)
        caplog.clear()
        with (
            caplog.at_level("ERROR", logger="airflow.jobs.scheduler_job_runner"),
            patch.object(
                self.job_runner,
                "_schedule_dag_run",
                autospec=True,
                side_effect=[
                    TypeError("simulated crash from corrupted task instance"),  # bad_run
                    good_callback,  # good_run
                ],
            ) as mock_schedule,
        ):
            from airflow.utils.sqlalchemy import prohibit_commit

            with prohibit_commit(session) as guard:
                result = self.job_runner._schedule_all_dag_runs(guard, [bad_run, good_run], session=session)

            # The good DAG run should have been processed despite the bad one failing
            assert result == [(good_run, good_callback)]

            # Both dag runs should have been attempted
            assert mock_schedule.call_count == 2

            # The error should have been logged
            error_messages = [r.message for r in caplog.records if r.levelno >= logging.ERROR]
            assert any(
                msg == f"Error scheduling DAG run {bad_run.run_id} of {bad_run.dag_id}"
                for msg in error_messages
            )

    @pytest.mark.need_serialized_dag
    def test_start_queued_dagruns_creates_execution_start_deadline(self, testing_dag_bundle, session, mocker):
        queued_at = DEFAULT_DATE
        started_at = queued_at + timedelta(minutes=10)
        interval = timedelta(minutes=30)
        decode_alert = mocker.spy(serialized_dag_definitions, "decode_deadline_alert")

        with time_machine.travel(queued_at, tick=False):
            with DAG(
                dag_id="test_scheduler_start_date_deadline",
                start_date=DEFAULT_DATE,
                schedule=None,
                deadline=[
                    SDKDeadlineAlert(
                        reference=reference,
                        interval=interval,
                        callback=AsyncCallback("classpath.notify"),
                    )
                    for reference in (
                        DeadlineReference.DAGRUN_QUEUED_AT,
                        DeadlineReference.DAGRUN_EXECUTION_STARTED,
                    )
                ],
            ) as dag:
                EmptyOperator(task_id="task")

            scheduler_dag = sync_dag_to_db(dag, session=session)

            dag_model = session.get(DagModel, dag.dag_id)
            dag_model.is_paused = False
            session.flush()

            dag_run = scheduler_dag.create_dagrun(
                run_id="manual__start_date_deadline",
                run_type=DagRunType.MANUAL,
                state=DagRunState.QUEUED,
                logical_date=queued_at,
                run_after=queued_at,
                triggered_by=DagRunTriggeredByType.TEST,
                session=session,
            )
            session.flush()

        deadline_query = select(Deadline).where(Deadline.dagrun_id == dag_run.id)
        queued_deadline = session.scalars(deadline_query).one()

        assert dag_run.state == DagRunState.QUEUED
        assert dag_run.start_date is None
        assert queued_deadline.deadline_time == queued_at + interval
        queued_deadline_id = queued_deadline.id

        decode_alert.assert_called_once()
        assert decode_alert.call_args.args[0]["reference"]["reference_type"] == "DagRunQueuedAtDeadline"
        decode_alert.reset_mock()

        self.job_runner = SchedulerJobRunner(
            job=Job(),
            executors=[self.null_exec],
        )

        with time_machine.travel(started_at, tick=False):
            self.job_runner._start_queued_dagruns(session)
            session.flush()

        session.refresh(dag_run)
        assert dag_run.state == DagRunState.RUNNING
        assert dag_run.start_date == started_at

        decode_alert.assert_called_once()
        assert (
            decode_alert.call_args.args[0]["reference"]["reference_type"] == "DagRunExecutionStartedDeadline"
        )
        decode_alert.reset_mock()

        deadlines = session.scalars(deadline_query).all()
        assert len(deadlines) == 2
        assert {deadline.deadline_time for deadline in deadlines} == {
            queued_at + interval,
            started_at + interval,
        }

        deadline_ids = {deadline.id for deadline in deadlines}
        assert queued_deadline_id in deadline_ids

        with time_machine.travel(started_at + timedelta(minutes=1), tick=False):
            self.job_runner._start_queued_dagruns(session)
            session.flush()

        assert {deadline.id for deadline in session.scalars(deadline_query)} == deadline_ids

        decode_alert.assert_not_called()

    def test_start_queued_dagruns_does_not_crash_on_dag_deserialization_error(
        self, dag_maker, caplog, session
    ):
        """A queued run whose Dag cannot be deserialized must not crash the scheduler.

        A custom timetable that raises in ``deserialize`` (for example ``Variable.get`` on a missing
        Variable) used to escape ``_start_queued_dagruns`` into the scheduler loop, so every restart hit
        the same queued run again and no Dag was scheduled at all.
        """
        with dag_maker(dag_id="bad_dag", schedule="@once"):
            EmptyOperator(task_id="bad_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)

        with dag_maker(dag_id="good_dag", schedule="@once"):
            EmptyOperator(task_id="good_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        get_dag_for_run = self.job_runner.scheduler_dag_bag.get_dag_for_run

        def fail_for_bad_dag(dag_run, session):
            if dag_run.dag_id == "bad_dag":
                raise DeserializationError("bad_dag") from RuntimeError("Variable not found")
            return get_dag_for_run(dag_run=dag_run, session=session)

        caplog.clear()
        with (
            caplog.at_level("ERROR", logger="airflow.jobs.scheduler_job_runner"),
            patch.object(self.job_runner.scheduler_dag_bag, "get_dag_for_run", side_effect=fail_for_bad_dag),
        ):
            self.job_runner._start_queued_dagruns(session)
        session.flush()

        states = dict(session.execute(select(DagRun.dag_id, DagRun.state)).all())
        assert states == {"good_dag": DagRunState.RUNNING, "bad_dag": DagRunState.QUEUED}
        assert any(r.levelno >= logging.ERROR and "bad_dag" in r.getMessage() for r in caplog.records)

    def _run_queued_dagruns_with_broken_dag(self, session, passes):
        """Run ``passes`` queued-run passes in which ``bad_dag`` cannot be deserialized."""
        get_dag_for_run = self.job_runner.scheduler_dag_bag.get_dag_for_run

        def fail_for_bad_dag(dag_run, session):
            if dag_run.dag_id == "bad_dag":
                raise DeserializationError("bad_dag") from RuntimeError("Variable not found")
            return get_dag_for_run(dag_run=dag_run, session=session)

        with patch.object(
            self.job_runner.scheduler_dag_bag,
            "get_dag_for_run",
            autospec=True,
            side_effect=fail_for_bad_dag,
        ):
            for _ in range(passes):
                self.job_runner._start_queued_dagruns(session)
                session.flush()

    def _bad_run_state(self, session):
        return session.scalar(select(DagRun.state).where(DagRun.dag_id == "bad_dag"))

    @conf_vars({("scheduler", "max_dag_load_failures_per_queued_run"): "3"})
    def test_queued_run_is_failed_after_max_dag_load_failures(self, dag_maker, session):
        with dag_maker(dag_id="bad_dag", schedule="@once"):
            EmptyOperator(task_id="bad_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])

        self._run_queued_dagruns_with_broken_dag(session, passes=2)
        assert self._bad_run_state(session) == DagRunState.QUEUED

        self._run_queued_dagruns_with_broken_dag(session, passes=1)
        assert self._bad_run_state(session) == DagRunState.FAILED
        assert not self.job_runner._queued_run_dag_load_failures

    def test_queued_run_is_never_failed_when_limit_is_disabled(self, dag_maker, session):
        with dag_maker(dag_id="bad_dag", schedule="@once"):
            EmptyOperator(task_id="bad_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])

        self._run_queued_dagruns_with_broken_dag(session, passes=10)
        assert self._bad_run_state(session) == DagRunState.QUEUED

    @conf_vars({("scheduler", "max_dag_load_failures_per_queued_run"): "3"})
    def test_load_failure_count_resets_when_dag_loads_again(self, dag_maker, session):
        with dag_maker(dag_id="bad_dag", schedule="@once"):
            EmptyOperator(task_id="bad_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])

        self._run_queued_dagruns_with_broken_dag(session, passes=2)
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        assert self._bad_run_state(session) == DagRunState.RUNNING
        assert not self.job_runner._queued_run_dag_load_failures

    @conf_vars({("scheduler", "max_dag_load_failures_per_queued_run"): "1"})
    def test_failing_queued_run_on_dag_load_errors_can_auto_pause_dag(self, dag_maker, session):
        """Failing the run lets the existing ``max_consecutive_failed_dag_runs`` auto-pause apply."""
        with dag_maker(dag_id="bad_dag", schedule="@once", max_consecutive_failed_dag_runs=1):
            EmptyOperator(task_id="bad_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)
        session.flush()
        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])

        self._run_queued_dagruns_with_broken_dag(session, passes=1)

        assert self._bad_run_state(session) == DagRunState.FAILED
        assert session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == "bad_dag")) is True

    def test_start_queued_dagruns_does_not_crash_on_lazy_timetable_error(self, dag_maker, caplog, session):
        """The timetable is decoded lazily, so a failing one must be caught when the Dag is loaded."""
        with dag_maker(dag_id="bad_dag", schedule="@once"):
            EmptyOperator(task_id="bad_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)

        with dag_maker(dag_id="good_dag", schedule="@once"):
            EmptyOperator(task_id="good_task")
        dag_maker.create_dagrun(state=DagRunState.QUEUED)
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        get_dag_for_run = self.job_runner.scheduler_dag_bag.get_dag_for_run
        broken_timetable = {"__type": "broken"}
        decode_timetable = serialized_dag_definitions.decode_timetable

        def break_bad_dag_timetable(dag_run, session):
            dag = get_dag_for_run(dag_run=dag_run, session=session)
            if dag_run.dag_id == "bad_dag":
                dag._encoded_timetable = broken_timetable
            return dag

        def fail_for_broken_timetable(encoded):
            if encoded is broken_timetable:
                raise RuntimeError("Variable not found")
            return decode_timetable(encoded)

        caplog.clear()
        with (
            caplog.at_level("ERROR", logger="airflow.jobs.scheduler_job_runner"),
            patch.object(
                self.job_runner.scheduler_dag_bag, "get_dag_for_run", side_effect=break_bad_dag_timetable
            ),
            patch.object(
                serialized_dag_definitions, "decode_timetable", side_effect=fail_for_broken_timetable
            ),
        ):
            self.job_runner._start_queued_dagruns(session)
        session.flush()

        states = dict(session.execute(select(DagRun.dag_id, DagRun.state)).all())
        assert states == {"good_dag": DagRunState.RUNNING, "bad_dag": DagRunState.QUEUED}
        assert any(r.levelno >= logging.ERROR and "bad_dag" in r.getMessage() for r in caplog.records)

    def test_schedule_all_dag_runs_reraises_db_errors(self, dag_maker, session):
        """Test that _schedule_all_dag_runs does not catch DBAPIError, allowing
        it to propagate to @retry_db_transaction for proper retry handling.
        """
        from sqlalchemy.exc import DBAPIError

        with dag_maker(dag_id="db_error_dag", schedule="@once"):
            EmptyOperator(task_id="task1")
        run = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        with patch.object(
            self.job_runner,
            "_schedule_dag_run",
            autospec=True,
            side_effect=DBAPIError("select 1", None, Exception("connection lost")),
        ) as mock_schedule:
            from airflow.utils.sqlalchemy import prohibit_commit

            with prohibit_commit(session) as guard:
                # Bypass @retry_db_transaction to verify the exception escapes
                # the inner function rather than being swallowed by except Exception.
                with pytest.raises(DBAPIError):
                    self.job_runner._schedule_all_dag_runs.__wrapped__(
                        self.job_runner, guard, [run], session=session
                    )

            assert mock_schedule.call_count == 1

    def test_bulk_write_to_db_external_trigger_dont_skip_scheduled_run(self, dag_maker, testing_dag_bundle):
        """
        Test that externally triggered Dag Runs should not affect (by skipping) next
        scheduled DAG runs
        """
        with dag_maker(
            dag_id="test_bulk_write_to_db_external_trigger_dont_skip_scheduled_run",
            schedule="*/1 * * * *",
            max_active_runs=5,
            catchup=True,
        ) as dag:
            EmptyOperator(task_id="dummy")

        session = settings.Session()

        # Verify that dag_model.next_dagrun is equal to next logical_date
        dag_model = dag_maker.dag_model
        assert dag_model.next_dagrun == DEFAULT_DATE
        assert dag_model.next_dagrun_data_interval_start == DEFAULT_DATE
        assert dag_model.next_dagrun_data_interval_end == DEFAULT_DATE + timedelta(minutes=1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        # Verify a DagRun is created with the correct dates
        # when Scheduler._do_scheduling is run in the Scheduler Loop
        self.job_runner._do_scheduling(session)
        dr1 = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag_model.dag_id).order_by(DagRun.id.asc()).limit(1)
        )
        assert dr1 is not None
        assert dr1.state == DagRunState.RUNNING
        assert dr1.logical_date == DEFAULT_DATE
        assert dr1.data_interval_start == DEFAULT_DATE
        assert dr1.data_interval_end == DEFAULT_DATE + timedelta(minutes=1)

        # Verify that dag_model.next_dagrun is set to next interval
        dag_model = session.get(DagModel, dag.dag_id)
        assert dag_model.next_dagrun == DEFAULT_DATE + timedelta(minutes=1)
        assert dag_model.next_dagrun_data_interval_start == DEFAULT_DATE + timedelta(minutes=1)
        assert dag_model.next_dagrun_data_interval_end == DEFAULT_DATE + timedelta(minutes=2)

        # Trigger the Dag externally
        data_interval = infer_automated_data_interval(dag.timetable, DEFAULT_LOGICAL_DATE)
        dr = dag.create_dagrun(
            run_id="test",
            state=DagRunState.RUNNING,
            logical_date=timezone.utcnow(),
            run_type=DagRunType.MANUAL,
            session=session,
            data_interval=data_interval,
            run_after=DEFAULT_LOGICAL_DATE,
            triggered_by=DagRunTriggeredByType.TEST,
        )
        assert dr is not None

        # Test that 'dag_model.next_dagrun' has not been changed because of newly created external
        # triggered DagRun.
        dag_model = session.get(DagModel, dag.dag_id)
        assert dag_model.next_dagrun == DEFAULT_DATE + timedelta(minutes=1)
        assert dag_model.next_dagrun_data_interval_start == DEFAULT_DATE + timedelta(minutes=1)
        assert dag_model.next_dagrun_data_interval_end == DEFAULT_DATE + timedelta(minutes=2)

    def test_scheduler_create_dag_runs_check_existing_run(self, dag_maker, session):
        """
        Test that if a dag run exists, scheduler._create_dag_runs does not raise an error.
        And if a Dag Run does not exist it creates next Dag Run. In both cases the Scheduler
        sets next logical date as DagModel.next_dagrun
        """
        # By setting catchup=True explicitly, we ensure the test behaves as originally intended
        # using the historical date as the next_dagrun date.
        with dag_maker(
            dag_id="test_scheduler_create_dag_runs_check_existing_run",
            schedule=timedelta(days=1),
            catchup=True,
        ) as dag:
            EmptyOperator(task_id="dummy")

        assert get_last_dagrun(dag.dag_id, session) is None

        dag_model = dag_maker.dag_model

        # Assert dag_model.next_dagrun is set correctly
        assert dag_model.next_dagrun == DEFAULT_DATE

        dagrun = dag_maker.create_dagrun(
            run_type=DagRunType.SCHEDULED,
            logical_date=dag_model.next_dagrun,
            start_date=timezone.utcnow(),
            state=State.RUNNING,
            session=session,
            creating_job_id=2,
        )
        session.flush()

        assert get_last_dagrun(dag.dag_id, session) == dagrun

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        # Test that this does not raise any error
        self.job_runner._create_dag_runs([dag_model], session)

        # Assert the next dagrun fields are set correctly to next logical date
        assert dag_model.next_dagrun_data_interval_start == DEFAULT_DATE + timedelta(days=1)
        assert dag_model.next_dagrun_data_interval_end == DEFAULT_DATE + timedelta(days=2)
        assert dag_model.next_dagrun == DEFAULT_DATE + timedelta(days=1)
        session.rollback()

    @conf_vars({("scheduler", "use_job_schedule"): "false"})
    def test_do_schedule_max_active_runs_dag_timed_out(self, dag_maker, session):
        """Test that tasks are set to a finished state when their DAG times out"""
        with dag_maker(
            dag_id="test_max_active_run_with_dag_timed_out",
            schedule="@once",
            max_active_runs=1,
            catchup=True,
            dagrun_timeout=datetime.timedelta(seconds=1),
        ) as dag:
            task1 = BashOperator(
                task_id="task1",
                bash_command=' for((i=1;i<=600;i+=1)); do sleep "$i";  done',
            )

        data_interval = infer_automated_data_interval(dag.timetable, DEFAULT_LOGICAL_DATE)
        run1 = dag.create_dagrun(
            run_id="test1",
            run_type=DagRunType.SCHEDULED,
            logical_date=DEFAULT_DATE,
            state=State.RUNNING,
            start_date=timezone.utcnow() - timedelta(seconds=2),
            session=session,
            data_interval=data_interval,
            run_after=DEFAULT_LOGICAL_DATE,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        run1_ti = run1.get_task_instance(task1.task_id, session=session)
        run1_ti.state = State.RUNNING

        logical_date_2 = DEFAULT_DATE + timedelta(seconds=10)
        run2 = dag.create_dagrun(
            run_id="test2",
            run_type=DagRunType.SCHEDULED,
            logical_date=logical_date_2,
            state=State.QUEUED,
            session=session,
            data_interval=data_interval,
            run_after=logical_date_2,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        my_dag = session.get(DagModel, dag.dag_id)
        self.job_runner._create_dag_runs([my_dag], session)
        # Run relevant part of scheduling again to assert run2 has been scheduled
        self.job_runner._schedule_dag_run(run1, session)
        run1 = session.merge(run1)
        session.refresh(run1)
        assert run1.state == State.FAILED
        assert run1_ti.state == State.SKIPPED
        session.flush()
        # Run relevant part of scheduling again to assert run2 has been scheduled
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        run2 = session.merge(run2)
        session.refresh(run2)
        assert run2.state == State.RUNNING
        self.job_runner._schedule_dag_run(run2, session)
        session.expunge_all()
        run2_ti = run2.get_task_instance(task1.task_id, session=session)
        assert run2_ti.state == State.SCHEDULED

    def test_do_schedule_max_active_runs_task_removed(self, session, dag_maker):
        """Test that tasks in removed state don't count as actively running."""
        with dag_maker(
            dag_id="test_do_schedule_max_active_runs_task_removed",
            start_date=DEFAULT_DATE,
            schedule="@once",
            max_active_runs=1,
            session=session,
        ):
            # Can't use EmptyOperator as that goes straight to success
            BashOperator(task_id="dummy1", bash_command="true")

        run1 = dag_maker.create_dagrun(
            run_type=DagRunType.SCHEDULED,
            logical_date=DEFAULT_DATE + timedelta(hours=1),
            state=State.RUNNING,
        )

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[executor])

        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.load_executor") as loader_mock:
            # The executor is mocked, so cannot be loaded/imported. Mock load_executor and return the
            # correct object for the given input executor name.
            loader_mock.side_effect = executor.get_mock_loader_side_effect()

            num_queued = self.job_runner._do_scheduling(session)
        assert num_queued == 1

        session.flush()
        ti = run1.task_instances[0]
        ti.refresh_from_db(session=session)
        assert ti.state == State.QUEUED

    def test_more_runs_are_not_created_when_max_active_runs_is_reached(self, dag_maker, caplog, session):
        """
        This tests that when max_active_runs is reached, _create_dag_runs doesn't create
        more dagruns
        """
        # Explicitly set catchup=True as test specifically expects historical dates to be respected
        with dag_maker(max_active_runs=1, catchup=True):
            EmptyOperator(task_id="task")
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        assert session.scalar(select(func.count()).select_from(DagRun)) == 0
        query, _ = DagModel.dags_needing_dagruns(session)
        dag_models = query.all()
        self.job_runner._create_dag_runs(dag_models, session)
        dr = session.scalars(select(DagRun)).one()
        assert dr.state == DagRunState.QUEUED
        assert session.scalar(select(func.count()).select_from(DagRun)) == 1
        assert dag_maker.dag_model.next_dagrun_create_after == DEFAULT_DATE + timedelta(days=2)
        assert dag_maker.dag_model.next_dagrun == DEFAULT_DATE + timedelta(days=1)
        session.flush()
        # dags_needing_dagruns query should not return any value
        query, _ = DagModel.dags_needing_dagruns(session)
        assert len(query.all()) == 0
        self.job_runner._create_dag_runs(dag_models, session)
        assert session.scalar(select(func.count()).select_from(DagRun)) == 1
        assert dag_maker.dag_model.next_dagrun_create_after == DEFAULT_DATE + timedelta(days=2)
        assert dag_maker.dag_model.next_dagrun == DEFAULT_DATE + timedelta(days=1)
        # set dagrun to success
        dr = session.scalars(select(DagRun)).one()
        dr.state = DagRunState.SUCCESS
        ti = dr.get_task_instance("task", session=session)
        ti.state = TaskInstanceState.SUCCESS
        session.merge(ti)
        session.merge(dr)
        session.flush()
        # check that next_dagrun is set properly by Schedulerjob._update_dag_next_dagruns
        self.job_runner._schedule_dag_run(dr, session)
        session.flush()
        query, _ = DagModel.dags_needing_dagruns(session)
        assert len(query.all()) == 1
        # assert next_dagrun has been updated correctly
        assert dag_maker.dag_model.next_dagrun == DEFAULT_DATE + timedelta(days=1)
        # assert no dagruns is created yet
        assert (
            session.scalar(
                select(func.count())
                .select_from(DagRun)
                .where(DagRun.state.in_([DagRunState.RUNNING, DagRunState.QUEUED]))
            )
            == 0
        )

    def test_max_active_runs_creation_phasing(self, dag_maker, session):
        """
        Test that when creating runs once max_active_runs is reached that the runs come in the right order
        without gaps
        """

        def complete_one_dagrun():
            ti = session.scalars(
                select(TaskInstance)
                .join(TaskInstance.dag_run)
                .where(TaskInstance.state != State.SUCCESS)
                .order_by(DagRun.logical_date)
            ).first()
            if ti:
                ti.state = State.SUCCESS
                session.flush()

        _clean_db()

        # Explicitly set catchup=True as test specifically expects runs to be created in date order
        with dag_maker(max_active_runs=3, session=session, catchup=True) as dag:
            # Need to use something that doesn't immediately get marked as success by the scheduler
            BashOperator(task_id="task", bash_command="true")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        query, _ = DagModel.dags_needing_dagruns(session)
        query.all()
        for _ in range(3):
            self.job_runner._do_scheduling(session)

        model: DagModel = session.get(DagModel, dag.dag_id)

        # Pre-condition
        assert DagRun.active_runs_of_dags(dag_ids=["test_dag"], exclude_backfill=True, session=session) == {
            "test_dag": 3
        }

        assert model.next_dagrun == timezone.DateTime(2016, 1, 4, tzinfo=timezone.utc)
        assert model.next_dagrun_create_after == timezone.DateTime(2016, 1, 5, tzinfo=timezone.utc)

        complete_one_dagrun()

        assert DagRun.active_runs_of_dags(dag_ids=["test_dag"], exclude_backfill=True, session=session) == {
            "test_dag": 3
        }

        for _ in range(5):
            self.job_runner._do_scheduling(session)
            complete_one_dagrun()

        expected_logical_dates = [datetime.datetime(2016, 1, d, tzinfo=timezone.utc) for d in range(1, 8)]
        dagrun_logical_dates = [
            dr.logical_date for dr in session.scalars(select(DagRun).order_by(DagRun.logical_date)).all()
        ]
        assert dagrun_logical_dates == expected_logical_dates

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_do_schedule_max_active_runs_and_manual_trigger(self, dag_maker, mock_executors):
        """
        Make sure that when a DAG is already at max_active_runs, that manually triggered
        dagruns don't start running.
        """
        # Explicitly set catchup=True as test specifically expects runs to be created in date order
        with dag_maker(
            dag_id="test_max_active_run_plus_manual_trigger",
            schedule="@once",
            max_active_runs=1,
            catchup=True,
        ) as dag:
            # Can't use EmptyOperator as that goes straight to success
            task1 = BashOperator(task_id="dummy1", bash_command="true")
            task2 = BashOperator(task_id="dummy2", bash_command="true")

            task1 >> task2

            BashOperator(task_id="dummy3", bash_command="true")

        session = settings.Session()
        dag_run = dag_maker.create_dagrun(state=State.QUEUED, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        num_queued = self.job_runner._do_scheduling(session)
        # Add it back in to the session so we can refresh it. (_do_scheduling does an expunge_all to reduce
        # memory)
        dag_run = session.merge(dag_run)
        session.refresh(dag_run)

        assert num_queued == 2
        assert dag_run.state == State.RUNNING

        # Now that this one is running, manually trigger a dag.

        dag_maker.create_dagrun(
            run_type=DagRunType.MANUAL,
            logical_date=DEFAULT_DATE + timedelta(hours=1),
            state=State.QUEUED,
            session=session,
        )
        session.flush()

        self.job_runner._do_scheduling(session)

        # Assert that only 1 dagrun is active
        assert len(DagRun.find(dag_id=dag.dag_id, state=State.RUNNING, session=session)) == 1
        # Assert that the other one is queued
        assert len(DagRun.find(dag_id=dag.dag_id, state=State.QUEUED, session=session)) == 1

    def test_max_active_runs_in_a_dag_doesnt_stop_running_dag_runs_in_other_dags(self, dag_maker):
        session = settings.Session()
        # Explicitly set catchup=True as test specifically expects historical dates to be respected
        with dag_maker(
            "test_dag1",
            start_date=DEFAULT_DATE,
            schedule=timedelta(hours=1),
            max_active_runs=1,
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(29):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        # Explicitly set catchup=True as test specifically expects historical dates to be respected
        with dag_maker(
            "test_dag2",
            start_date=timezone.datetime(2020, 1, 1),
            schedule=timedelta(hours=1),
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(9):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        self.job_runner._start_queued_dagruns(session)
        session.flush()
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.dag_id == "test_dag1", DagRun.state == State.RUNNING)
        )
        running_count = session.scalar(select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING))
        assert dag1_running_count == 1
        assert running_count == 11

    def test_max_active_runs_in_a_dag_doesnt_prevent_backfill_from_running_catchup_true(self, dag_maker):
        session = settings.Session()
        with dag_maker(
            "test_dag1",
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=1,
            catchup=True,
        ) as dag:
            EmptyOperator(task_id="mytask")
        dag1_dag_id = dag.dag_id
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(29):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        with dag_maker(
            "test_dag2",
            start_date=timezone.datetime(2020, 1, 1),
            schedule=timedelta(days=1),
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(9):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        self.job_runner._start_queued_dagruns(session)
        session.flush()
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.dag_id == "test_dag1", DagRun.state == State.RUNNING)
        )
        running_count = session.scalar(select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING))
        assert dag1_running_count == 1
        assert running_count == 11

        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-06")
        _create_backfill(
            dag_id=dag1_dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=3,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )
        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.dag_id == "test_dag1", DagRun.state == State.RUNNING)
        )
        assert dag1_running_count == 1
        total_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
        )
        assert total_running_count == 11

        # scheduler will now mark backfill runs as running
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag1_dag_id,
                DagRun.state == State.RUNNING,
            )
        )
        assert dag1_running_count == 4
        total_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
        )
        assert total_running_count == 14

        # and doing it again does not change anything
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag1_dag_id,
                DagRun.state == State.RUNNING,
            )
        )
        assert dag1_running_count == 4
        total_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
        )
        assert total_running_count == 14

    def test_max_active_runs_in_a_dag_doesnt_prevent_backfill_from_running_catchup_false(self, dag_maker):
        """Test that with catchup=False, backfills can still run even when max_active_runs is reached for normal DAG runs"""
        session = settings.Session()
        with dag_maker(
            "test_dag1",
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=1,
            catchup=False,
        ) as dag:
            EmptyOperator(task_id="mytask")
        dag1_dag_id = dag.dag_id
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        # Fewer DAG runs since we're only testing recent dates with catchup=False
        for _ in range(2):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        with dag_maker(
            "test_dag2",
            start_date=timezone.datetime(2020, 1, 1),
            schedule=timedelta(days=1),
            catchup=False,
        ) as dag:
            EmptyOperator(task_id="mytask")
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(2):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        self.job_runner._start_queued_dagruns(session)
        session.flush()
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.dag_id == "test_dag1", DagRun.state == State.RUNNING)
        )
        running_count = session.scalar(select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING))
        assert dag1_running_count == 1
        # With catchup=False, only the most recent interval is scheduled for each DAG
        assert (
            running_count == 2
        )  # 1 from test_dag1 (limited by max_active_runs) + 1 from test_dag2 (only most recent with catchup=False)

        # Test that backfills can still run despite max_active_runs being reached for normal runs
        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-06")
        _backfill = _create_backfill(
            dag_id=dag1_dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=3,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )

        # scheduler will now mark backfill runs as running
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dag1_running_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag1_dag_id,
                DagRun.state == State.RUNNING,
            )
        )
        # Even with catchup=False, backfill runs should start
        assert dag1_running_count == 4
        total_running_count = session.scalar(
            select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
        )
        assert (
            total_running_count == 5
        )  # 4 from test_dag1 + 1 from test_dag2 (only most recent with catchup=False)

    def test_backfill_runs_are_started_with_lower_priority_catchup_true(self, dag_maker, session):
        """
        Here we are going to create all the runs at the same time and see which
        ones are scheduled first.
        On the first scheduler run, I expect that backfill runs would not be started
        due to being outside the limit in the queued runs query.
        """
        dag1_dag_id = "test_dag1"
        with dag_maker(
            dag_id=dag1_dag_id,
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=1,
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")

        def _running_counts():
            dag1_non_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type != DagRunType.BACKFILL_JOB,
                )
            )
            dag1_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type == DagRunType.BACKFILL_JOB,
                )
            )
            total_running_count = session.scalar(
                select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
            )
            return dag1_non_b_running, dag1_b_running, total_running_count

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-06")
        _create_backfill(
            dag_id=dag1_dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=3,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()

        # now let's create some "normal" dag runs and verify that they can run
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(29):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        with dag_maker(
            "test_dag2",
            start_date=timezone.datetime(2020, 1, 1),
            schedule=timedelta(days=1),
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(9):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        # initial state -- nothing is running
        assert dag1_non_b_running == 0
        assert dag1_b_running == 0
        assert total_running == 0
        assert session.scalar(select(func.count(DagRun.id))) == 46
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

        # now let's run it once
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        # after running the scheduler one time, observe that only one dag run is started
        # this is because there are 30 runs for dag 1 so neither the backfills nor
        # any runs for dag2 get started
        assert DagRun.DEFAULT_DAGRUNS_TO_EXAMINE == 20
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 1
        assert dag1_b_running == 0
        assert total_running == 1
        assert session.scalar(select(func.count()).select_from(DagRun)) == 46
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

        # we run scheduler again and observe that now all the runs are created
        # this must be because sorting is working
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 1
        assert dag1_b_running == 3
        assert total_running == 14
        assert session.scalar(select(func.count()).select_from(DagRun)) == 46
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

        # run it a 3rd time and nothing changes
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 1
        assert dag1_b_running == 3
        assert total_running == 14
        assert session.scalar(select(func.count()).select_from(DagRun)) == 46
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

    def test_backfill_runs_are_started_with_lower_priority_catchup_false(self, dag_maker, session):
        """
        Test that with catchup=False, backfill runs are still started with lower priority than regular DAG runs,
        but the scheduler processes fewer runs overall due to catchup=False behavior.
        """
        dag1_dag_id = "test_dag1"
        with dag_maker(
            dag_id=dag1_dag_id,
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=1,
            catchup=False,
        ):
            EmptyOperator(task_id="mytask")

        def _running_counts():
            dag1_non_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type != DagRunType.BACKFILL_JOB,
                )
            )
            dag1_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type == DagRunType.BACKFILL_JOB,
                )
            )
            total_running_count = session.scalar(
                select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
            )
            return dag1_non_b_running, dag1_b_running, total_running_count

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-06")
        _create_backfill(
            dag_id=dag1_dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=3,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()

        # Create fewer DAG runs since we're only testing recent dates with catchup=False
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        # With catchup=False, we only create a few runs instead of 29
        for _ in range(4):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        with dag_maker(
            "test_dag2",
            start_date=timezone.datetime(2020, 1, 1),
            schedule=timedelta(days=1),
            catchup=False,
        ):
            EmptyOperator(task_id="mytask")

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        # With catchup=False, we only create a few runs instead of 9
        for _ in range(2):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        # initial state -- nothing is running
        assert dag1_non_b_running == 0
        assert dag1_b_running == 0
        assert total_running == 0
        # Total 14 runs: 5 for dag1 + 3 for dag2 + 6 backfill runs (Jan 1-6 inclusive)
        assert session.scalar(select(func.count(DagRun.id))) == 14

        # now let's run it once
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        # With catchup=False, the scheduler behaves differently than with catchup=True
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        # One normal run starts due to max_active_runs=1
        assert dag1_non_b_running == 1
        # With catchup=False, backfill runs are started immediately alongside regular runs
        assert dag1_b_running == 3
        # Total running = 1 normal dag1 + 3 backfills + 1 from dag2
        assert total_running == 5

        # Running the scheduler again doesn't change anything since we've already reached
        # the limits for both normal runs (max_active_runs=1) and backfill runs (default max_active_runs_per_dag=16)
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        # Still only one normal run due to max_active_runs=1
        assert dag1_non_b_running == 1
        # Backfill runs remain at 3 (the maximum allowed by our test configuration)
        assert dag1_b_running == 3
        # Total running count remains the same
        assert total_running == 5

        # Total runs remain the same
        assert session.scalar(select(func.count(DagRun.id))) == 14

    def test_backfill_maxed_out_no_prevent_non_backfill_max_out(self, dag_maker):
        session = settings.Session()
        dag1_dag_id = "test_dag1"
        with dag_maker(
            dag_id=dag1_dag_id,
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=1,
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")

        def _running_counts():
            dag1_non_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type != DagRunType.BACKFILL_JOB,
                )
            )
            dag1_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type == DagRunType.BACKFILL_JOB,
                )
            )
            total_running_count = session.scalar(
                select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
            )
            return dag1_non_b_running, dag1_b_running, total_running_count

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-06")
        _create_backfill(
            dag_id=dag1_dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=3,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 0
        assert dag1_b_running == 0
        assert total_running == 0
        assert session.scalar(select(func.count(DagRun.id))) == 6
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 6

        # scheduler will now mark backfill runs as running
        # it should mark 3 of them running since that is backfill max active runs
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 0
        assert dag1_b_running == 3
        assert total_running == 3
        assert session.scalar(select(func.count()).select_from(DagRun)) == 6
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 6

        # and nothing should change if scheduler runs again
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 0
        assert dag1_b_running == 3
        assert total_running == 3
        assert session.scalar(select(func.count()).select_from(DagRun)) == 6
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 6

        # now let's create some "normal" dag runs and verify that they can run
        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(29):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        with dag_maker(
            "test_dag2",
            start_date=timezone.datetime(2020, 1, 1),
            schedule=timedelta(days=1),
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        for _ in range(9):
            dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)

        # ok at this point, there are new dag runs created, but no new running runs
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 0
        assert dag1_b_running == 3
        assert total_running == 3
        # we created a lot of drs
        assert session.scalar(select(func.count()).select_from(DagRun)) == 46
        # and in particular there are 36 total runs for dag1
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

        # but now let's run the scheduler once
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        # now we should see one more non-backfill run running, and 11 more in total
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 1
        assert dag1_b_running == 3

        # this should be 14 but it is not. why?
        # answer: because dag2 got starved out by dag1
        # if we run the scheduler again, dag2 should get queued
        assert total_running == 4

        assert session.scalar(select(func.count()).select_from(DagRun)) == 46
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

        # run scheduler a second time
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 1
        assert dag1_b_running == 3

        # on the second try, dag 2's 10 runs now start running
        assert total_running == 14

        assert session.scalar(select(func.count()).select_from(DagRun)) == 46
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 36

    @pytest.mark.parametrize(
        ("pause_it", "expected_running"),
        [
            (True, 0),
            (False, 3),
        ],
    )
    def test_backfill_runs_not_started_when_backfill_paused(
        self, pause_it, expected_running, dag_maker, session
    ):
        """
        When backfill is paused, will not start.
        """
        dag1_dag_id = "test_dag1"
        # Explicitly needs catchup True for backfill test
        with dag_maker(
            dag_id=dag1_dag_id,
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=1,
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")

        def _running_counts():
            dag1_non_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type != DagRunType.BACKFILL_JOB,
                )
            )
            dag1_b_running = session.scalar(
                select(func.count(DagRun.id)).where(
                    DagRun.dag_id == dag1_dag_id,
                    DagRun.state == State.RUNNING,
                    DagRun.run_type == DagRunType.BACKFILL_JOB,
                )
            )
            total_running_count = session.scalar(
                select(func.count(DagRun.id)).where(DagRun.state == State.RUNNING)
            )
            return dag1_non_b_running, dag1_b_running, total_running_count

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-06")
        b = _create_backfill(
            dag_id=dag1_dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=3,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()

        # initial state -- nothing is running
        assert dag1_non_b_running == 0
        assert dag1_b_running == 0
        assert total_running == 0
        assert session.scalar(select(func.count(DagRun.id))) == 6
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 6

        if pause_it:
            b = session.get(Backfill, b.id)
            b.is_paused = True

        session.commit()

        # now let's run scheduler once
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        assert DagRun.DEFAULT_DAGRUNS_TO_EXAMINE == 20
        dag1_non_b_running, dag1_b_running, total_running = _running_counts()
        assert dag1_non_b_running == 0
        assert dag1_b_running == expected_running
        assert total_running == expected_running
        assert session.scalar(select(func.count()).select_from(DagRun)) == 6
        assert session.scalar(select(func.count()).where(DagRun.dag_id == dag1_dag_id)) == 6

    def test_backfill_runs_skipped_when_lock_held_by_another_scheduler(self, dag_maker, session):
        """Test that a scheduler skips backfill runs when another scheduler holds the lock."""
        dag_id = "test_dag1"
        backfill_max_active_runs = 3
        dag_max_active_runs = 1

        with dag_maker(
            dag_id=dag_id,
            start_date=DEFAULT_DATE,
            schedule=timedelta(days=1),
            max_active_runs=dag_max_active_runs,
            catchup=True,
        ):
            EmptyOperator(task_id="mytask")

        from_date = pendulum.parse("2021-01-01")
        to_date = pendulum.parse("2021-01-05")
        _create_backfill(
            dag_id=dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=backfill_max_active_runs,
            reverse=False,
            triggering_user_name="test_user",
            dag_run_conf={},
        )

        queued_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag_id,
                DagRun.state == State.QUEUED,
                DagRun.run_type == DagRunType.BACKFILL_JOB,
            )
        )
        assert queued_count == 5

        scheduler_job = Job()
        job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        # Simulate another scheduler holding the lock by returning empty from _lock_backfills
        with patch.object(job_runner, "_lock_backfills", return_value={}):
            job_runner._start_queued_dagruns(session)
            session.flush()

        # No runs should be started because we couldn't acquire the lock
        running_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag_id,
                DagRun.state == State.RUNNING,
                DagRun.run_type == DagRunType.BACKFILL_JOB,
            )
        )
        assert running_count == 0, f"Expected 0 running when lock not acquired, but got {running_count}. "
        # no locks now:
        job_runner._start_queued_dagruns(session)
        session.flush()

        running_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag_id,
                DagRun.state == State.RUNNING,
                DagRun.run_type == DagRunType.BACKFILL_JOB,
            )
        )
        assert running_count == backfill_max_active_runs
        queued_count = session.scalar(
            select(func.count(DagRun.id)).where(
                DagRun.dag_id == dag_id,
                DagRun.state == State.QUEUED,
                DagRun.run_type == DagRunType.BACKFILL_JOB,
            )
        )
        # 2 runs are still queued
        assert queued_count == 2

    def test_start_queued_dagruns_do_follow_logical_date_order(self, dag_maker):
        session = settings.Session()
        with dag_maker("test_dag1", max_active_runs=1):
            EmptyOperator(task_id="mytask")
        date = DEFAULT_DATE
        for i in range(30):
            dr = dag_maker.create_dagrun(
                run_id=f"dagrun_{i}",
                run_type=DagRunType.SCHEDULED,
                state=State.QUEUED,
                logical_date=date,
            )
            date = dr.logical_date + timedelta(hours=1)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dr = DagRun.find(run_id="dagrun_0")
        ti = dr[0].get_task_instance(task_id="mytask", session=session)
        ti.state = State.SUCCESS
        session.merge(ti)
        session.commit()
        assert dr[0].state == State.RUNNING
        dr[0].state = State.SUCCESS
        session.merge(dr[0])
        session.flush()
        assert dr[0].state == State.SUCCESS
        self.job_runner._start_queued_dagruns(session)
        session.flush()
        dr = DagRun.find(run_id="dagrun_1")
        assert len(session.scalars(select(DagRun).where(DagRun.state == State.RUNNING)).all()) == 1

        assert dr[0].state == State.RUNNING

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def test_no_dagruns_would_stuck_in_running(self, dag_maker):
        # Test that running dagruns are not stuck in running.
        # Create one dagrun in 'running' state and 1 in 'queued' state from one dag(max_active_runs=1)
        # Create 16 dagruns in 'running' state and 16 in 'queued' state from another dag
        # Create 16 dagruns in 'running' state and 16 in 'queued' state from yet another dag
        # Finish the task of the first dag, and check that another dagrun starts running
        # from the first dag.

        session = settings.Session()
        # first dag and dagruns
        date = timezone.datetime(2016, 1, 1)
        logical_date = timezone.coerce_datetime(date)
        with dag_maker("test_dagrun_states_are_correct_1", max_active_runs=1, start_date=date) as dag:
            task1 = EmptyOperator(task_id="dummy_task")

        dr1_running = dag_maker.create_dagrun(run_id="dr1_run_1", logical_date=date)
        data_interval = infer_automated_data_interval(dag.timetable, logical_date)
        dag_maker.create_dagrun(
            run_id="dr1_run_2",
            state=State.QUEUED,
            logical_date=dag.next_dagrun_info(
                last_automated_run_info=DagRunInfo(
                    run_after=dr1_running.run_after,
                    data_interval=data_interval,
                    partition_date=None,
                    partition_key=None,
                ),
                restricted=False,
            ).data_interval.start,
        )
        # second dag and dagruns
        date = timezone.datetime(2020, 1, 1)
        with dag_maker("test_dagrun_states_are_correct_2", start_date=date) as dag:
            EmptyOperator(task_id="dummy_task")
        for i in range(16):
            dr = dag_maker.create_dagrun(
                run_id=f"dr2_run_{i + 1}",
                state=State.RUNNING,
                logical_date=date,
            )
            date = dr.logical_date + timedelta(hours=1)
        dr16 = DagRun.find(run_id="dr2_run_16")
        date = dr16[0].logical_date + timedelta(hours=1)
        for i in range(16, 32):
            dr = dag_maker.create_dagrun(
                run_id=f"dr2_run_{i + 1}",
                state=State.QUEUED,
                logical_date=date,
            )
            date = dr.logical_date + timedelta(hours=1)

        # third dag and dagruns
        date = timezone.datetime(2021, 1, 1)
        with dag_maker("test_dagrun_states_are_correct_3", start_date=date) as dag:
            EmptyOperator(task_id="dummy_task")
        for i in range(16):
            dr = dag_maker.create_dagrun(
                run_id=f"dr3_run_{i + 1}",
                state=State.RUNNING,
                logical_date=date,
            )
            date = dr.logical_date + timedelta(hours=1)
        dr16 = DagRun.find(run_id="dr3_run_16")
        date = dr16[0].logical_date + timedelta(hours=1)
        for i in range(16, 32):
            dr = dag_maker.create_dagrun(
                run_id=f"dr2_run_{i + 1}",
                state=State.QUEUED,
                logical_date=date,
            )
            date = dr.logical_date + timedelta(hours=1)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor(do_update=False)])

        ti = dr1_running.get_task_instance(task1.task_id, session=session)
        ti.state = State.SUCCESS
        session.merge(ti)
        session.flush()
        # Run the scheduler loop
        self.job_runner._do_scheduling(session)
        self.job_runner._do_scheduling(session)

        assert DagRun.find(run_id="dr1_run_1")[0].state == State.SUCCESS
        assert DagRun.find(run_id="dr1_run_2")[0].state == State.RUNNING

    @pytest.mark.parametrize(
        ("state", "start_date", "end_date"),
        [
            [State.NONE, None, None],
            [
                State.UP_FOR_RETRY,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
            [
                State.UP_FOR_RESCHEDULE,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
        ],
    )
    def test_dag_file_processor_process_task_instances(self, state, start_date, end_date, dag_maker):
        """
        Test if _process_task_instances puts the right task instances into the
        mock_list.
        """
        with dag_maker(dag_id="test_scheduler_process_execute_task"):
            BashOperator(task_id="dummy", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        assert dr is not None

        with create_session() as session:
            ti = dr.get_task_instances(session=session)[0]
            ti.state = state
            ti.start_date = start_date
            ti.end_date = end_date

            self.job_runner._schedule_dag_run(dr, session)
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(TaskInstance)
                    .where(TaskInstance.state == State.SCHEDULED)
                )
                == 1
            )

            session.refresh(ti)
            assert ti.state == State.SCHEDULED

    @pytest.mark.parametrize(
        ("state", "start_date", "end_date"),
        [
            [State.NONE, None, None],
            [
                State.UP_FOR_RETRY,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
            [
                State.UP_FOR_RESCHEDULE,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
        ],
    )
    def test_dag_file_processor_process_task_instances_with_max_active_tis_per_dag(
        self, state, start_date, end_date, dag_maker
    ):
        """
        Test if _process_task_instances puts the right task instances into the
        mock_list.
        """
        with dag_maker(dag_id="test_scheduler_process_execute_task_with_max_active_tis_per_dag"):
            BashOperator(task_id="dummy", max_active_tis_per_dag=2, bash_command="echo Hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(
            run_type=DagRunType.SCHEDULED,
        )
        assert dr is not None

        with create_session() as session:
            ti = dr.get_task_instances(session=session)[0]
            ti.state = state
            ti.start_date = start_date
            ti.end_date = end_date

            self.job_runner._schedule_dag_run(dr, session)
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(TaskInstance)
                    .where(TaskInstance.state == State.SCHEDULED)
                )
                == 1
            )

            session.refresh(ti)
            assert ti.state == State.SCHEDULED

    @pytest.mark.parametrize(
        ("state", "start_date", "end_date"),
        [
            [State.NONE, None, None],
            [
                State.UP_FOR_RETRY,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
            [
                State.UP_FOR_RESCHEDULE,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
        ],
    )
    def test_dag_file_processor_process_task_instances_with_max_active_tis_per_dagrun(
        self, state, start_date, end_date, dag_maker
    ):
        """
        Test if _process_task_instances puts the right task instances into the
        mock_list.
        """
        with dag_maker(dag_id="test_scheduler_process_execute_task_with_max_active_tis_per_dagrun"):
            BashOperator(task_id="dummy", max_active_tis_per_dagrun=2, bash_command="echo Hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(
            run_type=DagRunType.SCHEDULED,
        )
        assert dr is not None

        with create_session() as session:
            ti = dr.get_task_instances(session=session)[0]
            ti.state = state
            ti.start_date = start_date
            ti.end_date = end_date

            self.job_runner._schedule_dag_run(dr, session)
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(TaskInstance)
                    .where(TaskInstance.state == State.SCHEDULED)
                )
                == 1
            )

            session.refresh(ti)
            assert ti.state == State.SCHEDULED

    @pytest.mark.parametrize(
        ("state", "start_date", "end_date"),
        [
            [State.NONE, None, None],
            [
                State.UP_FOR_RETRY,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
            [
                State.UP_FOR_RESCHEDULE,
                timezone.utcnow() - datetime.timedelta(minutes=30),
                timezone.utcnow() - datetime.timedelta(minutes=15),
            ],
        ],
    )
    def test_dag_file_processor_process_task_instances_depends_on_past(
        self, state, start_date, end_date, dag_maker
    ):
        """
        Test if _process_task_instances puts the right task instances into the
        mock_list.
        """
        with dag_maker(
            dag_id="test_scheduler_process_execute_task_depends_on_past",
            default_args={
                "depends_on_past": True,
            },
        ):
            BashOperator(task_id="dummy1", bash_command="echo hi")
            BashOperator(task_id="dummy2", bash_command="echo hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(
            run_type=DagRunType.SCHEDULED,
        )
        assert dr is not None

        with create_session() as session:
            tis = dr.get_task_instances(session=session)
            for ti in tis:
                ti.state = state
                ti.start_date = start_date
                ti.end_date = end_date

            self.job_runner._schedule_dag_run(dr, session)
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(TaskInstance)
                    .where(TaskInstance.state == State.SCHEDULED)
                )
                == 2
            )

            session.refresh(tis[0])
            session.refresh(tis[1])
            assert tis[0].state == State.SCHEDULED
            assert tis[1].state == State.SCHEDULED

    def test_scheduler_job_add_new_task(self, dag_maker):
        """
        Test if a task instance will be added if the dag is updated
        """
        with dag_maker(dag_id="test_scheduler_add_new_task", serialized=False) as dag:
            BashOperator(task_id="dummy", bash_command="echo test")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        session = settings.Session()
        orm_dag = dag_maker.dag_model
        assert orm_dag is not None

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner._create_dag_runs([orm_dag], session)

        drs = (
            session.scalars(
                select(DagRun).options(joinedload(DagRun.task_instances).joinedload(TaskInstance.dag_version))
            )
            # The unique() method must be invoked on this Result, as it contains results that include
            # joined eager loads against collections
            .unique()
            .all()
        )
        assert len(drs) == 1
        dr = drs[0]

        tis = dr.get_task_instances(session=session)
        assert len(tis) == 1

        BashOperator(task_id="dummy2", dag=dag, bash_command="echo test")
        sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
        session.commit()
        self.job_runner._schedule_dag_run(dr, session)
        session.expunge_all()
        assert (
            session.scalar(
                select(func.count()).select_from(TaskInstance).where(TaskInstance.state == State.SCHEDULED)
            )
            == 2
        )
        session.flush()

        drs = DagRun.find(dag_id=dag.dag_id, session=session)
        assert len(drs) == 1
        dr = drs[0]

        tis = dr.get_task_instances(session=session)
        assert len(tis) == 2

    @pytest.mark.need_serialized_dag
    def test_runs_respected_after_clear(self, dag_maker, session):
        """
        Test dag after dag.clear, max_active_runs is respected
        """
        with dag_maker(
            dag_id="test_scheduler_max_active_runs_respected_after_clear",
            start_date=DEFAULT_DATE,
            max_active_runs=1,
        ) as dag:
            BashOperator(task_id="dummy", bash_command="echo Hi")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        dr = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        dr = dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        dag_maker.create_dagrun_after(dr, run_type=DagRunType.SCHEDULED, state=State.QUEUED)
        dag.clear(session=session)
        assert len(DagRun.find(dag_id=dag.dag_id, state=State.QUEUED, session=session)) == 3

        self.job_runner._start_queued_dagruns(session)
        session.flush()

        # Assert that only 1 dagrun is active
        assert len(DagRun.find(dag_id=dag.dag_id, state=State.RUNNING, session=session)) == 1
        # Assert that the other two are queued
        assert len(DagRun.find(dag_id=dag.dag_id, state=State.QUEUED, session=session)) == 2

    def test_timeout_triggers(self, dag_maker):
        """
        Tests that tasks in the deferred state, but whose trigger timeout
        has expired, are correctly failed.

        """
        session = settings.Session()
        # Create the test DAG and task
        with dag_maker(
            dag_id="test_timeout_triggers",
            start_date=DEFAULT_DATE,
            schedule="@once",
            max_active_runs=1,
            session=session,
        ):
            EmptyOperator(task_id="dummy1")

        # Create a Task Instance for the task that is allegedly deferred
        # but past its timeout, and one that is still good.
        # We don't actually need a linked trigger here; the code doesn't check.
        dr1 = dag_maker.create_dagrun()
        dr2 = dag_maker.create_dagrun(
            run_id="test2", logical_date=DEFAULT_DATE + datetime.timedelta(seconds=1)
        )
        ti1 = dr1.get_task_instance("dummy1", session=session)
        ti2 = dr2.get_task_instance("dummy1", session=session)
        ti1.state = State.DEFERRED
        ti1.trigger_timeout = timezone.utcnow() - datetime.timedelta(seconds=60)
        ti2.state = State.DEFERRED
        ti2.trigger_timeout = timezone.utcnow() + datetime.timedelta(seconds=60)
        session.flush()

        # Boot up the scheduler and make it check timeouts
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        self.job_runner.check_trigger_timeouts(session=session)

        # Make sure that TI1 is now scheduled to fail, and 2 wasn't touched
        session.refresh(ti1)
        session.refresh(ti2)
        assert ti1.state == State.SCHEDULED
        assert ti1.next_method == "__fail__"
        assert ti2.state == State.DEFERRED

    def test_awaiting_input_timeout_with_defaults_resumes(self, dag_maker):
        """
        A parked ``awaiting_input`` task past its deadline with defaults is resumed to SCHEDULED by
        the scheduler sweep (the default applied as the response), while a not-yet-expired one is
        left untouched. This proves HITL timeout liveness with no triggerer running.
        """
        session = settings.Session()
        with dag_maker(
            dag_id="test_awaiting_input_defaults",
            start_date=DEFAULT_DATE,
            schedule="@once",
            session=session,
        ):
            EmptyOperator(task_id="dummy1")
        dr_past = dag_maker.create_dagrun()
        dr_future = dag_maker.create_dagrun(
            run_id="future", logical_date=DEFAULT_DATE + datetime.timedelta(seconds=1)
        )
        ti_past = dr_past.get_task_instance("dummy1", session=session)
        ti_future = dr_future.get_task_instance("dummy1", session=session)
        for ti, offset in ((ti_past, -60), (ti_future, 60)):
            ti.state = State.AWAITING_INPUT
            ti.trigger_timeout = timezone.utcnow() + datetime.timedelta(seconds=offset)
            ti.next_method = "execute_complete"
            ti.next_kwargs = {}
            session.add(
                HITLDetail(
                    ti_id=ti.id,
                    options=["Approve", "Reject"],
                    subject="approve?",
                    defaults=["Approve"],
                    multiple=False,
                    params={},
                )
            )
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job())
        self.job_runner.check_awaiting_input_timeouts(session=session)

        session.refresh(ti_past)
        session.refresh(ti_future)
        # Past-deadline task resumed with the default applied; the future one is left parked.
        assert ti_past.state == State.SCHEDULED
        assert ti_past.next_method == "execute_complete"
        assert ti_past.next_kwargs["event"]["chosen_options"] == ["Approve"]
        assert ti_past.next_kwargs["event"]["timedout"] is True
        assert ti_future.state == State.AWAITING_INPUT
        hitl_detail = session.get(HITLDetail, ti_past.id)
        assert hitl_detail.chosen_options == ["Approve"]
        assert hitl_detail.responded_by is None
        assert hitl_detail.responded_at is not None

    def test_awaiting_input_timeout_without_defaults_fails(self, dag_maker):
        """A parked ``awaiting_input`` task past its deadline with no defaults is failed by the sweep."""
        session = settings.Session()
        with dag_maker(
            dag_id="test_awaiting_input_nodefaults",
            start_date=DEFAULT_DATE,
            schedule="@once",
            session=session,
        ):
            EmptyOperator(task_id="dummy1")
        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("dummy1", session=session)
        ti.state = State.AWAITING_INPUT
        ti.trigger_timeout = timezone.utcnow() - datetime.timedelta(seconds=60)
        ti.next_method = "execute_complete"
        ti.next_kwargs = {}
        session.add(
            HITLDetail(
                ti_id=ti.id,
                options=["Approve", "Reject"],
                subject="approve?",
                defaults=None,
                multiple=False,
                params={},
            )
        )
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job())
        self.job_runner.check_awaiting_input_timeouts(session=session)

        session.refresh(ti)
        # Resumed into execute_complete with a timeout failure event (raises HITLTimeoutError on
        # resume), rather than the generic __fail__ deferral-timeout path.
        assert ti.state == State.SCHEDULED
        assert ti.next_method == "execute_complete"
        assert ti.next_kwargs["event"]["error_type"] == "timeout"

    def test_awaiting_input_timeout_sweep_survives_unusable_next_kwargs(self, dag_maker):
        """The sweep finishes its batch even when one task's stored kwargs cannot be read."""
        session = settings.Session()
        with dag_maker(
            dag_id="test_awaiting_input_bad_kwargs",
            start_date=DEFAULT_DATE,
            schedule="@once",
            session=session,
        ):
            EmptyOperator(task_id="dummy1")
        dr_bad = dag_maker.create_dagrun()
        dr_good = dag_maker.create_dagrun(
            run_id="good", logical_date=DEFAULT_DATE + datetime.timedelta(seconds=1)
        )
        ti_bad = dr_bad.get_task_instance("dummy1", session=session)
        ti_good = dr_good.get_task_instance("dummy1", session=session)
        for ti in (ti_bad, ti_good):
            ti.state = State.AWAITING_INPUT
            ti.trigger_timeout = timezone.utcnow() - datetime.timedelta(seconds=60)
            ti.next_method = "execute_complete"
            ti.next_kwargs = {}
        # Stored kwargs that no longer decode into a dict (here: a class name that is not allowed
        # for deserialization, which the legacy fallback cannot read either).
        ti_bad.next_kwargs = {"__classname__": "not.allowed.Thing", "__version__": 1, "__data__": {}}
        session.add(
            HITLDetail(
                ti_id=ti_good.id,
                options=["Approve", "Reject"],
                subject="approve?",
                defaults=["Approve"],
                multiple=False,
                params={},
            )
        )
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job())
        mock_log = mock.MagicMock(spec=logging.Logger)
        with mock.patch.object(SchedulerJobRunner, "log", mock_log):
            self.job_runner.check_awaiting_input_timeouts(session=session)

        session.refresh(ti_bad)
        session.refresh(ti_good)
        assert ti_bad.state == State.SCHEDULED
        assert ti_bad.next_method == "__fail__"
        assert "error" in ti_bad.next_kwargs
        assert ti_good.state == State.SCHEDULED
        assert ti_good.next_method == "execute_complete"
        assert ti_good.next_kwargs["event"]["chosen_options"] == ["Approve"]
        # The one it could not resume is reported as such rather than counted as resolved.
        assert mock_log.info.call_args.args[1:] == (1, 0, 1)

    def test_retry_on_db_error_when_update_timeout_triggers(self, dag_maker, testing_dag_bundle, session):
        """
        Tests that it will retry on DB error like deadlock when updating timeout triggers.
        """
        from sqlalchemy.exc import OperationalError

        retry_times = 3

        # Create the test DAG and task
        with dag_maker(
            dag_id="test_retry_on_db_error_when_update_timeout_triggers",
            start_date=DEFAULT_DATE,
            schedule="@once",
            max_active_runs=1,
            session=session,
        ):
            EmptyOperator(task_id="dummy1")

        # Mock the db failure within retry times
        might_fail_session = MagicMock(wraps=session)

        def check_if_trigger_timeout(max_retries: int):
            def make_side_effect():
                call_count = 0

                def side_effect(*args, **kwargs):
                    nonlocal call_count
                    if call_count < retry_times - 1:
                        call_count += 1
                        raise OperationalError("any_statement", "any_params", "any_orig")
                    return session.execute(*args, **kwargs)

                return side_effect

            might_fail_session.execute.side_effect = make_side_effect()

            try:
                # Create a Task Instance for the task that is allegedly deferred
                # but past its timeout, and one that is still good.
                # We don't actually need a linked trigger here; the code doesn't check.
                sync_dag_to_db(dag_maker.dag, session=session)
                dr1 = dag_maker.create_dagrun()
                dr2 = dag_maker.create_dagrun(
                    run_id="test2", logical_date=DEFAULT_DATE + datetime.timedelta(seconds=1)
                )
                ti1 = dr1.get_task_instance("dummy1", session=session)
                ti2 = dr2.get_task_instance("dummy1", session=session)
                ti1.state = State.DEFERRED
                ti1.trigger_timeout = timezone.utcnow() - datetime.timedelta(seconds=60)
                ti2.state = State.DEFERRED
                ti2.trigger_timeout = timezone.utcnow() + datetime.timedelta(seconds=60)
                session.flush()

                # Boot up the scheduler and make it check timeouts
                scheduler_job = Job()
                self.job_runner = SchedulerJobRunner(job=scheduler_job)

                self.job_runner.check_trigger_timeouts(max_retries=max_retries, session=might_fail_session)

                # Make sure that TI1 is now scheduled to fail, and 2 wasn't touched
                session.refresh(ti1)
                session.refresh(ti2)
                assert ti1.state == State.SCHEDULED
                assert ti1.next_method == "__fail__"
                assert ti2.state == State.DEFERRED
            finally:
                _clean_db()

        # Positive case, will retry until success before reach max retry times
        check_if_trigger_timeout(retry_times)

        # Negative case: no retries, execute only once.
        with pytest.raises(OperationalError):
            check_if_trigger_timeout(1)

    def test_find_and_purge_task_instances_without_heartbeats_nothing(self):
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.load_executor") as loader_mock:
            loader_mock.return_value = executor
            self.job_runner = SchedulerJobRunner(scheduler_job)

            self.job_runner._find_and_purge_task_instances_without_heartbeats()
        executor.callback_sink.send.assert_not_called()

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_find_and_purge_task_instances_without_heartbeats(self, session, create_dagrun):
        dagfile = EXAMPLE_STANDARD_DAGS_FOLDER / "example_branch_operator.py"
        dagbag = DagBag(dagfile)
        dag = dagbag.get_dag("example_branch_operator")
        scheduler_dag = sync_dag_to_db(dag)

        dag_v = DagVersion.get_latest_version(dag.dag_id)

        data_interval = infer_automated_data_interval(scheduler_dag.timetable, DEFAULT_LOGICAL_DATE)

        dag_run = create_dagrun(
            scheduler_dag,
            logical_date=DEFAULT_DATE,
            run_type=DagRunType.SCHEDULED,
            data_interval=data_interval,
        )

        executor = MockExecutor()
        scheduler_job = Job()
        with mock.patch("airflow.executors.executor_loader.ExecutorLoader.load_executor") as loader_mock:
            loader_mock.return_value = executor
            self.job_runner = SchedulerJobRunner(job=scheduler_job)

            # We will provision 2 tasks so we can check we only find task instances without heartbeats from this scheduler
            tasks_to_setup = ["branching", "run_this_first"]

            for task_id in tasks_to_setup:
                task = dag.get_task(task_id=task_id)
                ti = create_task_instance(
                    task,
                    run_id=dag_run.run_id,
                    state=State.RUNNING,
                    dag_version_id=dag_v.id,
                )

                ti.last_heartbeat_at = timezone.utcnow() - timedelta(minutes=6)
                ti.start_date = timezone.utcnow() - timedelta(minutes=10)
                ti.queued_by_job_id = 999

                session.add(ti)
                session.flush()

            assert task.task_id == "run_this_first"  # Make sure we have the task/ti we expect

            ti.queued_by_job_id = scheduler_job.id
            session.flush()
            executor.running.add(TaskInstanceUuid(ti.id))  # The executor normally does this during heartbeat.
            with mock.patch.object(TaskCoordinateResolver, "find_task", autospec=True) as find_task:
                self.job_runner._find_and_purge_task_instances_without_heartbeats()
            assert ti.id not in executor.running
            # An ordinary task is named without looking up its definition.
            find_task.assert_not_called()

        executor.callback_sink.send.assert_called_once()
        callback_requests = executor.callback_sink.send.call_args.args
        assert len(callback_requests) == 1
        callback_request = callback_requests[0]
        assert callback_request.filepath == dag.relative_fileloc
        assert callback_request.msg == str(
            self.job_runner._generate_task_instance_heartbeat_timeout_message_details(ti)
        )
        assert callback_request.is_failure_callback is True
        assert callback_request.ti.dag_id == ti.dag_id
        assert callback_request.ti.task_id == ti.task_id
        assert callback_request.ti.run_id == ti.run_id
        assert callback_request.ti.map_index == ti.map_index

        # Verify context_from_server is passed
        assert callback_request.context_from_server is not None
        assert callback_request.context_from_server.dag_run.logical_date == ti.dag_run.logical_date
        assert callback_request.context_from_server.max_tries == ti.max_tries

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_task_instance_heartbeat_timeout_message(self, session, create_dagrun):
        """
        Check that the task instance heartbeat timeout message comes out as expected
        """
        dagfile = EXAMPLE_STANDARD_DAGS_FOLDER / "example_branch_operator.py"
        dagbag = DagBag(dagfile)
        dag = dagbag.get_dag("example_branch_operator")
        scheduler_dag = sync_dag_to_db(dag, session=session)
        session.execute(delete(Job))

        data_interval = infer_automated_data_interval(scheduler_dag.timetable, DEFAULT_LOGICAL_DATE)
        dag_run = create_dagrun(
            scheduler_dag,
            logical_date=DEFAULT_DATE,
            run_type=DagRunType.SCHEDULED,
            data_interval=data_interval,
        )

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[MockExecutor()])

        # We will provision 2 tasks so we can check we only find task instance heartbeat timeouts from this scheduler
        tasks_to_setup = ["branching", "run_this_first"]
        dag_version = DagVersion.get_latest_version(dag.dag_id)
        for task_id in tasks_to_setup:
            task = dag.get_task(task_id=task_id)
            ti = create_task_instance(
                task,
                run_id=dag_run.run_id,
                state=State.RUNNING,
                dag_version_id=dag_version.id,
            )
            ti.queued_by_job_id = 999

            session.add(ti)
            session.flush()

        assert task.task_id == "run_this_first"  # Make sure we have the task/ti we expect

        ti.queued_by_job_id = scheduler_job.id
        session.flush()

        task_instance_heartbeat_timeout_message = (
            self.job_runner._generate_task_instance_heartbeat_timeout_message_details(ti)
        )
        assert task_instance_heartbeat_timeout_message == {
            "DAG Id": "example_branch_operator",
            "Task Id": "run_this_first",
            "Run Id": "scheduled__2016-01-01T00:00:00+00:00",
        }

        ti.hostname = "10.10.10.10"
        ti.map_index = 2
        ti.external_executor_id = "abcdefg"

        task_instance_heartbeat_timeout_message = (
            self.job_runner._generate_task_instance_heartbeat_timeout_message_details(ti)
        )
        assert task_instance_heartbeat_timeout_message == {
            "DAG Id": "example_branch_operator",
            "Task Id": "run_this_first",
            "Run Id": "scheduled__2016-01-01T00:00:00+00:00",
            "Hostname": "10.10.10.10",
            "Map Index": 2,
            "External Executor Id": "abcdefg",
        }

    def test_heartbeat_timeout_message_details_show_the_map_index_of_a_mapped_task(self, dag_maker, session):
        with dag_maker("heartbeat_mapped", serialized=True):
            PythonOperator.partial(task_id="mapped", python_callable=list).expand(op_kwargs=[{}, {}])
        ti = next(ti for ti in dag_maker.create_dagrun().task_instances if ti.region_index == 1)

        details = SchedulerJobRunner._generate_task_instance_heartbeat_timeout_message_details(ti)

        assert details["Map Index"] == 1
        assert "Region Id" not in details

    @pytest.mark.parametrize("warm", [False, True], ids=["cold_dag_bag", "warm_dag_bag"])
    def test_heartbeat_timeout_purge_names_a_mapped_task_by_its_map_index(
        self, dag_maker, session, mocker, warm
    ):
        with dag_maker("heartbeat_mapped_purge", serialized=True):
            PythonOperator.partial(task_id="mapped", python_callable=list).expand(
                op_kwargs=[{} for _ in range(5)]
            )
        tis = list(dag_maker.create_dagrun().task_instances)
        for ti in tis:
            ti.state = TaskInstanceState.RUNNING
        ids = [ti.id for ti in tis]
        version_id = tis[0].dag_version_id
        session.commit()
        session.expunge_all()
        job_runner = SchedulerJobRunner(Job(), executors=[MockExecutor()])
        mocker.patch.object(job_runner, "_try_to_load_executor", autospec=True, return_value=None)
        handle_failure = mocker.patch.object(TaskInstance, "handle_failure", autospec=True)
        job_runner.scheduler_dag_bag._dags.clear()
        if warm:
            job_runner.scheduler_dag_bag.get_dag(version_id, session=session)
            session.expunge_all()
        heartbeat_tis = [session.get(TaskInstance, ti_id) for ti_id in ids]

        with capture_orm_selects("serialized_dag") as dag_selects:
            job_runner._purge_task_instances_without_heartbeats(heartbeat_tis, session=session)

        errors = [call.kwargs["error"] for call in handle_failure.call_args_list]
        assert {int(e.split("'Map Index': ")[1].split(",")[0].rstrip("}")) for e in errors} == set(range(5))
        assert all("Region Id" not in error for error in errors)
        # Naming the tasks must not load the Dag again for each instance of the run.
        assert len(dag_selects) <= (0 if warm else 1)

    @conf_vars({("scheduler", "use_job_schedule"): "False"})
    def run_scheduler_until_dagrun_terminal(self):
        """
        Run a scheduler until any dag run reaches a terminal state, or the scheduler becomes "idle".

        This needs a DagRun to be pre-created (it can be in running or queued state) as no more will be
        created as we turn off creating new DagRuns via setting USE_JOB_SCHEDULE to false

        Note: This doesn't currently account for tasks that go into retry -- the scheduler would be detected
        as idle in that circumstance
        """

        # Spy on _do_scheduling and _process_executor_events so we can notice
        # if nothing happened, and abort early! If there is nothing
        # to schedule and no events, it means we have stalled.
        def spy_on_return(orig, result):
            def spy(*args, **kwargs):
                ret = orig(*args, **kwargs)
                result.append(ret)
                return ret

            return spy

        num_queued_tis: deque[int] = deque([], 3)
        num_finished_events: deque[int] = deque([], 3)

        do_scheduling_spy = mock.patch.object(
            self.job_runner,
            "_do_scheduling",
            side_effect=spy_on_return(self.job_runner._do_scheduling, num_queued_tis),
        )
        executor_events_spy = mock.patch.object(
            self.job_runner,
            "_process_executor_events",
            side_effect=spy_on_return(self.job_runner._process_executor_events, num_finished_events),
        )

        orig_set_state = DagRun.set_state

        def watch_set_state(dr: DagRun, state, **kwargs):
            if state in (DagRunState.SUCCESS, DagRunState.FAILED):
                # Stop the scheduler
                self.job_runner.num_runs = 1  # type: ignore[union-attr]
            orig_set_state(dr, state, **kwargs)

        def watch_heartbeat(*args, **kwargs):
            if len(num_queued_tis) < 3 or len(num_finished_events) < 3:
                return
            queued_any_tis = any(val > 0 for val in num_queued_tis)
            finished_any_events = any(val > 0 for val in num_finished_events)
            assert queued_any_tis or finished_any_events, (
                "Scheduler has stalled without setting the DagRun state!"
            )

        set_state_spy = mock.patch.object(DagRun, "set_state", new=watch_set_state)
        heartbeat_spy = mock.patch.object(self.job_runner.job, "heartbeat", new=watch_heartbeat)

        # with heartbeat_spy, set_state_spy, do_scheduling_spy, executor_events_spy:
        with heartbeat_spy, set_state_spy, do_scheduling_spy, executor_events_spy:
            run_job(self.job_runner.job, execute_callable=self.job_runner._execute)

    @pytest.mark.long_running
    @pytest.mark.parametrize("dag_id", ["test_mapped_classic", "test_mapped_taskflow"])
    def test_mapped_dag(self, dag_id, session, testing_dag_bundle):
        """End-to-end test of a simple mapped dag"""

        dagbag = DagBag(dag_folder=TEST_DAGS_FOLDER)
        sync_bag_to_db(dagbag, "testing", None)
        dagbag.process_file(str(TEST_DAGS_FOLDER / f"{dag_id}.py"))
        dag = dagbag.get_dag(dag_id)
        assert dag
        logical_date = timezone.coerce_datetime(timezone.utcnow() - datetime.timedelta(days=2))
        data_interval = infer_automated_data_interval(dag.timetable, logical_date)

        dr = dag.create_dagrun(
            run_id=f"{dag_id}_1",
            run_type=DagRunType.MANUAL,
            start_date=timezone.utcnow(),
            state=State.RUNNING,
            session=session,
            logical_date=logical_date,
            data_interval=data_interval,
            run_after=data_interval,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        executor = LocalExecutor()

        job = Job()
        self.job_runner = SchedulerJobRunner(job=job, executors=[executor])
        self.run_scheduler_until_dagrun_terminal()

        dr.refresh_from_db(session)
        assert dr.state == DagRunState.SUCCESS

    def test_should_mark_empty_task_as_success(self, testing_dag_bundle):
        dag_file = Path(__file__).parents[1] / "dags/test_only_empty_tasks.py"

        # Write DAGs to dag and serialized_dag table
        dagbag = DagBag(dag_folder=dag_file)
        sync_bag_to_db(dagbag, "testing", None)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        # Create DagRun
        session = settings.Session()
        orm_dag = session.get(DagModel, "test_only_empty_tasks")
        self.job_runner._create_dag_runs([orm_dag], session)

        drs = DagRun.find(dag_id="test_only_empty_tasks", session=session)
        assert len(drs) == 1
        dr = drs[0]

        # Schedule TaskInstances
        self.job_runner._schedule_dag_run(dr, session)
        session.expunge_all()
        with create_session() as session:
            tis = session.scalars(select(TaskInstance)).all()

        dags = [entry.dag for entry in self.job_runner.scheduler_dag_bag._dags.values()]
        assert [dag.dag_id for dag in dags] == ["test_only_empty_tasks"]
        assert len(tis) == 6
        assert {
            ("test_task_a", "success"),
            ("test_task_b", None),
            ("test_task_c", "success"),
            ("test_task_on_execute", "scheduled"),
            ("test_task_on_success", "scheduled"),
            ("test_task_outlets", "scheduled"),
        } == {(ti.task_id, ti.state) for ti in tis}
        for state, start_date, end_date, duration in [
            (ti.state, ti.start_date, ti.end_date, ti.duration) for ti in tis
        ]:
            if state == "success":
                assert start_date is not None
                assert end_date is not None
                assert duration == 0.0
            else:
                assert start_date is None
                assert end_date is None
                assert duration is None

        self.job_runner._schedule_dag_run(dr, session)
        session.expunge_all()
        with create_session() as session:
            tis = session.scalars(select(TaskInstance)).all()

        assert len(tis) == 6
        assert {
            ("test_task_a", "success"),
            ("test_task_b", "success"),
            ("test_task_c", "success"),
            ("test_task_on_execute", "scheduled"),
            ("test_task_on_success", "scheduled"),
            ("test_task_outlets", "scheduled"),
        } == {(ti.task_id, ti.state) for ti in tis}
        for state, start_date, end_date, duration in [
            (ti.state, ti.start_date, ti.end_date, ti.duration) for ti in tis
        ]:
            if state == "success":
                assert start_date is not None
                assert end_date is not None
                assert duration == 0.0
            else:
                assert start_date is None
                assert end_date is None
                assert duration is None

    @pytest.mark.need_serialized_dag
    def test_catchup_works_correctly(self, dag_maker, testing_dag_bundle):
        """Test that catchup works correctly"""
        session = settings.Session()
        with dag_maker(
            dag_id="test_catchup_schedule_dag",
            schedule=timedelta(days=1),
            start_date=DEFAULT_DATE,
            catchup=True,
            max_active_runs=1,
            session=session,
        ) as dag:
            EmptyOperator(task_id="dummy")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._create_dag_runs([dag_maker.dag_model], session)
        self.job_runner._start_queued_dagruns(session)
        # first dagrun logical date is DEFAULT_DATE 2016-01-01T00:00:00+00:00
        dr = DagRun.find(logical_date=DEFAULT_DATE, session=session)[0]
        ti = dr.get_task_instance(task_id="dummy")
        ti.state = State.SUCCESS
        session.merge(ti)
        session.flush()

        self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        # Run the second time so _update_dag_next_dagrun will run
        self.job_runner._schedule_dag_run(dr, session)
        session.flush()

        dag_maker.dag.catchup = False
        dag = sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
        assert not dag.catchup

        dm = DagModel.get_dagmodel(dag.dag_id)
        self.job_runner._create_dag_runs([dm], session)

        # Check catchup worked correctly by ensuring logical_date is quite new
        # Our dag is a daily dag
        assert (
            session.scalar(
                select(DagRun.logical_date).where(
                    DagRun.logical_date != DEFAULT_DATE
                )  # exclude the first run
            )
        ) > (timezone.utcnow() - timedelta(days=2))

    def test_update_dagrun_state_for_paused_dag(self, dag_maker, session):
        """Test that _update_dagrun_state_for_paused_dag puts DagRuns in terminal states"""
        with dag_maker("testdag") as dag:
            EmptyOperator(task_id="task1")

        scheduled_run = dag_maker.create_dagrun(
            logical_date=datetime.datetime(2022, 1, 1),
            run_type=DagRunType.SCHEDULED,
        )
        scheduled_run.last_scheduling_decision = datetime.datetime.now(timezone.utc) - timedelta(minutes=1)
        ti = scheduled_run.get_task_instances(session=session)[0]
        ti.set_state(TaskInstanceState.RUNNING)
        dm = DagModel.get_dagmodel(dag.dag_id, session=session)
        dm.is_paused = True
        session.flush()

        assert scheduled_run.state == State.RUNNING

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._update_dag_run_state_for_paused_dags(session=session)
        session.flush()

        # TI still running, DagRun left in running
        (scheduled_run,) = DagRun.find(dag_id=dag.dag_id, run_type=DagRunType.SCHEDULED, session=session)
        assert scheduled_run.state == State.RUNNING
        prior_last_scheduling_decision = scheduled_run.last_scheduling_decision

        # Make sure we don't constantly try dagruns over and over
        self.job_runner._update_dag_run_state_for_paused_dags(session=session)
        (scheduled_run,) = DagRun.find(dag_id=dag.dag_id, run_type=DagRunType.SCHEDULED, session=session)
        assert scheduled_run.state == State.RUNNING
        # last_scheduling_decision is bumped by update_state, so check that to determine if we tried again
        assert prior_last_scheduling_decision == scheduled_run.last_scheduling_decision

        # Once the TI is in a terminal state though, DagRun goes to success
        ti.set_state(TaskInstanceState.SUCCESS, session=session)

        self.job_runner._update_dag_run_state_for_paused_dags(session=session)
        (scheduled_run,) = DagRun.find(dag_id=dag.dag_id, run_type=DagRunType.SCHEDULED, session=session)
        assert scheduled_run.state == State.SUCCESS

    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_update_dagrun_state_for_paused_dag_survives_failed_flush(self, dag_maker, session, caplog):
        """A failed flush, as when a concurrent clear re-keys a task instance, must not escape the sweep."""
        with dag_maker("testdag") as dag:
            EmptyOperator(task_id="task1")

        scheduled_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        scheduled_run.last_scheduling_decision = DEFAULT_DATE - timedelta(minutes=1)
        scheduled_run.get_task_instances(session=session)[0].set_state(
            TaskInstanceState.RUNNING, session=session
        )
        DagModel.get_dagmodel(dag.dag_id, session=session).is_paused = True
        session.commit()
        run_id = scheduled_run.id

        def update_state_after_concurrent_clear(dag_run, *, session, execute_callbacks=True):
            ti = dag_run.get_task_instances(session=session)[0]
            # What a clear committing between the sweep's read and its flush leaves behind:
            # prepare_db_for_next_try gives the row a new primary key.
            table = TaskInstance.__table__
            session.execute(update(table).where(table.c.id == ti.id).values(id=uuid4()))
            ti.state = TaskInstanceState.UPSTREAM_FAILED
            session.flush()
            return [], None

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        # No session is passed, so @provide_session commits on return, as it does on the scheduler's timer.
        with (
            mock.patch.object(DagRun, "update_state", update_state_after_concurrent_clear),
            caplog.at_level(logging.ERROR, logger="airflow.jobs.scheduler_job_runner"),
        ):
            self.job_runner._update_dag_run_state_for_paused_dags()

        assert {
            "event": re.compile("^Failed to update dag run state for paused dags"),
            "log_level": "error",
        } in caplog
        assert session.scalar(select(DagRun.state).where(DagRun.id == run_id)) == DagRunState.RUNNING

    def test_update_dagrun_state_for_paused_dag_not_for_backfill(self, dag_maker, session):
        """Test that the _update_dagrun_state_for_paused_dag does not affect backfilled dagruns"""
        with dag_maker("testdag") as dag:
            EmptyOperator(task_id="task1")

        # Backfill run
        backfill_run = dag_maker.create_dagrun(run_type=DagRunType.BACKFILL_JOB)
        backfill_run.last_scheduling_decision = datetime.datetime.now(timezone.utc) - timedelta(minutes=1)
        ti = backfill_run.get_task_instances(session=session)[0]
        ti.set_state(TaskInstanceState.SUCCESS, session=session)
        dm = DagModel.get_dagmodel(dag.dag_id, session=session)
        dm.is_paused = True
        session.flush()

        assert backfill_run.state == State.RUNNING

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        self.job_runner._update_dag_run_state_for_paused_dags(session=session)
        session.flush()

        (backfill_run,) = DagRun.find(dag_id=dag.dag_id, run_type=DagRunType.BACKFILL_JOB, session=session)
        assert backfill_run.state == State.SUCCESS

    def test_finalize_draining_dag_after_active_runs_finish(self, dag_maker, session):
        with dag_maker("test_finalize_draining_dag") as dag:
            EmptyOperator(task_id="task")

        dag_run = dag_maker.create_dagrun(run_type=DagRunType.SCHEDULED)
        dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        dag_model.set_scheduling_state(DagSchedulingState.DRAINING)
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        self.job_runner._finalize_draining_dags(session=session)

        assert dag_model.scheduling_state == DagSchedulingState.DRAINING

        dag_run.state = DagRunState.SUCCESS
        session.flush()
        self.job_runner._finalize_draining_dags(session=session)

        assert dag_model.scheduling_state == DagSchedulingState.PAUSED
        session.flush()
        assert (
            session.scalar(
                select(func.count())
                .select_from(Log)
                .where(
                    Log.dag_id == dag.dag_id,
                    Log.event == "drain_completed",
                )
            )
            == 1
        )

    def test_finalize_draining_dag_waits_for_backfill_initialization(self, dag_maker, session):
        with dag_maker("test_finalize_draining_dag_with_backfill", schedule="@daily") as dag:
            EmptyOperator(task_id="task")

        dag_model = DagModel.get_dagmodel(dag.dag_id, session=session)
        dag_model.set_scheduling_state(DagSchedulingState.DRAINING)
        backfill = Backfill(
            dag_id=dag.dag_id,
            from_date=pendulum.parse("2021-01-01"),
            to_date=pendulum.parse("2021-01-02"),
            max_active_runs=1,
            dag_run_conf={},
            reprocess_behavior=ReprocessBehavior.NONE,
        )
        session.add(backfill)
        session.flush()

        self.job_runner = SchedulerJobRunner(job=Job(), executors=[self.null_exec])
        self.job_runner._finalize_draining_dags(session=session)

        assert dag_model.scheduling_state == DagSchedulingState.DRAINING

        dag_run = dag_maker.create_dagrun(run_type=DagRunType.BACKFILL_JOB)
        dag_run.backfill_id = backfill.id
        session.add(
            BackfillDagRun(
                backfill_id=backfill.id,
                dag_run_id=dag_run.id,
                logical_date=dag_run.logical_date,
                sort_ordinal=1,
            )
        )
        session.flush()
        self.job_runner._finalize_draining_dags(session=session)

        assert dag_model.scheduling_state == DagSchedulingState.DRAINING

        dag_run.state = DagRunState.SUCCESS
        session.flush()
        self.job_runner._finalize_draining_dags(session=session)

        assert dag_model.scheduling_state == DagSchedulingState.PAUSED

    @staticmethod
    def _find_assets_activation(session) -> tuple[list[AssetModel], list[AssetModel]]:
        assets = session.execute(
            select(AssetModel, AssetActive)
            .outerjoin(
                AssetActive,
                (AssetModel.name == AssetActive.name) & (AssetModel.uri == AssetActive.uri),
            )
            .order_by(AssetModel.uri)
        ).all()
        return [a for a, v in assets if not v], [a for a, v in assets if v]

    def test_asset_orphaning(self, dag_maker, session):
        self.job_runner = SchedulerJobRunner(job=Job())

        asset1 = Asset(uri="test://asset_1", name="test_asset_1", group="test_group")
        asset2 = Asset(uri="test://asset_2", name="test_asset_2", group="test_group")
        asset3 = Asset(uri="test://asset_3", name="test_asset_3", group="test_group")
        asset4 = Asset(uri="test://asset_4", name="test_asset_4", group="test_group")
        asset5 = Asset(uri="test://asset_5", name="test_asset_5", group="test_group")
        asset6 = Asset(uri="test://asset_5", name="test_asset_5", group="test_group")

        with dag_maker(dag_id="assets-1", schedule=[asset1, asset2], session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=[asset3, asset4], inlets=[asset6])

        # asset5 is not registered (since it's not used anywhere).
        orphaned, active = self._find_assets_activation(session)
        assert active == [asset1, asset2, asset3, asset4, asset6]
        assert orphaned == []

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        assert active == [asset1, asset2, asset3, asset4, asset6]
        assert orphaned == []

        # Now remove 2 asset references and add asset5.
        with dag_maker(dag_id="assets-1", schedule=[asset1], session=session):
            BashOperator(task_id="task", bash_command="echo 1", outlets=[asset3, asset5])

        # The DAG parser finds asset5.
        orphaned, active = self._find_assets_activation(session)
        assert active == [asset1, asset2, asset3, asset4, asset5]
        assert orphaned == []

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        # Now we get the updated result.
        orphaned, active = self._find_assets_activation(session)
        assert active == [asset1, asset3, asset5]
        assert orphaned == [asset2, asset4]

    def test_asset_orphaning_keeps_alias_materialized_asset_active(self, session):
        """An asset linked only through an ``AssetAlias`` association must stay active, not orphaned.

        Reproduces #58058: a task with an ``AssetAlias`` outlet materializes a concrete asset at
        runtime (via ``Metadata``). It has no schedule/outlet/inlet reference — only the alias
        association — so the orphanage pass used to treat it as orphaned, leaving it out of the
        Assets tab despite having events and a live alias.
        """
        self.job_runner = SchedulerJobRunner(job=Job())

        asset = AssetModel(uri="test://alias_materialized", name="alias_materialized_asset", group="asset")
        alias = AssetAliasModel(name="materializing_alias", group="asset")
        asset.aliases.append(alias)
        session.add_all([asset, alias])
        session.flush()

        # Referenced only via the alias association, so inactive before the pass.
        orphaned, active = self._find_assets_activation(session)
        assert asset in orphaned
        assert asset not in active

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        # The alias association now counts as a reference, so the asset is activated.
        orphaned, active = self._find_assets_activation(session)
        assert asset in active
        assert asset not in orphaned

    def test_asset_orphaning_asset_referenced_from_every_table(self, dag_maker, session):
        self.job_runner = SchedulerJobRunner(job=Job())

        shared = Asset(uri="test://shared", name="shared", group="test_group")
        dropped = Asset(uri="test://dropped", name="dropped", group="test_group")
        schedule_only = Asset(uri="test://schedule_only", name="schedule_only", group="test_group")
        outlet_only = Asset(uri="test://outlet_only", name="outlet_only", group="test_group")
        inlet_only = Asset(uri="test://inlet_only", name="inlet_only", group="test_group")

        for i in range(3):
            with dag_maker(dag_id=f"consumer-{i}", schedule=[shared], session=session):
                BashOperator(task_id="task", bash_command="echo 1")
        with dag_maker(dag_id="schedule-only", schedule=[schedule_only], session=session):
            BashOperator(task_id="task", bash_command="echo 1")
        with dag_maker(dag_id="producer", schedule=None, session=session):
            for i in range(3):
                BashOperator(task_id=f"produce-{i}", bash_command="echo 1", outlets=[shared, dropped])
                BashOperator(task_id=f"read-{i}", bash_command="echo 1", inlets=[shared])
            BashOperator(task_id="outlet-only", bash_command="echo 1", outlets=[outlet_only])
            BashOperator(task_id="inlet-only", bash_command="echo 1", inlets=[inlet_only])

        # Attach aliases: one to ``shared`` and one to an asset with no other reference.
        alias_only = AssetModel(uri="test://alias_only", name="alias_only", group="test_group")
        alias_only.aliases.append(AssetAliasModel(name="alias_for_alias_only", group="asset"))
        shared_model = session.scalar(select(AssetModel).where(AssetModel.name == "shared"))
        shared_model.aliases.append(AssetAliasModel(name="alias_for_shared", group="asset"))
        session.add(alias_only)
        session.flush()

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()
        orphaned, active = self._find_assets_activation(session)
        assert {a.name for a in active} == {
            "shared",
            "dropped",
            "schedule_only",
            "outlet_only",
            "inlet_only",
            "alias_only",
        }
        assert orphaned == []

        with dag_maker(dag_id="producer", schedule=None, session=session):
            for i in range(3):
                BashOperator(task_id=f"produce-{i}", bash_command="echo 1", outlets=[shared])
                BashOperator(task_id=f"read-{i}", bash_command="echo 1", inlets=[shared])
            BashOperator(task_id="outlet-only", bash_command="echo 1", outlets=[outlet_only])
            BashOperator(task_id="inlet-only", bash_command="echo 1", inlets=[inlet_only])

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()
        orphaned, active = self._find_assets_activation(session)
        assert {a.name for a in active} == {
            "shared",
            "schedule_only",
            "outlet_only",
            "inlet_only",
            "alias_only",
        }
        assert [a.name for a in orphaned] == ["dropped"]

    def test_asset_orphaning_ignore_orphaned_assets(self, dag_maker, session):
        self.job_runner = SchedulerJobRunner(job=Job())

        asset1 = Asset(uri="test://asset_1", name="test_asset_1", group="test_group")

        with dag_maker(dag_id="assets-1", schedule=[asset1], session=session):
            BashOperator(task_id="task", bash_command="echo 1")

        orphaned, active = self._find_assets_activation(session)
        assert active == [asset1]
        assert orphaned == []

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        # now remove asset1 reference
        with dag_maker(dag_id="assets-1", schedule=None, session=session):
            BashOperator(task_id="task", bash_command="echo 1")

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        orphaned, active = self._find_assets_activation(session)
        assert active == []
        assert orphaned == [asset1]
        updated_at_timestamps = [asset.updated_at for asset in orphaned]

        # when rerunning we should ignore the already orphaned assets and thus the updated_at timestamp
        # should remain the same
        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        orphaned, active = self._find_assets_activation(session)
        assert active == []
        assert orphaned == [asset1]
        assert [asset.updated_at for asset in orphaned] == updated_at_timestamps

    def test_asset_orphaning_delete_has_no_cte(self, dag_maker, session):
        """MySQL-compatible backends such as Vitess reject a WITH clause in a DELETE statement."""
        self.job_runner = SchedulerJobRunner(job=Job())

        asset1 = Asset(uri="test://asset_1", name="test_asset_1", group="test_group")

        with dag_maker(dag_id="assets-1", schedule=[asset1], session=session):
            BashOperator(task_id="task", bash_command="echo 1")

        self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        with dag_maker(dag_id="assets-1", schedule=None, session=session):
            BashOperator(task_id="task", bash_command="echo 1")

        with mock.patch.object(
            session, "execute", autospec=True, side_effect=session.execute
        ) as mock_execute:
            self.job_runner._update_asset_orphanage(session=session)
        session.flush()

        asset_active_deletes = [
            call.args[0]
            for call in mock_execute.call_args_list
            if isinstance(call.args[0], Delete) and call.args[0].table == AssetActive.__table__
        ]
        assert len(asset_active_deletes) == 1
        assert "WITH" not in str(asset_active_deletes[0].compile(dialect=mysql.dialect()))

        orphaned, active = self._find_assets_activation(session)
        assert active == []
        assert orphaned == [asset1]

    @pytest.mark.parametrize(
        ("paused", "stale", "expected_classpath"),
        [
            pytest.param(
                False,
                False,
                "airflow.providers.standard.triggers.file.FileDeleteTrigger",
                id="active",
            ),
            pytest.param(False, True, None, id="stale"),
            pytest.param(True, False, None, id="paused"),
            pytest.param(True, False, None, id="stale-paused"),
        ],
    )
    @pytest.mark.need_serialized_dag(False)
    def test_delete_unreferenced_triggers(self, dag_maker, session, paused, stale, expected_classpath):
        trigger = FileDeleteTrigger(mock.Mock())
        classpath = "airflow.providers.standard.triggers.file.FileDeleteTrigger"

        self.job_runner = SchedulerJobRunner(job=Job())

        asset1 = Asset(name="test_asset_1", watchers=[AssetWatcher(name="test", trigger=trigger)])
        with dag_maker(dag_id="dag", schedule=[asset1], session=session) as dag:
            EmptyOperator(task_id="task")
        dags = {"dag": LazyDeserializedDAG.from_dag(dag)}

        def _update_references() -> None:
            asset_op = AssetModelOperation.collect(dags)
            orm_assets = asset_op.sync_assets(session=session)
            session.flush()
            asset_op.add_dag_asset_references(orm_dags, orm_assets, session=session)
            asset_op.activate_assets_if_possible(orm_assets.values(), session=session)
            asset_op.add_asset_trigger_references(orm_assets, session=session)
            session.flush()

        # Initial setup.
        orm_dags = DagModelOperation({"dag": dag}, "testing", None).add_dags(session=session)
        _update_references()
        assert session.scalars(select(Trigger.classpath)).one() == classpath

        # Simulate dag state change.
        orm_dags["dag"].is_paused = paused
        orm_dags["dag"].is_stale = stale
        _update_references()
        assert session.scalars(select(Trigger.classpath)).one() == classpath

        # Unreferenced trigger should be removed.
        self.job_runner._remove_unreferenced_triggers(session=session)
        assert session.scalars(select(Trigger.classpath)).one_or_none() == expected_classpath

    @pytest.mark.parametrize("dag_removal", ["stale", "deleted"])
    def test_asset_orphaning_removes_watchers_of_removed_dag(self, session, testing_dag_bundle, dag_removal):
        """A watcher goes once its Dag file is gone, although no parse syncs its asset any more."""
        self.job_runner = SchedulerJobRunner(job=Job())
        asset = Asset(
            name="watched",
            watchers=[AssetWatcher(name="watcher", trigger=FileDeleteTrigger(filepath="/tmp/watched"))],
        )
        sync_dag_to_db(DAG(dag_id="consumer", start_date=DEFAULT_DATE, schedule=[asset]), session=session)
        assert session.scalars(select(AssetWatcherModel.name)).all() == ["watcher"]

        if dag_removal == "deleted":
            delete_dag("consumer", session=session)
        else:
            session.execute(update(DagModel).where(DagModel.dag_id == "consumer").values(is_stale=True))

        self.job_runner._update_asset_orphanage(session=session)
        self.job_runner._remove_unreferenced_triggers(session=session)

        assert session.scalars(select(AssetWatcherModel.name)).all() == []
        assert session.scalars(select(Trigger.id)).all() == []

    def test_asset_orphaning_keeps_watchers_of_dag_with_import_errors(self, session, testing_dag_bundle):
        """A Dag whose file fails to import comes back on the next good parse, so its paused watcher stays."""
        self.job_runner = SchedulerJobRunner(job=Job())
        asset = Asset(
            name="watched",
            watchers=[AssetWatcher(name="watcher", trigger=FileDeleteTrigger(filepath="/tmp/watched"))],
        )
        sync_dag_to_db(DAG(dag_id="consumer", start_date=DEFAULT_DATE, schedule=[asset]), session=session)
        session.execute(update(AssetWatcherModel).values(is_paused=True))
        trigger_ids = session.scalars(select(Trigger.id)).all()
        # What the Dag processor does when the Dag's file has an import error.
        session.execute(
            update(DagModel)
            .where(DagModel.dag_id == "consumer")
            .values(is_stale=True, has_import_errors=True)
        )

        self.job_runner._update_asset_orphanage(session=session)
        self.job_runner._remove_unreferenced_triggers(session=session)

        assert session.execute(select(AssetWatcherModel.name, AssetWatcherModel.is_paused)).all() == [
            ("watcher", True)
        ]
        assert session.scalars(select(Trigger.id)).all() == trigger_ids

    def test_asset_orphaning_keeps_watchers_of_remaining_dag(self, session, testing_dag_bundle):
        """Removing one of the Dags scheduled on an asset leaves the asset's watcher to the others."""
        self.job_runner = SchedulerJobRunner(job=Job())
        asset = Asset(
            name="watched",
            watchers=[AssetWatcher(name="watcher", trigger=FileDeleteTrigger(filepath="/tmp/watched"))],
        )
        for dag_id in ("removed", "remaining"):
            sync_dag_to_db(DAG(dag_id=dag_id, start_date=DEFAULT_DATE, schedule=[asset]), session=session)
        trigger_ids = session.scalars(select(Trigger.id)).all()
        assert len(trigger_ids) == 1

        delete_dag("removed", session=session)
        self.job_runner._update_asset_orphanage(session=session)
        self.job_runner._remove_unreferenced_triggers(session=session)

        assert session.scalars(select(AssetWatcherModel.name)).all() == ["watcher"]
        assert session.scalars(select(Trigger.id)).all() == trigger_ids

    @pytest.mark.need_serialized_dag(False)
    def test_delete_unreferenced_triggers_with_null_trigger_id_ti(self, dag_maker, session):
        """Unreferenced triggers are deleted even when other TIs have ``trigger_id IS NULL``."""
        self.job_runner = SchedulerJobRunner(job=Job())

        with dag_maker(dag_id="dag", session=session):
            EmptyOperator(task_id="task")
        dag_maker.create_dagrun()

        unreferenced = Trigger(
            classpath="airflow.providers.standard.triggers.file.FileDeleteTrigger", kwargs={}
        )
        session.add(unreferenced)
        session.flush()

        self.job_runner._remove_unreferenced_triggers(session=session)
        assert session.scalar(select(func.count()).select_from(Trigger)) == 0

    @patch("airflow.serialization.serialized_objects.SerializedDAG.create_dagrun")
    def test_misconfigured_dags_doesnt_crash_scheduler(self, mock_create, session, dag_maker, caplog):
        """Test that if dagrun creation throws an exception, the scheduler doesn't crash"""
        mock_create.side_effect = [ValueError("something bad")]
        with dag_maker("testdag1", serialized=True):
            BashOperator(task_id="task", bash_command="echo 1")

        dm1 = dag_maker.dag_model
        session.add(dm1)
        session.flush()

        scheduler_job = Job()
        job_runner = SchedulerJobRunner(job=scheduler_job)
        # In the dagmodel list, the first dag should fail, but the second one should succeed
        job_runner._create_dag_runs([dm1], session)
        assert "Failed creating DagRun" in caplog.text

    def test_activate_referenced_assets_no_in_check_inside_query(self, session, testing_dag_bundle):
        dag_id1 = "test_asset_dag1"
        asset1_name = "asset1"
        asset_extra = {"foo": "bar"}

        asset1 = Asset(name=asset1_name, uri="s3://bucket/key/1", extra=asset_extra)
        dag1 = DAG(dag_id=dag_id1, start_date=DEFAULT_DATE, schedule=[asset1])
        sync_dag_to_db(dag1, session=session)

        @contextmanager
        def assert_no_in_clause(session):
            from sqlalchemy import event

            def fail_on_in_clause_found(execute_statement):
                if " IN " in str(execute_statement).upper():
                    execute_statement = str(execute_statement).upper()
                    pytest.fail(
                        f"Query contains IN clause which was removed in PR #62114, query: {execute_statement}"
                    )

            event.listen(session, "do_orm_execute", fail_on_in_clause_found)
            try:
                yield
            finally:
                event.remove(session, "do_orm_execute", fail_on_in_clause_found)

        asset_models = select(AssetModel).cte()

        with assert_no_in_clause(session):
            SchedulerJobRunner._activate_referenced_assets(asset_models, session=session)

    def test_activate_referenced_assets_with_no_existing_warning(self, session, testing_dag_bundle):
        dag_warnings = session.scalars(select(DagWarning)).all()
        assert dag_warnings == []

        dag_id1 = "test_asset_dag1"
        asset1_name = "asset1"
        asset_extra = {"foo": "bar"}

        asset1 = Asset(name=asset1_name, uri="s3://bucket/key/1", extra=asset_extra)
        asset1_1 = Asset(name=asset1_name, uri="it's duplicate", extra=asset_extra)
        asset1_2 = Asset(name="it's also a duplicate", uri="s3://bucket/key/1", extra=asset_extra)
        dag1 = DAG(dag_id=dag_id1, start_date=DEFAULT_DATE, schedule=[asset1, asset1_1, asset1_2])
        sync_dag_to_db(dag1, session=session)

        asset_models = select(AssetModel).cte()
        assert len(session.execute(select(asset_models)).all()) == 3

        SchedulerJobRunner._activate_referenced_assets(asset_models, session=session)
        session.flush()

        dag_warning = session.scalar(
            select(DagWarning).where(
                DagWarning.dag_id == dag_id1, DagWarning.warning_type == "asset conflict"
            )
        )
        assert dag_warning.message == (
            'Cannot activate asset Asset(name="asset1", uri="it\'s duplica'
            'te", group="asset"); name is already associated to \'s3://buck'
            "et/key/1'\nCannot activate asset Asset(name=\"it's also a dup"
            'licate", uri="s3://bucket/key/1", group="asset"); uri is alrea'
            "dy associated to 'asset1'"
        )

    def test_activate_referenced_assets_with_existing_warnings(self, session, testing_dag_bundle):
        dag_ids = [f"test_asset_dag{i}" for i in range(1, 4)]
        asset1_name = "asset1"
        asset_extra = {"foo": "bar"}

        asset1 = Asset(name=asset1_name, uri="s3://bucket/key/1", extra=asset_extra)
        asset1_1 = Asset(name=asset1_name, uri="it's duplicate", extra=asset_extra)
        asset1_2 = Asset(name=asset1_name, uri="it's duplicate 2", extra=asset_extra)
        dag1 = DAG(dag_id=dag_ids[0], start_date=DEFAULT_DATE, schedule=[asset1, asset1_1])
        dag2 = DAG(dag_id=dag_ids[1], start_date=DEFAULT_DATE)
        dag3 = DAG(dag_id=dag_ids[2], start_date=DEFAULT_DATE, schedule=[asset1_2])

        sync_dags_to_db([dag1, dag2, dag3], session=session)
        session.add_all(
            DagWarning(dag_id=dag_id, warning_type="asset conflict", message="will not exist")
            for dag_id in dag_ids
        )
        session.flush()

        asset_models = select(AssetModel).cte()

        SchedulerJobRunner._activate_referenced_assets(asset_models, session=session)
        session.flush()

        dag_warning = session.scalar(
            select(DagWarning).where(
                DagWarning.dag_id == dag_ids[0], DagWarning.warning_type == "asset conflict"
            )
        )
        assert dag_warning.message == (
            'Cannot activate asset Asset(name="asset1", uri="it\'s duplicate", group="asset"); '
            "name is already associated to 's3://bucket/key/1'"
        )

        dag_warning = session.scalar(
            select(DagWarning).where(
                DagWarning.dag_id == dag_ids[1], DagWarning.warning_type == "asset conflict"
            )
        )
        assert dag_warning is None

        dag_warning = session.scalar(
            select(DagWarning).where(
                DagWarning.dag_id == dag_ids[2], DagWarning.warning_type == "asset conflict"
            )
        )
        assert dag_warning.message == (
            'Cannot activate asset Asset(name="asset1", uri="it\'s duplicate 2", group="asset"); '
            "name is already associated to 's3://bucket/key/1'"
        )

    def test_activate_referenced_assets_with_multiple_conflict_asset_in_one_dag(
        self, session, testing_dag_bundle
    ):
        dag_id = "test_asset_dag"
        asset1_name = "asset1"
        asset_extra = {"foo": "bar"}

        schedule = [Asset(name=asset1_name, uri="s3://bucket/key/1", extra=asset_extra)]
        schedule.extend(
            [Asset(name=asset1_name, uri=f"it's duplicate {i}", extra=asset_extra) for i in range(100)]
        )
        dag1 = DAG(dag_id=dag_id, start_date=DEFAULT_DATE, schedule=schedule)
        sync_dag_to_db(dag1, session=session)

        session.add(DagWarning(dag_id=dag_id, warning_type="asset conflict", message="will not exist"))
        session.flush()

        asset_models = select(AssetModel).cte()

        SchedulerJobRunner._activate_referenced_assets(asset_models, session=session)
        session.flush()

        dag_warning = session.scalar(
            select(DagWarning).where(DagWarning.dag_id == dag_id, DagWarning.warning_type == "asset conflict")
        )
        for i in range(100):
            assert f"it's duplicate {i}" in dag_warning.message

    def test_scheduler_passes_context_from_server_on_heartbeat_timeout(self, dag_maker, session):
        """Test that scheduler passes context_from_server when handling heartbeat timeouts."""
        with dag_maker(dag_id="test_dag", session=session):
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        # Create a task instance that appears to be running but hasn't heartbeat
        ti = dag_run.get_task_instance(task_id="test_task")
        ti.state = TaskInstanceState.RUNNING
        ti.queued_by_job_id = scheduler_job.id
        # Set last_heartbeat_at to a time that would trigger timeout
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)  # 10 minutes ago
        session.merge(ti)
        session.commit()

        # Run the heartbeat timeout check
        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        # Verify TaskCallbackRequest was created with context_from_server
        mock_executor.send_callback.assert_called_once()
        callback_request = mock_executor.send_callback.call_args[0][0]

        assert isinstance(callback_request, TaskCallbackRequest)
        assert callback_request.context_from_server is not None
        assert callback_request.context_from_server.dag_run.logical_date == dag_run.logical_date
        assert callback_request.context_from_server.max_tries == ti.max_tries

    def test_heartbeat_timeout_converges_ti_state_before_next_scan(self, dag_maker, session):
        """A heartbeat-timed-out TI should not be found again on the next scheduler scan."""
        with dag_maker(dag_id="test_heartbeat_timeout_dedupe", session=session):
            EmptyOperator(task_id="test_task", on_failure_callback=lambda context: None)

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="test_task")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.max_tries = 0
        ti.queued_by_job_id = scheduler_job.id
        ti.start_date = timezone.utcnow() - timedelta(seconds=900)
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(ti)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        session.expire_all()
        ti.refresh_from_db(session=session)
        assert ti.state != TaskInstanceState.RUNNING
        assert self.job_runner._find_task_instances_without_heartbeats(session=session) == []

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        self.job_runner.executor.callback_sink.send.assert_called_once()

    @pytest.mark.parametrize(
        ("retries", "callback_kind", "expected"),
        [
            (1, "retry", TaskInstanceState.UP_FOR_RETRY),
            (0, "failure", TaskInstanceState.FAILED),
        ],
    )
    def test_heartbeat_timeout_sets_callback_type_param(
        self, dag_maker, session, retries, callback_kind, expected
    ):
        """Heartbeat timeout should mark callback type based on retry eligibility."""
        with dag_maker(dag_id=f"heartbeat_timeout_{callback_kind}", session=session):
            if callback_kind == "retry":
                EmptyOperator(task_id="t1", retries=retries, on_retry_callback=lambda ctx: None)
            else:
                EmptyOperator(task_id="t1", retries=retries, on_failure_callback=lambda ctx: None)

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.max_tries = retries
        ti.queued_by_job_id = scheduler_job.id
        ti.start_date = timezone.utcnow() - timedelta(seconds=900)
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(ti)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        self.job_runner.executor.callback_sink.send.assert_called_once()
        request = self.job_runner.executor.callback_sink.send.call_args[0][0]
        assert isinstance(request, TaskCallbackRequest)
        assert request.task_callback_type == expected

        session.expire_all()
        ti.refresh_from_db(session=session)
        assert ti.state == State.FAILED
        if expected == TaskInstanceState.UP_FOR_RETRY:
            current = dag_run.get_task_instance(ti.task_id, session=session)
            assert current.id != ti.id
            assert current.state == expected

    @pytest.mark.parametrize(
        ("state", "retries", "try_number", "expected_callback_type", "expected_dispatched_callback"),
        [
            pytest.param(
                TaskInstanceState.RUNNING,
                0,
                1,
                TaskInstanceState.FAILED,
                "on_failure_callback",
                id="no_retries",
            ),
            pytest.param(
                TaskInstanceState.RUNNING,
                2,
                1,
                TaskInstanceState.UP_FOR_RETRY,
                "on_retry_callback",
                id="retries_available_first_attempt",
            ),
            pytest.param(
                TaskInstanceState.RUNNING,
                2,
                2,
                TaskInstanceState.UP_FOR_RETRY,
                "on_retry_callback",
                id="retries_available_mid_chain",
            ),
            pytest.param(
                TaskInstanceState.RUNNING,
                2,
                3,
                TaskInstanceState.FAILED,
                "on_failure_callback",
                id="retries_exhausted",
            ),
        ],
    )
    def test_heartbeat_timeout_sets_callback_type_by_retry_eligibility(
        self,
        dag_maker,
        session,
        state,
        retries,
        try_number,
        expected_callback_type,
        expected_dispatched_callback,
    ):
        """Heartbeat timeouts dispatch the callback matching the failed try's retry eligibility."""
        with dag_maker(dag_id=f"hb_timeout_r{retries}_t{try_number}", session=session):
            EmptyOperator(task_id="test_task", retries=retries)

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        ti = dag_run.get_task_instance(task_id="test_task")
        ti.state = state
        ti.try_number = try_number
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(ti)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        mock_executor.send_callback.assert_called_once()
        request = mock_executor.send_callback.call_args[0][0]
        assert isinstance(request, TaskCallbackRequest)
        assert request.task_callback_type == expected_callback_type
        # Mirror processor._execute_task_callbacks: UP_FOR_RETRY -> on_retry_callback, else
        # on_failure_callback. Asserting the dispatched callback closes the loop on the
        # user-visible behaviour, not just the field value.
        dispatched_callback = (
            "on_retry_callback"
            if request.task_callback_type is TaskInstanceState.UP_FOR_RETRY
            else "on_failure_callback"
        )
        assert dispatched_callback == expected_dispatched_callback

    def test_heartbeat_timeout_with_retries_moves_ti_to_retry(self, dag_maker, session):
        """Sending the heartbeat-timeout callback must not close the purge's session and detach the TI."""
        with dag_maker(dag_id="hb_timeout_with_retries", session=session):
            EmptyOperator(task_id="test_task", retries=1)
        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)
        executor = MockExecutor(do_update=False)
        executor.callback_sink = DatabaseCallbackSink()
        scheduler_job = Job()
        session.add(scheduler_job)
        session.flush()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        ti = dag_run.get_task_instance(task_id="test_task", session=session)
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        session.expire_all()
        assert _attempt_states(ti, session) == [
            (1, TaskInstanceState.FAILED, None),
            (2, TaskInstanceState.UP_FOR_RETRY, True),
        ]
        assert session.scalar(select(func.count()).select_from(DbCallbackRequest)) == 1

    @pytest.mark.parametrize(
        ("retries", "callback_kind", "expected"),
        [
            (1, "retry", TaskInstanceState.UP_FOR_RETRY),
            (0, "failure", TaskInstanceState.FAILED),
        ],
    )
    def test_external_kill_sets_callback_type_param(
        self, dag_maker, session, retries, callback_kind, expected
    ):
        """External kill should mark callback type based on retry eligibility."""
        with dag_maker(dag_id=f"ext_kill_{callback_kind}", fileloc="/test_path1/"):
            if callback_kind == "retry":
                EmptyOperator(task_id="t1", retries=retries, on_retry_callback=lambda ctx: None)
            else:
                EmptyOperator(task_id="t1", retries=retries, on_failure_callback=lambda ctx: None)
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = dr.get_task_instance(task_id="t1")

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti.state = State.QUEUED
        session.merge(ti)
        session.commit()

        # Executor reports task finished (FAILED) while TI still QUEUED -> external kill path
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.FAILED, None

        self.job_runner._process_executor_events(executor=executor, session=session)

        self.job_runner.executor.callback_sink.send.assert_called()
        request = self.job_runner.executor.callback_sink.send.call_args[0][0]
        assert isinstance(request, TaskCallbackRequest)
        assert request.task_callback_type == expected

    @pytest.mark.parametrize(
        ("dag_run_bv", "dag_version_bv", "expected_bv"),
        [
            pytest.param(None, "abc123-sha", None, id="disable_bundle_versioning"),
            pytest.param("abc123-sha", "abc123-sha", "abc123-sha", id="versioning_enabled"),
            pytest.param("old-sha", "abc123-sha", "old-sha", id="bundle_only_update"),
        ],
    )
    @pytest.mark.parametrize("request_type", [TaskCallbackRequest, EmailRequest])
    def test_external_kill_callback_bundle_version_follows_dag_run(
        self, dag_maker, session, dag_run_bv, dag_version_bv, expected_bv, request_type
    ):
        """
        TaskCallbackRequest.bundle_version must mirror dag_run.bundle_version, not
        dag_version.bundle_version. With disable_bundle_versioning=True the trigger
        path leaves dag_run.bundle_version=None even though DagVersion was written
        with a SHA — the callback must inherit None so it runs against the same
        on-disk code as the task did.
        """
        with dag_maker(dag_id=f"ext_kill_bv_{dag_run_bv or 'none'}", fileloc="/test_path1/"):
            EmptyOperator(
                task_id="t1",
                on_failure_callback=(lambda ctx: None) if request_type is TaskCallbackRequest else None,
                email="test@example.com" if request_type is EmailRequest else None,
                email_on_failure=True,
            )
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        ti = dr.get_task_instance(task_id="t1", session=session)
        dag_version = ti.dag_version
        dag_version.bundle_version = dag_version_bv
        dr.bundle_version = dag_run_bv
        ti.state = State.QUEUED
        session.merge(dag_version)
        session.merge(dr)
        session.merge(ti)
        session.commit()

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.FAILED, None

        self.job_runner._process_executor_events(executor=executor, session=session)

        self.job_runner.executor.callback_sink.send.assert_called_once()
        request = self.job_runner.executor.callback_sink.send.call_args[0][0]
        assert isinstance(request, request_type)
        assert request.bundle_version == expected_bv

    @pytest.mark.parametrize("request_type", [TaskCallbackRequest, EmailRequest])
    def test_external_kill_callback_version_data_follows_dag_run(self, dag_maker, session, request_type):
        """
        The callback must ship the manifest of the run's pinned Dag version, matching
        bundle_version, even when the TI was moved to a newer Dag version mid-run.
        """
        with dag_maker(dag_id="ext_kill_version_data", fileloc="/test_path1/"):
            EmptyOperator(
                task_id="t1",
                on_failure_callback=(lambda ctx: None) if request_type is TaskCallbackRequest else None,
                email="test@example.com" if request_type is EmailRequest else None,
                email_on_failure=True,
            )
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        run_manifest = {"files": {"dags/my_dag.py": "v1-object-id"}}
        run_dag_version = dr.created_dag_version
        run_dag_version.bundle_version = "v1-sha"
        run_dag_version.version_data = run_manifest
        newer_dag_version = DagVersion(
            dag_id=dr.dag_id,
            version_number=run_dag_version.version_number + 1,
            bundle_name=run_dag_version.bundle_name,
            bundle_version="v2-sha",
            version_data={"files": {"dags/my_dag.py": "v2-object-id"}},
        )
        session.add(newer_dag_version)
        session.flush()
        dr.bundle_version = "v1-sha"
        ti = dr.get_task_instance(task_id="t1", session=session)
        ti.dag_version_id = newer_dag_version.id
        ti.state = State.QUEUED
        session.merge(run_dag_version)
        session.merge(dr)
        session.merge(ti)
        session.commit()

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])
        executor.event_buffer[TaskInstanceUuid(ti.id)] = State.FAILED, None

        self.job_runner._process_executor_events(executor=executor, session=session)

        self.job_runner.executor.callback_sink.send.assert_called_once()
        request = self.job_runner.executor.callback_sink.send.call_args[0][0]
        assert isinstance(request, request_type)
        assert request.bundle_version == "v1-sha"
        assert request.version_data == run_manifest

    @pytest.mark.parametrize("bundle_version", [None, "old-sha"])
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_heartbeat_timeout_callback_bundle_version_follows_dag_run(
        self, dag_maker, session, bundle_version
    ):
        """
        Same invariant as the external-kill path, exercised through
        _find_and_purge_task_instances_without_heartbeats.
        """
        with dag_maker(dag_id="hb_timeout_bv", fileloc="/test_path1/"):
            EmptyOperator(task_id="t1", email="test@example.com", email_on_failure=True)
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dr.get_task_instance(task_id="t1", session=session)
        dag_version = ti.dag_version
        dag_version.bundle_version = "abc123-sha"
        dr.bundle_version = bundle_version
        ti.state = TaskInstanceState.RUNNING
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(dag_version)
        session.merge(dr)
        session.merge(ti)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        requests = [call.args[0] for call in executor.callback_sink.send.call_args_list]
        assert len(requests) == 2
        assert {type(request) for request in requests} == {TaskCallbackRequest, EmailRequest}
        assert all(request.bundle_version == bundle_version for request in requests)

    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_heartbeat_timeout_preserves_failure_email(self, dag_maker, session):
        """
        The purge path moves the TI out of RUNNING itself, so process_executor_events'
        external-kill email path never sees this TI. The purge path must send the failure
        email directly instead of silently dropping it.
        """
        with dag_maker(dag_id="heartbeat_timeout_email", session=session):
            EmptyOperator(
                task_id="t1",
                email="test@example.com",
                email_on_failure=True,
            )

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.max_tries = 0
        ti.queued_by_job_id = scheduler_job.id
        ti.start_date = timezone.utcnow() - timedelta(seconds=900)
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(ti)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        sent_requests = [c.args[0] for c in self.job_runner.executor.callback_sink.send.call_args_list]
        email_requests = [r for r in sent_requests if isinstance(r, EmailRequest)]
        assert len(email_requests) == 1
        assert email_requests[0].email_type == "failure"

    @pytest.mark.parametrize(
        ("retries", "cleared_try", "next_try", "expected_max_tries"),
        [(0, 1, 2, 1), (2, 3, 4, 5)],
    )
    @pytest.mark.parametrize("uuid_keys", [False, True])
    def test_heartbeat_timeout_completes_clear_with_fresh_retry_budget(
        self,
        dag_maker,
        session,
        mocker,
        retries,
        cleared_try,
        next_try,
        expected_max_tries,
        uuid_keys,
        monkeypatch,
    ):
        with dag_maker(dag_id="hb_timeout_cleared", session=session):
            EmptyOperator(
                task_id="t1",
                retries=retries,
                retry_delay=timedelta(days=1),
                email="test@example.com",
                email_on_retry=True,
            )

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)
        monkeypatch.setattr(MockExecutor, "supports_task_instance_uuid", uuid_keys)
        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = cleared_try
        ti.max_tries = retries
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        ti.external_executor_id = "old-worker"
        session.merge(ti)
        session.commit()

        old_id = ti.id
        old_key = ti.key
        ti = clear_task_instances([ti], session=session)[0]
        session.commit()
        assert ti.state == TaskInstanceState.RESTARTING
        executor._register_task(ti)
        executor_key = executor.get_task_key(ti)
        executor.running.add(executor_key)

        received = []

        def record_failure(previous_state, task_instance, error):
            received.append((task_instance.id, task_instance.try_number, task_instance.state))

        mocker.patch.object(
            get_listener_manager().hook, "on_task_instance_failed", autospec=True, side_effect=record_failure
        )

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        assert received == [(old_id, cleared_try, TaskInstanceState.RESTARTING)]

        session.expire_all()
        ti.refresh_from_db(session=session)
        assert (ti.id, ti.try_number, ti.state, ti.max_tries, ti.working_set) == (
            old_id,
            cleared_try,
            TaskInstanceState.FAILED,
            retries,
            None,
        )
        current = dag_run.get_task_instance("t1", session=session)
        assert current.id != old_id
        assert (current.try_number, current.state, current.max_tries) == (
            next_try,
            None,
            expected_max_tries,
        )
        assert current.external_executor_id is None
        assert executor_key not in executor.running
        assert executor.event_buffer == {executor_key: (TaskInstanceState.FAILED, None)}
        assert executor._drain_events_with_task_ids() == (
            {TaskInstanceUuid(old_id): (TaskInstanceState.FAILED, None)},
            {TaskInstanceUuid(old_id): old_key},
        )
        requests = [call.args[0] for call in executor.callback_sink.send.call_args_list]
        assert len(requests) == 2
        callback, email = requests
        assert isinstance(callback, TaskCallbackRequest)
        assert callback.task_callback_type == TaskInstanceState.UP_FOR_RETRY
        assert (callback.ti.id, callback.ti.try_number) == (old_id, old_key.try_number)
        assert isinstance(email, EmailRequest)
        assert email.email_type == "retry"
        assert (email.ti.id, email.ti.try_number) == (old_id, old_key.try_number)

    @pytest.mark.parametrize("missing_definition", ["dag", "task"])
    @pytest.mark.parametrize(("max_tries", "expected_max_tries"), [(0, 3), (7, 7)])
    @pytest.mark.parametrize("callback_version_available", [True, False])
    @pytest.mark.parametrize("regional", [False, True])
    def test_heartbeat_timeout_completes_clear_without_definition(
        self,
        dag_maker,
        session,
        mocker,
        missing_definition,
        max_tries,
        expected_max_tries,
        callback_version_available,
        regional,
    ):
        with dag_maker(dag_id="heartbeat_clear_missing_definition", session=session):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = dr.get_task_instance("task", session=session)
        if regional:
            region = DynamicRegion(dag_id=dr.dag_id, run_id=dr.run_id, node_id="loop")
            session.add(region)
            session.flush()
            ti.region_id, ti.region_index = region.id, 2
        ti.state = State.RESTARTING
        ti.try_number = 3
        ti.max_tries = max_tries
        ti.external_executor_id = "retiring"
        old_id = ti.id
        session.commit()
        executor = MockExecutor(do_update=False)
        runner = SchedulerJobRunner(Job(), executors=[executor])
        executor.running.add(TaskInstanceUuid(old_id))
        if missing_definition == "dag":
            mocker.patch.object(runner.scheduler_dag_bag, "get_dag_for_run", autospec=True, return_value=None)
            mocker.patch.object(TaskCoordinateResolver, "get_dag", autospec=True, return_value=None)
        else:
            mocker.patch.object(
                SerializedDAG, "get_task", autospec=True, side_effect=TaskNotFound("Task was removed")
            )
        mocker.patch(
            "airflow.jobs.scheduler_job_runner._ensure_ti_has_dag_version_id",
            autospec=True,
            return_value=callback_version_available,
        )

        send_callback = mocker.spy(executor, "send_callback")

        runner._purge_task_instances_without_heartbeats([ti], session=session)

        send_callback.assert_not_called()
        session.flush()
        session.refresh(ti)
        assert ti.id == old_id
        assert ti.working_set is None
        current = dr.get_task_instance(
            "task", map_index=ti.region_index, region_id=ti.region_id, session=session
        )
        assert current.id != old_id
        assert (current.try_number, current.state, current.max_tries) == (4, None, expected_max_tries)
        assert current.external_executor_id is None
        assert TaskInstanceUuid(old_id) not in executor.running
        assert executor.event_buffer == {TaskInstanceUuid(old_id): (State.FAILED, None)}

        history = session.scalars(
            select(TaskInstance)
            .where(TaskInstance.working_set.is_(None))
            .where(TaskInstance.dag_id == ti.dag_id)
            .execution_options(include_all_attempts=True)
        ).one()
        assert (history.id, history.try_number, history.state) == (old_id, 3, State.FAILED)

    def test_heartbeat_timeout_honors_fail_fast(self, dag_maker, session):
        """
        handle_failure() only stops sibling tasks when ti.task.dag.fail_fast is True, which
        requires ti.task to be loaded. Before the fix, this purge path never loaded ti.task,
        so fail_fast silently no-opped and a sibling task kept running instead of being
        stopped.
        """
        with dag_maker(dag_id="hb_timeout_fail_fast", fail_fast=True):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="sibling")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.max_tries = 0
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)

        sibling = dag_run.get_task_instance(task_id="sibling")
        sibling.state = TaskInstanceState.RUNNING

        session.merge(ti)
        session.merge(sibling)
        session.commit()

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        session.expire_all()
        sibling.refresh_from_db(session=session)
        assert sibling.state == TaskInstanceState.FAILED

    def test_heartbeat_timeout_fail_fast_with_task_removed_from_dag(self, dag_maker, session):
        dag_id = "hb_timeout_fail_fast_task_removed"
        with dag_maker(dag_id=dag_id, fail_fast=True, serialized=True):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="sibling")
            EmptyOperator(task_id="victim")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.max_tries = 0
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)

        sibling = dag_run.get_task_instance(task_id="sibling")
        sibling.state = TaskInstanceState.RUNNING
        victim = dag_run.get_task_instance(task_id="victim")
        victim.state = TaskInstanceState.RUNNING

        for x in (ti, sibling, victim):
            session.merge(x)
        session.commit()

        # Re-parse without "victim"; the unversioned run resolves to this latest version.
        with dag_maker(dag_id=dag_id, fail_fast=True, serialized=True):
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="sibling")

        self.job_runner._find_and_purge_task_instances_without_heartbeats()

        session.expire_all()
        assert {x.task_id: x.state for x in dag_run.get_task_instances(session=session)} == {
            "t1": TaskInstanceState.FAILED,
            "sibling": TaskInstanceState.FAILED,
            "victim": TaskInstanceState.RUNNING,
        }

    def test_heartbeat_timeout_skips_ti_completed_concurrently(self, dag_maker, session):
        """
        The heartbeat scan and a worker can race: the worker can commit a terminal state (SUCCESS)
        around the same time the scan picks the TI up. The purge must revalidate the committed state
        and skip such a TI, so it neither clobbers the terminal state with FAILED nor emits a
        spurious failure callback.
        """
        with dag_maker(dag_id="hb_timeout_concurrent_success", session=session):
            EmptyOperator(task_id="t1", on_failure_callback=lambda ctx: None)

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        executor = MockExecutor(do_update=False)
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[executor])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        ti.max_tries = 0
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(ti)
        session.commit()

        # Simulate the worker winning the race: the DB row is now SUCCESS, but the in-memory ``ti``
        # still reads RUNNING, exactly as it would after an unlocked scan handed it to the purge.
        session.execute(
            update(TaskInstance)
            .where(TaskInstance.id == ti.id)
            .values(state=TaskInstanceState.SUCCESS, end_date=timezone.utcnow())
        )
        session.commit()
        assert ti.state == TaskInstanceState.RUNNING

        self.job_runner._purge_task_instances_without_heartbeats([ti], session=session)

        self.job_runner.executor.callback_sink.send.assert_not_called()
        session.expire_all()
        ti.refresh_from_db(session=session)
        assert ti.state == TaskInstanceState.SUCCESS

    def test_heartbeat_timeout_scan_locks_rows(self, dag_maker, session):
        """
        The heartbeat scan must lock the TI rows (``with_row_locks``, ``of=TI``, ``skip_locked=True``)
        so a worker cannot commit a terminal state on the same TI between the scan and the
        handle_failure() that follows in the same transaction.
        """
        with dag_maker(dag_id="hb_timeout_scan_locks", session=session):
            EmptyOperator(task_id="t1")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[MockExecutor(do_update=False)])

        ti = dag_run.get_task_instance(task_id="t1")
        ti.state = TaskInstanceState.RUNNING
        ti.queued_by_job_id = scheduler_job.id
        ti.last_heartbeat_at = timezone.utcnow() - timedelta(seconds=600)
        session.merge(ti)
        session.commit()

        with mock.patch(
            "airflow.jobs.scheduler_job_runner.with_row_locks",
            wraps=with_row_locks,
        ) as wrapped:
            found = self.job_runner._find_task_instances_without_heartbeats(session=session)

        assert [t.id for t in found] == [ti.id]
        ti_lock_calls = [call for call in wrapped.mock_calls if call.kwargs.get("of") is TaskInstance]
        assert len(ti_lock_calls) == 1, f"Expected one with_row_locks call for TI, got {ti_lock_calls}"
        assert ti_lock_calls[0].kwargs["skip_locked"] is True
        assert ti_lock_calls[0].kwargs["session"] is session

    @conf_vars({("scheduler", "num_stuck_in_queued_retries"): "1"})
    @pytest.mark.parametrize("bundle_version", [None, "old-sha"])
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_stuck_in_queued_callback_bundle_version_follows_dag_run(
        self, dag_maker, session, mock_executors, bundle_version
    ):
        """
        Same invariant as the external-kill path, exercised through
        _handle_tasks_stuck_in_queued. With num_stuck_in_queued_retries=1, the
        first stuck detection exhausts the budget and emits the failure callback.
        """
        with dag_maker(dag_id="stuck_bv"):
            EmptyOperator(task_id="op1", on_failure_callback=TestSchedulerJob.mock_failure_callback)
        run_id = str(uuid4())
        dr = dag_maker.create_dagrun(run_id=run_id, state=DagRunState.RUNNING)

        ti = dr.get_task_instance(task_id="op1", session=session)
        dag_version = ti.dag_version
        dag_version.bundle_version = "abc123-sha"
        dr.bundle_version = bundle_version
        ti.state = State.QUEUED
        ti.queued_dttm = timezone.utcnow()
        session.merge(dag_version)
        session.merge(dr)
        session.merge(ti)
        session.commit()

        scheduler_job = Job()
        scheduler = SchedulerJobRunner(job=scheduler_job, num_runs=0)
        scheduler._task_queued_timeout = -300  # always in violation

        # First sweep: reschedule (budget consumed). Re-queue and sweep again to exceed.
        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()
        ti = dr.get_task_instance(task_id="op1", session=session)
        ti.state = State.QUEUED
        ti.queued_dttm = timezone.utcnow()
        session.merge(ti)
        session.commit()
        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()

        mock_executors[0].send_callback.assert_called_once()
        request = mock_executors[0].send_callback.call_args[0][0]
        assert isinstance(request, TaskCallbackRequest)
        assert request.bundle_version == bundle_version

    def test_stuck_in_queued_failure_callback_for_removed_mapped_task(
        self, dag_maker, session, mock_executors
    ):
        dag_id = "stuck_removed_mapped"
        with dag_maker(dag_id=dag_id, serialized=True):
            BashOperator.partial(
                task_id="mapped", bash_command="true", on_failure_callback=lambda x: print("hi")
            ).expand(env=[{"a": "1"}, {"a": "2"}])
        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = next(ti for ti in dr.task_instances if ti.region_index == 1)
        ti_id = ti.id
        with dag_maker(dag_id=dag_id, serialized=True):
            EmptyOperator(task_id="other")
        ti.dag_version_id = DagVersion.get_latest_version(dag_id, session=session).id
        ti.state = State.QUEUED
        ti.queued_dttm = timezone.utcnow()
        dr.bundle_version = "pinned-bundle-version"
        session.commit()
        scheduler = SchedulerJobRunner(job=Job(), num_runs=0)
        scheduler._task_queued_timeout = -300
        scheduler._num_stuck_queued_retries = 0

        with _loader_mock(mock_executors):
            scheduler._handle_tasks_stuck_in_queued()

        session.expire_all()
        assert session.get(TaskInstance, ti_id).state == State.FAILED
        request = mock_executors[0].send_callback.call_args[0][0]
        assert request.ti.map_index == 1

    def test_scheduler_passes_context_from_server_on_task_failure(self, dag_maker, session):
        """Test that scheduler passes context_from_server when handling task failures."""
        with dag_maker(dag_id="test_dag", session=session):
            EmptyOperator(task_id="test_task", on_failure_callback=lambda: print("failure"))

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)

        # Create a task instance that's running
        ti = dag_run.get_task_instance(task_id="test_task")
        ti.state = TaskInstanceState.RUNNING
        session.merge(ti)
        session.commit()

        # Mock the executor to simulate a task failure
        mock_executor = MagicMock(spec=BaseExecutor)
        mock_executor.has_task = mock.MagicMock(return_value=False)
        mock_executor.overrides_get_health.return_value = False
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        # Simulate executor reporting task as failed
        executor_event = {TaskInstanceUuid(ti.id): (TaskInstanceState.FAILED, None)}
        mock_executor._drain_events_with_task_ids.return_value = executor_event, {}

        # Process the executor events
        self.job_runner._process_executor_events(mock_executor, session)

        # Verify TaskCallbackRequest was created with context_from_server
        mock_executor.send_callback.assert_called_once()
        callback_request = mock_executor.send_callback.call_args[0][0]

        assert isinstance(callback_request, TaskCallbackRequest)
        assert callback_request.context_from_server is not None
        assert callback_request.context_from_server.dag_run.logical_date == dag_run.logical_date
        assert callback_request.context_from_server.max_tries == ti.max_tries

    def test_scheduler_passes_context_from_server_on_dag_timeout(self, dag_maker, session):
        """Test that scheduler passes context_from_server when DAG times out."""
        from airflow.callbacks.callback_requests import DagCallbackRequest, DagRunContext

        def on_failure_callback(context):
            print("DAG failed")

        with dag_maker(
            dag_id="test_dag",
            session=session,
            on_failure_callback=on_failure_callback,
            dagrun_timeout=timedelta(seconds=60),  # 1 minute timeout
        ):
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)
        # Set the start time to make it appear timed out
        dag_run.start_date = timezone.utcnow() - timedelta(seconds=120)  # 2 minutes ago
        session.merge(dag_run)
        session.commit()

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[mock_executor])

        callback_req = self.job_runner._schedule_dag_run(dag_run, session)

        assert isinstance(callback_req, DagCallbackRequest)
        assert callback_req.is_failure_callback
        assert callback_req.msg == "timed_out"
        assert callback_req.context_from_server == DagRunContext(
            dag_run=dag_run,
            last_ti=get_callback_ti(dag_run.get_task_instance(task_id="test_task")),
        )

    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_start_notifies_with_started_msg(self, mock_get_listener_manager, dag_maker, session):
        """Test that notify_dagrun_state_changed is called with msg='started' when DAG starts."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(dag_id="test_dag_start_notify", session=session):
            EmptyOperator(task_id="test_task")

        # Create a QUEUED dag run that will be started
        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.QUEUED)
        session.commit()

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        self.job_runner._start_queued_dagruns(session)

        # Verify that the listener hook was called with msg="started"
        mock_listener_manager.hook.on_dag_run_running.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_running.call_args
        assert call_args.kwargs["msg"] == "started"
        assert call_args.kwargs["dag_run"].dag_id == dag_run.dag_id

    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_timeout_notifies_with_timed_out_msg(self, mock_get_listener_manager, dag_maker, session):
        """Test that notify_dagrun_state_changed is called with msg='timed_out' when DAG times out."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(
            dag_id="test_dag_timeout_notify",
            session=session,
            dagrun_timeout=timedelta(seconds=60),
        ):
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)
        # Set the start time to make it appear timed out
        dag_run.start_date = timezone.utcnow() - timedelta(seconds=120)  # 2 minutes ago
        session.merge(dag_run)
        session.commit()

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        self.job_runner._schedule_dag_run(dag_run, session)

        # Verify that the listener hook was called with msg="timed_out"
        mock_listener_manager.hook.on_dag_run_failed.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_failed.call_args
        assert call_args.kwargs["msg"] == "timed_out"
        assert call_args.kwargs["dag_run"] == dag_run

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_start_notifies_listener_with_team_name(
        self, mock_get_listener_manager, dag_maker, session, team_bundle
    ):
        """Test that on_dag_run_running receives dag_run with _team_name set."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(dag_id="test_dag_start_team", bundle_name="testing", session=session):
            EmptyOperator(task_id="test_task")

        dag_maker.create_dagrun(run_id="test_run", state=DagRunState.QUEUED)
        session.commit()

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        self.job_runner._start_queued_dagruns(session)

        mock_listener_manager.hook.on_dag_run_running.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_running.call_args
        assert call_args.kwargs["dag_run"]._team_name == "testing"

    @conf_vars({("core", "multi_team"): "true"})
    @time_machine.travel(DEFAULT_DATE, tick=False)
    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_timeout_notifies_listener_with_team_name(
        self, mock_get_listener_manager, dag_maker, session, team_bundle
    ):
        """Test that on_dag_run_failed receives dag_run with _team_name set when a DAG times out."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(
            dag_id="test_dag_timeout_team",
            bundle_name="testing",
            session=session,
            dagrun_timeout=timedelta(seconds=60),
        ):
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun(run_id="test_run", state=DagRunState.RUNNING)
        # We set it to double dagrun timeout so the timeout path is taken.
        dag_run.start_date = DEFAULT_DATE - timedelta(seconds=120)
        session.merge(dag_run)
        session.commit()

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        self.job_runner._schedule_dag_run(dag_run, session)

        mock_listener_manager.hook.on_dag_run_failed.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_failed.call_args
        assert call_args.kwargs["msg"] == "timed_out"
        assert call_args.kwargs["dag_run"]._team_name == "testing"

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_success_notifies_listener_with_team_name(
        self, mock_get_listener_manager, dag_maker, session, team_bundle
    ):
        """Test that on_dag_run_success receives dag_run with _team_name set."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(dag_id="test_dag_success_team", bundle_name="testing", session=session):
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun()
        ti = dag_run.get_task_instance("test_task")
        ti.set_state(TaskInstanceState.SUCCESS, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[MockExecutor(do_update=False)])

        self.job_runner._do_scheduling(session)

        mock_listener_manager.hook.on_dag_run_success.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_success.call_args
        assert call_args.kwargs["dag_run"]._team_name == "testing"

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_failure_notifies_listener_with_team_name(
        self, mock_get_listener_manager, dag_maker, session, team_bundle
    ):
        """Test that on_dag_run_failed receives dag_run with _team_name set."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(dag_id="test_dag_failure_team", bundle_name="testing", session=session):
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun()
        ti = dag_run.get_task_instance("test_task")
        ti.set_state(TaskInstanceState.FAILED, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[MockExecutor(do_update=False)])

        self.job_runner._do_scheduling(session)

        mock_listener_manager.hook.on_dag_run_failed.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_failed.call_args
        assert call_args.kwargs["dag_run"]._team_name == "testing"

    @conf_vars({("core", "multi_team"): "true"})
    @time_machine.travel(DEFAULT_DATE, tick=False)
    @mock.patch("airflow.models.dagrun.get_listener_manager")
    def test_dag_paused_success_notifies_listener_with_team_name(
        self, mock_get_listener_manager, dag_maker, session, team_bundle
    ):
        """Test that on_dag_run_success receives dag_run with _team_name set for paused DAGs."""
        mock_listener_manager = MagicMock()
        mock_get_listener_manager.return_value = mock_listener_manager

        with dag_maker(dag_id="test_dag_paused_team", bundle_name="testing", session=session) as dag:
            EmptyOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun()
        dag_run.last_scheduling_decision = DEFAULT_DATE - timedelta(minutes=1)
        ti = dag_run.get_task_instance("test_task")
        ti.set_state(TaskInstanceState.SUCCESS, session=session)
        dm = DagModel.get_dagmodel(dag.dag_id, session=session)
        dm.is_paused = True
        session.flush()

        mock_executor = MagicMock()
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(scheduler_job, executors=[mock_executor])

        self.job_runner._update_dag_run_state_for_paused_dags(session=session)

        mock_listener_manager.hook.on_dag_run_success.assert_called_once()
        call_args = mock_listener_manager.hook.on_dag_run_success.call_args
        assert call_args.kwargs["dag_run"]._team_name == "testing"

    @conf_vars({("core", "multi_team"): "true"})
    def test_process_task_event_logs_records_the_team_owning_the_dag(self, dag_maker, session, team_bundle):
        with dag_maker(dag_id="test_task_event_log_team", bundle_name="testing", session=session):
            EmptyOperator(task_id="test_task")
        session.commit()

        self.job_runner = SchedulerJobRunner(Job(), executors=[MagicMock()])
        self.job_runner._process_task_event_logs(
            deque([Log(event="test_task_event_log_team_event", dag_id="test_task_event_log_team")]), session
        )

        log = session.scalar(select(Log).where(Log.event == "test_task_event_log_team_event"))
        assert log.team_name == "testing"

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch("airflow.jobs.scheduler_job_runner.resolve_team_name", side_effect=resolve_team_name)
    def test_process_task_event_logs_resolves_each_dag_once(
        self, mock_resolve_team_name, dag_maker, session, team_bundle
    ):
        for dag_id in ("test_task_event_log_dag_1", "test_task_event_log_dag_2"):
            with dag_maker(dag_id=dag_id, bundle_name="testing", session=session):
                EmptyOperator(task_id="test_task")
        session.commit()

        self.job_runner = SchedulerJobRunner(Job(), executors=[MagicMock()])
        self.job_runner._process_task_event_logs(
            deque(
                Log(event="test_task_event_log_dedupe", dag_id=dag_id)
                for dag_id in (
                    "test_task_event_log_dag_1",
                    "test_task_event_log_dag_2",
                    "test_task_event_log_dag_1",
                    "test_task_event_log_dag_2",
                    "test_task_event_log_dag_1",
                )
            ),
            session,
        )

        assert mock_resolve_team_name.call_count == 2
        logs = session.scalars(select(Log).where(Log.event == "test_task_event_log_dedupe")).all()
        assert len(logs) == 5
        assert {log.team_name for log in logs} == {"testing"}

    @mock.patch("airflow.models.Deadline.handle_miss")
    def test_process_expired_deadlines(self, mock_handle_miss, session, dag_maker):
        """Verify all expired and unhandled deadlines (and only those) are processed by the scheduler."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[MockExecutor()])

        past_date = timezone.utcnow() - timedelta(minutes=5)
        future_date = timezone.utcnow() + timedelta(minutes=5)
        callback_path = "classpath.notify"

        # Create a test Dag run for Deadline
        dag_id = "test_deadline_dag"
        with dag_maker(dag_id=dag_id):
            EmptyOperator(task_id="empty")
        dagrun_id = dag_maker.create_dagrun().id

        serialized_dag = session.scalar(select(SerializedDagModel).where(SerializedDagModel.dag_id == dag_id))
        assert serialized_dag is not None

        # Create a test DeadlineAlert object for Deadline
        deadline_alert = DeadlineAlert(
            serialized_dag_id=serialized_dag.id,
            name="Test Alert",
            reference={"type": "dag", "dag_id": dag_id},
            interval=300.0,  # 5 minutes
            callback_def={"classpath": callback_path, "kwargs": {}},
        )
        session.add(deadline_alert)
        session.flush()

        handled_deadline_async = Deadline(
            deadline_time=past_date,
            callback=AsyncCallback(callback_path),
            dagrun_id=dagrun_id,
            dag_id=dag_id,
            deadline_alert_id=deadline_alert.id,
        )
        handled_deadline_async.missed = True

        handled_deadline_sync = Deadline(
            deadline_time=past_date,
            callback=SyncCallback(callback_path),
            dagrun_id=dagrun_id,
            dag_id=dag_id,
            deadline_alert_id=deadline_alert.id,
        )
        handled_deadline_sync.missed = True

        expired_deadline1 = Deadline(
            deadline_time=past_date,
            callback=AsyncCallback(callback_path),
            dagrun_id=dagrun_id,
            dag_id=dag_id,
            deadline_alert_id=deadline_alert.id,
        )
        expired_deadline2 = Deadline(
            deadline_time=past_date,
            callback=SyncCallback(callback_path),
            dagrun_id=dagrun_id,
            dag_id=dag_id,
            deadline_alert_id=deadline_alert.id,
        )
        future_deadline = Deadline(
            deadline_time=future_date,
            callback=AsyncCallback(callback_path),
            dagrun_id=dagrun_id,
            dag_id=dag_id,
            deadline_alert_id=deadline_alert.id,
        )

        session.add_all(
            [
                expired_deadline1,
                expired_deadline2,
                future_deadline,
                handled_deadline_async,
                handled_deadline_sync,
            ]
        )
        session.flush()

        self.job_runner._execute()

        # Assert that all deadlines which are both expired and unhandled get processed.
        assert mock_handle_miss.call_count == 2

    @mock.patch("airflow.models.Deadline.handle_miss")
    def test_process_expired_deadlines_no_deadlines_found(self, mock_handle_miss, session):
        """Test handling when there are no deadlines to process."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[MockExecutor()])

        self.job_runner._execute()

        # The handler should not be called, but no exceptions should be raised either.`
        mock_handle_miss.assert_not_called()

    @mock.patch("airflow.models.Deadline.handle_miss")
    def test_expired_deadline_locked_by_other_scheduler_is_skipped(
        self, mock_handle_miss, session, dag_maker
    ):
        """The scheduler's deadline loop must skip rows another replica already holds."""
        if session.get_bind().dialect.name == "sqlite":
            pytest.skip("SQLite does not support row-level locking (SKIP LOCKED)")

        past_date = timezone.utcnow() - timedelta(minutes=5)
        dag_id = "test_deadline_locked_by_other_scheduler"
        callback_path = "classpath.notify"

        with dag_maker(dag_id=dag_id):
            EmptyOperator(task_id="empty")
        dagrun_id = dag_maker.create_dagrun().id

        serialized_dag = session.scalar(select(SerializedDagModel).where(SerializedDagModel.dag_id == dag_id))
        assert serialized_dag is not None

        deadline_alert = DeadlineAlert(
            serialized_dag_id=serialized_dag.id,
            name="Test Skip Locked",
            reference={"type": "dag", "dag_id": dag_id},
            interval=300.0,
            callback_def={"classpath": callback_path, "kwargs": {}},
        )
        session.add(deadline_alert)
        session.flush()

        session.add(
            Deadline(
                deadline_time=past_date,
                callback=AsyncCallback(callback_path),
                dagrun_id=dagrun_id,
                dag_id=dag_id,
                deadline_alert_id=deadline_alert.id,
            )
        )
        session.commit()

        # scoped=False gives an independent session with its own connection; the
        # default scoped_session would reuse this thread's session and locks held
        # by "self" do not block "self".
        with create_session(scoped=False) as competing_session:
            locked_rows = competing_session.scalars(
                with_row_locks(
                    select(Deadline).where(~Deadline.missed),
                    of=Deadline,
                    session=competing_session,
                    skip_locked=True,
                    key_share=False,
                )
            ).all()
            assert len(locked_rows) == 1

            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(job=scheduler_job, num_runs=1, executors=[MockExecutor()])
            self.job_runner._execute()

            mock_handle_miss.assert_not_called()

    def test_emit_dag_runs_metric_aggregate_by_default(self, dag_maker, monkeypatch):
        """Test that the dagruns running/queued metrics are emitted as untagged aggregates by default."""
        with dag_maker("metric_dag") as dag:
            _ = dag
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.RUNNING, logical_date=timezone.utcnow())
        dag_maker.create_dagrun(
            run_id="run_2", state=DagRunState.RUNNING, logical_date=timezone.utcnow() + timedelta(hours=1)
        )
        dag_maker.create_dagrun(
            run_id="run_3", state=DagRunState.QUEUED, logical_date=timezone.utcnow() + timedelta(hours=2)
        )

        recorded: list[tuple[str, float, dict | None]] = []

        def _fake_gauge(metric: str, value: float, *_, tags=None, **__):
            recorded.append((metric, value, tags))

        monkeypatch.setattr("airflow._shared.observability.metrics.stats.gauge", _fake_gauge, raising=True)

        with conf_vars(
            {("metrics", "statsd_on"): "True", ("scheduler", "dagrun_metrics_per_dag_id"): "False"}
        ):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(scheduler_job)
            self.job_runner._emit_dag_runs_metric()

        assert ("scheduler.dagruns.running", 2.0, None) in recorded
        assert ("scheduler.dagruns.queued", 1.0, None) in recorded

    def test_emit_dag_runs_metric_per_dag_id_when_enabled(self, dag_maker, monkeypatch):
        """Test that the dagruns running/queued metrics are tagged by dag_id when opted in."""
        with dag_maker("metric_dag") as dag:
            _ = dag
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.RUNNING, logical_date=timezone.utcnow())
        dag_maker.create_dagrun(
            run_id="run_2", state=DagRunState.RUNNING, logical_date=timezone.utcnow() + timedelta(hours=1)
        )

        recorded: list[tuple[str, float, dict | None]] = []

        def _fake_gauge(metric: str, value: float, *_, tags=None, **__):
            recorded.append((metric, value, tags))

        monkeypatch.setattr("airflow._shared.observability.metrics.stats.gauge", _fake_gauge, raising=True)

        with conf_vars(
            {("metrics", "statsd_on"): "True", ("scheduler", "dagrun_metrics_per_dag_id"): "True"}
        ):
            scheduler_job = Job()
            self.job_runner = SchedulerJobRunner(scheduler_job)
            self.job_runner._emit_dag_runs_metric()

        assert recorded == [("scheduler.dagruns.running", 2.0, {"dag_id": "metric_dag"})]

    # Multi-team scheduling tests
    def test_multi_team_get_team_names_for_dag_ids_success(self, dag_maker, session):
        """Test successful team name resolution for multiple DAG IDs."""
        # Setup test data
        clear_db_teams()
        clear_db_dag_bundles()

        team1 = Team(name="team_a")
        team2 = Team(name="team_b")
        session.add_all([team1, team2])
        session.flush()

        bundle1 = DagBundleModel(name="bundle_a")
        bundle2 = DagBundleModel(name="bundle_b")
        bundle1.teams.append(team1)
        bundle2.teams.append(team2)
        session.add_all([bundle1, bundle2])
        session.flush()

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            EmptyOperator(task_id="task_a")

        with dag_maker(dag_id="dag_b", bundle_name="bundle_b", session=session):
            EmptyOperator(task_id="task_b")

        with dag_maker(dag_id="dag_no_team", session=session):
            EmptyOperator(task_id="task_no_team")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._get_team_names_for_dag_ids(["dag_a", "dag_b", "dag_no_team"], session)

        expected = {"dag_a": "team_a", "dag_b": "team_b", "dag_no_team": None}
        assert result == expected

    def test_multi_team_get_team_names_for_dag_ids_empty_input(self, session):
        """Test that empty input returns empty dict."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._get_team_names_for_dag_ids([], session)
        assert result == {}

    @mock.patch("airflow.jobs.scheduler_job_runner.SchedulerJobRunner.log")
    def test_multi_team_get_team_names_for_dag_ids_database_error(self, mock_log, dag_maker, session):
        """Test graceful error handling when team resolution fails. This code should _not_ fail the scheduler."""
        with dag_maker(dag_id="dag_test", session=session):
            EmptyOperator(task_id="task")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Mock session.execute to raise an exception using context manager
        with mock.patch.object(session, "execute", side_effect=Exception("Database error")):
            result = self.job_runner._get_team_names_for_dag_ids(["dag_test"], session)

        # Should return empty dict and log the error
        assert result == {}
        mock_log.exception.assert_called_once()

    def test_multi_team_get_workload_team_name_success(self, dag_maker, session):
        """Test successful team name resolution for a single task."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="task_a")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._get_workload_team_name(ti, session=session)
        assert result == "team_a"

    def test_multi_team_get_workload_team_name_no_team(self, dag_maker, session):
        """Test team resolution when no team is associated with the DAG."""
        with dag_maker(dag_id="dag_no_team", session=session):
            task = EmptyOperator(task_id="task_no_team")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._get_workload_team_name(ti, session=session)
        assert result is None

    def test_multi_team_get_workload_team_name_database_error(self, dag_maker, session):
        """Test graceful error handling when individual task team resolution fails. This code should _not_ fail the scheduler."""
        with dag_maker(dag_id="dag_test", session=session):
            task = EmptyOperator(task_id="task_test")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Mock _get_team_names_for_dag_ids to return empty dict (simulates database error handling in that function)
        with mock.patch.object(self.job_runner, "_get_team_names_for_dag_ids", return_value={}) as mock_batch:
            result = self.job_runner._get_workload_team_name(ti, session=session)
            mock_batch.assert_called_once_with([ti.dag_id], session)

        # Should return None when batch function returns empty dict
        assert result is None

    @conf_vars({("core", "multi_team"): "false"})
    def test_multi_team_try_to_load_executor_multi_team_disabled(self, dag_maker, mock_executors, session):
        """Test executor selection when multi_team is disabled (legacy behavior)."""
        with dag_maker(dag_id="test_dag", session=session):
            task = EmptyOperator(task_id="test_task", executor="secondary_exec")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with mock.patch.object(self.job_runner, "_get_workload_team_name") as mock_team_resolve:
            result = self.job_runner._try_to_load_executor(ti, session=session)
            # Should not call team resolution when multi_team is disabled
            mock_team_resolve.assert_not_called()

        assert result == mock_executors[1]

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_no_explicit_executor_no_team(
        self, dag_maker, mock_executors, session
    ):
        """Test executor selection when no explicit executor and no team (should use global default)."""
        with dag_maker(dag_id="test_dag", session=session):
            task = EmptyOperator(task_id="test_task")  # No explicit executor

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        # Should return the global default executor (first executor in Job)
        assert result == self.job_runner.executor

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_no_explicit_executor_with_team(
        self, dag_maker, mock_executors, session
    ):
        """Test executor selection when no explicit executor but team exists (should find team's default executor)."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        # Configure one executor to be team-specific
        assign_executor_to_team(mock_executors[1], "team_a")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="test_task")  # No explicit executor

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        # Should return the team-specific default executor set above
        assert result == mock_executors[1]

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_no_explicit_executor_with_team_no_team_default(
        self, dag_maker, mock_executors, session
    ):
        """Test executor selection when no explicit executor but team exists and team has no executors (should
        fallback to the global executor)."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="test_task")  # No explicit executor

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        # Should return the team-specific default executor set above
        assert result == mock_executors[0]

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_explicit_executor_matches_team(
        self, dag_maker, mock_executors, session
    ):
        """Test executor selection when explicit executor matches task's team."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        # Configure executor for the team
        assign_executor_to_team(mock_executors[1], "team_a")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="test_task", executor="secondary_exec")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        # Should return the team-specific executor that matches the explicit executor name
        assert result == mock_executors[1]

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_explicit_executor_global_fallback(
        self, dag_maker, mock_executors, session
    ):
        """Test executor selection when explicit executor is global (team_name=None)."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        # Configure one executor for the team, but keep default as global
        assign_executor_to_team(mock_executors[1], "team_a")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="test_task", executor="default_exec")  # Global executor

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        # Should return the global executor (default) even though task has a team
        assert result == mock_executors[0]

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_explicit_executor_team_mismatch(
        self, dag_maker, mock_executors, session
    ):
        """Test executor selection when explicit executor doesn't match task's team (should return None)."""
        clear_db_teams()
        clear_db_dag_bundles()

        team1 = Team(name="team_a")
        team2 = Team(name="team_b")
        session.add_all([team1, team2])
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team1)
        session.add(bundle)
        session.flush()

        # Configure executors for different teams
        assign_executor_to_team(mock_executors[1], "team_b")  # Different team!

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):  # DAG belongs to team_a
            task = EmptyOperator(
                task_id="test_task", executor="secondary_exec"
            )  # Executor for different team

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with mock.patch("airflow.jobs.scheduler_job_runner.SchedulerJobRunner.log") as mock_log:
            result = self.job_runner._try_to_load_executor(ti, session)

            # Should log a warning when no executor is found
            mock_log.warning.assert_called_once_with(
                "Executor, %s, was not found but a Task or Callback was configured to use it",
                "secondary_exec",
            )

        # Should return None since we failed to resolve an executor due to the mismatch. In practice, this
        # should never happen since we assert this at DagBag validation time.
        assert result is None

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_invalid_executor_name(self, dag_maker, mock_executors, session):
        """Test executor selection with invalid executor name (should return None and log warning)."""
        with dag_maker(dag_id="test_dag", session=session):
            task = EmptyOperator(task_id="test_task", executor="nonexistent_executor")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with mock.patch("airflow.jobs.scheduler_job_runner.SchedulerJobRunner.log") as mock_log:
            result = self.job_runner._try_to_load_executor(ti, session)

            assert result is None
            mock_log.warning.assert_called_once()

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_try_to_load_executor_team_name_pre_resolved(self, dag_maker, mock_executors, session):
        """Test executor selection when team_name is pre-resolved."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        assign_executor_to_team(mock_executors[1], "team_a")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="test_task")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # Call with pre-resolved team name (as done in the scheduling loop)
        with mock.patch.object(self.job_runner, "_get_workload_team_name") as mock_team_resolve:
            result = self.job_runner._try_to_load_executor(ti, session=session, team_name="team_a")
            mock_team_resolve.assert_not_called()  # We don't query for the team if it is pre-resolved

        assert result == mock_executors[1]

    @conf_vars({("core", "multi_team"): "false"})
    def test_try_to_load_executor_matches_by_classname(self, dag_maker, mock_executors, session):
        """Test that executor lookup matches by classname when alias and module_path don't match.

        This covers the edge case where a user aliases a core executor (e.g.
        ``global_exec:LocalExecutor;team1=team_exec:LocalExecutor``) but a task specifies
        ``executor="LocalExecutor"`` (the classname). The scheduler should still find the
        executor by matching the last component of the module_path (the classname).
        """
        # Set up the mock executors with aliases that differ from the classname
        mock_executors[0].name = ExecutorName(
            alias="global_exec", module_path="airflow.executors.local_executor.LocalExecutor"
        )
        mock_executors[1].name = ExecutorName(
            alias="team_exec", module_path="airflow.executors.local_executor.LocalExecutor"
        )

        with dag_maker(dag_id="test_dag", session=session):
            task = EmptyOperator(task_id="test_task", executor="LocalExecutor")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        # Should match by classname (last component of module_path) and return the global executor
        assert result == mock_executors[0]

    @conf_vars({("core", "multi_team"): "true"})
    @pytest.mark.parametrize(
        ("task_executor", "expected_index"),
        [
            pytest.param("CeleryExecutor", 1, id="classname-resolves-to-team"),
            pytest.param(
                "airflow.providers.celery.executors.celery_executor.CeleryExecutor",
                1,
                id="module-path-resolves-to-team",
            ),
            pytest.param("team_celery_exec", 1, id="team-alias"),
            pytest.param("global_celery_exec", 0, id="global-alias"),
        ],
    )
    def test_multi_team_try_to_load_executor_prefers_team_over_global_with_same_name(
        self, dag_maker, mock_executors, session, task_executor, expected_index
    ):
        """A team task naming an executor that exists both globally and for its team gets the team one.

        Mirrors ``global_celery_exec:CeleryExecutor;team_a=team_celery_exec:CeleryExecutor`` from the
        multi-team docs. Global executors come first in ``self.executors``, so only the global alias
        should reach the global executor.
        """
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        celery_module_path = "airflow.providers.celery.executors.celery_executor.CeleryExecutor"
        mock_executors[0].name = ExecutorName(alias="global_celery_exec", module_path=celery_module_path)
        mock_executors[1].name = ExecutorName(
            alias="team_celery_exec", module_path=celery_module_path, team_name="team_a"
        )
        mock_executors[1].team_name = "team_a"

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            task = EmptyOperator(task_id="test_task", executor=task_executor)

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        result = self.job_runner._try_to_load_executor(ti, session=session)

        assert result == mock_executors[expected_index]

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_scheduling_loop_batch_optimization(self, dag_maker, mock_executors, session):
        """Test that the scheduling loop uses batch team resolution optimization."""
        clear_db_teams()
        clear_db_dag_bundles()

        team1 = Team(name="team_a")
        team2 = Team(name="team_b")
        session.add_all([team1, team2])
        session.flush()

        bundle1 = DagBundleModel(name="bundle_a")
        bundle2 = DagBundleModel(name="bundle_b")
        bundle1.teams.append(team1)
        bundle2.teams.append(team2)
        session.add_all([bundle1, bundle2])
        session.flush()

        assign_executor_to_team(mock_executors[0], "team_a")
        assign_executor_to_team(mock_executors[1], "team_b")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            EmptyOperator(task_id="task_a")
        dr1 = dag_maker.create_dagrun()

        with dag_maker(dag_id="dag_b", bundle_name="bundle_b", session=session):
            EmptyOperator(task_id="task_b")
        dr2 = dag_maker.create_dagrun()

        ti1 = dr1.get_task_instance("task_a", session=session)
        ti2 = dr2.get_task_instance("task_b", session=session)
        ti1.state = State.SCHEDULED
        ti2.state = State.SCHEDULED
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        # The scheduling loop should call batch resolution and pass resolved names
        with mock.patch.object(self.job_runner, "_get_team_names_for_dag_ids") as mock_batch:
            mock_batch.return_value = {"dag_a": "team_a", "dag_b": "team_b"}

            res, _ = self.job_runner._select_task_instances_to_queue_or_defer(
                32, make_pool_stats(), set(), session=session
            )

            # Verify batch method was called with unique DAG IDs
            mock_batch.assert_called_once_with({"dag_a", "dag_b"}, session)
            assert len(res) == 2

    @conf_vars({("core", "multi_team"): "true"})
    def test_multi_team_executor_to_tis_batch_optimization(self, dag_maker, mock_executors, session):
        """Test that executor mapping batches team resolution for task instances."""
        clear_db_teams()
        clear_db_dag_bundles()

        team1 = Team(name="team_a")
        team2 = Team(name="team_b")
        session.add_all([team1, team2])
        session.flush()

        bundle1 = DagBundleModel(name="bundle_a")
        bundle2 = DagBundleModel(name="bundle_b")
        bundle1.teams.append(team1)
        bundle2.teams.append(team2)
        session.add_all([bundle1, bundle2])
        session.flush()

        assign_executor_to_team(mock_executors[0], "team_a")
        assign_executor_to_team(mock_executors[1], "team_b")

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            EmptyOperator(task_id="task_a")
        dr1 = dag_maker.create_dagrun()

        with dag_maker(dag_id="dag_b", bundle_name="bundle_b", session=session):
            EmptyOperator(task_id="task_b")
        dr2 = dag_maker.create_dagrun()

        ti1 = dr1.get_task_instance("task_a", session=session)
        ti2 = dr2.get_task_instance("task_b", session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with (
            assert_queries_count(1, session=session),
            mock.patch.object(self.job_runner, "_get_workload_team_name") as mock_single,
        ):
            executor_to_workloads = self.job_runner._executor_to_workloads([ti1, ti2], session=session)

            mock_single.assert_not_called()
            assert executor_to_workloads[mock_executors[0]] == [ti1]
            assert executor_to_workloads[mock_executors[1]] == [ti2]

    @conf_vars({("core", "multi_team"): "false"})
    def test_multi_team_config_disabled_uses_legacy_behavior(self, dag_maker, mock_executors, session):
        """Test that when multi_team config is disabled, legacy behavior is preserved."""
        with dag_maker(dag_id="test_dag", session=session):
            task1 = EmptyOperator(task_id="test_task1")  # No explicit executor
            task2 = EmptyOperator(task_id="test_task2", executor="secondary_exec")

        dr = dag_maker.create_dagrun()
        ti1 = dr.get_task_instance(task1.task_id, session=session)
        ti2 = dr.get_task_instance(task2.task_id, session=session)

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with mock.patch.object(self.job_runner, "_get_workload_team_name") as mock_team_resolve:
            result1 = self.job_runner._try_to_load_executor(ti1, session=session)
            result2 = self.job_runner._try_to_load_executor(ti2, session=session)

            # Should use legacy logic without calling team resolution
            mock_team_resolve.assert_not_called()
            assert result1 == self.job_runner.executor  # Default for no explicit executor
            assert result2 == mock_executors[1]  # Matched by executor name

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch("airflow._shared.observability.metrics.stats.timing")
    def test_multi_team_sets_team_name_on_task_instances(self, mock_timing, dag_maker, session):
        """The scheduling loop resolves the bundle's team onto the dag run, so the QUEUED
        state-change metric (emitted via TaskInstance.stats_tags when the workloads are enqueued)
        carries team_name."""
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="dag_a", bundle_name="bundle_a", session=session):
            EmptyOperator(task_id="task_a")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance("task_a", session=session)
        ti.state = State.SCHEDULED
        ti.scheduled_dttm = timezone.utcnow()
        session.merge(ti)
        session.flush()

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        queued_tis, _ = self.job_runner._select_task_instances_to_queue_or_defer(
            32, make_pool_stats(), set(), session=session
        )
        self.job_runner._enqueue_workloads(queued_tis, session=session)

        assert {t.key for t in queued_tis} == {ti.key}
        scheduled_calls = [
            c for c in mock_timing.call_args_list if c.args and c.args[0] == "task.scheduled_duration"
        ]
        assert scheduled_calls, "expected a task.scheduled_duration metric on QUEUED transition"
        assert scheduled_calls[0].kwargs["tags"]["team_name"] == "team_a"

    @conf_vars({("core", "multi_team"): "true"})
    def test_do_scheduling_multi_team_schedules_task_instances(self, dag_maker, session):
        """Test that _do_scheduling correctly schedules tasks when multi_team is enabled.

        Regression test: the multi-team code path used to consume the ScalarResult iterator
        (returned by get_running_dag_runs_to_examine) when building the team-name mapping,
        leaving an exhausted iterator for _schedule_all_dag_runs. This caused tasks to remain
        in None state indefinitely.
        """
        clear_db_teams()
        clear_db_dag_bundles()

        team = Team(name="team_a")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="bundle_a")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="test_multi_team_scheduling", bundle_name="bundle_a", session=session):
            EmptyOperator(task_id="task1")

        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])

        dr = dag_maker.create_dagrun(state=State.RUNNING)
        ti = dr.get_task_instance("task1", session=session)
        assert ti.state == State.NONE

        self.job_runner._do_scheduling(session)

        ti = session.merge(ti)
        session.refresh(ti)
        assert ti.state != State.NONE


@pytest.mark.non_db_test_override
@pytest.mark.parametrize("state", sorted(TI_METRIC_STATES))
def test_ti_metric_state_has_legacy_name(state):
    """Plain StatsD drops tags, so a gauge without a legacy name merges every task into one series."""
    metric = MetricsRegistry().get(f"ti.{state}")
    assert metric is not None
    assert metric.get("legacy_name", "-") != "-"
    assert {"dag_id", "task_id"} <= set(metric.get("name_variables", []))


@pytest.mark.need_serialized_dag
def test_schedule_dag_run_with_upstream_skip(dag_maker, session):
    """
    Test if _schedule_dag_run puts a task instance into SKIPPED state if any of its
    upstream tasks are skipped according to TriggerRuleDep.
    """
    with dag_maker(
        dag_id="test_task_with_upstream_skip_process_task_instances",
        start_date=DEFAULT_DATE,
        session=session,
    ):
        dummy1 = EmptyOperator(task_id="dummy1")
        dummy2 = EmptyOperator(task_id="dummy2")
        dummy3 = EmptyOperator(task_id="dummy3")
        [dummy1, dummy2] >> dummy3
    # dag_file_processor = DagFileProcessor(dag_ids=[], log=mock.MagicMock())
    dr = dag_maker.create_dagrun(state=State.RUNNING)
    assert dr is not None

    tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
    # Set dummy1 to skipped and dummy2 to success. dummy3 remains as none.
    tis[dummy1.task_id].state = State.SKIPPED
    tis[dummy2.task_id].state = State.SUCCESS
    assert tis[dummy3.task_id].state == State.NONE
    session.flush()

    # dag_runs = DagRun.find(dag_id='test_task_with_upstream_skip_dag')
    # dag_file_processor._process_task_instances(dag, dag_runs=dag_runs)
    scheduler_job = Job()
    job_runner = SchedulerJobRunner(job=scheduler_job)
    job_runner._schedule_dag_run(dr, session)
    session.flush()
    tis = {ti.task_id: ti for ti in dr.get_task_instances(session=session)}
    assert tis[dummy1.task_id].state == State.SKIPPED
    assert tis[dummy2.task_id].state == State.SUCCESS
    # dummy3 should be skipped because dummy1 is skipped.
    assert tis[dummy3.task_id].state == State.SKIPPED

    def test_start_queued_dagruns_uses_latest_max_active_runs_from_dag_model(self, dag_maker, session):
        """
        Test that _start_queued_dagruns uses max_active_runs from DagModel (via dag_run)
        instead of stale SerializedDAG max_active_runs.

        This test verifies the fix where SerializedDAG may have stale max_active_runs,
        but DagModel has the latest value updated by version changes(versioned bundles). The scheduler should
        use the latest value from DagModel to respect user updates.
        """
        # Create a DAG with max_active_runs=1 initially
        with dag_maker(
            dag_id="test_max_active_runs_stale_serialized",
            max_active_runs=1,
            session=session,
        ) as dag:
            EmptyOperator(task_id="dummy_task")

        dag_model = dag_maker.dag_model
        assert dag_model.max_active_runs == 1

        # Create a SerializedDAG (which will have max_active_runs=1)
        # This simulates the SerializedDAG being created/updated from the DAG file
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job, executors=[self.null_exec])
        self.job_runner._create_dag_runs([dag_model], session)

        # Verify SerializedDAG has max_active_runs=1
        dag_run_1 = session.scalars(
            select(DagRun).where(DagRun.dag_id == dag.dag_id).order_by(DagRun.logical_date)
        ).first()
        assert dag_run_1 is not None
        serialized_dag = self.job_runner.scheduler_dag_bag.get_dag_for_run(dag_run_1, session=session)
        assert serialized_dag is not None
        assert serialized_dag.max_active_runs == 1

        # Now update DagModel.max_active_runs to 2 (simulating a versioned bundle update)
        # This is the latest value, but SerializedDAG still has the old value
        dag_model.max_active_runs = 2
        session.commit()
        session.refresh(dag_model)

        # Create 1 running dag run
        dag_run_1.state = DagRunState.RUNNING
        session.commit()

        # Create 1 queued dag run
        dag_run_2 = dag_maker.create_dagrun(
            run_id="test_run_2",
            state=DagRunState.QUEUED,
            run_type=DagRunType.SCHEDULED,
            session=session,
        )

        # Ensure dag_run_2 has the updated DagModel relationship loaded
        # The association proxy dag_run.max_active_runs accesses dag_model.max_active_runs
        # so we need to ensure the relationship is loaded
        session.refresh(dag_run_2)

        # Verify we have 1 running and 1 queued
        running_count = session.scalar(
            select(func.count())
            .select_from(DagRun)
            .where(DagRun.dag_id == dag.dag_id, DagRun.state == DagRunState.RUNNING)
        )
        queued_count = session.scalar(
            select(func.count())
            .select_from(DagRun)
            .where(DagRun.dag_id == dag.dag_id, DagRun.state == DagRunState.QUEUED)
        )
        assert running_count == 1
        assert queued_count == 1

        # The SerializedDAG still has max_active_runs=1 (stale)
        # But DagModel has max_active_runs=2 (latest)
        assert serialized_dag.max_active_runs == 1
        assert dag_model.max_active_runs == 2

        # Call _start_queued_dagruns
        # With the fix: Should start the queued run (using DagModel max_active_runs=2, active_runs=1 < 2)
        # Without the fix: Would block the queued run (using SerializedDAG max_active_runs=1, active_runs=1 >= 1)
        self.job_runner._start_queued_dagruns(session)
        session.flush()

        # Verify that the queued dag run started (proves it used DagModel.max_active_runs=2)
        dag_run_2 = session.get(DagRun, dag_run_2.id)
        assert dag_run_2.state == DagRunState.RUNNING, (
            "The queued dag run should have started because DagModel.max_active_runs=2 "
            "allows it (active_runs=1 < 2), even though SerializedDAG.max_active_runs=1 for that dagrun serdag version "
            "would have blocked it."
        )

        # Verify we now have 2 running dag runs
        running_count = session.scalar(
            select(func.count())
            .select_from(DagRun)
            .where(DagRun.dag_id == dag.dag_id, DagRun.state == DagRunState.RUNNING)
        )
        assert running_count == 2


@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_waits_until_assets_ready(session: Session, dag_maker):
    asset = Asset(uri="test://asset-and-time-waits", name="asset-and-time-waits")
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-waits",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset],
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date
    session.flush()

    SchedulerJobRunner(job=Job(), executors=[MockExecutor()])._create_dagruns_for_dags(
        cast("CommitProhibitorGuard", session), session
    )
    session.flush()

    assert session.scalar(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)) is None
    session.refresh(dag_model)
    assert dag_model.next_dagrun == logical_date
    assert dag_model.next_dagrun_create_after == logical_date


@pytest.mark.parametrize(
    ("asset_triggered", "asset_gated"),
    [
        pytest.param(True, False, id="asset-triggered"),
        pytest.param(False, True, id="asset-gated"),
    ],
)
@mock.patch.object(SerializedDagModel, "get_latest_serialized_dags", autospec=True)
def test_dags_needing_dagruns_routes_custom_timetable_by_behavior(
    mock_get_latest_serialized_dags, asset_triggered, asset_gated, session: Session, dag_maker
):
    asset = Asset(uri="test://custom-asset-scheduling", name="custom-asset-scheduling")
    with dag_maker(
        dag_id=f"custom-asset-scheduling-{asset_triggered}-{asset_gated}",
        schedule=[asset],
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun_create_after = timezone.utcnow() - timedelta(minutes=1)
    dag_model.timetable_asset_gated = asset_gated

    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    asset_event = AssetEvent(asset_id=asset_id, timestamp=timezone.utcnow())
    session.add(asset_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=asset_event.id,
        )
    )
    session.flush()

    timetable = MagicMock(spec=Timetable)
    timetable.asset_triggered = asset_triggered
    timetable.asset_gated = asset_gated
    timetable.asset_condition = ensure_serialized_asset(asset)
    serialized_dag = SimpleNamespace(
        dag_id=dag_model.dag_id,
        dag=SimpleNamespace(timetable=timetable),
    )
    mock_get_latest_serialized_dags.return_value = [serialized_dag]

    query, triggered_date_by_dag = DagModel.dags_needing_dagruns(session)

    # Both behaviors keep the Dag selected for run creation; only asset-triggered
    # timetables land in the asset-triggered bucket (gated Dags take the normal
    # scheduled path). The gated Dag is selected via its satisfied asset condition:
    # with timetable_asset_gated=True, being time-due alone would not select it.
    assert [model.dag_id for model in query.all()] == [dag_model.dag_id]
    assert (dag_model.dag_id in triggered_date_by_dag) is asset_triggered


@time_machine.travel("2026-03-29 18:30:00+00:00")
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_late_arrival_uses_oldest_pending_logical_date(
    session: Session, dag_maker
):
    asset = Asset(uri="test://asset-and-time-ready", name="asset-and-time-ready")
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    asset_created_at = pendulum.datetime(2026, 3, 29, 18, 30, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-ready",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset],
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date

    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    asset_event = AssetEvent(asset_id=asset_id, timestamp=asset_created_at)
    session.add(asset_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=asset_event.id,
            created_at=asset_created_at,
        )
    )
    session.flush()

    SchedulerJobRunner(job=Job(), executors=[MockExecutor()])._create_dagruns_for_dags(
        cast("CommitProhibitorGuard", session), session
    )
    session.flush()

    dag_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).one()
    assert dag_run.state == DagRunState.QUEUED
    assert dag_run.run_type == DagRunType.SCHEDULED
    assert dag_run.logical_date == logical_date
    assert (
        session.scalar(select(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id))
        is None
    )


@contextlib.contextmanager
def _capture_max_bind_params(session: Session):
    """Track the largest number of bind parameters sent in a single SQL statement."""
    counts: list[int] = [0]

    def _listener(conn, cursor, statement, parameters, context, executemany):
        if not executemany and parameters:
            counts.append(len(parameters))

    engine = session.get_bind()
    sa_event.listen(engine, "before_cursor_execute", _listener)
    try:
        yield counts
    finally:
        sa_event.remove(engine, "before_cursor_execute", _listener)


# Large enough that a literal IN list of queued events dwarfs any fixed-size query.
_MANY_QUEUED_EVENTS = 300


def _queue_many_asset_events(
    *,
    dag_id: str,
    asset_ids: list[int],
    timestamp: datetime.datetime,
    session: Session,
) -> None:
    events = [
        AssetEvent(asset_id=asset_id, timestamp=timestamp)
        for asset_id in asset_ids
        for _ in range(_MANY_QUEUED_EVENTS)
    ]
    session.add_all(events)
    session.flush()
    session.add_all(
        AssetDagRunQueue(asset_id=e.asset_id, target_dag_id=dag_id, asset_event_id=e.id) for e in events
    )
    session.flush()


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("batch_asset_events", [False, True])
def test_create_dagruns_asset_triggered_many_queued_events_no_literal_in(
    session: Session, dag_maker, monkeypatch, batch_asset_events: bool
):
    """Queued events must not be sent to the database as a literal list."""
    asset_1 = Asset(uri="test://many-events-1", name="many-events-1")
    asset_2 = Asset(uri="test://many-events-2", name="many-events-2")
    max_active_runs = 4  # Below the default per-loop run budget, so it is the effective limit.
    with dag_maker(
        dag_id="many-events-triggered",
        schedule=AssetTriggeredTimetable(assets=asset_1 & asset_2, batch_asset_events=batch_asset_events),
        max_active_runs=max_active_runs,
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    asset_ids = list(
        session.scalars(select(AssetModel.id).where(AssetModel.uri.in_([asset_1.uri, asset_2.uri])))
    )
    _queue_many_asset_events(
        dag_id=dag_model.dag_id,
        asset_ids=asset_ids,
        timestamp=timezone.utcnow(),
        session=session,
    )

    # Smaller than the number of queued events, so the cleanup spans several chunks.
    monkeypatch.setattr("airflow.jobs.scheduler_job_runner._ADRQ_DELETE_CHUNK_SIZE", 50)
    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor(do_update=False)])
    with _capture_max_bind_params(session) as param_counts:
        runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)
    session.flush()

    assert max(param_counts) < _MANY_QUEUED_EVENTS
    total = _MANY_QUEUED_EVENTS * len(asset_ids)
    runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
    consumed = {e.id for run in runs for e in run.consumed_asset_events}
    remaining = session.scalars(
        select(AssetDagRunQueue.asset_event_id).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id)
    ).all()
    if batch_asset_events:
        assert len(runs) == 1
        assert len(consumed) == total
    else:
        assert len(runs) == max_active_runs
        assert len(consumed) == max_active_runs
    assert consumed.isdisjoint(remaining)
    assert len(remaining) == total - len(consumed)


@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_gated_many_queued_events_no_literal_in(
    session: Session, dag_maker, monkeypatch
):
    """Queued events must not be sent to the database as a literal list."""
    asset_1 = Asset(uri="test://many-events-gated-1", name="many-events-gated-1")
    asset_2 = Asset(uri="test://many-events-gated-2", name="many-events-gated-2")
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    with dag_maker(
        dag_id="many-events-gated",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset_1, asset_2],
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date
    asset_ids = list(
        session.scalars(select(AssetModel.id).where(AssetModel.uri.in_([asset_1.uri, asset_2.uri])))
    )
    _queue_many_asset_events(
        dag_id=dag_model.dag_id,
        asset_ids=asset_ids,
        timestamp=logical_date,
        session=session,
    )

    # Smaller than the number of queued events, so the cleanup spans several chunks.
    monkeypatch.setattr("airflow.jobs.scheduler_job_runner._ADRQ_DELETE_CHUNK_SIZE", 50)
    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])
    with _capture_max_bind_params(session) as param_counts, assert_no_asset_event_materialization(session):
        runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    assert max(param_counts) < _MANY_QUEUED_EVENTS
    dag_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).one()
    assert len(dag_run.consumed_asset_events) == _MANY_QUEUED_EVENTS * len(asset_ids)
    assert (
        session.scalar(select(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id))
        is None
    )


@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("and_condition", [False, True], ids=["single-asset", "and-condition"])
def test_create_dagruns_asset_gated_dequeues_already_consumed_events(
    session: Session, dag_maker, and_condition
):
    assets = [
        Asset(uri=f"test://asset-gated-consumed-{suffix}", name=f"asset-gated-consumed-{suffix}")
        for suffix in (("a", "b") if and_condition else ("a",))
    ]
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    with dag_maker(
        dag_id="asset-gated-consumed",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=assets,
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    events = [
        AssetEvent(
            asset_id=session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri)),
            timestamp=logical_date,
        )
        for asset in assets
    ]
    session.add_all(events)
    session.flush()
    prior_run = dag_maker.create_dagrun(
        run_id="prior-consuming-run",
        logical_date=logical_date - timedelta(hours=1),
        data_interval=(logical_date - timedelta(hours=1), logical_date - timedelta(hours=1)),
    )
    # The first event was already consumed by an earlier run, but is still queued.
    prior_run.consumed_asset_events.append(events[0])
    session.add_all(
        AssetDagRunQueue(asset_id=event.asset_id, target_dag_id=dag_model.dag_id, asset_event_id=event.id)
        for event in events
    )
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date
    session.flush()

    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])
    runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    # No run is created and the schedule slot is kept. The stale row does not
    # make the Dag ready, so it stays queued...
    runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
    assert [run.run_id for run in runs] == ["prior-consuming-run"]
    session.refresh(dag_model)
    assert dag_model.next_dagrun == logical_date
    query = select(AssetDagRunQueue.asset_event_id).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id)
    assert set(session.scalars(query)) == {event.id for event in events}

    # ... until the Dag is processed. A fresh row stays.
    serdag = runner._get_current_dag(dag_id=dag_model.dag_id, session=session)
    assert serdag is not None
    assert runner._collect_gated_asset_events(dag=serdag, session=session) is None
    assert set(session.scalars(query)) == {event.id for event in events[1:]}


@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
@mock.patch("airflow.jobs.scheduler_job_runner._associate_asset_events_with_dag_run", autospec=True)
def test_create_dagruns_asset_gated_event_queued_during_association_waits_for_next_run(
    mock_associate_asset_events, session: Session, dag_maker
):
    asset = Asset(uri="test://asset-gated-late-event", name="asset-gated-late-event")
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    with dag_maker(
        dag_id="asset-gated-late-event",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset],
        ),
        catchup=True,
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    first_event = AssetEvent(asset_id=asset_id, timestamp=logical_date)
    session.add(first_event)
    session.flush()
    # The second event (queued while the run is being created) needs an ID above this Dag's first
    # event and below the other asset's event inserted next, so a cap taken from the highest event
    # ID overall would wrongly include it. Automatic ID assignment cannot produce that ID, so the
    # second event is inserted later with the ID of a placeholder created now. That ID is lower than
    # the highest assigned ID, so inserting it explicitly does not change the next automatic ID on
    # SQLite, Postgres or MySQL. The placeholder is deleted only after the other asset's event is
    # inserted, so databases that reuse the highest freed ID (SQLite) cannot hand it to that event.
    placeholder_event = AssetEvent(asset_id=asset_id, timestamp=logical_date)
    session.add(placeholder_event)
    session.flush()
    second_event_id = placeholder_event.id
    session.add(
        AssetDagRunQueue(asset_id=asset_id, target_dag_id=dag_model.dag_id, asset_event_id=first_event.id)
    )
    # An event outside this Dag's assets with the highest ID: it must not raise the cap
    # on what the run consumes.
    other_asset = AssetModel(
        name="asset-gated-late-event-other", uri="test://asset-gated-late-event-other", group="asset"
    )
    session.add(other_asset)
    session.flush()
    session.add(AssetEvent(asset_id=other_asset.id, timestamp=logical_date))
    session.flush()
    session.delete(placeholder_event)
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date
    session.flush()

    second_event_ids: list[int] = []

    def queue_second_event_then_associate(*, dag_run, asset_event_ids_select, session):
        if not second_event_ids:
            second_event = AssetEvent(id=second_event_id, asset_id=asset_id, timestamp=logical_date)
            session.add(second_event)
            session.flush()
            second_event_ids.append(second_event.id)
            session.add(
                AssetDagRunQueue(
                    asset_id=asset_id, target_dag_id=dag_model.dag_id, asset_event_id=second_event.id
                )
            )
            session.flush()
        return _associate_asset_events_with_dag_run(
            dag_run=dag_run,
            asset_event_ids_select=asset_event_ids_select,
            session=session,
        )

    mock_associate_asset_events.side_effect = queue_second_event_then_associate
    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])

    runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    first_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).one()
    assert [event.id for event in first_run.consumed_asset_events] == [first_event.id]
    query = select(AssetDagRunQueue.asset_event_id).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id)
    assert session.scalars(query).all() == second_event_ids

    runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id).order_by(DagRun.id)).all()
    assert len(runs) == 2
    assert [event.id for event in runs[1].consumed_asset_events] == second_event_ids
    assert session.scalars(query).all() == []


@time_machine.travel("2026-03-29 19:00:00+00:00")
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_late_arrival_consumes_only_one_slot(session: Session, dag_maker):
    asset = Asset(uri="test://asset-and-time-one-slot", name="asset-and-time-one-slot")
    first_logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    second_logical_date = pendulum.datetime(2026, 3, 29, 18, tz="UTC")
    asset_created_at = pendulum.datetime(2026, 3, 29, 19, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-one-slot",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("0 * * * *", timezone="UTC"),
            assets=[asset],
        ),
        catchup=True,
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = first_logical_date
    dag_model.next_dagrun_data_interval = (first_logical_date, first_logical_date)
    dag_model.next_dagrun_create_after = first_logical_date

    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    asset_event = AssetEvent(
        asset_id=asset_id,
        source_task_id="produce",
        source_dag_id="producer",
        source_run_id="producer_run",
        source_map_index=-1,
        timestamp=asset_created_at,
    )
    session.add(asset_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=asset_event.id,
            created_at=asset_created_at,
        )
    )
    session.flush()

    SchedulerJobRunner(job=Job(), executors=[MockExecutor()])._create_dagruns_for_dags(
        cast("CommitProhibitorGuard", session), session
    )
    session.flush()

    dag_runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
    assert len(dag_runs) == 1
    assert dag_runs[0].run_type == DagRunType.SCHEDULED
    assert dag_runs[0].logical_date == first_logical_date
    session.refresh(dag_model)
    assert dag_model.next_dagrun == second_logical_date
    assert dag_model.next_dagrun_create_after == second_logical_date


@time_machine.travel("2026-03-29 17:30:00+00:00")
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_respects_max_active_runs(session: Session, dag_maker):
    """
    Regression test: creating an asset-gated run must update exceeds_max_non_backfill
    so that a follow-up asset event does not bypass max_active_runs. The SQL filter in
    dags_needing_dagruns relies on DagModel.exceeds_max_non_backfill; if run creation
    skipped _set_exceeds_max_active_runs, the next loop would create a second run
    even though max_active_runs=1.
    """
    asset = Asset(uri="test://asset-and-time-max-active", name="asset-and-time-max-active")
    first_logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    first_event_at = pendulum.datetime(2026, 3, 29, 17, 0, 30, tz="UTC")
    second_event_at = pendulum.datetime(2026, 3, 29, 17, 1, 30, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-max-active",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset],
        ),
        max_active_runs=1,
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = first_logical_date
    dag_model.next_dagrun_data_interval = (first_logical_date, first_logical_date)
    dag_model.next_dagrun_create_after = first_logical_date

    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    first_event = AssetEvent(asset_id=asset_id, timestamp=first_event_at)
    session.add(first_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=first_event.id,
            created_at=first_event_at,
        )
    )
    session.flush()

    job_runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])
    job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    first_runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
    assert len(first_runs) == 1
    session.refresh(dag_model)
    # After creating the first run with max_active_runs=1, the DagModel must be flagged
    # as exceeding max active runs so dags_needing_dagruns excludes it in the next loop.
    assert dag_model.exceeds_max_non_backfill is True

    # Simulate next producer event: new ADRQ written while the first run is still queued.
    second_event = AssetEvent(asset_id=asset_id, timestamp=second_event_at)
    session.add(second_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=second_event.id,
            created_at=second_event_at,
        )
    )
    session.flush()

    job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    runs_after_second_loop = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).all()
    # Second loop must NOT create a new run because max_active_runs=1 is already saturated.
    assert len(runs_after_second_loop) == 1


@time_machine.travel("2026-03-29 17:30:00+00:00")
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_populates_consumed_asset_events(session: Session, dag_maker):
    """
    Regression test: asset-gated runs must carry the consumed AssetEvent rows on
    DagRun.consumed_asset_events so that triggering_asset_events templates,
    inlet_events callbacks, and the UI asset provenance section work the same way
    as asset-triggered runs do. Like asset-triggered runs with catchup off, events
    that predate the Dag scheduling on its assets are backlog and must be skipped.
    """
    asset = Asset(uri="test://asset-and-time-consumed", name="asset-and-time-consumed")
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    registered_at = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    backlog_event_at = pendulum.datetime(2026, 3, 29, 16, 30, tz="UTC")
    event_at = pendulum.datetime(2026, 3, 29, 17, 0, 30, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-consumed",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset],
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date
    session.scalars(
        select(DagScheduleAssetReference).where(DagScheduleAssetReference.dag_id == dag_model.dag_id)
    ).one().created_at = registered_at

    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    backlog_asset_event = AssetEvent(
        asset_id=asset_id,
        source_task_id="produce",
        source_dag_id="producer",
        source_run_id="producer_backlog_run",
        source_map_index=-1,
        timestamp=backlog_event_at,
    )
    asset_event = AssetEvent(
        asset_id=asset_id,
        source_task_id="produce",
        source_dag_id="producer",
        source_run_id="producer_run",
        source_map_index=-1,
        timestamp=event_at,
    )
    session.add_all([backlog_asset_event, asset_event])
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=asset_event.id,
            created_at=event_at,
        )
    )
    session.flush()

    SchedulerJobRunner(job=Job(), executors=[MockExecutor()])._create_dagruns_for_dags(
        cast("CommitProhibitorGuard", session), session
    )
    session.flush()

    dag_run = session.scalars(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)).one()
    # The asset event that satisfied the gate must be linked to the run for
    # provenance (triggering_asset_events template, callback context, UI); the
    # event from before the Dag scheduled on the asset must not.
    assert list(dag_run.consumed_asset_events) == [asset_event]


@time_machine.travel("2026-03-29 19:00:00+00:00")
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_does_not_reattribute_consumed_events(session: Session, dag_maker):
    """
    Regression test: each queued event must appear on exactly one run's
    consumed_asset_events, even when catchup includes unconsumed backlog events.
    """
    asset = Asset(uri="test://asset-and-time-no-reattribute", name="asset-and-time-no-reattribute")
    first_slot = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    first_event_at = pendulum.datetime(2026, 3, 29, 17, 2, tz="UTC")
    second_event_at = pendulum.datetime(2026, 3, 29, 18, 2, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-no-reattribute",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("0 * * * *", timezone="UTC"),
            assets=[asset],
        ),
        catchup=True,
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = first_slot
    dag_model.next_dagrun_data_interval = (first_slot, first_slot)
    dag_model.next_dagrun_create_after = first_slot

    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    first_event = AssetEvent(
        asset_id=asset_id,
        source_task_id="produce",
        source_dag_id="producer",
        source_run_id="producer_run_1",
        source_map_index=-1,
        timestamp=first_event_at,
    )
    session.add(first_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=first_event.id,
            created_at=first_event_at,
        )
    )
    session.flush()

    job_runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])
    job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    second_event = AssetEvent(
        asset_id=asset_id,
        source_task_id="produce",
        source_dag_id="producer",
        source_run_id="producer_run_2",
        source_map_index=-1,
        timestamp=second_event_at,
    )
    session.add(second_event)
    session.flush()
    session.add(
        AssetDagRunQueue(
            asset_id=asset_id,
            target_dag_id=dag_model.dag_id,
            asset_event_id=second_event.id,
            created_at=second_event_at,
        )
    )
    session.flush()

    job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)
    session.flush()

    runs = session.scalars(
        select(DagRun).where(DagRun.dag_id == dag_model.dag_id).order_by(DagRun.logical_date)
    ).all()
    assert len(runs) == 2
    assert list(runs[0].consumed_asset_events) == [first_event]
    assert list(runs[1].consumed_asset_events) == [second_event]


@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_create_dagruns_asset_and_time_rechecks_locked_adrq_rows(session: Session, dag_maker):
    asset_1 = Asset(uri="test://asset-and-time-locked-1", name="asset-and-time-locked-1")
    asset_2 = Asset(uri="test://asset-and-time-locked-2", name="asset-and-time-locked-2")
    logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-locked",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=asset_1 & asset_2,
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    dag_model = dag_maker.dag_model
    dag_model.next_dagrun = logical_date
    dag_model.next_dagrun_data_interval = (logical_date, logical_date)
    dag_model.next_dagrun_create_after = logical_date
    asset_1_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset_1.uri))
    asset_2_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset_2.uri))
    event_1 = AssetEvent(asset_id=asset_1_id, timestamp=timezone.utcnow())
    event_2 = AssetEvent(asset_id=asset_2_id, timestamp=timezone.utcnow())
    session.add_all([event_1, event_2])
    session.flush()
    session.add_all(
        [
            AssetDagRunQueue(
                asset_id=asset_1_id,
                target_dag_id=dag_model.dag_id,
                asset_event_id=event_1.id,
                created_at=timezone.utcnow(),
            ),
            AssetDagRunQueue(
                asset_id=asset_2_id,
                target_dag_id=dag_model.dag_id,
                asset_event_id=event_2.id,
                created_at=timezone.utcnow(),
            ),
        ]
    )
    session.flush()

    job_runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])

    def _lock_only_selected_row(query, **_):
        if query.column_descriptions and query.column_descriptions[0].get("entity") is AssetDagRunQueue:
            return query.where(AssetDagRunQueue.asset_id == asset_1_id)
        return query

    with patch("airflow.jobs.scheduler_job_runner.with_row_locks", side_effect=_lock_only_selected_row):
        job_runner._create_dagruns_for_dags(cast("CommitProhibitorGuard", session), session)

    assert session.scalar(select(DagRun).where(DagRun.dag_id == dag_model.dag_id)) is None

    remaining_adrq_asset_ids = set(
        session.scalars(
            select(AssetDagRunQueue.asset_id).where(AssetDagRunQueue.target_dag_id == dag_model.dag_id)
        )
    )
    assert remaining_adrq_asset_ids == {asset_1_id, asset_2_id}


@time_machine.travel("2026-03-29 22:40:00+00:00")
@pytest.mark.usefixtures("disable_load_example")
@pytest.mark.need_serialized_dag
def test_dags_needing_dagruns_asset_and_time_missing_assets_do_not_starve_time_dags(
    session: Session, dag_maker
):
    asset = Asset(uri="test://asset-and-time-starvation", name="asset-and-time-starvation")
    gated_logical_date = pendulum.datetime(2026, 3, 29, 17, tz="UTC")
    time_logical_date = pendulum.datetime(2026, 3, 29, 18, tz="UTC")
    with dag_maker(
        dag_id="asset-and-time-starvation",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("* * * * *", timezone="UTC"),
            assets=[asset],
        ),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    gated_dag_model = dag_maker.dag_model
    gated_dag_model.next_dagrun = gated_logical_date
    gated_dag_model.next_dagrun_data_interval = (gated_logical_date, gated_logical_date)
    gated_dag_model.next_dagrun_create_after = gated_logical_date

    with dag_maker(
        dag_id="pure-time-after-gated",
        schedule=CronTriggerTimetable("* * * * *", timezone="UTC"),
        session=session,
    ):
        EmptyOperator(task_id="dummy_task")
    time_dag_model = dag_maker.dag_model
    time_dag_model.next_dagrun = time_logical_date
    time_dag_model.next_dagrun_data_interval = (time_logical_date, time_logical_date)
    time_dag_model.next_dagrun_create_after = time_logical_date
    session.flush()

    with mock.patch.object(DagModel, "NUM_DAGS_PER_DAGRUN_QUERY", 1):
        query, _ = DagModel.dags_needing_dagruns(session)

    # The gated Dag has no queued assets, so it must not occupy the (mocked to 1)
    # query limit slot even though its slot sorts first; the time Dag gets it.
    assert [dag_model.dag_id for dag_model in query.all()] == [time_dag_model.dag_id]


class TestSchedulerJobQueriesCount:
    """
    These tests are designed to detect changes in the number of queries for
    different DAG files. These tests allow easy detection when a change is
    made that affects the performance of the SchedulerJob.
    """

    scheduler_job: Job | None

    @pytest.fixture(autouse=True)
    def per_test(self) -> Generator:
        _clean_db()

        yield

        _clean_db()

    @pytest.mark.parametrize(
        ("expected_query_count", "dag_count", "task_count"),
        [
            (23, 1, 1),  # One DAG with one task per DAG file.
            (23, 1, 5),  # One DAG with five tasks per DAG file.
            (149, 10, 10),  # 10 DAGs with 10 tasks per DAG file.
        ],
    )
    def test_execute_queries_count_with_harvested_dags(
        self, expected_query_count, dag_count, task_count, testing_dag_bundle
    ):
        with (
            mock.patch.dict(
                "os.environ",
                {
                    "PERF_DAGS_COUNT": str(dag_count),
                    "PERF_TASKS_COUNT": str(task_count),
                    "PERF_START_AGO": "1d",
                    "PERF_SCHEDULE_INTERVAL": "30m",
                    "PERF_SHAPE": "no_structure",
                },
            ),
            conf_vars(
                {
                    ("scheduler", "use_job_schedule"): "True",
                    ("core", "load_examples"): "False",
                    # For longer running tests under heavy load, the min_serialized_dag_update_interval
                    # might kick-in and re-retrieve the record.
                    # This will increase the count of serliazied_dag.py.get() count.
                    # That's why we keep the values high
                    ("core", "min_serialized_dag_update_interval"): "100",
                }
            ),
        ):
            dagruns = []
            dagbag = DagBag(dag_folder=ELASTIC_DAG_FILE)
            sync_bag_to_db(dagbag, "testing", None)

            for i, dag in enumerate(dagbag.dags.values()):
                dr = create_scheduler_dag(dag).create_dagrun(
                    state=State.RUNNING,
                    run_id=f"{DagRunType.MANUAL.value}__{i}",
                    run_after=pendulum.datetime(2025, 1, 1, tz="UTC"),
                    run_type=DagRunType.MANUAL,
                    triggered_by=DagRunTriggeredByType.TEST,
                )
                dagruns.append(dr)
                for ti in dr.get_task_instances():
                    ti.set_state(state=State.SCHEDULED)

            scheduler_job = Job()
            scheduler_job.heartbeat = mock.MagicMock()
            self.job_runner = SchedulerJobRunner(
                job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
            )

            with assert_queries_count(expected_query_count, margin=15):
                with mock.patch.object(
                    DagRun, DagRun.get_running_dag_runs_to_examine.__name__
                ) as mock_dagruns:
                    query = MagicMock()
                    query.all.return_value = dagruns
                    mock_dagruns.return_value = query

                    self.job_runner._run_scheduler_loop()

    @pytest.mark.flaky(reruns=3, reruns_delay=5)
    @pytest.mark.parametrize(
        ("expected_query_counts", "dag_count", "task_count", "start_ago", "schedule", "shape"),
        [
            # One DAG with one task per DAG file.
            ([10, 10, 10, 10], 1, 1, "1d", "None", "no_structure"),
            ([10, 10, 10, 10], 1, 1, "1d", "None", "linear"),
            ([24, 14, 14, 14], 1, 1, "1d", "@once", "no_structure"),
            ([24, 14, 14, 14], 1, 1, "1d", "@once", "linear"),
            ([24, 26, 29, 32], 1, 1, "1d", "30m", "no_structure"),
            ([24, 26, 29, 32], 1, 1, "1d", "30m", "linear"),
            ([24, 26, 29, 32], 1, 1, "1d", "30m", "binary_tree"),
            ([24, 26, 29, 32], 1, 1, "1d", "30m", "star"),
            ([24, 26, 29, 32], 1, 1, "1d", "30m", "grid"),
            # One DAG with five tasks per DAG file.
            ([10, 10, 10, 10], 1, 5, "1d", "None", "no_structure"),
            ([10, 10, 10, 10], 1, 5, "1d", "None", "linear"),
            ([24, 14, 14, 14], 1, 5, "1d", "@once", "no_structure"),
            ([25, 15, 15, 15], 1, 5, "1d", "@once", "linear"),
            ([24, 26, 29, 32], 1, 5, "1d", "30m", "no_structure"),
            ([25, 28, 32, 36], 1, 5, "1d", "30m", "linear"),
            ([25, 28, 32, 36], 1, 5, "1d", "30m", "binary_tree"),
            ([25, 28, 32, 36], 1, 5, "1d", "30m", "star"),
            ([25, 28, 32, 36], 1, 5, "1d", "30m", "grid"),
            # 10 DAGs with 10 tasks per DAG file.
            ([10, 10, 10, 10], 10, 10, "1d", "None", "no_structure"),
            ([10, 10, 10, 10], 10, 10, "1d", "None", "linear"),
            ([229, 80, 79, 79], 10, 10, "1d", "@once", "no_structure"),
            ([239, 95, 95, 95], 10, 10, "1d", "@once", "linear"),
            ([217, 119, 119, 119], 10, 10, "1d", "30m", "no_structure"),
            ([2227, 145, 145, 145], 10, 10, "1d", "30m", "linear"),
            ([227, 139, 139, 139], 10, 10, "1d", "30m", "binary_tree"),
            ([227, 139, 139, 139], 10, 10, "1d", "30m", "star"),
            ([227, 259, 259, 259], 10, 10, "1d", "30m", "grid"),
        ],
    )
    def test_process_dags_queries_count(
        self, expected_query_counts, dag_count, task_count, start_ago, schedule, shape, testing_dag_bundle
    ):
        with (
            mock.patch.dict(
                "os.environ",
                {
                    "PERF_DAGS_COUNT": str(dag_count),
                    "PERF_TASKS_COUNT": str(task_count),
                    "PERF_START_AGO": start_ago,
                    "PERF_SCHEDULE_INTERVAL": schedule,
                    "PERF_SHAPE": shape,
                },
            ),
            conf_vars(
                {
                    ("scheduler", "use_job_schedule"): "True",
                    # For longer running tests under heavy load, the min_serialized_dag_update_interval
                    # might kick-in and re-retrieve the record.
                    # This will increase the count of serliazied_dag.py.get() count.
                    # That's why we keep the values high
                    ("core", "min_serialized_dag_update_interval"): "100",
                }
            ),
        ):
            dagbag = DagBag(dag_folder=ELASTIC_DAG_FILE)
            sync_bag_to_db(dagbag, "testing", None)

            scheduler_job = Job(job_type=SchedulerJobRunner.job_type)
            scheduler_job.heartbeat = mock.MagicMock()
            self.job_runner = SchedulerJobRunner(
                job=scheduler_job, num_runs=1, executors=[MockExecutor(do_update=False)]
            )

            failures = []  # Collects assertion errors and report all of them at the end.
            message = "Expected {expected_count} query, but got {current_count} located at:"
            for expected_query_count in expected_query_counts:
                with create_session() as session:
                    try:
                        with assert_queries_count(expected_query_count, message_fmt=message, margin=15):
                            self.job_runner._do_scheduling(session)
                    except AssertionError as e:
                        failures.append(str(e))
            if failures:
                prefix = "Collected database query count mismatches:"
                joined = "\n\n".join(failures)
                raise AssertionError(f"{prefix}\n\n{joined}")


def test_mark_backfills_completed(dag_maker, session):
    clear_db_backfills()
    with dag_maker(serialized=True, dag_id="test_mark_backfills_completed", schedule="@daily") as dag:
        BashOperator(task_id="hi", bash_command="echo hi")
    b = _create_backfill(
        dag_id=dag.dag_id,
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        reverse=False,
        triggering_user_name="test_user",
        dag_run_conf={},
    )
    session.expunge_all()
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._mark_backfills_complete()
    b = session.get(Backfill, b.id)
    assert b.completed_at is None
    session.expunge_all()
    drs = session.scalars(select(DagRun).where(DagRun.dag_id == dag.dag_id))
    for dr in drs:
        dr.state = DagRunState.SUCCESS
    session.commit()
    runner._mark_backfills_complete()
    b = session.get(Backfill, b.id)
    assert b.completed_at.timestamp() > 0


def test_mark_backfills_complete_skips_initializing_backfill(dag_maker, session):
    clear_db_backfills()
    dag_id = "test_backfill_race_lifecycle"
    with dag_maker(serialized=True, dag_id=dag_id, schedule="@daily"):
        BashOperator(task_id="hi", bash_command="echo hi")
    b = Backfill(
        dag_id=dag_id,
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    session.add(b)
    session.commit()
    backfill_id = b.id
    session.expunge_all()
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._mark_backfills_complete()
    b = session.get(Backfill, backfill_id)
    assert b.completed_at is None
    session.expunge_all()
    dr = DagRun(
        dag_id=dag_id,
        run_id="backfill__2021-01-01T00:00:00+00:00",
        run_type=DagRunType.BACKFILL_JOB,
        logical_date=pendulum.parse("2021-01-01"),
        data_interval=(pendulum.parse("2021-01-01"), pendulum.parse("2021-01-02")),
        run_after=pendulum.parse("2021-01-02"),
        state=DagRunState.SUCCESS,
        backfill_id=backfill_id,
    )
    session.add(dr)
    session.flush()
    session.add(
        BackfillDagRun(
            backfill_id=backfill_id,
            dag_run_id=dr.id,
            logical_date=pendulum.parse("2021-01-01"),
            sort_ordinal=1,
        )
    )
    session.commit()
    session.expunge_all()
    runner._mark_backfills_complete()
    b = session.get(Backfill, backfill_id)
    assert b.completed_at is not None


def test_mark_backfills_complete_cleans_orphan_after_cutoff(dag_maker, session):
    """Backfill with no BackfillDagRun rows older than 2 minutes should be auto-completed."""
    clear_db_backfills()
    dag_id = "test_backfill_orphan_cleanup"
    with dag_maker(serialized=True, dag_id=dag_id, schedule="@daily"):
        BashOperator(task_id="hi", bash_command="echo hi")
    b = Backfill(
        dag_id=dag_id,
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    session.add(b)
    session.commit()
    backfill_id = b.id
    session.expunge_all()
    # Travel 3 minutes into the future so the backfill is past the 2-minute cutoff
    with time_machine.travel(pendulum.now("UTC").add(minutes=3), tick=False):
        runner = SchedulerJobRunner(
            job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
        )
        runner._mark_backfills_complete()
    b = session.get(Backfill, backfill_id)
    assert b.completed_at is not None


def test_mark_backfills_complete_keeps_old_backfill_with_running_dagruns(dag_maker, session):
    """Old backfill (>2 min) with running DagRuns must NOT be marked complete."""
    clear_db_backfills()
    dag_id = "test_backfill_old_with_runs"
    with dag_maker(serialized=True, dag_id=dag_id, schedule="@daily"):
        BashOperator(task_id="hi", bash_command="echo hi")
    b = Backfill(
        dag_id=dag_id,
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    session.add(b)
    session.commit()
    backfill_id = b.id
    dr = DagRun(
        dag_id=dag_id,
        run_id="backfill__2021-01-01T00:00:00+00:00",
        run_type=DagRunType.BACKFILL_JOB,
        logical_date=pendulum.parse("2021-01-01"),
        data_interval=(pendulum.parse("2021-01-01"), pendulum.parse("2021-01-02")),
        run_after=pendulum.parse("2021-01-02"),
        state=DagRunState.RUNNING,
        backfill_id=backfill_id,
    )
    session.add(dr)
    session.flush()
    session.add(
        BackfillDagRun(
            backfill_id=backfill_id,
            dag_run_id=dr.id,
            logical_date=pendulum.parse("2021-01-01"),
            sort_ordinal=1,
        )
    )
    session.commit()
    session.expunge_all()
    # Travel 3 minutes into the future; backfill is old but has a RUNNING DagRun
    with time_machine.travel(pendulum.now("UTC").add(minutes=3), tick=False):
        runner = SchedulerJobRunner(
            job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
        )
        runner._mark_backfills_complete()
    b = session.get(Backfill, backfill_id)
    assert b.completed_at is None


def test_mark_backfills_complete_young_backfill_with_finished_runs(dag_maker, session):
    """Young backfill (<2 min) with all SUCCESS DagRuns completes immediately."""
    clear_db_backfills()
    dag_id = "test_backfill_young_finished"
    with dag_maker(serialized=True, dag_id=dag_id, schedule="@daily"):
        BashOperator(task_id="hi", bash_command="echo hi")
    b = Backfill(
        dag_id=dag_id,
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    session.add(b)
    session.commit()
    backfill_id = b.id
    dr = DagRun(
        dag_id=dag_id,
        run_id="backfill__2021-01-01T00:00:00+00:00",
        run_type=DagRunType.BACKFILL_JOB,
        logical_date=pendulum.parse("2021-01-01"),
        data_interval=(pendulum.parse("2021-01-01"), pendulum.parse("2021-01-02")),
        run_after=pendulum.parse("2021-01-02"),
        state=DagRunState.SUCCESS,
        backfill_id=backfill_id,
    )
    session.add(dr)
    session.flush()
    session.add(
        BackfillDagRun(
            backfill_id=backfill_id,
            dag_run_id=dr.id,
            logical_date=pendulum.parse("2021-01-01"),
            sort_ordinal=1,
        )
    )
    session.commit()
    session.expunge_all()
    # No time travel — backfill was just created, should still complete
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._mark_backfills_complete()
    b = session.get(Backfill, backfill_id)
    assert b.completed_at is not None


def test_mark_backfills_complete_multiple_independent(dag_maker, session):
    """Two backfills: one finished, one running — only the finished one completes."""
    clear_db_backfills()
    with dag_maker(serialized=True, dag_id="dag_finished", schedule="@daily"):
        BashOperator(task_id="hi", bash_command="echo hi")
    with dag_maker(serialized=True, dag_id="dag_running", schedule="@daily"):
        BashOperator(task_id="hi", bash_command="echo hi")
    b_finished = Backfill(
        dag_id="dag_finished",
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    b_running = Backfill(
        dag_id="dag_running",
        from_date=pendulum.parse("2021-01-01"),
        to_date=pendulum.parse("2021-01-03"),
        max_active_runs=10,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.NONE,
    )
    session.add_all([b_finished, b_running])
    session.commit()
    finished_id = b_finished.id
    running_id = b_running.id
    # Finished backfill: SUCCESS DagRun
    dr1 = DagRun(
        dag_id="dag_finished",
        run_id="backfill__2021-01-01T00:00:00+00:00",
        run_type=DagRunType.BACKFILL_JOB,
        logical_date=pendulum.parse("2021-01-01"),
        data_interval=(pendulum.parse("2021-01-01"), pendulum.parse("2021-01-02")),
        run_after=pendulum.parse("2021-01-02"),
        state=DagRunState.SUCCESS,
        backfill_id=finished_id,
    )
    session.add(dr1)
    session.flush()
    session.add(
        BackfillDagRun(
            backfill_id=finished_id,
            dag_run_id=dr1.id,
            logical_date=pendulum.parse("2021-01-01"),
            sort_ordinal=1,
        )
    )
    # Running backfill: RUNNING DagRun
    dr2 = DagRun(
        dag_id="dag_running",
        run_id="backfill__2021-01-01T00:00:00+00:00",
        run_type=DagRunType.BACKFILL_JOB,
        logical_date=pendulum.parse("2021-01-01"),
        data_interval=(pendulum.parse("2021-01-01"), pendulum.parse("2021-01-02")),
        run_after=pendulum.parse("2021-01-02"),
        state=DagRunState.RUNNING,
        backfill_id=running_id,
    )
    session.add(dr2)
    session.flush()
    session.add(
        BackfillDagRun(
            backfill_id=running_id,
            dag_run_id=dr2.id,
            logical_date=pendulum.parse("2021-01-01"),
            sort_ordinal=1,
        )
    )
    session.commit()
    session.expunge_all()
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._mark_backfills_complete()
    b_finished = session.get(Backfill, finished_id)
    b_running = session.get(Backfill, running_id)
    assert b_finished.completed_at is not None
    assert b_running.completed_at is None


class Key1Mapper(CorePartitionMapper):
    """Partition Mapper that returns only key-1 as downstream key"""

    def to_downstream(self, key: str) -> str:
        return "key-1"


def _find_registered_custom_partition_mapper(import_string: str) -> type[CorePartitionMapper]:
    if import_string == qualname(Key1Mapper):
        return Key1Mapper
    raise ValueError(f"unexpected class {import_string!r}")


@pytest.fixture
def custom_partition_mapper_patch() -> Callable[[], ExitStack]:
    def _patch() -> ExitStack:
        stack = ExitStack()
        for mock_target in [
            "airflow.serialization.encoders.find_registered_custom_partition_mapper",
            "airflow.serialization.decoders.find_registered_custom_partition_mapper",
        ]:
            stack.enter_context(
                mock.patch(
                    mock_target,
                    _find_registered_custom_partition_mapper,
                )
            )
        return stack

    return _patch


def _produce_and_register_asset_event(
    *,
    dag_id: str,
    asset: Asset,
    partition_key: str,
    session: Session,
    dag_maker: DagMaker,
    expected_partition_key: str | None = None,
    partition_date: datetime.datetime | None = None,
) -> AssetPartitionDagRun:
    if expected_partition_key is None:
        expected_partition_key = partition_key

    with dag_maker(dag_id=dag_id, schedule=PartitionedAtRuntime(), session=session) as dag:
        EmptyOperator(task_id="hi", outlets=[asset])

    dr = dag_maker.create_dagrun(
        partition_key=partition_key,
        partition_date=partition_date,
        session=session,
    )
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    serialized_outlets = dag.get_task("hi").outlets

    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[o.asprofile() for o in serialized_outlets],
        outlet_events=[],
        session=session,
    )
    session.commit()

    event = session.scalar(
        select(AssetEvent).where(
            AssetEvent.source_dag_id == dag.dag_id,
            AssetEvent.source_run_id == dr.run_id,
        )
    )
    assert event is not None
    assert event.partition_key == partition_key

    apdr = session.scalar(
        select(AssetPartitionDagRun)
        .join(
            PartitionedAssetKeyLog,
            PartitionedAssetKeyLog.asset_partition_dag_run_id == AssetPartitionDagRun.id,
        )
        .where(PartitionedAssetKeyLog.asset_event_id == event.id)
    )
    assert apdr is not None
    assert apdr.created_dag_run_id is None
    assert apdr.partition_key == expected_partition_key

    return apdr


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize(
    ("mapper", "expected_partition_key", "expected_partition_date"),
    [
        pytest.param(IdentityMapper(), "2026-10-16T12:00:00", None, id="identity"),
        pytest.param(StartOfDayMapper(), "2026-10-16", pendulum.datetime(2026, 10, 16, tz="UTC"), id="daily"),
    ],
)
# Payload fields resemble native event fields to prove metadata cannot select the event type or partition.
@pytest.mark.parametrize(
    (
        "event",
        "expected_native_key",
        "expected_ordinary_candidate",
        "expected_created_dag_ids",
        "expected_run_count",
    ),
    [
        pytest.param(
            TriggerEvent({"type": "AssetTriggerEvent", "partition_key": "payload-only"}),
            None,
            True,
            set(),
            0,
            id="ordinary",
        ),
        pytest.param(
            AssetTriggerEvent({"type": "AssetTriggerEvent", "partition_key": "payload-only"}),
            None,
            True,
            set(),
            0,
            id="asset-without-partition",
        ),
        pytest.param(
            AssetTriggerEvent(
                {"type": "AssetTriggerEvent", "partition_key": "payload-only"},
                partition_key="2026-10-16T12:00:00",
            ),
            "2026-10-16T12:00:00",
            False,
            {"watcher-partitioned-consumer"},
            1,
            id="partitioned",
        ),
    ],
)
def test_watcher_event_creates_partitioned_consumer_run(
    dag_maker,
    session,
    mapper,
    expected_partition_key,
    expected_partition_date,
    event,
    expected_native_key,
    expected_ordinary_candidate,
    expected_created_dag_ids,
    expected_run_count,
):
    asset = Asset(name="watcher-partitioned-asset")
    dag_id = "watcher-partitioned-consumer"
    with dag_maker(
        dag_id=dag_id,
        schedule=PartitionedAssetTimetable(
            assets=asset,
            default_partition_mapper=mapper,
        ),
        session=session,
    ):
        EmptyOperator(task_id="consume")
    ordinary_dag_id = "watcher-ordinary-consumer"
    with dag_maker(dag_id=ordinary_dag_id, schedule=asset, session=session):
        EmptyOperator(task_id="consume")
    session.commit()

    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    asset_model = session.scalar(select(AssetModel).where(AssetModel.name == asset.name))
    asset_model.add_trigger(trigger, "partition-watcher")
    session.flush()
    Trigger.submit_event(trigger.id, event, session=session)
    session.flush()

    asset_event = session.scalar(select(AssetEvent).where(AssetEvent.asset_id == asset_model.id))
    assert asset_event.partition_key == expected_native_key
    assert asset_event.extra == {"from_trigger": True, "payload": event.payload}
    ordinary_candidate = session.scalar(
        select(AssetDagRunQueue).where(AssetDagRunQueue.target_dag_id == ordinary_dag_id)
    )
    assert (ordinary_candidate is not None) is expected_ordinary_candidate
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == expected_created_dag_ids
    runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id)).all()
    assert len(runs) == expected_run_count
    for run in runs:
        assert run.partition_key == expected_partition_key
        assert run.logical_date is None
        assert run.state == DagRunState.QUEUED
        assert [event.id for event in run.consumed_asset_events] == [asset_event.id]
        assert run.partition_date == expected_partition_date


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("batch_asset_events", [True, False])
def test_partitioned_batch_asset_events(dag_maker: DagMaker, session: Session, batch_asset_events: bool):
    asset = Asset(name="partitioned-batch-asset")
    dag_id = "partitioned-batch-consumer"
    with dag_maker(
        dag_id=dag_id,
        schedule=PartitionedAssetTimetable(assets=asset, batch_asset_events=batch_asset_events),
        session=session,
    ):
        EmptyOperator(task_id="task")
    session.commit()
    apdrs = [
        _produce_and_register_asset_event(
            dag_id=f"partitioned-batch-producer-{index}",
            asset=asset,
            partition_key="key-1",
            session=session,
            dag_maker=dag_maker,
        )
        for index in range(2)
    ]
    expected_count = 1 if batch_asset_events else 2
    assert len({apdr.id for apdr in apdrs}) == expected_count

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == {dag_id}
    dag_runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id)).all()
    assert len(dag_runs) == expected_count
    assert len({run.run_id for run in dag_runs}) == expected_count
    assert {apdr.created_dag_run_id for apdr in apdrs} == {run.id for run in dag_runs}
    assert [len(run.consumed_asset_events) for run in dag_runs] == [2 // expected_count] * expected_count
    assert len({event.id for run in dag_runs for event in run.consumed_asset_events}) == 2


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("custom_grouping", [False, True])
@pytest.mark.parametrize("batch_asset_events", [True, False])
@pytest.mark.parametrize("event_spacing", [timedelta(0), timedelta(seconds=1)])
def test_non_partitioned_batch_asset_events(
    dag_maker: DagMaker,
    session: Session,
    batch_asset_events: bool,
    event_spacing: timedelta,
    custom_grouping,
    mocker,
):
    asset = Asset(name="batch-consumer-asset")
    with dag_maker(
        dag_id="batch-consumer",
        schedule=AssetTriggeredTimetable(assets=asset, batch_asset_events=batch_asset_events),
        session=session,
    ):
        EmptyOperator(task_id="task")
    session.commit()
    dag_model = session.get(DagModel, "batch-consumer")
    asset_model = session.scalar(select(AssetModel).where(AssetModel.uri == asset.uri))
    assert dag_model is not None
    assert asset_model is not None
    base = timezone.parse("2026-10-01T00:00:00+00:00")
    events = [
        AssetEvent(asset_id=asset_model.id, timestamp=base + index * event_spacing) for index in range(2)
    ]
    session.add_all(events)
    session.flush()
    session.add_all(
        AssetDagRunQueue(asset_id=asset_model.id, target_dag_id=dag_model.dag_id, asset_event_id=event.id)
        for event in events
    )
    session.flush()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    if custom_grouping:
        mocker.patch.object(
            CoreAssetTriggeredTimetable,
            "group_asset_events",
            autospec=True,
            return_value=[(base.add(hours=1), events)],
        )
    runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)
    session.flush()

    dag_runs = session.scalars(
        select(DagRun).where(DagRun.dag_id == dag_model.dag_id).order_by(DagRun.id)
    ).all()
    expected_events = [events] if batch_asset_events or custom_grouping else [[event] for event in events]
    assert [{event.id for event in run.consumed_asset_events} for run in dag_runs] == [
        {event.id for event in group} for group in expected_events
    ]
    expected_run_dates = (
        [base.add(hours=1)]
        if custom_grouping
        else [max(event.timestamp for event in group) for group in expected_events]
    )
    assert [run.run_after for run in dag_runs] == expected_run_dates
    assert len({run.run_id for run in dag_runs}) == len(expected_events)
    assert all(
        run.run_type == DagRunType.ASSET_TRIGGERED and run.state == DagRunState.QUEUED for run in dag_runs
    )
    assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)
    assert session.scalar(
        select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_model.dag_id)
    ) == len(expected_events)


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("catchup", [False, True])
@pytest.mark.parametrize(
    ("max_active_runs", "run_budget", "first_count"), [(1, 10, 1), (10, 1, 1), (3, 2, 2)]
)
def test_unbatched_asset_runs_drain_backlog_within_limits(
    dag_maker, session, monkeypatch, catchup, max_active_runs, run_budget, first_count
):
    monkeypatch.setattr(DagModel, "NUM_DAGS_PER_DAGRUN_QUERY", run_budget)
    asset = Asset(name="bounded-events")
    dag_id = "bounded-consumer"
    with dag_maker(
        dag_id=dag_id,
        schedule=AssetTriggeredTimetable(assets=asset, batch_asset_events=False),
        max_active_runs=max_active_runs,
        catchup=catchup,
        session=session,
    ):
        EmptyOperator(task_id="consume")
    session.commit()
    dag_model = session.get(DagModel, dag_id)
    asset_model = session.scalar(select(AssetModel).where(AssetModel.uri == asset.uri))
    timestamp = timezone.parse("2026-10-01T00:00:00Z")
    events = [AssetEvent(asset_id=asset_model.id, timestamp=timestamp) for _ in range(3)]
    session.add_all(events)
    session.flush()
    queued_events = events[:1] if catchup else events
    session.add_all(
        AssetDagRunQueue(asset_id=asset_model.id, target_dag_id=dag_id, asset_event_id=event.id)
        for event in queued_events
    )
    session.flush()
    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor(do_update=False)])
    runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)
    session.flush()
    runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id).order_by(DagRun.id)).all()
    assert len(runs) == first_count
    assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) > 0
    if first_count == max_active_runs:
        runner._create_dag_runs_asset_triggered(dag_models=[dag_model], session=session)
        assert (
            session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_id))
            == first_count
        )

    for _ in range(3):
        for run in runs:
            run.state = DagRunState.SUCCESS
        session.flush()
        query, triggered_dates = DagModel.dags_needing_dagruns(session=session)
        runner._create_dag_runs_asset_triggered(
            dag_models=[model for model in query.all() if model.dag_id in triggered_dates], session=session
        )
        session.flush()
        runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id).order_by(DagRun.id)).all()
        # Every queued row points at an event not consumed yet.
        consumed_ids = {event.id for run in runs for event in run.consumed_asset_events}
        assert consumed_ids.isdisjoint(session.scalars(select(AssetDagRunQueue.asset_event_id)))

    assert [run.consumed_asset_events for run in runs] == [[event] for event in events]
    assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0


@pytest.mark.need_serialized_dag
def test_unbatched_catchup_backlog_drains_with_multi_asset_condition(dag_maker, session, monkeypatch):
    monkeypatch.setattr(DagModel, "NUM_DAGS_PER_DAGRUN_QUERY", 1)
    # Asset A is scheduled on through an alias, so its backlog can only be matched via the alias.
    asset_a_model = AssetModel(name="backlog-a", uri="test://backlog-a", group="asset")
    alias_model = AssetAliasModel(name="backlog-a-alias", group="asset")
    alias_model.assets.append(asset_a_model)
    session.add_all([asset_a_model, alias_model])
    session.flush()
    asset_b = Asset(name="backlog-b")
    dag_id = "backlog-and-consumer"
    with dag_maker(
        dag_id=dag_id,
        schedule=AssetTriggeredTimetable(
            assets=AssetAlias(name=alias_model.name, group=alias_model.group) & asset_b,
            batch_asset_events=False,
        ),
        catchup=True,
        session=session,
    ):
        EmptyOperator(task_id="consume")
    session.commit()
    a_id = asset_a_model.id
    b_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset_b.uri))
    assert set(
        session.scalars(
            select(DagScheduleAssetReference.asset_id).where(DagScheduleAssetReference.dag_id == dag_id)
        )
    ) == {b_id}
    timestamp = timezone.parse("2026-10-01T00:00:00Z")
    a1, b1, a2, b2 = events = [
        AssetEvent(asset_id=asset_id, timestamp=timestamp + timedelta(minutes=i))
        for i, asset_id in enumerate([a_id, b_id, a_id, b_id])
    ]
    for event in (a1, a2):
        event.source_aliases.append(alias_model)
    session.add_all(events)
    session.flush()
    # Only the first event of each asset is queued; the rest is backlog.
    session.add_all(
        AssetDagRunQueue(asset_id=event.asset_id, target_dag_id=dag_id, asset_event_id=event.id)
        for event in (a1, b1)
    )
    session.flush()

    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor(do_update=False)])
    for _ in range(4):
        query, triggered_dates = DagModel.dags_needing_dagruns(session=session)
        runner._create_dag_runs_asset_triggered(
            dag_models=[model for model in query.all() if model.dag_id in triggered_dates], session=session
        )
        session.flush()

    # The backlog drains one event per run while the condition holds. The last
    # event of B waits for a new event of A, as it would without catchup.
    runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id).order_by(DagRun.id)).all()
    assert [run.consumed_asset_events for run in runs] == [[a1], [b1], [a2]]
    assert session.scalars(select(AssetDagRunQueue.asset_event_id)).all() == [b2.id]


@pytest.mark.need_serialized_dag
@mock.patch.object(DagModel, "NUM_DAGS_PER_DAGRUN_QUERY", 3)
@pytest.mark.parametrize("batch_first_dag", [False, True])
def test_asset_runs_share_creation_budget(dag_maker, session, batch_first_dag):
    asset = Asset(name="shared-budget")
    dag_ids = ["budget-consumer-1", "budget-consumer-2"]
    for dag_id in dag_ids:
        with dag_maker(
            dag_id=dag_id,
            schedule=AssetTriggeredTimetable(
                assets=asset, batch_asset_events=batch_first_dag and dag_id == dag_ids[0]
            ),
            session=session,
        ):
            EmptyOperator(task_id="consume")
    session.commit()
    asset_model = session.scalar(select(AssetModel).where(AssetModel.uri == asset.uri))
    events = [
        AssetEvent(asset_id=asset_model.id, timestamp=timezone.parse("2026-10-01T00:00:00Z"))
        for _ in range(3)
    ]
    session.add_all(events)
    session.flush()
    session.add_all(
        AssetDagRunQueue(asset_id=asset_model.id, target_dag_id=dag_id, asset_event_id=event.id)
        for dag_id in dag_ids
        for event in events
    )
    session.flush()
    query, triggered_dates = DagModel.dags_needing_dagruns(session=session)
    models = [model for model in query.all() if model.dag_id in triggered_dates]
    assert {model.dag_id for model in models} == set(dag_ids)
    runner = SchedulerJobRunner(job=Job(), executors=[MockExecutor(do_update=False)])
    runner._create_dag_runs_asset_triggered(dag_models=models, session=session)
    session.flush()
    counts = dict(session.execute(select(DagRun.dag_id, func.count()).group_by(DagRun.dag_id)).all())
    assert counts == dict.fromkeys(dag_ids, 1)
    assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == (2 if batch_first_dag else 4)


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("batch_asset_events", [False, True])
def test_asset_triggered_dag_with_invalid_params_does_not_block_others(
    dag_maker: DagMaker, session: Session, batch_asset_events: bool
):
    asset = Asset(name="invalid-params-asset")
    dag_ids = ["invalid-params-consumer", "healthy-consumer"]
    for dag_id in dag_ids:
        with dag_maker(
            dag_id=dag_id,
            schedule=AssetTriggeredTimetable(assets=asset, batch_asset_events=batch_asset_events),
            session=session,
        ):
            EmptyOperator(task_id="task")
            if dag_id == "invalid-params-consumer":
                # Bypass the parse-time check: simulates a Dag serialized before the stricter validation.
                dag_maker.dag.params["d"] = Param("garbage", type="string", format="date-time")
    session.commit()
    asset_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset.uri))
    event = AssetEvent(asset_id=asset_id, timestamp=timezone.utcnow() + timedelta(seconds=1))
    session.add(event)
    session.flush()
    session.add_all(
        AssetDagRunQueue(asset_id=asset_id, target_dag_id=dag_id, asset_event_id=event.id)
        for dag_id in dag_ids
    )
    session.flush()
    dag_models = session.scalars(select(DagModel).where(DagModel.dag_id.in_(dag_ids))).all()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._create_dag_runs_asset_triggered(dag_models=dag_models, session=session)
    session.flush()

    def count_runs(dag_id):
        return session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_id))

    assert count_runs("healthy-consumer") == 1
    assert count_runs("invalid-params-consumer") == 0
    queued = session.scalars(
        select(AssetDagRunQueue.target_dag_id).where(AssetDagRunQueue.target_dag_id.in_(dag_ids))
    ).all()
    assert queued == ["invalid-params-consumer"]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize(
    "scheduling_state",
    [DagSchedulingState.DRAINING, DagSchedulingState.PAUSED],
)
def test_partitioned_asset_dag_run_waits_while_not_active_and_fires_on_resume(
    dag_maker: DagMaker, session: Session, scheduling_state: DagSchedulingState
):
    """
    A pending APDR is frozen while its Dag is paused or draining, not consumed.

    The run it would have created is deferred rather than dropped, so reactivating the
    Dag fires it on the next tick.
    """
    asset = Asset(name="asset")
    consumer_dag_id = "inactive-asset-event-consumer"
    with dag_maker(
        dag_id=consumer_dag_id,
        schedule=PartitionedAssetTimetable(assets=asset),
        session=session,
    ):
        EmptyOperator(task_id="consumer")
    session.commit()

    # Ordering is load-bearing: the asset event must be produced while the Dag is still
    # active, because AssetManager.register_asset_change skips inactive Dags entirely.
    # Pausing first would leave no APDR at all and the assertions below would pass
    # vacuously.
    apdr = _produce_and_register_asset_event(
        dag_id="inactive-asset-event-producer",
        asset=asset,
        partition_key="partition",
        session=session,
        dag_maker=dag_maker,
    )
    dag_model = session.get(DagModel, consumer_dag_id)
    assert dag_model is not None
    dag_model.set_scheduling_state(scheduling_state)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert partition_dags == set()
    assert apdr.created_dag_run_id is None

    # The APDR is deferred, not dropped: a rollup that was already satisfiable before the
    # pause fires as soon as the Dag is active again.
    dag_model.set_scheduling_state(DagSchedulingState.ACTIVE)
    session.commit()

    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == {consumer_dag_id}
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_asset_dag_run_is_not_created_after_a_drain_completes(
    dag_maker: DagMaker, session: Session
):
    """
    Completing a drain must not hand the drained Dag a fresh partition-driven run.

    ``_finalize_draining_dags`` converges draining to paused in one step, so a pending
    APDR that the draining filter had been holding would otherwise become eligible the
    instant the drain finished -- against the very Dag the operator just drained.
    """
    asset = Asset(name="asset")
    consumer_dag_id = "drained-asset-event-consumer"
    with dag_maker(
        dag_id=consumer_dag_id,
        schedule=PartitionedAssetTimetable(assets=asset),
        session=session,
    ):
        EmptyOperator(task_id="consumer")
    session.commit()

    apdr = _produce_and_register_asset_event(
        dag_id="drained-asset-event-producer",
        asset=asset,
        partition_key="partition",
        session=session,
        dag_maker=dag_maker,
    )
    dag_model = session.get(DagModel, consumer_dag_id)
    assert dag_model is not None
    dag_model.set_scheduling_state(DagSchedulingState.DRAINING)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == set()

    # The Dag has no unfinished runs, so the drain converges to paused on this tick.
    runner._finalize_draining_dags(session=session)
    assert dag_model.scheduling_state == DagSchedulingState.PAUSED
    session.flush()

    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == set()
    assert apdr.created_dag_run_id is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_with_invalid_params_keeps_its_apdr_pending(dag_maker: DagMaker, session: Session):
    asset = Asset(name="partitioned-invalid-params-asset")
    bad_dag_id = "partitioned-invalid-params-consumer"
    for dag_id in (bad_dag_id, "partitioned-healthy-consumer"):
        with dag_maker(dag_id=dag_id, schedule=PartitionedAssetTimetable(assets=asset), session=session):
            EmptyOperator(task_id="task")
            if dag_id == bad_dag_id:
                dag_maker.dag.params["d"] = Param("garbage", type="string", format="date-time")
    session.commit()
    _produce_and_register_asset_event(
        dag_id="partitioned-invalid-params-producer",
        asset=asset,
        partition_key="key-1",
        session=session,
        dag_maker=dag_maker,
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == {
        bad_dag_id,
        "partitioned-healthy-consumer",
    }

    def count_runs(dag_id):
        return session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_id))

    assert count_runs("partitioned-healthy-consumer") == 1
    assert count_runs(bad_dag_id) == 0
    bad_apdr = session.scalar(
        select(AssetPartitionDagRun).where(AssetPartitionDagRun.target_dag_id == bad_dag_id)
    )
    assert bad_apdr is not None
    assert bad_apdr.created_dag_run_id is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partitioned_dag_run_with_invalid_mapping(dag_maker: DagMaker, session: Session):
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="asset-event-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=StartOfHourMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    with dag_maker(
        dag_id="asset-event-producer",
        schedule=CronPartitionTimetable("* * * * *", timezone="UTC"),
        session=session,
    ) as dag:
        EmptyOperator(task_id="hi", outlets=[asset_1])

    partition_key = "an invalid key for HourlyMapper"
    dr = dag_maker.create_dagrun(partition_key=partition_key, session=session)
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    serialized_outlets = dag.get_task("hi").outlets
    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[o.asprofile() for o in serialized_outlets],
        outlet_events=[],
        session=session,
    )
    session.commit()
    event = session.scalar(
        select(AssetEvent).where(
            AssetEvent.source_dag_id == dag.dag_id,
            AssetEvent.source_run_id == dr.run_id,
        )
    )
    assert event is not None
    assert event.partition_key == partition_key
    apdr = session.scalar(
        select(AssetPartitionDagRun)
        .join(
            PartitionedAssetKeyLog,
            PartitionedAssetKeyLog.asset_partition_dag_run_id == AssetPartitionDagRun.id,
        )
        .where(PartitionedAssetKeyLog.asset_event_id == event.id)
    )
    assert apdr is None

    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    assert len(partition_dags) == 0
    assert partition_dags == set()

    audit_log = session.scalar(select(Log))
    assert audit_log is not None
    assert audit_log.extra == (
        "Could not map partition_key 'an invalid key for HourlyMapper' "
        "for asset (name='asset-1', uri='asset-1') in target Dag 'asset-event-consumer'. "
        "This likely indicates that the partition mapper in the target Dag is misconfigured or "
        "does not support this partition key.\n"
        "ValueError: time data 'an invalid key for HourlyMapper' does not match format '%Y-%m-%dT%H:%M:%S'"
    )


@pytest.mark.db_test
def test_create_dag_runs_partitioned_timetable_skips_when_next_fields_none(session):
    """
    Partitioned timetables may leave next_dagrun / next_dagrun_create_after unset when no run is due.
    The scheduler must skip the Dag without resolving its serialized definition AND log why,
    so operators can diagnose a Dag held by a misconfigured timetable.
    """
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    dag_model = MagicMock()
    dag_model.dag_id = "partitioned-skip-no-next-fields"
    dag_model.exceeds_max_non_backfill = False
    dag_model.next_dagrun = None
    dag_model.timetable_partitioned = True
    dag_model.next_dagrun_create_after = None
    dag_model.next_dagrun_partition_key = None
    dag_model.max_active_runs = 16
    dag_model.allowed_run_types = None

    # ``LoggingMixin.log`` is a property that lazily fills ``_log``; preload the
    # cache with a mock so the log-emission can be asserted by call signature.
    runner._log = mock.MagicMock()
    with mock.patch.object(runner, "_get_current_dag") as mock_get_dag:
        runner._create_dag_runs([dag_model], session)

    mock_get_dag.assert_not_called()
    # Operator-visibility invariant: the skip must log why, not silently swallow.
    assert runner._log.error.mock_calls == [
        mock.call(
            "dag_model.next_dagrun_partition_key is None; expected str",
            dag_id="partitioned-skip-no-next-fields",
        )
    ]


@pytest.mark.db_test
def test_create_dag_runs_partitioned_timetable_proceeds_when_partition_key_set(session):
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    dag_model = MagicMock()
    dag_model.dag_id = "partitioned-proceed-with-partition-key"
    dag_model.exceeds_max_non_backfill = False
    dag_model.next_dagrun = None
    dag_model.timetable_partitioned = True
    dag_model.next_dagrun_create_after = None
    dag_model.next_dagrun_partition_key = "partition-a"
    dag_model.max_active_runs = 16
    dag_model.allowed_run_types = None

    with mock.patch.object(runner, "_get_current_dag", return_value=None) as mock_get_dag:
        runner._create_dag_runs([dag_model], session)

    mock_get_dag.assert_called_once()


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_run_with_customized_mapper(
    dag_maker: DagMaker,
    session: Session,
    custom_partition_mapper_patch: Callable[[], ExitStack],
):
    asset_1 = Asset(name="asset-1")

    # Consumer Dag "asset-event-consumer"
    with custom_partition_mapper_patch():
        with dag_maker(
            dag_id="asset-event-consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset_1,
                # Most users should use the partition mapper provided by the task-SDK.
                # Advanced users can import from core and register their own partition mapper
                # via an Airflow plugin.
                # We intentionally exclude core mappers from the public typing
                # so standard users don't accidentally rely on internal implementations.
                default_partition_mapper=Key1Mapper(),  # type: ignore[arg-type]
            ),
            session=session,
        ):
            EmptyOperator(task_id="hi")
        session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    with custom_partition_mapper_patch():
        apdr = _produce_and_register_asset_event(
            dag_id="asset-event-producer",
            asset=asset_1,
            partition_key="this-is-not-key-1-before-mapped",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="key-1",
        )
        with assert_no_asset_event_materialization(session):
            partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    # Since asset event for Asset(name="asset-2") with key "key-1" has not yet been created,
    # no Dag run will be created
    assert apdr.created_dag_run_id is not None
    assert len(partition_dags) == 1
    assert partition_dags == {"asset-event-consumer"}

    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    asset_event = dag_run.consumed_asset_events[0]
    assert asset_event.source_task_id == "hi"
    assert asset_event.source_dag_id == "asset-event-producer"
    assert asset_event.source_run_id == "test"


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_consumer_dag_run_partition_date_identity_passthrough(dag_maker: DagMaker, session: Session):
    """IdentityMapper can't reconstruct a date from its key, so the scheduler resolver falls
    back to the producer's source date carried on the APDR and stamps it on the consumer DagRun.

    Temporal and composite mappers are resolved by the scheduler via to_partition_date (covered
    by the partition_mapper and resolver tests); this exercises the IdentityMapper carry, which
    is the one case the scheduler cannot resolve from the key alone.
    """
    asset_1 = Asset(name="asset-1")
    source_partition_date = pendulum.datetime(2026, 5, 20, 1, 0, 0, tz="UTC")

    with dag_maker(
        dag_id="asset-event-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=IdentityMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="asset-event-producer",
        asset=asset_1,
        partition_key="2026-05-20T01:00:00",
        partition_date=source_partition_date,
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2026-05-20T01:00:00",
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert partition_dags == {"asset-event-consumer"}

    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    assert dag_run.partition_key == "2026-05-20T01:00:00"
    assert dag_run.partition_date == source_partition_date


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch.object(SchedulerJobRunner, "_resolve_partition_date", autospec=True, return_value=None)
def test_consumer_dag_run_partition_date_not_masked_when_resolver_suppresses(
    mock_resolve, dag_maker: DagMaker, session: Session
):
    """A carried IdentityMapper date must not mask a resolver suppression.

    When temporal mappers feeding the same APDR conflict (or one raises), the resolver
    deliberately returns None and logs it; the carried date is only ever applied inside the
    resolver, never at the call site. Here the APDR carries a date (IdentityMapper) but the
    resolver returns None, and the consumer DagRun's partition_date must stay None — a
    regression re-adding a call-site fallback to ``apdr.partition_date`` would fail this.
    """
    asset_1 = Asset(name="asset-1")
    source_partition_date = pendulum.datetime(2026, 5, 20, 1, 0, 0, tz="UTC")

    with dag_maker(
        dag_id="asset-event-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=IdentityMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="asset-event-producer",
        asset=asset_1,
        partition_key="2026-05-20T01:00:00",
        partition_date=source_partition_date,
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2026-05-20T01:00:00",
    )
    session.refresh(apdr)
    # The IdentityMapper carry is stored on the APDR...
    assert apdr.partition_date == source_partition_date

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    assert dag_run.partition_key == "2026-05-20T01:00:00"
    # ...but the resolver suppressed a date, so the call site must NOT substitute the carry.
    assert dag_run.partition_date is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_consumer_dag_run_partition_date_none_for_non_temporal_mapper(
    dag_maker: DagMaker,
    session: Session,
    custom_partition_mapper_patch: Callable[[], ExitStack],
):
    """For mappers that aren't temporal/identity, the consumer DagRun's partition_date stays None."""
    asset_1 = Asset(name="asset-1")

    with custom_partition_mapper_patch():
        with dag_maker(
            dag_id="asset-event-consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset_1,
                default_partition_mapper=Key1Mapper(),  # type: ignore[arg-type]
            ),
            session=session,
        ):
            EmptyOperator(task_id="hi")
        session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    with custom_partition_mapper_patch():
        apdr = _produce_and_register_asset_event(
            dag_id="asset-event-producer",
            asset=asset_1,
            partition_key="this-is-not-key-1-before-mapped",
            partition_date=pendulum.datetime(2026, 5, 20, 1, 0, 0, tz="UTC"),
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="key-1",
        )
        runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    assert dag_run.partition_key == "key-1"
    assert dag_run.partition_date is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_consumer_dag_run_partition_date_is_none_when_source_has_no_date(
    dag_maker: DagMaker, session: Session
):
    """When the producer DagRun has no partition_date, IdentityMapper passes None through."""
    asset_1 = Asset(name="asset-1")

    with dag_maker(
        dag_id="asset-event-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=IdentityMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="asset-event-producer",
        asset=asset_1,
        partition_key="2026-05-20T01:00:00",
        partition_date=None,
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2026-05-20T01:00:00",
    )
    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    assert dag_run.partition_key == "2026-05-20T01:00:00"
    assert dag_run.partition_date is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_consumer_dag_run_partition_date_is_none_when_task_key_diverges(
    dag_maker: DagMaker, session: Session
):
    """A task-emitted partition_key differing from the DagRun's drops the source date.

    The producer DagRun carries a partition_date, but the task emits an outlet event with a
    different partition_key. The run-level date refers to the run-level key, so it must not be
    carried onto the divergent partition: the APDR (and the consumer DagRun created from it) keep
    partition_date None even though the producer run had one.
    """
    asset_1 = Asset(name="asset-1")

    with dag_maker(
        dag_id="asset-event-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=IdentityMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    with dag_maker(
        dag_id="asset-event-producer",
        schedule=PartitionedAtRuntime(),
        session=session,
    ) as dag:
        EmptyOperator(task_id="hi", outlets=[asset_1])

    dr = dag_maker.create_dagrun(
        partition_key="scheduler-key",
        partition_date=pendulum.datetime(2026, 5, 20, 1, 0, 0, tz="UTC"),
        session=session,
    )
    [ti] = dr.get_task_instances(session=session)
    session.commit()

    serialized_outlets = dag.get_task("hi").outlets
    TaskInstance.register_asset_changes_in_db(
        ti=ti,
        task_outlets=[o.asprofile() for o in serialized_outlets],
        outlet_events=[
            {
                "dest_asset_key": {"name": "asset-1", "uri": "asset-1"},
                "extra": {},
                "partition_key": "task-key",
            },
        ],
        session=session,
    )
    session.commit()

    event = session.scalar(
        select(AssetEvent).where(
            AssetEvent.source_dag_id == dag.dag_id,
            AssetEvent.source_run_id == dr.run_id,
        )
    )
    assert event is not None
    assert event.partition_key == "task-key"

    apdr = session.scalar(
        select(AssetPartitionDagRun)
        .join(
            PartitionedAssetKeyLog,
            PartitionedAssetKeyLog.asset_partition_dag_run_id == AssetPartitionDagRun.id,
        )
        .where(PartitionedAssetKeyLog.asset_event_id == event.id)
    )
    assert apdr is not None
    # Divergent key → the threaded source date is dropped to None at APDR creation.
    assert apdr.partition_key == "task-key"
    assert apdr.partition_date is None

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    assert dag_run.partition_key == "task-key"
    assert dag_run.partition_date is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_consumer_dag_listen_to_two_partitioned_asset(
    dag_maker: DagMaker,
    session: Session,
):
    asset_1 = Asset(name="asset-1")
    asset_2 = Asset(name="asset-2")

    # Consumer Dag "asset-event-consumer"
    with dag_maker(
        dag_id="asset-event-consumer",
        schedule=PartitionedAssetTimetable(
            assets=(Asset.ref(uri="asset-1") & Asset.ref(name="asset-2")),
            default_partition_mapper=IdentityMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    # Check whether we are ready to create Dag run for "asset-event-consumer"
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="asset-event-producer-1",
        asset=asset_1,
        partition_key="key-1",
        session=session,
        dag_maker=dag_maker,
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    # Since asset event for Asset(name="asset-2") with key "key-1" has not yet been created,
    # no Dag run will be created
    assert apdr.created_dag_run_id is None
    assert len(partition_dags) == 0
    assert partition_dags == set()

    apdr = _produce_and_register_asset_event(
        dag_id="asset-event-producer-2",
        asset=asset_2,
        partition_key="key-2",
        session=session,
        dag_maker=dag_maker,
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    # Since asset event for Asset(name="asset-2") with key "key-1" has not yet been created,
    # (the one created was Asset(name="asset-2") with key "key-2")
    # no Dag run will be created
    assert apdr.created_dag_run_id is None
    assert len(partition_dags) == 0
    assert partition_dags == set()

    apdr = _produce_and_register_asset_event(
        dag_id="asset-event-producer-3",
        asset=asset_2,
        partition_key="key-1",
        session=session,
        dag_maker=dag_maker,
    )
    # Now the asset event for Asset(name="asset-2") with key "key-1" is created,
    # the Dag run should be created
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert len(partition_dags) == 1
    assert partition_dags == {"asset-event-consumer"}

    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    for asset_event in dag_run.consumed_asset_events:
        assert asset_event.source_task_id == "hi"
        assert "asset-event-producer-" in asset_event.source_dag_id
        assert asset_event.source_run_id == "test"


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@time_machine.travel("2026-11-12T12:00:00+00:00", tick=False)
@conf_vars(
    {
        ("scheduler", "batch_asset_events"): "True",
        ("scheduler", "pending_partitioned_dag_run_timeout"): '{"dependency-edit-consumer": 60}',
    }
)
def test_partition_wait_warning_after_dependency_edit_clears_when_real_run_is_created(
    dag_maker: DagMaker, session: Session
):
    asset_a = Asset(name="dependency-edit-a")
    asset_b = Asset(name="dependency-edit-b")
    dag_id = "dependency-edit-consumer"
    with dag_maker(dag_id=dag_id, schedule=PartitionedAssetTimetable(assets=asset_a), session=session):
        EmptyOperator(task_id="consumer")
    session.commit()

    # B already has an event, but this Dag did not depend on B when it arrived.
    with dag_maker(
        dag_id="dependency-edit-producer-b-early", schedule=PartitionedAtRuntime(), session=session
    ) as producer_dag:
        EmptyOperator(task_id="hi", outlets=[asset_b])
    producer_run = dag_maker.create_dagrun(partition_key="waiting-partition", session=session)
    [producer_ti] = producer_run.get_task_instances(session=session)
    session.commit()
    TaskInstance.register_asset_changes_in_db(
        ti=producer_ti,
        task_outlets=[outlet.asprofile() for outlet in producer_dag.get_task("hi").outlets],
        outlet_events=[],
        session=session,
    )
    session.commit()
    historical_b_event = session.scalar(
        select(AssetEvent).where(
            AssetEvent.source_dag_id == producer_dag.dag_id,
            AssetEvent.source_run_id == producer_run.run_id,
        )
    )
    assert historical_b_event is not None
    assert historical_b_event.partition_key == "waiting-partition"
    assert (
        session.scalar(select(AssetPartitionDagRun).where(AssetPartitionDagRun.target_dag_id == dag_id))
        is None
    )
    assert (
        session.scalar(
            select(PartitionedAssetKeyLog).where(
                PartitionedAssetKeyLog.asset_event_id == historical_b_event.id
            )
        )
        is None
    )

    with dag_maker(
        dag_id=dag_id, schedule=PartitionedAssetTimetable(assets=asset_a & asset_b), session=session
    ):
        EmptyOperator(task_id="consumer")
    session.commit()
    # The new B reference is bulk-inserted, so B's AssetModel may still be cached here with the
    # scheduled_dags it loaded before the edit. In production a new session handles the event.
    session.expire_all()

    apdr = _produce_and_register_asset_event(
        dag_id="dependency-edit-producer-a",
        asset=asset_a,
        partition_key="waiting-partition",
        session=session,
        dag_maker=dag_maker,
    )
    assert (
        session.scalar(
            select(PartitionedAssetKeyLog).where(
                PartitionedAssetKeyLog.asset_partition_dag_run_id == apdr.id,
                PartitionedAssetKeyLog.asset_id == historical_b_event.asset_id,
            )
        )
        is None
    )
    session.add(DagWarning(dag_id, "non-existent pool", "Unrelated warning"))
    session.commit()
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == set()
    session.commit()

    with time_machine.travel("2026-11-12T12:01:01+00:00", tick=False):
        runner._asset_partition_wait_monitor.check()
        warning_query = select(DagWarning).where(
            DagWarning.dag_id == dag_id, DagWarning.warning_type == "asset partition pending"
        )
        assert session.scalar(warning_query) is not None
        assert session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_id)) == 0

        resumed_apdr = _produce_and_register_asset_event(
            dag_id="dependency-edit-producer-b",
            asset=asset_b,
            partition_key="waiting-partition",
            session=session,
            dag_maker=dag_maker,
        )
        assert resumed_apdr.id == apdr.id
        assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == {dag_id}
        session.commit()

        runner._asset_partition_wait_monitor.check()

    assert session.scalar(warning_query) is None
    dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id))
    assert dag_run is not None
    assert dag_run.state == DagRunState.QUEUED
    assert dag_run.partition_key == "waiting-partition"
    assert len(dag_run.consumed_asset_events) == 2
    assert historical_b_event.id not in {event.id for event in dag_run.consumed_asset_events}
    assert (
        session.scalar(
            select(DagWarning.message).where(
                DagWarning.dag_id == dag_id, DagWarning.warning_type == "non-existent pool"
            )
        )
        == "Unrelated warning"
    )


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partitioned_dag_run_rollup_holds_until_window_complete(
    dag_maker: DagMaker,
    session: Session,
):
    """A rollup APDR stays pending until every upstream key in the window has arrived."""
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    # First minute key arrives — only 1 / 60 upstream keys, so the APDR must
    # not fire yet.
    apdr = _produce_and_register_asset_event(
        dag_id="rollup-producer-0",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()

    # Send the remaining 59 minute keys — once all 60 are present the rollup is
    # satisfied and the APDR creates its Dag run on the next tick.
    for minute in range(1, 60):
        _produce_and_register_asset_event(
            dag_id=f"rollup-producer-{minute}",
            asset=asset_1,
            partition_key=f"2024-01-01T00:{minute:02d}:00",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="2024-01-01T00",
        )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert partition_dags == {"rollup-consumer"}


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partitioned_dag_run_segment_rollup_holds_until_all_segments_arrive(
    dag_maker: DagMaker,
    session: Session,
):
    """
    A categorical (segment) rollup fires once every declared segment has arrived.

    ``RollupMapper(FixedKeyMapper("all_regions"), SegmentWindow([...]))`` collapses
    each region key onto a single ``all_regions`` partition, so all three events
    accumulate into one APDR, and holds the downstream run until ``us``, ``eu``,
    and ``apac`` are all present.
    """
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="segment-rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=FixedKeyMapper("all_regions"),
                window=SegmentWindow(["us", "eu", "apac"]),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    # First region arrives — only 1 / 3 segments, so the APDR must not fire.
    # Every region collapses onto the single ``all_regions`` partition.
    apdr = _produce_and_register_asset_event(
        dag_id="segment-producer-us",
        asset=asset_1,
        partition_key="us",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="all_regions",
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()

    # The remaining two regions arrive — once all three segments are present the
    # rollup is satisfied and the APDR creates its Dag run on the next tick. All
    # three events share the one ``all_regions`` APDR.
    for region in ("eu", "apac"):
        sibling = _produce_and_register_asset_event(
            dag_id=f"segment-producer-{region}",
            asset=asset_1,
            partition_key=region,
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="all_regions",
        )
        assert sibling.id == apdr.id
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert apdr.partition_key == "all_regions"
    assert partition_dags == {"segment-rollup-consumer"}


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partitioned_dag_run_rollup_minimum_count_negative_fires_with_tolerated_gaps(
    dag_maker: DagMaker,
    session: Session,
):
    """``MinimumCount(-3)`` fires once at most 3 of the 60 expected keys are still missing."""
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
                wait_policy=MinimumCount(-3),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    # 56 of 60 keys arrive — still 4 short of the 57-key threshold, so the APDR
    # must not fire yet.
    apdr = None
    for minute in range(56):
        apdr = _produce_and_register_asset_event(
            dag_id=f"rollup-producer-{minute}",
            asset=asset_1,
            partition_key=f"2024-01-01T00:{minute:02d}:00",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="2024-01-01T00",
        )
    assert apdr is not None
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()

    # One more key arrives, bringing the matched count to 57 (= 60 - 3). The
    # policy's tolerance is met and the Dag run is created on the next tick.
    _produce_and_register_asset_event(
        dag_id="rollup-producer-56",
        asset=asset_1,
        partition_key="2024-01-01T00:56:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert partition_dags == {"rollup-consumer"}


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partitioned_dag_run_rollup_minimum_count_fires_when_threshold_met(
    dag_maker: DagMaker,
    session: Session,
):
    """``MinimumCount(5)`` fires as soon as 5 of the 60 expected keys arrive."""
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
                wait_policy=MinimumCount(5),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    # 4 of 60 keys arrive — one short of the 5-key threshold, so the APDR
    # must not fire yet.
    apdr = None
    for minute in range(4):
        apdr = _produce_and_register_asset_event(
            dag_id=f"rollup-producer-{minute}",
            asset=asset_1,
            partition_key=f"2024-01-01T00:{minute:02d}:00",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="2024-01-01T00",
        )
    assert apdr is not None
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()

    # The 5th key arrives and the threshold is met; the Dag run is created on
    # the next tick even though 55 of the 60 expected keys are still missing.
    _produce_and_register_asset_event(
        dag_id="rollup-producer-4",
        asset=asset_1,
        partition_key="2024-01-01T00:04:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert partition_dags == {"rollup-consumer"}


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_run_rollup_treats_mapper_exception_as_not_satisfied(
    dag_maker: DagMaker,
    session: Session,
):
    """
    A misconfigured rollup mapper that raises during status evaluation must not crash
    the scheduler tick — the asset is treated as not-yet-satisfied, the APDR remains
    pending, and the exception is logged in the scheduler log.
    """
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="rollup-producer-0",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )

    with mock.patch.object(
        WaitPolicy,
        "is_satisfied_by_keys",
        side_effect=RuntimeError("misconfigured rollup mapper"),
    ):
        partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partitioned_dag_run_rollup_survives_scheduler_restart_partial_arrival(
    dag_maker: DagMaker,
    session: Session,
):
    """
    Rollup completion is driven by PAKL rows (the source of truth), not by any
    in-memory scheduler state.  After a simulated scheduler restart, a brand new
    SchedulerJobRunner instance can pick up where the previous one left off and
    fire the Dag run once all upstream keys have arrived.
    """
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    # --- First scheduler process: send 30 of 60 required minute keys ---
    runner_1 = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="rollup-producer-0",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )
    for minute in range(1, 30):
        _produce_and_register_asset_event(
            dag_id=f"rollup-producer-{minute}",
            asset=asset_1,
            partition_key=f"2024-01-01T00:{minute:02d}:00",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="2024-01-01T00",
        )

    partition_dags = runner_1._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None, "APDR must not fire with only 30 of 60 keys"
    assert partition_dags == set()

    # --- Simulate scheduler restart: expire session state, create new runner ---
    session.expire_all()
    del runner_1

    runner_2 = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    # Send the remaining 30 minute keys (total 60 distinct).
    for minute in range(30, 60):
        _produce_and_register_asset_event(
            dag_id=f"rollup-producer-{minute}",
            asset=asset_1,
            partition_key=f"2024-01-01T00:{minute:02d}:00",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="2024-01-01T00",
        )

    partition_dags = runner_2._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None, (
        "APDR must fire once all 60 upstream keys have arrived, even after a scheduler restart"
    )
    assert partition_dags == {"rollup-consumer"}


def _add_pending_apdrs(*, dag_id: str, count: int, session: Session) -> list[int]:
    """Insert *count* pending APDRs for *dag_id*, with no key logs, and return their ids."""
    apdrs = [AssetPartitionDagRun(target_dag_id=dag_id, partition_key=f"key-{i}") for i in range(count)]
    session.add_all(apdrs)
    session.commit()
    return [apdr.id for apdr in apdrs]


def _make_rng_starting_at(index: int) -> random.Random:
    """Return a random generator that starts a :class:`_PartitionRing` at its *index*-th row."""
    rng = mock.create_autospec(random.Random, instance=True)
    rng.randrange.return_value = index
    return rng


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_pending_apdr_claim_locks_rows_with_skip_locked(dag_maker: DagMaker, session: Session):
    """
    The pending-APDR claim must lock with ``with_row_locks(skip_locked=True)``
    so HA scheduler replicas don't both grab the same satisfied APDR and race the
    ``created_dag_run_id`` UPDATE (which would orphan whichever DagRun loses the race).

    A first chunk that is claimed in full needs no refill.
    """
    with dag_maker(dag_id="claim-lock-consumer", session=session):
        EmptyOperator(task_id="hi")
    ids = _add_pending_apdrs(dag_id="claim-lock-consumer", count=3, session=session)
    runner = _make_runner()

    with mock.patch(
        "airflow.jobs.scheduler_job_runner.with_row_locks",
        autospec=True,
        side_effect=with_row_locks,
    ) as wrapped:
        claimed = runner._claim_pending_partition_dag_runs(session=session)

    apdr_calls = [call for call in wrapped.mock_calls if call.kwargs.get("of") is AssetPartitionDagRun]
    assert len(apdr_calls) == 1, f"Expected exactly one with_row_locks call for APDR, got {apdr_calls}"
    call = apdr_calls[0]
    assert call.kwargs["skip_locked"] is True
    assert call.kwargs["key_share"] is False
    assert call.kwargs["session"] is session
    assert sorted(apdr.id for apdr in claimed) == ids


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_pending_apdr_claim_checks_the_dag_of_the_locked_row(dag_maker: DagMaker, session: Session):
    """
    An id that now belongs to a pending APDR of a paused Dag is not claimed, whatever Dag it belonged to.

    SQLite reuses the id of a deleted row with the highest id, so the scheduler's rotation can hold
    an id whose row has changed since it was read.
    """
    with dag_maker(dag_id="reuse-active", session=session):
        EmptyOperator(task_id="hi")
    with dag_maker(dag_id="reuse-paused", session=session):
        EmptyOperator(task_id="hi")
    paused = session.get(DagModel, "reuse-paused")
    assert paused is not None
    paused.set_scheduling_state(DagSchedulingState.PAUSED)
    kept_id, reused_id = _add_pending_apdrs(dag_id="reuse-active", count=2, session=session)
    runner = _make_runner()
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._claim_pending_partition_dag_runs(session=session)
    session.rollback()
    session.expunge_all()
    session.execute(delete(AssetPartitionDagRun).where(AssetPartitionDagRun.id == reused_id))
    session.add(AssetPartitionDagRun(id=reused_id, target_dag_id="reuse-paused", partition_key="reused"))
    session.commit()

    claimed = runner._claim_pending_partition_dag_runs(session=session)

    assert [apdr.id for apdr in claimed] == [kept_id]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_satisfied_apdrs_fire_oldest_first_within_a_loop(dag_maker: DagMaker, session: Session):
    """
    Within a loop, satisfied APDRs fire oldest first, wherever the rotation starts.

    Dag runs created first get the earliest ``run_after``, which orders their start under
    ``max_active_runs``.
    """
    apdrs = _make_n_satisfied_apdrs(
        consumer_dag_id="fifo-consumer",
        asset=Asset(name="fifo-asset"),
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    base = timezone.utcnow()
    for apdr, created_at in zip(apdrs, [base, base - timedelta(hours=1), base - timedelta(hours=1)]):
        apdr.created_at = created_at
    session.commit()
    runner = _make_runner()
    # Start the rotation at the newest row, so that rotation order differs from age order.
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(2))

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    fired = session.scalars(
        select(DagRun.partition_key).where(DagRun.dag_id == "fifo-consumer").order_by(DagRun.id)
    ).all()
    assert fired == ["k2", "k3", "k1"]


def _create_batching_partitioned_consumer(
    *, dag_id: str, asset: Asset, dag_maker: DagMaker, session: Session
):
    with dag_maker(
        dag_id=dag_id,
        schedule=PartitionedAssetTimetable(assets=asset, batch_asset_events=True),
        session=session,
    ):
        EmptyOperator(task_id="task")
    session.commit()


def _register_key_1_event(asset: Asset, *, session: Session) -> AssetEvent:
    event = AssetManager.register_asset_change(
        asset=ensure_serialized_asset(asset), partition_key="key-1", session=session
    )
    assert event is not None
    return event


def _get_apdr_id_for_event(event_id: int, *, session: Session) -> int:
    return session.scalars(
        select(PartitionedAssetKeyLog.asset_partition_dag_run_id).where(
            PartitionedAssetKeyLog.asset_event_id == event_id
        )
    ).one()


def _get_consumed_event_ids_per_run(dag_id: str, *, session: Session) -> list[set[int]]:
    dag_runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id).order_by(DagRun.id)).all()
    return [{event.id for event in dag_run.consumed_asset_events} for dag_run in dag_runs]


@pytest.mark.backend("postgres", "mysql")
@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_scheduler_skips_pending_apdr_that_event_registration_has_read(dag_maker: DagMaker, session: Session):
    """A scheduler loop between the pending-row read and the event link must not claim the row.

    Otherwise the event is linked to a row that already has a Dag run, and no run ever consumes it.
    """
    asset = Asset(name="registration-race-asset")
    dag_id = "registration-race-consumer"
    _create_batching_partitioned_consumer(dag_id=dag_id, asset=asset, dag_maker=dag_maker, session=session)
    first_event = _register_key_1_event(asset, session=session)
    session.commit()
    first_apdr_id = _get_apdr_id_for_event(first_event.id, session=session)

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    real_lookup = AssetManager._get_latest_pending_apdr
    scheduler_results: list[set[str]] = []

    def lookup_then_run_scheduler_loop(*, target_key, target_dag_id, session):
        pending = real_lookup(target_key=target_key, target_dag_id=target_dag_id, session=session)
        with create_session(scoped=False) as scheduler_session:
            scheduler_results.append(
                runner._create_dagruns_for_partitioned_asset_dags(session=scheduler_session)
            )
        return pending

    with mock.patch.object(
        AssetManager, "_get_latest_pending_apdr", autospec=True, side_effect=lookup_then_run_scheduler_loop
    ):
        second_event = _register_key_1_event(asset, session=session)
    session.commit()

    assert scheduler_results == [set()]
    assert _get_apdr_id_for_event(second_event.id, session=session) == first_apdr_id
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == {dag_id}
    session.commit()
    assert _get_consumed_event_ids_per_run(dag_id, session=session) == [{first_event.id, second_event.id}]


def _wait_for_registration_lock_wait_or_completion(
    registration: Future, registration_ids: list[int], scheduler_id: int
) -> None:
    deadline = time.monotonic() + 60
    while not (registration_ids and _is_waiting_for_lock(registration_ids[0], scheduler_id)):
        if registration.done():
            return
        if time.monotonic() > deadline:
            pytest.fail("Event registration neither waited on the scheduler's lock nor finished")
        # MySQL refreshes information_schema.innodb_trx only after it has gone unread for 100ms.
        time.sleep(0.2)


@pytest.mark.backend("postgres", "mysql")
@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_event_registration_waiting_on_claimed_apdr_starts_new_pending_row(
    dag_maker: DagMaker, session: Session
):
    """An event that registers while the scheduler holds the pending row goes to a new pending row.

    The registration waits for the scheduler to commit, then must see that the row has a Dag run.
    """
    asset = Asset(name="claimed-row-race-asset")
    dag_id = "claimed-row-race-consumer"
    _create_batching_partitioned_consumer(dag_id=dag_id, asset=asset, dag_maker=dag_maker, session=session)
    first_event = _register_key_1_event(asset, session=session)
    session.commit()
    first_apdr_id = _get_apdr_id_for_event(first_event.id, session=session)

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    registration_ids: list[int] = []

    def register_second_event() -> int:
        with create_session(scoped=False) as registration_session:
            registration_ids.append(_get_connection_id(registration_session))
            return _register_key_1_event(asset, session=registration_session).id

    # The pool is opened outside the scheduler session: if the wait fails, the session rolls back
    # and releases the registration thread before the pool joins it.
    with ThreadPoolExecutor(max_workers=1) as pool:
        with create_session(scoped=False) as scheduler_session:
            assert runner._create_dagruns_for_partitioned_asset_dags(session=scheduler_session) == {dag_id}
            scheduler_id = _get_connection_id(scheduler_session)
            registration = pool.submit(register_second_event)
            _wait_for_registration_lock_wait_or_completion(registration, registration_ids, scheduler_id)
        second_event_id = registration.result(timeout=60)

    second_apdr_id = _get_apdr_id_for_event(second_event_id, session=session)
    assert second_apdr_id != first_apdr_id
    second_apdr = session.get(AssetPartitionDagRun, second_apdr_id)
    assert second_apdr is not None
    assert second_apdr.created_dag_run_id is None
    assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == {dag_id}
    session.commit()
    assert _get_consumed_event_ids_per_run(dag_id, session=session) == [{first_event.id}, {second_event_id}]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize(
    "scenario",
    [
        pytest.param("window_changed", id="A-window-changed-clears"),
        pytest.param("unchanged", id="C-unchanged-survives"),
        pytest.param("null_fingerprint", id="D-null-fingerprint-clears"),
    ],
)
def test_partitioned_dag_run_stale_rollup_fingerprint(
    scenario: str,
    dag_maker: DagMaker,
    session: Session,
):
    """
    APDR stale-fingerprint cleanup: only mapper / window changes trigger cleanup.

    A — window changed (HourWindow → DayWindow): fingerprint differs → APDR cleared.
    C — nothing changed: fingerprint identical → APDR survives.
    D — NULL fingerprint (legacy row): treated as stale → APDR cleared.
    """
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer-stale",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="rollup-producer-a",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )

    if scenario == "window_changed":
        # Stamp the APDR with a DayWindow fingerprint — differs from the latest HourWindow.
        # Use the core timetable (has ``partitioned = True``) so compute_rollup_fingerprint works.
        day_timetable = CorePartitionedAssetTimetable(
            assets=ensure_serialized_asset(asset_1),
            default_partition_mapper=CoreRollupMapper(
                upstream_mapper=CoreStartOfHourMapper(),
                window=CoreDayWindow(),
            ),
        )
        stale_fp = compute_rollup_fingerprint(day_timetable)
        session.execute(
            update(AssetPartitionDagRun)
            .where(AssetPartitionDagRun.id == apdr.id)
            .values(rollup_fingerprint=stale_fp)
        )
    elif scenario == "null_fingerprint":
        session.execute(
            update(AssetPartitionDagRun)
            .where(AssetPartitionDagRun.id == apdr.id)
            .values(rollup_fingerprint=None)
        )
    # scenario == "unchanged": leave the fingerprint as-is (stamped at creation)

    session.commit()

    pakl_count_before = session.scalar(
        select(func.count()).where(PartitionedAssetKeyLog.asset_partition_dag_run_id == apdr.id)
    )
    assert pakl_count_before is not None
    assert pakl_count_before > 0

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    apdr_survives = scenario == "unchanged"
    assert session.scalar(select(func.count()).where(AssetPartitionDagRun.id == apdr.id)) == (
        1 if apdr_survives else 0
    ), f"APDR should {'survive' if apdr_survives else 'be deleted'} for scenario={scenario!r}"
    assert session.scalar(
        select(func.count()).where(PartitionedAssetKeyLog.asset_partition_dag_run_id == apdr.id)
    ) == (pakl_count_before if apdr_survives else 0), (
        f"PAKL rows should {'survive' if apdr_survives else 'be deleted'} for scenario={scenario!r}"
    )


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_run_structural_edit_does_not_clear_apdr(
    dag_maker: DagMaker,
    session: Session,
):
    """
    B — C2 core regression: a structural Dag edit that leaves the rollup definition
    unchanged must NOT clear the APDR.

    The old ``dag_version_id`` approach would bump the version on any serialization,
    causing spurious cleanup for unrelated task / description changes. The new
    fingerprint only captures mapper + window, so this test must pass.

    A new SerializedDag version is produced by re-serializing the same dag_id with an
    extra task (dag_version bumps), but since mapper / window are unchanged the
    rollup fingerprint stays identical and the APDR must survive.
    """
    asset_1 = Asset(name="asset-1")
    # sdk version — used only for dag_maker (which serializes it to the core timetable).
    rollup_schedule = PartitionedAssetTimetable(
        assets=asset_1,
        default_partition_mapper=RollupMapper(
            upstream_mapper=StartOfHourMapper(),
            window=HourWindow(),
        ),
    )
    # core version — used for compute_rollup_fingerprint (requires ``partitioned = True``).
    core_rollup_schedule = CorePartitionedAssetTimetable(
        assets=ensure_serialized_asset(asset_1),
        default_partition_mapper=CoreRollupMapper(
            upstream_mapper=CoreStartOfHourMapper(),
            window=CoreHourWindow(),
        ),
    )
    with dag_maker(
        dag_id="rollup-consumer-structural",
        schedule=rollup_schedule,
        session=session,
    ):
        EmptyOperator(task_id="task-original")
    session.commit()

    fp_before = compute_rollup_fingerprint(core_rollup_schedule)

    apdr = _produce_and_register_asset_event(
        dag_id="rollup-structural-producer",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )

    # Confirm the APDR was stamped with the correct fingerprint.
    assert apdr.rollup_fingerprint == fp_before

    # Re-serialize the same dag_id with an additional task — dag_version bumps, but
    # mapper / window are identical so rollup fingerprint must not change.
    with dag_maker(
        dag_id="rollup-consumer-structural",
        schedule=rollup_schedule,
        session=session,
    ):
        EmptyOperator(task_id="task-original")
        EmptyOperator(task_id="task-added")
    session.commit()

    # Verify the fingerprint is stable across the structural edit (guards against
    # JSON round-trip key-order regressions that would make == return False).
    fp_after = compute_rollup_fingerprint(core_rollup_schedule)
    assert fp_after == fp_before, "Fingerprint must not change for a structural-only Dag edit"

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    assert session.scalar(select(func.count()).where(AssetPartitionDagRun.id == apdr.id)) == 1, (
        "APDR must survive: same rollup fingerprint, only structural Dag edit"
    )


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_run_fingerprint_compute_failure_does_not_clear_apdr(
    dag_maker: DagMaker,
    session: Session,
):
    """
    E — fingerprint compute failure: if ``compute_rollup_fingerprint`` raises for a
    dag_id, the corresponding APDR must be skipped (not deleted).

    This guards against the bug where a failed fingerprint lookup returns None from
    ``dict.get()``, making ``apdr.rollup_fingerprint != None`` evaluate as True for
    any non-None stored fingerprint — causing the APDR to be spuriously cleared.
    """
    asset_1 = Asset(name="asset-1")
    rollup_schedule = PartitionedAssetTimetable(
        assets=asset_1,
        default_partition_mapper=RollupMapper(
            upstream_mapper=StartOfHourMapper(),
            window=HourWindow(),
        ),
    )
    with dag_maker(
        dag_id="rollup-consumer-fp-fail",
        schedule=rollup_schedule,
        session=session,
    ):
        EmptyOperator(task_id="task-original")
    session.commit()

    apdr = _produce_and_register_asset_event(
        dag_id="rollup-fp-fail-producer",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    with mock.patch(
        "airflow.jobs.scheduler_job_runner.compute_rollup_fingerprint",
        side_effect=RuntimeError("simulated deserialization failure"),
    ):
        runner._create_dagruns_for_partitioned_asset_dags(session=session)

    assert session.scalar(select(func.count()).where(AssetPartitionDagRun.id == apdr.id)) == 1, (
        "APDR must survive when compute_rollup_fingerprint raises — skip, not delete"
    )


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partitioned_dag_run_rollup_idempotent_with_duplicate_upstream_events(
    dag_maker: DagMaker,
    session: Session,
):
    """
    Rollup completion is based on distinct upstream partition keys, not on the
    number of PartitionedAssetKeyLog rows.

    PAKL by design does not enforce uniqueness — the same (asset, partition_key)
    can appear in multiple rows when several producer Dags emit the same key.
    The scheduler resolves this via set semantics in source_key_by_asset_per_apdr
    (a defaultdict of defaultdict of set), so a duplicate PAKL row must not
    prevent the rollup from completing once all 60 distinct keys are present.

    Do NOT add a unique constraint to PAKL to "fix" duplicates — that would break
    legitimate multi-producer workflows where two independent Dags produce the
    same asset partition.
    """
    asset_1 = Asset(name="asset-1")
    with dag_maker(
        dag_id="rollup-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    # Emit the first minute key twice from two different producer Dags — this
    # writes two PAKL rows for the same (asset, partition_key).
    apdr = _produce_and_register_asset_event(
        dag_id="rollup-producer-dup-a",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )
    _produce_and_register_asset_event(
        dag_id="rollup-producer-dup-b",
        asset=asset_1,
        partition_key="2024-01-01T00:00:00",
        session=session,
        dag_maker=dag_maker,
        expected_partition_key="2024-01-01T00",
    )

    # Send the remaining 59 distinct minute keys (total = 60 distinct + 1 duplicate
    # = 61 PAKL rows).
    for minute in range(1, 60):
        _produce_and_register_asset_event(
            dag_id=f"rollup-producer-{minute}",
            asset=asset_1,
            partition_key=f"2024-01-01T00:{minute:02d}:00",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="2024-01-01T00",
        )

    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None, (
        "APDR must fire when 60 distinct upstream keys are present, regardless of duplicate PAKL rows"
    )
    assert partition_dags == {"rollup-consumer"}


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_consumer_dag_listen_to_two_partitioned_asset_with_key_1_mapper(
    dag_maker: DagMaker,
    session: Session,
    custom_partition_mapper_patch: Callable[[], ExitStack],
):
    asset_1 = Asset(name="asset-1")
    asset_2 = Asset(name="asset-2")

    # Consumer Dag "asset-event-consumer"
    with custom_partition_mapper_patch():
        with dag_maker(
            dag_id="asset-event-consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset_1 & asset_2,
                # Most users should use the partition mapper provided by the task-SDK.
                # Advanced users can import from core and register their own partition mapper
                # via an Airflow plugin.
                # We intentionally exclude core mappers from the public typing
                # so standard users don't accidentally rely on internal implementations.
                partition_mapper_config={
                    Asset(name="asset-1"): Key1Mapper(),  # type: ignore[dict-item]
                    Asset(name="asset-2"): Key1Mapper(),  # type: ignore[dict-item]
                },
            ),
            session=session,
        ):
            EmptyOperator(task_id="hi")
    session.commit()

    # Check whether we are ready to create Dag run for "asset-event-consumer"
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    with custom_partition_mapper_patch():
        apdr = _produce_and_register_asset_event(
            dag_id="asset-event-producer-1",
            asset=asset_1,
            partition_key="key-2",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="key-1",
        )
        partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    # Since asset event for Asset(name="asset-2") with key "key-1" has not yet been created,
    # no Dag run will be created
    assert apdr.created_dag_run_id is None
    assert len(partition_dags) == 0
    assert partition_dags == set()

    with custom_partition_mapper_patch():
        apdr = _produce_and_register_asset_event(
            dag_id="asset-event-producer-2",
            asset=asset_2,
            partition_key="key-3",
            session=session,
            dag_maker=dag_maker,
            expected_partition_key="key-1",
        )
        partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    # Even though the original key passed was key-3, the consumer Dag uses Key1Mapper to transform anything
    # into key-1. Thus, the criteria is met and a Dag run should be created
    assert apdr.created_dag_run_id is not None
    assert len(partition_dags) == 1
    assert partition_dags == {"asset-event-consumer"}

    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    for asset_event in dag_run.consumed_asset_events:
        assert asset_event.source_task_id == "hi"
        assert "asset-event-producer-" in asset_event.source_dag_id
        assert asset_event.source_run_id == "test"


# ``StructlogCapture.__contains__`` matches a plain string against the full event text, so a
# truncated message would make every ``not in caplog`` assertion vacuously true.
PARTITION_CAP_REACHED_EVENT = (
    "Pending partitioned Dag runs exceed the per-tick cap; they are evaluated in "
    "rotation, up to the cap per tick, so a satisfied one can wait several ticks"
)


def _make_n_satisfied_apdrs(
    *,
    consumer_dag_id: str,
    asset: Asset,
    partition_keys: list[str],
    session: Session,
    dag_maker: DagMaker,
) -> list[AssetPartitionDagRun]:
    """Build a consumer Dag plus *N* satisfied APDRs (one per partition_key)."""
    with dag_maker(
        dag_id=consumer_dag_id,
        schedule=PartitionedAssetTimetable(
            assets=asset,
            default_partition_mapper=IdentityMapper(),
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    return [
        _produce_and_register_asset_event(
            dag_id=f"asset-event-producer-{i}",
            asset=asset,
            partition_key=key,
            session=session,
            dag_maker=dag_maker,
        )
        for i, key in enumerate(partition_keys, start=1)
    ]


def _make_n_consumer_dags_each_with_one_pending_apdr(
    *,
    name_prefix: str,
    n: int,
    session: Session,
    dag_maker: DagMaker,
) -> list[AssetPartitionDagRun]:
    """
    Build *n* distinct consumer Dags named ``cap-consumer-{name_prefix}-{i:02d}``, each with
    exactly one pending, satisfied APDR, and return those APDRs in creation order.

    Used (instead of :func:`_make_n_satisfied_apdrs`, which numbers its producer dag_id starting
    at 1 on every call) when a test needs many distinct consumer Dags in one go: a single shared
    producer dag_id counter, namespaced by ``name_prefix``, avoids the producer dag_id collisions
    that calling :func:`_make_n_satisfied_apdrs` once per consumer Dag would cause.
    """
    apdrs = []
    for i in range(1, n + 1):
        asset = Asset(name=f"asset-{name_prefix}-{i:02d}")
        with dag_maker(
            dag_id=f"cap-consumer-{name_prefix}-{i:02d}",
            schedule=PartitionedAssetTimetable(assets=asset, default_partition_mapper=IdentityMapper()),
            session=session,
        ):
            EmptyOperator(task_id="hi")
        session.commit()
        apdrs.append(
            _produce_and_register_asset_event(
                dag_id=f"asset-event-producer-{name_prefix}-{i:02d}",
                asset=asset,
                partition_key=f"k{i:02d}",
                session=session,
                dag_maker=dag_maker,
            )
        )
    return apdrs


def _count_audit_log(session: Session) -> int:
    return session.scalar(select(func.count()).where(Log.event == "partition Dag run cap reached")) or 0


def _get_audit_logs(session: Session) -> list[Log]:
    return list(session.scalars(select(Log).where(Log.event == "partition Dag run cap reached")))


def _get_cap_reached_levels(caplog) -> list[str]:
    return [e["log_level"] for e in caplog if e.get("event") == PARTITION_CAP_REACHED_EVENT]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_cap_at_exactly_n_processes_all(dag_maker: DagMaker, session: Session):
    """
    cap == APDR count: every pending APDR fires in a single tick.

    Pairs with :func:`test_partition_cap_at_n_minus_one_leaves_one_pending` to pin
    the cap boundary against off-by-one regressions.
    """
    apdrs = _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-n",
        asset=Asset(name="asset-cap-n"),
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 3

    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)

    for apdr in apdrs:
        session.refresh(apdr)
        assert apdr.created_dag_run_id is not None
    assert partition_dags == {"cap-consumer-n"}


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_at_n_minus_one_leaves_one_pending(dag_maker: DagMaker, session: Session):
    """
    cap == APDR count - 1: cap APDRs fire, one remains pending and fires on the next tick.

    Which one is left depends on where the scheduler's rotation starts. Together with
    :func:`test_partition_cap_at_exactly_n_processes_all` this pins the cap boundary —
    an off-by-one cap would still pass the at-cap test, but would fire one APDR too
    few (or all three) here.
    """
    apdrs = _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-n-minus-one",
        asset=Asset(name="asset-cap-n-minus-one"),
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 2

    for expected_fired in (2, 3):
        partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)

        for apdr in apdrs:
            session.refresh(apdr)
        assert sum(apdr.created_dag_run_id is not None for apdr in apdrs) == expected_fired
        assert partition_dags == {"cap-consumer-n-minus-one"}
    # Reporting the backlog belongs to the periodic callback, not the tick.
    assert _count_audit_log(session) == 0
    assert runner._partition_cap_reported_dag_ids == set()


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
@pytest.mark.parametrize(
    ("cap", "partition_keys", "expect_cap_hit"),
    [
        pytest.param(2, ["k1", "k2", "k3"], True, id="over-cap"),
        pytest.param(3, ["k1", "k2"], False, id="under-cap"),
        # Regression guard for the ``backlog_total > cap`` boundary: ``backlog_total == cap``
        # must not be misreported as a backlog (that would be the "exactly cap, nothing left"
        # case wrongly reported as "more than cap, backlog remains").
        pytest.param(3, ["k1", "k2", "k3"], False, id="exactly-cap"),
    ],
)
def test_partition_cap_reporting(
    dag_maker: DagMaker,
    session: Session,
    caplog,
    cap: int,
    partition_keys: list[str],
    expect_cap_hit: bool,
):
    """Only a pending count strictly above the cap reports a backlog, via log and audit `Log` row."""
    suffix = f"{cap}-{len(partition_keys)}"
    _make_n_satisfied_apdrs(
        consumer_dag_id=f"cap-consumer-{suffix}",
        asset=Asset(name=f"asset-cap-{suffix}"),
        partition_keys=partition_keys,
        session=session,
        dag_maker=dag_maker,
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = cap
    runner._report_partition_cap_backlog()

    dag_id = f"cap-consumer-{suffix}"
    audit_rows = session.scalars(select(Log).where(Log.event == "partition Dag run cap reached")).all()
    if expect_cap_hit:
        assert {
            "event": PARTITION_CAP_REACHED_EVENT,
            "cap": cap,
            "backlog_total": 3,
            "dag_ids": [dag_id],
        } in caplog
        assert [row.event for row in audit_rows] == ["partition Dag run cap reached"]
        assert audit_rows[0].dag_id == dag_id
        assert audit_rows[0].owner == "scheduler"
        assert audit_rows[0].owner_display_name == "Scheduler"
        extra = audit_rows[0].extra
        assert extra is not None
        assert "This Dag has 3 pending partitioned Dag runs" in extra
    else:
        assert PARTITION_CAP_REACHED_EVENT not in caplog
        assert audit_rows == []


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_reporting_excludes_already_fired_decoy(dag_maker: DagMaker, session: Session, caplog):
    """
    The ``backlog_total`` count query's ``WHERE`` clause must mirror the main query's.

    ``exactly-cap`` in :func:`test_partition_cap_reporting` cannot catch a filter drift in the
    count query (e.g. a dropped ``created_dag_run_id.is_(None)`` filter): every row in that
    table at that point is a genuine, unfired, non-stale APDR, so a looser filter has nothing
    extra to over-count. This test adds a decoy APDR that already fired
    (``created_dag_run_id`` set) — a naive/unfiltered ``count()`` would wrongly include it.
    """
    cap = 3
    asset = Asset(name="asset-cap-decoy")
    _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-decoy",
        asset=asset,
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    decoy = _produce_and_register_asset_event(
        dag_id="asset-event-producer-decoy",
        asset=asset,
        partition_key="decoy",
        session=session,
        dag_maker=dag_maker,
    )
    fired_dag_run_id = session.scalar(select(DagRun.id).order_by(DagRun.id.desc()).limit(1))
    assert fired_dag_run_id is not None
    decoy.created_dag_run_id = fired_dag_run_id
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = cap
    runner._report_partition_cap_backlog()

    assert PARTITION_CAP_REACHED_EVENT not in caplog
    audit_rows = session.scalars(select(Log).where(Log.event == "partition Dag run cap reached")).all()
    assert audit_rows == []


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
@pytest.mark.parametrize("attr", ["is_stale", "is_paused", "is_draining"])
def test_partition_cap_reporting_excludes_inactive_dag_decoy(
    attr: str, dag_maker: DagMaker, session: Session, caplog
):
    """
    The ``backlog_total`` count query's ``WHERE`` clause must mirror the main query's.

    Mirrors :func:`test_partition_cap_reporting_excludes_already_fired_decoy` for the fetch
    query's Dag-state predicates: ``is_stale``, ``is_paused`` and ``is_draining`` must all be
    ``False``. This test adds a decoy pending APDR whose target Dag became inactive after the
    APDR was written -- a count query missing that filter would wrongly include it,
    over-counting the backlog even though the fetch query never selects it.
    """
    cap = 3
    suffix = attr.replace("_", "-")
    _make_n_satisfied_apdrs(
        consumer_dag_id=f"cap-consumer-inactive-decoy-{suffix}",
        asset=Asset(name=f"asset-cap-inactive-decoy-{suffix}"),
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )

    inactive_consumer_dag_id = f"cap-consumer-inactive-decoy-{suffix}-inactive"
    inactive_asset = Asset(name=f"asset-cap-inactive-decoy-{suffix}-inactive")
    with dag_maker(
        dag_id=inactive_consumer_dag_id,
        schedule=PartitionedAssetTimetable(assets=inactive_asset, default_partition_mapper=IdentityMapper()),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    _produce_and_register_asset_event(
        dag_id=f"asset-event-producer-inactive-decoy-{suffix}",
        asset=inactive_asset,
        partition_key="decoy",
        session=session,
        dag_maker=dag_maker,
    )

    # Flip the flag only after the APDR exists: AssetManager drops paused and draining Dags
    # before writing APDRs, so flag-first would produce no decoy at all.
    dm = session.get(DagModel, inactive_consumer_dag_id)
    assert dm is not None
    setattr(dm, attr, True)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = cap
    runner._report_partition_cap_backlog()

    assert PARTITION_CAP_REACHED_EVENT not in caplog
    audit_rows = session.scalars(select(Log).where(Log.event == "partition Dag run cap reached")).all()
    assert audit_rows == []


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_reporting_lists_all_affected_dag_ids(dag_maker: DagMaker, session: Session, caplog):
    """
    The log/audit ``dag_ids`` list surfaces every distinct dag_id in the backlog, not just the
    oldest-cap slice a tick would fetch.

    Seven consumer Dags each get one satisfied APDR; with the cap at 6, a tick's fetch would span
    only six distinct dag_ids, but the seventh Dag's APDR is still part of the backlog the count
    sees — its dag_id must appear in both the log event and the audit row too.
    """
    apdrs = _make_n_consumer_dags_each_with_one_pending_apdr(
        name_prefix="many", n=7, session=session, dag_maker=dag_maker
    )
    base = timezone.utcnow()
    for i, apdr in enumerate(apdrs):
        apdr.created_at = base + timedelta(seconds=i)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 6
    runner._report_partition_cap_backlog()

    # The dag_ids list is sorted by (-count, dag_id); all seven Dags tie on count (one pending
    # APDR each), so the tie-break is dag_id ascending — a deterministic, reproducible order,
    # not just membership. All seven Dags are expected, including the seventh whose APDR is
    # beyond the cap.
    expected_dag_ids = sorted(f"cap-consumer-many-{i:02d}" for i in range(1, 8))
    assert {
        "event": PARTITION_CAP_REACHED_EVENT,
        "cap": 6,
        "backlog_total": 7,
        "dag_ids": expected_dag_ids,
    } in caplog

    audit_rows = _get_audit_logs(session)
    assert sorted(row.dag_id or "" for row in audit_rows) == expected_dag_ids
    for row in audit_rows:
        assert row.owner == "scheduler"
        assert row.owner_display_name == "Scheduler"
        assert row.extra is not None
        assert "This Dag has 1 pending partitioned Dag runs" in row.extra
        assert "7 are pending across all Dags" in row.extra


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_reporting_truncates_dag_id_list_beyond_max(
    dag_maker: DagMaker, session: Session, caplog
):
    """
    The log/audit ``dag_ids`` list is capped at ``MAX_PARTITION_CAP_BACKLOG_DAG_IDS_LOGGED``,
    ordered by descending per-dag pending count with a dag_id tie-break — not alphabetically
    truncated — and only the displayed Dags get an audit row.
    """
    _make_n_consumer_dags_each_with_one_pending_apdr(
        name_prefix="trunc-low", n=20, session=session, dag_maker=dag_maker
    )

    high_asset = Asset(name="asset-cap-trunc-zz-high")
    with dag_maker(
        dag_id="cap-consumer-trunc-zz-high",
        schedule=PartitionedAssetTimetable(assets=high_asset, default_partition_mapper=IdentityMapper()),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()
    for key in ["high-1", "high-2", "high-3"]:
        _produce_and_register_asset_event(
            dag_id=f"asset-event-producer-trunc-zz-high-{key}",
            asset=high_asset,
            partition_key=key,
            session=session,
            dag_maker=dag_maker,
        )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 5
    runner._report_partition_cap_backlog()

    expected_dag_ids = ["cap-consumer-trunc-zz-high"] + [
        f"cap-consumer-trunc-low-{i:02d}" for i in range(1, 20)
    ]
    assert {
        "event": PARTITION_CAP_REACHED_EVENT,
        "cap": 5,
        "backlog_total": 23,
        "dag_ids": expected_dag_ids,
    } in caplog

    audit_rows = _get_audit_logs(session)
    assert len(audit_rows) == 20
    assert sorted(row.dag_id or "" for row in audit_rows) == sorted(expected_dag_ids)
    assert "cap-consumer-trunc-low-20" not in {row.dag_id for row in audit_rows}
    high_row = next(row for row in audit_rows if row.dag_id == "cap-consumer-trunc-zz-high")
    assert high_row.extra is not None
    assert "This Dag has 3 pending partitioned Dag runs" in high_row.extra


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_reporting_at_exactly_max_dag_ids_no_truncation(
    dag_maker: DagMaker, session: Session, caplog
):
    """
    Cap-boundary pair to :func:`test_partition_cap_reporting_truncates_dag_id_list_beyond_max`:
    when the backlog's distinct dag_id count equals ``MAX_PARTITION_CAP_BACKLOG_DAG_IDS_LOGGED``
    exactly, no dag_id is dropped and every Dag gets an audit row.
    """
    _make_n_consumer_dags_each_with_one_pending_apdr(
        name_prefix="atmax", n=20, session=session, dag_maker=dag_maker
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 5
    runner._report_partition_cap_backlog()

    expected_dag_ids = sorted(f"cap-consumer-atmax-{i:02d}" for i in range(1, 21))
    assert {
        "event": PARTITION_CAP_REACHED_EVENT,
        "cap": 5,
        "backlog_total": 20,
        "dag_ids": expected_dag_ids,
    } in caplog

    audit_rows = _get_audit_logs(session)
    assert sorted(row.dag_id or "" for row in audit_rows) == expected_dag_ids


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_backlog_audit_row_written_once_per_episode(
    dag_maker: DagMaker, session: Session, caplog
):
    """
    The cap-reached audit rows are written once per backlog episode, not once per callback run.

    A persistent backlog stays above the cap on every run; only the first run of the episode
    should write the audit rows. Draining below the cap and then exceeding it again starts a new
    episode and writes them again.
    """
    asset = Asset(name="asset-cap-episode")
    apdrs = _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-episode",
        asset=asset,
        partition_keys=["k1", "k2", "k3", "k4", "k5"],
        session=session,
        dag_maker=dag_maker,
    )
    base = timezone.utcnow()
    for i, apdr in enumerate(apdrs):
        apdr.created_at = base + timedelta(seconds=i)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 2
    caplog.set_level("DEBUG", logger="airflow.jobs.scheduler_job_runner.SchedulerJobRunner")

    runner._report_partition_cap_backlog()  # run 1: 5 pending, cap 2
    assert _get_cap_reached_levels(caplog) == ["warning"]

    runner._report_partition_cap_backlog()  # run 2: still 5 pending
    assert _count_audit_log(session) == 1, (
        "backlog persisted across two runs; audit rows must only be written once"
    )
    assert [row.dag_id for row in _get_audit_logs(session)] == ["cap-consumer-episode"]
    assert _get_cap_reached_levels(caplog) == ["warning", "debug"]

    runner._create_dagruns_for_partitioned_asset_dags(session=session)  # 5 -> 3 pending
    runner._create_dagruns_for_partitioned_asset_dags(session=session)  # 3 -> 1 pending
    runner._report_partition_cap_backlog()  # run 3: 1 pending, below the cap
    assert _count_audit_log(session) == 1, "draining below the cap must not write any more audit rows"
    assert runner._partition_cap_reported_dag_ids == set()
    assert _get_cap_reached_levels(caplog) == ["warning", "debug"]

    # A fresh backlog episode for the same consumer: three more satisfied APDRs push
    # pending count back above the cap.
    new_apdrs = [
        _produce_and_register_asset_event(
            dag_id=f"asset-event-producer-episode-{i}",
            asset=asset,
            partition_key=key,
            session=session,
            dag_maker=dag_maker,
        )
        for i, key in enumerate(["k6", "k7", "k8"], start=1)
    ]
    base2 = timezone.utcnow()
    for i, apdr in enumerate(new_apdrs):
        apdr.created_at = base2 + timedelta(seconds=i)
    session.commit()

    runner._report_partition_cap_backlog()  # run 4: new episode, 4 pending
    assert _count_audit_log(session) == 2, (
        "a fresh backlog episode after draining should write audit rows again"
    )
    assert _get_cap_reached_levels(caplog) == ["warning", "debug", "warning"]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_dag_joining_mid_episode_gets_audit_row(dag_maker: DagMaker, session: Session, caplog):
    """
    A Dag that enters the backlog after the episode started still gets its own audit row.

    The edge trigger is per Dag: a Dag already recorded in this episode is not written again,
    but one that first appears in the displayed Dag ids on a later run is written on that run,
    so its audit page is not left empty for the rest of the episode.
    """
    asset = Asset(name="asset-cap-mid-episode")
    apdrs = _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-mid-episode",
        asset=asset,
        partition_keys=["k1", "k2", "k3", "k4", "k5", "k6"],
        session=session,
        dag_maker=dag_maker,
    )
    base = timezone.utcnow()
    for i, apdr in enumerate(apdrs):
        apdr.created_at = base + timedelta(seconds=i)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 2
    caplog.set_level("DEBUG", logger="airflow.jobs.scheduler_job_runner.SchedulerJobRunner")

    runner._report_partition_cap_backlog()  # run 1: 6 pending, cap 2
    assert _get_cap_reached_levels(caplog) == ["warning"]
    assert [row.dag_id for row in _get_audit_logs(session)] == ["cap-consumer-mid-episode"]

    _make_n_consumer_dags_each_with_one_pending_apdr(
        name_prefix="mid-episode-joiner", n=1, session=session, dag_maker=dag_maker
    )

    runner._report_partition_cap_backlog()  # run 2: 6 + 1 pending, over cap
    assert _get_cap_reached_levels(caplog) == ["warning", "warning"]
    audit_rows = sorted(_get_audit_logs(session), key=lambda row: row.dag_id or "")
    assert [row.dag_id for row in audit_rows] == [
        "cap-consumer-mid-episode",
        "cap-consumer-mid-episode-joiner-01",
    ]
    assert "This Dag has 1 pending partitioned Dag runs" in (audit_rows[1].extra or "")

    runner._report_partition_cap_backlog()  # run 3: no new Dag joined
    assert _get_cap_reached_levels(caplog) == ["warning", "warning", "debug"]
    assert _count_audit_log(session) == 2, "no new Dag joined, so no further audit rows"


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
def test_partition_cap_backlog_reset_on_full_drain_to_empty(dag_maker: DagMaker, session: Session, caplog):
    """
    Regression test: the reported Dag ids must clear even when the backlog drains to
    literally zero pending APDRs, not just when it drops to some smaller-than-cap-but-still
    -nonzero count.

    Otherwise a brand new backlog that re-crosses the cap is wrongly logged at ``debug`` and
    skips writing audit rows again.
    """
    asset = Asset(name="asset-cap-drain-empty")
    apdrs = _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-drain-empty",
        asset=asset,
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    base = timezone.utcnow()
    for i, apdr in enumerate(apdrs):
        apdr.created_at = base + timedelta(seconds=i)
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 2
    caplog.set_level("DEBUG", logger="airflow.jobs.scheduler_job_runner.SchedulerJobRunner")

    apdr_ids = [apdr.id for apdr in apdrs]
    runner._report_partition_cap_backlog()  # run 1: 3 pending, cap 2 -> over cap
    assert _get_cap_reached_levels(caplog) == ["warning"]
    assert _count_audit_log(session) == 1
    assert runner._partition_cap_reported_dag_ids == {"cap-consumer-drain-empty"}

    runner._create_dagruns_for_partitioned_asset_dags(session=session)  # fires two of the three
    # The callback's own `create_session()` closed the shared scoped session, detaching the
    # earlier instances.
    apdrs = list(session.scalars(select(AssetPartitionDagRun).where(AssetPartitionDagRun.id.in_(apdr_ids))))
    fired = [apdr for apdr in apdrs if apdr.created_dag_run_id is not None]
    [leftover] = [apdr for apdr in apdrs if apdr.created_dag_run_id is None]
    assert len(fired) == 2
    # Resolve the one leftover APDR so the backlog is literally empty.
    leftover.created_dag_run_id = fired[0].created_dag_run_id
    session.commit()

    runner._report_partition_cap_backlog()  # run 2: 0 pending
    assert _count_audit_log(session) == 1, "the zero-pending run itself must not write any more audit rows"
    assert runner._partition_cap_reported_dag_ids == set()

    # A fresh backlog episode for the same consumer Dag: three more satisfied APDRs push the
    # pending count back above the cap.
    new_apdrs = [
        _produce_and_register_asset_event(
            dag_id=f"asset-event-producer-drain-empty-{i}",
            asset=asset,
            partition_key=key,
            session=session,
            dag_maker=dag_maker,
        )
        for i, key in enumerate(["k4", "k5", "k6"], start=1)
    ]
    base2 = timezone.utcnow()
    for i, apdr in enumerate(new_apdrs):
        apdr.created_at = base2 + timedelta(seconds=i)
    session.commit()

    runner._report_partition_cap_backlog()  # run 3: new episode, 3 pending
    assert _get_cap_reached_levels(caplog) == ["warning", "warning"], (
        "a new episode after a full drain-to-zero must warn, not silently log at debug"
    )
    assert _count_audit_log(session) == 2, (
        "a new episode after a full drain-to-zero must write audit rows again"
    )


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows", "clear_audit_log_rows")
@pytest.mark.parametrize(
    "audit_write_error",
    [
        pytest.param(IntegrityError("INSERT INTO log", {}, Exception("duplicate key")), id="dbapi_error"),
        pytest.param(InvalidRequestError("session already flushing"), id="non_dbapi_sqlalchemy_error"),
    ],
)
def test_partition_cap_audit_write_failure_leaves_dag_unreported(
    dag_maker: DagMaker, session: Session, audit_write_error: Exception
):
    """
    A failed audit write must not mark the Dag as reported, so the next run retries it.

    The set is only updated after the session block commits; the failure propagates to
    ``call_regular_interval(..., non_fatal=True)``, which swallows it.
    """
    _make_n_satisfied_apdrs(
        consumer_dag_id="cap-consumer-audit-failure",
        asset=Asset(name="asset-cap-audit-failure"),
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    runner._max_partition_dag_runs_per_loop = 1

    failing_session_cm = MagicMock()
    failing_session_cm.__enter__.return_value = MagicMock(spec=session)
    failing_session_cm.__enter__.return_value.execute.return_value = [("cap-consumer-audit-failure", 3)]
    failing_session_cm.__exit__.side_effect = audit_write_error

    with mock.patch("airflow.jobs.scheduler_job_runner.create_session", return_value=failing_session_cm):
        with pytest.raises(type(audit_write_error)):
            runner._report_partition_cap_backlog()

    assert runner._partition_cap_reported_dag_ids == set()
    assert _count_audit_log(session) == 0

    runner._report_partition_cap_backlog()

    assert runner._partition_cap_reported_dag_ids == {"cap-consumer-audit-failure"}
    assert [row.dag_id for row in _get_audit_logs(session)] == ["cap-consumer-audit-failure"]


def _set_asset_active(*, name: str, uri: str, session: Session, active: bool) -> None:
    """Toggle ``AssetActive`` row for an asset to simulate orphan / reactivation."""
    row = session.scalar(select(AssetActive).where(AssetActive.name == name, AssetActive.uri == uri))
    if active and row is None:
        session.add(AssetActive(name=name, uri=uri))
    elif not active and row is not None:
        session.delete(row)
    session.commit()


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_run_skips_when_asset_is_inactive(dag_maker: DagMaker, session: Session):
    """
    An otherwise-satisfied APDR does not fire while its upstream asset is inactive.

    If the asset becomes orphaned (no Dag declares it any more) while the consumer
    Dag still references it, firing on the stale ``PartitionedAssetKeyLog`` history
    would conflict with the declared topology — so the scheduler freezes the APDR
    instead.
    """
    asset = Asset(name="asset-inactive")
    [apdr] = _make_n_satisfied_apdrs(
        consumer_dag_id="inactive-asset-consumer",
        asset=asset,
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    _set_asset_active(name=asset.name, uri=asset.uri, session=session, active=False)

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partitioned_dag_run_resumes_when_asset_reactivates(dag_maker: DagMaker, session: Session):
    """
    A frozen APDR fires automatically once its asset is reactivated.

    Pairs with :func:`test_partitioned_dag_run_skips_when_asset_is_inactive` to pin
    the freeze ↔ resume contract: deactivation halts fire, reactivation resumes it
    without any other state change.
    """
    asset = Asset(name="asset-reactivate")
    [apdr] = _make_n_satisfied_apdrs(
        consumer_dag_id="reactivate-asset-consumer",
        asset=asset,
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    _set_asset_active(name=asset.name, uri=asset.uri, session=session, active=False)

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None
    assert partition_dags == set()

    _set_asset_active(name=asset.name, uri=asset.uri, session=session, active=True)
    partition_dags = runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert partition_dags == {"reactivate-asset-consumer"}


def _create_dagruns_in_a_loop(runner: SchedulerJobRunner, session: Session) -> None:
    """Run the Dag run creation step of a scheduler loop, which commits the loop's progress."""
    with prohibit_commit(session) as guard:
        runner._create_dagruns_for_dags(guard, session)


def _make_blocked_apdrs(
    *, consumer_dag_id: str, partition_keys: list[str], session: Session, dag_maker: DagMaker
) -> list[AssetPartitionDagRun]:
    """Build a consumer Dag on ``a & b`` plus one pending APDR per key that only ``a`` has reached."""
    asset_a = Asset(name=f"{consumer_dag_id}-a")
    asset_b = Asset(name=f"{consumer_dag_id}-b")
    with dag_maker(
        dag_id=consumer_dag_id,
        schedule=PartitionedAssetTimetable(
            assets=asset_a & asset_b, default_partition_mapper=IdentityMapper()
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()
    return [
        _produce_and_register_asset_event(
            dag_id=f"{consumer_dag_id}-producer-{i}",
            asset=asset_a,
            partition_key=key,
            session=session,
            dag_maker=dag_maker,
        )
        for i, key in enumerate(partition_keys)
    ]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("ready_in_blocked_dag", [True, False], ids=["same-dag", "other-dag"])
def test_ready_partition_not_starved_by_unsatisfied_apdrs(
    dag_maker: DagMaker, session: Session, ready_in_blocked_dag: bool
):
    """
    Older pending APDRs that stay unsatisfied must not keep a newer satisfied one from firing.

    More blocked APDRs than the cap were queued first. Taking the oldest APDRs up to the cap
    re-evaluates the same blocked ones on every loop and never reaches the satisfied one, whether
    it belongs to the same Dag or to another.
    """
    blocked = _make_blocked_apdrs(
        consumer_dag_id="blocked-consumer",
        partition_keys=["k1", "k2", "k3", "k4"],
        session=session,
        dag_maker=dag_maker,
    )
    if ready_in_blocked_dag:
        for name in ("a", "b"):
            ready = _produce_and_register_asset_event(
                dag_id=f"ready-producer-{name}",
                asset=Asset(name=f"blocked-consumer-{name}"),
                partition_key="ready",
                session=session,
                dag_maker=dag_maker,
            )
    else:
        [ready] = _make_n_satisfied_apdrs(
            consumer_dag_id="ready-consumer",
            asset=Asset(name="ready-asset"),
            partition_keys=["ready"],
            session=session,
            dag_maker=dag_maker,
        )
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 2
    # Start at the lowest id, so the satisfied APDR is the last one the rotation reaches.
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))

    for _ in range(math.ceil((len(blocked) + 1) / 2) + 1):
        runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(ready)
    assert ready.created_dag_run_id is not None
    for apdr in blocked:
        session.refresh(apdr)
        assert apdr.created_dag_run_id is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize(
    "refresh_interval", [0.0, _PARTITION_SNAPSHOT_REFRESH_SECONDS], ids=["full-read", "tail-read"]
)
def test_partition_apdr_queued_behind_a_backlog_fires_in_the_next_loop(
    dag_maker: DagMaker, session: Session, refresh_interval: float
):
    """
    A satisfied APDR queued after the scheduler read the pending ones fires in the next loop.

    More unsatisfied APDRs are pending than one loop evaluates, and the rotation is at the oldest
    ones. The scheduler finds the new APDR among the rows inserted since its last read (PostgreSQL
    and MySQL) or among the rows its last full read had not seen (SQLite), and evaluates it ahead
    of the rotation. An unsatisfied APDR that was new in an earlier loop does not take its place.
    """
    _make_blocked_apdrs(
        consumer_dag_id="backlog-consumer",
        partition_keys=[f"k{i}" for i in range(6)],
        session=session,
        dag_maker=dag_maker,
    )
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 2
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))
    runner._partition_ring.refresh_interval = refresh_interval
    _create_dagruns_in_a_loop(runner, session)
    _produce_and_register_asset_event(
        dag_id="backlog-late-producer",
        asset=Asset(name="backlog-consumer-a"),
        partition_key="late",
        session=session,
        dag_maker=dag_maker,
    )
    _create_dagruns_in_a_loop(runner, session)
    [ready] = _make_n_satisfied_apdrs(
        consumer_dag_id="new-consumer",
        asset=Asset(name="new-asset"),
        partition_keys=["new"],
        session=session,
        dag_maker=dag_maker,
    )

    _create_dagruns_in_a_loop(runner, session)

    session.refresh(ready)
    assert ready.created_dag_run_id is not None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_apdr_committed_below_the_highest_id_read_fires_after_the_next_full_read(
    dag_maker: DagMaker, session: Session
):
    """
    A pending APDR that appears with an id below the highest one read is found by the next full read.

    That is what a producer transaction committing after a higher id was read looks like. The read of
    the rows inserted since the last read only returns higher ids, so the periodic full read of the
    pending ids must find it.
    """
    [late] = _make_n_satisfied_apdrs(
        consumer_dag_id="late-consumer",
        asset=Asset(name="late-asset"),
        partition_keys=["late"],
        session=session,
        dag_maker=dag_maker,
    )
    other_run_id = session.scalar(select(DagRun.id).where(DagRun.dag_id != "late-consumer").limit(1))
    session.execute(
        update(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id == late.id)
        .values(created_dag_run_id=other_run_id)
    )
    session.commit()
    runner = _make_runner()
    ring = runner._partition_ring
    ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    assert ring.max_seen >= late.id
    session.execute(
        update(AssetPartitionDagRun).where(AssetPartitionDagRun.id == late.id).values(created_dag_run_id=None)
    )
    session.commit()

    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(late)
    assert late.created_dag_run_id is None

    # Let the refresh interval pass.
    assert ring._refreshed_at is not None
    ring._refreshed_at -= _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(late)
    assert late.created_dag_run_id is not None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_apdr_fired_by_another_scheduler_after_the_full_read_is_not_fired_again(
    dag_maker: DagMaker, session: Session
):
    """
    An APDR that another scheduler fired after this one read the pending ids gets no second Dag run.

    The rotation still holds its id until the next full read; the claim only locks rows that are
    still pending.
    """
    [apdr] = _make_n_satisfied_apdrs(
        consumer_dag_id="peer-fired-consumer",
        asset=Asset(name="peer-fired-asset"),
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    dag_model = session.get(DagModel, "peer-fired-consumer")
    assert dag_model is not None
    dag_model.set_scheduling_state(DagSchedulingState.PAUSED)
    session.commit()
    runner = _make_runner()
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    peer_run_id = session.scalar(select(DagRun.id).where(DagRun.dag_id != "peer-fired-consumer").limit(1))
    session.execute(
        update(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id == apdr.id)
        .values(created_dag_run_id=peer_run_id)
    )
    dag_model.set_scheduling_state(DagSchedulingState.ACTIVE)
    session.commit()

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    assert session.scalars(select(DagRun.id).where(DagRun.dag_id == "peer-fired-consumer")).all() == []


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_dag_eligibility_is_checked_on_every_loop_between_full_reads(
    dag_maker: DagMaker, session: Session
):
    """
    Pausing or unpausing a Dag takes effect on the next loop, not at the next full read of the pending ids.

    The full read keeps the pending APDRs of a paused Dag; each loop checks which Dags may fire.
    """
    _make_n_satisfied_apdrs(
        consumer_dag_id="pause-consumer",
        asset=Asset(name="pause-asset"),
        partition_keys=["k1", "k2"],
        session=session,
        dag_maker=dag_maker,
    )
    dag_model = session.get(DagModel, "pause-consumer")
    assert dag_model is not None
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 1
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS

    def fired() -> list[str | None]:
        return list(
            session.scalars(
                select(DagRun.partition_key).where(DagRun.dag_id == "pause-consumer").order_by(DagRun.id)
            )
        )

    for state, expected in [
        (DagSchedulingState.PAUSED, []),
        (DagSchedulingState.ACTIVE, ["k1"]),
        (DagSchedulingState.PAUSED, ["k1"]),
    ]:
        dag_model.set_scheduling_state(state)
        session.commit()
        runner._create_dagruns_for_partitioned_asset_dags(session=session)
        assert fired() == expected, state


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("state", [DagSchedulingState.PAUSED, DagSchedulingState.DRAINING])
def test_partition_dag_paused_after_the_eligibility_read_keeps_its_runs_pending(
    dag_maker: DagMaker, session: Session, state: DagSchedulingState
):
    """
    A Dag paused or draining after the eligibility read does not fire.

    The locking statement checks eligibility again, as the claim did before the rotation.
    """
    [apdr] = _make_n_satisfied_apdrs(
        consumer_dag_id="late-pause-consumer",
        asset=Asset(name="late-pause-asset"),
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    dag_model = session.get(DagModel, "late-pause-consumer")
    assert dag_model is not None
    runner = _make_runner()
    pick = _PartitionRing.pick

    def pick_then_change_state(ring: _PartitionRing, *args, **kwargs) -> list[int]:
        candidates = pick(ring, *args, **kwargs)
        dag_model.set_scheduling_state(state)
        session.flush()
        return candidates

    with mock.patch.object(_PartitionRing, "pick", pick_then_change_state):
        runner._create_dagruns_for_partitioned_asset_dags(session=session)

    assert session.scalars(select(DagRun.id).where(DagRun.dag_id == "late-pause-consumer")).all() == []
    session.refresh(apdr)
    assert apdr.created_dag_run_id is None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("outcome", ["fired", "stale"])
def test_partition_apdr_fired_or_deleted_is_not_claimed_again_before_the_next_full_read(
    dag_maker: DagMaker, session: Session, outcome: str
):
    """
    Until the next full read, the rotation skips the APDRs a loop fired or deleted as stale.

    Otherwise each of them would take a slot of the per-loop cap and a lock statement.
    """
    [apdr] = _make_n_satisfied_apdrs(
        consumer_dag_id="gone-consumer",
        asset=Asset(name="gone-asset"),
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    if outcome == "stale":
        apdr.rollup_fingerprint = {"stale": True}
        session.commit()
    runner = _make_runner()
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    created_run_ids = session.scalars(select(AssetPartitionDagRun.created_dag_run_id)).all()
    if outcome == "stale":
        assert created_run_ids == []
    else:
        assert len(created_run_ids) == 1
        assert created_run_ids[0] is not None

    with mock.patch(
        "airflow.jobs.scheduler_job_runner.with_row_locks", autospec=True, side_effect=with_row_locks
    ) as with_row_locks_spy:
        runner._create_dagruns_for_partitioned_asset_dags(session=session)

    assert with_row_locks_spy.call_count == 0


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_tail_read_moves_past_apdrs_that_are_not_pending(dag_maker: DagMaker, session: Session):
    """
    The read of the rows inserted since the last read moves past rows that are no longer pending.

    Otherwise every later loop would read them again.
    """
    with dag_maker(dag_id="tail-consumer", session=session):
        EmptyOperator(task_id="hi")
    run_id = dag_maker.create_dagrun(session=session).id
    _add_pending_apdrs(dag_id="tail-consumer", count=1, session=session)
    runner = _make_runner()
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._claim_pending_partition_dag_runs(session=session)
    fired = AssetPartitionDagRun(
        target_dag_id="tail-consumer", partition_key="fired", created_dag_run_id=run_id
    )
    session.add(fired)
    session.commit()

    runner._claim_pending_partition_dag_runs(session=session)

    assert runner._partition_ring.max_seen == fired.id


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_claim_replaces_and_moves_past_apdrs_another_scheduler_fired(
    dag_maker: DagMaker, session: Session
):
    """
    An APDR that another scheduler fired since the last full read neither costs the loop its slot nor
    gets tried again: the claim locks the next APDR instead, and the next loop starts after both.
    """
    with dag_maker(dag_id="refill-consumer", session=session):
        EmptyOperator(task_id="hi")
    peer_run_id = dag_maker.create_dagrun(session=session).id
    dag_model = session.get(DagModel, "refill-consumer")
    assert dag_model is not None
    dag_model.set_scheduling_state(DagSchedulingState.PAUSED)
    taken, first, second = _add_pending_apdrs(dag_id="refill-consumer", count=3, session=session)
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 1
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    assert runner._claim_pending_partition_dag_runs(session=session) == []
    session.execute(
        update(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id == taken)
        .values(created_dag_run_id=peer_run_id)
    )
    dag_model.set_scheduling_state(DagSchedulingState.ACTIVE)
    session.commit()

    claims = [
        [apdr.id for apdr in runner._claim_pending_partition_dag_runs(session=session)] for _ in range(2)
    ]

    assert claims == [[first], [second]]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_apdrs_with_the_same_created_at_fire_in_id_order(dag_maker: DagMaker, session: Session):
    """
    Satisfied APDRs queued at the same time fire in id order, whatever order the claim locked them in.

    Here the lower id is locked by a refill, after the higher one.
    """
    low, taken, high = _make_n_satisfied_apdrs(
        consumer_dag_id="tie-consumer",
        asset=Asset(name="tie-asset"),
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    low.created_at = high.created_at = timezone.utcnow() - timedelta(hours=1)
    dag_model = session.get(DagModel, "tie-consumer")
    assert dag_model is not None
    dag_model.set_scheduling_state(DagSchedulingState.PAUSED)
    session.commit()
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 2
    # Start at the middle row: the rotation is taken, high, low.
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(1))
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    peer_run_id = session.scalar(select(DagRun.id).where(DagRun.dag_id != "tie-consumer").limit(1))
    session.execute(
        update(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id == taken.id)
        .values(created_dag_run_id=peer_run_id)
    )
    dag_model.set_scheduling_state(DagSchedulingState.ACTIVE)
    session.commit()

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    fired = session.scalars(
        select(DagRun.partition_key).where(DagRun.dag_id == "tie-consumer").order_by(DagRun.id)
    ).all()
    assert fired == ["k1", "k3"]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_apdr_reusing_a_deleted_id_fires_in_the_next_loop_on_sqlite(
    dag_maker: DagMaker, session: Session
):
    """
    On SQLite the scheduler reads the pending ids in full every loop, because SQLite reuses the id of a
    deleted row and a read of the ids above the highest one seen would miss the new row.
    """
    if get_dialect_name(session) != "sqlite":
        pytest.skip("Only SQLite reuses ids")
    asset = Asset(name="reuse-asset")
    [stale] = _make_n_satisfied_apdrs(
        consumer_dag_id="reuse-consumer",
        asset=asset,
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    stale_id = stale.id
    stale.rollup_fingerprint = {"stale": True}
    session.commit()
    runner = _make_runner()
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.commit()
    assert session.get(AssetPartitionDagRun, stale_id) is None
    new = _produce_and_register_asset_event(
        dag_id="reuse-producer", asset=asset, partition_key="k2", session=session, dag_maker=dag_maker
    )
    assert new.id <= stale_id

    runner._create_dagruns_for_partitioned_asset_dags(session=session)

    session.refresh(new)
    assert new.created_dag_run_id is not None


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("state", ["paused", "draining", "stale", "missing"])
def test_partition_apdrs_of_ineligible_dags_do_not_take_the_cap(
    dag_maker: DagMaker, session: Session, state: str
):
    """
    Pending APDRs of a paused, draining, stale or missing Dag are passed over without counting towards
    the per-loop cap, so a satisfied APDR of another Dag fires in the first loop.
    """
    if state != "missing":
        with dag_maker(dag_id="ineligible-consumer", session=session):
            EmptyOperator(task_id="hi")
        dag_model = session.get(DagModel, "ineligible-consumer")
        assert dag_model is not None
        if state == "stale":
            dag_model.is_stale = True
        else:
            dag_model.set_scheduling_state(DagSchedulingState(state))
        session.commit()
    ineligible_ids = _add_pending_apdrs(dag_id="ineligible-consumer", count=10, session=session)
    [ready] = _make_n_satisfied_apdrs(
        consumer_dag_id="eligible-consumer",
        asset=Asset(name="eligible-asset"),
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 2
    # Start at the lowest id, so the ineligible APDRs come first in id order.
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))

    claimed = runner._claim_pending_partition_dag_runs(session=session)

    assert [apdr.id for apdr in claimed] == [ready.id]
    runner._partition_ring.rewind()
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(ready)
    assert ready.created_dag_run_id is not None
    assert session.scalar(
        select(func.count())
        .select_from(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id.in_(ineligible_ids), AssetPartitionDagRun.created_dag_run_id.is_(None))
    ) == len(ineligible_ids)


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("failing", ["create_dag_runs", "commit"])
def test_partition_fire_rolled_back_by_a_retried_loop_fires_in_the_retry(
    dag_maker: DagMaker, session: Session, failing: str
):
    """
    An APDR fired in a loop whose transaction is then retried after a database error fires in the retry.

    The rollback undoes the fire, so the scheduler must not remember the APDR as fired: its progress
    is kept only once the loop's transaction is committed, whether the error comes before the commit
    or from the commit itself.
    """
    [apdr] = _make_n_satisfied_apdrs(
        consumer_dag_id="retry-consumer",
        asset=Asset(name="retry-asset"),
        partition_keys=["k1"],
        session=session,
        dag_maker=dag_maker,
    )
    runner = _make_runner()
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    calls = 0

    with prohibit_commit(session) as guard:
        target = runner if failing == "create_dag_runs" else guard
        attribute = "_create_dag_runs" if failing == "create_dag_runs" else "commit"
        original = getattr(target, attribute)

        def fail_once(*args) -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OperationalError("COMMIT", {}, Exception("deadlock detected"))
            original(*args)

        with mock.patch.object(target, attribute, autospec=True, side_effect=fail_once):
            runner._create_dagruns_for_dags(guard, session)

    assert calls == 2
    session.refresh(apdr)
    assert apdr.created_dag_run_id is not None
    assert (
        session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == "retry-consumer")) == 1
    )


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_rotation_reports_each_completed_pass(stats, dag_maker: DagMaker, session: Session):
    """
    Each completed pass over the pending APDRs reports how many loops it took, how long it took and
    the age of the oldest APDR it evaluated. A pass that takes several loops is also logged, at most
    once per interval.

    The first pass starts at a random point of the rotation, so it is not reported.
    """
    blocked = _make_blocked_apdrs(
        consumer_dag_id="metrics-consumer",
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    now = timezone.utcnow()
    for apdr, age in zip(blocked, [timedelta(hours=1), timedelta(minutes=1), timedelta(minutes=1)]):
        apdr.created_at = now - age
    session.commit()
    log = mock.create_autospec(Logger, instance=True)
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)], log=log
    )
    runner._max_partition_dag_runs_per_loop = 2
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))

    with time_machine.travel(now, tick=False):
        # Claimed per loop: k1 k2, k3 k1 (passes the end: the first pass ends), k2 k3 (reaches the
        # end), k1 k2, k3 k1 (passes the end), k2 k3 (reaches the end), k1 k2, k3 k1 (passes the end).
        # k1, claimed after the end, counts towards the next pass.
        for _ in range(8):
            _create_dagruns_in_a_loop(runner, session)

    def gauge(name: str) -> list:
        return [call.args[1] for call in stats.gauge.call_args_list if call.args[0] == name]

    durations = [
        call.args[1]
        for call in stats.timing.call_args_list
        if call.args[0] == "scheduler.asset_partitions.pass_duration"
    ]
    assert gauge("scheduler.asset_partitions.pass_loops") == [1, 2, 1, 2]
    assert gauge("scheduler.asset_partitions.oldest_pending_age") == [3600.0] * 4
    assert len(durations) == 4
    assert all(isinstance(duration, timedelta) for duration in durations)
    log.info.assert_called_once_with(mock.ANY, loops=2, per_loop=2)


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_rotation_log_skips_one_loop_passes_and_repeats_after_the_interval(
    dag_maker: DagMaker, session: Session
):
    """The log line about passes that take several loops is not logged for one-loop passes, nor more often than its interval."""
    _make_blocked_apdrs(
        consumer_dag_id="log-consumer",
        partition_keys=["k1", "k2", "k3", "k4"],
        session=session,
        dag_maker=dag_maker,
    )
    log = mock.create_autospec(Logger, instance=True)
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)], log=log
    )
    runner._max_partition_dag_runs_per_loop = 3
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))

    # Claimed per loop: k1 k2 k3, k4 k1 k2 (passes the end: the first pass ends), k3 k4 k1 (passes the
    # end: a one-loop pass), k2 k3 k4 (reaches the end: a one-loop pass).
    for _ in range(4):
        _create_dagruns_in_a_loop(runner, session)
    log.info.assert_not_called()
    # Then k1 k2 k3, k4 k1 k2 (passes the end: a two-loop pass).
    for _ in range(2):
        _create_dagruns_in_a_loop(runner, session)
    log.info.assert_called_once_with(mock.ANY, loops=2, per_loop=3)
    assert runner._partition_pass_logged_at is not None
    runner._partition_pass_logged_at -= _PARTITION_PASS_LOG_INTERVAL_SECONDS
    # Then two one-loop passes and a two-loop pass, as above.
    for _ in range(4):
        _create_dagruns_in_a_loop(runner, session)

    assert log.info.call_count == 2


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_rotation_that_fits_in_one_loop_reports_one_loop_passes(
    stats, dag_maker: DagMaker, session: Session
):
    """Every pass takes one loop while one loop evaluates every pending APDR, also once the APDR at the cursor goes away."""
    older, _ = _make_blocked_apdrs(
        consumer_dag_id="one-loop-consumer", partition_keys=["k1", "k2"], session=session, dag_maker=dag_maker
    )
    log = mock.create_autospec(Logger, instance=True)
    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)], log=log
    )
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(1))
    runner._partition_ring.refresh_interval = 0.0
    # Claimed per loop: k2 k1 (passes the end: the first pass ends), k2 k1; the cursor stays at k1.
    for _ in range(2):
        _create_dagruns_in_a_loop(runner, session)
    session.execute(delete(AssetPartitionDagRun).where(AssetPartitionDagRun.id == older.id))
    session.commit()

    for _ in range(2):
        _create_dagruns_in_a_loop(runner, session)

    pass_loops = [
        call.args[1]
        for call in stats.gauge.call_args_list
        if call.args[0] == "scheduler.asset_partitions.pass_loops"
    ]
    assert pass_loops == [1, 1, 1]
    log.info.assert_not_called()


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize("how", ["deleted", "paused"])
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_oldest_pending_age_is_reset_once_nothing_is_left_to_evaluate(
    stats, dag_maker: DagMaker, session: Session, how: str
):
    """A gauge keeps its last value, so the oldest pending age is reported as 0 once none can be evaluated."""
    [apdr] = _make_blocked_apdrs(
        consumer_dag_id="age-consumer", partition_keys=["k1"], session=session, dag_maker=dag_maker
    )
    runner = _make_runner()
    runner._partition_ring.refresh_interval = 0.0

    def get_ages() -> list:
        return [
            call.args[1]
            for call in stats.gauge.call_args_list
            if call.args[0] == "scheduler.asset_partitions.oldest_pending_age"
        ]

    for _ in range(3):
        _create_dagruns_in_a_loop(runner, session)
    reported = len(get_ages())
    assert reported > 0
    assert all(age > 0 for age in get_ages())
    if how == "deleted":
        session.execute(delete(AssetPartitionDagRun).where(AssetPartitionDagRun.id == apdr.id))
    else:
        dag_model = session.get(DagModel, "age-consumer")
        assert dag_model is not None
        dag_model.set_scheduling_state(DagSchedulingState.PAUSED)
    session.commit()

    for _ in range(2):
        _create_dagruns_in_a_loop(runner, session)

    assert get_ages()[reported:] == [0]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_oldest_pending_age_is_reset_while_only_new_apdrs_arrive_and_fire(
    stats, dag_maker: DagMaker, session: Session
):
    """
    Once the APDRs of the last pass have fired, a loop that evaluates only new APDRs, which fire, has
    nothing to rotate over and ends no pass, so the age that pass reported is reset rather than kept.
    """
    now = timezone.utcnow()
    keys = ["k1", "k2"]
    blocked = _make_blocked_apdrs(
        consumer_dag_id="drained-consumer", partition_keys=keys, session=session, dag_maker=dag_maker
    )
    for apdr in blocked:
        apdr.created_at = now - timedelta(hours=1)
    session.commit()
    asset = Asset(name="arrivals-asset")
    _make_n_satisfied_apdrs(
        consumer_dag_id="arrivals-consumer",
        asset=asset,
        partition_keys=[],
        session=session,
        dag_maker=dag_maker,
    )
    runner = _make_runner()
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))
    runner._partition_ring.refresh_interval = 0.0

    with time_machine.travel(now, tick=False):
        # The first pass, partial, ends in the first loop, and the second one in the second loop.
        for _ in range(2):
            _create_dagruns_in_a_loop(runner, session)
        # The second input arrives: both APDRs fire in the next loop, which ends a third pass.
        for i, key in enumerate(keys):
            _produce_and_register_asset_event(
                dag_id=f"drained-consumer-b-producer-{i}",
                asset=Asset(name="drained-consumer-b"),
                partition_key=key,
                session=session,
                dag_maker=dag_maker,
            )
        _create_dagruns_in_a_loop(runner, session)
        for i in range(3):
            _produce_and_register_asset_event(
                dag_id=f"arrivals-producer-{i}",
                asset=asset,
                partition_key=f"n{i}",
                session=session,
                dag_maker=dag_maker,
            )
            _create_dagruns_in_a_loop(runner, session)

    ages = [
        call.args[1]
        for call in stats.gauge.call_args_list
        if call.args[0] == "scheduler.asset_partitions.oldest_pending_age"
    ]
    assert ages == [3600.0, 3600.0, 0]
    created = session.execute(
        select(DagRun.dag_id, func.count())
        .where(DagRun.dag_id.in_(["drained-consumer", "arrivals-consumer"]))
        .group_by(DagRun.dag_id)
    ).all()
    assert sorted(created) == [("arrivals-consumer", 3), ("drained-consumer", 2)]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_oldest_pending_age_is_kept_while_another_scheduler_holds_every_apdr(
    stats, dag_maker: DagMaker, session: Session
):
    """A pass in which another scheduler held every APDR claims none, which does not mean that none is left."""
    _make_blocked_apdrs(
        consumer_dag_id="held-consumer", partition_keys=["k1"], session=session, dag_maker=dag_maker
    )
    runner = _make_runner()
    for _ in range(2):
        _create_dagruns_in_a_loop(runner, session)
    # SKIP LOCKED returns none of the rows another scheduler holds.
    with mock.patch(
        "airflow.jobs.scheduler_job_runner.with_row_locks",
        autospec=True,
        side_effect=lambda query, **kwargs: with_row_locks(query.where(false()), **kwargs),
    ):
        _create_dagruns_in_a_loop(runner, session)
    _create_dagruns_in_a_loop(runner, session)

    ages = [
        call.args[1]
        for call in stats.gauge.call_args_list
        if call.args[0] == "scheduler.asset_partitions.oldest_pending_age"
    ]
    assert len(ages) == 2
    assert all(age > 0 for age in ages)


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_pass_ended_by_a_retried_loop_is_reported_once(
    stats, dag_maker: DagMaker, session: Session
):
    """A pass is reported once the loop that ended it is committed, so a loop retried after a database error reports it once."""
    _make_blocked_apdrs(
        consumer_dag_id="retried-pass-consumer", partition_keys=["k1"], session=session, dag_maker=dag_maker
    )
    runner = _make_runner()
    _create_dagruns_in_a_loop(runner, session)
    calls = 0

    with prohibit_commit(session) as guard:
        original = guard.commit

        def fail_once(*args) -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OperationalError("COMMIT", {}, Exception("deadlock detected"))
            original(*args)

        with mock.patch.object(guard, "commit", autospec=True, side_effect=fail_once):
            runner._create_dagruns_for_dags(guard, session)

    assert calls == 2
    pass_loops = [
        call.args[1]
        for call in stats.gauge.call_args_list
        if call.args[0] == "scheduler.asset_partitions.pass_loops"
    ]
    assert pass_loops == [1]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_pass_after_a_time_with_nothing_pending_leaves_out_the_apdrs_of_before(
    stats, dag_maker: DagMaker, session: Session
):
    """A loop with nothing pending makes the pass in progress partial, so it is never reported with the APDRs that left."""
    start = timezone.utcnow()
    blocked = _make_blocked_apdrs(
        consumer_dag_id="lull-consumer",
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    for apdr in blocked:
        apdr.created_at = start - timedelta(hours=1)
    session.commit()
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 2
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(2))
    runner._partition_ring.refresh_interval = 0.0
    with time_machine.travel(start, tick=False):
        # Claims k3 k1: k1, claimed after the end, counts towards the next pass.
        _create_dagruns_in_a_loop(runner, session)
        session.execute(delete(AssetPartitionDagRun))
        session.commit()
        _create_dagruns_in_a_loop(runner, session)
    with time_machine.travel(start + timedelta(hours=1), tick=False):
        for i, key in enumerate(["k4", "k5", "k6"]):
            _produce_and_register_asset_event(
                dag_id=f"lull-consumer-late-producer-{i}",
                asset=Asset(name="lull-consumer-a"),
                partition_key=key,
                session=session,
                dag_maker=dag_maker,
            )
        for _ in range(3):
            _create_dagruns_in_a_loop(runner, session)

    ages = [
        call.args[1]
        for call in stats.gauge.call_args_list
        if call.args[0] == "scheduler.asset_partitions.oldest_pending_age"
    ]
    # 0 once nothing is pending, then only the age of the APDRs added an hour later. How many passes
    # end in the three loops depends on whether the new APDRs reuse the ids of the deleted ones, as
    # on SQLite: a pass whose APDRs have all gone ends in the next loop.
    assert ages[0] == 0
    assert len(ages) > 1
    assert all(age < 60 for age in ages[1:])


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.stats", autospec=True)
def test_partition_oldest_pending_age_is_reset_once_by_a_new_scheduler_with_nothing_pending(
    stats, session: Session
):
    """A gauge keeps the value that a previous scheduler process reported, so a new one reports 0 once."""
    runner = _make_runner()

    for _ in range(2):
        runner._claim_pending_partition_dag_runs(session=session)

    ages = [
        call.args[1]
        for call in stats.gauge.call_args_list
        if call.args[0] == "scheduler.asset_partitions.oldest_pending_age"
    ]
    assert ages == [0]


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_loop_without_changes_writes_nothing(dag_maker: DagMaker, session: Session):
    """A loop over pending APDRs that nothing changed writes nothing: the rotation lives in memory."""
    _make_blocked_apdrs(
        consumer_dag_id="idle-consumer",
        partition_keys=["k1", "k2", "k3"],
        session=session,
        dag_maker=dag_maker,
    )
    runner = _make_runner()
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    statements: list[str] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    sa_event.listen(settings.engine, "before_cursor_execute", record)
    try:
        assert runner._create_dagruns_for_partitioned_asset_dags(session=session) == set()
    finally:
        sa_event.remove(settings.engine, "before_cursor_execute", record)

    assert statements
    assert [s for s in statements if s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))] == []


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize(("dialect", "second_loop_queries"), [("postgresql", 3), ("mysql", 3), ("sqlite", 4)])
@mock.patch("airflow.jobs.scheduler_job_runner.get_dialect_name", autospec=True)
def test_partition_claim_queries_do_not_grow_with_pending_apdrs(
    get_dialect_name_mock, dag_maker: DagMaker, session: Session, dialect: str, second_loop_queries: int
):
    """
    A loop that reads every pending id issues four queries, and a loop in between issues three.

    The full read is ``max(id)`` and the read of every pending id; a loop in between reads only the
    ids inserted since. Both then check the eligibility of the Dags, one query per 500 of them, and
    lock one cap's worth of rows by primary key. SQLite reuses the ids of deleted rows, so it reads
    in full on every loop.
    """
    get_dialect_name_mock.return_value = dialect
    for dag_id in ("queries-a", "queries-b", "queries-c"):
        with dag_maker(dag_id=dag_id, session=session):
            EmptyOperator(task_id="hi")
        _add_pending_apdrs(dag_id=dag_id, count=5, session=session)
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 4

    with count_queries(session=session) as first_queries:
        first = runner._claim_pending_partition_dag_runs(session=session)
    with count_queries(session=session) as second_queries:
        second = runner._claim_pending_partition_dag_runs(session=session)

    assert sum(first_queries.values()) == 4
    assert sum(second_queries.values()) == second_loop_queries
    assert len(first) == len(second) == 4


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner._PARTITION_ELIGIBILITY_CHUNK_SIZE", 2)
def test_partition_dag_eligibility_is_read_in_chunks(dag_maker: DagMaker, session: Session):
    """The eligibility of the Dags with pending APDRs is read in chunks, which bounds the bind parameters of a query."""
    for dag_id in ("chunk-a", "chunk-b", "chunk-c"):
        with dag_maker(dag_id=dag_id, session=session):
            EmptyOperator(task_id="hi")
        _add_pending_apdrs(dag_id=dag_id, count=1, session=session)
    paused = session.get(DagModel, "chunk-b")
    assert paused is not None
    paused.set_scheduling_state(DagSchedulingState.PAUSED)
    session.commit()
    runner = _make_runner()

    with count_queries(session=session) as queries:
        claimed = runner._claim_pending_partition_dag_runs(session=session)

    # max(id), the read of every pending id, two eligibility chunks and one lock.
    assert sum(queries.values()) == 5
    assert sorted(apdr.target_dag_id for apdr in claimed) == ["chunk-a", "chunk-c"]


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_full_read_streams_the_pending_ids(dag_maker: DagMaker, session: Session):
    """The full read streams the pending ids rather than buffer every row before the ring copies them."""
    with dag_maker(dag_id="stream-consumer", session=session):
        EmptyOperator(task_id="hi")
    _add_pending_apdrs(dag_id="stream-consumer", count=1, session=session)
    runner = _make_runner()
    streamed: list[list[str]] = []

    def record(orm_execute_state) -> None:
        if orm_execute_state.execution_options.get("yield_per"):
            streamed.append(list(orm_execute_state.statement.selected_columns.keys()))

    sa_event.listen(session, "do_orm_execute", record)
    try:
        runner._claim_pending_partition_dag_runs(session=session)
    finally:
        sa_event.remove(session, "do_orm_execute", record)

    assert streamed == [["id", "target_dag_id"]]


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_new_apdrs_take_at_most_half_of_a_loop(dag_maker: DagMaker, session: Session):
    """APDRs not seen before take at most half the per-loop cap, so that the rotation keeps at least half of each loop."""
    with dag_maker(dag_id="fresh-split-consumer", session=session):
        EmptyOperator(task_id="hi")
    old = _add_pending_apdrs(dag_id="fresh-split-consumer", count=8, session=session)
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 4
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    assert sorted(apdr.id for apdr in runner._claim_pending_partition_dag_runs(session=session)) == old[:4]
    new = _add_pending_apdrs(dag_id="fresh-split-consumer", count=4, session=session)

    claimed = runner._claim_pending_partition_dag_runs(session=session)

    assert sorted(apdr.id for apdr in claimed) == [*old[4:6], *new[:2]]


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
@mock.patch("airflow.jobs.scheduler_job_runner.with_row_locks", autospec=True, side_effect=with_row_locks)
def test_partition_claim_stops_at_the_refill_limit(with_row_locks_spy, dag_maker: DagMaker, session: Session):
    """
    A loop locks at most ``1 + MAX_PARTITION_CLAIM_REFILLS_PER_LOOP`` chunks, however many of the
    APDRs it picked are no longer pending. The next loop goes on after the last APDR it tried.
    """
    with dag_maker(dag_id="refill-consumer", session=session):
        EmptyOperator(task_id="hi")
    peer_run_id = dag_maker.create_dagrun(session=session).id
    dag_model = session.get(DagModel, "refill-consumer")
    assert dag_model is not None
    dag_model.set_scheduling_state(DagSchedulingState.PAUSED)
    ids = _add_pending_apdrs(dag_id="refill-consumer", count=8, session=session)
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 2
    runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    # Read every pending APDR while the Dag is paused, so that the rotation starts at the first one.
    assert runner._claim_pending_partition_dag_runs(session=session) == []
    # Another scheduler fires the next four.
    session.execute(
        update(AssetPartitionDagRun)
        .where(AssetPartitionDagRun.id.in_(ids[1:5]))
        .values(created_dag_run_id=peer_run_id)
    )
    dag_model.set_scheduling_state(DagSchedulingState.ACTIVE)
    session.commit()

    claimed = runner._claim_pending_partition_dag_runs(session=session)

    assert [apdr.id for apdr in claimed] == ids[:1]
    assert with_row_locks_spy.call_count == 1 + MAX_PARTITION_CLAIM_REFILLS_PER_LOOP
    assert [apdr.id for apdr in runner._claim_pending_partition_dag_runs(session=session)] == ids[5:7]


@pytest.mark.db_test
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_tail_read_reads_at_most_what_a_loop_can_lock(dag_maker: DagMaker, session: Session):
    """The read of the rows inserted since the last read stops at what one loop can lock; the next loop reads on."""
    with dag_maker(dag_id="tail-limit-consumer", session=session):
        EmptyOperator(task_id="hi")
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 1
    runner._partition_ring.refresh_interval = _PARTITION_SNAPSHOT_REFRESH_SECONDS
    runner._claim_pending_partition_dag_runs(session=session)
    ids = _add_pending_apdrs(dag_id="tail-limit-consumer", count=6, session=session)

    runner._claim_pending_partition_dag_runs(session=session)
    assert runner._partition_ring.max_seen == ids[3]
    runner._claim_pending_partition_dag_runs(session=session)
    assert runner._partition_ring.max_seen == ids[5]


@pytest.mark.backend("postgres", "mysql")
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_claim_locks_only_the_claimed_rows_on_backend(dag_maker: DagMaker, session: Session):
    """
    The claim row-locks at most the per-loop cap, not every pending APDR it read.

    Rows are read without locks and then locked by primary key, so the lock footprint does not
    depend on the query plan. A single locking read over the pending rows locks every row it
    scans on MySQL.
    """
    with dag_maker(dag_id="lock-footprint-consumer", session=session):
        EmptyOperator(task_id="hi")
    session.commit()
    ids = _add_pending_apdrs(dag_id="lock-footprint-consumer", count=12, session=session)
    runner = _make_runner()
    runner._max_partition_dag_runs_per_loop = 4

    with create_session(scoped=False) as scheduler_session, create_session(scoped=False) as peer:
        claimed = {apdr.id for apdr in runner._claim_pending_partition_dag_runs(session=scheduler_session)}
        lockable = set(
            peer.scalars(
                with_row_locks(
                    select(AssetPartitionDagRun.id).where(AssetPartitionDagRun.id.in_(ids)),
                    of=AssetPartitionDagRun,
                    skip_locked=True,
                    session=peer,
                )
            )
        )
        dag_lockable = peer.scalars(
            with_row_locks(
                select(DagModel.dag_id).where(DagModel.dag_id == "lock-footprint-consumer"),
                of=DagModel,
                skip_locked=True,
                session=peer,
            )
        ).all()
        peer.rollback()
        scheduler_session.rollback()

    assert len(claimed) == 4
    assert lockable == set(ids) - claimed
    # The eligibility check in the locking statement does not lock the Dag row.
    assert dag_lockable == ["lock-footprint-consumer"]


@pytest.mark.backend("postgres", "mysql")
@pytest.mark.usefixtures("clear_asset_partition_rows")
def test_partition_claims_of_two_schedulers_are_disjoint_on_backend(dag_maker: DagMaker, session: Session):
    """
    Two schedulers in lockstep claim disjoint APDRs, and the second still claims a full batch.

    Both rotations start at the same row, so the second scheduler's first chunk is exactly the
    rows the first one holds. SKIP LOCKED passes over them and the refill claims the next rows.
    """
    with dag_maker(dag_id="ha-claim-consumer", session=session):
        EmptyOperator(task_id="hi")
    session.commit()
    ids = _add_pending_apdrs(dag_id="ha-claim-consumer", count=12, session=session)
    runners = [_make_runner(), _make_runner()]
    for runner in runners:
        runner._max_partition_dag_runs_per_loop = 4
        runner._partition_ring = _PartitionRing(rng=_make_rng_starting_at(0))

    with create_session(scoped=False) as first_session, create_session(scoped=False) as second_session:
        first = [apdr.id for apdr in runners[0]._claim_pending_partition_dag_runs(session=first_session)]
        second = [apdr.id for apdr in runners[1]._claim_pending_partition_dag_runs(session=second_session)]
        second_session.rollback()
        first_session.rollback()

    assert first == ids[:4]
    assert second == ids[4:8]


class TestPartitionRing:
    """The rotation of pending APDRs, without a database: ids are claimed as :meth:`pick` returns them."""

    @staticmethod
    def _claim(
        ring: _PartitionRing, eligible: set[str], *, limit: int = 10, fresh_limit: int = 2, now: float = 0.0
    ) -> list[int]:
        picked = ring.pick(eligible, limit=limit, fresh_limit=fresh_limit)
        ring.advance(len(picked), [], now=now)
        return picked

    def test_rows_not_seen_before_are_claimed_ahead_of_the_rotation(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=0.0)
        assert self._claim(ring, {"a"}, limit=2) == [1, 2]

        ring.add_tail([(4, "a", None), (5, "a", 7), (6, "a", None)])

        assert ring.max_seen == 6
        assert self._claim(ring, {"a"}, limit=3) == [4, 6, 3]
        # The rotation reaches the new rows too, in the pass after the one they were added in.
        assert self._claim(ring, {"a"}, limit=3) == [1, 2, 3]
        assert self._claim(ring, {"a"}, limit=3) == [4, 6, 1]

    def test_refresh_marks_rows_it_had_not_seen_as_new_except_on_the_first_read(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(2, "a"), (5, "a")], max_id=5, now=0.0)
        assert ring.fresh == []
        ring.discard([5])

        ring.refresh([(2, "a"), (3, "a"), (5, "a")], max_id=6, now=30.0)

        assert ring.fresh == [3]
        assert ring.gone == set()
        assert ring.max_seen == 6

    def test_rows_of_ineligible_dags_are_skipped_without_counting_towards_the_limit(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "paused"), (2, "paused"), (3, "paused"), (4, "a")], max_id=4, now=0.0)

        assert self._claim(ring, {"a"}, limit=1) == [4]

    def test_rows_fired_or_deleted_are_skipped_until_the_next_full_read(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=0.0)
        ring.discard([2])

        assert self._claim(ring, {"a"}) == [1, 3]

    def test_rows_not_seen_before_take_at_most_the_fresh_limit(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a"), (4, "a")], max_id=4, now=0.0)
        assert self._claim(ring, {"a"}, limit=2) == [1, 2]
        ring.add_tail([(apdr_id, "a", None) for apdr_id in range(5, 11)])

        assert self._claim(ring, {"a"}, limit=4, fresh_limit=2) == [5, 6, 3, 4]

    def test_rotation_stays_in_id_order_when_a_lower_id_is_read_after_a_higher_one(self):
        # Row 3 committed between the read of the table's highest id (1) and the read of the pending
        # rows, and row 2 after both: the tail read returns row 2 after the full read returned row 3.
        ring = _PartitionRing(rng=_make_rng_starting_at(1))
        ring.refresh([(1, "a"), (3, "a")], max_id=1, now=0.0)
        assert self._claim(ring, {"a"}, limit=1, fresh_limit=0) == [3]
        ring.add_tail([(2, "a", None), (3, "a", None)])

        assert self._claim(ring, {"a"}, limit=2, fresh_limit=0) == [1, 2]

    def test_rewind_undoes_the_progress_since_the_last_commit(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a"), (4, "a")], max_id=4, now=0.0)
        assert self._claim(ring, {"a"}, limit=2) == [1, 2]
        ring.commit()
        ring.add_tail([(5, "a", None)])
        assert self._claim(ring, {"a"}, limit=3) == [5, 3, 4]
        ring.discard([3])

        ring.rewind()

        assert ring.gone == set()
        # The row read since the commit is new again, and the rows claimed since then are claimed again.
        assert self._claim(ring, {"a"}, limit=3) == [5, 3, 4]

    def test_rows_claimed_in_a_committed_loop_are_not_new_again(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a"), (4, "a")], max_id=4, now=0.0)
        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [1, 2]
        ring.commit()
        ring.add_tail([(5, "a", None)])
        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [5, 3]
        ring.commit()

        ring.rewind()  # at the start of the next loop

        # Row 5 is not claimed as new again: it waits for the next pass, which starts at row 1.
        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [4, 1]

    def test_rows_a_full_read_found_new_stay_new_after_a_rewind(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=0.0)
        assert self._claim(ring, {"a"}, limit=1, fresh_limit=1) == [1]
        ring.commit()
        ring.refresh([(1, "a"), (2, "a"), (3, "a"), (4, "a")], max_id=4, now=1.0)
        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [4, 2]

        ring.rewind()

        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [4, 2]

    def test_rows_not_seen_before_are_claimed_in_id_order(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a")], max_id=1, now=0.0)
        self._claim(ring, {"a"}, limit=1, fresh_limit=0)
        # Row 5 committed after the full read took max(id) = 3, and row 4 after the full read.
        ring.refresh([(1, "a"), (5, "a")], max_id=3, now=30.0)
        ring.add_tail([(4, "a", None), (5, "a", None)])

        assert self._claim(ring, {"a"}, limit=1, fresh_limit=1) == [4]

    def test_new_rows_of_an_ineligible_dag_take_no_slot(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a")], max_id=1, now=0.0)
        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [1]
        ring.add_tail([(2, "paused", None), (3, "a", None)])

        assert self._claim(ring, {"a"}, limit=2, fresh_limit=1) == [3, 1]

    def test_rows_of_a_dag_that_leaves_the_eligible_set_leave_the_rotation(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "b")], max_id=2, now=0.0)
        assert self._claim(ring, {"a", "b"}, limit=2, fresh_limit=0) == [1, 2]

        assert self._claim(ring, {"a"}, limit=2, fresh_limit=0) == [1]

    def test_rows_of_a_dag_that_becomes_eligible_join_the_rotation_in_id_order(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        rows = [(apdr_id, "b" if apdr_id % 2 == 0 and apdr_id <= 20 else "a") for apdr_id in range(1, 24)]
        ring.refresh(rows, max_id=len(rows), now=0.0)
        assert self._claim(ring, {"a"}, limit=1, fresh_limit=0) == [1]

        claimed = self._claim(ring, {"a", "b"}, limit=len(rows), fresh_limit=0)

        assert claimed == [apdr_id for apdr_id, _ in rows][1:] + [1]

    def test_full_read_while_a_dag_becomes_eligible_rebuilds_the_rotation(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "b")], max_id=3, now=0.0)
        assert self._claim(ring, {"a"}, limit=1, fresh_limit=0) == [1]
        # Row 1 fired, and the full read finds row 4.
        ring.refresh([(2, "a"), (3, "b"), (4, "a")], max_id=4, now=30.0)

        assert self._claim(ring, {"a", "b"}, limit=10, fresh_limit=0) == [2, 3, 4]

    def test_rewind_undoes_the_pass_bookkeeping(self):
        base = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
        created = {1: base + timedelta(minutes=30), 2: base, 3: base + timedelta(minutes=45)}
        apdrs = {
            apdr_id: AssetPartitionDagRun(
                id=apdr_id, target_dag_id="a", partition_key=f"k{apdr_id}", created_at=created_at
            )
            for apdr_id, created_at in created.items()
        }
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(apdr_id, "a") for apdr_id in created], max_id=3, now=0.0)

        def run_loop(now: float) -> None:
            ring.rewind()
            picked = ring.pick({"a"}, limit=2, fresh_limit=0)
            ring.advance(len(picked), [apdrs[apdr_id] for apdr_id in picked], now=now)

        reported = []
        for now in (1.0, 2.0, 3.0, 4.0):
            run_loop(now)
            reported.append(ring.commit())
        # A loop that ends a pass is rolled back and retried: the pass is reported once, with the
        # loops, duration and oldest row it would have had without the retry.
        run_loop(5.0)
        run_loop(5.0)
        reported.append(ring.commit())

        assert reported == [None, None, (1, 1.0, base), None, (2, 2.0, base)]

    def test_rewind_drops_a_pass_that_the_rolled_back_loop_ended(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a")], max_id=2, now=0.0)
        ring.advance(len(ring.pick({"a"}, limit=2, fresh_limit=0)), [], now=1.0)
        ring.commit()
        ring.advance(len(ring.pick({"a"}, limit=2, fresh_limit=0)), [], now=2.0)

        # The loop is rolled back, and the Dag is paused before the retry.
        ring.rewind()
        ring.advance(len(ring.pick(set(), limit=2, fresh_limit=0)), [], now=2.0)

        assert ring.commit() is None

    def test_loops_with_nothing_eligible_are_not_counted_in_a_pass(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=0.0)
        reported = []
        # The Dag is paused for 50 loops in the middle.
        for now, eligible in enumerate([{"a"}] * 4 + [set()] * 50 + [{"a"}] * 6):
            picked = ring.pick(eligible, limit=2, fresh_limit=0)
            ring.advance(len(picked), [], now=float(now))
            reported.append(ring.commit())

        # The pass interrupted by the pause is not reported, rather than as a pass that spans the pause.
        assert [pass_.loops for pass_ in reported if pass_] == [1, 1, 2, 1]

    def test_a_pass_ends_when_the_rotation_reaches_its_end_and_the_first_pass_is_not_reported(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(1))
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=0.0)
        reported = []
        for now in (1.0, 2.0, 3.0, 4.0, 5.0):
            ring.pick({"a"}, limit=2, fresh_limit=0)
            ring.advance(2, [], now=now)
            reported.append(ring.commit())

        # Claimed: [2, 3] (reaches the end: the first, partial, pass ends), [1, 2], [3, 1] (passes
        # the end), [2, 3] (reaches the end), [1, 2].
        assert reported == [None, None, (2, 2.0, None), (1, 1.0, None), None]

    def test_a_pass_ends_at_the_highest_id_it_started_with_while_new_rows_keep_arriving(self):
        # Two new rows per loop that stay pending take the two new-row slots, and the rotation gets
        # the other two: an end that moved with the new rows would never be reached.
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(apdr_id, "a") for apdr_id in range(1, 5)], max_id=4, now=0.0)
        next_id = 5
        reported = []
        for now in range(1, 31):
            ring.add_tail([(next_id, "a", None), (next_id + 1, "a", None)])
            next_id += 2
            ring.advance(len(ring.pick({"a"}, limit=4, fresh_limit=2)), [], now=float(now))
            reported.append(ring.commit())

        # The first, partial, pass ends at row 6, the highest when it started, in loop 3. Each pass then
        # covers the rows pending when it started (10, then 20), which double meanwhile.
        assert [pass_.loops for pass_ in reported if pass_] == [5, 10]

    def test_rewind_restores_the_end_of_the_pass_in_progress(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a")], max_id=2, now=0.0)
        self._claim(ring, {"a"}, limit=2, fresh_limit=0)
        ring.commit()
        ring.add_tail([(3, "a", None)])
        # A loop that ends the pass, and so moves the end to row 3, is rolled back.
        assert self._claim(ring, {"a"}, limit=3, fresh_limit=0) == [1, 2, 3]
        assert ring.pass_end == 3

        ring.rewind()

        assert ring.pass_end == 2

    def test_a_row_the_next_pass_skips_after_the_end_counts_towards_its_oldest(self):
        base = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
        apdrs = {
            19: AssetPartitionDagRun(id=19, target_dag_id="a", partition_key="k19", created_at=base),
            20: AssetPartitionDagRun(
                id=20, target_dag_id="b", partition_key="k20", created_at=base + timedelta(hours=1)
            ),
        }
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(19, "a"), (20, "b")], max_id=20, now=0.0)
        reported = []
        # Dag b becomes eligible after the first pass started, so row 20 comes after its end. The loop
        # that wraps takes row 19 before the end and row 20 after it, so the next pass skips row 19 and
        # ends in the following loop without visiting it again.
        for now, eligible in enumerate([{"a"}] + [{"a", "b"}] * 3, start=1):
            picked = ring.pick(eligible, limit=8, fresh_limit=1)
            ring.advance(len(picked), [apdrs[apdr_id] for apdr_id in picked], now=float(now))
            reported.append(ring.commit())

        assert [pass_.oldest_created_at for pass_ in reported if pass_] == [base] * 3

    @pytest.mark.parametrize("read", ["tail-read", "full-read"])
    def test_a_rotation_that_fits_in_one_loop_takes_one_loop_after_the_row_at_the_cursor_leaves(
        self, read: str
    ):
        ring = _PartitionRing(rng=_make_rng_starting_at(1))
        ring.refresh([(1, "a"), (2, "a")], max_id=2, now=0.0)
        reported = []
        for now in (1.0, 2.0, 3.0, 4.0):
            if now == 3.0:
                # Row 1, the last one claimed, fires: the loop discards it, or a full read no longer
                # returns it.
                if read == "tail-read":
                    ring.discard([1])
                else:
                    ring.refresh([(2, "a")], max_id=2, now=now)
            ring.advance(len(ring.pick({"a"}, limit=10, fresh_limit=0)), [], now=now)
            reported.append(ring.commit())

        assert [pass_.loops for pass_ in reported if pass_] == [1, 1, 1]

    def test_a_pick_that_stops_before_rows_fired_since_the_last_full_read_reaches_the_end(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(apdr_id, "a") for apdr_id in range(1, 6)], max_id=5, now=0.0)
        reported = []
        for now in range(1, 8):
            ring.advance(len(ring.pick({"a"}, limit=4, fresh_limit=0)), [], now=float(now))
            if now == 5:
                # Row 5, the highest, fires in this loop.
                ring.discard([5])
            reported.append(ring.commit())

        # Loop 6 stops at row 4, and only the fired row 5 comes after it: the pass ends there.
        assert [pass_.loops for pass_ in reported if pass_] == [1, 1, 1, 1, 1]

    def test_a_full_read_that_fails_part_way_leaves_the_previous_one(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=0.0)
        ring.advance(len(ring.pick({"a"}, limit=2, fresh_limit=0)), [], now=1.0)
        ring.commit()

        def fail_after_one_row():
            yield 1, "a"
            raise OperationalError("FETCH", {}, Exception("server closed the connection"))

        with pytest.raises(OperationalError):
            ring.refresh(fail_after_one_row(), max_id=3, now=30.0)
        # The loop is rolled back and retried.
        ring.rewind()
        ring.refresh([(1, "a"), (2, "a"), (3, "a")], max_id=3, now=31.0)

        assert ring.fresh == []

    def test_a_pass_interrupted_in_a_rolled_back_loop_stays_interrupted(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(1, "a"), (2, "a")], max_id=2, now=0.0)
        for now in (1.0, 2.0):
            ring.advance(len(ring.pick({"a"}, limit=2, fresh_limit=0)), [], now=now)
            ring.commit()
        # Every row has left. The loop that finds nothing pending is rolled back, and its retry
        # finds new rows.
        ring.refresh([], max_id=2, now=30.0)
        ring.interrupt()
        ring.rewind()
        ring.add_tail([(3, "a", None), (4, "a", None)])
        ring.advance(len(ring.pick({"a"}, limit=4, fresh_limit=0)), [], now=31.0)

        assert ring.commit() is None

    def test_rows_not_seen_before_stay_new_beyond_the_pick_limit(self):
        ring = _PartitionRing(rng=_make_rng_starting_at(0))
        ring.refresh([(apdr_id, "a") for apdr_id in range(1, 21)], max_id=20, now=0.0)
        ring.add_tail([(apdr_id, "a", None) for apdr_id in range(21, 31)])

        claims = [self._claim(ring, {"a"}, limit=4, fresh_limit=2) for _ in range(3)]

        assert claims == [[21, 22, 1, 2], [23, 24, 3, 4], [25, 26, 5, 6]]

    @pytest.mark.parametrize("seed", range(5))
    def test_every_satisfiable_row_is_claimed_within_the_bound(self, seed: int):
        """
        Random inserts, late commits, fires and rolled-back loops: a row that can fire fires within
        a pass of the rotation plus one loop. A row that commits below an id already read waits for
        the next full read too.
        """
        rng = random.Random(seed)
        per_loop, fresh_limit, refresh_every = 4, 2, 5
        ring = _PartitionRing(rng=random.Random(seed))
        ring.refresh_interval = refresh_every
        committed: dict[int, int] = {}  # id -> loop it commits at
        ready_at: dict[int, int] = {}  # id -> loop it becomes satisfiable at
        fired: dict[int, int] = {}  # id -> loop it fired at
        late: set[int] = set()
        next_id = 1
        max_pending = 0
        for loop in range(300):
            for _ in range(rng.choice([0, 0, 1, 2])):
                committed[next_id] = loop + rng.choice([0, 0, 0, 1, 3])
                ready_at[next_id] = loop + rng.choice([0, 2, 10, 40, 10_000])
                next_id += 1
            late.update(i for i, at in committed.items() if at == loop and i <= ring.max_seen)
            visible = {i for i, at in committed.items() if at <= loop and i not in fired}
            max_pending = max(max_pending, len(visible))

            for attempt in (1, 2):
                ring.rewind()
                if ring.needs_refresh(loop):
                    # The rows committing in this loop commit between the two reads.
                    max_id = max((i for i, at in committed.items() if at < loop), default=0)
                    ring.refresh(sorted((i, "dag") for i in visible), max_id=max_id, now=loop)
                else:
                    tail = sorted(i for i, at in committed.items() if at <= loop and i > ring.max_seen)
                    ring.add_tail((i, "dag", 1 if i in fired else None) for i in tail)
                    assert ring._ring == sorted(ring._ring)
                candidates = ring.pick({"dag"}, limit=per_loop * 4, fresh_limit=fresh_limit)
                assert len(candidates) == len(set(candidates))
                chunk = [i for i in candidates[:per_loop] if i in visible]
                ring.advance(min(per_loop, len(candidates)), [], now=loop)
                fire = [i for i in chunk if ready_at[i] <= loop]
                ring.discard(fire)
                if attempt == 1 and rng.random() < 0.1:
                    continue  # the loop's transaction is rolled back and retried
                fired.update(dict.fromkeys(fire, loop))
                ring.commit()
                break

        rotation = math.ceil(max_pending / (per_loop - fresh_limit)) + 1

        def get_bound(apdr_id: int) -> int:
            return rotation + (refresh_every + 1 if apdr_id in late else 0)

        for apdr_id, at in fired.items():
            assert at - max(ready_at[apdr_id], committed[apdr_id]) <= get_bound(apdr_id), apdr_id
        unfired = [
            apdr_id
            for apdr_id in committed
            if apdr_id not in fired and max(ready_at[apdr_id], committed[apdr_id]) + get_bound(apdr_id) < 300
        ]
        assert unfired == []


# ---------------------------------------------------------------------------
# Tests for nullable dag_version in scheduler callbacks (AIP-66)
#
# Verifies that TaskCallbackRequest and EmailRequest are always created
# with correct bundle_name/bundle_version whether ti.dag_version is a real
# DagVersion object (normal) or None (legacy tasks migrated from Airflow 2).
#
# Fallback mirrors DagCallbackRequest in dagrun.py:
#   bundle_name    <- ti.dag_version.bundle_name  OR  ti.dag_model.bundle_name
#   bundle_version <- ti.dag_version.bundle_version  OR  ti.dag_run.bundle_version
# ---------------------------------------------------------------------------


def _make_ti_with_dag_version(
    dag_version, dag_model_bundle_name="fallback-bundle", dag_run_bundle_version="v1.0-fallback"
):
    """Build a minimal mock TaskInstance for dag_version nullable tests."""
    ti = mock.MagicMock()
    ti.dag_version = dag_version
    ti.dag_model = mock.MagicMock()
    ti.dag_model.bundle_name = dag_model_bundle_name
    ti.dag_model.relative_fileloc = "/dags/test_dag.py"
    ti.dag_run = mock.MagicMock()
    ti.dag_run.bundle_version = dag_run_bundle_version
    return ti


def _make_dag_version(bundle_name="my-bundle", bundle_version="v2.0"):
    """Create a simple mock DagVersion."""
    dv = mock.MagicMock()
    dv.bundle_name = bundle_name
    dv.bundle_version = bundle_version
    return dv


def _extract_bundle_name(ti):
    """Mirror the inline fallback logic from scheduler_job_runner.py."""
    return ti.dag_version.bundle_name if ti.dag_version else ti.dag_model.bundle_name


def _extract_bundle_version(ti):
    """Mirror the inline fallback logic from scheduler_job_runner.py."""
    return (
        ti.dag_version.bundle_version
        if ti.dag_version and ti.dag_run.bundle_version is not None
        else ti.dag_run.bundle_version
    )


class TestSchedulerCallbackBundleInfoDagVersionNullable:
    """
    Verify the bundle_name / bundle_version extraction logic used at all five
    TaskCallbackRequest / EmailRequest creation sites in scheduler_job_runner.py.

    When dag_version is present  -> use dag_version.bundle_name / bundle_version.
    When dag_version is None     -> fall back to dag_model.bundle_name / dag_run.bundle_version.
    """

    # ── With dag_version present ──────────────────────────────────────────

    @pytest.mark.parametrize(
        ("dv_bundle_name", "dv_bundle_version"),
        [
            pytest.param("my-bundle", "v2.0", id="normal"),
            pytest.param("dags-folder", None, id="version_none"),
            pytest.param("custom-bundle", "v99.0", id="custom"),
        ],
    )
    def test_bundle_info_from_dag_version_when_present(self, dv_bundle_name, dv_bundle_version):
        """When dag_version is set, bundle info must come from it."""
        dv = _make_dag_version(bundle_name=dv_bundle_name, bundle_version=dv_bundle_version)
        ti = _make_ti_with_dag_version(dag_version=dv, dag_model_bundle_name="SHOULD-NOT-USE")

        assert _extract_bundle_name(ti) == dv_bundle_name
        assert _extract_bundle_version(ti) == dv_bundle_version

    # ── With dag_version None (legacy Airflow 2 task) ─────────────────────

    @pytest.mark.parametrize(
        ("model_bundle_name", "run_bundle_version"),
        [
            pytest.param("fallback-bundle", "v1.0-fallback", id="normal_fallback"),
            pytest.param("dags-folder", None, id="version_none_fallback"),
            pytest.param("another-bundle", "v3.5", id="custom_fallback"),
        ],
    )
    def test_bundle_info_falls_back_when_dag_version_none(self, model_bundle_name, run_bundle_version):
        """When dag_version is None, bundle info must fall back to dag_model / dag_run."""
        ti = _make_ti_with_dag_version(
            dag_version=None,
            dag_model_bundle_name=model_bundle_name,
            dag_run_bundle_version=run_bundle_version,
        )

        assert _extract_bundle_name(ti) == model_bundle_name
        assert _extract_bundle_version(ti) == run_bundle_version

    # ── No AttributeError crash ────────────────────────────────────────────

    @pytest.mark.parametrize(
        "dag_version_present",
        [
            pytest.param(True, id="dag_version_present"),
            pytest.param(False, id="dag_version_none"),
        ],
    )
    def test_no_attribute_error_regardless_of_dag_version(self, dag_version_present):
        """
        The old code crashed with AttributeError when ti.dag_version was None.
        The new fallback must never raise regardless of dag_version state.
        """
        ti = _make_ti_with_dag_version(dag_version=_make_dag_version() if dag_version_present else None)

        name = _extract_bundle_name(ti)
        version = _extract_bundle_version(ti)

        assert isinstance(name, str)
        assert version is None or isinstance(version, str)

    # ── Precedence: dag_version wins over fallback ─────────────────────────

    def test_dag_version_takes_precedence_over_fallback_values(self):
        """When dag_version is set, dag_model/dag_run fallbacks must NOT be used."""
        dv = _make_dag_version(bundle_name="preferred-bundle", bundle_version="preferred-v1")
        ti = _make_ti_with_dag_version(
            dag_version=dv,
            dag_model_bundle_name="fallback-bundle",
            dag_run_bundle_version="fallback-v1",
        )

        assert _extract_bundle_name(ti) == "preferred-bundle"
        assert _extract_bundle_version(ti) == "preferred-v1"

    def test_fallback_values_used_only_when_dag_version_is_none(self):
        """When dag_version is None, fallback values must be used."""
        ti = _make_ti_with_dag_version(
            dag_version=None,
            dag_model_bundle_name="fallback-bundle",
            dag_run_bundle_version="fallback-v1",
        )

        assert _extract_bundle_name(ti) == "fallback-bundle"
        assert _extract_bundle_version(ti) == "fallback-v1"

    def test_unpinned_dag_run_overrides_dag_version_bundle_version(self):
        """
        When dag_run.bundle_version is None (e.g. dag.disable_bundle_versioning=True
        leaves it unpinned even though DagVersion was written with a SHA), the
        callback must inherit None so it runs against the same on-disk code as
        the task did, instead of pinning to the DagVersion's recorded SHA.
        """
        dv = _make_dag_version(bundle_name="my-bundle", bundle_version="abc123-sha")
        ti = _make_ti_with_dag_version(dag_version=dv, dag_run_bundle_version=None)

        # bundle_name still comes from dag_version
        assert _extract_bundle_name(ti) == "my-bundle"
        # but bundle_version follows the dag_run's unpinned state
        assert _extract_bundle_version(ti) is None


def _make_scheduler_runner_for_connection_tests(
    executors: list[BaseExecutor],
    *,
    primary: BaseExecutor | None = None,
) -> SchedulerJobRunner:
    """Build a SchedulerJobRunner wired only with the attributes the connection-test methods read."""
    mock_job = mock.MagicMock(spec=Job)
    mock_job.id = 1
    mock_job.max_tis_per_query = 16
    runner = SchedulerJobRunner.__new__(SchedulerJobRunner)
    runner.job = mock_job
    runner.executors = executors
    runner.executor = primary or executors[0]
    runner._multi_team = False
    runner._log = mock.MagicMock(spec=logging.Logger)
    return runner


@pytest.fixture
def scheduler_job_runner_for_connection_tests(session):
    """Yield a SchedulerJobRunner wired to a single LocalExecutor with a clean DB."""
    session.execute(delete(ConnectionTestRequest))
    session.commit()

    executor = LocalExecutor()
    executor.name = ExecutorName(
        module_path="airflow.executors.local_executor.LocalExecutor", alias="LocalExecutor"
    )
    executor.executor_queues[WorkloadType.TEST_CONNECTION].clear()
    yield _make_scheduler_runner_for_connection_tests([executor])
    session.execute(delete(ConnectionTestRequest))
    session.commit()


class TestDispatchConnectionTests:
    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_pending_tests(self, scheduler_job_runner_for_connection_tests, session):
        """Pending connection tests are dispatched to a supporting executor."""
        ct = ConnectionTestRequest(conn_type="test_type", connection_id="test_conn")
        session.add(ct)
        session.commit()
        assert ct.state == ConnectionTestState.PENDING

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.QUEUED
        assert (
            len(
                scheduler_job_runner_for_connection_tests.executor.executor_queues[
                    WorkloadType.TEST_CONNECTION
                ]
            )
            == 1
        )

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_reads_team_from_row(self, scheduler_job_runner_for_connection_tests, session):
        """In multi-team mode the executor is loaded for the team persisted on the row."""
        runner = scheduler_job_runner_for_connection_tests
        runner._multi_team = True

        session.add(
            ConnectionTestRequest(conn_type="test_type", connection_id="team_conn", team_name="team_a")
        )
        session.commit()

        with mock.patch.object(runner, "_try_to_load_executor", return_value=None) as mock_load:
            runner._enqueue_connection_tests(session=session)

        assert mock_load.call_args.kwargs["team_name"] == "team_a"

    @pytest.mark.parametrize(
        ("multi_team", "row_team_name", "expected_workload_team"),
        [
            pytest.param(True, "team_a", "team_a", id="multi_team_with_team"),
            pytest.param(True, None, None, id="multi_team_without_team"),
            pytest.param(False, "team_a", None, id="single_team_ignores_row_team"),
        ],
    )
    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_puts_team_name_on_workload(
        self,
        scheduler_job_runner_for_connection_tests,
        session,
        multi_team,
        row_team_name,
        expected_workload_team,
    ):
        """Queued TestConnection workloads carry team_name only in multi-team mode."""
        runner = scheduler_job_runner_for_connection_tests
        runner._multi_team = multi_team

        session.add(
            ConnectionTestRequest(
                conn_type="test_type",
                connection_id="team_conn",
                team_name=row_team_name,
            )
        )
        session.commit()

        runner._enqueue_connection_tests(session=session)

        queued = list(runner.executor.executor_queues[WorkloadType.TEST_CONNECTION].values())
        assert len(queued) == 1
        assert queued[0].team_name == expected_workload_team

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "1",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_respects_concurrency_limit(self, scheduler_job_runner_for_connection_tests, session):
        """Excess pending tests stay PENDING when concurrency is at capacity."""
        ct_active = ConnectionTestRequest(conn_type="test_type", connection_id="active_conn")
        ct_active.state = ConnectionTestState.QUEUED
        session.add(ct_active)

        ct_pending = ConnectionTestRequest(conn_type="test_type", connection_id="pending_conn")
        session.add(ct_pending)
        session.commit()

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        ct_pending = session.get(ConnectionTestRequest, ct_pending.id)
        assert ct_pending.state == ConnectionTestState.PENDING

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_fails_fast_when_executor_does_not_support_test(
        self, scheduler_job_runner_for_connection_tests, session
    ):
        """Failure message names the executor that was tried, not 'no executor'."""
        unsupporting_executor = BaseExecutor()
        unsupporting_executor.supported_workload_types = frozenset({WorkloadType.EXECUTE_TASK})
        unsupporting_executor.name = ExecutorName(
            module_path="airflow.executors.base_executor.BaseExecutor", alias="celery"
        )
        scheduler_job_runner_for_connection_tests.executors = [unsupporting_executor]
        scheduler_job_runner_for_connection_tests.executor = unsupporting_executor

        ct = ConnectionTestRequest(conn_type="test_type", connection_id="test_conn", executor="celery")
        session.add(ct)
        session.commit()

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert ct.result_message == "Executor 'celery' does not support connection testing"

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_with_unmatched_executor_fails_fast(
        self, scheduler_job_runner_for_connection_tests, session
    ):
        """Tests requesting an executor with no match are failed immediately."""
        ct = ConnectionTestRequest(conn_type="test_type", connection_id="test_conn", executor="gpu_workers")
        session.add(ct)
        session.commit()

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert "gpu_workers" in ct.result_message

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "3",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_budget_dispatches_up_to_remaining_slots(
        self, scheduler_job_runner_for_connection_tests, session
    ):
        """When 1 slot is occupied, only budget (cap - active) pending tests are dispatched."""
        ct_active = ConnectionTestRequest(conn_type="test_type", connection_id="active_conn")
        ct_active.state = ConnectionTestState.RUNNING
        session.add(ct_active)

        pending_tests = []
        for i in range(3):
            ct = ConnectionTestRequest(conn_type="test_type", connection_id=f"pending_{i}")
            session.add(ct)
            pending_tests.append(ct)
        session.commit()
        pending_ids = [ct.id for ct in pending_tests]

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        states = [session.get(ConnectionTestRequest, pid).state for pid in pending_ids]
        assert states.count(ConnectionTestState.QUEUED) == 2
        assert states.count(ConnectionTestState.PENDING) == 1

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "2",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_order_is_fifo_by_created_at(self, scheduler_job_runner_for_connection_tests, session):
        """Pending tests are dispatched in FIFO order based on created_at."""
        initial_time = timezone.utcnow()

        with time_machine.travel(initial_time - timedelta(minutes=5), tick=False):
            ct_old = ConnectionTestRequest(conn_type="test_type", connection_id="old_conn")
            session.add(ct_old)
            session.flush()

        with time_machine.travel(initial_time, tick=False):
            ct_new = ConnectionTestRequest(conn_type="test_type", connection_id="new_conn")
            session.add(ct_new)
            session.flush()

        with time_machine.travel(initial_time + timedelta(minutes=1), tick=False):
            ct_newest = ConnectionTestRequest(conn_type="test_type", connection_id="newest_conn")
            session.add(ct_newest)
            session.flush()

        session.commit()

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        assert session.get(ConnectionTestRequest, ct_old.id).state == ConnectionTestState.QUEUED
        assert session.get(ConnectionTestRequest, ct_new.id).state == ConnectionTestState.QUEUED
        assert session.get(ConnectionTestRequest, ct_newest.id).state == ConnectionTestState.PENDING

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_fails_fast_for_unserved_executor(
        self, scheduler_job_runner_for_connection_tests, session
    ):
        """Tests requesting an executor no team serves are failed immediately."""
        with mock.patch.object(
            scheduler_job_runner_for_connection_tests,
            "_try_to_load_executor",
            return_value=None,
        ):
            ct = ConnectionTestRequest(
                conn_type="test_type", connection_id="test_conn", executor="nonexistent_executor"
            )
            session.add(ct)
            session.commit()

            scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert "nonexistent_executor" in ct.result_message

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_executor_matched_by_alias(self, session):
        """When executor is specified, the executor whose name.alias matches is selected."""
        session.execute(delete(ConnectionTestRequest))
        session.commit()

        executor_a = LocalExecutor()
        executor_a.name = ExecutorName(module_path="path.to.ExecutorA", alias="executor_a")
        executor_a.executor_queues[WorkloadType.TEST_CONNECTION].clear()

        executor_b = LocalExecutor()
        executor_b.name = ExecutorName(module_path="path.to.ExecutorB", alias="executor_b")
        executor_b.executor_queues[WorkloadType.TEST_CONNECTION].clear()

        runner = _make_scheduler_runner_for_connection_tests([executor_a, executor_b])

        ct = ConnectionTestRequest(conn_type="test_type", connection_id="team_conn", executor="executor_b")
        session.add(ct)
        session.commit()

        runner._enqueue_connection_tests(session=session)

        assert len(executor_b.executor_queues[WorkloadType.TEST_CONNECTION]) == 1
        assert len(executor_a.executor_queues[WorkloadType.TEST_CONNECTION]) == 0

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_executor_matched_by_module_path(self, session):
        """When executor is specified by module_path, the matching executor is selected."""
        session.execute(delete(ConnectionTestRequest))
        session.commit()

        executor_a = LocalExecutor()
        executor_a.name = ExecutorName(module_path="path.to.ExecutorA", alias="executor_a")
        executor_a.executor_queues[WorkloadType.TEST_CONNECTION].clear()

        executor_b = LocalExecutor()
        executor_b.name = ExecutorName(module_path="path.to.ExecutorB", alias="executor_b")
        executor_b.executor_queues[WorkloadType.TEST_CONNECTION].clear()

        runner = _make_scheduler_runner_for_connection_tests([executor_a, executor_b])

        ct = ConnectionTestRequest(
            conn_type="test_type", connection_id="team_conn", executor="path.to.ExecutorB"
        )
        session.add(ct)
        session.commit()

        runner._enqueue_connection_tests(session=session)

        assert len(executor_b.executor_queues[WorkloadType.TEST_CONNECTION]) == 1
        assert len(executor_a.executor_queues[WorkloadType.TEST_CONNECTION]) == 0

    def test_dispatch_executor_matched_by_class_name(self, session):
        """When executor is specified by class name only, the matching executor is selected."""
        session.execute(delete(ConnectionTestRequest))
        session.commit()

        executor_a = LocalExecutor()
        executor_a.name = ExecutorName(module_path="path.to.ExecutorA", alias="executor_a")
        executor_a.executor_queues[WorkloadType.TEST_CONNECTION].clear()

        executor_b = LocalExecutor()
        executor_b.name = ExecutorName(module_path="path.to.ExecutorB", alias="executor_b")
        executor_b.executor_queues[WorkloadType.TEST_CONNECTION].clear()

        runner = _make_scheduler_runner_for_connection_tests([executor_a, executor_b])

        ct = ConnectionTestRequest(conn_type="test_type", connection_id="team_conn", executor="ExecutorB")
        session.add(ct)
        session.commit()

        runner._enqueue_connection_tests(session=session)

        assert len(executor_b.executor_queues[WorkloadType.TEST_CONNECTION]) == 1
        assert len(executor_a.executor_queues[WorkloadType.TEST_CONNECTION]) == 0

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW__CONNECTION_TEST__MAX_CONCURRENCY": "4",
            "AIRFLOW__CONNECTION_TEST__TIMEOUT": "60",
        },
    )
    def test_dispatch_fails_when_executor_does_not_support_connection_test(
        self, scheduler_job_runner_for_connection_tests, session
    ):
        """When the resolved executor does not support connection tests, the test is failed gracefully."""
        executor = scheduler_job_runner_for_connection_tests.executor
        executor.supported_workload_types = frozenset(
            {WorkloadType.EXECUTE_TASK, WorkloadType.EXECUTE_CALLBACK}
        )

        ct = ConnectionTestRequest(conn_type="test_type", connection_id="test_conn")
        session.add(ct)
        session.commit()

        scheduler_job_runner_for_connection_tests._enqueue_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert "does not support connection testing" in ct.result_message


class TestReapStaleConnectionTests:
    @mock.patch.dict(os.environ, {"AIRFLOW__CONNECTION_TEST__TIMEOUT": "60"})
    def test_reap_stale_queued_test(self, scheduler_job_runner_for_connection_tests, session):
        """Stale QUEUED tests are marked as FAILED by the reaper."""
        initial_time = timezone.utcnow()

        with time_machine.travel(initial_time, tick=False):
            ct = ConnectionTestRequest(conn_type="test_type", connection_id="test_conn")
            ct.state = ConnectionTestState.QUEUED
            session.add(ct)
            session.commit()

        with time_machine.travel(initial_time + timedelta(seconds=200), tick=False):
            scheduler_job_runner_for_connection_tests._reap_stale_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert "queued but never started" in ct.result_message

    @mock.patch.dict(os.environ, {"AIRFLOW__CONNECTION_TEST__TIMEOUT": "60"})
    def test_reap_when_state_loaded_as_plain_str(self, scheduler_job_runner_for_connection_tests, session):
        """Reaper handles a state loaded from the DB as a plain str (fresh-session path), not an enum."""
        initial_time = timezone.utcnow()

        with time_machine.travel(initial_time, tick=False):
            ct = ConnectionTestRequest(conn_type="test_type", connection_id="reload_conn")
            ct.state = ConnectionTestState.RUNNING
            session.add(ct)
            session.commit()

        # Expire so the reaper reloads ``state`` as a plain ``str`` (as a fresh scheduler process would).
        session.expire_all()

        with time_machine.travel(initial_time + timedelta(seconds=200), tick=False):
            scheduler_job_runner_for_connection_tests._reap_stale_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED

    @mock.patch.dict(os.environ, {"AIRFLOW__CONNECTION_TEST__TIMEOUT": "60"})
    def test_does_not_reap_fresh_tests(self, scheduler_job_runner_for_connection_tests, session):
        """Fresh QUEUED tests are not reaped."""
        ct = ConnectionTestRequest(conn_type="test_type", connection_id="test_conn")
        ct.state = ConnectionTestState.QUEUED
        session.add(ct)
        session.commit()

        scheduler_job_runner_for_connection_tests._reap_stale_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.QUEUED

    @mock.patch.dict(os.environ, {"AIRFLOW__CONNECTION_TEST__TIMEOUT": "60"})
    def test_reap_stale_running_test(self, scheduler_job_runner_for_connection_tests, session):
        """Stale RUNNING tests are also reaped by the reaper."""
        initial_time = timezone.utcnow()
        with time_machine.travel(initial_time, tick=False):
            ct = ConnectionTestRequest(conn_type="test_type", connection_id="running_conn")
            ct.state = ConnectionTestState.RUNNING
            session.add(ct)
            session.commit()

        with time_machine.travel(initial_time + timedelta(seconds=200), tick=False):
            scheduler_job_runner_for_connection_tests._reap_stale_connection_tests(session=session)

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert "timed out" in ct.result_message

    @mock.patch.dict(os.environ, {"AIRFLOW__CONNECTION_TEST__TIMEOUT": "60"})
    def test_reaper_ignores_terminal_states(self, scheduler_job_runner_for_connection_tests, session):
        """Tests in terminal states (SUCCESS, FAILED) are not touched by the reaper."""
        initial_time = timezone.utcnow()
        with time_machine.travel(initial_time, tick=False):
            ct_success = ConnectionTestRequest(conn_type="test_type", connection_id="success_conn")
            ct_success.state = ConnectionTestState.SUCCESS
            ct_success.result_message = "OK"
            session.add(ct_success)

            ct_failed = ConnectionTestRequest(conn_type="test_type", connection_id="failed_conn")
            ct_failed.state = ConnectionTestState.FAILED
            ct_failed.result_message = "Error"
            session.add(ct_failed)
            session.commit()

        with time_machine.travel(initial_time + timedelta(seconds=200), tick=False):
            scheduler_job_runner_for_connection_tests._reap_stale_connection_tests(session=session)

        session.expire_all()
        assert session.get(ConnectionTestRequest, ct_success.id).state == ConnectionTestState.SUCCESS
        assert session.get(ConnectionTestRequest, ct_failed.id).state == ConnectionTestState.FAILED

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "expected_tags"),
        [
            pytest.param(
                True,
                "team_alpha",
                {"prior_state": "queued", "team_name": "team_alpha"},
                id="with_team",
            ),
            pytest.param(True, None, {"prior_state": "queued"}, id="multi_team_no_team_on_row"),
            pytest.param(False, "team_alpha", {"prior_state": "queued"}, id="single_team_ignores_row_team"),
        ],
    )
    @mock.patch.dict(os.environ, {"AIRFLOW__CONNECTION_TEST__TIMEOUT": "60"})
    def test_reap_emits_team_name_tag(
        self,
        scheduler_job_runner_for_connection_tests,
        session,
        multi_team,
        team_name,
        expected_tags,
    ):
        """Reaper connection_test.reaped metric includes team_name only when multi-team is on."""
        runner = scheduler_job_runner_for_connection_tests
        runner._multi_team = multi_team
        initial_time = timezone.utcnow()

        with time_machine.travel(initial_time, tick=False):
            ct = ConnectionTestRequest(
                conn_type="test_type",
                connection_id="reap_team_conn",
                team_name=team_name,
            )
            ct.state = ConnectionTestState.QUEUED
            session.add(ct)
            session.commit()

        with (
            time_machine.travel(initial_time + timedelta(seconds=200), tick=False),
            mock.patch("airflow.jobs.scheduler_job_runner.stats.incr") as mock_stats_incr,
        ):
            runner._reap_stale_connection_tests(session=session)

        mock_stats_incr.assert_called_once_with("connection_test.reaped", tags=expected_tags)


@pytest.mark.need_serialized_dag
@pytest.mark.usefixtures("clear_asset_partition_rows")
@pytest.mark.parametrize(
    ("sdk_mapper", "upstream_partition_key", "expected_downstream_key", "expected_partition_date"),
    [
        (
            StartOfDayMapper(),
            "2024-03-15T10:30:00",
            "2024-03-15",
            datetime.datetime(2024, 3, 15, 0, 0, 0, tzinfo=datetime.UTC),
        ),
        (
            RollupMapper(upstream_mapper=StartOfHourMapper(), window=HourWindow()),
            "2024-01-01T00:00:00",
            "2024-01-01T00",
            datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.UTC),
        ),
        (
            IdentityMapper(),
            "key-abc",
            "key-abc",
            None,
        ),
    ],
)
@conf_vars({("scheduler", "batch_asset_events"): "True"})
def test_partition_date_populated_on_dagrun(
    dag_maker: DagMaker,
    session: Session,
    sdk_mapper,
    upstream_partition_key,
    expected_downstream_key,
    expected_partition_date,
):
    """DagRun.partition_date is set correctly for temporal / rollup-of-temporal mappers."""
    asset_1 = Asset(name="asset-pd-test")

    with dag_maker(
        dag_id="partition-date-consumer",
        schedule=PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=sdk_mapper,
        ),
        session=session,
    ):
        EmptyOperator(task_id="hi")
    session.commit()

    runner = SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )

    apdr = _produce_and_register_asset_event(
        dag_id="partition-date-producer",
        asset=asset_1,
        partition_key=upstream_partition_key,
        session=session,
        dag_maker=dag_maker,
        expected_partition_key=expected_downstream_key,
    )

    # For the rollup case, send all 60 minute keys so the window is complete.
    if isinstance(sdk_mapper, RollupMapper):
        for minute in range(1, 60):
            _produce_and_register_asset_event(
                dag_id=f"partition-date-producer-{minute}",
                asset=asset_1,
                partition_key=f"2024-01-01T00:{minute:02d}:00",
                session=session,
                dag_maker=dag_maker,
                expected_partition_key=expected_downstream_key,
            )

    runner._create_dagruns_for_partitioned_asset_dags(session=session)
    session.refresh(apdr)

    assert apdr.created_dag_run_id is not None
    dag_run = session.scalar(select(DagRun).where(DagRun.id == apdr.created_dag_run_id))
    assert dag_run is not None
    assert dag_run.partition_date == expected_partition_date


def _make_runner() -> SchedulerJobRunner:
    return SchedulerJobRunner(
        job=Job(job_type=SchedulerJobRunner.job_type), executors=[MockExecutor(do_update=False)]
    )


_CARRIED_DATE = datetime.datetime(2026, 5, 20, 1, 0, 0, tzinfo=datetime.UTC)


@pytest.mark.parametrize(
    ("mappers", "partition_key", "carried_partition_date", "expected"),
    [
        # Non-temporal mapper, nothing carried → None.
        pytest.param([CoreIdentityMapper()], "some-key", None, None, id="non-temporal-none"),
        # Non-temporal mapper with a carried producer date (IdentityMapper) → the carry.
        pytest.param(
            [CoreIdentityMapper()],
            "some-key",
            _CARRIED_DATE,
            _CARRIED_DATE,
            id="non-temporal-returns-carried-date",
        ),
        # StartOfDayMapper(NY): "2024-03-15" → NY midnight = 04:00 UTC (EDT, DST since 2024-03-10),
        # localised with the mapper's own timezone rather than the global default.
        pytest.param(
            [CoreStartOfDayMapper(timezone="America/New_York")],
            "2024-03-15",
            None,
            datetime.datetime(2024, 3, 15, 4, 0, 0, tzinfo=datetime.UTC),
            id="non-utc-uses-mapper-timezone",
        ),
        # Key cannot be decoded by the mapper's format → caught → None, and the carried
        # date is NOT substituted (the error is logged; masking it would hide that).
        pytest.param([CoreStartOfDayMapper()], "not-a-date", _CARRIED_DATE, None, id="decode-failure-none"),
        # FanOutMapper unwraps to its downstream_mapper (daily), which owns the per-day key.
        pytest.param(
            [CoreFanOutMapper(upstream_mapper=CoreStartOfWeekMapper(), window=CoreWeekWindow())],
            "2024-01-16",
            None,
            datetime.datetime(2024, 1, 16, 0, 0, 0, tzinfo=datetime.UTC),
            id="fanout-uses-downstream-mapper",
        ),
        # Two temporal mappers resolving the same instant → that single anchor.
        pytest.param(
            [CoreStartOfDayMapper(), CoreStartOfDayMapper()],
            "2024-03-15",
            None,
            datetime.datetime(2024, 3, 15, 0, 0, 0, tzinfo=datetime.UTC),
            id="agreeing-mappers-anchor",
        ),
        # Same key, UTC midnight (00:00Z) vs NY midnight (04:00Z) — distinct instants → None,
        # and the carried date is NOT substituted (it would mask the logged conflict).
        pytest.param(
            [CoreStartOfDayMapper(timezone="UTC"), CoreStartOfDayMapper(timezone="America/New_York")],
            "2024-03-15",
            _CARRIED_DATE,
            None,
            id="conflicting-mappers-none",
        ),
        # Second mapper (hour format) raises on the day key → whole resolution aborts → None
        # (the first mapper's anchor is discarded; all-or-nothing).
        pytest.param(
            [CoreStartOfDayMapper(), CoreStartOfHourMapper()],
            "2024-03-15",
            _CARRIED_DATE,
            None,
            id="one-failing-mapper-aborts",
        ),
    ],
)
def test_resolve_partition_date(mappers, partition_key, carried_partition_date, expected):
    """_resolve_partition_date over mapper compositions: temporal / fan-out / agree / conflict / failure.

    The carried date (the producer's source date stamped on the APDR, set only for IdentityMapper)
    is returned only when no temporal mapper contributes an anchor. On a conflict or a mapper
    error the result is None — the carry must not mask the logged suppression. The mappers are
    consumed one per upstream asset, so ``asset_infos`` is sized to ``mappers``.
    """
    runner = _make_runner()
    timetable = mock.MagicMock()
    timetable.get_partition_mapper.side_effect = mappers
    asset_infos = [(f"asset-{i}-name", f"asset-{i}-uri") for i in range(len(mappers))]

    result = runner._resolve_partition_date(
        timetable=timetable,
        asset_infos=asset_infos,
        partition_key=partition_key,
        dag_id="test-dag",
        carried_partition_date=carried_partition_date,
    )
    assert result == expected


class TestSchedulerObservabilityMetrics:
    """Tests for the scheduler observability metrics emitted in scheduler_job_runner.py."""

    @pytest.fixture(autouse=True)
    def per_test(self) -> Generator:
        _clean_db()
        self.job_runner: SchedulerJobRunner | None = None
        yield
        _clean_db()

    # --- scheduler.loop_exceptions ---

    def test_loop_exceptions_incr_on_scheduler_loop_failure(self):
        """scheduler.loop_exceptions is emitted with exception_class tag when _run_scheduler_loop raises."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with (
            mock.patch("airflow.jobs.scheduler_job_runner.stats") as mock_stats,
            mock.patch.object(self.job_runner, "register_signals", return_value=MagicMock()),
            mock.patch.object(self.job_runner.executor, "start"),
            mock.patch.object(self.job_runner.executor, "end"),
            mock.patch.object(self.job_runner, "_run_scheduler_loop", side_effect=RuntimeError("loop crash")),
            pytest.raises(RuntimeError, match="loop crash"),
        ):
            self.job_runner._execute()

        mock_stats.incr.assert_any_call("scheduler.loop_exceptions", tags={"exception_class": "RuntimeError"})

    def test_loop_exceptions_not_emitted_on_clean_exit(self):
        """scheduler.loop_exceptions is NOT emitted when _run_scheduler_loop returns normally."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with (
            mock.patch("airflow.jobs.scheduler_job_runner.stats") as mock_stats,
            mock.patch.object(self.job_runner, "register_signals", return_value=MagicMock()),
            mock.patch.object(self.job_runner.executor, "start"),
            mock.patch.object(self.job_runner.executor, "end"),
            mock.patch.object(self.job_runner, "_run_scheduler_loop"),
        ):
            self.job_runner._execute()

        emitted_names = [c.args[0] for c in mock_stats.incr.call_args_list]
        assert "scheduler.loop_exceptions" not in emitted_names

    # --- scheduler.executor_events.{batch_size,processed,failed} ---

    def test_executor_events_batch_metrics_emitted_on_success(self):
        """batch_size gauge and processed counter are emitted via the early-return path."""
        # Empty event buffer → tis_with_right_state is empty → early return with num_events=0
        mock_executor = MagicMock(spec=BaseExecutor)
        mock_executor._drain_events_with_task_ids.return_value = {}, {}

        with mock.patch("airflow.jobs.scheduler_job_runner.stats") as mock_stats:
            result = SchedulerJobRunner.process_executor_events(
                executor=mock_executor, job_id=1, scheduler_dag_bag=MagicMock(), session=MagicMock()
            )

        assert result == 0
        mock_stats.gauge.assert_called_once_with("scheduler.executor_events.batch_size", 0)
        mock_stats.incr.assert_called_once_with("scheduler.executor_events.processed", 0)

    def test_executor_events_failed_metric_emitted_on_exception(self):
        """failed counter is emitted in _process_executor_events when process_executor_events raises."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        with (
            mock.patch("airflow.jobs.scheduler_job_runner.stats") as mock_stats,
            mock.patch.object(
                SchedulerJobRunner, "process_executor_events", side_effect=ValueError("executor boom")
            ),
            pytest.raises(ValueError, match="executor boom"),
        ):
            self.job_runner._process_executor_events(executor=MagicMock(), session=MagicMock())

        mock_stats.incr.assert_called_once_with(
            "scheduler.executor_events.failed", tags={"exception_class": "ValueError"}
        )
        mock_stats.gauge.assert_not_called()

    # --- scheduler.zombies.detected ---

    def test_zombies_detected_heartbeat_timeout_emitted(self):
        """scheduler.zombies.detected{reason:heartbeat_timeout} is emitted when zombies are found."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)
        fake_tis = [MagicMock(), MagicMock(), MagicMock()]

        mock_session = MagicMock()
        mock_ctx = MagicMock()
        mock_ctx.__enter__ = MagicMock(return_value=mock_session)
        mock_ctx.__exit__ = MagicMock(return_value=False)

        with (
            mock.patch("airflow.jobs.scheduler_job_runner.stats") as mock_stats,
            mock.patch("airflow.jobs.scheduler_job_runner.create_session", return_value=mock_ctx),
            mock.patch.object(
                self.job_runner, "_find_task_instances_without_heartbeats", return_value=fake_tis
            ),
            mock.patch.object(self.job_runner, "_purge_task_instances_without_heartbeats"),
        ):
            self.job_runner._find_and_purge_task_instances_without_heartbeats()

        mock_stats.incr.assert_called_once_with(
            "scheduler.zombies.detected", 3, tags={"reason": "heartbeat_timeout"}
        )

    def test_zombies_detected_not_emitted_when_no_heartbeat_timeout(self):
        """scheduler.zombies.detected is NOT emitted when no zombie task instances are found."""
        scheduler_job = Job()
        self.job_runner = SchedulerJobRunner(job=scheduler_job)

        mock_session = MagicMock()
        mock_ctx = MagicMock()
        mock_ctx.__enter__ = MagicMock(return_value=mock_session)
        mock_ctx.__exit__ = MagicMock(return_value=False)

        with (
            mock.patch("airflow.jobs.scheduler_job_runner.stats") as mock_stats,
            mock.patch("airflow.jobs.scheduler_job_runner.create_session", return_value=mock_ctx),
            mock.patch.object(self.job_runner, "_find_task_instances_without_heartbeats", return_value=[]),
        ):
            self.job_runner._find_and_purge_task_instances_without_heartbeats()

        mock_stats.incr.assert_not_called()

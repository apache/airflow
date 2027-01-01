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

import itertools
import logging
import multiprocessing
import operator
import os
import random
import signal
import sys
import threading
import time
from bisect import bisect_right, insort
from collections import Counter, defaultdict, deque
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache, partial
from itertools import groupby
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, cast
from uuid import UUID

from sqlalchemy import (
    Interval,
    Text,
    and_,
    case,
    cast as sql_cast,
    delete,
    exists,
    func,
    insert,
    inspect,
    literal,
    or_,
    select,
    text,
    tuple_,
    update,
)
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.orm import contains_eager, defer, joinedload, load_only, make_transient, selectinload
from sqlalchemy.orm.attributes import set_committed_value
from sqlalchemy.sql import expression

from airflow import settings
from airflow._shared.observability.metrics import stats
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
    DagRun as DRDataModel,
    TaskInstance as TIDataModel,
    TIRunContext,
    task_instance_to_runtime,
)
from airflow.assets.evaluation import AssetEvaluator
from airflow.callbacks.callback_requests import (
    DagCallbackRequest,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.configuration import conf
from airflow.dag_processing.bundles.base import BundleUsageTrackingManager
from airflow.dag_processing.importer_routing import get_claiming_importer
from airflow.dag_processing.maintenance import cleanup_processor_metadata
from airflow.exceptions import DagNotFound, ParamValidationError, TaskNotFound, UnknownExecutorException
from airflow.executors import workloads
from airflow.executors.executor_loader import ExecutorLoader
from airflow.executors.workloads.base import BundleInfo
from airflow.executors.workloads.callback import (
    DEADLINE_CONTEXT_KEY,
    EXECUTION_TIMEOUT_KEY,
    TRY_NUMBER_KEY,
    CallbackFetchMethod,
    CallbackLaunchUnconfirmed,
)
from airflow.executors.workloads.types import TaskInstanceUuid
from airflow.jobs.asset_partition_warnings import AssetPartitionWaitMonitor
from airflow.jobs.base_job_runner import BaseJobRunner
from airflow.jobs.job import EXECUTOR_JOB_TYPE, HealthCheckResult, Job, JobState, perform_heartbeat
from airflow.models import Deadline, Log
from airflow.models.asset import (
    AssetActive,
    AssetAliasModel,
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
    AssetWatcherModel,
    DagScheduleAssetAliasReference,
    DagScheduleAssetReference,
    PartitionedAssetKeyLog,
    TaskInletAssetReference,
    TaskOutletAssetReference,
    alias_association_table,
    association_table,
    build_consumed_by_dag_clause,
    insert_asset_dag_run_queue_rows,
)
from airflow.models.asset_state_store import AssetStateStoreModel
from airflow.models.backfill import Backfill, BackfillDagRun
from airflow.models.callback import Callback, CallbackKey, CallbackType, ExecutorCallback
from airflow.models.connection_test import (
    ACTIVE_STATES as CONNECTION_TEST_ACTIVE_STATES,
    DISPATCHED_STATES,
    ConnectionTestKey,
    ConnectionTestRequest,
    ConnectionTestState,
)
from airflow.models.dag import DagModel, DagTag
from airflow.models.dag_version import DagVersion, _resolve_ti_callback_bundle_info
from airflow.models.dagbag import CachedDBDagBag, DBDagBag
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.dagwarning import DagWarning, DagWarningType
from airflow.models.deadline import DAGRUN_EXECUTION_STARTED_TIMING
from airflow.models.dynamic_region import SENTINEL_REGION_ID, regional_expression
from airflow.models.log import resolve_team_name
from airflow.models.pool import normalize_pool_name_for_stats
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_coordinates import LOOP_GATE_OPERATOR, TaskCoordinateResolver
from airflow.models.taskinstance import TaskInstance
from airflow.models.team import JobTeam, Team
from airflow.models.trigger import TRIGGER_FAIL_REPR, Trigger, TriggerFailureReason, handle_event_submit
from airflow.observability.metrics import stats_utils
from airflow.partition_mappers.base import is_rollup
from airflow.serialization.definitions.assets import SerializedAssetUniqueKey
from airflow.serialization.definitions.notset import NOTSET
from airflow.ti_deps.dependencies_states import ACTIVE_STATES, EXECUTION_STATES, SCHEDULEABLE_STATES
from airflow.timetables.base import Timetable, compute_rollup_fingerprint
from airflow.triggers.base import TriggerEvent
from airflow.utils.event_scheduler import EventScheduler
from airflow.utils.helpers import chunks, prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.log.task_log_address import prepare_task_log_contexts
from airflow.utils.net import get_hostname
from airflow.utils.platform import getuser
from airflow.utils.retries import MAX_DB_RETRIES, retry_db_transaction, run_with_db_retries
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.sqlalchemy import (
    get_dialect_name,
    is_lock_not_available_error,
    prohibit_commit,
    random_db_uuid,
    with_row_locks,
)
from airflow.utils.state import CallbackState, DagRunState, DagSchedulingState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from types import FrameType

    from sqlalchemy.engine import CursorResult, Row
    from sqlalchemy.orm import Session
    from sqlalchemy.orm.interfaces import LoaderOption
    from sqlalchemy.sql.elements import ColumnElement
    from sqlalchemy.sql.selectable import Exists, Subquery

    from airflow._shared.logging.types import Logger
    from airflow.callbacks.callback_requests import CallbackRequest
    from airflow.executors.base_executor import BaseExecutor
    from airflow.executors.executor_utils import ExecutorName
    from airflow.executors.workloads.types import SchedulerWorkload
    from airflow.models.pool import PoolStats
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.definitions.mappedoperator import Operator
    from airflow.utils.sqlalchemy import CommitProhibitorGuard, Select

TI = TaskInstance
DR = DagRun
DM = DagModel

TASK_STUCK_IN_QUEUED_RESCHEDULE_EVENT = "stuck in queued reschedule"
""":meta private:"""

TI_METRIC_STATES = frozenset(
    {State.SCHEDULED, State.QUEUED, State.RUNNING, State.DEFERRED, State.AWAITING_INPUT}
)
""":meta private:"""


# Per-tick cap on pending AssetPartitionDagRun rows the scheduler evaluates.
# Bounds the per-tick transaction so executor heartbeats and regular scheduling
# aren't starved; remaining APDRs are evaluated in subsequent ticks, in rotation.
# Internal constant rather than a user setting — this is a performance
# safety bound, not a behavioural knob operators need to tune.
MAX_PARTITION_DAG_RUNS_PER_LOOP = 500

MAX_PARTITION_CLAIM_REFILLS_PER_LOOP = 3
"""
Max extra lock queries per tick when picked AssetPartitionDagRun rows are held by HA peers or no longer pending.

:meta private:
"""

# Seconds between full reads of the pending AssetPartitionDagRun ids on PostgreSQL and MySQL. Between
# them each tick reads only the rows inserted since the previous read, so a row whose transaction
# commits after a higher id was read is found up to this long, plus one tick, later, and is then
# claimed like any other new row.
_PARTITION_SNAPSHOT_REFRESH_SECONDS = 30.0

# Max number of Dag ids per eligibility query; SQLite before 3.32 allows only 999 bind parameters.
_PARTITION_ELIGIBILITY_CHUNK_SIZE = 500

# A pass over the pending AssetPartitionDagRun rows takes several ticks for as long as a backlog
# lasts, which can be days for rollups; log that at most this often.
_PARTITION_PASS_LOG_INTERVAL_SECONDS = 600.0

# Max number of ADRQ rows deleted per statement, to keep the bind parameter count bounded.
_ADRQ_DELETE_CHUNK_SIZE = 500

# Max number of adopted task instances updated per statement: the same batches as the bulk reset of the
# others (TaskInstance._reset_orphaned_attempts), each task instance binding one parameter in the IN list.
_ADOPTED_TI_UPDATE_CHUNK_SIZE = 250

# Caps how many dag_ids the cap log lists and how many per-Dag audit rows
# are written per callback run. The backlog's distinct dag_id count is unbounded, so
# writing it straight into a log field or one DB row per Dag without a cap risks
# an unbounded payload. 20 is enough for an operator to diagnose which Dags are
# backlogged without letting the log field or the per-run row count run away.
# Internal constant, not a user setting, for the same reason as the constant above.
MAX_PARTITION_CAP_BACKLOG_DAG_IDS_LOGGED = 20

# Absorbs clock differences between the scheduler that examined a Dag run and the hosts that set updated_at and
# scheduled_dttm (API server, also for workers, triggerer, other schedulers), and the time between setting them and
# committing: a miss would be permanent, as each skipped examination moves last_scheduling_decision forward.
EXAMINATION_SKIP_CLOCK_SLACK = timedelta(seconds=5)

MAX_TI_REFILL_QUERIES_PER_LOOP = 3
"""
Max extra task instance queries per critical section to fill a partially selected batch.

Each query runs while holding the pool row locks (and the advisory lock on PostgreSQL), which other
HA schedulers wait on. Queries issued before any task instance is selected are not capped, so a loop
still selects at least one runnable task instance queued behind blocked ones.

:meta private:
"""

_EXTERNAL_EXECUTOR_ID_EVENT_STATES = (TaskInstanceState.QUEUED, TaskInstanceState.RUNNING)
"""Executor event states that carry the external executor id of a task instance."""

_UNFINISHED_TI_STATES_ON_EXECUTOR_EVENT = (
    TaskInstanceState.SCHEDULED,
    TaskInstanceState.QUEUED,
    TaskInstanceState.RUNNING,
)
"""Task instance states for which an executor event saying the workload finished may fail the task instance."""

CANDIDATE_BATCHES = 4
"""
How many batches of ranked candidates the selection query keeps before joining full rows and locking them.

One batch is selected and the others are spares: the caller locks rows with ``SKIP LOCKED``, so
candidates that other transactions hold locked are skipped and replaced from the spares. A Dag run takes at
most half of the candidates: one whose rows are all locked leaves spares for the others, and up to a batch of
locked rows at the top of a Dag run is still replaced from that Dag run. Must be at least 2, or that cap would
be smaller than a batch and change selections without locked rows. A larger value joins and sorts more full
rows on every selection.

:meta private:
"""

EXECUTOR_CALLBACK_REAPER_BATCH_SIZE = 500
"""Executor callbacks the reaper settles per transaction."""

MAX_CALLBACK_REAPER_BATCHES_PER_CALL = 10
"""Maximum reaper batches per check interval, so a backlog cannot delay scheduler heartbeats."""

CALLBACK_REAPER_TIME_BUDGET = 1.0
"""Seconds the synchronous scheduler timer can spend settling callbacks before yielding."""

ROUTED_CALLBACK_HAND_BACK_BATCH_SIZE = 500
"""Callbacks waiting to be routed that a scheduler with routing off hands back per transaction."""

MAX_ROUTED_CALLBACK_HAND_BACK_BATCHES_PER_CALL = 10
"""Maximum hand-back batches per check interval, so a backlog cannot delay scheduler heartbeats."""

MAX_ROUTED_CALLBACK_TRIES = 3
"""Tries at getting a routed callback started, counting failures to route it and starts it missed."""


def _eager_load_dag_run_for_validation() -> tuple[LoaderOption, LoaderOption]:
    """
    Eager-load DagRun relations required for execution API datamodel validation.

    When building TaskCallbackRequest with DRDataModel.model_validate(ti.dag_run),
    the consumed_asset_events collection and nested asset/source_aliases must be
    preloaded to avoid DetachedInstanceError after the session closes.

    Returns a tuple of two load options:
        - Asset loader: TI.dag_run → consumed_asset_events → asset
        - Alias loader: TI.dag_run → consumed_asset_events → source_aliases

    Example usage::

        asset_loader, alias_loader = _eager_load_dag_run_for_validation()
        query = select(TI).options(asset_loader).options(alias_loader)
    """
    # Traverse TI → dag_run → consumed_asset_events once, then branch to asset/aliases
    base = joinedload(TI.dag_run).selectinload(DagRun.consumed_asset_events)
    return (
        base.selectinload(AssetEvent.asset),
        base.selectinload(AssetEvent.source_aliases),
    )


def _ensure_ti_has_dag_version_id(ti: TaskInstance, session: Session, log: Logger) -> bool:
    """
    Ensure a TaskInstance has a valid dag_version_id for Pydantic serialisation.

    Legacy tasks migrated from Airflow 2 may have dag_version_id = None.
    The Pydantic TaskInstance datamodel requires dag_version_id to be a strict
    uuid.UUID, so we must backfill it before constructing TaskCallbackRequest
    or EmailRequest.

    Returns True if dag_version_id is present (or was successfully backfilled),
    False if it could not be resolved (caller should skip the callback).
    """
    if ti.dag_version_id is not None:
        return True

    latest_version = DagVersion.get_latest_version(ti.dag_id, session=session)
    if latest_version is None:
        log.warning(
            "TaskInstance %s has no dag_version_id and no DagVersion could be found "
            "for dag_id=%s. Skipping callback. "
            "This can happen for tasks migrated from Airflow 2 with no subsequent DAG parse.",
            ti,
            ti.dag_id,
        )
        return False

    ti.dag_version_id = latest_version.id
    log.info(
        "Backfilled dag_version_id for legacy TaskInstance %s from latest DagVersion %s.",
        ti,
        latest_version.id,
    )
    return True


class ConcurrencyMap:
    """
    Counts of task instances used to enforce concurrency limits while selecting task instances.

    ``dag_run_active_tasks_map`` maps (dag_id, run_id) to the number of running and queued task instances
    of every Dag run, from ``load``. Per-task counts, for ``max_active_tis_per_dag`` and
    ``max_active_tis_per_dagrun``, are read through ``get_task_counts``, which loads them per Dag on first
    use. Task instances selected to be queued are counted with ``add_selected_task_instance``.
    """

    def __init__(self):
        self.dag_run_active_tasks_map: Counter[tuple[str, str]] = Counter()
        self._task_counts: Counter[tuple[str, str]] = Counter()
        self._task_dagrun_counts: Counter[tuple[str, str, str]] = Counter()
        self._dags_with_task_counts: set[str] = set()

    def load(self, *, session: Session) -> None:
        """Load the running and queued task instances per Dag run, and forget the per-task counts."""
        self.dag_run_active_tasks_map.clear()
        self._task_counts.clear()
        self._task_dagrun_counts.clear()
        self._dags_with_task_counts.clear()
        # Without the hint, MySQL can pick ``ti_dag_run`` to group in index order and read every task
        # instance, finished ones included, instead of the active ones only.
        query = _select_current_dr_task_concurrency().with_hint(
            TI, "USE INDEX (ti_state)", dialect_name="mysql"
        )
        for dag_id, run_id, count in session.execute(query):
            self.dag_run_active_tasks_map[dag_id, run_id] = count

    def load_task_counts(self, dag_ids: Collection[str], *, session: Session) -> None:
        """
        Load the per-task counts of the Dags in ``dag_ids`` not loaded since the last ``load``, in one query.

        Callers pass the Dags whose limits may be checked, because the query returns one row per task and
        Dag run with active task instances. The database counts are added to the task instances already
        counted with ``add_selected_task_instance``.
        """
        dag_ids = set(dag_ids) - self._dags_with_task_counts
        if not dag_ids:
            return
        for dag_id, task_id, run_id, count in session.execute(
            select(TI.dag_id, TI.task_id, TI.run_id, func.count("*"))
            .where(TI.dag_id.in_(dag_ids), TI.state.in_(ACTIVE_STATES))
            .group_by(TI.dag_id, TI.task_id, TI.run_id)
        ):
            self._task_counts[dag_id, task_id] += count
            self._task_dagrun_counts[dag_id, run_id, task_id] += count
        self._dags_with_task_counts.update(dag_ids)

    def get_task_counts(self, dag_id: str, task_id: str, run_id: str, *, session: Session) -> tuple[int, int]:
        """
        Return the active task instances of a task in all runs of its Dag, and in one Dag run.

        Active includes DEFERRED and AWAITING_INPUT, and the task instances counted with
        ``add_selected_task_instance``. The Dag's counts are loaded first if needed.
        """
        if dag_id not in self._dags_with_task_counts:
            self.load_task_counts((dag_id,), session=session)
        return self._task_counts[dag_id, task_id], self._task_dagrun_counts[dag_id, run_id, task_id]

    def add_selected_task_instance(self, task_instance: TI) -> None:
        """Count a task instance selected to be queued, which the database does not count yet."""
        dag_id, task_id, run_id = task_instance.dag_id, task_instance.task_id, task_instance.run_id
        self.dag_run_active_tasks_map[dag_id, run_id] += 1
        self._task_counts[dag_id, task_id] += 1
        self._task_dagrun_counts[dag_id, run_id, task_id] += 1


def _is_parent_process() -> bool:
    """
    Whether this is a parent process.

    Return True if the current process is the parent process.
    False if the current process is a child process started by multiprocessing.
    """
    return multiprocessing.current_process().name == "MainProcess"


def _create_scheduler_dag_bag() -> CachedDBDagBag:
    """
    Build the scheduler's DagBag from the ``[scheduler]`` cache options.

    Defaults to an LRU cache of 512 versions with no TTL. A size limit is the only hard ceiling:
    each re-check resets an entry's expiry, so a TTL reclaims a version only once its runs finish
    and it stops being requested, bounding memory by the concurrently active set rather than
    outright. With both limits disabled, retain loaded Dags without eviction for the process
    lifetime.
    """
    cache_size = conf.getint("scheduler", "dag_cache_size")
    cache_ttl = conf.getint("scheduler", "dag_cache_ttl")
    if cache_size < 0:
        raise ValueError("[scheduler] dag_cache_size must be greater than or equal to 0")
    if cache_ttl < 0:
        raise ValueError("[scheduler] dag_cache_ttl must be greater than or equal to 0")
    return CachedDBDagBag(
        load_op_links=False,
        cache_size=cache_size,
        cache_ttl=cache_ttl,
        stats_prefix="scheduler.dag_bag",
    )


def _build_scheduled_asset_event_clause(dag_id: str) -> ColumnElement[bool]:
    """Check whether an asset event is of an asset the Dag schedules on, directly or via an alias."""
    return or_(
        AssetEvent.asset_id.in_(
            select(DagScheduleAssetReference.asset_id).where(DagScheduleAssetReference.dag_id == dag_id)
        ),
        AssetEvent.source_aliases.any(
            AssetAliasModel.scheduled_dags.any(DagScheduleAssetAliasReference.dag_id == dag_id)
        ),
    )


def _associate_asset_events_with_dag_run(
    *, dag_run: DagRun, asset_event_ids_select: Select[int], session: Session
) -> int:
    """Associate selected asset events with a Dag run without loading them, returning the row count."""
    selected_event_ids = asset_event_ids_select.subquery()
    result = session.execute(
        insert(association_table).from_select(
            ["dag_run_id", "event_id"], select(literal(dag_run.id), selected_event_ids.c.event_id)
        ),
        # SQLAlchemy only keeps rowcount for UPDATE/DELETE by default; PostgreSQL reports -1 for this INSERT without it.
        execution_options={"preserve_rowcount": True},
    )
    # The Core insert bypasses the ORM collection, which create_dagrun left as a loaded empty list.
    session.expire(dag_run, ["consumed_asset_events"])
    return cast("CursorResult", result).rowcount


def _build_consumable_asset_event_clause(
    dag: SerializedDAG, *, locked_records: Iterable[AssetDagRunQueue]
) -> ColumnElement[bool]:
    """
    Match unconsumed events referenced by a Dag's locked ADRQ rows.

    ADRQ rows are matched up to the largest event ID in *locked_records*.
    This does not exclude every event queued after the rows were locked.
    With catchup, events are also matched by asset regardless of ID, and
    event IDs are not assigned in commit order. Concurrent schedulers can't
    consume this Dag's events since the Dag's own row is locked.
    """
    event_predicate: ColumnElement[bool] = (
        select(AssetDagRunQueue.asset_event_id)
        .where(
            AssetDagRunQueue.target_dag_id == dag.dag_id,
            AssetDagRunQueue.asset_event_id == AssetEvent.id,
            AssetDagRunQueue.asset_event_id <= max(record.asset_event_id for record in locked_records),
        )
        .exists()
    )
    if dag.catchup:
        event_predicate |= _build_scheduled_asset_event_clause(dag.dag_id)
    return and_(event_predicate, ~build_consumed_by_dag_clause(dag.dag_id, AssetEvent.id))


def _has_default_asset_event_grouping(timetable: Timetable) -> bool:
    """
    Check whether ``group_asset_events`` is not overridden by the timetable's class.

    This compares the function on the class, so only a subclass override is detected. Patching
    ``Timetable.group_asset_events`` itself, or ``group_asset_events`` on a timetable instance whose
    class does not override it, is not detected: the timetable is treated as using the default grouping,
    so the patch may never be called.
    Custom grouping must be implemented by overriding the method in a subclass.
    """
    return type(timetable).group_asset_events is Timetable.group_asset_events


def _select_current_dr_task_concurrency() -> Select[str, str, int]:
    """
    Count the task instances of each Dag run that count towards its ``max_active_tasks``.

    Only states that hold a worker slot count (``EXECUTION_STATES``); DEFERRED and AWAITING_INPUT are
    in-flight but parked. ``ConcurrencyMap.load`` and the candidate query share this definition.
    """
    return (
        select(TI.dag_id, TI.run_id, func.count("*").label("task_per_dr_count"))
        .where(TI.state.in_(EXECUTION_STATES))
        .group_by(TI.dag_id, TI.run_id)
    )


def _build_partition_eligible_dag_filters() -> tuple[ColumnElement[bool], ...]:
    """Build the ``DagModel`` predicates selecting the Dags whose pending APDRs the scheduler can act on."""
    return (
        DagModel.is_paused.is_(False),
        DagModel.is_draining.is_(False),
        DagModel.is_stale.is_(False),
    )


def _build_pending_partitioned_apdr_filters() -> tuple[ColumnElement[bool], ...]:
    """
    Build the predicates selecting the pending APDRs the scheduler can act on.

    Callers join ``DagModel`` on ``target_dag_id``. The per-tick claim and the periodic cap
    backlog count share these predicates: counting rows the claim can never select produces a
    false cap warning.
    """
    return (AssetPartitionDagRun.created_dag_run_id.is_(None), *_build_partition_eligible_dag_filters())


def _executor_health_key(executor: BaseExecutor) -> str | None:
    """
    Return the key an executor's health is tracked and recorded under, or None if it has no name.

    ``ExecutorName.__repr__()`` is the identity ``ExecutorName`` already uses for equality and
    hashing, so using it here too keeps this side and ``_configured_executor_keys()`` in
    ``airflow_health.py`` from drifting apart. ``load_executor()`` always sets ``executor.name``;
    an executor constructed without one gets no row.
    """
    return repr(executor.name) if executor.name is not None else None


class _PartitionPass(NamedTuple):
    """A completed pass of a :class:`_PartitionRing` over the pending rows of eligible Dags."""

    loops: int
    seconds: float
    oldest_created_at: datetime | None


class _RingProgress(NamedTuple):
    """The part of a :class:`_PartitionRing` that a rolled-back tick must undo."""

    cursor: int | None
    pass_end: int | None
    fresh: list[int]
    gone: set[int]
    pass_started_at: float | None
    pass_loops: int
    pass_oldest: datetime | None


class _Pick(NamedTuple):
    """What :meth:`_PartitionRing.advance` needs to know about the last :meth:`_PartitionRing.pick`."""

    fresh: list[int]
    rotation: list[int]
    end_at: int | None
    next_end: int | None


class _PartitionRing:
    """
    Order in which one scheduler visits pending :class:`AssetPartitionDagRun` rows: a rotation by id.

    Pending rows that stay unsatisfied for long are normal (a rollup waiting for its window, an AND
    condition missing an input). Taking the oldest rows up to the per-tick cap would re-evaluate the
    same unsatisfied rows on every tick and never reach newer ones, in any Dag. The ring visits every
    pending row of an eligible Dag once per pass instead. Rows it has not seen before, up to a limit
    the caller sets, are claimed ahead of the rotation in the tick that finds them. A pass ends at the
    highest id it started with, and the rows added since then wait for the next pass: new rows that
    keep arriving at the end of the rotation cannot keep a pass from ending.

    The pending ids are read in full every ``refresh_interval`` seconds and, in between, only the rows
    inserted since the last read. The state is in memory only. Progress made in a tick is kept by
    :meth:`commit` and undone by :meth:`rewind`, so a tick retried after a database error skips no row
    that the rolled-back attempt claimed.
    """

    def __init__(self, rng: random.Random | None = None) -> None:
        self._rng = rng or random.Random()
        # Set on the first claim, from the database dialect.
        self.refresh_interval: float | None = None
        self._refreshed_at: float | None = None
        # Highest id of the table read so far; the tail read returns the rows above it.
        self.max_seen = 0
        self._dag_by_id: dict[int, str] = {}
        self._ids_by_dag: dict[str, list[int]] = {}
        self._ring: list[int] = []
        # The Dags whose rows _ring holds; None after a full read, so that pick() rebuilds it.
        self._ring_dags: frozenset[str] | None = None
        self._last_pick = _Pick([], [], None, None)
        self._fresh_added: list[int] = []
        self._ended: _PartitionPass | None = None
        # Progress, saved by commit() and restored by rewind().
        # Rows with a greater id come next; None until the rotation starts.
        self.cursor: int | None = None
        # The highest id of the rotation when the pass in progress started, where the pass ends.
        self.pass_end: int | None = None
        # Pending rows not seen before, claimed ahead of the rotation.
        self.fresh: list[int] = []
        # Rows fired or deleted since the last full read.
        self.gone: set[int] = set()
        # None while the pass in progress is partial: the first one of this process, or one interrupted
        # by a tick with nothing to rotate over.
        self._pass_started_at: float | None = None
        self._pass_loops = 0
        self._pass_oldest: datetime | None = None
        self._committed = self._capture_progress()

    def _capture_progress(self) -> _RingProgress:
        return _RingProgress(
            self.cursor,
            self.pass_end,
            list(self.fresh),
            set(self.gone),
            self._pass_started_at,
            self._pass_loops,
            self._pass_oldest,
        )

    def commit(self) -> _PartitionPass | None:
        """
        Keep the progress made since the last commit, once its transaction is committed.

        :return: the pass that ended in the committed tick, unless it is partial.
        """
        ended, self._ended = self._ended, None
        self._committed = self._capture_progress()
        self._fresh_added = []
        return ended

    def rewind(self) -> None:
        """Undo the progress made since the last commit, so a retried tick skips no row."""
        (
            self.cursor,
            self.pass_end,
            fresh,
            gone,
            self._pass_started_at,
            self._pass_loops,
            self._pass_oldest,
        ) = self._committed
        # Reading new rows is not undone by a rollback, so they stay new.
        self.fresh = sorted(
            apdr_id for apdr_id in set(fresh).union(self._fresh_added) if apdr_id in self._dag_by_id
        )
        self.gone = set(gone)
        self._ended = None

    def needs_refresh(self, now: float) -> bool:
        return self._refreshed_at is None or now - self._refreshed_at >= (self.refresh_interval or 0.0)

    def refresh(self, rows: Iterable[tuple[int, str]], *, max_id: int | None, now: float) -> None:
        """
        Replace the pending ids with a full read of *rows*.

        :param max_id: the highest id in the table, read before *rows*, so that the rows committed in
            between are returned by both reads rather than by neither.
        """
        # One string per Dag rather than one per row.
        shared: dict[str, str] = {}
        dag_by_id: dict[int, str] = {}
        ids_by_dag: dict[str, list[int]] = {}
        for apdr_id, dag_id in rows:
            shared_dag_id = shared.setdefault(dag_id, dag_id)
            dag_by_id[apdr_id] = shared_dag_id
            ids_by_dag.setdefault(shared_dag_id, []).append(apdr_id)
        for ids in ids_by_dag.values():
            ids.sort()
        # Swapped in once every row is read: the rows are streamed, and a read that fails part way must
        # leave the previous full read, or the retry would take every row it had not read as new.
        known, self._dag_by_id, self._ids_by_dag = self._dag_by_id, dag_by_id, ids_by_dag
        new = [] if self._refreshed_at is None else sorted(self._dag_by_id.keys() - known.keys())
        self.fresh = sorted(set(self.fresh).intersection(self._dag_by_id).union(new))
        self._fresh_added.extend(new)
        self.gone = set()
        self.max_seen = max_id or 0
        self._refreshed_at = now
        self._ring_dags = None

    def add_tail(self, rows: Iterable[tuple[int, str, int | None]]) -> None:
        """Add the pending rows among *rows*, the rows inserted since the last read."""
        ring_dags = self._ring_dags or frozenset()
        for apdr_id, dag_id, created_dag_run_id in rows:
            self.max_seen = max(self.max_seen, apdr_id)
            if created_dag_run_id is not None or apdr_id in self._dag_by_id:
                continue
            self._dag_by_id[apdr_id] = dag_id
            # Insert in order: a full read can return rows committed after it read max_id, so a row of
            # the tail read is not always the highest id.
            insort(self._ids_by_dag.setdefault(dag_id, []), apdr_id)
            insort(self.fresh, apdr_id)
            self._fresh_added.append(apdr_id)
            if dag_id in ring_dags:
                insort(self._ring, apdr_id)

    def get_dag_ids(self) -> list[str]:
        return list(self._ids_by_dag)

    def discard(self, apdr_ids: Iterable[int]) -> None:
        """Skip rows fired or deleted in this tick until the next full read."""
        self.gone.update(apdr_ids)

    def interrupt(self) -> None:
        """Make the pass in progress partial: a tick with nothing to rotate over is not part of a pass."""
        self._pass_started_at = None
        # A rollback does not undo the read that found nothing to rotate over, so it keeps this too.
        self._committed = self._committed._replace(pass_started_at=None)

    def pick(self, eligible: Collection[str], *, limit: int, fresh_limit: int) -> list[int]:
        """
        Return up to *limit* distinct ids to claim: up to *fresh_limit* rows not seen before, then the rotation.

        Rows of Dags that are not *eligible* are skipped without counting towards *limit*.
        """
        dags = frozenset(eligible)
        if dags != self._ring_dags:
            self._update_ring(dags)
        ring = self._ring
        fresh: list[int] = []
        kept: list[int] = []
        for apdr_id in self.fresh:
            # Rows of an ineligible Dag leave the fresh lane; the rotation reaches them once eligible.
            if apdr_id in self.gone or self._dag_by_id.get(apdr_id) not in dags:
                continue
            kept.append(apdr_id)
            if len(fresh) < min(fresh_limit, limit):
                fresh.append(apdr_id)
        self.fresh = kept
        if self.cursor is None and ring:
            # Start at a random row, so HA schedulers do not move in lockstep and a scheduler that
            # restarts often does not keep re-evaluating the same rows first.
            self.cursor = ring[self._rng.randrange(len(ring))] - 1
            self.pass_end = ring[-1]
        picked = list(fresh)
        taken = set(fresh)
        rotation: list[int] = []
        # How many rows of the rotation come before the end of the pass in progress, if this pick
        # reaches it, and where the next pass ends: the highest id at that point.
        end_at: int | None = None
        next_end: int | None = None
        end = bisect_right(ring, self.pass_end) if self.pass_end is not None else len(ring)
        position = bisect_right(ring, self.cursor) if self.cursor is not None else 0
        wrapped = False
        while True:
            if position >= end:
                if wrapped:
                    # The next pass fits in this pick too: the next pick ends it.
                    break
                wrapped = True
                position = 0
                end_at = len(rotation)
                end = len(ring)
                next_end = ring[-1] if ring else None
                continue
            if len(picked) == limit:
                # Rows fired or deleted since the last full read are not visited: if only they come
                # before the end, this pick reaches it.
                while not wrapped and position < end and ring[position] in self.gone:
                    position += 1
                break
            apdr_id = ring[position]
            position += 1
            # The next pass skips the rows this pick took before the end: they were just evaluated.
            if apdr_id in self.gone or apdr_id in taken:
                continue
            picked.append(apdr_id)
            rotation.append(apdr_id)
            taken.add(apdr_id)
        if not wrapped and position >= end:
            end_at = len(rotation)
            next_end = ring[-1]
        self._last_pick = _Pick(fresh, rotation, end_at, next_end)
        return picked

    @property
    def rotated(self) -> bool:
        """Whether the last :meth:`pick` found rows to rotate over, besides the rows not seen before."""
        return bool(self._last_pick.rotation)

    def _update_ring(self, dags: frozenset[str]) -> None:
        if self._ring_dags is not None and dags > self._ring_dags:
            # Usually the first pending row of a Dag, read by the tail read: merge rather than rebuild.
            added = itertools.chain.from_iterable(
                self._ids_by_dag.get(dag_id, ()) for dag_id in dags - self._ring_dags
            )
            # Sorting two sorted runs merges them in linear time.
            self._ring.extend(sorted(added))
            self._ring.sort()
        else:
            self._ring = sorted(
                itertools.chain.from_iterable(self._ids_by_dag.get(dag_id, ()) for dag_id in dags)
            )
        self._ring_dags = dags

    def advance(self, tried: int, claimed: Iterable[AssetPartitionDagRun], *, now: float) -> None:
        """
        Move past the first *tried* ids of the last :meth:`pick`, which were locked or found taken.

        A pass ends in the tick whose tried rows reach its end, the highest id when it started; the rows
        it tries after the end belong to the next pass.
        """
        last = self._last_pick
        fresh, end_at = last.fresh, last.end_at
        rotation = last.rotation[: max(0, tried - len(fresh))]
        if done := set(fresh[:tried]).union(rotation):
            self.fresh = [apdr_id for apdr_id in self.fresh if apdr_id not in done]
        if not rotation:
            # Nothing eligible to rotate over, for instance while every Dag with pending rows is paused.
            self.interrupt()
            return
        next_pass = set(rotation[end_at:]) if end_at is not None and len(rotation) >= end_at else None
        next_oldest: datetime | None = None
        # The rotation after the end skips the rows this tick took before it: the ones it went past
        # belong to the next pass too, which does not visit them again.
        passed = rotation[-1] if next_pass else None
        for apdr in claimed:
            if next_pass and (apdr.id in next_pass or (passed is not None and apdr.id < passed)):
                if next_oldest is None or apdr.created_at < next_oldest:
                    next_oldest = apdr.created_at
            if (not next_pass or apdr.id not in next_pass) and (
                self._pass_oldest is None or apdr.created_at < self._pass_oldest
            ):
                self._pass_oldest = apdr.created_at
        self._pass_loops += 1
        if next_pass is None:
            self.cursor = rotation[-1]
            return
        if self._pass_started_at is not None:
            self._ended = _PartitionPass(self._pass_loops, now - self._pass_started_at, self._pass_oldest)
        # With no row tried after the end, the next tick starts from the lowest id: starting from the
        # highest would end this pass again.
        self.cursor = rotation[-1] if next_pass else 0
        self.pass_end = last.next_end
        self._pass_started_at = now
        self._pass_loops = 0
        self._pass_oldest = next_oldest


@dataclass(frozen=True)
class _CallbackTarget:
    """Where a Dag processor callback is routed, and what its workload is made from."""

    request: CallbackRequest
    executor: BaseExecutor
    executor_name: str | None
    queue: str | None
    executor_config: dict | None
    dag_run: DagRun
    dag_rel_path: Path


@dataclass(frozen=True)
class _CallbackLookups:
    """What routing a window of waiting callbacks reads from the database, read for the window at once."""

    requests: dict[UUID, CallbackRequest]
    dag_runs_by_id: dict[int, DagRun]
    dag_runs_by_key: dict[tuple[str, str], DagRun]
    task_executor_settings: dict[UUID, tuple[str | None, str | None, dict | None]]
    latest_versions: dict[str, UUID]


class _UnroutableCallbackError(Exception):
    """A Dag processor callback no executor can run, whatever the free slots."""


class SchedulerJobRunner(BaseJobRunner, LoggingMixin):
    """
    SchedulerJobRunner runs for a specific time interval and schedules jobs that are ready to run.

    It figures out the latest runs for each task and sees if the dependencies
    for the next schedules are met.
    If so, it creates appropriate TaskInstances and sends run commands to the
    executor. It does this for each task in each DAG and repeats.

    :param num_runs: The number of times to run the scheduling loop. If you
        have a large number of DAG files this could complete before each file
        has been parsed. -1 for unlimited times.
    :param only_idle: When True, only count runs where the scheduler was
        idle (no tasks queued or finished). The count resets to zero whenever
        a task is processed. Requires num_runs > 0.
    :param scheduler_idle_sleep_time: The number of seconds to wait between
        polls of running processors
    :param log: override the default Logger
    """

    job_type = "SchedulerJob"

    def __init__(
        self,
        job: Job,
        num_runs: int = conf.getint("scheduler", "num_runs"),
        only_idle: bool = conf.getboolean("scheduler", "only_idle", fallback=False),
        scheduler_idle_sleep_time: float = conf.getfloat("scheduler", "scheduler_idle_sleep_time"),
        log: Logger | None = None,
        executors: list[BaseExecutor] | None = None,
    ):
        super().__init__(job)
        self.num_runs = num_runs
        self.only_idle = only_idle
        self._scheduler_idle_sleep_time = scheduler_idle_sleep_time

        # Note:
        # We need to fetch all conf values before the `prohibit_commit` block; otherwise the Core conf may
        # access the MetadataMetastoreBackend and trigger `UNEXPECTED COMMIT - THIS WILL BREAK HA LOCKS`.
        # The easiest way to keep the scheduler loop side-effect free is to read those values in `__init__`.

        # How many seconds do we wait for tasks to heartbeat before timeout.
        self._task_instance_heartbeat_timeout_secs = conf.getint(
            "scheduler", "task_instance_heartbeat_timeout"
        )
        self._task_queued_timeout = conf.getfloat("scheduler", "task_queued_timeout")
        self._enable_tracemalloc = conf.getboolean("scheduler", "enable_tracemalloc")

        # this param is intentionally undocumented
        self._num_stuck_queued_retries = conf.getint(
            section="scheduler",
            key="num_stuck_in_queued_retries",
            fallback=2,
        )
        self._scheduler_use_job_schedule = conf.getboolean("scheduler", "use_job_schedule", fallback=True)
        self._max_dag_load_failures_per_queued_run = conf.getint(
            "scheduler", "max_dag_load_failures_per_queued_run", fallback=0
        )
        self._parallelism = conf.getint("core", "parallelism")
        self._multi_team = conf.getboolean("core", "multi_team")
        self._route_dag_processor_callbacks_enabled = conf.getboolean(
            "callbacks", "route_dag_processor_callbacks"
        )
        self._routed_callback_execution_timeout = conf.getint(
            "callbacks", "routed_callback_execution_timeout"
        )
        self._max_routed_callbacks_per_loop = conf.getint("callbacks", "max_routed_callbacks_per_loop")
        if self._route_dag_processor_callbacks_enabled:
            if self._max_routed_callbacks_per_loop < 1:
                raise ValueError("[callbacks] max_routed_callbacks_per_loop must be at least 1")
            if self._routed_callback_execution_timeout < 1:
                raise ValueError("[callbacks] routed_callback_execution_timeout must be at least 1 second")
        # Where the next scan of callbacks waiting to be routed resumes.
        self._callback_sweep_cursor: UUID | None = None
        # The executor each callback left waiting for a free slot would run on.
        self._waiting_callback_executors: dict[UUID, BaseExecutor] = {}
        self._dag_tags_in_metrics = conf.getboolean("metrics", "dag_tags_in_metrics", fallback=False)
        self._max_partition_dag_runs_per_loop = MAX_PARTITION_DAG_RUNS_PER_LOOP
        # Edge-triggers the "partition Dag run cap reached" audit Log rows: the dag_ids whose row
        # was committed during the current backlog episode. Cleared by
        # `_report_partition_cap_backlog` when the backlog is at or below the cap.
        # Process-local and deliberately not de-duplicated across schedulers: in an HA deployment
        # each scheduler writes its own row, so a Dag gets one row per scheduler per episode.
        self._partition_cap_reported_dag_ids: set[str] = set()
        self._partition_ring = _PartitionRing()
        self._partition_pass_logged_at: float | None = None
        # A gauge keeps the value a previous process reported, so report 0 once if nothing is left.
        self._partition_age_reported = True
        self._dag_id_to_team_name: dict[str, str | None] = {}

        self.executors: list[BaseExecutor] = executors if executors else ExecutorLoader.init_executors()
        self.executor: BaseExecutor = self.executors[0]
        if self._route_dag_processor_callbacks_enabled:
            unsupported = {
                type(executor).__name__ for executor in self.executors if not executor.can_route_callbacks
            }
            if unsupported:
                raise ValueError(
                    "[callbacks] route_dag_processor_callbacks needs every executor to run and revoke "
                    f"callbacks, but {', '.join(sorted(unsupported))} cannot. Install an executor version "
                    "that supports routed Dag callbacks."
                )

        # Daemon thread per check, not a pool: only one check is ever in flight per executor, and a
        # hung check can't block process exit the way a pool worker would.
        self._executor_health_check_threads: dict[str, tuple[threading.Thread, float]] = {}
        # A probe that ignores its timeout would otherwise occupy its slot forever.
        self._executor_health_check_stall_after_intervals = 3
        self._stalled_health_checks: set[str] = set()

        self._executor_health_check_interval = conf.getfloat(
            "scheduler", "executor_health_check_interval", fallback=30.0
        )
        self._executor_health_check_timeout = self._executor_health_check_interval / 2

        # Only executors that override get_health() get a Job row; one with no name has nothing
        # stable to key its row under. Empty outright when the interval is 0: nothing would ever
        # get checked, so a row that only ever heartbeats and never reports a result would be
        # misleading, not useful.
        self._executor_health_keys: dict[str, str | None] = (
            {
                key: executor.team_name
                for executor in self.executors
                if executor.overrides_get_health() and (key := _executor_health_key(executor)) is not None
            }
            if self._executor_health_check_interval > 0
            else {}
        )

        if self._enable_tracemalloc:
            import tracemalloc

            tracemalloc.start()

        if log:
            self._log = log

        self.scheduler_dag_bag = _create_scheduler_dag_bag()

        # Set of (dag_id, asset_name, asset_uri) tuples for trigger policies that
        # are permanently unreachable for the rollup window's cardinality — the
        # Dag run can never fire, and we warn once per process lifetime so an
        # unreachable APDR is visible in scheduler logs without spamming every
        # tick.
        self._partition_unreachable_seen: set[tuple[str, str, str]] = set()
        self._queued_run_dag_load_failures: Counter[tuple[str, str]] = Counter()
        self._asset_partition_wait_monitor = AssetPartitionWaitMonitor()

    @provide_session
    def heartbeat_callback(self, *, session: Session = NEW_SESSION) -> None:
        stats.incr("scheduler_heartbeat", 1, 1)

    def _check_executor_health(self) -> None:
        """
        Kick off a health check for each reporting executor, in the background.

        Called on its own timer (``[scheduler] executor_health_check_interval``), independent of the
        scheduling loop and of each executor's own :meth:`~airflow.executors.base_executor.BaseExecutor.heartbeat`.
        A new check for a given executor is skipped while its previous check is still running, so a
        slow or hung dependency can only ever delay that executor's own health being updated, never
        pile up work or block this (or any other) scheduler tick.

        ``get_health()`` is passed a timeout, but an implementation that ignores it can still leave its
        check thread running forever. Once a running check is a few intervals old, it's reported as
        stalled: the scheduler records UNHEALTHY itself, since a check that hasn't answered isn't
        still-healthy, and logs and emits a metric so the stall is visible. If the stuck call does
        eventually return, its result overwrites this one.
        """
        for executor in self.executors:
            key = _executor_health_key(executor)
            if key not in self._executor_health_keys:
                continue
            thread, started = self._executor_health_check_threads.get(key, (None, 0.0))
            if thread is not None and thread.is_alive():
                stall_after = (
                    self._executor_health_check_interval * self._executor_health_check_stall_after_intervals
                )
                if time.monotonic() - started > stall_after:
                    if key not in self._stalled_health_checks:
                        self._stalled_health_checks.add(key)
                        self.log.warning("Health check for executor %s has stopped responding", key)
                        stats.incr(
                            "scheduler.executor_health_check.stalled",
                            tags=prune_dict(
                                {"executor": type(executor).__name__, "team_name": executor.team_name}
                            ),
                        )
                    try:
                        self._record_executor_health_result(key, HealthCheckResult.UNHEALTHY)
                    except Exception:
                        self.log.exception("Failed to record health check result for executor %s", key)
                else:
                    self.log.debug(
                        "Skipping health check for executor %s, the previous check hasn't finished", key
                    )
                continue
            self._stalled_health_checks.discard(key)
            thread = threading.Thread(
                target=self._run_executor_health_check,
                args=(executor, key),
                name=f"executor-health-check-{key}",
                daemon=True,
            )
            thread.start()
            self._executor_health_check_threads[key] = (thread, time.monotonic())

    def _run_executor_health_check(self, executor: BaseExecutor, key: str) -> None:
        """Run one executor's get_health() off the scheduler thread and record an explicit result."""
        try:
            healthy = executor.get_health(timeout=self._executor_health_check_timeout)
        except NotImplementedError:
            result = HealthCheckResult.UNKNOWN
        except Exception:
            self.log.exception("Health check for executor %s raised an exception", key)
            result = HealthCheckResult.UNHEALTHY
        else:
            if healthy is None:
                result = HealthCheckResult.UNKNOWN
            elif healthy:
                result = HealthCheckResult.HEALTHY
            else:
                self.log.warning("Executor %s reported itself unhealthy", key)
                result = HealthCheckResult.UNHEALTHY
        try:
            self._record_executor_health_result(key, result)
        except Exception:
            self.log.exception("Failed to record health check result for executor %s", key)

    @provide_session
    def _touch_executor_heartbeats(self, *, session: Session = NEW_SESSION) -> None:
        """
        Keep every reporting executor's Job row heartbeat moving on the scheduler's own cadence.

        ``get_health()`` itself only runs every ``executor_health_check_interval`` (default 30s), far
        slower than a Job row can go quiet for before ``health_check_threshold`` calls it dead.
        Updating the heartbeat only when a check finishes would make a perfectly healthy executor
        flicker to UNHEALTHY between checks, every cycle. Keeping the heartbeat on the scheduler's own
        short cadence instead, the same way it already does for its own Job row, means the row's
        liveness reflects "the scheduler is still running and still intends to check this executor",
        while ``health_check_result`` -- not this heartbeat -- carries whatever the last actual check
        found.
        """
        if not self._executor_health_keys:
            return
        now = timezone.utcnow()
        for key, team_name in self._executor_health_keys.items():
            job = self._get_or_create_executor_job(key, team_name, session=session)
            job.latest_heartbeat = now

    def _open_executor_job(self, executor_key: str, *, session: Session) -> Job | None:
        """Return this scheduler's own open Job row for ``executor_key``, or None if it has none."""
        return session.scalar(
            select(Job).where(
                Job.job_type == EXECUTOR_JOB_TYPE,
                Job.executor_class == executor_key,
                Job.owner_job_id == self.job.id,
                Job.end_date.is_(None),
            )
        )

    def _get_or_create_executor_job(
        self, executor_key: str, team_name: str | None, *, session: Session
    ) -> Job:
        """
        Return this scheduler's own Job row for ``executor_key``, creating it if needed.

        Only called from the main thread (``_touch_executor_heartbeats``). The health check thread
        must never create a row here: right after another scheduler's ``adopt_or_reset_orphaned_tasks``
        closes the old one, both threads could otherwise find no open row and each insert their own,
        splitting the heartbeat and the health check result across two different rows.

        Keyed by ``owner_job_id`` (this scheduler's own Job id), not just ``hostname``: two schedulers
        running the same executor against shared infrastructure (e.g. the same Celery broker) each get
        their own row, so one scheduler's healthy report can never paper over another's failing one.
        A restarted scheduler gets a fresh row for the same reason its own Job row is fresh -- a new
        id -- instead of quietly taking over a row left behind by its previous instance.

        Inserted directly rather than through ``Job(...)``: that constructor fires the ``on_starting``
        listener hook, meant for "a component is starting", but the scheduler is already running and
        nothing here ever fires the matching ``before_stopping``. A plain insert sidesteps that, the
        same way the Execution API's job-registration endpoint does for Jobs it creates on another
        component's behalf.
        """
        job = self._open_executor_job(executor_key, session=session)
        if job is None:
            now = timezone.utcnow()
            inserted = session.execute(
                insert(Job).values(
                    job_type=EXECUTOR_JOB_TYPE,
                    executor_class=executor_key,
                    owner_job_id=self.job.id,
                    health_check_result=HealthCheckResult.UNKNOWN,
                    state=JobState.RUNNING,
                    start_date=now,
                    latest_heartbeat=now,
                    hostname=get_hostname(),
                    unixname=getuser(),
                )
            )
            job_id = cast("CursorResult", inserted).inserted_primary_key[0]  # type: ignore[index]
            if team_name:
                session.add(JobTeam(job_id=job_id, team_name=team_name))
            session.flush()
            job = session.get(Job, job_id)
            if TYPE_CHECKING:
                assert job is not None
        job.state = JobState.RUNNING
        return job

    @provide_session
    def _record_executor_health_result(
        self,
        executor_key: str,
        result: HealthCheckResult,
        *,
        session: Session = NEW_SESSION,
    ) -> None:
        """
        Record the outcome of an executor's health check on this scheduler's open row.

        Never creates a row -- only ``_get_or_create_executor_job``, on the main thread, does that.
        With no open row the result is dropped; the next heartbeat tick creates a fresh row for the
        next check to update.
        """
        job = self._open_executor_job(executor_key, session=session)
        if job is not None:
            job.health_check_result = result

    def _get_current_dag(self, dag_id: str, session: Session) -> SerializedDAG | None:
        try:
            serdag = SerializedDagModel.get(dag_id=dag_id, session=session)
            if not serdag:
                return None
            serdag.load_op_links = False
            dag = serdag.dag

            # Vivify lazily loaded things now
            _ = dag.timetable
            for task in dag.tasks:
                _ = task.weight_rule

            return dag
        except Exception:
            self.log.exception("Failed to deserialize DAG '%s'", dag_id)
            return None

    def register_signals(self) -> ExitStack:
        """Register signals that stop child processes."""
        resetter = ExitStack()
        prev_int = signal.signal(signal.SIGINT, self._exit_gracefully)
        prev_term = signal.signal(signal.SIGTERM, self._exit_gracefully)
        prev_usr2 = signal.signal(signal.SIGUSR2, self._debug_dump)

        resetter.callback(signal.signal, signal.SIGINT, prev_int)
        resetter.callback(signal.signal, signal.SIGTERM, prev_term)
        resetter.callback(signal.signal, signal.SIGUSR2, prev_usr2)

        if self._enable_tracemalloc:
            prev = signal.signal(signal.SIGUSR1, self._log_memory_usage)
            resetter.callback(signal.signal, signal.SIGUSR1, prev)

        return resetter

    def _get_team_names_for_dag_ids(
        self, dag_ids: Collection[str], session: Session
    ) -> dict[str, str | None]:
        """
        Resolve team names for DAG IDs via the DAG > Bundle > Team relationship.

        Results are cached for the current scheduler loop iteration. The cache is cleared
        at the start of each loop so all injection points within one heartbeat share
        a single query, but changes are picked up on the next iteration.

        :param dag_ids: Collection of DAG IDs to resolve team names for
        :param session: Database session for queries
        :return: Dictionary mapping dag_id -> team_name (None if no team found)
        """
        if not dag_ids:
            return {}

        missing = [dag_id for dag_id in dag_ids if dag_id not in self._dag_id_to_team_name]
        if missing:
            try:
                # Query all team names for the given DAG IDs in a single query
                query_results = session.execute(
                    select(DagModel.dag_id, Team.name)
                    .join(DagBundleModel.teams)  # Join Team to DagBundleModel via association table
                    .join(
                        DagModel, DagModel.bundle_name == DagBundleModel.name
                    )  # Join DagBundleModel to DagModel
                    .where(DagModel.dag_id.in_(missing))
                ).all()

                # Create mapping from results
                queried = {dag_id: team_name for dag_id, team_name in query_results}

                # Cache all results, including None for dag_ids with no team
                for dag_id in missing:
                    self._dag_id_to_team_name[dag_id] = queried.get(dag_id)
                    self.log.debug("Cached team names for %d new dag_ids", len(missing))

            except Exception:
                # Log the error, explicitly don't fail the scheduling loop
                self.log.exception("Failed to resolve team names for DAG IDs: %s", missing)
                # Return dict with all None values to ensure graceful degradation
                return {}

        # Ensure all requested dag_ids are in the result (with None for those not found)
        return {dag_id: self._dag_id_to_team_name.get(dag_id) for dag_id in dag_ids}

    def _stamp_team_names(self, dag_runs: Collection[DagRun], session: Session) -> None:
        """
        Stamp ``_team_name`` on each DagRun.

        Team names are resolved via ``_get_team_names_for_dag_ids``, which caches results in
        ``self._dag_id_to_team_name`` for the duration of the current scheduler loop.  In
        practice this means the first call per loop issues one batched query; subsequent calls
        for the same dag_ids are pure dict reads with no DB round-trip.
        """
        if not self._multi_team:
            return
        if not dag_runs:
            return
        team_map = self._get_team_names_for_dag_ids({dr.dag_id for dr in dag_runs}, session)
        for dr in dag_runs:
            if team := team_map.get(dr.dag_id):
                dr._team_name = team

    def _get_workload_team_name(self, workload: SchedulerWorkload, session: Session) -> str | None:
        """
        Resolve team name for a workload using the DAG > Bundle > Team relationship chain.

        Workload > DagModel (via dag_id) > DagBundleModel (via bundle_name) > Team

        :param workload: The Workload to resolve team name for
        :param session: Database session for queries
        :return: Team name if found or None
        """
        # Use the batch query function with a single DAG ID
        if dag_id := workload.get_dag_id():
            dag_id_to_team_name = self._get_team_names_for_dag_ids([dag_id], session)
            team_name = dag_id_to_team_name.get(dag_id)
        else:
            team_name = None  # mypy didn't like the implicit defaulting to None

        if team_name:
            self.log.debug(
                "Resolved team name '%s' for task or callback %s (dag_id=%s)",
                team_name,
                workload,
                dag_id,
            )
        else:
            self.log.debug(
                "No team found for task or callback %s (dag_id=%s) - DAG may not have bundle or team association",
                workload,
                dag_id,
            )

        return team_name

    def _exit_gracefully(self, signum: int, frame: FrameType | None) -> None:
        """Clean up processor_agent to avoid leaving orphan processes."""
        if not _is_parent_process():
            # Only the parent process should perform the cleanup.
            return

        if self._enable_tracemalloc:
            import tracemalloc

            tracemalloc.stop()

        self.log.info("Exiting gracefully upon receiving signal %s", signum)
        sys.exit(os.EX_OK)

    def _log_memory_usage(self, signum: int, frame: FrameType | None) -> None:
        import tracemalloc

        snapshot = tracemalloc.take_snapshot()
        top_stats = snapshot.statistics("lineno")
        n = 10
        self.log.error(
            "scheduler memory usage:\n Top %d\n %s",
            n,
            "\n\t".join(map(str, top_stats[:n])),
        )

    def _debug_dump(self, signum: int, frame: FrameType | None) -> None:
        import threading
        from traceback import extract_stack

        if not _is_parent_process():
            # Only the parent process should perform the debug dump.
            return

        try:
            sig_name = signal.Signals(signum).name
        except Exception:
            sig_name = str(signum)

        self.log.info("%s\n%s received, printing debug\n%s", "-" * 80, sig_name, "-" * 80)

        for executor in self.executors:
            self.log.info("Debug dump for the executor %s", executor)
            executor.debug_dump()
            self.log.info("-" * 80)

        id2name = {th.ident: th.name for th in threading.enumerate()}
        for threadId, stack in sys._current_frames().items():
            self.log.info("Stack Trace for Scheduler Job Runner on thread: %s", id2name[threadId])
            callstack = extract_stack(f=stack, limit=10)
            self.log.info("\n\t".join(map(repr, callstack)))
            self.log.info("-" * 80)

    def _task_concurrency_allows_execution(
        self,
        *,
        task_instance: TI,
        concurrency_map: ConcurrencyMap,
        session: Session,
        starved_dag_runs: set[tuple[str, str]],
        starved_tasks: set[tuple[str, str]],
        starved_tasks_task_dagrun_concurrency: set[tuple[str, str, str]],
    ) -> bool:
        """Evaluate task-level concurrency constraints for a task instance."""
        dag_id = task_instance.dag_id
        task_id = task_instance.task_id
        run_id = task_instance.run_id

        if (dag_id, run_id) in starved_dag_runs:
            return False

        try:
            serialized_dag = self.scheduler_dag_bag.get_dag_for_run(
                dag_run=task_instance.dag_run,
                session=session,
            )
        except DBAPIError:
            raise
        except Exception:
            self.log.exception("Failed to load Dag %s for run %s, skipping it", dag_id, run_id)
            starved_dag_runs.add((dag_id, run_id))
            return False

        # If the DAG is missing, fail all scheduled TIs for this DAG.
        if not serialized_dag:
            self.log.error(
                "DAG '%s' for task instance %s not found in serialized_dag table",
                dag_id,
                task_instance,
            )

            session.execute(
                update(TI)
                .where(TI.dag_id == dag_id, TI.state == TaskInstanceState.SCHEDULED)
                .values(state=TaskInstanceState.FAILED)
                .execution_options(synchronize_session="fetch")
            )

            return False

        if not serialized_dag.has_task(task_id):
            return True

        task = serialized_dag.get_task(task_id)

        task_concurrency_limit = task.max_active_tis_per_dag
        task_dagrun_concurrency_limit = task.max_active_tis_per_dagrun
        if task_concurrency_limit is None and task_dagrun_concurrency_limit is None:
            return True

        current_task_concurrency, current_task_dagrun_concurrency = concurrency_map.get_task_counts(
            dag_id, task_id, run_id, session=session
        )

        if task_concurrency_limit is not None:
            if current_task_concurrency >= task_concurrency_limit:
                self.log.info(
                    "Not executing %s since the task concurrency for this task has been reached.",
                    task_instance,
                )

                starved_tasks.add((dag_id, task_id))
                return False

        if task_dagrun_concurrency_limit is not None:
            if current_task_dagrun_concurrency >= task_dagrun_concurrency_limit:
                self.log.info(
                    "Not executing %s since the task concurrency per DAG run for this task has been reached.",
                    task_instance,
                )

                starved_tasks_task_dagrun_concurrency.add((dag_id, run_id, task_id))

                return False

        return True

    def _acquire_pool_capacity(
        self, max_tis: int, *, session: Session
    ) -> tuple[dict[str, PoolStats], int, set[str]]:
        """
        Acquire the scheduler critical-section lock and read current pool utilisation.

        On PostgreSQL a transactional advisory lock is taken first so that only one
        scheduler at a time enters the critical section; pool rows are then locked via
        ``SELECT … FOR UPDATE`` (or ``NOWAIT`` where supported).

        Returns a ``(pools, effective_max_tis, starved_pools)`` tuple.  ``effective_max_tis``
        is zero when all pools are already full; callers should short-circuit in that case.
        """
        from airflow.models.pool import Pool
        from airflow.utils.db import DBLocks

        if get_dialect_name(session) == "postgresql":
            # Optimization: to avoid littering the DB errors of "ERROR: canceling statement due to lock
            # timeout", try to take out a transactional advisory lock (unlocks automatically on
            # COMMIT/ROLLBACK)
            lock_acquired = session.execute(
                text("SELECT pg_try_advisory_xact_lock(:id)").bindparams(
                    id=DBLocks.SCHEDULER_CRITICAL_SECTION.value
                )
            ).scalar()
            if lock_acquired is None:
                lock_acquired = False
            if not lock_acquired:
                # Throw an error like the one that would happen with NOWAIT
                raise OperationalError(
                    "Failed to acquire advisory lock", params=None, orig=RuntimeError("55P03")
                )

        # Get the pool settings. We get a lock on the pool rows, treating this as a "critical section"
        # Throws an exception if lock cannot be obtained, rather than blocking
        pools = Pool.slots_stats(lock_rows=True, include_scheduled=False, session=session)

        # If the pools are full, there is no point doing anything!
        # If _somehow_ the pool is overfull, don't let the limit go negative - it breaks SQL
        pool_slots_free = sum(max(0, pool["open"]) for pool in pools.values())

        if pool_slots_free == 0:
            self.log.debug("All pools are full!")
            return pools, 0, set()

        effective_max_tis = int(min(max_tis, pool_slots_free))
        starved_pools = {pool_name for pool_name, stats in pools.items() if stats["open"] <= 0}
        return pools, effective_max_tis, starved_pools

    def _select_task_instances_to_queue(
        self,
        max_tis: int,
        pools: dict[str, PoolStats],
        starved_pools: set[str],
        *,
        session: Session,
    ) -> list[TI]:
        """
        Select SCHEDULED TIs that can run given pool and concurrency constraints, and mark them QUEUED.

        ``pools`` and ``starved_pools`` must come from a prior ``_acquire_pool_capacity`` call (or an
        equivalent pre-built dict in tests).  The pool stats are updated in-place as slots are
        virtually allocated to each selected TI.

        :param max_tis: Upper bound on TIs to select this cycle.
        :param pools: Current pool utilisation as returned by ``Pool.slots_stats``.
        :param starved_pools: Pools that are already at capacity; TIs in these pools are skipped.
        :param session: SQLAlchemy session (must remain open until the caller commits).
        :return: TIs that were moved to QUEUED state.
        """
        from airflow.models.pool import Pool

        executable_tis: list[TI] = []

        pool_to_team_name: dict[str, str | None] = {}
        if self._multi_team:
            pool_to_team_name = Pool.get_name_to_team_name_mapping(list(pools.keys()), session=session)

        concurrency_map = ConcurrencyMap()
        concurrency_map.load(session=session)

        executor_slots_available: dict[ExecutorName, int] = {}
        for executor in self.executors:
            if TYPE_CHECKING:
                # All executors should have a name if they are initted from the executor_loader.
                # But we need to check for None to make mypy happy.
                assert executor.name
            executor_slots_available[executor.name] = executor.slots_available

        # Number of tasks that cannot be scheduled because of no open slot in pool
        num_starving_tasks_total = 0

        # Dag runs and tasks that can't be queued because of concurrency limits
        starved_dag_runs: set[tuple[str, str]] = set()
        starved_tasks: set[tuple[str, str]] = set()
        starved_tasks_task_dagrun_concurrency: set[tuple[str, str, str]] = set()

        pool_num_starving_tasks: dict[str, int] = Counter()
        num_refill_queries = 0

        for loop_count in itertools.count(start=1):
            num_starved_pools = len(starved_pools)
            num_starved_dag_runs = len(starved_dag_runs)
            num_starved_tasks = len(starved_tasks)
            num_starved_tasks_task_dagrun_concurrency = len(starved_tasks_task_dagrun_concurrency)

            query = self._build_schedulable_tis_query(
                starved_pools,
                starved_dag_runs,
                starved_tasks,
                starved_tasks_task_dagrun_concurrency,
                max_tis,
                excluded_ti_ids=[ti.id for ti in executable_tis],
            )

            timer = stats.timer("scheduler.critical_section_query_duration")
            timer.start()

            try:
                # The ranking subquery reads the statement's snapshot, but a locking read returns the latest
                # version of the rows it locks, which can have left SCHEDULED since. The state is read as a
                # column so that the check sees the locked row whatever TIs the session already holds. It is
                # not checked in the outer WHERE: when the statistics show no SCHEDULED rows, PostgreSQL
                # then joins through the ti_state index instead of the primary key.
                locked_query = with_row_locks(
                    query.add_columns(TI.state), of=TI, session=session, skip_locked=True
                )
                locked_rows = session.execute(locked_query).all()
                task_instances_to_examine = [
                    ti for ti, state in locked_rows if state == TaskInstanceState.SCHEDULED
                ]

                if skipped := len(locked_rows) - len(task_instances_to_examine):
                    self.log.debug(
                        "Skipped locked task instances that are no longer SCHEDULED", count=skipped
                    )

                if self.log.isEnabledFor(logging.DEBUG):
                    self.log.debug("Length of the tis to examine is %d", len(task_instances_to_examine))
                    self.log.debug(
                        "TaskInstance selection is: %s",
                        dict(Counter(ti.dag_id for ti in task_instances_to_examine)),
                    )

                timer.stop(send=True)
            except OperationalError as e:
                timer.stop(send=False)
                raise e

            # TODO[HA]: This was wrong before anyway, as it only looked at a sub-set of dags, not everything.
            # stats.gauge('scheduler.tasks.pending', len(task_instances_to_examine))

            if not task_instances_to_examine:
                self.log.debug("No tasks to consider for execution.")
                break

            self.log.info("%s tasks up for execution", len(task_instances_to_examine))
            if self.log.isEnabledFor(logging.DEBUG):
                self.log.debug(
                    "Tasks up for execution:\n%s", "\n".join(f"\t{x!r}" for x in task_instances_to_examine)
                )

            dag_id_to_team_name: dict[str, str | None] = {}
            if self._multi_team:
                # Batch query to resolve team names for all DAG IDs to optimize performance
                # Instead of individual queries in _try_to_load_executor(), resolve all team names upfront
                unique_dag_ids = {ti.dag_id for ti in task_instances_to_examine}
                dag_id_to_team_name = self._get_team_names_for_dag_ids(unique_dag_ids, session)
                self.log.debug(
                    "Batch resolved team names for %d unique DAG IDs in scheduling loop: %s",
                    len(unique_dag_ids),
                    list(unique_dag_ids),
                )
                for ti in task_instances_to_examine:
                    # Team lives on the Bundle, not the TI/DagRun schema, so resolve it at scheduling
                    # time and stash it on the dag run, where stats_tags reads it for metric tagging.
                    if team := dag_id_to_team_name.get(ti.dag_id):
                        ti.dag_run._team_name = team

            # One query for the Dags of this batch instead of one per Dag from ``get_task_counts``.
            concurrency_map.load_task_counts(
                {ti.dag_id for ti in task_instances_to_examine if ti.dag_model.has_task_concurrency_limits},
                session=session,
            )

            for task_instance in task_instances_to_examine:
                pool_name = task_instance.pool

                pool_stats = pools.get(pool_name)
                if not pool_stats:
                    self.log.warning("Tasks using non-existent pool '%s' will not be scheduled", pool_name)
                    starved_pools.add(pool_name)
                    continue

                if pool_team := pool_to_team_name.get(pool_name):
                    dag_team = dag_id_to_team_name.get(task_instance.dag_id)
                    if dag_team != pool_team:
                        self.log.debug(
                            "Not executing %s. Pool '%s' is assigned to team '%s' "
                            "but task's DAG belongs to team '%s'",
                            task_instance,
                            pool_name,
                            pool_team,
                            dag_team,
                        )
                        starved_tasks.add((task_instance.dag_id, task_instance.task_id))
                        continue

                # Make sure to emit metrics if pool has no starving tasks
                pool_num_starving_tasks.setdefault(pool_name, 0)

                pool_total = pool_stats["total"]
                open_slots = pool_stats["open"]

                if open_slots <= 0:
                    self.log.info(
                        "Not scheduling since there are %s open slots in pool %s", open_slots, pool_name
                    )
                    # Can't schedule any more since there are no more open slots.
                    pool_num_starving_tasks[pool_name] += 1
                    num_starving_tasks_total += 1
                    starved_pools.add(pool_name)
                    continue

                if task_instance.pool_slots > pool_total:
                    self.log.warning(
                        "Not executing %s. Requested pool slots (%s) are greater than "
                        "total pool slots: '%s' for pool: %s.",
                        task_instance,
                        task_instance.pool_slots,
                        pool_total,
                        pool_name,
                    )

                    pool_num_starving_tasks[pool_name] += 1
                    num_starving_tasks_total += 1
                    starved_tasks.add((task_instance.dag_id, task_instance.task_id))
                    continue

                if task_instance.pool_slots > open_slots:
                    self.log.info(
                        "Not executing %s since it requires %s slots "
                        "but there are %s open slots in the pool %s.",
                        task_instance,
                        task_instance.pool_slots,
                        open_slots,
                        pool_name,
                    )
                    pool_num_starving_tasks[pool_name] += 1
                    num_starving_tasks_total += 1
                    starved_tasks.add((task_instance.dag_id, task_instance.task_id))
                    # Though we can execute tasks with lower priority if there's enough room
                    continue

                # Check to make sure that the task max_active_tasks of the DAG hasn't been
                # reached.
                dag_id = task_instance.dag_id
                dag_run_key = (dag_id, task_instance.run_id)
                current_active_tasks_per_dag_run = concurrency_map.dag_run_active_tasks_map[dag_run_key]
                dag_max_active_tasks = task_instance.dag_model.max_active_tasks
                self.log.debug(
                    "Dag run %s of Dag %s has %s/%s running and queued tasks",
                    task_instance.run_id,
                    dag_id,
                    current_active_tasks_per_dag_run,
                    dag_max_active_tasks,
                )
                if current_active_tasks_per_dag_run >= dag_max_active_tasks:
                    self.log.info(
                        "Not executing %s since its Dag run has reached "
                        "the Dag's max_active_tasks limit of %s",
                        task_instance,
                        dag_max_active_tasks,
                    )
                    starved_dag_runs.add(dag_run_key)
                    continue

                # Many DAGs do not define task concurrency limits, so avoid
                # loading the serialized DAG unless required.
                if task_instance.dag_model.has_task_concurrency_limits and not (
                    self._task_concurrency_allows_execution(
                        task_instance=task_instance,
                        concurrency_map=concurrency_map,
                        session=session,
                        starved_dag_runs=starved_dag_runs,
                        starved_tasks=starved_tasks,
                        starved_tasks_task_dagrun_concurrency=(starved_tasks_task_dagrun_concurrency),
                    )
                ):
                    continue

                if executor_obj := self._try_to_load_executor(
                    task_instance, session, team_name=dag_id_to_team_name.get(task_instance.dag_id, NOTSET)
                ):
                    if TYPE_CHECKING:
                        # All executors should have a name if they are initted from the executor_loader.
                        # But we need to check for None to make mypy happy.
                        assert executor_obj.name

                    if executor_slots_available[executor_obj.name] <= 0:
                        self.log.debug(
                            "Not scheduling %s since its executor %s does not currently have any more "
                            "available slots",
                            task_instance.task_id,
                            executor_obj.name,
                        )
                        starved_tasks.add((task_instance.dag_id, task_instance.task_id))
                        continue
                    executor_slots_available[executor_obj.name] -= 1
                else:
                    # This is a defensive guard for if we happen to have a task who's executor cannot be
                    # found. The check in the dag parser should make this not realistically possible but the
                    # loader can fail if some direct DB modification has happened or another as yet unknown
                    # edge case. _try_to_load_executor will log an error message explaining the executor
                    # cannot be found.
                    starved_tasks.add((task_instance.dag_id, task_instance.task_id))
                    continue

                executable_tis.append(task_instance)
                open_slots -= task_instance.pool_slots
                concurrency_map.add_selected_task_instance(task_instance)

                pool_stats["open"] = open_slots

                if len(executable_tis) >= max_tis:
                    break

            # Check this to avoid accidental infinite loops
            found_new_filters = (
                len(starved_pools) > num_starved_pools
                or len(starved_dag_runs) > num_starved_dag_runs
                or len(starved_tasks) > num_starved_tasks
                or len(starved_tasks_task_dagrun_concurrency) > num_starved_tasks_task_dagrun_concurrency
            )

            if len(executable_tis) >= max_tis or not found_new_filters:
                break

            if executable_tis:
                if num_refill_queries >= MAX_TI_REFILL_QUERIES_PER_LOOP:
                    self.log.debug(
                        "Selected %s of %s task instances; reached the limit of %s refill queries.",
                        len(executable_tis),
                        max_tis,
                        MAX_TI_REFILL_QUERIES_PER_LOOP,
                    )
                    stats.incr("scheduler.critical_section_refill_limit_reached")
                    break
                num_refill_queries += 1

            self.log.info(
                "Selected %s of %s task instances after iteration %s; "
                "retrying after excluding known blocked candidates.",
                len(executable_tis),
                max_tis,
                loop_count,
            )

        starving_pool_team_mapping = (
            Pool.get_name_to_team_name_mapping(list(pool_num_starving_tasks.keys()), session=session)
            if self._multi_team and pool_num_starving_tasks
            else {}
        )
        for pool_name, num_starving_tasks in pool_num_starving_tasks.items():
            starving_tags: dict[str, str] = {"pool_name": normalize_pool_name_for_stats(pool_name)}
            if team := starving_pool_team_mapping.get(pool_name):
                starving_tags["team_name"] = team
            stats.gauge("pool.starving_tasks", num_starving_tasks, tags=starving_tags)

        stats.gauge("scheduler.tasks.starving", num_starving_tasks_total)
        stats.gauge("scheduler.tasks.executable", len(executable_tis))

        return self._mark_task_instances_queued(executable_tis, session=session)

    def _build_schedulable_tis_query(
        self,
        starved_pools: set[str],
        starved_dag_runs: set[tuple[str, str]],
        starved_tasks: set[tuple[str, str]],
        starved_tasks_task_dagrun_concurrency: set[tuple[str, str, str]],
        max_tis: int,
        *,
        excluded_ti_ids: Collection[UUID] = (),
    ) -> Select[TI]:
        """
        Build a query that fetches SCHEDULED TIs eligible for execution this cycle.

        Applies current starvation exclusions so that saturated pools, Dag runs, or tasks
        don't re-appear in the candidate set.  Row-number windowing enforces
        ``max_active_tasks`` per DagRun.  The returned query is ready to be wrapped
        with ``with_row_locks`` and executed by the caller; no session is required here.
        It keeps at most ``CANDIDATE_BATCHES * max_tis`` candidates, so with the caller's ``SKIP LOCKED``
        it can return fewer than ``max_tis`` rows while other transactions hold candidates locked.

        The per-Dag-run count of running and queued task instances comes from
        ``_select_current_dr_task_concurrency``, the definition ``ConcurrencyMap.load`` also uses,
        evaluated here as a subquery of this query.
        """
        dr_task_concurrency_subquery = _select_current_dr_task_concurrency().subquery()

        query = (
            select(TI.id)
            .with_hint(TI, "USE INDEX (ti_state)", dialect_name="mysql")
            .join(TI.dag_run)
            .where(DR.state == DagRunState.RUNNING)
            .join(TI.dag_model)
            .where(~DM.is_paused)
            .where(TI.state == TaskInstanceState.SCHEDULED)
            .where(DM.bundle_name.is_not(None))
            .join(
                dr_task_concurrency_subquery,
                and_(
                    TI.dag_id == dr_task_concurrency_subquery.c.dag_id,
                    TI.run_id == dr_task_concurrency_subquery.c.run_id,
                ),
                isouter=True,
            )
            .where(func.coalesce(dr_task_concurrency_subquery.c.task_per_dr_count, 0) < DM.max_active_tasks)
        )

        # Starvation filters should be applied before computing the row_num based on the
        # max_active_tasks limit. That way, starved Dag runs and tasks that shouldn't run,
        # won't occupy a slot.
        if starved_pools:
            query = query.where(TI.pool.not_in(starved_pools))

        if starved_dag_runs:
            query = query.where(tuple_(TI.dag_id, TI.run_id).not_in(starved_dag_runs))

        if starved_tasks:
            query = query.where(tuple_(TI.dag_id, TI.task_id).not_in(starved_tasks))

        if starved_tasks_task_dagrun_concurrency:
            query = query.where(
                tuple_(TI.dag_id, TI.run_id, TI.task_id).not_in(starved_tasks_task_dagrun_concurrency)
            )

        if excluded_ti_ids:
            # Selected TIs stay SCHEDULED in the database until the selection loop marks them QUEUED.
            query = query.where(TI.id.not_in(excluded_ti_ids))

        # Create a subquery with row numbers partitioned by dag_id and run_id.
        # Different dags can have the same run_id but
        # the dag_id combined with the run_id uniquely identify a run.
        ranked_query = (
            query.add_columns(
                func.row_number()
                .over(
                    partition_by=[TI.dag_id, TI.run_id],
                    order_by=[-TI.priority_weight, DR.logical_date, TI.region_index],
                )
                .label("row_num"),
                DM.max_active_tasks.label("dr_max_active_tasks"),
                # Create columns for the order_by checks here for sqlite.
                TI.priority_weight.label("priority_weight_for_ordering"),
                DR.logical_date.label("logical_date_for_ordering"),
                TI.region_index.label("region_index_for_ordering"),
            )
        ).subquery()

        # Select only rows where row_number <= max_active_tasks. Keep only ids and ordering columns, and
        # only CANDIDATE_BATCHES batches of them, before joining back to task_instance: ranking full rows
        # would sort the full row of every waiting task instance.
        candidates_query = (
            select(
                ranked_query.c.id,
                ranked_query.c.priority_weight_for_ordering,
                ranked_query.c.logical_date_for_ordering,
                ranked_query.c.region_index_for_ordering,
            )
            .where(
                ranked_query.c.row_num <= ranked_query.c.dr_max_active_tasks,
                # A Dag run has at most max_tis rows in the result, so this per-Dag-run cap only matters
                # when candidates are locked (see CANDIDATE_BATCHES).
                ranked_query.c.row_num <= max_tis * CANDIDATE_BATCHES // 2,
            )
            .order_by(
                -ranked_query.c.priority_weight_for_ordering,
                ranked_query.c.logical_date_for_ordering,
                ranked_query.c.region_index_for_ordering,
            )
            .limit(max_tis * CANDIDATE_BATCHES)
            .subquery("candidates")
        )

        return (
            # A join rather than TI.id.in_(candidates): MySQL rejects LIMIT in IN subqueries (error 1235).
            select(TI)
            .select_from(candidates_query)
            .join(
                TI,
                TI.id == candidates_query.c.id,
            )
            # Add the order_by columns from the candidates subquery for sqlite.
            .order_by(
                -candidates_query.c.priority_weight_for_ordering,
                candidates_query.c.logical_date_for_ordering,
                candidates_query.c.region_index_for_ordering,
            )
            .options(selectinload(TI.dag_model))
            # Eager-load the run's pinned DagVersion (dag_run.created_dag_version): TIs become
            # transient (via make_transient) before ExecuteTask.make() reads
            # ti.dag_run.created_dag_version.version_data to ship the bundle manifest matching
            # the run's pinned bundle_version. Lazy loads on transient objects silently return
            # None instead of raising DetachedInstanceError. Scope the SELECT to version_data and
            # bundle_version, the columns ExecuteTask.make() reads (the PK is auto-included), to
            # avoid a lazy load after the commit, which fails once the Dag is deleted.
            .options(
                joinedload(TI.dag_run)
                .selectinload(DagRun.created_dag_version)
                .load_only(DagVersion.version_data, DagVersion.bundle_version)
            )
            .limit(max_tis)
        )

    def _build_pre_assigning_executor_filter(self) -> ColumnElement[bool]:
        """Match the task instances routed to an executor that sets ``pre_assigns_external_executor_id``."""
        pre_assign_executors = {e for e in self.executors if e.pre_assigns_external_executor_id}
        if not pre_assign_executors:
            return expression.false()
        if pre_assign_executors == set(self.executors):
            return expression.true()
        opt_in_names: set[str] = set()
        for exc in pre_assign_executors:
            if exc.name:
                if exc.name.alias:
                    opt_in_names.add(exc.name.alias)
                opt_in_names.add(exc.name.module_path)
        conditions = []
        if opt_in_names:
            conditions.append(TI.executor.in_(opt_in_names))
        if self.executor in pre_assign_executors:
            conditions.append(TI.executor.is_(None))
        return or_(*conditions) if conditions else expression.false()

    def _mark_task_instances_queued(self, executable_tis: list[TI], *, session: Session) -> list[TI]:
        """
        Bulk-update ``executable_tis`` to QUEUED state and detach them from the session.

        Handles ``external_executor_id`` pre-assignment for executors that opt in via
        ``pre_assigns_external_executor_id``, using a CASE expression in mixed-executor
        deployments.  UUIDs are read back via RETURNING on PostgreSQL and a follow-up
        SELECT on other databases.

        After this call the TIs are transient (detached from the ORM session) and carry
        their final ``external_executor_id`` values in memory.

        :return: ``executable_tis`` (same list, post-transient) or ``[]`` if the filter
            could not be built (should not happen in practice).
        """
        if executable_tis:
            task_instance_str = "\n".join(
                f"\t{x!r} (id={x.id}, try_number={x.try_number})" for x in executable_tis
            )
            self.log.info(
                "Setting the following tasks to queued state (scheduler job_id=%s):\n%s",
                self.job.id,
                task_instance_str,
            )

            # set TIs to queued state
            filter_for_tis = TI.filter_for_tis(executable_tis)
            if filter_for_tis is None:
                return []

            queued_values: dict[str, Any] = {
                "state": TaskInstanceState.QUEUED,
                "queued_dttm": timezone.utcnow(),
                "queued_by_job_id": self.job.id,
            }

            # Pre-assign external_executor_id atomically with the QUEUED state so it
            # survives a scheduler crash. Only done when an executor opts in via
            # pre_assigns_external_executor_id (e.g. CeleryExecutor uses it as the
            # Celery task_id passed to apply_async). In mixed-executor deployments,
            # a CASE expression limits the UUID to TIs targeting an opt-in executor.
            pre_assigning = any(e.pre_assigns_external_executor_id for e in self.executors)
            if pre_assigning:
                queued_values["external_executor_id"] = case(
                    (self._build_pre_assigning_executor_filter(), sql_cast(random_db_uuid(), Text)),
                    else_=TI.external_executor_id,
                )

            queued_update = (
                update(TI)
                .where(filter_for_tis)
                .values(**queued_values)
                .execution_options(synchronize_session=False)
            )

            if pre_assigning:
                # Read the DB-generated UUIDs back onto the in-memory objects so the
                # workload DTO carries them through to send_workload_to_executor (the
                # objects are about to be detached by make_transient). Use RETURNING
                # where supported (PostgreSQL); fall back to a SELECT for MySQL and
                # SQLite (RETURNING requires SQLite 3.35+ which isn't guaranteed).
                if get_dialect_name(session) == "postgresql":
                    result = session.execute(queued_update.returning(TI.id, TI.external_executor_id))
                    id_map = {row[0]: row[1] for row in result}
                else:
                    session.execute(queued_update)
                    id_rows = session.execute(
                        select(TI.id, TI.external_executor_id).where(filter_for_tis)
                    ).all()
                    id_map = {row[0]: row[1] for row in id_rows}
                for ti in executable_tis:
                    ti.external_executor_id = id_map.get(ti.id)
            else:
                session.execute(queued_update)

        for ti in executable_tis:
            make_transient(ti)
        return executable_tis

    def _enqueue_task_instances_with_queued_state(
        self, task_instances: list[TI], executor: BaseExecutor, *, session: Session
    ) -> int:
        """
        Enqueue task_instances which should have been set to queued with the executor.

        :param task_instances: TaskInstances to enqueue
        :param executor: The executor to enqueue tasks for
        :param session: The session object
        :return: How many workloads were enqueued.
        """

        def _get_sentry_integration(executor: BaseExecutor) -> str:
            try:
                sentry_integration = executor.sentry_integration
            except AttributeError:
                # Old executor interface hard-codes the supports_sentry flag.
                if getattr(executor, "supports_sentry", False):
                    return "sentry_sdk.integrations.celery.CeleryIntegration"
                return ""
            if not isinstance(sentry_integration, str):
                self.log.warning(
                    "Ignoring invalid sentry_integration on executor",
                    executor=executor,
                    sentry_integration=sentry_integration,
                )
                return ""
            return sentry_integration

        log_tis = [
            ti
            for ti in task_instances
            if ti.dag_version_id and ti.dag_run.state not in State.finished_dr_states
        ]
        log_contexts = prepare_task_log_contexts(
            log_tis,
            session=session,
            dag_bag=self.scheduler_dag_bag,
            filename_template=conf.get("logging", "log_filename_template"),
            skip_missing_regions=True,
        )
        # Nothing locks the batch while its workloads are built. Regions are only deleted with their Dag run
        # (ON DELETE CASCADE), so a missing one means its Dag run was deleted meanwhile: drop all its task
        # instances. Those of a deleted Dag run with no region in the batch are not detected here: their
        # workloads are sent, and the server rejects their start.
        deleted_runs = {(ti.dag_id, ti.run_id) for ti in log_tis if ti.id not in log_contexts}
        if deleted_runs:
            deleted = [ti for ti in task_instances if (ti.dag_id, ti.run_id) in deleted_runs]
            self.log.warning(
                "Not enqueuing %s task instances deleted while their workloads were built", len(deleted)
            )
            self.log.debug("Task instances deleted while their workloads were built: %s", deleted)
            task_instances = [ti for ti in task_instances if (ti.dag_id, ti.run_id) not in deleted_runs]
        # actually enqueue them
        num_enqueued = 0
        for ti in task_instances:
            if ti.dag_run.state in State.finished_dr_states:
                ti.set_state(None, session=session)
                continue
            if not ti.dag_version_id:
                self.log.warning(
                    "TaskInstance %s does not have a dag_version_id set, cannot be enqueued. "
                    "This would get unstuck and dag_version_id updated.",
                    ti,
                )
                continue

            self.log.debug(
                "Queueing workload for TI: %s try_number=%d state=%s scheduler_job_id=%s executor=%s",
                ti,
                ti.try_number,
                ti.state,
                self.job.id,
                executor,
            )
            workload = workloads.ExecuteTask.make(
                ti,
                generator=executor.jwt_generator,
                sentry_integration=_get_sentry_integration(executor),
                log_context=log_contexts[ti.id],
            )
            executor.queue_workload(workload, session=session)
            num_enqueued += 1
        return num_enqueued

    def _critical_section_queue_task_instances(self, *, session: Session) -> list[TI]:
        """
        Pick TaskInstances to run and mark them QUEUED.

        There are two steps:
        1. Pick TIs by priority with the constraint that they are in the expected states
        and that we do not exceed max_active_runs or pool limits.
        2. Change the state for the TIs above atomically.

        HA note: This function is a "critical section" meaning that only a single scheduler process can
        execute this function at the same time. This is achieved by doing
        ``SELECT ... from pool FOR UPDATE``. For DBs that support NOWAIT, a "blocked" scheduler will skip
        this and continue on with other tasks (creating new DAG runs, progressing TIs from None to SCHEDULED
        etc.); DBs that don't support this (such as MariaDB or MySQL 5.x) the other schedulers will wait for
        the lock before continuing.

        The lock is held until the caller commits. Build and enqueue the workloads only after that commit,
        with ``_enqueue_workloads_or_reset``: building a workload signs a JWT for each task
        instance, which with an asymmetric signing key costs up to a few milliseconds each.

        :param session:
        :return: The task instances moved to QUEUED.
        """
        # The user can either request a certain number of tis to schedule per main scheduler loop (default
        # is non-zero). If that value has been set to zero, that means use the value of core.parallelism (or
        # however many free slots are left). core.parallelism represents the max number of running TIs per
        # scheduler. Historically this value was stored in the executor, who's job it was to control/enforce
        # it. However, with multiple executors, any of which can run up to core.parallelism TIs individually,
        # we need to make sure in the scheduler now that we don't schedule more than core.parallelism totally
        # across all executors.
        num_occupied_slots = sum([executor.slots_occupied for executor in self.executors])
        if self.job.max_tis_per_query == 0:
            max_tis = self._parallelism - num_occupied_slots
        else:
            max_tis = min(self.job.max_tis_per_query, self._parallelism - num_occupied_slots)
        if max_tis <= 0:
            self.log.debug("max_tis query size is less than or equal to zero. No query will be performed!")
            return []

        pools, max_tis, starved_pools = self._acquire_pool_capacity(max_tis, session=session)
        if max_tis == 0:
            return []
        return self._select_task_instances_to_queue(max_tis, pools, starved_pools, session=session)

    def _enqueue_workloads(self, queued_tis: list[TI], *, session: Session) -> int:
        """
        Build the workloads of TaskInstances already committed as QUEUED and enqueue them in their executors.

        Emits the batch's ``scheduled_duration`` metrics first: here they do not hold the critical-section lock,
        and ``_enqueue_workloads_or_reset`` resets the batch to SCHEDULED if sending them fails.

        :return: How many workloads were enqueued.
        """
        for ti in queued_tis:
            ti.emit_state_change_metric(TaskInstanceState.QUEUED)
        # Committing the QUEUED state released the row locks the selection took, so another transaction may
        # have changed or deleted some of these task instances since. Building the workloads does not lock
        # them again: it only builds workloads for the ones still queued by this scheduler.
        still_queued_ids = set(
            session.scalars(
                select(TI.id).where(
                    TI.id.in_([ti.id for ti in queued_tis]),
                    TI.state == TaskInstanceState.QUEUED,
                    TI.queued_by_job_id == self.job.id,
                )
            )
        )
        if len(still_queued_ids) < len(queued_tis):
            skipped = [ti for ti in queued_tis if ti.id not in still_queued_ids]
            self.log.info(
                "Not enqueuing %s of %s task instances changed or deleted after they were queued",
                len(skipped),
                len(queued_tis),
            )
            self.log.debug("Task instances changed or deleted after they were queued: %s", skipped)
            queued_tis = [ti for ti in queued_tis if ti.id in still_queued_ids]
        # Sort queued TIs to their respective executor
        executor_to_queued_tis = self._executor_to_workloads(queued_tis, session)
        num_enqueued = 0
        for executor, queued_tis_per_executor in executor_to_queued_tis.items():
            self.log.info(
                "Trying to enqueue tasks: %s for executor: %s",
                queued_tis_per_executor,
                executor,
            )

            num_enqueued += self._enqueue_task_instances_with_queued_state(
                queued_tis_per_executor, executor, session=session
            )
        return num_enqueued

    def _enqueue_workloads_or_reset(
        self, queued_tis: list[TI], *, guard: CommitProhibitorGuard, session: Session
    ) -> int:
        """
        Enqueue the workloads of TaskInstances committed as QUEUED, or reset them to SCHEDULED on failure.

        A failure while building or enqueuing the workloads, or while flushing what the executors wrote,
        resets the batch; a failure of the commit itself does not, since that commit may have succeeded.

        :return: How many were enqueued; 0 when a lock error made it fail. Other errors are re-raised.
        """
        try:
            num_enqueued = self._enqueue_workloads(queued_tis, session=session)
            session.flush()
        except BaseException as e:
            self._reset_batch(queued_tis, error=e, guard=guard, session=session)
            if isinstance(e, OperationalError) and is_lock_not_available_error(error=e):
                return 0
            raise
        guard.commit()
        return num_enqueued

    def _reset_batch(
        self, tis: list[TI], *, error: BaseException, guard: CommitProhibitorGuard, session: Session
    ) -> None:
        """Reset ``tis`` to SCHEDULED after ``error`` and drop the workloads of the ones reset, logging failures."""
        # QUEUED is committed, so the batch would otherwise wait for task_queued_timeout. queue_workload()
        # only buffers: executors send their queues on their next heartbeat, and anything else it writes is
        # in this transaction, so nothing of the batch has run.
        try:
            session.rollback()
            reset_ids = self._reset_task_instances_to_scheduled(tis, session=session)
            guard.commit()
        except Exception:
            # The task instances stay QUEUED by this scheduler, so their workloads are kept and sent as usual.
            self.log.exception(
                "Failed to reset %s task instances to SCHEDULED after failing to enqueue their workloads",
                len(tis),
            )
            with suppress(Exception):
                session.rollback()
            return
        self._discard_unsent_workloads([ti for ti in tis if ti.id in reset_ids])
        self.log.warning(
            "Reset %s of %s task instances to SCHEDULED after failing to enqueue their workloads: %r",
            len(reset_ids),
            len(tis),
            error,
        )

    def _discard_unsent_workloads(self, tis: list[TI]) -> None:
        """Remove the workloads of ``tis`` from the executors' queues, before an executor heartbeat sends them."""
        for executor in self.executors:
            task_queue = executor.executor_queues[workloads.WorkloadType.EXECUTE_TASK]
            for ti in tis:
                task_queue.pop(executor.get_task_key(ti), None)

    def _reset_task_instances_to_scheduled(self, tis: list[TI], *, session: Session) -> set[UUID]:
        """
        Reset TaskInstances this scheduler marked QUEUED to SCHEDULED, unless they changed since.

        Clears what the QUEUED update set, including the ``external_executor_id`` pre-assigned for some
        executors. Rows locked by another transaction are skipped instead of waited for: that transaction
        is changing them, and what it leaves QUEUED is recovered by task_queued_timeout or adoption. This
        needs row-level locking (the default): with ``[scheduler] use_row_level_locking = False``, which
        is only for single-scheduler setups, the ``UPDATE`` can wait on rows another transaction holds.

        :return: The ids of the task instances reset.
        """
        reset_ids = set(
            session.scalars(
                with_row_locks(
                    select(TI.id).where(
                        TI.id.in_([ti.id for ti in tis]),
                        TI.state == TaskInstanceState.QUEUED,
                        TI.queued_by_job_id == self.job.id,
                    ),
                    of=TI,
                    session=session,
                    skip_locked=True,
                )
            )
        )
        if len(reset_ids) < len(tis) and self.log.isEnabledFor(logging.DEBUG):
            self.log.debug(
                "Not resetting task instances changed or locked by another transaction: %s",
                [ti for ti in tis if ti.id not in reset_ids],
            )
        if not reset_ids:
            return reset_ids
        values: dict[str, Any] = {
            "state": TaskInstanceState.SCHEDULED,
            "queued_dttm": None,
            "queued_by_job_id": None,
        }
        if any(e.pre_assigns_external_executor_id for e in self.executors):
            values["external_executor_id"] = case(
                (self._build_pre_assigning_executor_filter(), None), else_=TI.external_executor_id
            )
        session.execute(
            update(TI)
            .where(TI.id.in_(reset_ids))
            .values(**values)
            .execution_options(synchronize_session=False)
        )
        return reset_ids

    def _enqueue_executor_callbacks(self, session: Session) -> None:
        """
        Enqueue ExecutorCallback workloads to executors.

        Similar to _enqueue_task_instances, but for callbacks that need to run on executors.
        Queries for QUEUED ExecutorCallback instances and routes them to the appropriate executor.

        :param session: The database session
        """
        num_occupied_slots = sum(executor.slots_occupied for executor in self.executors)
        max_callbacks = self._parallelism - num_occupied_slots

        if max_callbacks <= 0:
            self.log.debug("No available slots for callbacks; all executors at capacity")
            return

        pending_callbacks = session.scalars(
            select(ExecutorCallback)
            .where(ExecutorCallback.type == CallbackType.EXECUTOR)
            .where(ExecutorCallback.state == CallbackState.PENDING)
            .order_by(ExecutorCallback.priority_weight.desc())
            .limit(max_callbacks)
        ).all()

        if not pending_callbacks:
            return

        # Route callbacks to executors using the generalized routing method
        executor_to_callbacks = self._executor_to_workloads(pending_callbacks, session)

        # Enqueue callbacks for each executor
        for executor, callbacks in executor_to_callbacks.items():
            for callback in callbacks:
                if not isinstance(callback, ExecutorCallback):
                    # Can't happen since we queried ExecutorCallback, but satisfies mypy.
                    continue

                dag_run = callback.get_dag_run(session=session)
                if dag_run is None:
                    callback.state = CallbackState.FAILED
                    context = callback.data.get(DEADLINE_CONTEXT_KEY) or {}
                    run_id = context.get("run_id") or callback.get_dag_run_snapshot().get("dag_run_id")
                    target = f"Dag {callback.get_dag_id()}"
                    if run_id:
                        target += f", run {run_id}"
                    callback.output = f"The original Dag run could not be found ({target})"
                    self.log.warning("Failing callback %s: %s", callback.id, callback.output)
                    continue

                workload = workloads.ExecuteCallback.make(
                    callback=callback,
                    dag_run=dag_run,
                    generator=executor.jwt_generator,
                )

                executor.queue_workload(workload, session=session)
                callback.state = CallbackState.QUEUED
                callback.queued_at = timezone.utcnow()
                callback.queued_by_job_id = self.job.id
                if callback.fetch_method == CallbackFetchMethod.IMPORT_PATH:
                    callback.heartbeat_supported = True
                session.add(callback)

    def _reap_executor_callbacks(self) -> None:
        """Fail running executor callbacks whose worker went silent, and free settled callbacks' slots."""
        now = timezone.utcnow()
        stop_at = time.monotonic() + CALLBACK_REAPER_TIME_BUDGET
        for _ in range(MAX_CALLBACK_REAPER_BATCHES_PER_CALL):
            with create_session() as session:
                batch_size = self._fail_silent_callback_batch(now=now, stop_at=stop_at, session=session)
            if batch_size < EXECUTOR_CALLBACK_REAPER_BATCH_SIZE or time.monotonic() >= stop_at:
                break
        with create_session() as session:
            self._release_settled_callbacks(session=session)

    def _fail_silent_callback_batch(
        self, *, now: datetime, session: Session, stop_at: float = float("inf")
    ) -> int:
        """
        Fail a batch of running executor callbacks whose worker missed its heartbeat or report deadline.

        Any scheduler can fail them: the scheduler whose executor holds the callback frees its slot
        in ``_release_settled_callbacks``. Callbacks still queued are left to
        ``_handle_callbacks_stuck_in_queued``.

        :return: The number of callbacks selected, which is less than a full batch when none remain.
        """
        stmt = (
            select(ExecutorCallback)
            .where(
                ExecutorCallback.state == CallbackState.RUNNING,
                ExecutorCallback.state_deadline <= now,
            )
            .order_by(ExecutorCallback.state_deadline, ExecutorCallback.id)
            .limit(EXECUTOR_CALLBACK_REAPER_BATCH_SIZE)
        )
        callbacks = session.scalars(
            with_row_locks(stmt, session, of=ExecutorCallback, skip_locked=True)
        ).all()
        for index, callback in enumerate(callbacks):
            if index and time.monotonic() >= stop_at:
                return index
            deadline = cast("datetime", callback.state_deadline)
            description = str(callback)
            dag_id = callback.get_dag_id()
            if callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE:
                reason = (
                    f"No worker result by {deadline.isoformat()} "
                    "([callbacks] routed_callback_execution_timeout plus a reporting grace period)"
                )
            else:
                reason = f"No worker heartbeat by {deadline.isoformat()} ([scheduler] task_instance_heartbeat_timeout)"
            updated = cast(
                "CursorResult",
                session.execute(
                    update(Callback)
                    .where(
                        Callback.id == callback.id,
                        Callback.state == CallbackState.RUNNING,
                        # A worker can renew its lease after our read when row locking is disabled.
                        Callback.state_deadline <= now,
                    )
                    .values(state=CallbackState.FAILED, state_deadline=None, output=reason)
                    .execution_options(synchronize_session=False)
                ),
            )
            session.expire(callback)
            if not updated.rowcount:
                continue
            self.log.warning("Failing executor callback %s: %s", description, reason)
            stats.incr(
                "scheduler.executor_callbacks.reaped",
                tags=prune_dict({"team_name": resolve_team_name(dag_id, session=session)}),
            )
        return len(callbacks)

    def _release_settled_callbacks(self, *, session: Session) -> None:
        """
        Free the executor slots this scheduler still holds for callbacks no longer queued or running.

        A callback the reaper failed, on this scheduler or another, gets no executor event when its
        worker is lost, so its executor would otherwise keep its slot for good.
        """
        held: dict[CallbackKey, list[BaseExecutor]] = defaultdict(list)
        for executor in self.executors:
            for key in {
                *executor.running,
                *executor.executor_queues[workloads.WorkloadType.EXECUTE_CALLBACK],
            }:
                if isinstance(key, CallbackKey):
                    held[key].append(executor)
        if not held:
            return

        active = set(
            session.scalars(
                select(Callback.id).where(
                    Callback.id.in_([UUID(key.id) for key in held]),
                    Callback.state.in_((CallbackState.QUEUED, CallbackState.RUNNING)),
                )
            )
        )
        for key, executors in held.items():
            if UUID(key.id) in active:
                continue
            for executor in executors:
                executor.release_callback(key)

    def _route_dag_processor_callbacks(self, *, session: Session) -> None:
        """
        Queue Dag processor callbacks on executors.

        With routing on, callback sinks store Dag processor callbacks as executor callbacks waiting
        SCHEDULED (see ``ExecutorCallback.from_dag_processor_request``). A routed callback is marked
        QUEUED in the transaction that queues it. One that no executor can run is failed with the
        reason, and one that fails to route is tried again in a later loop, up to
        ``MAX_ROUTED_CALLBACK_TRIES``.

        Each scheduler admits callbacks per loop into at most half its free logical slots and half
        each of its executor instances' free slots, rounded down, with at least one when a slot is
        free. This leaves local capacity for tasks when more than one slot is free; it does not
        reserve shared workers or limit callback concurrency across schedulers. Executors send
        callbacks first, and one left waiting in an executor for a slot would age toward
        ``[scheduler] task_queued_timeout``. Callbacks that could be routed but find no free slot wait
        for a later loop, while those no executor can run are failed without waiting for one.
        """
        free_slots = self._parallelism - sum(executor.slots_occupied for executor in self.executors)
        budget = min(self._max_routed_callbacks_per_loop, max(1, free_slots // 2)) if free_slots > 0 else 0
        executor_budgets = {
            executor: max(1, executor.slots_available // 2) if executor.slots_available > 0 else 0
            for executor in self.executors
        }
        now = timezone.utcnow()
        examined: set[UUID] = set()
        if budget > 0:
            # Oldest first, so callbacks are routed in the order they were requested.
            oldest = self._select_waiting_callbacks(session=session)
            lookups = self._read_callback_lookups(
                oldest, can_queue=True, executor_budgets=executor_budgets, session=session
            )
            for callback in oldest:
                examined.add(callback.id)
                if executor := self._settle_waiting_callback(
                    callback,
                    lookups,
                    now=now,
                    can_queue=budget > 0,
                    executor_budgets=executor_budgets,
                    session=session,
                ):
                    budget -= 1
                    executor_budgets[executor] -= 1
            if len(oldest) < self._max_routed_callbacks_per_loop:
                # That was every waiting callback no other scheduler is locking.
                return

        # After a full oldest window, or none for lack of a free slot, the next window is checked too,
        # resuming after the last one checked, so callbacks waiting for a slot don't keep the rest from
        # being routed or failed.
        swept = self._select_waiting_callbacks(
            session=session, after=self._callback_sweep_cursor, exclude=examined
        )
        self._callback_sweep_cursor = (
            swept[-1].id if len(swept) == self._max_routed_callbacks_per_loop else None
        )
        lookups = self._read_callback_lookups(
            swept, can_queue=budget > 0, executor_budgets=executor_budgets, session=session
        )
        for callback in swept:
            if executor := self._settle_waiting_callback(
                callback,
                lookups,
                now=now,
                can_queue=budget > 0,
                executor_budgets=executor_budgets,
                session=session,
            ):
                budget -= 1
                executor_budgets[executor] -= 1

    def _select_waiting_callbacks(
        self, *, session: Session, after: UUID | None = None, exclude: set[UUID] | None = None
    ) -> Sequence[ExecutorCallback]:
        query = (
            select(ExecutorCallback)
            .where(
                ExecutorCallback.type == CallbackType.EXECUTOR,
                ExecutorCallback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE,
                ExecutorCallback.state == CallbackState.SCHEDULED,
            )
            .order_by(ExecutorCallback.id)
            .limit(self._max_routed_callbacks_per_loop)
        )
        if after is not None:
            query = query.where(ExecutorCallback.id > after)
        if exclude:
            query = query.where(ExecutorCallback.id.not_in(exclude))
        return session.scalars(with_row_locks(query, session, of=ExecutorCallback, skip_locked=True)).all()

    def _read_callback_lookups(
        self,
        callbacks: Sequence[ExecutorCallback],
        *,
        can_queue: bool,
        executor_budgets: dict[BaseExecutor, int],
        session: Session,
    ) -> _CallbackLookups:
        """
        Read what ``_get_callback_target`` needs for a window of callbacks, a query per lookup.

        Callbacks waiting for a slot that their executor doesn't have are left out: budgets and free slots
        only shrink while a window is settled, so they won't be looked up in it.
        """
        requests: dict[UUID, CallbackRequest] = {}
        run_ids: set[int] = set()
        run_keys: set[tuple[str, str]] = set()
        started_ti_ids: set[UUID] = set()
        dag_ids: set[str] = set()
        for callback in callbacks:
            waiting_on = self._waiting_callback_executors.get(callback.id)
            if waiting_on is not None and not self._has_free_slot(
                waiting_on, can_queue=can_queue, executor_budgets=executor_budgets
            ):
                continue
            try:
                request = callback.get_callback_request()
            except Exception:
                # ``_settle_waiting_callback`` reads it again and settles it.
                continue
            if request is None:
                continue
            requests[callback.id] = request
            dag_id, run_id, started_ti_id = request.get_routing_info()
            dag_ids.add(dag_id)
            if not callback.has_dag_run_reference:
                run_keys.add((dag_id, run_id))
            elif callback.dag_run_id is not None:
                run_ids.add(callback.dag_run_id)
            if started_ti_id is not None:
                started_ti_ids.add(started_ti_id)

        run_filters = []
        if run_ids:
            run_filters.append(DagRun.id.in_(run_ids))
        if run_keys:
            run_filters.append(tuple_(DagRun.dag_id, DagRun.run_id).in_(run_keys))
        dag_runs = session.scalars(select(DagRun).where(or_(*run_filters))).all() if run_filters else []
        if self._multi_team:
            # Cached for the rest of the loop, where each callback reads its own.
            self._get_team_names_for_dag_ids(dag_ids, session)
        return _CallbackLookups(
            requests=requests,
            dag_runs_by_id={dag_run.id: dag_run for dag_run in dag_runs},
            dag_runs_by_key={(dag_run.dag_id, dag_run.run_id): dag_run for dag_run in dag_runs},
            task_executor_settings=self._get_task_executor_settings(started_ti_ids, session=session),
            # Runs without a version of their own resolve to their Dag's latest; see ``DBDagBag``.
            latest_versions=self._get_latest_dag_versions(
                {
                    dag_run.dag_id
                    for dag_run in dag_runs
                    if not dag_run.bundle_version or not dag_run.created_dag_version_id
                },
                session=session,
            ),
        )

    @staticmethod
    def _has_free_slot(
        executor: BaseExecutor, *, can_queue: bool, executor_budgets: dict[BaseExecutor, int]
    ) -> bool:
        return can_queue and executor_budgets[executor] > 0 and executor.slots_available > 0

    def _settle_waiting_callback(
        self,
        callback: ExecutorCallback,
        lookups: _CallbackLookups,
        *,
        now: datetime,
        can_queue: bool,
        executor_budgets: dict[BaseExecutor, int],
        session: Session,
    ) -> BaseExecutor | None:
        """
        Route a waiting callback, fail it if no executor can run it, or leave it waiting.

        A callback left waiting is only looked up again once its executor has a free slot: waiting costs
        no queries, and the callback is queued by its current Dag run and team.

        :return: The executor it was queued on, or ``None`` if it wasn't queued.
        """

        def has_free_slot(executor: BaseExecutor) -> bool:
            return self._has_free_slot(executor, can_queue=can_queue, executor_budgets=executor_budgets)

        try:
            executor = self._waiting_callback_executors.pop(callback.id, None)
            if executor is not None and not has_free_slot(executor):
                self._waiting_callback_executors[callback.id] = executor
                return None
            with session.begin_nested():
                target = self._get_callback_target(callback, lookups, session=session)
                if has_free_slot(target.executor):
                    self._queue_routed_callback(callback, target, now=now, session=session)
                    return target.executor
            self._waiting_callback_executors[callback.id] = target.executor
        except _UnroutableCallbackError as e:
            self.log.warning("Failing callback %s: %s", callback.id, e)
            callback.state = CallbackState.FAILED
            callback.output = str(e)
        except Exception as e:
            self.log.exception("Failed to route callback %s", callback.id)
            try_number = callback.data.get(TRY_NUMBER_KEY, 1)
            if try_number < MAX_ROUTED_CALLBACK_TRIES:
                callback.data = {**callback.data, TRY_NUMBER_KEY: try_number + 1}
            else:
                callback.state = CallbackState.FAILED
                callback.output = f"Could not be routed in {try_number} tries: {e}"
        return None

    def _get_callback_target(
        self, callback: ExecutorCallback, lookups: _CallbackLookups, *, session: Session
    ) -> _CallbackTarget:
        """
        Return where a waiting Dag processor callback runs.

        :param lookups: What ``_read_callback_lookups`` read for the callback's window.
        :raises _UnroutableCallbackError: If no executor can run it.
        """
        request = lookups.requests.get(callback.id) or callback.get_callback_request()
        if request is None:
            raise _UnroutableCallbackError("It stores no callback request")
        executor_name: str | None = None
        queue: str | None = None
        executor_config: dict | None = None
        dag_id, run_id, started_ti_id = request.get_routing_info()
        if started_ti_id is not None:
            executor_name, queue, executor_config = lookups.task_executor_settings.get(
                started_ti_id, (None, None, None)
            )

        if not callback.has_dag_run_reference:
            dag_run = lookups.dag_runs_by_key.get((dag_id, run_id))
        elif callback.dag_run_id is not None:
            dag_run = lookups.dag_runs_by_id.get(callback.dag_run_id)
        else:
            # The run it was stored for has since been deleted.
            dag_run = None
        if dag_run is None:
            raise _UnroutableCallbackError(
                f"The original Dag run could not be found (Dag {dag_id}, run {run_id})"
            )
        serialized_dag = self.scheduler_dag_bag.get_dag_for_run(
            dag_run, session=session, latest_version_id=lookups.latest_versions.get(dag_run.dag_id)
        )
        if serialized_dag is None or not serialized_dag.relative_fileloc:
            raise _UnroutableCallbackError(f"No serialized Dag found for Dag run {run_id} of {dag_id}")
        # Versioned bundles retain the original file. A live bundle only has its current path.
        dag_rel_path = (
            request.filepath if request.bundle_version is not None else serialized_dag.relative_fileloc
        )
        if get_claiming_importer(str(dag_rel_path), request.bundle_name) is not None:
            raise _UnroutableCallbackError("Callbacks of Lang-SDK Dags are not supported")

        team_name = (
            self._get_team_names_for_dag_ids([dag_id], session).get(dag_id) if self._multi_team else None
        )
        executor = self._resolve_executor(executor_name, team_name)
        if executor is None or not executor.can_route_callbacks:
            raise _UnroutableCallbackError(
                f"No executor {executor_name or 'default'} able to run callbacks is configured for "
                f"Dag {dag_id}"
            )
        return _CallbackTarget(
            request=request,
            executor=executor,
            executor_name=executor_name,
            queue=queue,
            executor_config=executor_config,
            dag_run=dag_run,
            dag_rel_path=Path(dag_rel_path),
        )

    def _queue_routed_callback(
        self, callback: ExecutorCallback, target: _CallbackTarget, *, now: datetime, session: Session
    ) -> None:
        callback.set_dag_run(target.dag_run)
        data = {
            **callback.data,
            "dag_id": target.dag_run.dag_id,
            "dag_run_id": target.dag_run.id,
            EXECUTION_TIMEOUT_KEY: self._routed_callback_execution_timeout,
        }
        if target.executor_name:
            data["executor"] = target.executor_name
        if target.queue:
            data["queue"] = target.queue
        callback.data = data
        callback.state = CallbackState.QUEUED
        # ``_handle_callbacks_stuck_in_queued`` routes it again if it doesn't start in time.
        callback.queued_at = now
        callback.queued_by_job_id = self.job.id
        # Written before the workload is queued: one queued for a row that then failed to save would
        # still reach a worker.
        session.flush()

        request = target.request
        workload = workloads.ExecuteCallback.make(
            callback=callback,
            dag_run=target.dag_run,
            dag_rel_path=target.dag_rel_path,
            generator=target.executor.jwt_generator,
            bundle_info=BundleInfo(
                name=request.bundle_name, version=request.bundle_version, version_data=request.version_data
            ),
            executor_config=target.executor_config,
        )
        target.executor.queue_workload(workload, session=session)
        self.log.info("Routed callback %s to %s", callback, target.executor)

    @classmethod
    def _replace_unstarted_callback(
        cls, callback: ExecutorCallback, reason: str, *, session: Session
    ) -> bool:
        """
        Fail a routed callback that never started, and store a new one waiting to be routed in its place.

        The new callback has its own ID, so the token issued for this one can never start it. After
        ``MAX_ROUTED_CALLBACK_TRIES`` the callback is only failed. The caller expires ``callback``.

        :return: Whether it was still queued and was settled.
        """
        callback_id = callback.id
        try_number = callback.data.get(TRY_NUMBER_KEY, 1)
        # Routing refuses callbacks without a request, so a routed one always has one.
        request = callback.get_callback_request()
        replace = request is not None and try_number < MAX_ROUTED_CALLBACK_TRIES
        output = (
            f"{reason}; routed again as a new callback"
            if replace
            else f"{reason}; not routed again after {try_number} tries"
        )
        # The worker can start the callback through ``/run`` between the caller's read and this write.
        updated = cast(
            "CursorResult",
            session.execute(
                update(Callback)
                .where(
                    Callback.id == callback_id,
                    Callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE,
                    Callback.state == CallbackState.QUEUED,
                )
                .values(state=CallbackState.FAILED, state_deadline=None, output=output)
                .execution_options(synchronize_session=False)
            ),
        )
        if not updated.rowcount:
            return False
        if request is None or not replace:
            cls.logger().warning("Failing routed callback %s: %s", callback_id, output)
            return True
        replacement = ExecutorCallback.from_dag_processor_request(request)
        replacement.dag_run_id = callback.dag_run_id
        replacement.has_dag_run_reference = callback.has_dag_run_reference
        replacement.data[TRY_NUMBER_KEY] = try_number + 1
        session.add(replacement)
        session.flush()
        cls.logger().warning(
            "Replacing routed callback %s, which never started, with %s: %s",
            callback_id,
            replacement.id,
            reason,
        )
        return True

    @staticmethod
    def _hand_back_waiting_callbacks() -> None:
        """
        Hand callbacks stored for routing back to the Dag processor, a committed batch at a time.

        At most ``MAX_ROUTED_CALLBACK_HAND_BACK_BATCHES_PER_CALL`` batches: the next call goes on with
        the rest, so a backlog doesn't keep the scheduler loop from heartbeating.
        """
        for _ in range(MAX_ROUTED_CALLBACK_HAND_BACK_BATCHES_PER_CALL):
            with create_session() as session:
                waiting_ids = session.scalars(
                    select(Callback.id)
                    .where(
                        Callback.type == CallbackType.EXECUTOR,
                        Callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE,
                        Callback.state == CallbackState.SCHEDULED,
                    )
                    .limit(ROUTED_CALLBACK_HAND_BACK_BATCH_SIZE)
                ).all()
                if waiting_ids:
                    session.execute(
                        update(Callback)
                        .where(Callback.id.in_(waiting_ids), Callback.state == CallbackState.SCHEDULED)
                        .values(type=CallbackType.DAG_PROCESSOR, state=None)
                        .execution_options(synchronize_session=False)
                    )
            if len(waiting_ids) < ROUTED_CALLBACK_HAND_BACK_BATCH_SIZE:
                return

    @staticmethod
    def _get_task_executor_settings(
        ti_ids: Collection[UUID], *, session: Session
    ) -> dict[UUID, tuple[str | None, str | None, dict | None]]:
        """Return the executor settings of each task attempt found; one not found takes the team's defaults."""
        if not ti_ids:
            return {}
        return {
            ti.id: (ti.executor, ti.queue, ti.executor_config)
            for ti in session.execute(
                select(TI.id, TI.executor, TI.queue, TI.executor_config)
                .where(TI.id.in_(ti_ids))
                .execution_options(include_all_attempts=True)
            )
        }

    @staticmethod
    def _process_task_event_logs(log_records: deque[Log], session: Session):
        objects = [log_records.popleft() for _ in range(len(log_records))]
        # A bulk insert skips the ORM hook that would stamp this from ``dag_id``. One flush carries
        # a record per task event, so resolve each Dag once rather than once per record.
        teams_by_dag_id = {
            dag_id: resolve_team_name(dag_id, session=session)
            for dag_id in {log_record.dag_id for log_record in objects}
        }
        for log_record in objects:
            log_record.team_name = teams_by_dag_id[log_record.dag_id]
        session.bulk_save_objects(objects=objects, preserve_order=False)

    @staticmethod
    def _is_metrics_enabled():
        return any(
            [
                conf.getboolean("metrics", "statsd_datadog_enabled", fallback=False),
                conf.getboolean("metrics", "statsd_on", fallback=False),
                conf.getboolean("metrics", "otel_on", fallback=False),
            ]
        )

    @staticmethod
    def _is_tracing_enabled():
        return conf.getboolean("traces", "otel_on")

    def _process_executor_events(self, executor: BaseExecutor, session: Session) -> int:
        try:
            return SchedulerJobRunner.process_executor_events(
                executor=executor,
                job_id=self.job.id,
                scheduler_dag_bag=self.scheduler_dag_bag,
                session=session,
                eagerly_load_dag_tags=self._dag_tags_in_metrics,
            )
        except Exception as exc:
            stats.incr("scheduler.executor_events.failed", tags={"exception_class": type(exc).__name__})
            raise

    @staticmethod
    def _emit_executor_events_batch_metrics(num_events: int) -> None:
        stats.gauge("scheduler.executor_events.batch_size", num_events)
        stats.incr("scheduler.executor_events.processed", num_events)

    @classmethod
    def process_executor_events(
        cls,
        executor: BaseExecutor,
        job_id: int | None,
        scheduler_dag_bag: DBDagBag,
        session: Session,
        eagerly_load_dag_tags: bool = False,
    ) -> int:
        """
        Process task completion events from the executor and update task instance states.

        This method handles task state transitions reported by executors, ensuring proper
        state management, callback execution, and notification processing. It maintains
        scheduler architectural principles by delegating user code execution to appropriate
        isolated processes.

        The method handles several key scenarios:
        1. **Normal task completion**: Updates task states for successful/failed tasks
        2. **External termination**: Detects tasks killed outside Airflow and marks them as failed
        3. **Task requeuing**: Handles tasks that were requeued by other schedulers or executors,
           and tasks moved to ``scheduled`` after a trigger fired so a stale executor success from the
           pre-deferral worker exit does not fail the task instance
        4. **Callback processing**: Sends task callback requests to DAG Processor for execution
        5. **Email notifications**: Sends email notification requests to DAG Processor

        :param executor: The executor reporting task completion events
        :param job_id: The scheduler job ID, used to detect task requeuing by other schedulers
        :param scheduler_dag_bag: Serialized DAG bag for retrieving task definitions
        :param session: Database session for task instance updates
        :param eagerly_load_dag_tags: When True, eager-load dag_model.tags so the per-finished-task
            metrics carry Dag tags without a per-TI lazy load. The scheduler passes its cached flag so
            the hot path never reads conf; other callers (e.g. ``dag.test()``) leave it at the default.

        :return: Number of events processed from the executor event buffer

        :raises Exception: If DAG retrieval or task processing fails, logs error and continues

        This is a classmethod because this is also used in `dag.test()`.
        `dag.test` execute DAGs with no scheduler, therefore it needs to handle the events pushed by the
        executors as well.
        """
        event_buffer, event_coordinates = executor._drain_events_with_task_ids()
        coordinates = TaskCoordinateResolver(scheduler_dag_bag, session)
        num_events = len(event_buffer)
        tis_with_right_state: list[TaskInstanceUuid] = []
        callback_keys_with_events: list[CallbackKey] = []

        # Report execution - handle both task and callback events
        for key, (state, _) in event_buffer.items():
            if isinstance(key, TaskInstanceUuid):
                cls.logger().info(
                    "Received executor event with state %s for task instance %s (coordinates=%s)",
                    state,
                    key,
                    event_coordinates.get(key),
                )
                if state in (
                    TaskInstanceState.FAILED,
                    TaskInstanceState.SUCCESS,
                    TaskInstanceState.QUEUED,
                    TaskInstanceState.RUNNING,
                    TaskInstanceState.RESTARTING,
                ):
                    tis_with_right_state.append(key)
            elif isinstance(key, ConnectionTestKey):
                cls.logger().debug("Draining executor event with state %s for connection test %s", state, key)
            elif isinstance(key, CallbackKey):
                cls.logger().info("Received executor event with state %s for callback %s", state, key)
                # Skip RUNNING: the callback token endpoint owns that transition, so persisting it here races.
                if state in (CallbackState.FAILED, CallbackState.SUCCESS):
                    callback_keys_with_events.append(key)
            else:
                raise TypeError(f"Unknown workload key type in event buffer: {key!r}")

        # Handle callback state events
        for callback_id in callback_keys_with_events:
            state, info = event_buffer.pop(callback_id)
            callback_uuid = UUID(str(callback_id))
            callback = session.get(Callback, callback_uuid)
            if not callback:
                # This should not normally happen - we just received an event for this callback.
                # Only possible if callback was deleted mid-execution (e.g., cascade delete from DagRun deletion).
                cls.logger().warning(
                    "Callback %s not found in database (may have been cascade deleted)", callback_id
                )
                continue

            # The supervisor reports the outcome through PATCH /callbacks/{id}/state, this is
            # in case a supervisor dies before reporting.
            if callback.state not in (CallbackState.QUEUED, CallbackState.RUNNING):
                cls.logger().debug(
                    "Callback %s is already %s; ignoring executor event with state %s",
                    callback_id,
                    callback.state,
                    state,
                )
                continue
            if (
                state == CallbackState.FAILED
                and callback.state == CallbackState.QUEUED
                and callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE
                and isinstance(callback, ExecutorCallback)
            ):
                # Its executor failed it before any worker started it, and ``/run`` starts only queued
                # callbacks, so it can still be routed again.
                reason = "Its executor failed it before it started"
                cls._replace_unstarted_callback(
                    callback, f"{reason}: {info}" if info else reason, session=session
                )
                session.expire(callback)
                continue

            new_values: dict[str, Any] = {"state": state, "state_deadline": None}
            if state == CallbackState.FAILED:
                new_values["output"] = str(info) if info else "Execution failed"

            in_flight: ColumnElement[bool] = Callback.state.in_((CallbackState.QUEUED, CallbackState.RUNNING))
            if isinstance(info, CallbackLaunchUnconfirmed):
                # The executor may have lost the launch response of a worker that did start. One with a
                # heartbeat keeps running, and the reaper fails it if it goes silent.
                in_flight = and_(
                    in_flight, or_(Callback.state == CallbackState.QUEUED, Callback.state_deadline.is_(None))
                )

            # The QUEUED/RUNNING check above reads an ORM snapshot, and the supervisor can report a
            # terminal state through the API before this write lands. Repeating it here stops a
            # terminal row moving.
            updated = cast(
                "CursorResult",
                session.execute(
                    update(Callback)
                    .where(Callback.id == callback_uuid, in_flight)
                    .values(**new_values)
                    .execution_options(synchronize_session=False)
                ),
            )
            # The row moved under us, so the ORM copy is stale either way.
            session.expire(callback)

            if not updated.rowcount:
                cls.logger().info(
                    "Callback %s no longer accepts this executor event (%s); keeping its state",
                    callback_id,
                    state,
                )
                continue

            if state == CallbackState.SUCCESS:
                cls.logger().info("Callback %s completed successfully", callback_id)
            else:
                cls.logger().error("Callback %s failed: %s", callback_id, new_values["output"])

        # Return if no finished tasks
        if not tis_with_right_state:
            cls._emit_executor_events_batch_metrics(num_events)
            return len(event_buffer)

        # Check state of finished tasks. For most events the worker already recorded a state that the handling
        # below does not act on: these columns are enough to log them, so only the others are loaded and locked.
        candidates = session.execute(
            select(
                TI.id,
                TI.dag_id,
                TI.run_id,
                regional_expression(TI).label("regional"),
                TI.task_id,
                TI.region_id,
                TI.region_index,
                TI.start_date,
                TI.end_date,
                TI.duration,
                TI.state,
                TI.try_number,
                TI.max_tries,
                TI.pool,
                TI.queue,
                TI.priority_weight,
                TI.operator,
                TI.queued_dttm,
                TI.scheduled_dttm,
                TI.queued_by_job_id,
                TI.pid,
            ).where(TI.working_set.is_(True), TI.id.in_([key.id for key in tis_with_right_state]))
        ).all()
        rows_to_load = []
        for row in candidates:
            key = TaskInstanceUuid(row.id)
            if cls._is_event_only_logged(event_buffer[key][0], row):
                state, _ = event_buffer.pop(key)
                cls._log_finished_task_instance(
                    row,
                    display_coordinates=f"map_index={row.region_index}",
                    executor=executor,
                    event_state=state,
                )
            else:
                rows_to_load.append(row)
        locked_runs: set[tuple[str, str]] = set()
        if regional_runs := {(row.dag_id, row.run_id) for row in rows_to_load if row.regional}:
            run_query = (
                select(DagRun.dag_id, DagRun.run_id)
                .where(tuple_(DagRun.dag_id, DagRun.run_id).in_(regional_runs))
                .order_by(DagRun.dag_id, DagRun.run_id)
            )
            locked_runs = {
                (dag_id, run_id)
                for dag_id, run_id in session.execute(
                    with_row_locks(run_query, of=DagRun, session=session, skip_locked=True)
                )
            }
        ids_to_load = []
        num_requeued = 0
        for row in rows_to_load:
            if not row.regional or (row.dag_id, row.run_id) in locked_runs:
                ids_to_load.append(row.id)
            else:
                key = TaskInstanceUuid(row.id)
                executor.event_buffer.setdefault(key, event_buffer.pop(key))
                num_requeued += 1
        asset_loader, alias_loader = _eager_load_dag_run_for_validation()
        query = (
            select(TI)
            .where(TI.id.in_(ids_to_load))
            .options(selectinload(TI.dag_model))
            .options(asset_loader)
            .options(alias_loader)
            .options(joinedload(TI.dag_run).selectinload(DagRun.created_dag_version))
            .options(joinedload(TI.dag_version))
        )
        # When emitting Dag tags as metric tags, eager-load dag_model.tags so the per-finished-task
        # ti_failures / operator_failures / task.*_duration metrics carry them without a per-TI lazy load.
        # TI already joins DagModel by dag_id, so warm tags off that relationship directly rather than
        # via the dag_run hop; the DagModel is shared in the identity map, so dag_run.dag_model.tags is free.
        if eagerly_load_dag_tags:
            query = query.options(selectinload(TI.dag_model).selectinload(DagModel.tags))
        # row lock this entire set of taskinstances to make sure the scheduler doesn't fail when we have
        # multi-schedulers
        locked_query = with_row_locks(query, of=TI, session=session, skip_locked=True)
        tis: Iterable[TI] = (
            session.scalars(locked_query.execution_options(populate_existing=True)) if ids_to_load else ()
        )
        for ti in tis:
            buffer_key = TaskInstanceUuid(ti.id)
            state, info = event_buffer.pop(buffer_key)

            if state in _EXTERNAL_EXECUTOR_ID_EVENT_STATES:
                ti.external_executor_id = info
                cls.logger().info("Setting external_executor_id for %s to %s", ti, info)
                continue

            cls._log_finished_task_instance(
                ti,
                display_coordinates=", ".join(
                    f"{name}={value}"
                    for name, value in ti.get_display_coordinates(
                        include_unmapped=True, task=cls._find_task_to_display(coordinates, ti)
                    ).items()
                ),
                executor=executor,
                event_state=state,
            )

            if ti.state == TaskInstanceState.RESTARTING:
                # A finished workload releases the clear regardless of its exit status or scheduler ownership.
                dag = scheduler_dag_bag.get_dag_for_run(dag_run=ti.dag_run, session=session)
                ti.task = None
                if dag is not None:
                    with suppress(TaskNotFound):
                        ti.task = dag.get_task(ti.task_id)
                ti.complete_restart(session=session)
                continue

            # There are multiple scenarios why the same TI with the same try_number looks queued or
            # waiting after the executor is finished with it:
            # 1) the TI was killed externally and it had no time to mark itself failed
            # - in this case we should mark it as failed here.
            # 2) the TI has been requeued after getting deferred - in this case either our executor has it
            # or the TI is queued by another job. Either ways we should not fail it.
            # 3) the trigger already put the TI back to scheduled (resume after defer) but the executor success
            # from the worker exit after defer() has not been processed yet - should not fail it.
            # 4) the trigger already put the TI back to queued (resume after defer) but the executor success
            # from the worker exit after defer() has not been processed yet - should not fail it.

            # All of this could also happen if the state is "running",
            # but that is handled by the scheduler detecting task instances without heartbeats.

            ti_queued = ti.state in _UNFINISHED_TI_STATES_ON_EXECUTOR_EVENT
            ti_requeued = (
                ti.queued_by_job_id != job_id  # Another scheduler has queued this task again
                or executor.has_task(ti)  # This scheduler has this task already
                or (
                    # Resume-after-defer: trigger moved TI to scheduled or queued (next_method set)
                    # before we saw the executor success from the defer exit for the same try_number.
                    ti.state in (TaskInstanceState.SCHEDULED, TaskInstanceState.QUEUED)
                    and state == TaskInstanceState.SUCCESS
                    and ti.next_method is not None
                )
            )

            if ti_queued and not ti_requeued:
                task_started = ti.has_run_on_worker
                team_name = (
                    DagModel.get_team_name(ti.dag_id, session=session)
                    if conf.getboolean("core", "multi_team")
                    else None
                )
                if team_name:
                    ti.dag_run._team_name = team_name
                stats.incr(
                    "scheduler.tasks.killed_externally",
                    tags=prune_dict({"dag_id": ti.dag_id, "task_id": ti.task_id, "team_name": team_name}),
                )
                msg = (
                    "Executor %s reported that the task instance %s finished with state %s, but the task instance's state attribute is %s. "  # noqa: RUF100, UP031, flynt
                    "Learn more: https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#task-state-changed-externally"
                    % (executor, ti, state, ti.state)
                )
                if info is not None:
                    msg += " Extra info: %s" % info  # noqa: RUF100, UP031, flynt
                session.add(Log(event="state mismatch", extra=msg, task_instance=ti))

                # Get task from the Serialized DAG
                try:
                    dag = scheduler_dag_bag.get_dag_for_run(dag_run=ti.dag_run, session=session)
                    if not dag:
                        cls.logger().error(
                            "DAG '%s' for task instance %s not found in serialized_dag table",
                            ti.dag_id,
                            ti,
                        )
                        raise DagNotFound(f"DAG '{ti.dag_id}' not found in serialized_dag table")

                    task = dag.get_task(ti.task_id)
                except Exception:
                    if state == TaskInstanceState.SUCCESS and ti.operator == LOOP_GATE_OPERATOR:
                        cls.logger().exception("Failing loop gate %s: %s", ti, msg)
                        ti.task = None
                        ti.handle_failure(error=msg, session=session)
                        continue
                    cls.logger().exception("Marking task instance %s as %s", ti, state)
                    ti.set_state(state, session=session)
                    continue
                ti.task = task
                if task.has_on_retry_callback or task.has_on_failure_callback:
                    # Only log the error/extra info here, since the `ti.handle_failure()` path will log it
                    # too, which would lead to double logging
                    cls.logger().error(msg)
                    _bundle_name, _bundle_version, _version_data = _resolve_ti_callback_bundle_info(ti)
                    # Backfill dag_version_id for legacy tasks (Pydantic requires uuid.UUID).
                    if not _ensure_ti_has_dag_version_id(ti, session, cls.logger()):
                        continue
                    request = TaskCallbackRequest(
                        filepath=dag.relative_fileloc or ti.dag_model.relative_fileloc or "",
                        bundle_name=_bundle_name,
                        bundle_version=_bundle_version,
                        version_data=_version_data,
                        ti=task_instance_to_runtime(
                            ti, model=TIDataModel, map_index=coordinates.public_map_index(ti)
                        ),
                        msg=msg,
                        task_callback_type=(
                            TaskInstanceState.UP_FOR_RETRY
                            if ti.is_eligible_to_retry()
                            else TaskInstanceState.FAILED
                        ),
                        task_started=task_started,
                        context_from_server=TIRunContext(
                            dag_run=DRDataModel.model_validate(ti.dag_run, from_attributes=True),
                            max_tries=ti.max_tries,
                            variables=[],
                            connections=[],
                            xcom_keys_to_clear=[],
                        ),
                    )
                    executor.send_callback(request)

                # Send email notification request to DAG processor via DB
                if task.email and (task.email_on_failure or task.email_on_retry):
                    cls.logger().info(
                        "Sending email request for task %s to DAG Processor",
                        ti,
                    )
                    _email_bundle_name, _email_bundle_version, _email_version_data = (
                        _resolve_ti_callback_bundle_info(ti)
                    )
                    # Backfill dag_version_id for legacy tasks (Pydantic requires uuid.UUID).
                    if not _ensure_ti_has_dag_version_id(ti, session, cls.logger()):
                        continue
                    email_request = EmailRequest(
                        filepath=dag.relative_fileloc or ti.dag_model.relative_fileloc or "",
                        bundle_name=_email_bundle_name,
                        bundle_version=_email_bundle_version,
                        version_data=_email_version_data,
                        ti=task_instance_to_runtime(
                            ti, model=TIDataModel, map_index=coordinates.public_map_index(ti)
                        ),
                        msg=msg,
                        email_type="retry" if ti.is_eligible_to_retry() else "failure",
                        task_started=task_started,
                        context_from_server=TIRunContext(
                            dag_run=DRDataModel.model_validate(ti.dag_run, from_attributes=True),
                            max_tries=ti.max_tries,
                            variables=[],
                            connections=[],
                            xcom_keys_to_clear=[],
                        ),
                    )
                    executor.send_callback(email_request)

                # Update task state - emails are handled by DAG processor now
                ti.handle_failure(error=msg, session=session)

        unprocessed_keys = [key for key in tis_with_right_state if key in event_buffer]
        if unprocessed_keys:
            # The lock query skips rows another transaction holds; only rows that are still live are retried.
            live_ids = set(
                session.scalars(
                    select(TI.id).where(
                        TI.working_set.is_(True), TI.id.in_([key.id for key in unprocessed_keys])
                    )
                )
            )
            for key in unprocessed_keys:
                if key.id in live_ids:
                    executor.event_buffer.setdefault(key, event_buffer.pop(key))
                    num_requeued += 1
                else:
                    cls.logger().warning(
                        "Discarding executor event for task instance %s (coordinates=%s): the task instance "
                        "no longer exists or is no longer current",
                        key,
                        event_coordinates.get(key),
                    )
        cls._emit_executor_events_batch_metrics(num_events - num_requeued)
        return len(event_buffer)

    @staticmethod
    def _is_event_only_logged(event_state: str | None, row: Row) -> bool:
        """
        Whether the executor event of the task instance read as ``row`` only needs its log line.

        It mirrors how ``process_executor_events`` handles a loaded task instance, through the same state
        constants: an event changes nothing unless it carries an external executor id, or the task instance
        is restarting or not finished. Such an event writes nothing, so it needs neither the task instance
        lock nor the Dag run lock. An instance outside the sentinel region is loaded too, because its log
        line names it from its task definition; in the sentinel region the line shows ``map_index``, as
        ``get_display_coordinates`` does.
        """
        return (
            event_state not in _EXTERNAL_EXECUTOR_ID_EVENT_STATES
            and row.state not in _UNFINISHED_TI_STATES_ON_EXECUTOR_EVENT
            and row.state != TaskInstanceState.RESTARTING
            and row.region_id == SENTINEL_REGION_ID
        )

    @classmethod
    def _log_finished_task_instance(
        cls,
        ti: TI | Row,
        *,
        display_coordinates: str,
        executor: BaseExecutor,
        event_state: str | None,
    ) -> None:
        cls.logger().info(
            "TaskInstance Finished: dag_id=%s, task_id=%s, run_id=%s, %s, ti_id=%s, "
            "run_start_date=%s, run_end_date=%s, "
            "run_duration=%s, state=%s, executor=%s, executor_state=%s, try_number=%s, max_tries=%s, "
            "pool=%s, queue=%s, priority_weight=%d, operator=%s, queued_dttm=%s, scheduled_dttm=%s,"
            "queued_by_job_id=%s, pid=%s",
            ti.dag_id,
            ti.task_id,
            ti.run_id,
            display_coordinates,
            ti.id,
            ti.start_date,
            ti.end_date,
            ti.duration,
            ti.state,
            executor,
            event_state,
            ti.try_number,
            ti.max_tries,
            ti.pool,
            ti.queue,
            ti.priority_weight,
            ti.operator,
            ti.queued_dttm,
            ti.scheduled_dttm,
            ti.queued_by_job_id,
            ti.pid,
        )

    def _execute(self) -> int | None:
        import os

        # Mark this as a server context for secrets backend detection
        os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "server"

        self.log.info("Starting the scheduler")

        reset_signals = self.register_signals()
        # Matches the state execute_job() in job.py would give this scheduler's own Job row: SUCCESS
        # for a normal return or SystemExit (^C, SIGTERM), FAILED if the loop raised.
        executor_jobs_state = JobState.SUCCESS
        try:
            from airflow.callbacks.database_callback_sink import get_callback_sink

            callback_sink = get_callback_sink()

            for executor in self.executors:
                executor.job_id = self.job.id
                executor.callback_sink = callback_sink
                executor.start()

            # local import due to type_checking.

            stats.initialize(
                factory=stats_utils.get_stats_factory(),
                export_legacy_names=conf.getboolean("metrics", "legacy_names_on"),
            )

            self._run_scheduler_loop()

            if settings.Session is not None:
                settings.Session.remove()
        except Exception as exc:
            executor_jobs_state = JobState.FAILED
            stats.incr("scheduler.loop_exceptions", tags={"exception_class": type(exc).__name__})
            self.log.exception("Exception when executing SchedulerJob._run_scheduler_loop")
            raise
        finally:
            for executor in self.executors:
                try:
                    executor.end()
                except Exception:
                    self.log.exception("Exception when executing Executor.end on %s", executor)

            try:
                self._end_executor_jobs(executor_jobs_state)
            except Exception:
                self.log.exception("Failed to close this scheduler's ExecutorJob rows")

            # Under normal execution, this doesn't matter, but by resetting signals it lets us run more things
            # in the same process under testing without leaking global state
            reset_signals.close()
            self.log.info("Exited execute loop")
        return None

    @provide_session
    def _end_executor_jobs(self, state: JobState, *, session: Session = NEW_SESSION) -> None:
        """
        Close this scheduler's own ExecutorJob rows on a clean exit, including SIGTERM.

        Nothing else ever gives these rows an ``end_date``, so without this they stay RUNNING forever
        after their scheduler exits, and every restart adds one more row per reporting executor. A
        crash (SIGKILL, OOM, a lost node) skips this -- ``finally`` never runs -- so that case is
        instead handled alongside ``adopt_or_reset_orphaned_tasks``, which already does the same for
        stale SchedulerJob rows.
        """
        session.execute(
            update(Job)
            .where(
                Job.job_type == EXECUTOR_JOB_TYPE,
                Job.owner_job_id == self.job.id,
                Job.end_date.is_(None),
            )
            .values(state=state, end_date=timezone.utcnow())
        )

    @provide_session
    def _update_dag_run_state_for_paused_dags(self, *, session: Session = NEW_SESSION) -> None:
        try:
            paused_runs = list(
                session.scalars(
                    select(DagRun)
                    .join(DagRun.dag_model)
                    .join(TI)
                    .where(
                        DagModel.is_paused == expression.true(),
                        DagRun.state == DagRunState.RUNNING,
                    )
                    .having(DagRun.last_scheduling_decision <= func.max(TI.updated_at))
                    .group_by(DagRun)
                )
            )
            # Team name should be added before listeners are called in update_state()
            self._stamp_team_names(paused_runs, session)
            for dag_run in paused_runs:
                dag = self.scheduler_dag_bag.get_dag_for_run(dag_run=dag_run, session=session)
                if dag is not None:
                    dag_run.dag = dag
                    _, callback_to_run = dag_run.update_state(execute_callbacks=False, session=session)
                    if callback_to_run:
                        self._send_dag_callbacks_to_processor(dag, callback_to_run)
        except Exception as e:  # should not fail the scheduler
            # A failed flush leaves the session unusable, and the commit @provide_session runs on return
            # would raise PendingRollbackError.
            session.rollback()
            self.log.exception("Failed to update dag run state for paused dags due to %s", e)

    @provide_session
    def _finalize_draining_dags(self, *, session: Session = NEW_SESSION) -> None:
        # The backfill row is committed before its Dag runs and associations are created.
        initializing_backfill_exists = exists(
            select(Backfill.id).where(
                Backfill.dag_id == DagModel.dag_id,
                Backfill.completed_at.is_(None),
                ~exists(select(BackfillDagRun.id).where(BackfillDagRun.backfill_id == Backfill.id)),
            )
        )
        query = (
            select(DagModel)
            .where(
                DagModel.is_draining == expression.true(),
                ~initializing_backfill_exists,
                ~exists(
                    select(DagRun.id).where(
                        DagRun.dag_id == DagModel.dag_id,
                        DagRun.state.in_(State.unfinished_dr_states),
                    )
                ),
            )
            .order_by(DagModel.dag_id)
            .limit(DagModel.NUM_DAGS_PER_DAGRUN_QUERY)
        )
        dags = session.scalars(with_row_locks(query, of=DagModel, session=session, skip_locked=True)).all()
        for dag_model in dags:
            dag_model.set_scheduling_state(DagSchedulingState.PAUSED)
            session.add(
                Log(
                    event="drain_completed",
                    dag_id=dag_model.dag_id,
                    owner="scheduler",
                    owner_display_name="Scheduler",
                )
            )
            self.log.info("Dag drain completed; Dag is now paused", dag_id=dag_model.dag_id)

    def _run_scheduler_loop(self) -> None:
        """
        Harvest DAG parsing results, queue tasks, and perform executor heartbeat; the actual scheduler loop.

        The main steps in the loop are:
            #. Harvest DAG parsing results through DagFileProcessorAgent
            #. Find and queue executable tasks
                #. Change task instance state in DB
                #. Queue tasks in executor
            #. Heartbeat executor
                #. Execute queued tasks in executor asynchronously
                #. Sync on the states of running tasks
            #. Check for expired Deadlines
                #. Hand off processing the expired Deadlines if any are found
        """
        is_unit_test: bool = conf.getboolean("core", "unit_test_mode")

        timers = EventScheduler()

        # Check on start up, then every configured interval
        self.adopt_or_reset_orphaned_tasks()

        timers.call_regular_interval(
            conf.getfloat("scheduler", "orphaned_tasks_check_interval", fallback=300.0),
            self.adopt_or_reset_orphaned_tasks,
        )

        timers.call_regular_interval(
            conf.getfloat("scheduler", "trigger_timeout_check_interval", fallback=15.0),
            self.check_trigger_timeouts,
        )

        timers.call_regular_interval(
            conf.getfloat("scheduler", "trigger_timeout_check_interval", fallback=15.0),
            self.check_awaiting_input_timeouts,
        )

        timers.call_regular_interval(
            30,
            self._mark_backfills_complete,
        )

        if self._is_metrics_enabled() or self._is_tracing_enabled():
            timers.call_regular_interval(
                conf.getfloat("scheduler", "pool_metrics_interval", fallback=5.0),
                self._emit_pool_metrics,
            )

        if self._is_metrics_enabled():
            timers.call_regular_interval(
                conf.getfloat("scheduler", "ti_metrics_interval", fallback=30.0),
                self._emit_ti_metrics,
            )

            timers.call_regular_interval(
                conf.getfloat("scheduler", "dagrun_metrics_interval", fallback=30.0),
                self._emit_dag_runs_metric,
            )

            timers.call_regular_interval(
                conf.getfloat("scheduler", "dagrun_metrics_interval", fallback=30.0),
                self._emit_schedule_overdue_metric,
            )

        timers.call_regular_interval(
            conf.getfloat("scheduler", "task_instance_heartbeat_timeout_detection_interval", fallback=10.0),
            self._find_and_purge_task_instances_without_heartbeats,
        )

        # DagRun.update_state does not flush the run itself, so a run deleted mid-sweep fails the
        # commit that @provide_session runs after the sweep's own exception handler.
        timers.call_regular_interval(60.0, self._update_dag_run_state_for_paused_dags, non_fatal=True)
        timers.call_regular_interval(5.0, self._finalize_draining_dags)
        timers.call_regular_interval(60.0, self._asset_partition_wait_monitor.check, non_fatal=True)
        timers.call_regular_interval(60.0, self._report_partition_cap_backlog, non_fatal=True)
        timers.call_regular_interval(
            conf.getfloat("scheduler", "parsing_cleanup_interval"), cleanup_processor_metadata, non_fatal=True
        )

        timers.call_regular_interval(
            conf.getfloat("scheduler", "task_queued_timeout_check_interval"),
            self._handle_tasks_stuck_in_queued,
        )
        timers.call_regular_interval(
            conf.getfloat("scheduler", "task_queued_timeout_check_interval"),
            self._handle_callbacks_stuck_in_queued,
            non_fatal=True,
        )
        timers.call_regular_interval(
            conf.getfloat("scheduler", "task_instance_heartbeat_timeout_detection_interval", fallback=10.0),
            self._reap_executor_callbacks,
            non_fatal=True,
        )
        if self._route_dag_processor_callbacks_enabled:
            # Forgets callbacks other schedulers settled, and has the rest wait on their current team's
            # executor.
            timers.call_regular_interval(
                conf.getfloat("scheduler", "task_queued_timeout_check_interval"),
                self._waiting_callback_executors.clear,
            )
        else:
            # The loop doesn't look for callbacks to route then. Ones stored while routing was on, or by
            # a component that still has it on, are handed back at startup and then on this interval.
            try:
                self._hand_back_waiting_callbacks()
            except Exception:
                # Not worth failing startup for: the timer tries again.
                self.log.exception("Failed to hand back waiting callbacks")
            timers.call_regular_interval(
                conf.getfloat("scheduler", "task_queued_timeout_check_interval"),
                self._hand_back_waiting_callbacks,
                non_fatal=True,
            )

        timers.call_regular_interval(
            conf.getfloat("scheduler", "parsing_cleanup_interval"),
            self._update_asset_orphanage,
            non_fatal=True,
        )
        timers.call_regular_interval(
            conf.getfloat("scheduler", "parsing_cleanup_interval"),
            self._remove_unreferenced_triggers,
            non_fatal=True,
        )

        if any(x.is_local for x in self.executors):
            bundle_cleanup_mgr = BundleUsageTrackingManager()
            check_interval = conf.getint(
                section="dag_processor",
                key="stale_bundle_cleanup_interval",
            )
            if check_interval > 0:
                timers.call_regular_interval(
                    delay=check_interval,
                    action=bundle_cleanup_mgr.remove_stale_bundle_versions,
                )

        timers.call_regular_interval(
            delay=conf.getfloat("connection_test", "reaper_interval", fallback=30.0),
            action=self._reap_stale_connection_tests,
            non_fatal=True,
        )

        if self._executor_health_keys:
            timers.call_regular_interval(
                delay=max(self.job.heartrate, 1.0),
                action=self._touch_executor_heartbeats,
                non_fatal=True,
            )

            timers.call_regular_interval(
                delay=self._executor_health_check_interval,
                action=self._check_executor_health,
                non_fatal=True,
            )

        idle_count = 0

        for loop_count in itertools.count(start=1):
            # Reset per-loop team name cache so changes to bundle-team assignments
            # are picked up each iteration without requiring a scheduler restart.
            self._dag_id_to_team_name = {}
            with stats.timer("scheduler.scheduler_loop_duration") as timer:
                if self._route_dag_processor_callbacks_enabled:
                    with create_session() as session:
                        # Ahead of the tasks that would take the free executor slots.
                        self._route_dag_processor_callbacks(session=session)

                with create_session() as session:
                    # This will schedule for as many executors as possible.
                    num_queued_tis = self._do_scheduling(session)
                    # Don't keep any objects alive -- we've possibly just looked at 500+ ORM objects!
                    session.expunge_all()

                # Heartbeat all executors, even if they're not receiving new tasks this loop. It will be
                # either a no-op, or they will check-in on currently running tasks and send out new
                # events to be processed below.
                for executor in self.executors:
                    with stats.timer(
                        "scheduler.executor_heartbeat_duration",
                        tags=prune_dict(
                            {
                                "executor": type(executor).__name__,
                                "team_name": executor.team_name,
                            }
                        ),
                    ):
                        executor.heartbeat()

                with create_session() as session:
                    num_finished_events = 0
                    for executor in self.executors:
                        num_finished_events += self._process_executor_events(
                            executor=executor, session=session
                        )

                for executor in self.executors:
                    try:
                        with create_session() as session:
                            self._process_task_event_logs(executor._task_event_logs, session)
                    except Exception:
                        self.log.exception("Something went wrong when trying to save task event logs.")

                with create_session() as session:
                    # Lock expired, unhandled deadlines with FOR UPDATE SKIP LOCKED so
                    # concurrent HA scheduler replicas don't both process the same row
                    # and create duplicate callbacks.
                    deadline_query = (
                        select(Deadline)
                        .where(Deadline.deadline_time < datetime.now(timezone.utc))
                        .where(~Deadline.missed)
                        .options(selectinload(Deadline.callback), selectinload(Deadline.dagrun))
                    )
                    for deadline in session.scalars(
                        with_row_locks(
                            deadline_query,
                            of=Deadline,
                            session=session,
                            skip_locked=True,
                            key_share=False,
                        )
                    ):
                        deadline.handle_miss(session)

                    # Route ExecutorCallback workloads to executors (similar to task routing)
                    self._enqueue_executor_callbacks(session)

                    self._enqueue_connection_tests(session=session)

                # Heartbeat the scheduler periodically
                perform_heartbeat(
                    job=self.job, heartbeat_callback=self.heartbeat_callback, only_if_necessary=True
                )

                # Run any pending timed events
                next_event = timers.run(blocking=False)
                self.log.debug("Next timed event is in %f", next_event)

            self.log.debug("Ran scheduling loop in %.2f ms", timer.duration)

            idle_in_this_run = not num_queued_tis and not num_finished_events
            if not is_unit_test and idle_in_this_run:
                # If the scheduler is doing things, don't sleep. This means when there is work to do, the
                # scheduler will run "as quick as possible", but when it's stopped, it can sleep, dropping CPU
                # usage when "idle"
                time.sleep(min(self._scheduler_idle_sleep_time, next_event or 0))

            if idle_in_this_run:
                idle_count += 1
            else:
                idle_count = 0

            run_count = idle_count if self.only_idle else loop_count
            if run_count >= self.num_runs > 0:
                self.log.info(
                    "Exiting scheduler loop as requested number of runs (%d) has been reached (%d idle, %d total)",
                    self.num_runs,
                    idle_count,
                    loop_count,
                )
                break

    def _do_scheduling(self, session: Session) -> int:
        """
        Make the main scheduling decisions.

        It:
        - Creates any necessary DAG runs by examining the next_dagrun_create_after column of DagModel

          Since creating Dag Runs is a relatively time consuming process, we select only 10 dags by default
          (configurable via ``scheduler.max_dagruns_to_create_per_loop`` setting) - putting this higher will
          mean one scheduler could spend a chunk of time creating dag runs, and not ever get around to
          scheduling tasks.

        - Finds the "next n oldest" running DAG Runs to examine for scheduling (n=20 by default, configurable
          via ``scheduler.max_dagruns_per_loop_to_schedule`` config setting) and tries to progress state (TIs
          to SCHEDULED, or DagRuns to SUCCESS/FAILURE etc)

          By "next oldest", we mean hasn't been examined/scheduled in the most time.

          We don't select all dagruns at once, because the rows are selected with row locks, meaning
          that only one scheduler can "process them", even it is waiting behind other dags. Increasing this
          limit will allow more throughput for smaller DAGs but will likely slow down throughput for larger
          (>500 tasks.) DAGs

        - Then, via a Critical Section (locking the rows of the Pool model) we queue tasks. Their workloads
          are built and sent to the executors after the critical section.

          See docs of _critical_section_queue_task_instances for more.

        :return: Number of TIs enqueued in this iteration
        """
        # Put a check in place to make sure we don't commit unexpectedly
        with prohibit_commit(session) as guard:
            if self._scheduler_use_job_schedule:
                self._create_dagruns_for_dags(guard, session)

            self._start_queued_dagruns(session)
            guard.commit()

            # Bulk fetch the currently active dag runs for the dags we are
            # examining, rather than making one query per DagRun.
            # Materialize into a list because the multi-team block below iterates
            # the result and ScalarResult is a one-pass iterator.
            dag_runs = list(
                DagRun.get_running_dag_runs_to_examine(
                    session=session, eagerly_load_dag_tags=self._dag_tags_in_metrics
                )
            )

            # Team name should be added before listeners are called in _schedule_all_dag_runs()
            self._stamp_team_names(dag_runs, session)

            callback_tuples = self._schedule_all_dag_runs(guard, dag_runs, session)

        # Send the callbacks after we commit to ensure the context is up to date when it gets run
        # cache saves time during scheduling of many dag_runs for same dag
        cached_get_dag: Callable[[DagRun], SerializedDAG | None] = lru_cache()(
            partial(self.scheduler_dag_bag.get_dag_for_run, session=session)
        )
        for dag_run, callback_to_run in callback_tuples:
            dag = cached_get_dag(dag_run)
            if dag:
                self._send_dag_callbacks_to_processor(dag, callback_to_run)
                # The sink only adds the request to this session. Commit each one so a later Dag
                # lookup error, or the critical section below rolling back, can't lose it.
                session.commit()
            else:
                self.log.error("DAG '%s' not found in serialized_dag table", dag_run.dag_id)

        with prohibit_commit(session) as guard:
            # Without this, the session has an invalid view of the DB
            session.expunge_all()
            # END: schedule TIs

            # Attempt to schedule even if some executors are full but not all.
            total_free_executor_slots = sum([executor.slots_available for executor in self.executors])
            queued_tis: list[TI] = []
            if total_free_executor_slots <= 0:
                # We know we can't do anything here, so don't even try!
                self.log.debug("All executors are full, skipping critical section")
            else:
                try:
                    timer = stats.timer("scheduler.critical_section_duration")
                    timer.start()

                    # Find any TIs in state SCHEDULED, try to QUEUE them
                    queued_tis = self._critical_section_queue_task_instances(session=session)

                    # Make sure we only sent this metric if we obtained the lock, otherwise we'll skew the
                    # metric, way down
                    timer.stop(send=True)
                except OperationalError as e:
                    timer.stop(send=False)

                    if is_lock_not_available_error(error=e):
                        self.log.debug("Critical section lock held by another Scheduler")
                        stats.incr("scheduler.critical_section_busy")
                        session.rollback()
                        return 0
                    raise

            # Releases the critical-section lock.
            guard.commit()

            if queued_tis:
                return self._enqueue_workloads_or_reset(queued_tis, guard=guard, session=session)

        return 0

    def _warn_unreachable_asset_partition(
        self,
        *,
        apdr: AssetPartitionDagRun,
        name: str,
        uri: str,
        reason: str | None,
    ) -> None:
        """
        Emit a warning that a rollup asset partition can never satisfy its wait policy.

        The warning is deduplicated per ``(target_dag_id, name, uri)`` so a stuck APDR
        is surfaced once rather than on every scheduler tick.
        """
        unreachable_key = (apdr.target_dag_id, name, uri)
        if unreachable_key in self._partition_unreachable_seen:
            return
        self.log.warning(
            "Rollup asset (name=%r, uri=%r) on Dag %r is permanently unreachable: %s",
            name,
            uri,
            apdr.target_dag_id,
            reason,
        )
        self._partition_unreachable_seen.add(unreachable_key)

    def _resolve_asset_partition_status(
        self,
        *,
        session: Session,
        asset_id: int,
        name: str,
        uri: str,
        apdr: AssetPartitionDagRun,
        timetable: Timetable,
        actual_by_asset: dict[int, set[str]],
    ) -> bool:
        """
        Return whether *asset_id* has been satisfied for *apdr*.

        Non-rollup assets resolve to ``True`` because the caller only invokes
        this for assets that already have at least one logged event for *APDR*
        (see :class:`~airflow.models.asset.PartitionedAssetKeyLog`), which is
        the non-rollup contract for "received". Rollup assets delegate to
        :meth:`~airflow.partition_mappers.wait_policy.WaitPolicy.is_satisfied_by_keys`
        for the upstream-window check.

        A misconfigured mapper that raises returns ``False`` (treated as
        not-yet-satisfied); the exception is logged at ``ERROR`` level in the
        scheduler log so operators can diagnose the misconfiguration.
        """
        try:
            mapper = timetable.get_partition_mapper(name=name, uri=uri)
            if not is_rollup(mapper):
                return True
            if TYPE_CHECKING:
                assert apdr.partition_key is not None
            expected = mapper.to_upstream(apdr.partition_key)
            actual = actual_by_asset.get(asset_id, set())

            # The policy returns both the satisfaction result and, when permanently
            # unreachable, a ready-made reason string. Dedup and forwarding are the
            # scheduler's responsibility; the policy owns the message content.
            result = mapper.wait_policy.is_satisfied_by_keys(matched=actual, expected=expected)
            if result.unreachable:
                self._warn_unreachable_asset_partition(
                    apdr=apdr, name=name, uri=uri, reason=result.unreachable_reason
                )
                return False
            return result.satisfied
        except Exception:
            self.log.exception(
                "Failed to evaluate rollup status for asset; treating as not-yet-satisfied. "
                "This likely indicates a misconfigured partition mapper.",
                dag_id=apdr.target_dag_id,
                partition_key=apdr.partition_key,
                asset_name=name,
                asset_uri=uri,
            )
            return False

    def _resolve_partition_date(
        self,
        *,
        timetable: Timetable,
        asset_infos: Iterable[tuple[str, str]],
        partition_key: str,
        dag_id: str,
        carried_partition_date: datetime | None,
    ) -> datetime | None:
        """
        Return the ``partition_date`` the consumer Dag run should be created with.

        The temporal anchor (period-start datetime) is resolved for
        *partition_key* across *asset_infos* — the ``(name, uri)`` pairs of the
        upstream assets that contributed to it. Each upstream mapper resolves the
        key via
        :meth:`~airflow.partition_mappers.base.PartitionMapper.to_partition_date`:
        temporal mappers decode the key, composite mappers delegate to their
        child, and non-temporal mappers (e.g.
        :class:`~airflow.partition_mappers.identity.IdentityMapper`) return ``None``.

        A partitioned consumer has a single partition identity, so every temporal
        mapper feeding it must resolve the same key to the same instant. Anchors
        are compared by instant (timezone-aware), so equivalent moments collapse
        to one. When the temporal mappers agree, that anchor is returned.

        When no temporal mapper contributes at all — an identity key carries no
        temporal meaning and cannot be decoded back into a date — the producer's
        source date carried on the APDR at queue time (*carried_partition_date*,
        set only for ``IdentityMapper``) is returned instead.

        When temporal mappers were present but produced no usable anchor — they
        disagreed (a misconfiguration, e.g. assets mapping the same key under
        different timezones) or one raised — the conflict/error is logged and
        ``None`` is returned. The carried date is deliberately *not* substituted
        here: stamping it would mask the logged suppression. A broken mapper must
        not crash the scheduler tick.
        """
        anchors: set[datetime] = set()
        try:
            for name, uri in asset_infos:
                mapper = timetable.get_partition_mapper(name=name, uri=uri)
                anchor = mapper.to_partition_date(partition_key)
                if anchor is not None:
                    anchors.add(anchor)
        except Exception:
            self.log.exception(
                "Failed to resolve partition_date for asset-triggered Dag run; partition_date will be None.",
                dag_id=dag_id,
                partition_key=partition_key,
            )
            return None

        if not anchors:
            # No temporal mapper contributed an anchor (e.g. an all-IdentityMapper feed),
            # so fall back to the date carried on the APDR. A partitioned consumer's feeding
            # assets are expected to agree on the partition's datetime; when a temporal mapper
            # *does* resolve an anchor it takes precedence over the carried identity date,
            # since the key is the authoritative source the scheduler can re-derive.
            return carried_partition_date
        if len(anchors) > 1:
            self.log.warning(
                "Upstream partition mappers resolved conflicting partition_date values for the same "
                "key; leaving partition_date unset. The consumer's assets likely use inconsistent "
                "partition mappers.",
                dag_id=dag_id,
                partition_key=partition_key,
                partition_dates=sorted(anchor.isoformat() for anchor in anchors),
            )
            return None
        return anchors.pop()

    def _claim_pending_partition_dag_runs(self, *, session: Session) -> list[AssetPartitionDagRun]:
        """
        Lock the pending :class:`AssetPartitionDagRun` rows this tick evaluates, oldest first.

        The rows come from the scheduler's rotation (:class:`_PartitionRing`), read without locks,
        and are then locked by primary key with SKIP LOCKED up to the per-tick cap. The lock
        footprint therefore does not depend on the query plan, and when an HA peer holds some of
        the rows this scheduler claims the next ones instead of none. Without the lock, two HA
        schedulers could both fire the same satisfied APDR and race the ``created_dag_run_id``
        update, orphaning whichever Dag run loses. SQLite is single-writer and drops ``FOR UPDATE``.
        """
        ring = self._partition_ring
        cap = self._max_partition_dag_runs_per_loop
        limit = cap * (1 + MAX_PARTITION_CLAIM_REFILLS_PER_LOOP)
        if ring.refresh_interval is None:
            # SQLite reuses the id of a deleted row, which the tail read below would miss, and at
            # the scale SQLite is used at a full read costs little.
            ring.refresh_interval = (
                0.0 if get_dialect_name(session) == "sqlite" else _PARTITION_SNAPSHOT_REFRESH_SECONDS
            )
        now = time.monotonic()
        if ring.needs_refresh(now):
            max_id = session.scalar(select(func.max(AssetPartitionDagRun.id)))
            ring.refresh(
                session.execute(
                    select(AssetPartitionDagRun.id, AssetPartitionDagRun.target_dag_id)
                    .where(AssetPartitionDagRun.created_dag_run_id.is_(None))
                    # Stream the rows rather than buffer all of them before the ring copies them. On
                    # PostgreSQL a streamed read never gets a parallel plan.
                    .execution_options(yield_per=10_000)
                ).tuples(),
                max_id=max_id,
                now=now,
            )
        else:
            ring.add_tail(
                session.execute(
                    select(
                        AssetPartitionDagRun.id,
                        AssetPartitionDagRun.target_dag_id,
                        AssetPartitionDagRun.created_dag_run_id,
                    )
                    .where(AssetPartitionDagRun.id > ring.max_seen)
                    .order_by(AssetPartitionDagRun.id)
                    .limit(limit)
                ).tuples()
            )
        if not (dag_ids := ring.get_dag_ids()):
            ring.interrupt()
            self._reset_partition_age_gauge()
            return []
        eligible: set[str] = set()
        for batch in chunks(dag_ids, _PARTITION_ELIGIBILITY_CHUNK_SIZE):
            eligible.update(
                session.scalars(
                    select(DagModel.dag_id).where(
                        DagModel.dag_id.in_(batch), *_build_partition_eligible_dag_filters()
                    )
                )
            )
        # New rows take at most half the cap, so that the rotation keeps at least half of each tick.
        candidates = ring.pick(eligible, limit=limit, fresh_limit=cap // 2)
        if not ring.rotated:
            # With no row to rotate over, no pass goes on to report the age again. Rows not seen
            # before, if any, are evaluated in this loop.
            self._reset_partition_age_gauge()
        claimed: dict[int, AssetPartitionDagRun] = {}
        tried = 0
        for _ in range(1 + MAX_PARTITION_CLAIM_REFILLS_PER_LOOP):
            if not (chunk := candidates[tried : tried + cap - len(claimed)]):
                break
            tried += len(chunk)
            for apdr in session.scalars(
                with_row_locks(
                    select(AssetPartitionDagRun).where(
                        AssetPartitionDagRun.id.in_(chunk),
                        AssetPartitionDagRun.created_dag_run_id.is_(None),
                        # Eligibility is checked again on the locked row: a Dag paused, draining or
                        # stale since the eligibility read keeps its runs pending, and on SQLite the
                        # id may have been reused by a row of another Dag since the ring read it.
                        select(DagModel.dag_id)
                        .where(
                            DagModel.dag_id == AssetPartitionDagRun.target_dag_id,
                            *_build_partition_eligible_dag_filters(),
                        )
                        .exists(),
                    ),
                    of=AssetPartitionDagRun,
                    skip_locked=True,
                    key_share=False,
                    session=session,
                )
            ):
                claimed[apdr.id] = apdr
        ring.advance(tried, claimed.values(), now=now)
        return sorted(claimed.values(), key=lambda apdr: (apdr.created_at, apdr.id))

    def _reset_partition_age_gauge(self) -> None:
        """Report an oldest pending age of 0 once nothing is left to rotate over; gauges keep their last value."""
        if self._partition_age_reported:
            stats.gauge("scheduler.asset_partitions.oldest_pending_age", 0)
            self._partition_age_reported = False

    def _report_partition_pass(self, completed: _PartitionPass) -> None:
        """Report a pass of the partition rotation, once the tick that ended it is committed."""
        stats.gauge("scheduler.asset_partitions.pass_loops", completed.loops)
        stats.timing("scheduler.asset_partitions.pass_duration", timedelta(seconds=completed.seconds))
        if completed.oldest_created_at is not None:
            stats.gauge(
                "scheduler.asset_partitions.oldest_pending_age",
                (timezone.utcnow() - completed.oldest_created_at).total_seconds(),
            )
            self._partition_age_reported = True
        now = time.monotonic()
        if completed.loops > 1 and (
            self._partition_pass_logged_at is None
            or now - self._partition_pass_logged_at >= _PARTITION_PASS_LOG_INTERVAL_SECONDS
        ):
            self._partition_pass_logged_at = now
            self.log.info(
                "Evaluating every pending partition-driven Dag run once took several scheduler "
                "loops, because more are pending than one loop evaluates",
                loops=completed.loops,
                per_loop=self._max_partition_dag_runs_per_loop,
            )

    def _create_dagruns_for_partitioned_asset_dags(self, session: Session) -> set[str]:
        """
        Create Dag runs for pending :class:`AssetPartitionDagRun` rows whose partition is satisfied.

        Returns the set of ``dag_id`` strings with a satisfied partition in this tick, whether or not
        creating the Dag run succeeded. The caller (:meth:`_create_dagruns_for_dags`) uses this set to
        exclude the same Dags from the standard schedule-driven and asset-triggered creation paths so a
        single Dag never gets two Dag runs for the same tick when it appears in more than one creation
        path. We return ``dag_id`` strings rather than full Dag/DagRun objects because the only
        downstream use is membership lookup, and a heavier return type would just be discarded.

        Asset deactivation freezes pending APDRs: when an asset becomes inactive
        (orphan — no Dag declares it any more), its ``PartitionedAssetKeyLog`` rows
        stop contributing to the rollup. If the consumer Dag still depends on that
        asset, firing on stale history would conflict with the declared topology,
        so the APDR waits. Reactivating the asset resumes evaluation automatically.
        This matches the UI's progress view (``_fetch_active_assets_per_dag``).

        Pausing and draining freeze pending APDRs, mirroring the ``is_paused`` /
        ``is_draining`` half of :meth:`~airflow.models.dag.DagModel.dags_needing_dagruns`.
        ``has_import_errors`` needs no predicate of its own: it is only ever set together
        with ``is_stale`` (``_update_import_errors``) and cleared together with it
        (``DagModelOperation.update_dags``), so the ``is_stale`` check already
        excludes those Dags. ``exceeds_max_non_backfill`` is the one genuine divergence --
        an APDR for a Dag already at ``max_active_runs`` still creates its run, which then
        waits at the QUEUED->RUNNING gate rather than being held back here.

        Nothing accrues while a Dag is inactive -- ``AssetManager.register_asset_change``
        drops paused and draining Dags before any ``PartitionedAssetKeyLog`` row is
        written -- so an event produced during the pause is never recorded and a partially
        satisfied APDR cannot advance past it. On reactivation the APDR resumes from the
        keys logged before it went inactive, unless the rollup definition changed in the
        meantime, in which case the stale-fingerprint cleanup below drops it instead.
        """
        pending_apdrs = self._claim_pending_partition_dag_runs(session=session)
        if not pending_apdrs:
            return set()

        # Pre-fetch all required serialized Dags in one query. The same map
        # serves the stale-version cleanup below and the downstream rollup
        # evaluation, so the table is only hit once per tick.
        dag_ids = list({apdr.target_dag_id for apdr in pending_apdrs})
        serdags_by_dag_id: dict[str, SerializedDagModel] = {
            sd.dag_id: sd
            for sd in SerializedDagModel.get_latest_serialized_dags(dag_ids=dag_ids, session=session)
        }

        # Stale-fingerprint cleanup. An APDR stamped with a ``rollup_fingerprint``
        # that no longer matches the latest timetable's fingerprint was queued
        # under a mapper / window definition that may not apply any more.
        # Firing on partial data — or holding forever because the new mapper
        # demands keys that will never arrive — would both be wrong, so the
        # APDR + its PartitionedAssetKeyLog rows are dropped in the same
        # transaction. Rows stamped ``NULL`` (legacy, pre-column) are likewise
        # treated as stale on the first tick after upgrade. Unlike a Dag version
        # UUID, this fingerprint captures only the rollup definition, so unrelated
        # Dag edits (task changes, description updates) do not trigger cleanup.
        #
        # The fingerprint per dag is computed once and cached to avoid redundant
        # serialization when multiple APDRs share the same target dag.
        latest_fp_by_dag: dict[str, dict] = {}
        for dag_id, serdag in serdags_by_dag_id.items():
            try:
                latest_fp_by_dag[dag_id] = compute_rollup_fingerprint(serdag.dag.timetable)
            except Exception:
                # If deserialization fails, skip rather than treating as stale —
                # a broken serdag should not silently wipe pending progress.
                self.log.exception("Failed to compute rollup fingerprint for Dag '%s'; skipping", dag_id)

        stale_apdrs = [
            apdr
            for apdr in pending_apdrs
            if serdags_by_dag_id.get(apdr.target_dag_id) is not None
            and apdr.target_dag_id in latest_fp_by_dag  # fingerprint failed to compute → skip
            and (
                apdr.rollup_fingerprint is None
                or apdr.rollup_fingerprint != latest_fp_by_dag[apdr.target_dag_id]
            )
        ]
        if stale_apdrs:
            stale_apdr_ids = [apdr.id for apdr in stale_apdrs]
            cleared_by_dag: dict[str, int] = defaultdict(int)
            for apdr in stale_apdrs:
                cleared_by_dag[apdr.target_dag_id] += 1
            for target_dag_id, cleared_count in cleared_by_dag.items():
                self.log.info(
                    "Cleared provisional partition Dag run(s) because the rollup definition "
                    "(mapper / window) has changed since they were queued. "
                    "The next scheduler tick will rebuild evaluation from fresh asset events.",
                    target_dag_id=target_dag_id,
                    cleared_count=cleared_count,
                )
            session.execute(
                delete(PartitionedAssetKeyLog).where(
                    PartitionedAssetKeyLog.asset_partition_dag_run_id.in_(stale_apdr_ids)
                )
            )
            session.execute(delete(AssetPartitionDagRun).where(AssetPartitionDagRun.id.in_(stale_apdr_ids)))
            self._partition_ring.discard(stale_apdr_ids)
            stale_apdr_id_set = set(stale_apdr_ids)
            pending_apdrs = [apdr for apdr in pending_apdrs if apdr.id not in stale_apdr_id_set]
            if not pending_apdrs:
                return set()

        partition_dag_ids: set[str] = set()
        pending_apdr_ids = [apdr.id for apdr in pending_apdrs]

        # {"dag_id": Serialized Dag}
        serialized_dags: dict[str, SerializedDAG] = {}
        for serdag in serdags_by_dag_id.values():
            try:
                serdag.load_op_links = False
                serialized_dags[serdag.dag_id] = serdag.dag
            except Exception:
                self.log.exception("Failed to deserialize Dag '%s'", serdag.dag_id)

        # {apdr_id: {asset_id: set(source_key, ...)}
        source_key_by_asset_per_apdr: dict[int, dict[int, set[str]]] = defaultdict(lambda: defaultdict(set))
        # {apdr_id: {asset_id: (asset_name, asset_uri)}
        asset_info_per_apdr: dict[int, dict[int, tuple[str, str]]] = defaultdict(dict)
        for apdr_id, asset_id, source_key, name, uri in session.execute(
            select(
                PartitionedAssetKeyLog.asset_partition_dag_run_id,
                PartitionedAssetKeyLog.asset_id,
                PartitionedAssetKeyLog.source_partition_key,
                AssetModel.name,
                AssetModel.uri,
            )
            .join(AssetModel, AssetModel.id == PartitionedAssetKeyLog.asset_id)
            .where(
                PartitionedAssetKeyLog.asset_partition_dag_run_id.in_(pending_apdr_ids),
                # Skip PartitionedAssetKeyLog rows for assets that are no longer
                # active (orphaned / no declaring Dag). If the consumer Dag still
                # depends on an inactive asset, firing on stale history would
                # conflict with the declared topology — so we freeze evaluation
                # until the asset reactivates. Matches the UI's progress view
                # (see ``_fetch_active_assets_per_dag``).
                AssetModel.active.has(),
            )
        ):
            source_key_by_asset_per_apdr[apdr_id][asset_id].add(source_key)
            asset_info_per_apdr[apdr_id][asset_id] = (name, uri)

        evaluator = AssetEvaluator(session)
        for apdr in pending_apdrs:
            if not (dag := serialized_dags.get(apdr.target_dag_id)):
                self.log.error("Dag '%s' not found in serialized_dag table", apdr.target_dag_id)
                continue

            source_key_by_asset = source_key_by_asset_per_apdr[apdr.id]
            timetable = dag.timetable
            statuses: dict[SerializedAssetUniqueKey, bool] = {}
            for asset_id, (name, uri) in asset_info_per_apdr[apdr.id].items():
                key = SerializedAssetUniqueKey(name=name, uri=uri)
                if timetable.partitioned:
                    statuses[key] = self._resolve_asset_partition_status(
                        session=session,
                        asset_id=asset_id,
                        name=name,
                        uri=uri,
                        apdr=apdr,
                        timetable=timetable,
                        actual_by_asset=source_key_by_asset,
                    )
                else:
                    statuses[key] = True
            if not evaluator.run(timetable.asset_condition, statuses=statuses):
                continue

            partition_dag_ids.add(apdr.target_dag_id)
            run_after = timezone.utcnow()
            partition_date: datetime | None = None
            if timetable.partitioned:
                partition_date = self._resolve_partition_date(
                    timetable=timetable,
                    asset_infos=asset_info_per_apdr[apdr.id].values(),
                    partition_key=apdr.partition_key,
                    dag_id=apdr.target_dag_id,
                    carried_partition_date=apdr.partition_date,
                )
            try:
                dag_run = dag.create_dagrun(
                    run_id=DagRun.generate_run_id(
                        run_type=DagRunType.ASSET_TRIGGERED, logical_date=None, run_after=run_after
                    ),
                    logical_date=None,
                    data_interval=None,
                    partition_key=apdr.partition_key,
                    partition_date=partition_date,
                    run_after=run_after,
                    run_type=DagRunType.ASSET_TRIGGERED,
                    triggered_by=DagRunTriggeredByType.ASSET,
                    state=DagRunState.QUEUED,
                    creating_job_id=self.job.id,
                    session=session,
                )
            except ParamValidationError:
                # A stored Dag can hold a default that became invalid after an upgrade, until re-parsed.
                self.log.exception("Failed creating DagRun", dag_id=apdr.target_dag_id)
                continue
            _associate_asset_events_with_dag_run(
                dag_run=dag_run,
                asset_event_ids_select=select(AssetEvent.id.label("event_id")).where(
                    PartitionedAssetKeyLog.asset_partition_dag_run_id == apdr.id,
                    PartitionedAssetKeyLog.asset_event_id == AssetEvent.id,
                ),
                session=session,
            )
            session.flush()
            apdr.created_dag_run_id = dag_run.id
            session.flush()
            self._partition_ring.discard((apdr.id,))

        return partition_dag_ids

    @retry_db_transaction
    def _create_dagruns_for_dags(self, guard: CommitProhibitorGuard, session: Session) -> None:
        """Find Dag Models needing DagRuns and Create Dag Runs with retries in case of OperationalError."""
        self._partition_ring.rewind()
        partition_dag_ids: set[str] = self._create_dagruns_for_partitioned_asset_dags(session)

        query, triggered_date_by_dag = DagModel.dags_needing_dagruns(session)
        all_dags_needing_dag_runs = set(query.all())
        asset_triggered_dags = [d for d in all_dags_needing_dag_runs if d.dag_id in triggered_date_by_dag]
        non_asset_dags = {
            d
            # filter asset-triggered Dags
            for d in all_dags_needing_dag_runs.difference(asset_triggered_dags)
            # filter asset partition triggered Dags
            if d.dag_id not in partition_dag_ids
        }
        self._create_dag_runs(non_asset_dags, session)
        if asset_triggered_dags:
            self._create_dag_runs_asset_triggered(
                dag_models=[d for d in asset_triggered_dags if d.dag_id not in partition_dag_ids],
                session=session,
            )

        # commit the session - Release the write lock on DagModel table.
        guard.commit()
        if completed := self._partition_ring.commit():
            self._report_partition_pass(completed)
        # END: create dagruns

    @provide_session
    def _mark_backfills_complete(self, *, session: Session = NEW_SESSION) -> None:
        """Mark completed backfills as completed."""
        self.log.debug("checking for completed backfills.")
        unfinished_states = (DagRunState.RUNNING, DagRunState.QUEUED)
        now = timezone.utcnow()
        # todo: AIP-78 simplify this function to an update statement
        initializing_cutoff = now - timedelta(minutes=2)
        query = select(Backfill).where(
            Backfill.completed_at.is_(None),
            # Guard: backfill must have at least one association,
            # otherwise it is still being set up (see #61375).
            # Allow cleanup of orphaned backfills older than 2 minutes
            # that failed during initialization and never got any associations.
            or_(
                exists(select(BackfillDagRun.id).where(BackfillDagRun.backfill_id == Backfill.id)),
                Backfill.created_at < initializing_cutoff,
            ),
            ~exists(
                select(DagRun.id).where(
                    and_(DagRun.backfill_id == Backfill.id, DagRun.state.in_(unfinished_states))
                )
            ),
        )
        backfills = list(session.scalars(query))
        if not backfills:
            return
        self.log.info("marking %s backfills as complete", len(backfills))
        for b in backfills:
            b.completed_at = now

    def _create_dag_runs(self, dag_models: Collection[DagModel], session: Session) -> None:
        """Create a DAG run and update the dag_model to control if/when the next DAGRun should be created."""
        # Bulk Fetch DagRuns with dag_id and logical_date same
        # as DagModel.dag_id and DagModel.next_dagrun
        # This list is used to verify if the DagRun already exist so that we don't attempt to create
        # duplicate DagRuns
        existing_dagrun_objects = session.scalars(
            select(DagRun)
            .where(
                tuple_(DagRun.dag_id, DagRun.logical_date).in_(
                    (dm.dag_id, dm.next_dagrun) for dm in dag_models
                )
            )
            .options(load_only(DagRun.dag_id, DagRun.logical_date))
        ).all()
        existing_dagruns = {(x.dag_id, x.logical_date): x for x in existing_dagrun_objects}

        # backfill runs are not created by scheduler and their concurrency is separate
        # so we exclude them here
        active_runs_of_dags = Counter(
            DagRun.active_runs_of_dags(
                dag_ids=(dm.dag_id for dm in dag_models),
                exclude_backfill=True,
                session=session,
            )
        )

        for dag_model in dag_models:
            if dag_model.exceeds_max_non_backfill:
                self.log.warning(
                    "Dag run cannot be created; max active runs exceeded.",
                    dag_id=dag_model.dag_id,
                    max_active_runs=dag_model.max_active_runs,
                    active_runs=active_runs_of_dags.get(dag_model.dag_id),
                )
                continue
            if dag_model.timetable_partitioned is False:
                # non partition-aware Dags
                if dag_model.next_dagrun is None:
                    self.log.error(
                        "dag_model.next_dagrun is None; expected datetime",
                        dag_id=dag_model.dag_id,
                    )
                    continue
                if dag_model.next_dagrun_create_after is None:
                    self.log.error(
                        "dag_model.next_dagrun_create_after is None; expected datetime",
                        dag_id=dag_model.dag_id,
                    )
                    continue
            else:
                # partition-aware Dags
                if dag_model.next_dagrun_partition_key is None:
                    self.log.error(
                        "dag_model.next_dagrun_partition_key is None; expected str",
                        dag_id=dag_model.dag_id,
                    )
                    continue

            serdag = self._get_current_dag(dag_id=dag_model.dag_id, session=session)
            if not serdag:
                self.log.error("Dag not found in serialized_dag table", dag_id=dag_model.dag_id)
                continue

            # Explicitly check if the DagRun already exists. This is an edge case
            # where a Dag Run is created but `DagModel.next_dagrun` and `DagModel.next_dagrun_create_after`
            # are not updated.
            # We opted to check DagRun existence instead
            # of catching an Integrity error and rolling back the session i.e
            if dr := existing_dagruns.get((dag_model.dag_id, dag_model.next_dagrun)):
                self.log.warning(
                    "run already exists; skipping dagrun creation",
                    dag_id=dag_model.dag_id,
                    logical_date=dag_model.next_dagrun,
                )
                dag_model.calculate_dagrun_date_fields(dag=serdag, reference_run=dr)
                continue

            if (
                dag_model.allowed_run_types is not None
                and DagRunType.SCHEDULED not in dag_model.allowed_run_types
            ):
                self.log.warning(
                    "Dag does not allow scheduled runs; skipping",
                    dag_id=dag_model.dag_id,
                )
                continue

            if dag_model.timetable_asset_gated:
                # The asset condition was evaluated without locks when this Dag was
                # selected; re-evaluate under ADRQ row locks so concurrent schedulers
                # cannot consume the same events twice. If the condition is not (or no
                # longer) satisfied, skip without touching the pending schedule slot so
                # a later loop retries it.
                if (gate := self._collect_gated_asset_events(dag=serdag, session=session)) is None:
                    continue
            else:
                gate = None

            try:
                next_info = serdag.timetable.next_run_info_from_dag_model(dag_model=dag_model)
                if TYPE_CHECKING:
                    assert next_info is not None
                data_interval = next_info.data_interval
                logical_date = next_info.logical_date
                partition_key = next_info.partition_key
                run_after = next_info.run_after
                created_run = serdag.create_dagrun(
                    run_id=serdag.timetable.generate_run_id(
                        run_type=DagRunType.SCHEDULED,
                        run_after=run_after,
                        data_interval=data_interval,
                        partition_key=partition_key,
                    ),
                    logical_date=logical_date,
                    data_interval=data_interval,
                    run_after=run_after,
                    run_type=DagRunType.SCHEDULED,
                    triggered_by=DagRunTriggeredByType.TIMETABLE,
                    state=DagRunState.QUEUED,
                    creating_job_id=self.job.id,
                    session=session,
                    partition_key=partition_key,
                    partition_date=next_info.partition_date,
                )
                active_runs_of_dags[dag_model.dag_id] += 1
                dag_model.calculate_dagrun_date_fields(dag=serdag, reference_run=created_run)
                self._set_exceeds_max_active_runs(
                    dag_model=dag_model,
                    session=session,
                    active_non_backfill_runs=active_runs_of_dags[dag_model.dag_id],
                )
                if gate is not None:
                    gated_locked_records, gated_asset_event_ids = gate
                    _associate_asset_events_with_dag_run(
                        dag_run=created_run, asset_event_ids_select=gated_asset_event_ids, session=session
                    )
                    self._delete_consumed_asset_records(
                        serdag,
                        locked_records=gated_locked_records,
                        session=session,
                    )

            # Exceptions like ValueError, ParamValidationError, etc. are raised by
            # DagModel.create_dagrun() when dag is misconfigured. The scheduler should not
            # crash due to misconfigured dags. We should log any exception encountered
            # and continue to the next serdag.
            except Exception:
                self.log.exception("Failed creating DagRun", dag_id=dag_model.dag_id)
                # todo: if you get a database error here, continuing does not work because
                #  session needs rollback. you need either to make smaller transactions and
                #  commit after every dag run or use savepoints.
                #  https://github.com/apache/airflow/issues/59120

            # TODO[HA]: Should we do a session.flush() so we don't have to keep lots of state/object in
            #  memory for larger dags? or expunge_all()

    def _collect_gated_asset_events(
        self, *, dag: SerializedDAG, session: Session
    ) -> tuple[Sequence[AssetDagRunQueue], Select[int]] | None:
        """
        Check an asset-gated Dag's asset condition and collect what a new run consumes.

        Returns the locked ADRQ rows, and a select of the event IDs the new run
        consumes. The select runs later, so it is capped at the largest ID among the
        Dag's consumable events at the condition check; an event with a lower ID
        committed after that can still match.
        *None* is returned when the condition is not satisfied by the queued
        asset events, in which case no run should be created yet.
        """
        records = self._lock_queued_asset_records(dag_id=dag.dag_id, session=session)
        if not records:
            return None
        if not self._is_asset_condition_met(dag, locked_records=records, session=session):
            self._delete_consumed_asset_records(dag, locked_records=records, session=session)
            return None
        consumable_clause = _build_consumable_asset_event_clause(dag, locked_records=records)
        max_event_id = session.scalar(select(func.max(AssetEvent.id)).where(consumable_clause))
        return records, (
            select(AssetEvent.id.label("event_id"))
            .where(consumable_clause, AssetEvent.id <= max_event_id)
            .order_by(AssetEvent.timestamp.asc(), AssetEvent.id.asc())
        )

    def _lock_queued_asset_records(self, *, dag_id: str, session: Session) -> Sequence[AssetDagRunQueue]:
        """Lock and return the Dag's queued asset (ADRQ) rows, skipping rows another scheduler holds."""
        return session.scalars(
            with_row_locks(
                select(AssetDagRunQueue)
                .where(AssetDagRunQueue.target_dag_id == dag_id)
                .options(joinedload(AssetDagRunQueue.asset)),
                of=AssetDagRunQueue,
                skip_locked=True,
                key_share=False,
                session=session,
            )
        ).all()

    def _is_asset_condition_met(
        self, dag: SerializedDAG, *, locked_records: Iterable[AssetDagRunQueue], session: Session
    ) -> bool:
        """
        Evaluate a Dag's asset condition against its locked ADRQ rows.

        Rows whose events have already been consumed by the Dag do not count.
        """
        consumed_event_ids = set(
            session.scalars(
                select(AssetDagRunQueue.asset_event_id).where(
                    AssetDagRunQueue.target_dag_id == dag.dag_id,
                    build_consumed_by_dag_clause(dag.dag_id, AssetDagRunQueue.asset_event_id),
                )
            )
        )
        statuses = {
            SerializedAssetUniqueKey.from_asset(record.asset): True
            for record in locked_records
            if record.asset_event_id not in consumed_event_ids
        }
        if not statuses:
            return False
        try:
            return AssetEvaluator(session).run(dag.timetable.asset_condition, statuses=statuses)
        except Exception:
            self.log.exception("Dag '%s' failed to be evaluated; assuming not ready", dag.dag_id)
            return False

    def _select_consumed_asset_events(
        self,
        dag: SerializedDAG,
        *,
        locked_records: Iterable[AssetDagRunQueue],
        limit: int | None = None,
        session: Session,
    ) -> Sequence[AssetEvent]:
        """Select the unconsumed asset events matched by ``_build_consumable_asset_event_clause``."""
        return session.scalars(
            select(AssetEvent)
            .where(_build_consumable_asset_event_clause(dag, locked_records=locked_records))
            .order_by(AssetEvent.timestamp.asc(), AssetEvent.id.asc())
            .limit(limit)
        ).all()

    def _delete_consumed_asset_records(
        self,
        dag: SerializedDAG,
        *,
        locked_records: Iterable[AssetDagRunQueue],
        session: Session,
    ) -> None:
        """
        Delete locked ADRQ rows whose events have been consumed by a Dag run.

        Only rows locked by this scheduler are deleted, since a DELETE waits on
        rows locked elsewhere (e.g. by the API) and can deadlock. Of those, only
        consumed rows are deleted to keep events not yet consumed queued.
        Consumed events are matched against the Dag's runs with a subquery, so
        events consumed through the ORM collection must be flushed first.

        :param locked_records: The ADRQ rows locked by this scheduler.
        """
        event_ids = [r.asset_event_id for r in locked_records]
        deleted = 0
        for chunk in chunks(event_ids, _ADRQ_DELETE_CHUNK_SIZE):
            stmt = delete(AssetDagRunQueue).where(
                AssetDagRunQueue.target_dag_id == dag.dag_id,
                AssetDagRunQueue.asset_event_id.in_(chunk),
                build_consumed_by_dag_clause(dag.dag_id, AssetDagRunQueue.asset_event_id),
            )
            deleted += cast("CursorResult", session.execute(stmt)).rowcount
        self.log.info("Deleted %d ADRQ rows for '%s'", deleted, dag.dag_id)

    def _create_dag_runs_asset_triggered(
        self,
        *,
        dag_models: Collection[DagModel],
        session: Session,
    ) -> None:
        """For Dags that are triggered by assets, create Dag runs."""
        remaining_runs = DagModel.NUM_DAGS_PER_DAGRUN_QUERY
        per_dag_limit = max(1, remaining_runs // max(1, len(dag_models)))
        active_runs_by_dag: dict[str, int] | None = None
        for dag_model in dag_models:
            if remaining_runs <= 0:
                break
            dag = self._get_current_dag(dag_id=dag_model.dag_id, session=session)
            if not dag:
                self.log.error("Dag '%s' not found in serialized_dag table", dag_model.dag_id)
                continue

            if not dag.timetable.asset_triggered:
                self.log.error(
                    "Dag '%s' was routed to asset-triggered run creation, but its timetable is not asset-triggered",
                    dag_model.dag_id,
                )
                continue

            queued_adrqs = self._lock_queued_asset_records(dag_id=dag.dag_id, session=session)
            # If another scheduler already locked these ADRQ rows, SKIP LOCKED makes this scheduler skip them.
            if not queued_adrqs:
                self.log.debug(
                    "Skipping asset-triggered DagRun creation for Dag '%s'; no queued assets remain.",
                    dag.dag_id,
                )
                continue
            # The condition was evaluated without locks when this Dag was selected.
            if not self._is_asset_condition_met(dag, locked_records=queued_adrqs, session=session):
                self.log.debug("Asset condition no longer met for Dag '%s'", dag.dag_id)
                self._delete_consumed_asset_records(dag, locked_records=queued_adrqs, session=session)
                continue

            run_limit = per_dag_limit
            if not dag.timetable.batch_asset_events:
                if active_runs_by_dag is None:
                    active_runs_by_dag = DagRun.active_runs_of_dags(
                        dag_ids=(model.dag_id for model in dag_models),
                        exclude_backfill=True,
                        session=session,
                    )
                run_limit = min(
                    run_limit,
                    remaining_runs,
                    (dag_model.max_active_runs or 0) - active_runs_by_dag.get(dag.dag_id, 0),
                )
                if run_limit <= 0:
                    continue

            team_name = (
                self._get_team_names_for_dag_ids([dag.dag_id], session).get(dag.dag_id)
                if self._multi_team
                else None
            )
            if dag.timetable.batch_asset_events and _has_default_asset_event_grouping(dag.timetable):
                try:
                    if self._create_batched_asset_triggered_dag_run(
                        dag, locked_records=queued_adrqs, team_name=team_name, session=session
                    ):
                        remaining_runs -= 1
                except ParamValidationError:
                    self.log.exception("Failed creating DagRun", dag_id=dag.dag_id)
                    continue
                self._delete_consumed_asset_records(dag, locked_records=queued_adrqs, session=session)
                continue

            asset_events = self._select_consumed_asset_events(
                dag,
                locked_records=queued_adrqs,
                limit=None if dag.timetable.batch_asset_events else run_limit + 1,
                session=session,
            )
            if has_more_events := not dag.timetable.batch_asset_events and len(asset_events) > run_limit:
                asset_events = asset_events[:run_limit]
            triggered_date = timezone.coerce_datetime(max(event.timestamp for event in asset_events))
            self.log.debug(
                "Creating asset-triggered DagRun for '%s': %d queued assets, triggered_date=%s",
                dag.dag_id,
                len(queued_adrqs),
                triggered_date,
            )
            try:
                for run_after, events in dag.timetable.group_asset_events(asset_events, triggered_date):
                    dag_run = dag.create_dagrun(
                        run_id=DagRun.generate_run_id(
                            run_type=DagRunType.ASSET_TRIGGERED, logical_date=None, run_after=run_after
                        ),
                        logical_date=None,
                        data_interval=None,
                        run_after=run_after,
                        run_type=DagRunType.ASSET_TRIGGERED,
                        triggered_by=DagRunTriggeredByType.ASSET,
                        state=DagRunState.QUEUED,
                        creating_job_id=self.job.id,
                        session=session,
                    )
                    remaining_runs -= 1
                    stats.incr("asset.triggered_dagruns", tags=prune_dict({"team_name": team_name}))
                    dag_run.consumed_asset_events.extend(events)
                    self.log.info(
                        "Created asset-triggered DagRun for '%s': run_id=%s, consumed %d asset events",
                        dag.dag_id,
                        dag_run.run_id,
                        len(events),
                    )
            except ParamValidationError:
                # ADRQ rows stay queued so the run is created once the Dag is fixed.
                self.log.exception("Failed creating DagRun", dag_id=dag.dag_id)
                continue
            session.flush()  # Make consumed events visible to ADRQ cleanup.
            # Dequeue rows for events just consumed above and any stale ones.
            self._delete_consumed_asset_records(dag, locked_records=queued_adrqs, session=session)
            if has_more_events and dag.catchup:
                # Historical events may have no ADRQ row. Queue the next ones so
                # the Dag is selected again until the backlog drains.
                self._queue_next_backlog_events(dag_id=dag.dag_id, session=session)

    def _create_batched_asset_triggered_dag_run(
        self,
        dag: SerializedDAG,
        *,
        locked_records: Sequence[AssetDagRunQueue],
        team_name: str | None,
        session: Session,
    ) -> bool:
        """
        Create one Dag run consuming every consumable asset event, without loading the events.

        This is the set-based equivalent of the default ``Timetable.group_asset_events`` with
        ``batch_asset_events``: one run at the latest event timestamp consuming all events.
        It is only used when the timetable does not override that method (see
        ``_has_default_asset_event_grouping``), so keep the two in sync.

        Returns whether a run was created.
        """
        cte = (
            select(AssetEvent.id.label("event_id"), AssetEvent.timestamp.label("timestamp"))
            .where(_build_consumable_asset_event_clause(dag, locked_records=locked_records))
            .cte()
        )
        triggered_date, max_selected_event_id = session.execute(
            select(func.max(cte.c.timestamp), func.max(cte.c.event_id))
        ).one()
        if triggered_date is None or max_selected_event_id is None:
            return False
        triggered_date = timezone.coerce_datetime(triggered_date)
        self.log.debug(
            "Creating asset-triggered DagRun for '%s': %d queued assets, triggered_date=%s",
            dag.dag_id,
            len(locked_records),
            triggered_date,
        )
        dag_run = dag.create_dagrun(
            run_id=DagRun.generate_run_id(
                run_type=DagRunType.ASSET_TRIGGERED, logical_date=None, run_after=triggered_date
            ),
            logical_date=None,
            data_interval=None,
            run_after=triggered_date,
            run_type=DagRunType.ASSET_TRIGGERED,
            triggered_by=DagRunTriggeredByType.ASSET,
            state=DagRunState.QUEUED,
            creating_job_id=self.job.id,
            session=session,
        )
        stats.incr("asset.triggered_dagruns", tags=prune_dict({"team_name": team_name}))
        consumed = _associate_asset_events_with_dag_run(
            dag_run=dag_run,
            asset_event_ids_select=select(cte.c.event_id)
            .where(
                # The CTE is evaluated again here, so events committed since the aggregate can match too.
                # The bounds keep every consumed event within run_after and the aggregate's max ID;
                # later ones wait for the next run.
                cte.c.timestamp <= triggered_date,
                cte.c.event_id <= max_selected_event_id,
            )
            .order_by(cte.c.timestamp.asc(), cte.c.event_id.asc()),
            session=session,
        )
        self.log.info(
            "Created asset-triggered DagRun for '%s': run_id=%s, consumed %d asset events",
            dag.dag_id,
            dag_run.run_id,
            consumed,
        )
        return True

    def _queue_next_backlog_events(self, *, dag_id: str, session: Session) -> None:
        """
        Queue an ADRQ row for the earliest unconsumed event of each asset the Dag schedules on.

        This lets the Dag's asset condition be evaluated against its catchup
        backlog. Events already queued for the Dag are skipped, so the insert
        does not wait on a row locked elsewhere (e.g. by the API) on MySQL.
        """
        ranked = (
            select(
                AssetEvent.id.label("event_id"),
                AssetEvent.asset_id.label("asset_id"),
                func.row_number()
                .over(
                    partition_by=AssetEvent.asset_id,
                    order_by=(AssetEvent.timestamp.asc(), AssetEvent.id.asc()),
                )
                .label("event_rank"),
            )
            .where(
                _build_scheduled_asset_event_clause(dag_id),
                ~build_consumed_by_dag_clause(dag_id, AssetEvent.id),
            )
            .subquery()
        )
        queued = (
            select(AssetDagRunQueue.asset_event_id)
            .where(
                AssetDagRunQueue.target_dag_id == dag_id,
                AssetDagRunQueue.asset_event_id == ranked.c.event_id,
            )
            .exists()
        )
        values = [
            {"asset_id": asset_id, "target_dag_id": dag_id, "asset_event_id": event_id}
            for event_id, asset_id in session.execute(
                select(ranked.c.event_id, ranked.c.asset_id).where(ranked.c.event_rank == 1, ~queued)
            )
        ]
        if values:
            insert_asset_dag_run_queue_rows(values, session=session)

    def _lock_backfills(self, dag_runs: Collection[DagRun], session: Session) -> dict[int, Backfill]:
        """
        Lock Backfill rows to prevent race conditions when multiple schedulers run concurrently.

        :param dag_runs: Collection of Dag runs to process
        :param session: DB session
        :return: Dict mapping backfill_id to locked Backfill objects
        """
        if not (backfill_ids := {dr.backfill_id for dr in dag_runs if dr.backfill_id is not None}):
            return {}

        locked_backfills = {
            b.id: b
            for b in session.scalars(
                select(Backfill).where(Backfill.id.in_(backfill_ids)).with_for_update(skip_locked=True)
            )
        }

        if skipped_backfills := backfill_ids - locked_backfills.keys():
            self.log.debug(
                "Skipping backfill runs for backfill_ids=%s - locked by another scheduler",
                skipped_backfills,
            )

        return locked_backfills

    def _start_queued_dagruns(self, session: Session) -> None:
        """Find DagRuns in queued state and decide moving them to running state."""
        dag_runs: Collection[DagRun] = list(DagRun.get_queued_dag_runs_to_set_running(session))

        # Lock backfills to prevent race conditions with concurrent schedulers
        locked_backfills = self._lock_backfills(dag_runs, session)

        query = (
            select(
                DagRun.dag_id,
                DagRun.backfill_id,
                func.count(DagRun.id).label("num_running"),
            )
            .where(DagRun.state == DagRunState.RUNNING)
            .group_by(DagRun.dag_id, DagRun.backfill_id)
        )
        active_runs_of_dags = Counter({(dag_id, br_id): num for dag_id, br_id, num in session.execute(query)})

        def _update_state(dag: SerializedDAG, dag_run: DagRun):
            dag_run.state = DagRunState.RUNNING
            dag_run.start_date = timezone.utcnow()
            if dag.deadline:
                dag._process_dagrun_deadline_alerts(
                    dag_run,
                    session,
                    evaluation_timings=(DAGRUN_EXECUTION_STARTED_TIMING,),
                )
            if (
                dag.timetable.periodic
                and dag_run.run_type != DagRunType.MANUAL
                and dag_run.triggered_by != DagRunTriggeredByType.ASSET
                and dag_run.clear_number < 1
            ):
                expected_start_date = dag_run.run_after
                schedule_delay = dag_run.start_date - expected_start_date
                stats.timing(
                    "dagrun.schedule_delay",
                    schedule_delay,
                    tags=prune_dict(
                        {
                            "dag_id": dag.dag_id,
                            "team_name": self._get_team_names_for_dag_ids([dag.dag_id], session).get(
                                dag.dag_id
                            )
                            if self._multi_team
                            else None,
                        }
                    ),
                )

        # cache saves time during scheduling of many dag_runs for same dag
        cached_get_dag: Callable[[DagRun], SerializedDAG | None] = lru_cache()(
            partial(self.scheduler_dag_bag.get_dag_for_run, session=session)
        )

        # Team name should be added before listeners are called in notify_dagrun_state_changed()
        self._stamp_team_names(dag_runs, session)

        for dag_run in dag_runs:
            dag_id = dag_run.dag_id
            run_id = dag_run.run_id
            backfill_id = dag_run.backfill_id
            load_failure_id = (dag_id, run_id)
            try:
                dag = dag_run.dag = cached_get_dag(dag_run)
                if dag:
                    _ = dag.timetable
            except DBAPIError:
                raise
            except Exception:
                self.log.exception("Failed to load Dag %s for queued run %s, skipping it", dag_id, run_id)
                self._queued_run_dag_load_failures[load_failure_id] += 1
                failure_counter = self._queued_run_dag_load_failures[load_failure_id]
                max_failures = self._max_dag_load_failures_per_queued_run
                if max_failures > 0 and failure_counter >= max_failures:
                    dag_run.set_state(DagRunState.FAILED)
                    self.log.error(
                        "Marking queued run %s of Dag %s as failed after %d consecutive Dag load failures",
                        run_id,
                        dag_id,
                        failure_counter,
                    )
                    max_failed_runs = session.scalar(
                        select(DagModel.max_consecutive_failed_dag_runs).where(DagModel.dag_id == dag_id)
                    )
                    if max_failed_runs and max_failed_runs > 0:
                        dag_run._check_last_n_dagruns_failed(dag_id, max_failed_runs, session)
                    del self._queued_run_dag_load_failures[load_failure_id]

                continue
            self._queued_run_dag_load_failures.pop(load_failure_id, None)
            if not dag:
                self.log.error("DAG '%s' not found in serialized_dag table", dag_run.dag_id)
                continue
            active_runs = active_runs_of_dags[(dag_id, backfill_id)]
            if backfill_id is not None:
                if backfill_id not in locked_backfills:
                    # Another scheduler has this backfill locked, skip this run
                    continue
                backfill = dag_run.backfill
                if active_runs >= backfill.max_active_runs:
                    # todo: delete all "candidate dag runs" from list for this dag right now
                    self.log.info(
                        "dag cannot be started due to backfill max_active_runs constraint; "
                        "active_runs=%s max_active_runs=%s dag_id=%s run_id=%s",
                        active_runs,
                        backfill.max_active_runs,
                        dag_id,
                        run_id,
                    )
                    continue
            elif dag_run.max_active_runs:
                # Using dag_run.max_active_runs which links to DagModel to ensure we are checking
                # against the most recent changes on the dag and not using stale serialized dag
                if active_runs >= dag_run.max_active_runs:
                    # todo: delete all candidate dag runs for this dag from list right now
                    self.log.info(
                        "dag cannot be started due to dag max_active_runs constraint; "
                        "active_runs=%s max_active_runs=%s dag_id=%s run_id=%s",
                        active_runs,
                        dag_run.max_active_runs,
                        dag_run.dag_id,
                        dag_run.run_id,
                    )
                    continue
            active_runs_of_dags[(dag_run.dag_id, backfill_id)] += 1
            _update_state(dag, dag_run)
            dag_run.notify_dagrun_state_changed(msg="started")

    @retry_db_transaction
    def _schedule_all_dag_runs(
        self,
        guard: CommitProhibitorGuard,
        dag_runs: Iterable[DagRun],
        session: Session,
    ) -> list[tuple[DagRun, DagCallbackRequest]]:
        """Make scheduling decisions for all `dag_runs` and return the callbacks to send."""
        callback_tuples: list[tuple[DagRun, DagCallbackRequest]] = []
        dag_runs = list(dag_runs)
        # Each examination needs the Dag model, the latest version of the Dag and whether the run already has
        # a task instance on that version: read them once for all the runs.
        dag_ids = {run.dag_id for run in dag_runs}
        dag_models = (
            {dm.dag_id: dm for dm in session.scalars(select(DM).where(DM.dag_id.in_(dag_ids)))}
            if dag_ids
            else {}
        )
        # Only runs that DBDagBag._version_from_dag_run resolves to the latest version use it. This includes
        # the runs with no bundle version, the only ones _verify_integrity_if_dag_changed checks.
        latest_versions = self._get_latest_dag_versions(
            {run.dag_id for run in dag_runs if not run.bundle_version or not run.created_dag_version_id},
            session=session,
        )
        runs_on_latest = self._find_runs_on_dag_versions(
            [run.id for run in dag_runs if not run.bundle_version],
            latest_versions,
            session=session,
        )
        # Before the query: a task instance written after it is newer than the recorded examination, so the run
        # is examined in full next time.
        examined_at = timezone.utcnow()
        # A run whose Dag changed is examined even when it has no task instance waiting: checking its integrity
        # can add task instances that are ready at once. A versioned run whose Dag version is gone follows the
        # latest one without that check, so it is always examined.
        runs_that_cannot_progress = self._find_runs_that_cannot_progress(
            [
                run.id
                for run in dag_runs
                if (run.bundle_version and run.created_dag_version_id) or run.id in runs_on_latest
            ],
            session=session,
        )
        for run in dag_runs:
            try:
                callback = self._schedule_dag_run(
                    run,
                    session=session,
                    dag_model=dag_models.get(run.dag_id),
                    latest_versions=latest_versions,
                    runs_on_latest=runs_on_latest,
                    skipped_examination_at=examined_at if run.id in runs_that_cannot_progress else None,
                )
                if callback is not None:
                    callback_tuples.append((run, callback))
            except DBAPIError:
                raise  # let @retry_db_transaction handle DB errors
            except Exception:
                self.log.exception("Error scheduling DAG run %s of %s", run.run_id, run.dag_id)
                # DagRun.update_state records the examination before it starts, and that record also orders the
                # runs to examine, so it stays. No scheduling job marks it as incomplete for
                # _find_runs_that_cannot_progress.
                run.scheduled_by_job_id = None
        guard.commit()
        return callback_tuples

    @staticmethod
    def _get_latest_dag_versions(dag_ids: Collection[str], *, session: Session) -> dict[str, UUID]:
        """Return the latest version id of each Dag of ``dag_ids``, as ``DagVersion.get_latest_version``."""
        if not dag_ids:
            return {}
        latest = (
            select(DagVersion.dag_id, func.max(DagVersion.version_number).label("version_number"))
            .where(DagVersion.dag_id.in_(dag_ids))
            .group_by(DagVersion.dag_id)
            .subquery()
        )
        return {
            dag_id: version_id
            for dag_id, version_id in session.execute(
                select(DagVersion.dag_id, DagVersion.id).join(
                    latest,
                    and_(
                        DagVersion.dag_id == latest.c.dag_id,
                        DagVersion.version_number == latest.c.version_number,
                    ),
                )
            )
        }

    @staticmethod
    def _find_runs_on_dag_versions(
        run_ids: Collection[int], version_ids: Mapping[str, UUID], *, session: Session
    ) -> set[int]:
        """
        Return the Dag runs of ``run_ids`` with a task instance on their Dag's version in ``version_ids``.

        This is ``DagRun.check_version_id_exists_in_dr`` for several runs in one query. Like the ``LIMIT 1``
        there, the ``EXISTS`` stops at the first such task instance of each run.
        """
        if not run_ids or not version_ids:
            return set()
        has_ti_on_version = (
            select(TI.id)
            .where(
                TI.dag_id == DagRun.dag_id,
                TI.run_id == DagRun.run_id,
                tuple_(TI.dag_id, TI.dag_version_id).in_(list(version_ids.items())),
            )
            .exists()
        )
        return set(
            session.scalars(
                select(DagRun.id)
                .where(DagRun.id.in_(run_ids), has_ti_on_version)
                .execution_options(include_all_attempts=True)
            )
        )

    @staticmethod
    def _find_runs_that_cannot_progress(run_ids: Collection[int], *, session: Session) -> set[int]:
        """
        Return the Dag runs of ``run_ids`` that examining again cannot change.

        Every unfinished task instance of such a run is scheduled, queued, running, deferred, etc.: none can
        become ready, and the run cannot finish until one of them changes state. No finished task instance
        of the run changed since its last examination either (task instances in flight update ``updated_at``
        on every heartbeat): an upstream task marked failed by hand, for example, makes the examination set
        its downstream task instances in flight to ``upstream_failed``.

        No task instance of the run was scheduled since its last examination either. With nothing to schedule,
        an examination also runs ``DagRun._are_premature_tis``, which can set task instances in flight to
        ``upstream_failed`` or ``skipped`` after an upstream changed. ``DagRun.update_state`` leaves that check
        out when it schedules task instances, or while one is deferred or awaiting input; scheduling a task
        instance, or resuming a deferred or awaiting-input one, sets its ``scheduled_dttm``, so the examination
        after either is full. The other ways it leaves that check out show up in the conditions above: a task
        instance it changed, or an empty task it marked successful, is finished with a newer ``updated_at``, and
        one it started from a trigger is deferred.

        No task instance of the run is restarting either. Clearing a running task instance sets it to restarting
        without setting its ``scheduled_dttm``, and a clear with ``run_on_latest_version`` can move the run to a
        Dag version without some of its tasks: the examination marks their task instances in flight removed.

        Its last examination completed: one that raised leaves the run with no ``scheduled_by_job_id``.

        Both times are compared with the run's ``last_scheduling_decision`` less ``EXAMINATION_SKIP_CLOCK_SLACK``.
        """
        if not run_ids:
            return set()
        dialect_name = get_dialect_name(session)
        if dialect_name == "sqlite":
            # Drops the fraction of a second, which only lowers the bound.
            since: ColumnElement[Any] = func.datetime(
                DagRun.last_scheduling_decision,
                f"-{EXAMINATION_SKIP_CLOCK_SLACK.total_seconds()} seconds",
            )
        elif dialect_name in ("mysql", "mariadb"):
            since = func.timestampadd(
                text("MICROSECOND"),
                -EXAMINATION_SKIP_CLOCK_SLACK // timedelta(microseconds=1),
                DagRun.last_scheduling_decision,
            )
        else:
            since = DagRun.last_scheduling_decision - literal(EXAMINATION_SKIP_CLOCK_SLACK, Interval())

        def has_ti(*criteria: ColumnElement[bool]) -> Exists:
            return (
                select(TI.id)
                .where(TI.dag_id == DagRun.dag_id, TI.run_id == DagRun.run_id, *criteria)
                .exists()
            )

        return set(
            session.scalars(
                select(DagRun.id).where(
                    DagRun.id.in_(run_ids),
                    DagRun.last_scheduling_decision.is_not(None),
                    DagRun.scheduled_by_job_id.is_not(None),
                    has_ti(TI.state.in_(State.unfinished - SCHEDULEABLE_STATES)),
                    ~has_ti(
                        or_(
                            TI.state.is_(None),
                            TI.state.in_((SCHEDULEABLE_STATES - {None}) | {TaskInstanceState.RESTARTING}),
                        )
                    ),
                    ~has_ti(
                        or_(
                            and_(TI.state.in_(State.finished), TI.updated_at >= since),
                            TI.scheduled_dttm >= since,
                        )
                    ),
                )
            )
        )

    def _schedule_dag_run(
        self,
        dag_run: DagRun,
        session: Session,
        *,
        dag_model: DagModel | None = None,
        latest_versions: Mapping[str, UUID] | None = None,
        runs_on_latest: set[int] | None = None,
        skipped_examination_at: datetime | None = None,
    ) -> DagCallbackRequest | None:
        """
        Make scheduling decisions about an individual dag run.

        :param dag_run: The DagRun to schedule
        :param dag_model: The model of the run's Dag, when read in advance for several runs.
        :param latest_versions: The latest version id of each Dag, when read in advance for several runs.
        :param runs_on_latest: The ids of the runs with a task instance on their Dag's latest version, read
            along with ``latest_versions``.
        :param skipped_examination_at: Set for a run that ``_find_runs_that_cannot_progress`` found, to
            the time before that query. The run is then only checked for its timeout and logical date, and
            recorded as examined at that time.
        :return: Callback that needs to be executed
        """
        callback: DagCallbackRequest | None = None

        dag = dag_run.dag = self.scheduler_dag_bag.get_dag_for_run(
            dag_run=dag_run,
            session=session,
            latest_version_id=latest_versions.get(dag_run.dag_id) if latest_versions is not None else None,
        )
        dag_model = dag_model or DM.get_dagmodel(dag_run.dag_id, session=session)
        if not dag_model:
            self.log.error("Couldn't find DAG model %s in database!", dag_run.dag_id)
            return callback

        if not dag:
            self.log.error("Couldn't find DAG %s in DAG bag!", dag_run.dag_id)
            return callback

        if (
            dag_run.start_date
            and dag.dagrun_timeout
            and dag_run.start_date < timezone.utcnow() - dag.dagrun_timeout
        ):
            dag_run.set_state(DagRunState.FAILED)
            unfinished_task_instances = session.scalars(
                select(TI)
                .where(TI.dag_id == dag_run.dag_id)
                .where(TI.run_id == dag_run.run_id)
                .where(TI.state.in_(State.unfinished) | (TI.state.is_(None)))
            ).all()
            last_unfinished_ti = max(
                unfinished_task_instances,
                key=lambda ti: ti.start_date or timezone.make_aware(datetime.min),
                default=None,
            )
            for task_instance in unfinished_task_instances:
                task_instance.set_state(TaskInstanceState.SKIPPED, session=session)
            session.flush()
            self.log.info("Run %s of %s has timed-out", dag_run.run_id, dag_run.dag_id)

            if dag_run.state in State.finished_dr_states and dag_run.run_type != DagRunType.BACKFILL_JOB:
                self._set_exceeds_max_active_runs(dag_model=dag_model, session=session)

            callback_to_execute: DagCallbackRequest | None = None
            if dag.has_on_failure_callback:
                # Only load the asset events when a callback will actually be produced.
                dag_run_reloaded = session.scalar(
                    select(DagRun)
                    .where(DagRun.id == dag_run.id)
                    .options(
                        selectinload(DagRun.consumed_asset_events).selectinload(AssetEvent.asset),
                        selectinload(DagRun.consumed_asset_events).selectinload(AssetEvent.source_aliases),
                    )
                )
                if dag_run_reloaded is None:
                    # This should never happen since we just had the dag_run
                    self.log.error("DagRun %s was deleted unexpectedly", dag_run.id)
                    return None
                dag_run = dag_run_reloaded
                callback_to_execute = dag_run.produce_dag_callback(
                    dag=dag,
                    success=False,
                    relevant_ti=last_unfinished_ti,
                    reason="timed_out",
                    execute=False,
                    session=session,
                )

            # Team name should be added before listeners are called in notify_dagrun_state_changed()
            self._stamp_team_names([dag_run], session)
            dag_run.notify_dagrun_state_changed(msg="timed_out")
            if dag_run.end_date and dag_run.start_date:
                duration = dag_run.end_date - dag_run.start_date
                stats.timing(
                    "dagrun.duration.failed",
                    duration,
                    tags=prune_dict(
                        {
                            **dag_run.stats_tags,
                            "team_name": self._get_team_names_for_dag_ids([dag_run.dag_id], session).get(
                                dag_run.dag_id
                            )
                            if self._multi_team
                            else None,
                        }
                    ),
                )
            return callback_to_execute

        if dag_run.logical_date and dag_run.logical_date > timezone.utcnow():
            self.log.error("Logical date is in future: %s", dag_run.logical_date)
            return callback

        if skipped_examination_at is not None:
            dag_run.scheduled_by_job_id = self.job.id
            dag_run.last_scheduling_decision = skipped_examination_at
            return callback

        if not dag_run.bundle_version and not self._verify_integrity_if_dag_changed(
            dag_run=dag_run, session=session, latest_versions=latest_versions, runs_on_latest=runs_on_latest
        ):
            self.log.warning("The DAG disappeared before verifying integrity: %s. Skipping.", dag_run.dag_id)
            return callback

        dag_run.scheduled_by_job_id = self.job.id

        # TODO[HA]: Rename update_state -> schedule_dag_run, ?? something else?
        schedulable_tis, callback_to_run = dag_run.update_state(session=session, execute_callbacks=False)

        if dag_run.state in State.finished_dr_states and dag_run.run_type != DagRunType.BACKFILL_JOB:
            self._set_exceeds_max_active_runs(dag_model=dag_model, session=session)

        # This will do one query per dag run. We "could" build up a complex
        # query to update all the TIs across all the logical dates and dag
        # IDs in a single query, but it turns out that can be _very very slow_
        # see #11147/commit ee90807ac for more details
        if schedulable_tis and self.log.isEnabledFor(logging.DEBUG):
            self.log.debug(
                "Scheduling TIs for dag_run=%s/%s (scheduler job_id=%s): %s",
                dag_run.dag_id,
                dag_run.run_id,
                self.job.id,
                [
                    f"{ti.task_id} (id={ti.id}, state={ti.state}, try_number={ti.try_number})"
                    for ti in schedulable_tis
                ],
            )
        dag_run.schedule_tis(schedulable_tis, session=session, max_tis_per_query=self.job.max_tis_per_query)

        return callback_to_run

    def _verify_integrity_if_dag_changed(
        self,
        dag_run: DagRun,
        session: Session,
        *,
        latest_versions: Mapping[str, UUID] | None = None,
        runs_on_latest: set[int] | None = None,
    ) -> bool:
        """
        Only run DagRun.verify integrity if Serialized DAG has changed since it is slow.

        Return True if we determine that DAG still exists.

        :param latest_versions: See ``_schedule_dag_run``; read from the database when not given.
        :param runs_on_latest: See ``_schedule_dag_run``; read from the database when not given.
        """
        if latest_versions is not None:
            latest_version_id = latest_versions.get(dag_run.dag_id)
        elif latest_dag_version := DagVersion.get_latest_version(dag_run.dag_id, session=session):
            latest_version_id = latest_dag_version.id
        else:
            latest_version_id = None
        if latest_version_id is None:
            return False

        if (
            dag_run.id in runs_on_latest
            if runs_on_latest is not None
            else dag_run.check_version_id_exists_in_dr(latest_version_id, session=session)
        ):
            self.log.debug("DAG %s not changed structure, skipping dagrun.verify_integrity", dag_run.dag_id)
            return True
        # Refresh the DAG from the version compared above, so it matches the version given to the TIs.
        dag_run.dag = self.scheduler_dag_bag.get_dag_for_run(
            dag_run=dag_run, session=session, latest_version_id=latest_version_id
        )
        if not dag_run.dag:
            return False
        # Bulk update dag_version_id for unfinished TIs instead of loading all TIs into memory.
        # Use synchronize_session=False since we handle cache coherence via session.expire() below.
        session.execute(
            update(TI)
            .where(
                TI.dag_id == dag_run.dag_id,
                TI.run_id == dag_run.run_id,
                or_(TI.state.in_(State.unfinished), TI.state.is_(None)),
            )
            .values(dag_version_id=latest_version_id),
            execution_options={"synchronize_session": False},
        )
        # Expire task_instances relationship so next access fetches fresh data from DB
        session.expire(dag_run, ["task_instances"])
        # Verify integrity also takes care of session.flush
        dag_run.verify_integrity(dag_version_id=latest_version_id, session=session)

        return True

    def _send_dag_callbacks_to_processor(
        self,
        dag: SerializedDAG,
        callback: DagCallbackRequest | None = None,
    ) -> None:
        if callback:
            self.executor.send_callback(callback)
        else:
            self.log.debug("callback is empty")

    @provide_session
    def _handle_tasks_stuck_in_queued(self, *, session: Session = NEW_SESSION) -> None:
        """
        Handle the scenario where a task is queued for longer than `task_queued_timeout`.

        Tasks can get stuck in queued for a wide variety of reasons (e.g. celery loses
        track of a task, a cluster can't further scale up its workers, etc.), but tasks
        should not be stuck in queued for a long time.

        We will attempt to requeue the task (by revoking it from executor and setting to
        scheduled) up to 2 times before failing the task.
        """
        tasks_stuck_in_queued = self._get_tis_stuck_in_queued(session)
        for executor, stuck_tis in self._executor_to_workloads(tasks_stuck_in_queued, session).items():
            try:
                for ti in stuck_tis:
                    executor.revoke_workload(ti)
                    self._maybe_requeue_stuck_ti(
                        ti=ti,
                        session=session,
                        executor=executor,
                    )
                    session.commit()
            except NotImplementedError:
                continue

    @provide_session
    def _handle_callbacks_stuck_in_queued(self, *, session: Session = NEW_SESSION) -> None:
        """
        Handle executor callbacks queued for longer than `task_queued_timeout`.

        Each callback is revoked from its executor and failed. A routed Dag processor callback is
        replaced by a new one waiting to be routed, up to ``MAX_ROUTED_CALLBACK_TRIES``; other
        callbacks are not retried.
        """
        callbacks_stuck_in_queued = self._get_callbacks_stuck_in_queued(session)
        for executor, stuck_callbacks in self._executor_to_workloads(
            callbacks_stuck_in_queued, session
        ).items():
            try:
                for callback in stuck_callbacks:
                    callback_id = callback.id
                    output = (
                        f"Callback was in queued state for longer than {self._task_queued_timeout} seconds"
                    )
                    # The supervisor may have started the callback after it was selected. The savepoint undoes the
                    # failure if the executor cannot revoke.
                    is_routed = callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE
                    with session.begin_nested():
                        if is_routed:
                            settled = self._replace_unstarted_callback(callback, output, session=session)
                        else:
                            updated = cast(
                                "CursorResult",
                                session.execute(
                                    update(Callback)
                                    .where(Callback.id == callback_id, Callback.state == CallbackState.QUEUED)
                                    .values(state=CallbackState.FAILED, output=output)
                                    .execution_options(synchronize_session=False)
                                ),
                            )
                            settled = bool(updated.rowcount)
                        if settled:
                            executor.revoke_workload(callback)
                    session.expire(callback)
                    if settled and not is_routed:
                        self.log.info("Callback stuck in queued; marked failed. callback_id=%s", callback_id)
            except NotImplementedError:
                continue

    def _get_tis_stuck_in_queued(self, session) -> Iterable[TaskInstance]:
        """Query db for TIs that are stuck in queued."""
        return session.scalars(
            select(TI).where(
                TI.state == TaskInstanceState.QUEUED,
                TI.queued_dttm < (timezone.utcnow() - timedelta(seconds=self._task_queued_timeout)),
                TI.queued_by_job_id == self.job.id,
            )
        )

    def _get_callbacks_stuck_in_queued(self, session) -> Iterable[ExecutorCallback]:
        """Query db for executor callbacks that are stuck in queued."""
        return session.scalars(
            select(ExecutorCallback).where(
                ExecutorCallback.type == CallbackType.EXECUTOR,
                ExecutorCallback.state == CallbackState.QUEUED,
                ExecutorCallback.queued_at
                < (timezone.utcnow() - timedelta(seconds=self._task_queued_timeout)),
                ExecutorCallback.queued_by_job_id == self.job.id,
            )
        )

    def _maybe_requeue_stuck_ti(self, *, ti, session, executor):
        """
        Requeue task if it has not been attempted too many times.

        Otherwise, fail it.
        """
        coordinates = TaskCoordinateResolver(self.scheduler_dag_bag, session)
        num_times_stuck = self._get_num_times_stuck_in_queued(ti, session=session)
        if num_times_stuck < self._num_stuck_queued_retries:
            self.log.info("Task stuck in queued; will try to requeue. task_instance=%s", ti)
            session.add(
                Log(
                    event=TASK_STUCK_IN_QUEUED_RESCHEDULE_EVENT,
                    task_instance=ti,
                    extra=(
                        f"Task was in queued state for longer than {self._task_queued_timeout} "
                        "seconds; task state will be set back to scheduled."
                    ),
                )
            )
            self._reschedule_stuck_task(ti, session=session)
        else:
            self.log.info(
                "Task requeue attempts exceeded max; marking failed. task_instance=%s",
                ti,
            )
            msg = f"Task was requeued more than {self._num_stuck_queued_retries} times and will be failed."
            session.add(
                Log(
                    event="stuck in queued tries exceeded",
                    task_instance=ti,
                    extra=msg,
                )
            )

            try:
                dag = self.scheduler_dag_bag.get_dag_for_run(dag_run=ti.dag_run, session=session)
                task = dag.get_task(ti.task_id)
            except Exception:
                self.log.warning(
                    "The DAG or task could not be found. If a failure callback exists, it will not be run.",
                    exc_info=True,
                )
            else:
                if task.has_on_failure_callback:
                    if inspect(ti).detached:
                        ti = session.merge(ti)
                    _stuck_bundle_name, _stuck_bundle_version, _stuck_version_data = (
                        _resolve_ti_callback_bundle_info(ti)
                    )
                    # Backfill dag_version_id for legacy tasks (Pydantic requires uuid.UUID).
                    # Note: we cannot use `continue` here because this method is not
                    # inside a loop.  If backfilling fails we simply skip the callback.
                    if _ensure_ti_has_dag_version_id(ti, session, self.log):
                        request = TaskCallbackRequest(
                            filepath=dag.relative_fileloc or ti.dag_model.relative_fileloc or "",
                            bundle_name=_stuck_bundle_name,
                            bundle_version=_stuck_bundle_version,
                            version_data=_stuck_version_data,
                            ti=task_instance_to_runtime(
                                ti, model=TIDataModel, map_index=coordinates.public_map_index(ti)
                            ),
                            msg=msg,
                            task_started=ti.has_run_on_worker,
                            context_from_server=TIRunContext(
                                dag_run=ti.dag_run,
                                max_tries=ti.max_tries,
                                variables=[],
                                connections=[],
                                xcom_keys_to_clear=[],
                            ),
                        )
                        executor.send_callback(request)
            finally:
                ti.set_state(TaskInstanceState.FAILED, session=session)
                executor.fail(executor.get_task_key(ti))

    def _reschedule_stuck_task(self, ti: TaskInstance, session: Session):
        filter_for_tis = TI.filter_for_tis([ti])
        if filter_for_tis is None:
            return
        session.execute(
            update(TI)
            .where(filter_for_tis)
            .values(
                state=TaskInstanceState.SCHEDULED,
                queued_dttm=None,
                queued_by_job_id=None,
                scheduled_dttm=timezone.utcnow(),
            )
            .execution_options(synchronize_session=False)
        )

    @provide_session
    def _get_num_times_stuck_in_queued(self, ti: TaskInstance, *, session: Session = NEW_SESSION) -> int:
        """
        Check the Log table to see how many times a task instance has been stuck in queued.

        We can then use this information to determine whether to reschedule a task or fail it.
        """
        identity = Log.task_instance_id == ti.id
        if ti.region_id == SENTINEL_REGION_ID:
            identity = or_(
                identity,
                and_(
                    Log.task_instance_id.is_(None),
                    Log.dag_id == ti.dag_id,
                    Log.task_id == ti.task_id,
                    Log.run_id == ti.run_id,
                    Log.map_index == ti.region_index,
                    Log.try_number == ti.try_number,
                ),
            )
        last_running_time = session.scalar(
            select(Log.dttm)
            .where(
                identity,
                Log.event == "running",
            )
            .order_by(Log.dttm.desc())
            .limit(1)
        )

        statement = (
            select(func.count())
            .select_from(Log)
            .where(
                identity,
                Log.event == TASK_STUCK_IN_QUEUED_RESCHEDULE_EVENT,
            )
        )

        if last_running_time is not None:
            statement = statement.where(Log.dttm > last_running_time)

        count_result: int | None = session.scalar(statement)
        return count_result if count_result is not None else 0

    previous_ti_metrics: dict[TaskInstanceState, dict[tuple[str, str, str | None], int]] = {}

    @provide_session
    def _emit_ti_metrics(self, *, session: Session = NEW_SESSION) -> None:
        stmt = (
            select(
                TaskInstance.state,
                TaskInstance.dag_id,
                TaskInstance.task_id,
                TaskInstance.queue,
                func.count(TaskInstance.task_id).label("count"),
            )
            .filter(TaskInstance.state.in_(TI_METRIC_STATES))
            .group_by(TaskInstance.state, TaskInstance.dag_id, TaskInstance.task_id, TaskInstance.queue)
        )
        all_states_metric = session.execute(stmt).all()

        if self._multi_team:
            unique_dag_ids = {row[1] for row in all_states_metric}
            dag_id_to_team_name = self._get_team_names_for_dag_ids(unique_dag_ids, session)
        else:
            dag_id_to_team_name = {}

        for state in TI_METRIC_STATES:
            if state not in self.previous_ti_metrics:
                self.previous_ti_metrics[state] = {}

            ti_metrics = {
                (dag_id, task_id, queue): count
                for row_state, dag_id, task_id, queue, count in all_states_metric
                if row_state == state
            }

            for (dag_id, task_id, queue), count in ti_metrics.items():
                stats.gauge(
                    f"ti.{state}",
                    float(count),
                    tags=prune_dict(
                        {
                            "queue": queue,
                            "dag_id": dag_id,
                            "task_id": task_id,
                            "team_name": dag_id_to_team_name.get(dag_id),
                        }
                    ),
                )

            for prev_key in self.previous_ti_metrics[state]:
                # Reset previously exported stats that are no longer present in current metrics to zero
                if prev_key not in ti_metrics:
                    dag_id, task_id, queue = prev_key
                    stats.gauge(
                        f"ti.{state}",
                        0,
                        tags=prune_dict(
                            {
                                "queue": queue,
                                "dag_id": dag_id,
                                "task_id": task_id,
                                "team_name": dag_id_to_team_name.get(dag_id),
                            }
                        ),
                    )

            self.previous_ti_metrics[state] = ti_metrics

    @provide_session
    def _emit_dag_runs_metric(self, *, session: Session = NEW_SESSION) -> None:
        if conf.getboolean("scheduler", "dagrun_metrics_per_dag_id"):
            stmt = (
                select(DagRun.dag_id, DagRun.state, func.count().label("count"))
                .where(DagRun.state.in_([DagRunState.RUNNING, DagRunState.QUEUED]))
                .group_by(DagRun.dag_id, DagRun.state)
            )
            rows = session.execute(stmt).all()
            dag_tags = self._dag_metric_tags({dag_id for dag_id, _, _ in rows}, session=session)
            for dag_id, state, count in rows:
                metric_name = (
                    "scheduler.dagruns.running"
                    if state == DagRunState.RUNNING
                    else "scheduler.dagruns.queued"
                )
                stats.gauge(metric_name, float(count), tags=dag_tags[dag_id])
            return

        stmt = (
            select(DagRun.state, func.count().label("count"))
            .where(DagRun.state.in_([DagRunState.RUNNING, DagRunState.QUEUED]))
            .group_by(DagRun.state)
        )
        counts: dict[DagRunState, int] = {}
        for state, count in session.execute(stmt):
            counts[state] = int(count)
        stats.gauge("scheduler.dagruns.running", float(counts.get(DagRunState.RUNNING, 0)))
        stats.gauge("scheduler.dagruns.queued", float(counts.get(DagRunState.QUEUED, 0)))

    previous_schedule_overdue_metrics: dict[str, dict[str, str]] = {}

    @provide_session
    def _emit_schedule_overdue_metric(self, *, session: Session = NEW_SESSION) -> None:
        """
        Emit how long each time-scheduled Dag held back by ``max_active_runs`` has been due.

        ``DagModel.dags_needing_dagruns`` skips Dags at ``max_active_runs``, so their next run
        is never created and nothing is queued. Only Dags in that state are emitted, and a Dag
        that leaves it is reset to zero once.
        """
        now = timezone.utcnow()
        stmt = select(DM.dag_id, DM.next_dagrun_create_after).where(
            DM.is_paused == expression.false(),
            DM.is_draining == expression.false(),
            DM.is_stale == expression.false(),
            DM.has_import_errors == expression.false(),
            DM.timetable_asset_gated == expression.false(),
            DM.exceeds_max_non_backfill == expression.true(),
            DM.next_dagrun_create_after <= now,
        )
        overdue_metrics = {
            dag_id: (now - create_after).total_seconds()
            for dag_id, create_after in session.execute(stmt)
            if create_after is not None
        }

        dag_tags = self._dag_metric_tags(overdue_metrics.keys(), session=session)
        for dag_id, overdue_seconds in overdue_metrics.items():
            stats.gauge("dag.schedule_overdue_seconds", overdue_seconds, tags=dag_tags[dag_id])

        for prev_dag_id, prev_tags in self.previous_schedule_overdue_metrics.items():
            # Reset previously exported stats that are no longer present in current metrics to zero
            if prev_dag_id not in overdue_metrics:
                stats.gauge("dag.schedule_overdue_seconds", 0, tags=prev_tags)

        self.previous_schedule_overdue_metrics = dag_tags

    def _dag_metric_tags(self, dag_ids: Iterable[str], *, session: Session) -> dict[str, dict[str, str]]:
        """
        Return ``dag_id`` plus, with ``[metrics] dag_tags_in_metrics`` on, the Dag tags for each Dag.

        Matches ``DagRun.stats_tags``, for per-Dag gauges emitted without a ``DagRun``.
        """
        dag_ids = set(dag_ids)
        tags: dict[str, dict[str, str]] = {dag_id: {"dag_id": dag_id} for dag_id in dag_ids}
        if not self._dag_tags_in_metrics or not dag_ids:
            return tags
        rows = session.execute(
            select(DagTag.dag_id, DagTag.name).where(DagTag.dag_id.in_(dag_ids)).order_by(DagTag.dag_id)
        )
        for dag_id, dag_rows in groupby(rows, key=operator.itemgetter(0)):
            # Built-in keys win on collision, as in DagRun.stats_tags.
            tags[dag_id] = {**stats.build_dag_metric_tags(name for _, name in dag_rows), "dag_id": dag_id}
        return tags

    @provide_session
    def _emit_pool_metrics(self, *, session: Session = NEW_SESSION) -> None:
        from airflow.models.pool import Pool

        pools = Pool.slots_stats(session=session)
        pool_team_mapping = (
            Pool.get_name_to_team_name_mapping(list(pools.keys()), session=session)
            if self._multi_team
            else {}
        )
        for pool_name, slot_stats in pools.items():
            metric_tags: dict[str, str] = {"pool_name": normalize_pool_name_for_stats(pool_name)}
            if team := pool_team_mapping.get(pool_name):
                metric_tags["team_name"] = team
            stats.gauge("pool.open_slots", slot_stats["open"], tags=metric_tags)
            stats.gauge("pool.queued_slots", slot_stats["queued"], tags=metric_tags)
            stats.gauge("pool.running_slots", slot_stats["running"], tags=metric_tags)
            stats.gauge("pool.deferred_slots", slot_stats["deferred"], tags=metric_tags)
            stats.gauge("pool.scheduled_slots", slot_stats["scheduled"], tags=metric_tags)

    @provide_session
    def adopt_or_reset_orphaned_tasks(self, *, session: Session = NEW_SESSION) -> int:
        """
        Adopt or reset any TaskInstance in resettable state if its SchedulerJob is no longer running.

        :return: the number of TIs reset
        """
        self.log.info("Adopting or resetting orphaned tasks for active dag runs")
        timeout = conf.getint("scheduler", "scheduler_health_check_threshold")

        for attempt in run_with_db_retries(logger=self.log):
            with attempt:
                self.log.debug(
                    "Running SchedulerJob.adopt_or_reset_orphaned_tasks with retries. Try %d of %d",
                    attempt.retry_state.attempt_number,
                    MAX_DB_RETRIES,
                )
                self.log.debug("Calling SchedulerJob.adopt_or_reset_orphaned_tasks method")
                try:
                    result = session.execute(
                        update(Job)
                        .where(
                            Job.job_type == "SchedulerJob",
                            Job.state == JobState.RUNNING,
                            Job.latest_heartbeat < (timezone.utcnow() - timedelta(seconds=timeout)),
                        )
                        .values(state=JobState.FAILED)
                    )
                    num_failed: int = getattr(result, "rowcount", 0)

                    if num_failed:
                        self.log.info("Marked %d SchedulerJob instances as failed", num_failed)
                        stats.incr(self.__class__.__name__.lower() + "_end", num_failed)

                    # Separate from the SchedulerJob update above so that log line and metric keep
                    # counting only schedulers. Catches ExecutorJob rows left running when their
                    # owning scheduler is killed before _end_executor_jobs can close them.
                    session.execute(
                        update(Job)
                        .where(
                            Job.job_type == EXECUTOR_JOB_TYPE,
                            Job.state == JobState.RUNNING,
                            Job.latest_heartbeat < (timezone.utcnow() - timedelta(seconds=timeout)),
                        )
                        .values(state=JobState.FAILED, end_date=timezone.utcnow())
                    )

                    # Every column but executor_config, next_method and next_kwargs, and the Dag runs from
                    # the join: executors' adoption code and the code below read various columns, and each
                    # one left to a lazy load would cost a query per task instance while the jobs are locked.
                    query = (
                        select(TI)
                        .where(TI.state.in_(State.adoptable_states))
                        .join(TI.queued_by_job)
                        .where(Job.state.is_distinct_from(JobState.RUNNING))
                        .join(TI.dag_run)
                        .where(DagRun.state == DagRunState.RUNNING)
                        .options(
                            # Deferred: only the reset and some executors' adoption code read it.
                            defer(TI.executor_config),
                            # Deferred: trigger payloads can be large, and the successor of a reset clears them.
                            defer(TI.next_method),
                            defer(TI.next_kwargs),
                            # Its JSON columns would be repeated for each of the run's task instances.
                            contains_eager(TI.dag_run).defer(DagRun.conf).defer(DagRun.context_carrier),
                        )
                    )

                    # Lock these rows, so that another scheduler can't try and adopt these too
                    tis_to_adopt_or_reset_query = with_row_locks(
                        query, of=TI, session=session, skip_locked=True
                    )
                    tis_to_adopt_or_reset: list[TaskInstance] = list(
                        session.scalars(tis_to_adopt_or_reset_query)
                    )

                    to_reset: list[TaskInstance] = []
                    exec_to_tis = self._executor_to_workloads(tis_to_adopt_or_reset, session)
                    for executor, tis in exec_to_tis.items():
                        to_reset.extend(executor.try_adopt_task_instances(tis))

                    reset_tis_message = [repr(ti) for ti in to_reset]
                    declined = set(to_reset)
                    adopted = [ti for ti in tis_to_adopt_or_reset if ti not in declined]
                    # The row locks taken above must last until the commit, or another scheduler could
                    # adopt or reset these task instances too, so the reset is not split into several
                    # transactions. Other schedulers wait on the jobs marked failed above until then,
                    # hence a bulk reset: a dead scheduler can leave thousands of task instances.
                    TI._reset_orphaned_attempts(to_reset, session=session)
                    self._record_adoption(adopted, session=session)

                    stats.incr("scheduler.orphaned_tasks.cleared", len(to_reset))
                    stats.incr("scheduler.orphaned_tasks.adopted", len(adopted))
                    if to_reset:
                        task_instance_str = "\n\t".join(reset_tis_message)
                        self.log.info(
                            "Reset the following %s orphaned TaskInstances:\n\t%s",
                            len(to_reset),
                            task_instance_str,
                        )

                    # Issue SQL/finish "Unit of Work", but let @provide_session
                    # commit (or if passed a session, let caller decide when to commit
                    session.flush()
                except OperationalError:
                    session.rollback()
                    raise

        return len(to_reset)

    def _record_adoption(self, tis: Sequence[TI], *, session: Session) -> None:
        """Make this scheduler's job the owner of adopted task instances, with one UPDATE per batch."""
        now = timezone.utcnow()
        for batch in chunks(list(tis), _ADOPTED_TI_UPDATE_CHUNK_SIZE):
            # Task instances that never sent a heartbeat (queued ones, or ones from Airflow 2) get one now.
            session.execute(
                update(TI)
                .where(TI.id.in_([ti.id for ti in batch]))
                .values(
                    queued_by_job_id=self.job.id,
                    last_heartbeat_at=func.coalesce(
                        TI.last_heartbeat_at, literal(now, TI.last_heartbeat_at.type)
                    ),
                    updated_at=now,
                )
                .execution_options(synchronize_session=False)
            )
            # The objects hold the values written, as after a flush.
            for ti in batch:
                set_committed_value(ti, "queued_by_job_id", self.job.id)
                set_committed_value(ti, "updated_at", now)
                if ti.last_heartbeat_at is None:
                    set_committed_value(ti, "last_heartbeat_at", now)
            # Dag runs from Airflow 2 may have no conf: they get an empty one.
            runs = {ti.dag_run.id: ti.dag_run for ti in batch}
            for run_id, run_conf in session.execute(
                select(DagRun.id, DagRun.conf).where(DagRun.id.in_(list(runs)))
            ):
                set_committed_value(runs[run_id], "conf", run_conf)
                if run_conf is None:
                    runs[run_id].conf = {}

    @provide_session
    def check_trigger_timeouts(
        self, max_retries: int = MAX_DB_RETRIES, *, session: Session = NEW_SESSION
    ) -> None:
        """Mark any "deferred" task as failed if the trigger or execution timeout has passed."""
        for attempt in run_with_db_retries(max_retries, logger=self.log):
            with attempt:
                result = session.execute(
                    update(TI)
                    .where(
                        TI.state == TaskInstanceState.DEFERRED,
                        TI.trigger_timeout < timezone.utcnow(),
                    )
                    .values(
                        state=TaskInstanceState.SCHEDULED,
                        next_method=TRIGGER_FAIL_REPR,
                        next_kwargs={"error": TriggerFailureReason.TRIGGER_TIMEOUT},
                        scheduled_dttm=timezone.utcnow(),
                        trigger_id=None,
                    )
                )
                num_timed_out_tasks = getattr(result, "rowcount", 0)
                if num_timed_out_tasks:
                    self.log.info("Timed out %i deferred tasks without fired triggers", num_timed_out_tasks)

    @provide_session
    def check_awaiting_input_timeouts(
        self, max_retries: int = MAX_DB_RETRIES, *, session: Session = NEW_SESSION
    ) -> None:
        """
        Resolve Human-in-the-loop tasks parked in AWAITING_INPUT whose response deadline has passed.

        This is the scheduler-side liveness guarantee for HITL and runs independently of the
        triggerer. For each timed-out task instance: if a response arrived just before the deadline,
        resume with it; otherwise, if the request defines defaults, write the defaults as the
        response and resume to success; otherwise fail the task (mirroring ``check_trigger_timeouts``).
        """
        for attempt in run_with_db_retries(max_retries, logger=self.log):
            with attempt:
                now = timezone.utcnow()
                query = (
                    select(TI)
                    .where(
                        TI.state == TaskInstanceState.AWAITING_INPUT,
                        TI.trigger_timeout < now,
                    )
                    .options(joinedload(TI.hitl_detail))
                    # Bound the batch so a single scheduler tick cannot lock/process an unbounded
                    # backlog of timed-out tasks (which would block concurrent responses/clears);
                    # any remaining rows are handled on subsequent ticks.
                    .limit(100)
                )
                # Lock only the TI rows (of=TI) so HA schedulers don't double-resolve, and so the
                # FOR UPDATE is not applied to the nullable side of the hitl_detail outer join.
                query = with_row_locks(query, of=TI, session=session, skip_locked=True)
                timed_out_tis = session.scalars(query).all()
                if not timed_out_tis:
                    return

                num_resolved = 0
                num_failed = 0
                num_unresumable = 0
                for ti in timed_out_tis:
                    hitl_detail = ti.hitl_detail
                    resuming = True
                    if hitl_detail is not None and hitl_detail.responded_at is not None:
                        # A response landed just before the deadline; resume with it.
                        handle_event_submit(
                            TriggerEvent(hitl_detail.as_resume_event_payload(timedout=False)),
                            task_instance=ti,
                            session=session,
                        )
                    elif hitl_detail is not None and hitl_detail.defaults is not None:
                        # Apply the configured defaults as the response, then resume to success.
                        hitl_detail.chosen_options = list(hitl_detail.defaults)
                        hitl_detail.params_input = {
                            key: value["value"] if isinstance(value, dict) and "value" in value else value
                            for key, value in (hitl_detail.params or {}).items()
                        }
                        hitl_detail.responded_by = None
                        hitl_detail.responded_at = now
                        session.add(hitl_detail)
                        handle_event_submit(
                            TriggerEvent(hitl_detail.as_resume_event_payload(timedout=True)),
                            task_instance=ti,
                            session=session,
                        )
                    else:
                        # No defaults and no response: resume into execute_complete with a timeout
                        # failure event so the operator raises HITLTimeoutError (matching the old
                        # trigger path), rather than a generic deferral-timeout failure.
                        handle_event_submit(
                            TriggerEvent(
                                {
                                    "error": "The Human-in-the-loop response timeout has passed "
                                    "without a response.",
                                    "error_type": "timeout",
                                }
                            ),
                            task_instance=ti,
                            session=session,
                        )
                        resuming = False

                    # ``handle_event_submit`` routes a task instance it could not process to
                    # ``__fail__`` instead of resuming it. That is neither of the outcomes the
                    # branches above intended, so it is counted on its own rather than being
                    # reported as resolved.
                    if ti.next_method == TRIGGER_FAIL_REPR:
                        num_unresumable += 1
                    elif resuming:
                        num_resolved += 1
                    else:
                        num_failed += 1

                # Flush within the retry block so both branches persist consistently (the defaults
                # branch already flushes via handle_event_submit; the fail branch relies on this).
                session.flush()
                if num_resolved or num_failed or num_unresumable:
                    self.log.info(
                        "AWAITING_INPUT timeout sweep: %i resolved (response/defaults), %i failed, "
                        "%i could not be resumed",
                        num_resolved,
                        num_failed,
                        num_unresumable,
                    )

    # [START find_and_purge_task_instances_without_heartbeats]
    def _find_and_purge_task_instances_without_heartbeats(self) -> None:
        """
        Find and purge task instances without heartbeats.

        Task instances that failed to heartbeat for too long, or
        have a no-longer-running LocalTaskJob will be failed by the scheduler.

        A TaskCallbackRequest is also created for the killed task instance to be
        handled by the DAG processor, and the executor is informed to no longer
        count the task instance as running when it calculates parallelism.
        """
        with create_session() as session:
            if task_instances_without_heartbeats := self._find_task_instances_without_heartbeats(
                session=session
            ):
                stats.incr(
                    "scheduler.zombies.detected",
                    len(task_instances_without_heartbeats),
                    tags={"reason": "heartbeat_timeout"},
                )
                self._purge_task_instances_without_heartbeats(
                    task_instances_without_heartbeats, session=session
                )

    def _find_task_instances_without_heartbeats(self, *, session: Session) -> list[TI]:
        self.log.debug("Finding 'running' jobs without a recent heartbeat")
        limit_dttm = timezone.utcnow() - timedelta(seconds=self._task_instance_heartbeat_timeout_secs)
        asset_loader, alias_loader = _eager_load_dag_run_for_validation()
        query = (
            select(TI)
            .options(selectinload(TI.dag_model))
            .options(asset_loader)
            .options(alias_loader)
            .options(joinedload(TI.dag_run).selectinload(DagRun.created_dag_version))
            .options(selectinload(TI.dag_version))
            .with_hint(TI, "USE INDEX (ti_state)", dialect_name="mysql")
            .join(DM, TI.dag_id == DM.dag_id)
            .where(
                TI.state.in_((TaskInstanceState.RUNNING, TaskInstanceState.RESTARTING)),
                TI.last_heartbeat_at < limit_dttm,
            )
            .where(TI.queued_by_job_id == self.job.id)
        )
        run_query = (
            select(DagRun.dag_id, DagRun.run_id)
            .where(
                tuple_(DagRun.dag_id, DagRun.run_id).in_(
                    query.where(regional_expression(TI)).with_only_columns(TI.dag_id, TI.run_id).distinct()
                )
            )
            .order_by(DagRun.dag_id, DagRun.run_id)
        )
        locked_runs = list(
            session.execute(with_row_locks(run_query, of=DagRun, session=session, skip_locked=True))
        )
        query = query.where(or_(~regional_expression(TI), tuple_(TI.dag_id, TI.run_id).in_(locked_runs)))
        # Lock the rows (FOR UPDATE, of=TI so the FOR UPDATE isn't applied to the joined dag_model)
        # so a worker can't commit a terminal state on the same TI between this scan and the
        # handle_failure() in the purge that follows in the same transaction. skip_locked keeps HA
        # schedulers from blocking on each other. _purge_task_instances_without_heartbeats still
        # revalidates each row's state before acting, as defense in depth.
        query = with_row_locks(query, of=TI, session=session, skip_locked=True)
        task_instances_without_heartbeats = list(session.scalars(query))
        if task_instances_without_heartbeats:
            self.log.warning(
                "Failing %s TIs without heartbeat after %s",
                len(task_instances_without_heartbeats),
                limit_dttm,
            )
        return list(task_instances_without_heartbeats)

    def _purge_task_instances_without_heartbeats(
        self, task_instances_without_heartbeats: list[TI], *, session: Session
    ) -> None:
        coordinates = TaskCoordinateResolver(self.scheduler_dag_bag, session)
        if self._multi_team:
            unique_dag_ids = {ti.dag_id for ti in task_instances_without_heartbeats}
            dag_id_to_team_name = self._get_team_names_for_dag_ids(unique_dag_ids, session)
        else:
            dag_id_to_team_name = {}

        for ti in task_instances_without_heartbeats:
            # The scan locked this row (FOR UPDATE / skip_locked), but revalidate against the
            # committed state before emitting any side effect: a worker can commit a terminal state
            # (e.g. SUCCESS) around the same time the scan runs. Failing the TI here would clobber
            # that terminal state and emit a spurious failure callback. Mirrors the lock-then-recheck
            # guard in process_executor_events.
            ti.refresh_from_db(session=session)
            if ti.state not in (TaskInstanceState.RUNNING, TaskInstanceState.RESTARTING):
                self.log.info(
                    "Task instance %s is no longer running (state=%s); skipping heartbeat-timeout purge",
                    ti,
                    ti.state,
                )
                continue

            if team_name := dag_id_to_team_name.get(ti.dag_id):
                ti.dag_run._team_name = team_name

            task_instance_heartbeat_timeout_message_details = (
                self._generate_task_instance_heartbeat_timeout_message_details(
                    ti, task=self._find_task_to_display(coordinates, ti)
                )
            )
            msg = str(task_instance_heartbeat_timeout_message_details)

            # Load the serialized task, mirroring how process_executor_events' external-kill path
            # loads it, so handle_failure() below can see fail_fast (ti.task.dag.fail_fast) instead
            # of silently skipping it, and so email/callback gating below can check the real task
            # definition. Unlike that path, there's no executor-reported state to fall back to here,
            # so a load failure still falls through to fail the TI below, just without task context.
            dag = None
            try:
                dag = self.scheduler_dag_bag.get_dag_for_run(dag_run=ti.dag_run, session=session)
                if not dag:
                    raise DagNotFound(f"DAG '{ti.dag_id}' not found in serialized_dag table")
                task = dag.get_task(ti.task_id)
            except Exception:
                self.log.exception(
                    "Could not load task for heartbeat-timed-out task instance %s; "
                    "continuing without fail_fast/email context",
                    ti,
                )
                task = None
            ti.task = task

            session.add(
                Log(
                    event="heartbeat timeout",
                    task_instance=ti,
                    extra=(
                        f"Task did not emit heartbeat within time limit ({self._task_instance_heartbeat_timeout_secs} "
                        "seconds) and will be terminated. "
                        "See https://airflow.apache.org/docs/apache-airflow/"
                        "stable/core-concepts/tasks.html#task-instance-heartbeat-timeout"
                    ),
                )
            )
            self.log.error(
                "Detected a task instance without a heartbeat: %s "
                "(See https://airflow.apache.org/docs/apache-airflow/"
                "stable/core-concepts/tasks.html#task-instance-heartbeat-timeout)",
                ti,
            )
            task_callback_type = (
                TaskInstanceState.UP_FOR_RETRY if ti.is_eligible_to_retry() else TaskInstanceState.FAILED
            )

            bundle_name, bundle_version, version_data = _resolve_ti_callback_bundle_info(ti)
            # Missing callback metadata must not prevent a cleared attempt from being released.
            has_callback_version = _ensure_ti_has_dag_version_id(ti, session, self.log)
            if not has_callback_version and ti.state != TaskInstanceState.RESTARTING:
                continue
            callback_map_index = None
            if has_callback_version:
                try:
                    # public_map_index falls back to stored region data, so only get_task can tell
                    # that the pinned definition is gone.
                    coordinates.get_task(ti.dag_id, ti.run_id, ti.task_id, dag_version_id=ti.dag_version_id)
                except (TaskNotFound, ValueError):
                    self.log.warning(
                        "Skipping heartbeat callback for %s: pinned task definition is missing", ti
                    )
                else:
                    callback_map_index = coordinates.public_map_index(ti)
            if callback_map_index is not None:
                callback_filepath = (
                    (dag.relative_fileloc if dag else None) or ti.dag_model.relative_fileloc or ""
                )
                context_from_server = TIRunContext(
                    dag_run=DRDataModel.model_validate(ti.dag_run, from_attributes=True),
                    max_tries=ti.max_tries,
                    variables=[],
                    connections=[],
                    xcom_keys_to_clear=[],
                )
                request = TaskCallbackRequest(
                    filepath=callback_filepath,
                    bundle_name=bundle_name,
                    bundle_version=bundle_version,
                    version_data=version_data,
                    ti=task_instance_to_runtime(ti, model=TIDataModel, map_index=callback_map_index),
                    msg=msg,
                    task_callback_type=task_callback_type,
                    context_from_server=context_from_server,
                )
                self.executor.send_callback(request)

                # This purge path leaves the executor's own "task finished but TI still looked queued"
                # handling in process_executor_events unreachable for this TI once handle_failure() below
                # moves it out of RUNNING, so the email notification has to be sent from here directly.
                if task is not None and task.email and (task.email_on_failure or task.email_on_retry):
                    self.executor.send_callback(
                        EmailRequest(
                            filepath=callback_filepath,
                            bundle_name=bundle_name,
                            bundle_version=bundle_version,
                            version_data=version_data,
                            ti=task_instance_to_runtime(ti, model=TIDataModel, map_index=callback_map_index),
                            msg=msg,
                            email_type=(
                                "retry" if task_callback_type == TaskInstanceState.UP_FOR_RETRY else "failure"
                            ),
                            context_from_server=context_from_server,
                        )
                    )

            failed_id, failed_coordinates = ti.id, ti.key
            if ti.state == TaskInstanceState.RESTARTING:
                ti.notify_failure(error=msg)
                ti.complete_restart(session=session)
            else:
                ti.handle_failure(error=msg, session=session)
            executor = self._try_to_load_executor(
                ti, session, team_name=dag_id_to_team_name.get(ti.dag_id, NOTSET)
            )
            if executor is None:
                self.log.warning(
                    "Cannot clean up task instance without heartbeat %r with non-existent executor %s",
                    ti,
                    ti.executor,
                )
                continue
            failed_key = (
                TaskInstanceUuid(failed_id) if executor.supports_task_instance_uuid else failed_coordinates
            )
            executor.change_state(failed_key, TaskInstanceState.FAILED, remove_running=True)
            stats.incr(
                "task_instances_without_heartbeats_killed",
                tags=prune_dict(
                    {
                        "dag_id": ti.dag_id,
                        "task_id": ti.task_id,
                        "team_name": dag_id_to_team_name.get(ti.dag_id),
                    }
                ),
            )

    # [END find_and_purge_task_instances_without_heartbeats]

    @staticmethod
    def _find_task_to_display(coordinates: TaskCoordinateResolver, ti: TI) -> Operator | None:
        """Find the definition that tells a log message how to name an instance, only where it matters."""
        return None if ti.region_id == SENTINEL_REGION_ID else coordinates.find_task(ti)

    @staticmethod
    def _generate_task_instance_heartbeat_timeout_message_details(
        ti: TI, task: Operator | None = None
    ) -> dict[str, Any]:
        task_instance_heartbeat_timeout_message_details: dict[str, Any] = {
            "DAG Id": ti.dag_id,
            "Task Id": ti.task_id,
            "Run Id": ti.run_id,
        }

        for name, value in ti.get_display_coordinates(task=task).items():
            task_instance_heartbeat_timeout_message_details[name.replace("_", " ").title()] = value
        if ti.hostname:
            task_instance_heartbeat_timeout_message_details["Hostname"] = ti.hostname
        if ti.external_executor_id:
            task_instance_heartbeat_timeout_message_details["External Executor Id"] = ti.external_executor_id

        return task_instance_heartbeat_timeout_message_details

    @provide_session
    def _remove_unreferenced_triggers(self, *, session: Session = NEW_SESSION) -> None:
        """Remove triggers that are no longer used by anything."""
        unreferenced = (
            ~exists(select(AssetWatcherModel.trigger_id).where(AssetWatcherModel.trigger_id == Trigger.id)),
            ~exists(select(Callback.trigger_id).where(Callback.trigger_id == Trigger.id)),
            ~exists(select(TaskInstance.trigger_id).where(TaskInstance.trigger_id == Trigger.id)),
        )
        Trigger._finish_or_delete_unreferenced(unreferenced, session=session)

    def _report_partition_cap_backlog(self) -> None:
        """Log and audit the Dags in the pending partitioned Dag run backlog above the per-tick cap."""
        with create_session() as session:
            backlogs_per_dag = {
                dag_id: count
                for dag_id, count in session.execute(
                    select(AssetPartitionDagRun.target_dag_id, func.count())
                    .select_from(AssetPartitionDagRun)
                    .join(DagModel, DagModel.dag_id == AssetPartitionDagRun.target_dag_id)
                    .where(*_build_pending_partitioned_apdr_filters())
                    .group_by(AssetPartitionDagRun.target_dag_id)
                )
            }
            backlog_total = sum(backlogs_per_dag.values())
            if backlog_total <= self._max_partition_dag_runs_per_loop:
                self._partition_cap_reported_dag_ids.clear()
                return

            sorted_dag_ids = sorted(backlogs_per_dag, key=lambda dag_id: (-backlogs_per_dag[dag_id], dag_id))
            displayed_dag_ids = sorted_dag_ids[:MAX_PARTITION_CAP_BACKLOG_DAG_IDS_LOGGED]
            new_dag_ids = [
                dag_id for dag_id in displayed_dag_ids if dag_id not in self._partition_cap_reported_dag_ids
            ]
            log_cap_reached = self.log.warning if new_dag_ids else self.log.debug
            log_cap_reached(
                (
                    "Pending partitioned Dag runs exceed the per-tick cap; they are evaluated in "
                    "rotation, up to the cap per tick, so a satisfied one can wait several ticks"
                ),
                cap=self._max_partition_dag_runs_per_loop,
                backlog_total=backlog_total,
                dag_ids=displayed_dag_ids,
            )
            session.add_all(
                Log(
                    event="partition Dag run cap reached",
                    dag_id=dag_id,
                    owner="scheduler",
                    owner_display_name="Scheduler",
                    extra=(
                        f"This Dag has {backlogs_per_dag[dag_id]} pending partitioned Dag runs and "
                        f"{backlog_total} are pending across all Dags, above the internal per-tick cap "
                        f"of {self._max_partition_dag_runs_per_loop}; pending runs are counted whether "
                        f"or not their partitions are satisfied yet. They are evaluated in rotation, "
                        f"up to the cap per tick, so a run whose partitions are satisfied can wait "
                        f"several ticks before its Dag run is created."
                    ),
                )
                for dag_id in new_dag_ids
            )
        # Must follow the commit above: a failed write leaves these Dags unreported so the next run retries.
        self._partition_cap_reported_dag_ids.update(new_dag_ids)

    @provide_session
    def _update_asset_orphanage(self, *, session: Session = NEW_SESSION) -> None:
        """
        Check assets orphanization and update their active entry.

        An orphaned asset is no longer referenced in any DAG schedule parameters,
        task outlets, task inlets, or alias associations. Active assets (non-orphaned)
        have entries in AssetActive and must have unique names and URIs.

        :seealso: :meth:`AssetModelOperation.activate_assets_if_possible`.
        """
        referenced = or_(
            exists().where(DagScheduleAssetReference.asset_id == AssetModel.id),
            exists().where(TaskOutletAssetReference.asset_id == AssetModel.id),
            exists().where(TaskInletAssetReference.asset_id == AssetModel.id),
            # An asset materialized from an ``AssetAlias`` outlet is referenced only through
            # the alias association, not the schedule/outlet/inlet tables. Treat it as referenced so it
            # is activated (and shown in the UI) instead of being orphaned. See #58058.
            exists().where(alias_association_table.c.asset_id == AssetModel.id),
        )
        orphan_query = select(AssetModel.name, AssetModel.uri).where(~referenced).subquery()
        activate_query = select(AssetModel.name, AssetModel.uri).where(referenced).subquery()

        self._orphan_unreferenced_assets(orphan_query, session=session)
        self._activate_referenced_assets(activate_query, session=session)
        self._cleanup_orphaned_asset_state_store(session=session)
        self._remove_watchers_of_unscheduled_assets(session=session)

    @staticmethod
    def _orphan_unreferenced_assets(assets_query: Subquery, *, session: Session) -> None:
        deleted_orphaned_assets = session.execute(
            delete(AssetActive).where(
                exists().where(
                    and_(AssetActive.name == assets_query.c.name, AssetActive.uri == assets_query.c.uri)
                )
            )
        )

        stats.gauge("asset.orphaned", max(getattr(deleted_orphaned_assets, "rowcount", 0), 0))

    @staticmethod
    def _activate_referenced_assets(assets_query: Subquery, *, session: Session) -> None:
        active_assets_query = select(AssetActive.name, AssetActive.uri).join(
            assets_query,
            and_(AssetActive.name == assets_query.c.name, AssetActive.uri == assets_query.c.uri),
        )

        active_assets = session.execute(active_assets_query).all()

        active_name_to_uri: dict[str, str] = {name: uri for name, uri in active_assets}
        active_uri_to_name: dict[str, str] = {uri: name for name, uri in active_assets}

        def _generate_warning_message(
            offending: AssetModel, attr: str, value: str
        ) -> Iterator[tuple[str, str]]:
            offending_references = itertools.chain(
                offending.scheduled_dags,
                offending.producing_tasks,
                offending.consuming_tasks,
            )
            for ref in offending_references:
                yield (
                    ref.dag_id,
                    (
                        "Cannot activate asset "
                        f'Asset(name="{offending.name}", uri="{offending.uri}", group="{offending.group}"); '
                        f"{attr} is already associated to {value!r}"
                    ),
                )

        def _activate_assets_generate_warnings() -> Iterator[tuple[str, str]]:
            incoming_name_to_uri: dict[str, str] = {}
            incoming_uri_to_name: dict[str, str] = {}

            inactive_assets_query = (
                select(AssetModel)
                .join(
                    assets_query,
                    and_(
                        assets_query.c.name == AssetModel.name,
                        assets_query.c.uri == AssetModel.uri,
                    ),
                )
                .where(
                    ~exists().where(AssetActive.name == AssetModel.name, AssetActive.uri == AssetModel.uri)
                )
            )

            for asset in session.scalars(inactive_assets_query):
                existing_uri = active_name_to_uri.get(asset.name) or incoming_name_to_uri.get(asset.name)
                if existing_uri is not None and existing_uri != asset.uri:
                    yield from _generate_warning_message(asset, "name", existing_uri)
                    continue
                existing_name = active_uri_to_name.get(asset.uri) or incoming_uri_to_name.get(asset.uri)
                if existing_name is not None and existing_name != asset.name:
                    yield from _generate_warning_message(asset, "uri", existing_name)
                    continue
                incoming_name_to_uri[asset.name] = asset.uri
                incoming_uri_to_name[asset.uri] = asset.name
                session.add(AssetActive.for_asset(asset))

        warnings_to_have = {
            dag_id: DagWarning(
                dag_id=dag_id,
                warning_type=DagWarningType.ASSET_CONFLICT,
                message="\n".join([message for _, message in group]),
            )
            for dag_id, group in groupby(
                sorted(_activate_assets_generate_warnings()), key=operator.itemgetter(0)
            )
        }

        session.execute(
            delete(DagWarning).where(
                DagWarning.warning_type == DagWarningType.ASSET_CONFLICT,
                DagWarning.dag_id.not_in(warnings_to_have),
            )
        )
        existing_warned_dag_ids: set[str] = set(
            session.scalars(
                select(DagWarning.dag_id).where(
                    DagWarning.warning_type == DagWarningType.ASSET_CONFLICT,
                    DagWarning.dag_id.in_(warnings_to_have),
                )
            )
        )
        for dag_id, warning in warnings_to_have.items():
            if dag_id in existing_warned_dag_ids:
                session.merge(warning)
                continue
            session.add(warning)
            existing_warned_dag_ids.add(warning.dag_id)

    @staticmethod
    def _cleanup_orphaned_asset_state_store(*, session: Session) -> None:
        """
        Delete asset_state_store rows for assets no longer active in any Dag.

        When _orphan_unreferenced_assets removes an asset from asset_active, its
        asset_state_store rows become unreachable — no task can write to them anymore.
        This runs in the same pass as asset orphanage to keep the table clean.
        """
        active_asset_ids = select(AssetModel.id).join(
            AssetActive,
            (AssetActive.name == AssetModel.name) & (AssetActive.uri == AssetModel.uri),
        )
        session.execute(
            delete(AssetStateStoreModel).where(AssetStateStoreModel.asset_id.not_in(active_asset_ids))
        )

    @staticmethod
    def _remove_watchers_of_unscheduled_assets(*, session: Session) -> None:
        """
        Delete the watchers of assets that only stale Dags, or no Dag at all, are scheduled on.

        The Dag processor updates an asset's watchers while it parses a Dag file, so once the file is
        removed no parse may come to drop them, and their triggers would keep running.
        :meth:`_remove_unreferenced_triggers` then cleans up the triggers.

        A Dag that is stale because its file fails to import still counts: the next good parse brings
        it back, and its watchers keep their state, such as being paused, in the meantime.
        """
        session.execute(
            delete(AssetWatcherModel)
            .where(
                ~exists().where(
                    DagScheduleAssetReference.asset_id == AssetWatcherModel.asset_id,
                    DagScheduleAssetReference.dag_id == DagModel.dag_id,
                    or_(~DagModel.is_stale, DagModel.has_import_errors.is_(True)),
                )
            )
            .execution_options(synchronize_session=False)
        )

    def _enqueue_connection_tests(self, *, session: Session) -> None:
        """
        Enqueue pending connection tests to executors that support them.

        ``max_concurrency`` is per-scheduler, not global: with N HA schedulers
        the worst-case per-tick dispatch is ``N * max_concurrency``. Connection
        tests are user-initiated and rare, so the overshoot self-corrects via
        the reaper. For a true global cap, wrap the budget+claim below in a
        sentinel-row ``SELECT ... FOR UPDATE``.
        """
        max_concurrency = conf.getint("connection_test", "max_concurrency", fallback=4)
        timeout = conf.getint("connection_test", "timeout", fallback=60)

        active_count = (
            session.scalar(
                select(func.count(ConnectionTestRequest.id)).where(
                    ConnectionTestRequest.state.in_(DISPATCHED_STATES)
                )
            )
            or 0
        )
        pending_count = (
            session.scalar(
                select(func.count(ConnectionTestRequest.id)).where(
                    ConnectionTestRequest.state == ConnectionTestState.PENDING
                )
            )
            or 0
        )
        stats.gauge("connection_test.active", active_count)
        stats.gauge("connection_test.pending", pending_count)

        budget = max_concurrency - active_count
        if budget <= 0:
            return

        pending_stmt = (
            select(ConnectionTestRequest)
            .where(ConnectionTestRequest.state == ConnectionTestState.PENDING)
            .order_by(ConnectionTestRequest.created_at)
            .limit(budget)
        )
        pending_stmt = with_row_locks(pending_stmt, session, of=ConnectionTestRequest, skip_locked=True)
        pending_tests = session.scalars(pending_stmt).all()

        if not pending_tests:
            return

        dispatch_timer = stats.timer("connection_test.dispatch_duration")
        dispatch_timer.start()
        for ct in pending_tests:
            team_name = ct.team_name if self._multi_team else None
            executor = self._try_to_load_executor(ct, session, team_name=team_name)
            if executor is None:
                reason = f"No executor matches '{ct.executor}'"
                ct.state = ConnectionTestState.FAILED
                ct.result_message = reason
                self.log.warning("Failing connection test %s: %s", ct.id, reason)
                continue
            if workloads.WorkloadType.TEST_CONNECTION not in executor.supported_workload_types:
                exec_name = executor.name
                name = ct.executor or (exec_name and (exec_name.alias or exec_name.module_path))
                reason = f"Executor '{name}' does not support connection testing"
                ct.state = ConnectionTestState.FAILED
                ct.result_message = reason
                self.log.warning("Failing connection test %s: %s", ct.id, reason)
                continue

            workload = workloads.TestConnection.make(
                connection_test_id=ct.id,
                connection_id=ct.connection_id,
                timeout=timeout,
                queue=ct.queue,
                team_name=team_name,
                generator=executor.jwt_generator,
            )
            executor.queue_workload(workload, session=session)
            ct.state = ConnectionTestState.QUEUED

        dispatch_timer.stop(send=True)
        session.flush()

    @provide_session
    def _reap_stale_connection_tests(self, *, session: Session = NEW_SESSION) -> None:
        """Mark connection tests that have exceeded their timeout as FAILED."""
        timeout = conf.getint("connection_test", "timeout", fallback=60)
        grace_period = max(30, timeout // 2)
        cutoff = timezone.utcnow() - timedelta(seconds=timeout + grace_period)

        stale_stmt = select(ConnectionTestRequest).where(
            ConnectionTestRequest.state.in_(CONNECTION_TEST_ACTIVE_STATES),
            ConnectionTestRequest.updated_at < cutoff,
        )
        stale_stmt = with_row_locks(stale_stmt, session, of=ConnectionTestRequest, skip_locked=True)
        stale_tests = session.scalars(stale_stmt).all()

        for ct in stale_tests:
            prior_state = ct.state
            ct.state = ConnectionTestState.FAILED
            if prior_state == ConnectionTestState.PENDING:
                ct.result_message = (
                    f"Connection test expired in PENDING before any executor picked it up "
                    f"(exceeded {timeout}s + {grace_period}s grace)"
                )
            elif prior_state == ConnectionTestState.QUEUED:
                ct.result_message = (
                    f"Connection test was queued but never started before timeout "
                    f"(exceeded {timeout}s + {grace_period}s grace)"
                )
            else:
                ct.result_message = f"Connection test timed out (exceeded {timeout}s + {grace_period}s grace)"
            prior_state_value = ConnectionTestState(prior_state).value
            self.log.warning(
                "Reaped stale connection test %s (connection_id=%s, prior_state=%s, team=%s)",
                ct.id,
                ct.connection_id,
                prior_state_value,
                ct.team_name,
            )
            stats.incr(
                "connection_test.reaped",
                tags=prune_dict(
                    {
                        "prior_state": prior_state_value,
                        "team_name": ct.team_name if self._multi_team else None,
                    }
                ),
            )
            key = ConnectionTestKey(id=str(ct.id))
            for executor in self.executors:
                if workloads.WorkloadType.TEST_CONNECTION in executor.supported_workload_types:
                    executor.fail_connection_test(key)

        session.flush()

    def _executor_to_workloads(
        self,
        workloads: Iterable[SchedulerWorkload],
        session,
        dag_id_to_team_name: dict[str, str | None] | None = None,
    ) -> dict[BaseExecutor, list[SchedulerWorkload]]:
        """Organize workloads into lists per their respective executor."""
        workloads_iter: Iterable[SchedulerWorkload]
        if self._multi_team:
            if dag_id_to_team_name is None:
                if isinstance(workloads, list):
                    workloads_list = workloads
                else:
                    workloads_list = list(workloads)
                if workloads_list:
                    dag_id_to_team_name = self._get_team_names_for_dag_ids(
                        {
                            dag_id
                            for workload in workloads_list
                            if (dag_id := workload.get_dag_id()) is not None
                        },
                        session,
                    )
                else:
                    dag_id_to_team_name = {}
                workloads_iter = workloads_list
            else:
                workloads_iter = workloads
        else:
            dag_id_to_team_name = {}
            workloads_iter = workloads

        _executor_to_workloads: defaultdict[BaseExecutor, list[SchedulerWorkload]] = defaultdict(list)
        for workload in workloads_iter:
            _dag_id = workload.get_dag_id()
            _team = dag_id_to_team_name.get(_dag_id, NOTSET) if _dag_id else NOTSET
            if executor_obj := self._try_to_load_executor(workload, session, team_name=_team):
                _executor_to_workloads[executor_obj].append(workload)

        return _executor_to_workloads

    def _try_to_load_executor(
        self, workload: SchedulerWorkload, session, team_name=NOTSET
    ) -> BaseExecutor | None:
        """
        Try to load the given executor.

        In this context, we don't want to fail if the executor does not exist. Catch the exception and
        log to the user.

        :param workload: SchedulerWorkload (TaskInstance or ExecutorCallback) to load executor for
        :param session: Database session for queries
        :param team_name: Optional pre-resolved team name. If NOTSET and multi-team is enabled,
                         will query the database to resolve team name. None indicates global team.
        """
        if self._multi_team:
            # Use provided team_name if available, otherwise query the database
            if team_name is NOTSET:
                team_name = self._get_workload_team_name(workload, session)
        else:
            team_name = None

        return self._resolve_executor(workload.get_executor_name(), team_name)

    def _resolve_executor(self, executor_name: str | None, team_name: str | None) -> BaseExecutor | None:
        executor: BaseExecutor | None
        if executor_name is None and not team_name:
            # No team and no executor named on the workload, so it's always the global default.
            executor = self.executor
        else:
            # The resolver below only sees names, so keep a mapping from each name to its executor.
            executors_by_name: dict[ExecutorName, BaseExecutor] = {
                _executor.name: _executor for _executor in self.executors if _executor.name
            }
            try:
                resolved_name = ExecutorLoader.resolve_executor_name(
                    executor_name, team_name, executor_names=executors_by_name
                )
            except UnknownExecutorException:
                # The name matches nothing this team may use, e.g. another team's executor. Warned below.
                executor = None
            else:
                executor = executors_by_name[resolved_name]

        if executor is not None:
            self.log.debug("Found executor %s for team %s", executor.name, team_name)
        else:
            # This case should not happen unless some (as of now unknown) edge case occurs or direct DB
            # modification, since the DAG parser will validate the tasks in the DAG and ensure the executor
            # they request is available and if not, disallow the DAG to be scheduled.
            # Keeping this exception handling because this is a critical issue if we do somehow find
            # ourselves here and the user should get some feedback about that.
            self.log.warning(
                "Executor, %s, was not found but a Task or Callback was configured to use it",
                executor_name,
            )

        return executor

    def _set_exceeds_max_active_runs(
        self,
        *,
        dag_model: DagModel,
        active_non_backfill_runs: int | None = None,
        session: Session,
    ):
        if active_non_backfill_runs is None:
            runs_dict = DagRun.active_runs_of_dags(
                dag_ids=[dag_model.dag_id],
                exclude_backfill=True,
                session=session,
            )
            active_non_backfill_runs = runs_dict.get(dag_model.dag_id, 0)

        dag_model.exceeds_max_non_backfill = active_non_backfill_runs >= (dag_model.max_active_runs or 0)


# Backcompat for older versions of task sdk import SchedulerDagBag from here
SchedulerDagBag = DBDagBag

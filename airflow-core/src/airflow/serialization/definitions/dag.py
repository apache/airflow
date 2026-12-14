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
import copy
import functools
import itertools
import operator
import re
import weakref
from typing import TYPE_CHECKING, Literal, TypedDict, cast, overload

import attrs
import structlog
from sqlalchemy import event, func, or_, select, tuple_
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import SingletonThreadPool, StaticPool

from airflow import settings
from airflow._shared.observability.metrics import stats
from airflow._shared.timezones.timezone import coerce_datetime
from airflow.configuration import conf as airflow_conf
from airflow.exceptions import (
    AirflowException,
    DagNotPartitionedError,
    DagRunDiscardedError,
    DagVersionNotFound,
    DeserializationError,
    InvalidPartitionKeyError,
    NodeNotFound,
    TaskNotFound,
)
from airflow.models.base import ID_LEN
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.deadline import (
    DAGRUN_CREATED_TIMING,
    DAGRUN_EXECUTION_STARTED_TIMING,
    DAGRUN_QUEUED_TIMING,
    EVALUATION_TIMING_FIELD,
    Deadline,
)
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.task_coordinates import public_map_index_expression
from airflow.models.tasklog import LogTemplate
from airflow.serialization.decoders import (
    decode_deadline_alert,
    decode_timetable,
    resolve_deadline_alert_interval,
)
from airflow.serialization.definitions.deadline import DeadlineAlertFields, SerializedReferenceModels
from airflow.serialization.definitions.param import SerializedParamsDict
from airflow.serialization.helpers import TimetableNotRegistered
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction
from airflow.utils.helpers import prune_dict
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import _MYSQL_DIALECT_NAMES, PROHIBIT_COMMIT_ERROR_MESSAGE
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    import datetime
    from collections.abc import Collection, Iterable, Iterator, Sequence
    from typing import Any, Literal
    from uuid import UUID

    from pendulum.tz.timezone import FixedTimezone, Timezone
    from pydantic import NonNegativeInt
    from sqlalchemy.engine import Connection, Engine
    from sqlalchemy.orm import Session, SessionTransaction, sessionmaker
    from typing_extensions import TypeIs

    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk import DAG
    from airflow.serialization.definitions.taskgroup import SerializedTaskGroup
    from airflow.serialization.serialized_objects import LazyDeserializedDAG, SerializedOperator
    from airflow.timetables.base import Timetable
    from airflow.utils.types import DagRunTriggeredByType

log = structlog.get_logger(__name__)

_DAGRUN_REFERENCE_REQUIRED_COLUMNS = {
    SerializedReferenceModels.DagRunLogicalDateDeadline: "logical_date",
    SerializedReferenceModels.DagRunQueuedAtDeadline: "queued_at",
    SerializedReferenceModels.DagRunExecutionStartedDeadline: "start_date",
}


@attrs.define(frozen=True)
class _DagRunSnapshot:
    """The fields of ``DeadlineDagRunProtocol``, read off the Dag run."""

    dag_id: str
    logical_date: datetime.datetime | None
    queued_at: datetime.datetime | None
    start_date: datetime.datetime | None


_READ_ONLY_TRANSACTION_STATEMENTS = {
    "postgresql": "SET TRANSACTION READ ONLY",
    **dict.fromkeys(_MYSQL_DIALECT_NAMES, "SET TRANSACTION READ ONLY"),
}


@contextlib.contextmanager
def _create_sqlite_alert_session(engine: Engine, session_maker: sessionmaker[Session]) -> Iterator[Session]:
    # query_only belongs to the connection, not the transaction. Detached from the pool, the connection
    # is closed after the alerts instead of going back to the pool read-only. An alert that closes it
    # itself makes the later alerts of the Dag run fail, and they are skipped.
    with engine.connect() as connection:
        connection.detach()
        connection.exec_driver_sql("PRAGMA query_only = ON")
        with session_maker(bind=connection) as alert_session:
            yield alert_session


# SQLSTATE in_failed_sql_transaction: PostgreSQL rejects every statement after one failed in the transaction.
_IN_FAILED_SQL_TRANSACTION = "25P02"


def _is_in_failed_sql_transaction(error: DBAPIError) -> bool:
    """Whether ``error`` reports a PostgreSQL transaction aborted by an earlier failed statement."""
    # psycopg2 names the code ``pgcode``, psycopg 3 ``sqlstate``.
    return _IN_FAILED_SQL_TRANSACTION in (
        getattr(error.orig, "pgcode", None),
        getattr(error.orig, "sqlstate", None),
    )


@contextlib.contextmanager
def _create_alert_session(*, session: Session) -> Iterator[Session]:
    """
    Yield the session deadline alerts are evaluated on, separate from the caller's ``session``.

    A ``rollback()`` on the scheduler's session would discard the pending Dag run and every other Dag run
    created in the same tick. This one is never committed and is read-only: a write or row lock would
    otherwise wait on a lock the scheduler's own transaction holds, and the scheduler waits on the alert.
    While it is open, ``settings.Session``, and so ``create_session`` and ``provide_session``, return it in
    this thread rather than the scheduler's session. With a single-connection pool (in-memory SQLite) it is
    the caller's own ``session`` instead.
    """
    engine, session_maker = settings.engine, settings.NonScopedSession
    if engine is None or session_maker is None:
        raise RuntimeError("Session must be set before!")
    if isinstance(engine.pool, (SingletonThreadPool, StaticPool)):
        # Every session in the thread shares the caller's one connection, so a separate session would end
        # the caller's transaction.
        yield session
        return
    if engine.dialect.name == "sqlite":
        with (
            _create_sqlite_alert_session(engine, session_maker) as alert_session,
            _scope_settings_session_to(alert_session),
        ):
            yield alert_session
        return
    with session_maker() as alert_session, _scope_settings_session_to(alert_session):
        if read_only_statement := _READ_ONLY_TRANSACTION_STATEMENTS.get(engine.dialect.name):

            def set_transaction_read_only(
                session: Session, transaction: SessionTransaction, connection: Connection
            ) -> None:
                connection.exec_driver_sql(read_only_statement)

            # Per transaction: a rollback() inside the alert starts a new one.
            event.listen(alert_session, "after_begin", set_transaction_read_only)
        yield alert_session


@contextlib.contextmanager
def _scope_settings_session_to(alert_session: Session) -> Iterator[None]:
    # A reference that opens a session itself (create_session, provide_session, settings.Session) would
    # otherwise get the scheduler's session, which the scoped registry holds for this thread.
    if settings.Session is None:
        raise RuntimeError("Session must be set before!")
    registry = settings.Session.registry
    previous = registry() if registry.has() else None
    registry.set(alert_session)
    try:
        yield
    finally:
        if previous is None:
            registry.clear()
        else:
            registry.set(previous)


# TODO (GH-52141): Share definition with SDK?
class EdgeInfoType(TypedDict):
    """
    Extra metadata that the Dag can store about an edge.

    This is duplicated from SDK.
    """

    label: str | None


@attrs.define(eq=False, hash=False, slots=False)
class SerializedDAG:
    """
    Serialized representation of a ``DAG`` instance.

    A stringified DAG can only be used in the scope of scheduler and webserver.
    Fields that are not serializable, such as functions and customer defined
    classes, are casted to strings.
    """

    dag_id: str
    dag_display_name: str = attrs.field(default=attrs.Factory(operator.attrgetter("dag_id"), takes_self=True))

    # Default values of fields below should match schema default.
    access_control: dict[str, dict[str, Collection[str]]] | None = None
    catchup: bool = False
    dagrun_timeout: datetime.timedelta | None = None
    deadline: list[str] | None = None
    default_args: dict[str, Any] = attrs.field(factory=dict)
    allowed_run_types: list[str] | None = None
    description: str | None = None
    disable_bundle_versioning: bool = False
    rerun_with_latest_version: bool | None = None
    doc_md: str | None = None
    edge_info: dict[str, dict[str, EdgeInfoType]] = attrs.field(factory=dict)
    bundle_name: str | None = None
    end_date: datetime.datetime | None = None
    fail_fast: bool = False
    has_on_failure_callback: bool = False
    has_on_success_callback: bool = False
    is_paused_upon_creation: bool | None = None
    max_active_runs: int = 16
    max_active_tasks: int = 16
    max_consecutive_failed_dag_runs: int = 0
    owner_links: dict[str, str] = attrs.field(factory=dict)
    params: SerializedParamsDict = attrs.field(factory=SerializedParamsDict)
    partial: bool = False
    render_template_as_native_obj: bool = False
    start_date: datetime.datetime | None = None
    tags: set[str] = attrs.field(factory=set)
    template_searchpath: tuple[str, ...] | None = None

    # These are set dynamically during deserialization.
    task_dict: dict[str, SerializedOperator] = attrs.field(init=False)
    task_group: SerializedTaskGroup = attrs.field(init=False)
    _timetable: Timetable = attrs.field(init=False)
    # Decoded on first access, so loading a Dag does not need the timetable's plugin.
    _encoded_timetable: dict[str, Any] | None = attrs.field(init=False, default=None)
    timezone: FixedTimezone | Timezone = attrs.field(init=False)

    # Only on serialized dag.
    last_loaded: datetime.datetime = attrs.field(init=False)
    fileloc: str = attrs.field(init=False)
    relative_fileloc: str | None = attrs.field(init=False)
    # Set when the Dag is deserialized from a stored version, so holders can tell which version they have.
    dag_version_id: UUID | None = attrs.field(init=False, default=None)
    # Determine the relative fileloc based only on the serialize dag.
    _processor_dags_folder: str = attrs.field(init=False)

    def __init__(self, *, dag_id: str) -> None:
        self.__attrs_init__(dag_id=dag_id, dag_display_name=dag_id)  # type: ignore[attr-defined]

    def __repr__(self) -> str:
        return f"<SerializedDAG: {self.dag_id}>"

    @property
    def timetable(self) -> Timetable:
        if (encoded := self._encoded_timetable) is not None:
            try:
                self._timetable = decode_timetable(encoded)
                self._encoded_timetable = None
            except TimetableNotRegistered:
                raise
            except Exception as err:
                raise DeserializationError(self.dag_id) from err
        return self._timetable

    @timetable.setter
    def timetable(self, value: Timetable) -> None:
        self._timetable = value
        self._encoded_timetable = None

    @classmethod
    def get_serialized_fields(cls) -> frozenset[str]:
        return frozenset(
            {
                "access_control",
                "catchup",
                "dag_display_name",
                "dag_id",
                "dagrun_timeout",
                "deadline",
                "default_args",
                "allowed_run_types",
                "description",
                "disable_bundle_versioning",
                "rerun_with_latest_version",
                "doc_md",
                "edge_info",
                "end_date",
                "fail_fast",
                "fileloc",
                "is_paused_upon_creation",
                "max_active_runs",
                "max_active_tasks",
                "max_consecutive_failed_dag_runs",
                "owner_links",
                "relative_fileloc",
                "render_template_as_native_obj",
                "start_date",
                "tags",
                "task_group",
                "timetable",
                "timezone",
                "bundle_name",
            }
        )

    @classmethod
    @provide_session
    def bulk_write_to_db(
        cls,
        bundle_name: str,
        bundle_version: str | None,
        dags: Collection[DAG | LazyDeserializedDAG],
        parse_duration: float | None = None,
        *,
        enforce_bundle_ownership: bool = False,
        session: Session = NEW_SESSION,
    ) -> None:
        """
        Ensure the DagModel rows for the given dags are up-to-date in the dag table in the DB.

        :param dags: the DAG objects to save to the DB
        :return: None
        """
        if not dags:
            return

        from airflow.dag_processing.collection import AssetModelOperation, DagModelOperation
        from airflow.serialization.serialized_objects import LazyDeserializedDAG

        log.info("Bulk-writing dags to db", count=len(dags))
        dag_op = DagModelOperation(
            bundle_name=bundle_name,
            bundle_version=bundle_version,
            dags={d.dag_id: LazyDeserializedDAG.from_dag(d) for d in dags},
            enforce_bundle_ownership=enforce_bundle_ownership,
        )

        orm_dags = dag_op.add_dags(session=session)
        dag_op.update_dags(orm_dags, parse_duration, session=session)

        asset_op = AssetModelOperation.collect(dag_op.dags)

        orm_assets = asset_op.sync_assets(session=session)
        orm_asset_aliases = asset_op.sync_asset_aliases(session=session)
        session.flush()  # This populates id so we can create fks in later calls.

        orm_dags = dag_op.find_orm_dags(session=session)  # Refetch so relationship is up to date.
        asset_op.add_dag_asset_references(orm_dags, orm_assets, session=session)
        asset_op.add_dag_asset_alias_references(orm_dags, orm_asset_aliases, session=session)
        asset_op.add_dag_asset_name_uri_references(session=session)
        asset_op.add_task_asset_references(orm_dags, orm_assets, session=session)
        asset_op.activate_assets_if_possible(orm_assets.values(), session=session)
        session.flush()  # Activation is needed when we add trigger references.

        team_name: str | None = None
        if airflow_conf.getboolean("core", "multi_team"):
            team_name = DagBundleModel.get_team_name(bundle_name, session=session)

        asset_op.add_asset_trigger_references(orm_assets, team_name=team_name, session=session)
        dag_op.update_dag_asset_expression(orm_dags=orm_dags, orm_assets=orm_assets)
        session.flush()

    @property
    def tasks(self) -> Sequence[SerializedOperator]:
        return list(self.task_dict.values())

    @property
    def task_ids(self) -> list[str]:
        return list(self.task_dict)

    @property
    def roots(self) -> list[SerializedOperator]:
        return [task for task in self.tasks if not task.upstream_list]

    @property
    def owner(self) -> str:
        return ", ".join({t.owner for t in self.tasks})

    @functools.cached_property
    def has_dynamic_nodes(self) -> bool:
        from airflow.serialization.definitions.taskgroup import SerializedLoopTaskGroup

        return any(task.get_needs_expansion() for task in self.tasks) or any(
            isinstance(group, SerializedLoopTaskGroup)
            for group in self.task_group.get_task_group_dict().values()
        )

    def has_task(self, task_id: str) -> bool:
        return task_id in self.task_dict

    def get_task(self, task_id: str) -> SerializedOperator:
        if task_id in self.task_dict:
            return self.task_dict[task_id]
        raise TaskNotFound(f"Task {task_id} not found")

    def __getitem__(self, node_id: str) -> SerializedOperator | SerializedTaskGroup:
        """Return a task or task group by its fully-qualified ID."""
        if (node := self.task_dict.get(node_id)) is not None:
            return node
        if (tg := self.task_group_dict.get(node_id)) is not None:
            return tg
        raise NodeNotFound(f"Task or group {node_id!r} not found")

    @property
    def task_group_dict(self):
        return {k: v for k, v in self.task_group.get_task_group_dict().items() if k is not None}

    def partial_subset(
        self,
        task_ids: str | Iterable[str],
        include_downstream: bool = False,
        include_upstream: bool = True,
        include_direct_upstream: bool = False,
        exclude_original: bool = False,
        depth: int | None = None,
    ):
        from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
        from airflow.serialization.definitions.mappedoperator import SerializedMappedOperator

        def is_task(obj) -> TypeIs[SerializedOperator]:
            return isinstance(obj, (SerializedMappedOperator, SerializedBaseOperator))

        # deep-copying self.task_dict and self.task_group takes a long time, and we don't want all
        # the tasks anyway, so we copy the tasks manually later
        memo = {id(self.task_dict): None, id(self.task_group): None}
        dag = copy.deepcopy(self, memo)

        if isinstance(task_ids, str):
            matched_tasks = [t for t in self.tasks if task_ids in t.task_id]
        else:
            matched_tasks = [t for t in self.tasks if t.task_id in task_ids]

        also_include_ids: set[str] = set()
        for t in matched_tasks:
            if include_downstream:
                for rel in t.get_flat_relatives(upstream=False, depth=depth):
                    also_include_ids.add(rel.task_id)
                    if rel not in matched_tasks:  # if it's in there, we're already processing it
                        # need to include setups and teardowns for tasks that are in multiple
                        # non-collinear setup/teardown paths
                        if not rel.is_setup and not rel.is_teardown:
                            also_include_ids.update(
                                x.task_id for x in rel.get_upstreams_only_setups_and_teardowns()
                            )
            if include_upstream:
                also_include_ids.update(x.task_id for x in t.get_upstreams_follow_setups(depth=depth))
            else:
                if not t.is_setup and not t.is_teardown:
                    also_include_ids.update(x.task_id for x in t.get_upstreams_only_setups_and_teardowns())
            if t.is_setup and not include_downstream:
                also_include_ids.update(x.task_id for x in t.downstream_list if x.is_teardown)

        also_include: list[SerializedOperator] = [self.task_dict[x] for x in also_include_ids]
        direct_upstreams: list[SerializedOperator] = []
        if include_direct_upstream:
            for t in itertools.chain(matched_tasks, also_include):
                direct_upstreams.extend(u for u in t.upstream_list if is_task(u))

        # Make sure to not recursively deepcopy the dag or task_group while copying the task.
        # task_group is reset later
        def _deepcopy_task(t) -> SerializedOperator:
            memo.setdefault(id(t.task_group), None)
            return copy.deepcopy(t, memo)

        # Compiling the unique list of tasks that made the cut
        if exclude_original:
            matched_tasks = []
        dag.task_dict = {
            t.task_id: _deepcopy_task(t)
            for t in itertools.chain(matched_tasks, also_include, direct_upstreams)
        }

        def filter_task_group(group, parent_group):
            """Exclude tasks not included in the partial dag from the given TaskGroup."""
            # We want to deepcopy _most but not all_ attributes of the task group, so we create a shallow copy
            # and then manually deep copy the instances. (memo argument to deepcopy only works for instances
            # of classes, not "native" properties of an instance)
            copied = copy.copy(group)

            memo[id(group.children)] = {}
            if parent_group:
                memo[id(group.parent_group)] = parent_group
            for attr in type(group).__slots__:
                value = getattr(group, attr)
                value = copy.deepcopy(value, memo)
                object.__setattr__(copied, attr, value)

            proxy = weakref.proxy(copied)

            for child in group.children.values():
                if is_task(child):
                    if child.task_id in dag.task_dict:
                        task = copied.children[child.task_id] = dag.task_dict[child.task_id]
                        task.task_group = proxy
                else:
                    filtered_child = filter_task_group(child, proxy)

                    # Only include this child TaskGroup if it is non-empty.
                    if filtered_child.children:
                        copied.children[child.group_id] = filtered_child

            return copied

        object.__setattr__(dag, "task_group", filter_task_group(self.task_group, None))

        # Removing upstream/downstream references to tasks and TaskGroups that did not make
        # the cut.
        groups = dag.task_group.get_task_group_dict()
        for g in groups.values():
            g.upstream_group_ids.intersection_update(groups)
            g.downstream_group_ids.intersection_update(groups)
            g.upstream_task_ids.intersection_update(dag.task_dict)
            g.downstream_task_ids.intersection_update(dag.task_dict)

        for t in dag.tasks:
            # Removing upstream/downstream references to tasks that did not
            # make the cut
            t.upstream_task_ids.intersection_update(dag.task_dict)
            t.downstream_task_ids.intersection_update(dag.task_dict)

        dag.partial = len(dag.tasks) < len(self.tasks)

        return dag

    @functools.cached_property
    def _time_restriction(self) -> TimeRestriction:
        start_dates = [t.start_date for t in self.tasks if t.start_date]
        if self.start_date is not None:
            start_dates.append(self.start_date)
        earliest = None
        if start_dates:
            earliest = coerce_datetime(min(start_dates))
        latest = coerce_datetime(self.end_date)
        end_dates = [t.end_date for t in self.tasks if t.end_date]
        if len(end_dates) == len(self.tasks):  # not exists null end_date
            if self.end_date is not None:
                end_dates.append(self.end_date)
            if end_dates:
                latest = coerce_datetime(max(end_dates))
        return TimeRestriction(earliest, latest, self.catchup)

    def next_dagrun_info(
        self,
        *,
        last_automated_run_info: DagRunInfo | None,
        restricted: bool = True,
    ) -> DagRunInfo | None:
        """
        Get the DagRunInfo object for the next run of this dag.

        This calculates the interval or partition and when it can be scheduled, according to the
        dag's timetable, start_date, end_date, etc. This doesn't check max
        active run or any other "max_active_tasks" type limits, but only
        performs calculations based on the various date and interval fields of
        this dag and its tasks.

        :param last_automated_run_info: The latest run info of
            existing "automated" DagRuns for this dag (scheduled or backfill,
            but not manual).
        :param restricted: If set to *False* (default is *True*), ignore
            ``start_date``, ``end_date``, and ``catchup`` specified on the DAG
            or tasks.
        :return: DagRunInfo of the next dagrun, or None if a dagrun is not
            going to be scheduled.
        """
        if restricted:
            restriction = self._time_restriction
        else:
            restriction = TimeRestriction(earliest=None, latest=None, catchup=True)
        try:
            info = self.timetable.next_dagrun_info_v2(
                last_dagrun_info=last_automated_run_info,
                restriction=restriction,
            )
            log.info(
                "get next_dagrun_info_v2",
                last_automated_run_info=last_automated_run_info,
                next_info=info,
            )
            return info
        except Exception:
            log.exception(
                "Failed to fetch run info",
                last_run_info=last_automated_run_info,
                dag_id=self.dag_id,
            )
        return None

    def iter_dagrun_infos_between(
        self,
        earliest: datetime.datetime | None,
        latest: datetime.datetime,
    ) -> Iterable[DagRunInfo]:
        """
        Yield DagRunInfo using this Dag's timetable between given interval.

        For non-partitioned timetables, DagRunInfo instances are yielded if
        their ``logical_date`` is not earlier than ``earliest``, nor later than
        ``latest``. The instances are ordered by their ``logical_date`` from
        earliest to latest.

        For partitioned timetables, the iteration axis is ``partition_date``
        rather than ``logical_date``. The wall-clock reading of *earliest* and
        *latest* (year, month, day, hour, minute, second) is re-interpreted in
        the timetable's own timezone before alignment, so a UTC-midnight bound
        supplied by the production backfill path is treated as the
        timetable-local midnight — a cross-timezone daily backfill therefore
        includes the first day rather than silently dropping it. The window
        granularity follows the timetable's own partition cadence and is *not*
        rounded up to whole calendar days, so a single-hour window on an hourly
        timetable yields only the partitions inside it (08:00 and 09:00, not the
        full day's 24).  Each yielded
        :class:`~airflow.timetables.base.DagRunInfo` has
        ``logical_date=None``, ``data_interval=None``, and
        ``run_after == partition_date``; see
        :meth:`~airflow.timetables.base.Timetable.iter_partition_dagrun_infos`
        for details.
        """
        if earliest is None:
            earliest = self._time_restriction.earliest
        if earliest is None:
            raise ValueError("earliest was None and we had no value in time_restriction to fallback on")
        earliest = coerce_datetime(earliest)
        latest = coerce_datetime(latest)

        if self.timetable.partitioned:
            yield from self.timetable.iter_partition_dagrun_infos(
                earliest=earliest,
                latest=latest,
            )
            return

        restriction = TimeRestriction(earliest, latest, catchup=True)

        info = None
        try:
            while True:
                info = self.timetable.next_dagrun_info_v2(
                    last_dagrun_info=info,
                    restriction=restriction,
                )
                if info:
                    yield info
                else:
                    break
        except Exception:
            log.exception(
                "Failed to fetch run info",
                last_dagrun_info=info,
                dag_id=self.dag_id,
            )

    @provide_session
    def get_concurrency_reached(self, *, session=NEW_SESSION) -> bool:
        """Return a boolean indicating whether the max_active_tasks limit for this DAG has been reached."""
        from airflow.models.taskinstance import TaskInstance

        total_tasks = session.scalar(
            select(func.count(TaskInstance.task_id)).where(
                TaskInstance.dag_id == self.dag_id,
                TaskInstance.state == TaskInstanceState.RUNNING,
            )
        )
        return total_tasks >= self.max_active_tasks

    def validate_partition_key(self, partition_key: str | None) -> None:
        """
        Validate a partition key against Dag partitioning state and content constraints.

        A ``None`` value is always accepted. A non-``None`` value must be a ``str``,
        non-empty, at most ``ID_LEN`` characters long, and may only be supplied when the
        Dag's timetable sets ``partitioned=True`` or ``partitioned_at_runtime=True``.

        :param partition_key: The partition key to validate, or ``None`` to skip validation.
        :raises DagNotPartitionedError: When ``partition_key`` is not ``None`` and the Dag's
            timetable is neither ``partitioned`` nor ``partitioned_at_runtime``.
        :raises InvalidPartitionKeyError: When ``partition_key`` is not a ``str``, is an empty
            string, or exceeds ``ID_LEN`` characters.
        """
        if partition_key is None:
            return
        if not self.timetable.partitioned and not self.timetable.partitioned_at_runtime:
            raise DagNotPartitionedError(
                f"Dag '{self.dag_id}' is not a partitioned Dag and does not accept a partition_key."
            )
        if not isinstance(partition_key, str):
            raise InvalidPartitionKeyError(
                f"Expected partition_key to be a `str` or `None` but got `{type(partition_key).__name__}`"
            )
        if not partition_key.strip():
            raise InvalidPartitionKeyError("partition_key must not be empty or whitespace-only.")
        if len(partition_key) > ID_LEN:
            raise InvalidPartitionKeyError(
                f"partition_key must be at most {ID_LEN} characters; got {len(partition_key)}."
            )

    @provide_session
    def create_dagrun(
        self,
        *,
        run_id: str,
        logical_date: datetime.datetime | None = None,
        data_interval: tuple[datetime.datetime, datetime.datetime] | None = None,
        run_after: datetime.datetime,
        conf: dict | None = None,
        run_type: DagRunType,
        triggered_by: DagRunTriggeredByType,
        triggering_user_name: str | None = None,
        state: DagRunState,
        start_date: datetime.datetime | None = None,
        creating_job_id: int | None = None,
        backfill_id: NonNegativeInt | None = None,
        partition_key: str | None = None,
        bundle_version: str | None = None,
        partition_date: datetime.datetime | None = None,
        note: str | None = None,
        dag_version: DagVersion | None = None,
        session: Session = NEW_SESSION,
    ) -> DagRun:
        """
        Create a run for this DAG to run its tasks.

        :param run_id: ID of the dag_run
        :param logical_date: date of execution
        :param run_after: the datetime before which dag won't run
        :param conf: Dict containing configuration/parameters to pass to the DAG
        :param triggered_by: the entity which triggers the dag_run
        :param triggering_user_name: the user name who triggers the dag_run
        :param start_date: the date this dag run should be evaluated
        :param creating_job_id: ID of the job creating this DagRun
        :param backfill_id: ID of the backfill run if one exists
        :param session: Unused. Only added in compatibility with database isolation mode
        :return: The created DAG run.

        :meta private:
        """
        from airflow.models.dagrun import RUN_ID_REGEX

        log.info(
            "creating dag run",
            run_after=run_after,
            run_id=run_id,
            logical_date=logical_date,
            partition_key=partition_key,
        )
        logical_date = coerce_datetime(logical_date)
        # For manual runs where logical_date is None, ensure no data_interval is set.
        if logical_date is None and data_interval is not None:
            raise ValueError("data_interval must be None when logical_date is None")

        if data_interval and not isinstance(data_interval, DataInterval):
            data_interval = DataInterval(*map(coerce_datetime, data_interval))

        if isinstance(run_type, DagRunType):
            pass
        elif isinstance(run_type, str):  # Ensure the input value is valid.
            run_type = DagRunType(run_type)
        else:
            raise ValueError(f"run_type should be a DagRunType, not {type(run_type)}")

        if not isinstance(run_id, str):
            raise ValueError(f"`run_id` should be a str, not {type(run_id)}")

        if ".." in run_id and not airflow_conf.getboolean("core", "allow_double_dot_in_ids", fallback=False):
            raise ValueError(f"The run_id '{run_id}' must not contain '..' to prevent path traversal")

        # This is also done on the DagRun model class, but SQLAlchemy column
        # validator does not work well for some reason.
        if not re.match(RUN_ID_REGEX, run_id):
            regex = airflow_conf.get("scheduler", "allowed_run_id_pattern").strip()
            if not regex or not re.match(regex, run_id):
                raise ValueError(
                    f"The run_id provided '{run_id}' does not match regex pattern "
                    f"'{regex}' or '{RUN_ID_REGEX}'"
                )

        # Prevent a manual run from using an ID that looks like a scheduled run.
        if run_type == DagRunType.MANUAL:
            if (inferred_run_type := DagRunType.from_run_id(run_id)) != DagRunType.MANUAL:
                raise ValueError(
                    f"A {run_type.value} DAG run cannot use ID {run_id!r} since it "
                    f"is reserved for {inferred_run_type.value} runs"
                )

        # todo: AIP-78 add verification that if run type is backfill then we have a backfill id

        # When triggering against a specific bundle version, resolve that version first so
        # partition_key and conf are validated against it (not the live/latest dag).
        if bundle_version is not None:
            if self.disable_bundle_versioning:
                raise ValueError(f"DAG with dag_id: '{self.dag_id}' does not support bundle versioning")
            if dag_version is None:
                dag_version = DagVersion.get_latest_version(
                    self.dag_id, bundle_version=bundle_version, load_serialized_dag=True, session=session
                )
                if not dag_version:
                    raise DagVersionNotFound(
                        f"DAG with dag_id: '{self.dag_id}' does not have a version for bundle_version '{bundle_version}'"
                    )
            params_dag = dag_version.serialized_dag.dag
        else:
            params_dag = self

        params_dag.validate_partition_key(partition_key)

        copied_params = params_dag.params.deep_merge(conf)
        copied_params.validate()
        orm_dagrun = _create_orm_dagrun(
            dag=self,
            run_id=run_id,
            logical_date=logical_date,
            data_interval=data_interval,
            run_after=coerce_datetime(run_after),
            start_date=coerce_datetime(start_date),
            conf=conf,
            state=state,
            run_type=run_type,
            creating_job_id=creating_job_id,
            backfill_id=backfill_id,
            triggered_by=triggered_by,
            triggering_user_name=triggering_user_name,
            partition_key=partition_key,
            bundle_version=bundle_version,
            partition_date=partition_date,
            note=note,
            dag_version=dag_version,
            resolved_dag=params_dag if bundle_version is not None else None,
            session=session,
        )

        if params_dag.deadline:
            evaluation_timings: tuple[str, ...] = (
                DAGRUN_CREATED_TIMING,
                DAGRUN_QUEUED_TIMING,
            )
            if orm_dagrun.state == DagRunState.RUNNING:
                evaluation_timings += (DAGRUN_EXECUTION_STARTED_TIMING,)

            self._process_dagrun_deadline_alerts(
                orm_dagrun,
                session,
                evaluation_timings=evaluation_timings,
            )

        return orm_dagrun

    def _process_dagrun_deadline_alerts(
        self,
        orm_dagrun: DagRun,
        session: Session,
        *,
        evaluation_timings: Collection[str],
    ) -> None:
        """
        Create deadline records for the supplied evaluation timings.

        :param orm_dagrun: DagRun whose deadline alerts should be evaluated.
        :param session: Database session.
        :param evaluation_timings: Lifecycle timings eligible for evaluation.
        """
        # Import here to avoid circular dependency.
        from airflow.models.serialized_dag import SerializedDagModel

        reference_timing = DeadlineAlertModel.reference[EVALUATION_TIMING_FIELD].as_string()
        stored_alerts = session.execute(
            select(
                DeadlineAlertModel.id,
                DeadlineAlertModel.name,
                DeadlineAlertModel.reference,
                DeadlineAlertModel.interval,
                DeadlineAlertModel.callback_def,
            )
            .join(
                SerializedDagModel,
                SerializedDagModel.id == DeadlineAlertModel.serialized_dag_id,
            )
            .where(
                SerializedDagModel.dag_version_id == orm_dagrun.created_dag_version_id,
                func.coalesce(reference_timing, DAGRUN_CREATED_TIMING).in_(evaluation_timings),
            )
        ).all()

        if not stored_alerts:
            return

        team_name = (
            DagModel.get_team_name(self.dag_id, session=session)
            if airflow_conf.getboolean("core", "multi_team")
            else None
        )
        metrics_tags = prune_dict({"dag_id": self.dag_id, "team_name": team_name})

        # Read every value off the ORM up front. A failing alert can leave the session rolled back
        # and its instances detached, so nothing after this point may touch ORM state -- otherwise
        # the skip path raises DetachedInstanceError and takes the DagRun down anyway.
        run_id = orm_dagrun.run_id
        dagrun_id = orm_dagrun.id
        dagrun_dag_id = orm_dagrun.dag_id
        dag_version_id = orm_dagrun.created_dag_version_id
        bundle_name = orm_dagrun.dag_model.bundle_name
        dagrun_snapshot = _DagRunSnapshot(
            dag_id=dagrun_dag_id,
            logical_date=orm_dagrun.logical_date,
            queued_at=orm_dagrun.queued_at,
            start_date=orm_dagrun.start_date,
        )

        def build_discarded_error(alert_id: UUID) -> DagRunDiscardedError:
            return DagRunDiscardedError(
                f"Deadline alert {alert_id} of Dag run {run_id} of Dag {dagrun_dag_id} rolled back, committed or "
                "broke the transaction the Dag run was created or started in",
                dag_id=dagrun_dag_id,
                run_id=run_id,
                dag_version_id=dag_version_id,
                deadline_alert_id=alert_id,
            )

        caller_rolled_back = False

        def note_caller_rollback(_session: Session, previous_transaction: SessionTransaction) -> None:
            nonlocal caller_rolled_back
            # A savepoint rolled back on its own leaves the outer transaction, and the Dag run, in place.
            if previous_transaction.parent is None:
                caller_rolled_back = True

        def is_dagrun_discarded() -> bool:
            if caller_rolled_back:
                # Discards the Dag run's pending changes even when its row survives: a run being started
                # was created in an earlier loop, so only its move to running is lost.
                return True
            if not session.is_active:
                # A failed flush left the caller's transaction to be rolled back, with the Dag run in it.
                return True
            # Checked on the row rather than on the session: a rollback by the database itself (e.g. a
            # MySQL deadlock) leaves the Dag run in the session, while a commit and close() outside the
            # scheduler's commit guard (e.g. ``dag.test``) detaches it but keeps its row.
            try:
                # Without autoflush, so a pending Deadline is not written against a row that may be gone.
                with session.no_autoflush:
                    return session.scalar(select(DagRun.id).where(DagRun.id == dagrun_id)) is None
            except DBAPIError as error:
                # A failed statement aborts the caller's PostgreSQL transaction. Any other error, such as
                # a dropped connection, is not caused by the alert and propagates as before.
                if _is_in_failed_sql_transaction(error):
                    return True
                raise

        created_deadlines = 0

        exit_stack = contextlib.ExitStack()
        try:
            event.listen(session, "after_soft_rollback", note_caller_rollback)
            exit_stack.callback(event.remove, session, "after_soft_rollback", note_caller_rollback)
            try:
                alert_session = exit_stack.enter_context(_create_alert_session(session=session))
            except Exception:
                log.exception(
                    "skipping deadline alerts because their session could not be opened",
                    dag_id=dagrun_dag_id,
                    run_id=run_id,
                )
                stats.incr(
                    "deadline_alerts.deadline_creation_failed", count=len(stored_alerts), tags=metrics_tags
                )
                return
            for alert_id, alert_name, alert_reference, alert_interval, alert_callback_def in stored_alerts:
                new_deadline: Deadline | None = None
                if alert_session is not session:
                    # An earlier alert can leave the session unusable for this one even without raising:
                    # a failed statement it caught aborts a PostgreSQL transaction, and an object it added
                    # fails the next flush on the read-only transaction.
                    try:
                        alert_session.rollback()
                    except Exception:
                        log.exception(
                            "could not roll back the deadline alert session",
                            dag_id=dagrun_dag_id,
                            run_id=run_id,
                            deadline_alert_id=alert_id,
                        )
                # Deadline creation is best-effort. Catch per alert so one bad alert cannot starve the rest
                # or abort the Dag run.
                try:
                    deserialized_deadline_alert = decode_deadline_alert(
                        {
                            DeadlineAlertFields.NAME: alert_name,
                            DeadlineAlertFields.REFERENCE: alert_reference,
                            DeadlineAlertFields.INTERVAL: alert_interval,
                            DeadlineAlertFields.CALLBACK: alert_callback_def,
                        }
                    )
                    interval = resolve_deadline_alert_interval(
                        deserialized_deadline_alert, session=alert_session
                    )

                    if isinstance(
                        deserialized_deadline_alert.reference, SerializedReferenceModels.TYPES.DAGRUN
                    ):
                        deadline_time = deserialized_deadline_alert.reference.evaluate_with(
                            session=alert_session,
                            interval=interval,
                            dagrun=dagrun_snapshot,
                            dag_id=dagrun_dag_id,
                            run_id=run_id,
                        )

                        if deadline_time is not None:
                            new_deadline = Deadline(
                                deadline_time=deadline_time,
                                callback=deserialized_deadline_alert.callback,
                                dagrun_id=dagrun_id,
                                deadline_alert_id=alert_id,
                                dag_id=dagrun_dag_id,
                                bundle_name=bundle_name,
                            )
                        elif required_dagrun_column := _DAGRUN_REFERENCE_REQUIRED_COLUMNS.get(
                            type(deserialized_deadline_alert.reference)
                        ):
                            log.warning(
                                "skipping deadline alert because the deadline reference evaluated to None",
                                dag_id=dagrun_dag_id,
                                run_id=run_id,
                                deadline_alert_id=alert_id,
                                reference_type=deserialized_deadline_alert.reference.reference_name,
                                required_dagrun_column=required_dagrun_column,
                            )
                except Exception as exc:
                    # A commit the scheduler's guard rejected may leave the transaction intact, but the
                    # reference misuses the scheduler's session just as a rollback does, and is handled the
                    # same way rather than escaping into the scheduler loop.
                    dagrun_discarded = (
                        type(exc) is RuntimeError and str(exc) == PROHIBIT_COMMIT_ERROR_MESSAGE
                    ) or is_dagrun_discarded()
                    stats.incr("deadline_alerts.deadline_creation_failed", tags=metrics_tags)
                    if dagrun_discarded:
                        # Not logged here: the scheduler logs it once, with this traceback chained.
                        raise build_discarded_error(alert_id) from exc
                    log.exception(
                        "skipping deadline alert because creating its deadline failed",
                        dag_id=dagrun_dag_id,
                        run_id=run_id,
                        deadline_alert_id=alert_id,
                    )
                    continue

                # Alerts get their own session, but one that gets hold of the scheduler's session some
                # other way, or shares it on a single-connection pool, can still roll it back, discarding
                # the pending Dag run. Carrying on would add Deadlines that violate the dagrun_id foreign
                # key, and returning normally would let the caller treat the missing run as created.
                if is_dagrun_discarded():
                    stats.incr("deadline_alerts.deadline_creation_failed", tags=metrics_tags)
                    raise build_discarded_error(alert_id)
                if new_deadline is not None:
                    session.add(new_deadline)
                    created_deadlines += 1
        finally:
            # The alert session is discarded either way; failing to close it must not fail the Dag run.
            try:
                exit_stack.close()
            except Exception:
                log.exception(
                    "could not close the deadline alert session", dag_id=dagrun_dag_id, run_id=run_id
                )

        # Counted once every alert has run: a later alert can still discard the Dag run and its Deadlines.
        if created_deadlines:
            stats.incr("deadline_alerts.deadline_created", count=created_deadlines, tags=metrics_tags)

    @provide_session
    def set_task_instance_state(
        self,
        *,
        task_id: str,
        map_indexes: Collection[int] | None = None,
        run_id: str | None = None,
        state: TaskInstanceState,
        upstream: bool = False,
        downstream: bool = False,
        future: bool = False,
        past: bool = False,
        commit: bool = True,
        session=NEW_SESSION,
    ) -> list[TaskInstance]:
        """
        Set the state of a TaskInstance and clear downstream tasks in failed or upstream_failed state.

        :param task_id: Task ID of the TaskInstance
        :param map_indexes: Only set TaskInstance if its map_index matches.
            If None (default), all mapped TaskInstances of the task are set.
        :param run_id: The run_id of the TaskInstance
        :param state: State to set the TaskInstance to
        :param upstream: Include all upstream tasks of the given task_id
        :param downstream: Include all downstream tasks of the given task_id
        :param future: Include all future TaskInstances of the given task_id
        :param commit: Commit changes
        :param past: Include all past TaskInstances of the given task_id
        """
        from airflow.api.common.mark_tasks import set_state

        task = self.get_task(task_id)
        task.dag = self

        tasks_to_set_state: list[SerializedOperator | tuple[SerializedOperator, int]]
        if map_indexes is None:
            tasks_to_set_state = [task]
        else:
            tasks_to_set_state = [(task, map_index) for map_index in map_indexes]

        altered = set_state(
            tasks=tasks_to_set_state,
            run_id=run_id,
            upstream=upstream,
            downstream=downstream,
            future=future,
            past=past,
            state=state,
            commit=commit,
            session=session,
        )

        if not commit:
            return altered

        # Clear downstream tasks that are in failed/upstream_failed state to resume them.
        # Flush the session so that the tasks marked success are reflected in the db.
        session.flush()
        subset = self.partial_subset(
            task_ids={task_id},
            include_downstream=True,
            include_upstream=False,
        )

        # Raises an error if not found
        dr_id, logical_date = session.execute(
            select(DagRun.id, DagRun.logical_date).where(
                DagRun.run_id == run_id, DagRun.dag_id == self.dag_id
            )
        ).one()

        # Now we want to clear downstreams of tasks that had their state set...
        clear_kwargs = {
            "only_failed": True,
            "session": session,
            # Exclude the task itself from being cleared.
            "exclude_task_ids": frozenset((task_id,)),
        }
        if not future and not past:  # Simple case 1: we're only dealing with exactly one run.
            clear_kwargs["run_id"] = run_id
            subset.clear(**clear_kwargs)
        elif future and past:  # Simple case 2: we're clearing ALL runs.
            subset.clear(**clear_kwargs)
        else:  # Complex cases: we may have more than one run, based on a date range.
            # Make 'future' and 'past' make some sense when multiple runs exist
            # for the same logical date. We order runs by their id and only
            # clear runs have larger/smaller ids.
            exclude_run_id_stmt = select(DagRun.run_id).where(DagRun.logical_date == logical_date)
            if future:
                clear_kwargs["start_date"] = logical_date
                exclude_run_id_stmt = exclude_run_id_stmt.where(DagRun.id > dr_id)
            else:
                clear_kwargs["end_date"] = logical_date
                exclude_run_id_stmt = exclude_run_id_stmt.where(DagRun.id < dr_id)
            subset.clear(exclude_run_ids=frozenset(session.scalars(exclude_run_id_stmt)), **clear_kwargs)
        return altered

    @provide_session
    def set_task_group_state(
        self,
        *,
        group_id: str,
        run_id: str,
        state: TaskInstanceState,
        upstream: bool = False,
        downstream: bool = False,
        future: bool = False,
        past: bool = False,
        commit: bool = True,
        session=NEW_SESSION,
    ) -> list[TaskInstance]:
        """
        Set TaskGroup to the given state and clear downstream tasks in failed or upstream_failed state.

        :param group_id: The group_id of the TaskGroup
        :param run_id: The run_id of the TaskInstance
        :param state: State to set the TaskInstance to
        :param upstream: Include all upstream tasks of the given task_id
        :param downstream: Include all downstream tasks of the given task_id
        :param future: Include all future TaskInstances of the given task_id
        :param past: Include all past TaskInstances of the given task_id
        :param commit: Commit changes
        :param session: database session
        """
        from airflow.api.common.mark_tasks import set_state
        from airflow.utils.sqlalchemy import lock_rows

        task_group = self.task_group_dict.get(group_id)
        if task_group is None:
            raise ValueError(f"TaskGroup {group_id} could not be found")

        tasks_to_set_state: list[SerializedOperator | tuple[SerializedOperator, int]] = []
        task_ids: list[str] = []
        for task in task_group.iter_tasks():
            task.dag = self
            tasks_to_set_state.append(task)
            task_ids.append(task.task_id)

        dag_runs_query = select(DagRun.id).where(DagRun.dag_id == self.dag_id)

        dr_id, logical_date = session.execute(
            select(DagRun.id, DagRun.logical_date).where(
                DagRun.run_id == run_id, DagRun.dag_id == self.dag_id
            )
        ).one()

        if not future and not past:
            dag_runs_query = dag_runs_query.where(DagRun.logical_date == logical_date)
        else:
            if past:
                dag_runs_query = dag_runs_query.where(DagRun.logical_date <= logical_date)
            if future:
                dag_runs_query = dag_runs_query.where(DagRun.logical_date >= logical_date)

        with lock_rows(dag_runs_query, session):
            altered = set_state(
                tasks=tasks_to_set_state,
                run_id=run_id,
                upstream=upstream,
                downstream=downstream,
                future=future,
                past=past,
                state=state,
                commit=commit,
                session=session,
            )

            if not commit:
                return altered

            # Clear downstream tasks that are in failed/upstream_failed state to resume them.
            session.flush()
            subset = self.partial_subset(
                task_ids=task_ids,
                include_downstream=True,
                include_upstream=False,
            )

            clear_kwargs: dict = {
                "only_failed": True,
                "session": session,
                "exclude_task_ids": frozenset(task_ids),
            }
            if not future and not past:
                clear_kwargs["run_id"] = run_id
                subset.clear(**clear_kwargs)
            elif future and past:
                subset.clear(**clear_kwargs)
            else:
                exclude_run_id_stmt = select(DagRun.run_id).where(DagRun.logical_date == logical_date)
                if future:
                    clear_kwargs["start_date"] = logical_date
                    exclude_run_id_stmt = exclude_run_id_stmt.where(DagRun.id > dr_id)
                else:
                    clear_kwargs["end_date"] = logical_date
                    exclude_run_id_stmt = exclude_run_id_stmt.where(DagRun.id < dr_id)
                subset.clear(exclude_run_ids=frozenset(session.scalars(exclude_run_id_stmt)), **clear_kwargs)

        return altered

    def _get_task_instances(
        self,
        *,
        task_ids: Collection[str | tuple[str, int]] | None,
        start_date: datetime.datetime | None,
        end_date: datetime.datetime | None,
        run_id: str | None,
        state: TaskInstanceState | Sequence[TaskInstanceState],
        exclude_task_ids: Collection[str | tuple[str, int]] | None,
        exclude_run_ids: frozenset[str] | None,
        session: Session,
    ) -> Iterable[TaskInstance]:
        from airflow.models.taskinstance import TaskInstance

        tis_full = select(TaskInstance).join(TaskInstance.dag_run)

        # Apply common filters
        def apply_filters(query):
            if self.partial:
                query = query.where(
                    TaskInstance.dag_id == self.dag_id, TaskInstance.task_id.in_(self.task_ids)
                )
            else:
                query = query.where(TaskInstance.dag_id == self.dag_id)
            if run_id:
                query = query.where(TaskInstance.run_id == run_id)
            if start_date:
                query = query.where(DagRun.logical_date >= start_date)
            if task_ids is not None:
                # Use the selector condition directly without intermediate variable
                query = query.where(TaskInstance.ti_selector_condition(task_ids))
            if end_date:
                query = query.where(DagRun.logical_date <= end_date)
            return query

        tis_full = apply_filters(tis_full)

        def apply_state_filter(query):
            if state:
                if isinstance(state, (str, TaskInstanceState)):
                    query = query.where(TaskInstance.state == state)
                elif len(state) == 1:
                    query = query.where(TaskInstance.state == state[0])
                else:
                    # this is required to deal with NULL values
                    if None in state:
                        if all(x is None for x in state):
                            query = query.where(TaskInstance.state.is_(None))
                        else:
                            not_none_state = [s for s in state if s]
                            query = query.where(
                                or_(TaskInstance.state.in_(not_none_state), TaskInstance.state.is_(None))
                            )
                    else:
                        query = query.where(TaskInstance.state.in_(state))

            if exclude_run_ids:
                query = query.where(TaskInstance.run_id.not_in(exclude_run_ids))
            return query

        tis_full = apply_state_filter(tis_full)

        if exclude_task_ids is None:
            pass  # Disable filter if not set.
        elif isinstance(next(iter(exclude_task_ids), None), str):
            tis_full = tis_full.where(TaskInstance.task_id.notin_(exclude_task_ids))
        else:
            tis_full = tis_full.where(
                tuple_(TaskInstance.task_id, public_map_index_expression(TaskInstance)).not_in(
                    exclude_task_ids
                )
            )

        return session.scalars(tis_full)

    @overload
    def clear(
        self,
        *,
        dry_run: Literal[True],
        task_ids: Collection[str | tuple[str, int]] | None = None,
        run_id: str,
        only_failed: bool = False,
        only_running: bool = False,
        only_new: Literal[True],
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> set[str]: ...  # pragma: no cover

    @overload
    def clear(
        self,
        *,
        dry_run: Literal[True],
        task_ids: Collection[str | tuple[str, int]] | None = None,
        run_id: str,
        only_failed: bool = False,
        only_running: bool = False,
        only_new: Literal[False] = False,
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> list[TaskInstance]: ...  # pragma: no cover

    @overload
    def clear(
        self,
        *,
        dry_run: Literal[True],
        task_ids: Collection[str | tuple[str, int]] | None = None,
        run_id: str,
        only_failed: bool = False,
        only_running: bool = False,
        only_new: bool,
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> set[str] | list[TaskInstance]: ...  # pragma: no cover

    @overload
    def clear(
        self,
        *,
        task_ids: Collection[str | tuple[str, int]] | None = None,
        run_id: str,
        only_failed: bool = False,
        only_running: bool = False,
        only_new: bool = False,
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        dry_run: Literal[False] = False,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> int: ...  # pragma: no cover

    @overload
    def clear(
        self,
        *,
        dry_run: Literal[True],
        task_ids: Collection[str | tuple[str, int]] | None = None,
        start_date: datetime.datetime | None = None,
        end_date: datetime.datetime | None = None,
        only_failed: bool = False,
        only_running: bool = False,
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> list[TaskInstance]: ...  # pragma: no cover

    @overload
    def clear(
        self,
        *,
        task_ids: Collection[str | tuple[str, int]] | None = None,
        start_date: datetime.datetime | None = None,
        end_date: datetime.datetime | None = None,
        only_failed: bool = False,
        only_running: bool = False,
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        dry_run: Literal[False] = False,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> int: ...  # pragma: no cover

    @provide_session
    def clear(
        self,
        task_ids: Collection[str | tuple[str, int]] | None = None,
        *,
        run_id: str | None = None,
        start_date: datetime.datetime | None = None,
        end_date: datetime.datetime | None = None,
        only_failed: bool = False,
        only_running: bool = False,
        only_new: bool = False,
        dag_run_state: DagRunState | Literal[False] = DagRunState.QUEUED,
        dry_run: bool = False,
        session: Session = NEW_SESSION,
        exclude_task_ids: frozenset[str] | frozenset[tuple[str, int]] | None = frozenset(),
        exclude_run_ids: frozenset[str] | None = frozenset(),
        run_on_latest_version: bool = False,
        keep_task_state: bool = False,
        prevent_running_task: bool | None = None,
    ) -> int | Iterable[TaskInstance] | set[str]:
        """
        Clear a set of task instances associated with the current dag for a specified date range.

        :param task_ids: List of task ids or (``task_id``, ``map_index``) tuples to clear
        :param run_id: The run_id for which the tasks should be cleared
        :param start_date: The minimum logical_date to clear
        :param end_date: The maximum logical_date to clear
        :param only_failed: Only clear failed tasks
        :param only_running: Only clear running tasks.
        :param only_new: Only newly added tasks in the latest version without clearing existing tasks
        :param dag_run_state: state to set DagRun to. If set to False, dagrun state will not
            be changed.
        :param dry_run: Find the tasks to clear but don't clear them.
        :param run_on_latest_version: whether to run on latest serialized DAG and Bundle version
        :param keep_task_state: keep the ``task_state_store`` entries so cleared tasks resume from them
        :param prevent_running_task: raise instead of clearing a task instance that is running
        :param session: The sqlalchemy session to use
        :param exclude_task_ids: A set of ``task_id`` or (``task_id``, ``map_index``)
            tuples that should not be cleared. A task excluded here is still archived when it sits in
            a later pass of a loop whose gate is cleared.
        :param exclude_run_ids: A set of ``run_id`` or (``run_id``)

        A dry run also lists the task instances of later loop passes that clearing a gate archives.
        """
        from airflow.models.task_coordinates import LOOP_GATE_OPERATOR
        from airflow.models.taskinstance import (
            TaskInstance,
            _get_new_task_ids,
            _update_dagrun_to_latest_version,
            clear_task_instances_for_runs,
            select_loop_clear_scope,
        )

        if only_new:
            if task_ids is not None:
                raise ValueError("only_new and task_ids are mutually exclusive")
            if only_failed:
                raise ValueError("only_new and only_failed are mutually exclusive")
            if only_running:
                raise ValueError("only_new and only_running are mutually exclusive")
            if not run_id:
                raise ValueError("only_new requires run_id to be specified")
            task_ids = _get_new_task_ids(self.dag_id, run_id, session)

            if dry_run:
                return set(task_ids)
            if task_ids:
                _update_dagrun_to_latest_version(self.dag_id, run_id, session)

        state: list[TaskInstanceState] = []
        if only_failed:
            state += [TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED]
        if only_running:
            # Yes, having `+=` doesn't make sense, but this was the existing behaviour
            state += [TaskInstanceState.RUNNING]

        if task_ids is not None:
            plain_task_ids: set[str] = {tid[0] if isinstance(tid, tuple) else tid for tid in task_ids}
            if plain_task_ids:
                added_ids = (
                    set(
                        self.partial_subset(
                            task_ids=plain_task_ids,
                            include_downstream=False,
                            include_upstream=False,
                        ).task_dict
                    )
                    - plain_task_ids
                )
                if added_ids:
                    task_ids = [*task_ids, *added_ids]

        tis_result = self._get_task_instances(
            task_ids=task_ids,
            start_date=start_date,
            end_date=end_date,
            run_id=run_id,
            state=state,
            session=session,
            exclude_task_ids=exclude_task_ids,
            exclude_run_ids=exclude_run_ids,
        )

        if dry_run:
            dry_run_tis = list(tis_result)
            if only_failed or only_running:
                return dry_run_tis
            listed_ids = {ti.id for ti in dry_run_tis}
            archive_ids: set[UUID] = set()
            gate_runs = {(ti.dag_id, ti.run_id) for ti in dry_run_tis if ti.operator == LOOP_GATE_OPERATOR}
            for gate_run in sorted(gate_runs):
                archive_ids |= select_loop_clear_scope(
                    [ti for ti in dry_run_tis if (ti.dag_id, ti.run_id) == gate_run],
                    downstream=False,
                    session=session,
                ).archive_ids
            if not archive_ids - listed_ids:
                return dry_run_tis
            return [
                *dry_run_tis,
                *session.scalars(select(TaskInstance).where(TaskInstance.id.in_(archive_ids - listed_ids))),
            ]

        tis = list(tis_result)

        count = len(tis)
        if count == 0:
            return 0

        clear_task_instances_for_runs(
            tis,
            session=session,
            dag_run_state=dag_run_state,
            run_on_latest_version=run_on_latest_version,
            keep_task_state=keep_task_state,
            prevent_running_task=prevent_running_task,
            later_loop_iterations=not (only_failed or only_running),
            whole_task_keys={
                (ti.dag_id, ti.run_id, ti.task_id)
                for ti in tis
                if not only_failed
                and not only_running
                and (task_ids is None or ti.task_id in task_ids)
                and not any(
                    isinstance(excluded, tuple) and excluded[0] == ti.task_id
                    for excluded in exclude_task_ids or ()
                )
            },
        )

        session.flush()
        return count

    @classmethod
    def clear_dags(
        cls,
        dags: Iterable[SerializedDAG],
        *,
        start_date=None,
        end_date=None,
        only_failed=False,
        only_running=False,
        dag_run_state=DagRunState.QUEUED,
        dry_run: bool = False,
        keep_task_state: bool = False,
    ):
        if dry_run:
            tis = itertools.chain.from_iterable(
                dag.clear(
                    start_date=start_date,
                    end_date=end_date,
                    only_failed=only_failed,
                    only_running=only_running,
                    dag_run_state=dag_run_state,
                    dry_run=True,
                )
                for dag in dags
            )
            return list(tis)

        return sum(
            dag.clear(
                start_date=start_date,
                end_date=end_date,
                only_failed=only_failed,
                only_running=only_running,
                dag_run_state=dag_run_state,
                dry_run=False,
                keep_task_state=keep_task_state,
            )
            for dag in dags
        )

    def get_edge_info(self, upstream_task_id: str, downstream_task_id: str) -> EdgeInfoType:
        """Return edge information for the given pair of tasks or an empty edge if there is no information."""
        # Note - older serialized dags may not have edge_info being a dict at all
        empty = cast("EdgeInfoType", {})
        if self.edge_info:
            return self.edge_info.get(upstream_task_id, {}).get(downstream_task_id, empty)
        return empty


@provide_session
def _create_orm_dagrun(
    *,
    dag: SerializedDAG,
    run_id: str,
    logical_date: datetime.datetime | None,
    data_interval: DataInterval | None,
    run_after: datetime.datetime,
    start_date: datetime.datetime | None,
    conf: Any,
    state: DagRunState | None,
    run_type: DagRunType,
    creating_job_id: int | None,
    backfill_id: NonNegativeInt | None,
    triggered_by: DagRunTriggeredByType,
    triggering_user_name: str | None = None,
    partition_key: str | None = None,
    bundle_version: str | None = None,
    partition_date: datetime.datetime | None = None,
    note: str | None = None,
    dag_version: DagVersion | None = None,
    resolved_dag: SerializedDAG | None = None,
    session: Session = NEW_SESSION,
) -> DagRun:
    resolved_bundle_version: str | None = None
    use_resolved_dag = False
    if dag_version is not None:
        resolved_bundle_version = bundle_version
        use_resolved_dag = True
    else:
        if not dag.disable_bundle_versioning:
            resolved_bundle_version = session.scalar(
                select(DagModel.bundle_version).where(DagModel.dag_id == dag.dag_id)
            )
        dag_version = DagVersion.get_latest_version(dag.dag_id, session=session)

    if not dag_version:
        raise AirflowException(f"Cannot create DagRun for DAG {dag.dag_id} because the dag is not serialized")

    run = DagRun(
        dag_id=dag.dag_id,
        run_id=run_id,
        logical_date=logical_date,
        start_date=start_date,
        run_after=run_after,
        conf=conf,
        state=state,
        run_type=run_type,
        creating_job_id=creating_job_id,
        data_interval=data_interval,
        triggered_by=triggered_by,
        triggering_user_name=triggering_user_name,
        backfill_id=backfill_id,
        bundle_version=resolved_bundle_version,
        partition_key=partition_key,
        partition_date=partition_date,
        note=note,
    )
    # Load defaults into the following two fields to ensure result can be serialized detached
    max_log_template_id = session.scalar(select(func.max(LogTemplate.__table__.c.id)))
    run.log_template_id = int(max_log_template_id) if max_log_template_id is not None else 0
    run.created_dag_version = dag_version
    run.consumed_asset_events = []
    session.add(run)
    session.flush()
    run.dag = dag
    if use_resolved_dag:
        run.dag = resolved_dag if resolved_dag is not None else dag_version.serialized_dag.dag
    # create the associated task instances
    # state is None at the moment of creation
    run.verify_integrity(session=session, dag_version_id=dag_version.id)
    return run

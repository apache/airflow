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

from collections import defaultdict
from collections.abc import Callable, Collection, Iterator
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta
from threading import Lock
from typing import TYPE_CHECKING, Any, cast

import pendulum
import sqlalchemy as sa
import structlog
from cachetools import TTLCache
from dateutil.relativedelta import relativedelta
from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    and_,
    case,
    event,
    func,
    inspect as sa_inspect,
    or_,
    select,
)
from sqlalchemy.ext.associationproxy import association_proxy
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import (
    Mapped,
    Session,
    backref,
    joinedload,
    load_only,
    mapped_column,
    relationship,
)
from sqlalchemy.sql import expression

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.assets.evaluation import AssetEvaluator
from airflow.configuration import conf as airflow_conf
from airflow.exceptions import AirflowException
from airflow.listeners.listener import get_listener_manager
from airflow.models.asset import AssetDagRunQueue, build_consumed_by_dag_clause
from airflow.models.base import Base, StringID
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.team import Team
from airflow.serialization.definitions.assets import SerializedAssetUniqueKey
from airflow.serialization.definitions.notset import NOTSET, ArgNotSet, is_arg_set
from airflow.serialization.encoders import DAT, encode_deadline_alert
from airflow.serialization.enums import Encoding
from airflow.timetables.base import DataInterval, PartitionMapperInfo, Timetable
from airflow.timetables.interval import CronDataIntervalTimetable, DeltaDataIntervalTimetable
from airflow.timetables.simple import NullTimetable, OnceTimetable
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.sqlalchemy import UtcDateTime, with_row_locks
from airflow.utils.state import DagRunState, DagSchedulingState
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from typing import TypeAlias

    from dateutil.relativedelta import relativedelta
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import SessionTransaction
    from sqlalchemy.orm.state import InstanceState
    from sqlalchemy.sql.elements import ColumnElement

    from airflow.sdk import Context
    from airflow.serialization.definitions.assets import (
        SerializedAsset,
        SerializedAssetAlias,
        SerializedAssetBase,
    )
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.serialized_objects import LazyDeserializedDAG
    from airflow.utils.sqlalchemy import Select

    UKey: TypeAlias = SerializedAssetUniqueKey
    DagStateChangeCallback = Callable[[Context], None]
    ScheduleInterval = None | str | timedelta | relativedelta

    ScheduleArg = (
        ScheduleInterval
        | Timetable
        | SerializedAssetBase
        | Collection[SerializedAsset | SerializedAssetAlias]
    )

log = structlog.getLogger(__name__)

TAG_MAX_LEN = 100

_PENDING_SCHEDULING_STATE_CHANGES_KEY = "pending_dag_scheduling_state_changes"
_COMMITTED_SCHEDULING_STATE_CHANGES_KEY = "committed_dag_scheduling_state_changes"

_team_name_cache_ttl = airflow_conf.getint("core", "team_name_cache_ttl", fallback=30)
_team_name_cache: TTLCache = TTLCache(maxsize=1024, ttl=_team_name_cache_ttl)
_team_name_cache_lock = Lock()


def clear_team_name_cache() -> None:
    """Drop all cached Dag team names (test isolation; the cache is keyed by dag_id)."""
    with _team_name_cache_lock:
        _team_name_cache.clear()


def _get_cached_team_name(dag_id: str) -> str | None | ArgNotSet:
    with _team_name_cache_lock:
        return _team_name_cache.get(dag_id, NOTSET)


def _cache_team_name(dag_id: str, team_name: str | None) -> str | None:
    with _team_name_cache_lock:
        return _team_name_cache.setdefault(dag_id, team_name)


def infer_automated_data_interval(timetable: Timetable, logical_date: datetime) -> DataInterval:
    """
    Infer a data interval for a run against this DAG.

    This method is used to bridge runs created prior to AIP-39
    implementation, which do not have an explicit data interval. Therefore,
    this method only considers ``schedule_interval`` values valid prior to
    Airflow 2.2.

    DO NOT call this method if there is a known data interval.

    :meta private:
    """
    if timetable.asset_triggered or issubclass(
        timetable_type := type(timetable), (NullTimetable, OnceTimetable)
    ):
        return DataInterval.exact(timezone.coerce_datetime(logical_date))
    start = timezone.coerce_datetime(logical_date)
    if issubclass(timetable_type, CronDataIntervalTimetable):
        end = cast("CronDataIntervalTimetable", timetable)._get_next(start)
    elif issubclass(timetable_type, DeltaDataIntervalTimetable):
        end = cast("DeltaDataIntervalTimetable", timetable)._get_next(start)
    # Contributors: When the exception below is raised, you might want to
    # add an 'elif' block here to handle custom timetables. Stop! The bug
    # you're looking for is instead at when the DAG run (represented by
    # logical_date) was created. See GH-31969 for an example:
    # * Wrong fix: GH-32074 (modifies this function).
    # * Correct fix: GH-32118 (modifies the DAG run creation code).
    else:
        raise ValueError(f"Not a valid timetable: {timetable!r}")
    return DataInterval(start, end)


def get_run_data_interval(timetable: Timetable, run: DagRun | None) -> DataInterval | None:
    """
    Get the data interval of this run.

    For compatibility, this method infers the data interval from the DAG's
    schedule if the run does not have an explicit one set, which is possible for
    runs created prior to AIP-39.

    This function is private to Airflow core and should not be depended on as a
    part of the Python API.

    :meta private:
    """
    if not run:
        return run

    if run.partition_key is not None:
        return None

    if (
        data_interval := _get_model_data_interval(run, "data_interval_start", "data_interval_end")
    ) is not None:
        return data_interval

    if (
        data_interval := timetable.infer_manual_data_interval(run_after=pendulum.instance(run.run_after))
    ) is not None:
        return data_interval

    # Compatibility: runs created before AIP-39 implementation don't have an
    # explicit data interval. Try to infer from the logical date.
    if TYPE_CHECKING:
        assert run.logical_date is not None
    return infer_automated_data_interval(timetable, run.logical_date)


def get_next_data_interval(timetable: Timetable, dag_model: DagModel) -> DataInterval | None:
    """
    Get the data interval of the next scheduled run.

    For compatibility, this method infers the data interval from the DAG's
    schedule if the run does not have an explicit one set, which is possible
    for runs created prior to AIP-39.

    This function is private to Airflow core and should not be depended on as a
    part of the Python API.

    :meta private:
    """
    if dag_model.next_dagrun is None:  # Next run not scheduled.
        return None
    data_interval = dag_model.next_dagrun_data_interval
    if data_interval is not None:
        return data_interval

    # Compatibility: A run was scheduled without an explicit data interval.
    # This means the run was scheduled before AIP-39 implementation. Try to
    # infer from the logical date.
    return infer_automated_data_interval(timetable, dag_model.next_dagrun)


class InconsistentDataInterval(AirflowException):
    """
    Exception raised when a model populates data interval fields incorrectly.

    The data interval fields should either both be None (for runs scheduled
    prior to AIP-39), or both be datetime (for runs scheduled after AIP-39 is
    implemented). This is raised if exactly one of the fields is None.
    """

    _template = (
        "Inconsistent {cls}: {start[0]}={start[1]!r}, {end[0]}={end[1]!r}, "
        "they must be either both None or both datetime"
    )

    def __init__(self, instance: Any, start_field_name: str, end_field_name: str) -> None:
        self._class_name = type(instance).__name__
        self._start_field = (start_field_name, getattr(instance, start_field_name))
        self._end_field = (end_field_name, getattr(instance, end_field_name))

    def __str__(self) -> str:
        return self._template.format(cls=self._class_name, start=self._start_field, end=self._end_field)


def _get_model_data_interval(
    instance: Any,
    start_field_name: str,
    end_field_name: str,
) -> DataInterval | None:
    start = timezone.coerce_datetime(getattr(instance, start_field_name))
    end = timezone.coerce_datetime(getattr(instance, end_field_name))
    if start is None:
        if end is not None:
            raise InconsistentDataInterval(instance, start_field_name, end_field_name)
        return None
    if end is None:
        raise InconsistentDataInterval(instance, start_field_name, end_field_name)
    return DataInterval(start, end)


def get_last_dagrun(dag_id: str, session: Session, include_manually_triggered: bool = False) -> DagRun | None:
    """
    Return the last dag run for a dag, None if there was none.

    Last dag run can be any type of run e.g. scheduled or backfilled.
    Overridden DagRuns are ignored.
    """
    DR = DagRun
    query = select(DR).where(DR.dag_id == dag_id, DR.logical_date.is_not(None))
    if not include_manually_triggered:
        query = query.where(DR.run_type != DagRunType.MANUAL)
    query = query.order_by(DR.logical_date.desc())
    return session.scalar(query.limit(1))


class DagTag(Base):
    """A tag name per dag, to allow quick filtering in the DAG view."""

    __tablename__ = "dag_tag"
    name: Mapped[str] = mapped_column(String(TAG_MAX_LEN), primary_key=True)
    dag_id: Mapped[str] = mapped_column(
        StringID(),
        ForeignKey("dag.dag_id", name="dag_tag_dag_id_fkey", ondelete="CASCADE"),
        primary_key=True,
    )

    __table_args__ = (Index("idx_dag_tag_dag_id", dag_id),)

    def __repr__(self):
        return self.name


class DagOwnerAttributes(Base):
    """
    Table defining different owner attributes.

    For example, a link for an owner that will be passed as a hyperlink to the "DAGs" view.
    """

    __tablename__ = "dag_owner_attributes"
    dag_id: Mapped[str] = mapped_column(
        StringID(),
        ForeignKey("dag.dag_id", name="dag.dag_id", ondelete="CASCADE"),
        nullable=False,
        primary_key=True,
    )
    owner: Mapped[str] = mapped_column(String(500), primary_key=True, nullable=False)
    link: Mapped[str] = mapped_column(String(500), nullable=False)

    def __repr__(self):
        return f"<DagOwnerAttributes: dag_id={self.dag_id}, owner={self.owner}, link={self.link}>"

    @classmethod
    def get_all(cls, session: Session) -> dict[str, dict[str, str]]:
        dag_links: dict = defaultdict(dict)
        for obj in session.scalars(select(cls)):
            dag_links[obj.dag_id].update({obj.owner: obj.link})
        return dag_links


class DagModel(Base):
    """Table containing DAG properties."""

    __tablename__ = "dag"
    """
    These items are stored in the database for state related information.
    """
    dag_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    # A DAG can be paused from the UI / DB
    # Set this default value of is_paused based on a configuration value!
    is_paused_at_creation = airflow_conf.getboolean("core", "dags_are_paused_at_creation")
    # active_history keeps the previous flags in the attribute history even when they were expired,
    # so a flush can report the scheduling state a Dag moved away from.
    is_paused: Mapped[bool] = mapped_column(Boolean, default=is_paused_at_creation, active_history=True)
    is_draining: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="0", active_history=True
    )
    # Whether that DAG was seen on the last DagBag load
    is_stale: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    exceeds_max_non_backfill: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="0"
    )
    # Last time the scheduler started
    last_parsed_time: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    # How long it took to parse this file
    last_parse_duration: Mapped[float | None] = mapped_column(Float, nullable=True)
    # Time when the DAG last received a refresh signal
    # (e.g. the DAG's "refresh" button was clicked in the web UI)
    last_expired: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    # The location of the file containing the DAG object
    # Note: Do not depend on fileloc pointing to a file; in the case of a
    # packaged DAG, it will point to the subpath of the DAG within the
    # associated zip.
    fileloc: Mapped[str | None] = mapped_column(String(2000), nullable=True)
    relative_fileloc: Mapped[str | None] = mapped_column(String(2000), nullable=True)
    bundle_name: Mapped[str] = mapped_column(StringID(), ForeignKey("dag_bundle.name"), nullable=False)
    # The version of the bundle the last time the DAG was processed
    bundle_version: Mapped[str | None] = mapped_column(String(200), nullable=True)
    # String representing the owners
    owners: Mapped[str | None] = mapped_column(String(2000), nullable=True)
    # Display name of the dag
    _dag_display_property_value: Mapped[str | None] = mapped_column(
        "dag_display_name", String(2000), nullable=True
    )
    # Description of the dag
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Timetable Type
    timetable_type: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    # Timetable summary
    timetable_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Timetable description
    timetable_description: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    # Whether the timetable do partitioning.
    timetable_partitioned: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="0")
    # Whether the timetable is periodic (supports backfilling).
    timetable_periodic: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="0")
    # Whether the timetable's scheduled runs are gated on an asset condition.
    timetable_asset_gated: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="0")
    # Cached partition mapper metadata for partitioned timetables, populated
    # during Dag serialization so the UI can resolve mapper attributes without
    # deserializing the timetable. See ``PartitionMapperInfo`` for the per-asset
    # entry shape; empty list for timetables without per-asset partition mappers.
    # No ``server_default`` — MySQL refuses literal defaults on JSON columns;
    # the migration backfills existing rows and ``default=list`` covers new
    # ORM inserts that don't pass an explicit value.
    partition_mapper_info: Mapped[list[PartitionMapperInfo]] = mapped_column(
        sa.JSON(), nullable=False, default=list
    )
    # Asset expression based on asset triggers
    asset_expression: Mapped[dict[str, Any] | None] = mapped_column(sa.JSON(), nullable=True)
    # DAG deadline information
    _deadline: Mapped[dict[str, Any] | None] = mapped_column("deadline", sa.JSON(), nullable=True)
    # Tags for view filter
    tags = relationship("DagTag", cascade="all, delete, delete-orphan", backref=backref("dag"))
    # Dag owner links for DAGs view
    dag_owner_links = relationship(
        "DagOwnerAttributes", cascade="all, delete, delete-orphan", backref=backref("dag")
    )

    max_active_tasks: Mapped[int] = mapped_column(Integer, nullable=False)
    max_active_runs: Mapped[int | None] = mapped_column(
        Integer, nullable=True
    )  # todo: should not be nullable if we have a default
    max_consecutive_failed_dag_runs: Mapped[int] = mapped_column(Integer, nullable=False)

    has_task_concurrency_limits: Mapped[bool] = mapped_column(Boolean, nullable=False)
    has_import_errors: Mapped[bool | None] = mapped_column(Boolean(), default=False, server_default="0")
    fail_fast: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="0")
    allowed_run_types: Mapped[list[str] | None] = mapped_column(sa.JSON(), nullable=True)

    # The logical date of the next dag run.
    next_dagrun: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    # Must be either both NULL or both datetime.
    next_dagrun_data_interval_start: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    next_dagrun_data_interval_end: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    next_dagrun_partition_key: Mapped[str | None] = mapped_column(String(255))
    next_dagrun_partition_date: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    # Earliest time at which this ``next_dagrun`` can be created.
    next_dagrun_create_after: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    __table_args__ = (
        Index("idx_next_dagrun_create_after", next_dagrun_create_after, unique=False),
        Index("idx_dag_is_draining", is_draining, unique=False),
        Index("idx_dag_bundle_name_is_stale", bundle_name, is_stale),
        CheckConstraint("NOT (is_paused AND is_draining)", name="dag_pause_state_valid"),
    )

    schedule_asset_references = relationship(
        "DagScheduleAssetReference",
        back_populates="dag",
        cascade="all, delete, delete-orphan",
    )
    schedule_asset_alias_references = relationship(
        "DagScheduleAssetAliasReference",
        back_populates="dag",
        cascade="all, delete, delete-orphan",
    )
    schedule_asset_name_references = relationship(
        "DagScheduleAssetNameReference",
        back_populates="dag",
        cascade="all, delete, delete-orphan",
    )
    schedule_asset_uri_references = relationship(
        "DagScheduleAssetUriReference",
        back_populates="dag",
        cascade="all, delete, delete-orphan",
    )
    schedule_assets = association_proxy("schedule_asset_references", "asset")
    task_inlet_asset_references = relationship(
        "TaskInletAssetReference",
        cascade="all, delete, delete-orphan",
    )
    task_outlet_asset_references = relationship(
        "TaskOutletAssetReference",
        cascade="all, delete, delete-orphan",
    )
    NUM_DAGS_PER_DAGRUN_QUERY = airflow_conf.getint(
        "scheduler", "max_dagruns_to_create_per_loop", fallback=10
    )
    dag_versions = relationship(
        "DagVersion", back_populates="dag_model", cascade="all, delete, delete-orphan"
    )
    # Path from a Dag to its owning team, used by ``team_name`` below. ``lazy="raise"`` keeps the
    # traversal opt-in so a caller that forgets eager_load_teams() cannot emit a silent N+1.
    bundle = relationship("DagBundleModel", viewonly=True, lazy="raise")

    @property
    def team_name(self) -> str | None:
        """Name of the team owning this Dag, or ``None`` when it is not team-owned."""
        if not airflow_conf.getboolean("core", "multi_team"):
            return None

        state: InstanceState = sa_inspect(self)
        if "bundle" in state.unloaded:
            # Serialization paths that fetch a Dag by primary key cannot apply loader options
            # (e.g. Deadline.handle_miss, asset materialization), so fall back to the cached
            # resolver rather than tripping ``lazy="raise"``. Reuse this instance's own session:
            # ``get_team_name`` opens a scoped session when none is passed, and that is the *same*
            # scoped session the caller holds, so closing it on exit would detach
            # every object still in use.
            if state.session is not None:
                return DagModel.get_team_name(self.dag_id, session=state.session)
            return DagModel.get_team_name(self.dag_id)
        return self.bundle.team_name if self.bundle else None

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        if self.max_active_tasks is None:
            self.max_active_tasks = airflow_conf.getint("core", "max_active_tasks_per_dag")

        if self.max_active_runs is None:
            self.max_active_runs = airflow_conf.getint("core", "max_active_runs_per_dag")

        if self.max_consecutive_failed_dag_runs is None:
            self.max_consecutive_failed_dag_runs = airflow_conf.getint(
                "core", "max_consecutive_failed_dag_runs_per_dag"
            )

        if self.has_task_concurrency_limits is None:
            # Be safe -- this will be updated later once the DAG is parsed
            self.has_task_concurrency_limits = True

    def __repr__(self):
        return f"<DAG: {self.dag_id}>"

    @property
    def scheduling_state(self) -> DagSchedulingState:
        """Return the Dag's scheduling state."""
        return _get_scheduling_state(is_paused=self.is_paused, is_draining=self.is_draining)

    def set_scheduling_state(self, state: DagSchedulingState) -> None:
        """
        Set the Dag's scheduling state.

        Writers must change the state through the ORM rather than a bulk UPDATE: changes are picked up
        when they are flushed and reported to the ``on_dag_scheduling_state_change`` listener hook once
        the outermost transaction has committed.
        """
        self.is_paused = state == DagSchedulingState.PAUSED
        self.is_draining = state == DagSchedulingState.DRAINING

    @classmethod
    def start_drain(cls, dag_id: str, *, session: Session) -> None:
        """
        Put the Dag into the draining state.

        Lock the Dag row and change its scheduling state in the caller's transaction.
        Call this in the transaction that creates the explicit runs so the state change
        commits or rolls back with them.
        """
        dag_model = session.scalars(
            with_row_locks(
                select(cls).where(cls.dag_id == dag_id), of=cls, session=session
            ).execution_options(populate_existing=True)
        ).one()
        dag_model.set_scheduling_state(DagSchedulingState.DRAINING)

    def is_rollup_asset(self, *, name: str, uri: str) -> bool:
        """
        Return whether the asset identified by *name*/*uri* uses a rollup mapper.

        Reads the cached ``partition_mapper_info`` populated during Dag
        serialization, mirroring ``PartitionedAssetTimetable.get_partition_mapper``.

        Entries come from three shapes:

        - Regular ``Asset`` → ``{"name": ..., "uri": ..., "is_rollup": ...}``
        - ``Asset.ref(name=...)`` (``SerializedAssetNameRef``) → ``{"name": ..., "is_rollup": ...}``
        - ``Asset.ref(uri=...)`` (``SerializedAssetUriRef``) → ``{"uri": ..., "is_rollup": ...}``

        Name match wins over uri match (any name hit in the list outranks
        any uri hit), so the first pass scans for a name match and the
        second pass falls back to uri. The uri pass exists for uri-only
        ref entries (which carry no ``name`` field) — without it, those
        refs would never resolve.
        """
        for entry in self.partition_mapper_info:
            if entry.get("name") == name:
                return entry["is_rollup"]
        for entry in self.partition_mapper_info:
            if entry.get("uri") == uri:
                return entry["is_rollup"]
        return False

    @property
    def has_rollup_mappers(self) -> bool:
        """Whether any cached partition mapper is a rollup mapper."""
        return any(entry["is_rollup"] for entry in self.partition_mapper_info)

    @property
    def next_dagrun_data_interval(self) -> DataInterval | None:
        return _get_model_data_interval(
            self,
            "next_dagrun_data_interval_start",
            "next_dagrun_data_interval_end",
        )

    @next_dagrun_data_interval.setter
    def next_dagrun_data_interval(self, value: tuple[datetime, datetime] | None) -> None:
        if value is None:
            self.next_dagrun_data_interval_start = self.next_dagrun_data_interval_end = None
        else:
            self.next_dagrun_data_interval_start, self.next_dagrun_data_interval_end = value

    @property
    def deadline(self):
        """Get deadline alert UUID references."""
        return self._deadline

    @deadline.setter
    def deadline(self, value):
        """Set and serialize the deadline alert."""
        if value is None:
            self._deadline = None
        elif isinstance(value, list):
            self._deadline = [
                item
                if isinstance(item, (dict, str))
                else {Encoding.TYPE: DAT.DEADLINE_ALERT, Encoding.VAR: encode_deadline_alert(item)}
                for item in value
            ]
        elif isinstance(value, dict):
            self._deadline = value
        else:
            self._deadline = {Encoding.TYPE: DAT.DEADLINE_ALERT, Encoding.VAR: encode_deadline_alert(value)}

    @property
    def timezone(self):
        return settings.TIMEZONE

    @staticmethod
    @provide_session
    def get_dagmodel(dag_id: str, *, session: Session = NEW_SESSION) -> DagModel | None:
        return session.get(
            DagModel,
            dag_id,
        )

    @classmethod
    @provide_session
    def get_current(cls, dag_id: str, *, session: Session = NEW_SESSION) -> DagModel | None:
        return session.scalar(select(cls).where(cls.dag_id == dag_id))

    @provide_session
    def get_last_dagrun(
        self, *, session: Session = NEW_SESSION, include_manually_triggered: bool = False
    ) -> DagRun | None:
        return get_last_dagrun(
            self.dag_id, session=session, include_manually_triggered=include_manually_triggered
        )

    def get_is_active(self, *, session: Session | None = None) -> bool:
        """Provide interface compatibility to 'DAG'."""
        return not self.is_stale

    @staticmethod
    @provide_session
    def get_paused_dag_ids(dag_ids: list[str], *, session: Session = NEW_SESSION) -> set[str]:
        """
        Given a list of dag_ids, get a set of Paused Dag Ids.

        :param dag_ids: List of Dag ids
        :param session: ORM Session
        :return: Paused Dag_ids
        """
        paused_dag_ids = session.scalars(
            select(DagModel.dag_id)
            .where(DagModel.is_paused == expression.true())
            .where(DagModel.dag_id.in_(dag_ids))
        )

        return set(paused_dag_ids)

    @property
    def safe_dag_id(self):
        return self.dag_id.replace(".", "__dot__")

    @hybrid_property
    def dag_display_name(self) -> str:
        return self._dag_display_property_value or self.dag_id

    @dag_display_name.expression  # type: ignore[no-redef]
    def dag_display_name(cls: type[DagModel]) -> ColumnElement[Any]:
        """
        Expression part of the ``dag_display`` name hybrid property.

        :meta private:
        """
        return case(
            (cls._dag_display_property_value.is_not(None), cls._dag_display_property_value),
            else_=cls.dag_id,
        )

    @classmethod
    @provide_session
    def deactivate_deleted_dags(
        cls,
        bundle_name: str,
        rel_filelocs: Collection[str],
        *,
        session: Session = NEW_SESSION,
    ) -> bool:
        """
        Set ``is_active=False`` on the DAGs for which the DAG files have been removed.

        :param bundle_name: bundle for filelocs
        :param rel_filelocs: relative filelocs for bundle
        :param session: ORM Session
        :return: True if any DAGs were marked as stale, False otherwise
        """
        log.debug("Deactivating DAGs (for which DAG files are deleted) from %s table ", cls.__tablename__)
        rel_filelocs = set(rel_filelocs)
        dag_models = session.scalars(
            select(cls)
            .where(
                cls.bundle_name == bundle_name,
            )
            .options(
                load_only(
                    cls.relative_fileloc,
                    cls.is_stale,
                ),
            )
        )

        any_deactivated = False
        for dm in dag_models:
            if dm.relative_fileloc not in rel_filelocs:
                dm.is_stale = True
                any_deactivated = True

        return any_deactivated

    @classmethod
    def dags_needing_dagruns(cls, session: Session) -> tuple[Any, dict[str, datetime]]:
        """
        Return (and lock) a list of Dag objects that are due to create a new DagRun.

        This will return a resultset of rows that is row-level-locked with a "SELECT ... FOR UPDATE" query,
        you should ensure that any scheduling decisions are made in a single transaction -- as soon as the
        transaction is committed it will be unlocked.

        For asset-triggered and asset-gated scheduling, Dags that have ``AssetDagRunQueue`` rows
        but no matching ``SerializedDagModel`` row are omitted from the asset-aware scheduling
        buckets until serialization exists; ADRQs are **not** deleted here so the scheduler can
        re-evaluate on a later run.

        :meta private:
        """
        from airflow.models.serialized_dag import SerializedDagModel

        evaluator = AssetEvaluator(session)

        def dag_ready(dag_id: str, cond: SerializedAssetBase, statuses: dict[UKey, bool]) -> bool:
            try:
                return evaluator.run(cond, statuses)
            except AttributeError:
                # if dag was serialized before 2.9 and we *just* upgraded,
                # we may be dealing with old version.  In that case,
                # just wait for the dag to be reserialized.
                log.warning("Dag '%s' has old serialization; skipping run creation.", dag_id)
                return False
            except Exception:
                log.exception("Dag '%s' failed to be evaluated; assuming not ready", dag_id)
                return False

        # this loads all the ADRQ records.... may need to limit num dags
        adrq_by_dag: dict[str, list[AssetDagRunQueue]] = defaultdict(list)
        for adrq, consumed in session.execute(
            select(
                AssetDagRunQueue,
                build_consumed_by_dag_clause(AssetDagRunQueue.target_dag_id, AssetDagRunQueue.asset_event_id),
            ).options(
                joinedload(AssetDagRunQueue.dag_model),
                joinedload(AssetDagRunQueue.asset),
            )
        ):
            if adrq.dag_model.asset_expression is None:
                # The dag referenced does not actually depend on an asset! This
                # could happen if the dag DID depend on an asset at some point,
                # but no longer does. Delete the stale adrq.
                session.delete(adrq)
            elif not consumed:
                # A row whose event the Dag already consumed is cleaned up when
                # the Dag is next processed. It must not count towards readiness.
                adrq_by_dag[adrq.target_dag_id].append(adrq)

        if adrq_by_dag:
            log.info(
                "Asset-aware Dags with queued events: %s",
                {dag_id: len(adrqs) for dag_id, adrqs in adrq_by_dag.items()},
            )

        dag_statuses: dict[str, dict[UKey, bool]] = {
            dag_id: {SerializedAssetUniqueKey.from_asset(adrq.asset): True for adrq in adrqs}
            for dag_id, adrqs in adrq_by_dag.items()
        }
        ser_dags = SerializedDagModel.get_latest_serialized_dags(dag_ids=list(dag_statuses), session=session)
        ser_dag_ids = {ser_dag.dag_id for ser_dag in ser_dags}
        if missing_from_serialized := set(adrq_by_dag.keys()) - ser_dag_ids:
            log.info(
                "Dags have queued asset events (ADRQ), but are not found in the serialized_dag table."
                " — skipping Dag run creation: %s",
                sorted(missing_from_serialized),
            )
            for dag_id in missing_from_serialized:
                del adrq_by_dag[dag_id]
                del dag_statuses[dag_id]
        asset_gated_ready_dag_ids: set[str] = set()
        for ser_dag in ser_dags:
            dag_id = ser_dag.dag_id
            statuses = dag_statuses[dag_id]
            timetable = ser_dag.dag.timetable
            ready = dag_ready(dag_id, cond=timetable.asset_condition, statuses=statuses)
            if not ready:
                log.debug("Asset condition not met for dag '%s'", dag_id)
            if timetable.asset_gated and ready:
                asset_gated_ready_dag_ids.add(dag_id)
            if not (timetable.asset_triggered and ready):
                # Only satisfied asset-triggered Dags stay in the asset-triggered bucket
                # (adrq_by_dag feeds triggered_date_by_dag below).
                del adrq_by_dag[dag_id]
                del dag_statuses[dag_id]
        del dag_statuses

        # triggered dates for asset triggered dags
        triggered_date_by_dag: dict[str, datetime] = {
            dag_id: max(adrq.created_at for adrq in adrqs) for dag_id, adrqs in adrq_by_dag.items()
        }
        del adrq_by_dag

        asset_triggered_dag_ids = set(triggered_date_by_dag.keys())
        if asset_triggered_dag_ids:
            # exclude as max active runs has been reached
            exclusion_list = set(
                session.scalars(
                    select(DagModel.dag_id)
                    .join(DagRun.dag_model)
                    .where(DagRun.state.in_((DagRunState.QUEUED, DagRunState.RUNNING)))
                    .where(DagModel.dag_id.in_(asset_triggered_dag_ids))
                    .group_by(DagModel.dag_id)
                    .having(func.count() >= func.max(DagModel.max_active_runs))
                )
            )
            if exclusion_list:
                log.info(
                    "Asset-triggered Dags at max_active_runs, deferring: %s",
                    exclusion_list,
                )
                asset_triggered_dag_ids -= exclusion_list
                triggered_date_by_dag = {
                    k: v for k, v in triggered_date_by_dag.items() if k not in exclusion_list
                }

        time_due = cls.next_dagrun_create_after <= func.now()
        # We limit so that _one_ scheduler doesn't try to do all the creation of dag runs
        query = (
            select(cls)
            .where(
                cls.is_paused == expression.false(),
                cls.is_draining == expression.false(),
                cls.is_stale == expression.false(),
                cls.has_import_errors == expression.false(),
                cls.exceeds_max_non_backfill == expression.false(),
                or_(
                    cls.dag_id.in_(asset_triggered_dag_ids),
                    and_(cls.dag_id.in_(asset_gated_ready_dag_ids), time_due),
                    and_(cls.timetable_asset_gated == expression.false(), time_due),
                ),
            )
            .order_by(cls.next_dagrun_create_after)
            .limit(cls.NUM_DAGS_PER_DAGRUN_QUERY)
        )

        return (
            session.scalars(with_row_locks(query, of=cls, session=session, skip_locked=True)),
            triggered_date_by_dag,
        )

    def calculate_dagrun_date_fields(
        self,
        dag: SerializedDAG | LazyDeserializedDAG,
        *,
        reference_run: DagRun | None,
    ) -> None:
        """
        Calculate ``next_dagrun`` and `next_dagrun_create_after``.

        :param dag: The DAG object
        :param reference_run: The automated run used as the basis for computing the
            next run, or None if not yet scheduled. This is the run the scheduler is
            currently processing, which is not necessarily the latest run of the dag:
            scheduler processing order and concurrent run creation in a distributed
            system mean a newer run may already exist.
        """
        if isinstance(reference_run, datetime):
            raise ValueError(
                "Passing a datetime to `DagModel.calculate_dagrun_date_fields` is not supported. "
                "Provide a data interval instead."
            )

        last_run_info = None
        if reference_run:
            last_run_info = dag.timetable.run_info_from_dag_run(dag_run=reference_run)
        next_dagrun_info = dag.next_dagrun_info(last_automated_run_info=last_run_info)
        if next_dagrun_info is None:
            # there is no next dag run after the last dag run; set everything to None
            self.next_dagrun_data_interval = self.next_dagrun = self.next_dagrun_create_after = None
            self.next_dagrun_partition_key = self.next_dagrun_partition_date = None
        else:
            self.next_dagrun = next_dagrun_info.logical_date
            self.next_dagrun_data_interval = next_dagrun_info.data_interval
            self.next_dagrun_partition_key = next_dagrun_info.partition_key
            self.next_dagrun_partition_date = next_dagrun_info.partition_date
            self.next_dagrun_create_after = next_dagrun_info.run_after
        log.info(
            "setting next dagrun info",
            next_dagrun=str(self.next_dagrun),
            next_dagrun_create_after=str(self.next_dagrun_create_after),
            next_dagrun_data_interval_start=str(self.next_dagrun_data_interval_start),
            next_dagrun_data_interval_end=str(self.next_dagrun_data_interval_end),
            next_dagrun_partition_key=self.next_dagrun_partition_key,
            next_dagrun_partition_date=str(self.next_dagrun_partition_date),
        )

    @staticmethod
    def _build_team_name_query(dag_id: str) -> Select[str]:
        return (
            select(Team.name)
            .join(DagBundleModel.teams)
            .join(DagModel, DagModel.bundle_name == DagBundleModel.name)
            .where(DagModel.dag_id == dag_id)
        )

    @staticmethod
    def get_team_name(dag_id: str, *, session: Session | None = None) -> str | None:
        """Return the team name associated to a Dag or None if it is not owned by a specific team."""
        if is_arg_set(team_name := _get_cached_team_name(dag_id)):
            return team_name
        with create_session() if session is None else nullcontext(session) as session:
            return _cache_team_name(dag_id, session.scalar(DagModel._build_team_name_query(dag_id)))

    @staticmethod
    async def get_team_name_async(dag_id: str, *, session: AsyncSession) -> str | None:
        """Return the team name of a Dag like :meth:`get_team_name`, sharing its cache."""
        if is_arg_set(team_name := _get_cached_team_name(dag_id)):
            return team_name
        return _cache_team_name(dag_id, await session.scalar(DagModel._build_team_name_query(dag_id)))

    @staticmethod
    @provide_session
    def get_dag_id_to_team_name_mapping(
        dag_ids: list[str], *, session: Session = NEW_SESSION
    ) -> dict[str, str | None]:
        stmt = (
            select(DagModel.dag_id, Team.name)
            .join(DagBundleModel.teams)
            .join(DagModel, DagModel.bundle_name == DagBundleModel.name)
            .where(DagModel.dag_id.in_(dag_ids))
        )
        return {dag_id: team_name for dag_id, team_name in session.execute(stmt)}


def _get_scheduling_state(*, is_paused: bool | None, is_draining: bool | None) -> DagSchedulingState:
    if is_paused:
        return DagSchedulingState.PAUSED
    if is_draining:
        return DagSchedulingState.DRAINING
    return DagSchedulingState.ACTIVE


def _get_flushed_flags(dag_state: InstanceState, key: str) -> tuple[bool | None, bool | None]:
    history = dag_state.attrs[key].history
    old = history.deleted[0] if history.deleted else None
    current = history.added[0] if history.added else None
    if history.unchanged:
        old = current = history.unchanged[0]
    return old, current


@event.listens_for(Session, "after_flush")
def _record_scheduling_state_changes(session: Session, flush_context: Any) -> None:
    transaction = session.get_nested_transaction() or session.get_transaction()
    for obj in session.dirty:
        if not isinstance(obj, DagModel):
            continue
        dag_state: InstanceState = sa_inspect(obj)
        old_paused, new_paused = _get_flushed_flags(dag_state, "is_paused")
        old_draining, new_draining = _get_flushed_flags(dag_state, "is_draining")
        old_state = _get_scheduling_state(is_paused=old_paused, is_draining=old_draining)
        new_state = _get_scheduling_state(is_paused=new_paused, is_draining=new_draining)
        if old_state != new_state:
            session.info.setdefault(_PENDING_SCHEDULING_STATE_CHANGES_KEY, []).append(
                (transaction, obj.dag_id, old_state, new_state)
            )


def _is_within(transaction: SessionTransaction | None, ancestor: SessionTransaction) -> bool:
    if ancestor.parent is None:
        return True
    while transaction is not None:
        if transaction is ancestor:
            return True
        transaction = transaction.parent
    return False


@event.listens_for(Session, "after_soft_rollback")
def _discard_rolled_back_scheduling_state_changes(
    session: Session, previous_transaction: SessionTransaction
) -> None:
    changes = session.info.get(_PENDING_SCHEDULING_STATE_CHANGES_KEY)
    if changes:
        changes[:] = [change for change in changes if not _is_within(change[0], previous_transaction)]


@event.listens_for(Session, "after_commit")
def _keep_committed_scheduling_state_changes(session: Session) -> None:
    # A savepoint release fires this event too, but only the outermost commit makes a change durable.
    if session.get_nested_transaction() is None and (
        changes := session.info.pop(_PENDING_SCHEDULING_STATE_CHANGES_KEY, None)
    ):
        session.info[_COMMITTED_SCHEDULING_STATE_CHANGES_KEY] = changes


@contextmanager
def _isolate_scoped_session(session: Session) -> Iterator[None]:
    """
    Hand listeners a scoped session other than ``session`` while they run.

    The scheduler, the CLI and backfill commit on the thread's scoped session; without this, a listener
    using ``create_session()`` or ``@provide_session`` would get that same session and close it.
    """
    registry = settings.Session.registry if settings.Session is not None else None
    if registry is None or not registry.has() or registry() is not session:
        yield
        return
    registry.clear()
    try:
        yield
    finally:
        if registry.has():
            registry().close()
        registry.set(session)


@event.listens_for(Session, "after_transaction_end")
def _notify_scheduling_state_changes(session: Session, transaction: SessionTransaction) -> None:
    # The root transaction has ended and released its connection, so the commit is complete here.
    if transaction.parent is not None:
        return
    session.info.pop(_PENDING_SCHEDULING_STATE_CHANGES_KEY, None)
    changes = session.info.pop(_COMMITTED_SCHEDULING_STATE_CHANGES_KEY, None)
    if not changes:
        return
    first_old_states: dict[str, DagSchedulingState] = {}
    last_new_states: dict[str, DagSchedulingState] = {}
    for _, dag_id, old_state, new_state in changes:
        first_old_states.setdefault(dag_id, old_state)
        last_new_states[dag_id] = new_state
    with _isolate_scoped_session(session):
        for dag_id, new_state in last_new_states.items():
            if first_old_states[dag_id] == new_state:
                continue
            try:
                get_listener_manager().hook.on_dag_scheduling_state_change(
                    dag_id=dag_id, old_state=first_old_states[dag_id], new_state=new_state
                )
            except Exception:
                log.exception("Error while calling listener")


STATICA_HACK = True
globals()["kcah_acitats"[::-1].upper()] = False
if STATICA_HACK:  # pragma: no cover
    from airflow.models.serialized_dag import SerializedDagModel

    DagModel.serialized_dag = relationship(SerializedDagModel)
    """:sphinx-autoapi-skip:"""


def __getattr__(name: str):
    # Add DAG and dag for compatibility. We can't do this in
    # airflow/models/__init__.py since this module contains other things.
    if name not in ("DAG", "dag"):
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    import warnings

    from airflow.utils.deprecation_tools import DeprecatedImportWarning

    warnings.warn(
        f"Import {name!r} directly from the airflow module is deprecated and "
        f"will be removed in the future. Please import it from 'airflow.sdk'.",
        DeprecatedImportWarning,
        stacklevel=2,
    )

    import airflow.sdk

    return getattr(airflow.sdk, name)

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
import os
import re
import time
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar, cast, overload
from uuid import UUID

import structlog
from opentelemetry import trace
from opentelemetry.context import context
from opentelemetry.trace import StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from sqlalchemy import (
    JSON,
    Enum,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    and_,
    case,
    func,
    not_,
    or_,
    text,
    tuple_,
    update,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.associationproxy import association_proxy
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import (
    Mapped,
    declared_attr,
    joinedload,
    mapped_column,
    object_session,
    relationship,
    synonym,
    validates,
)
from sqlalchemy.orm.exc import StaleDataError
from sqlalchemy.sql.expression import false, select
from sqlalchemy.sql.functions import coalesce

from airflow._shared.observability.metrics import stats
from airflow._shared.observability.metrics.stats import build_dag_metric_tags
from airflow._shared.observability.traces import (
    DAGRUN_PARENT_TRACE_CONTEXT_KEY,
    TASK_SPAN_DETAIL_LEVEL_KEY,
    TRACE_SAMPLED_KEY,
    add_debug_span_event,
    is_debug_traces_on,
    new_dagrun_trace_carrier,
    override_ids,
    set_debug_span_attributes,
    start_debug_span,
)
from airflow._shared.timezones import timezone
from airflow.callbacks.callback_requests import DagCallbackRequest, DagRunContext
from airflow.configuration import conf as airflow_conf
from airflow.exceptions import AirflowException, NotMapped, TaskNotFound
from airflow.listeners.listener import get_listener_manager
from airflow.models import Deadline, Log
from airflow.models.backfill import Backfill
from airflow.models.base import Base, StringID
from airflow.models.dynamic_region import (
    LOOP_DECISION_REASON_KEY,
    SENTINEL_REGION_ID,
    DynamicRegion,
    public_region_filter,
)
from airflow.models.taskinstance import TaskInstance as TI, _add_and_prime_mapped_ti
from airflow.models.tasklog import LogTemplate
from airflow.sdk.definitions.context import CallbackMeta, CallbackSource  # noqa: SDK001
from airflow.serialization.definitions.notset import NOTSET, ArgNotSet, is_arg_set
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.dependencies_states import SCHEDULEABLE_STATES
from airflow.utils.helpers import chunks, is_container, prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.retries import retry_db_transaction
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import (
    ExtendedJSON,
    UtcDateTime,
    get_dialect_name,
    nulls_first,
    with_row_locks,
)
from airflow.utils.state import DagRunState, State, TaskInstanceState
from airflow.utils.strings import get_random_string
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from typing import Literal, TypeAlias

    from pydantic import NonNegativeInt
    from sqlalchemy.engine import Row, ScalarResult
    from sqlalchemy.orm import InstrumentedAttribute, Session
    from sqlalchemy.sql.elements import ColumnElement
    from sqlalchemy.sql.selectable import Select

    from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
        DagRun as DRDataModel,
        TaskInstance as TIDataModel,
    )
    from airflow.models.dag_version import DagVersion
    from airflow.models.task_coordinates import SchedulingTI
    from airflow.sdk import DAG as SDKDAG
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.definitions.mappedoperator import Operator
    from airflow.serialization.definitions.taskgroup import SerializedLoopTaskGroup
    from airflow.timetables.base import Timetable

    CreatedTasks = TypeVar("CreatedTasks", Iterator["dict[str, Any]"], Iterator[TI])
    AttributeValueType: TypeAlias = (
        str | bool | int | float | Sequence[str] | Sequence[bool] | Sequence[int] | Sequence[float]
    )

RUN_ID_REGEX = r"^(?:manual|scheduled|asset_triggered)__(?:\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00)$"

log = structlog.get_logger(__name__)

# With the debug traces on, a dependency check gets its own span only when it takes
# longer than this threshold, in seconds. This check is enforced to avoid having traces
# that are too big for the tracing backends.
_SLOW_DEP_CHECK_SPAN_THRESHOLD = 0.05
_MAX_TASKS_IN_DEP_CHECK_EVENTS = 10

# Totals of one scheduler loop iteration, for its debug span. The scheduler loop sets the starting values,
# sets the totals on its root span at the end of the iteration and clears them.
debug_trace_loop_totals: defaultdict[str, int] = defaultdict(int)

tracer = trace.get_tracer(__name__)


class InvalidLoopDecision(ValueError):
    """A gate cannot complete successfully with the available decision."""


def validate_loop_decision(stop: bool | None, region_index: int, group: SerializedLoopTaskGroup) -> None:
    """Raise :class:`InvalidLoopDecision` unless ``stop`` is valid for the gate of pass ``region_index``."""
    at_limit = region_index >= group.max_iterations
    if stop is None:
        raise InvalidLoopDecision("Successful loop gate requires a decision")
    if not stop and at_limit:
        raise InvalidLoopDecision("Loop cannot continue beyond its iteration limit")
    if not group.has_until and stop != at_limit:
        raise InvalidLoopDecision("Fixed-count loop decision does not match its iteration limit")


@dataclass(frozen=True, slots=True, eq=False)
class FinishedTI:
    """
    Immutable view of a task instance in a terminal state.

    Keeps the dag_run rescan lightweight and fast: scheduling only reads these columns
    off finished task instances, so a fully instrumented TaskInstance per row is
    unnecessary. ``task`` is attached from the serialized dag rather than the row.

    ``eq=False`` keeps identity equality and ``__hash__`` mirrors the key hash, the same as
    a TaskInstance.

    Anything needing a full TaskInstance must re-fetch it (see ``_ensure_type_task_instance``).
    """

    id: UUID
    dag_id: str
    run_id: str
    task_id: str
    region_id: UUID
    region_index: int
    dag_version_id: UUID | None
    state: str | None
    start_date: datetime | None
    end_date: datetime | None
    task: Operator | None = field(default=None, kw_only=True)

    @property
    def map_index(self) -> int:
        """Mirror the ``TaskInstance.map_index`` synonym of ``region_index``."""
        return self.region_index

    def __hash__(self) -> int:
        return hash((self.task_id, self.dag_id, self.run_id, self.region_index))


# Get the necessary columns from the FinishedTI fields so that the class stays
# the single source of truth. For any needed change, add or remove a field there.
# Rows are unpacked into FinishedTI positionally, so the column fields must stay
# first and in declaration order, with ``task`` last.
FINISHED_TI_COLUMNS = tuple(getattr(TI, f.name) for f in fields(FinishedTI) if f.name != "task")


class TISchedulingDecision(NamedTuple):
    """Type of return for DagRun.task_instance_scheduling_decisions."""

    tis: list[SchedulingTI]
    schedulable_tis: list[TI]
    changed_tis: bool
    unfinished_tis: list[TI]
    finished_tis: list[SchedulingTI]


def _default_run_after(ctx):
    params = ctx.get_current_parameters()
    return params["data_interval_end"] or params["logical_date"] or timezone.utcnow()


def _creator_note(val):
    """Creator for the ``note`` association proxy."""
    if isinstance(val, str):
        return DagRunNote(content=val)
    if isinstance(val, dict):
        return DagRunNote(**val)
    return DagRunNote(*val)


def dagrun_trace_attributes(dr) -> dict[str, str]:
    """
    Run-identity attributes for a DAG run's trace.

    Defined once and used in two places: forwarded to the sampler at carrier
    creation (so a custom sampler can differentiate the head-sampling decision by
    run kind) and set on the emitted ``dag_run`` span. ``getattr`` guards because
    the values may not be populated yet at ``__init__``/clear time.
    """
    attributes: dict[str, str] = {}
    dag_id = getattr(dr, "dag_id", None)
    if dag_id is not None:
        attributes["airflow.dag_id"] = str(dag_id)
    run_id = getattr(dr, "run_id", None)
    if run_id is not None:
        attributes["airflow.dag_run.run_id"] = str(run_id)
    run_type = getattr(dr, "run_type", None)
    if run_type is not None:
        attributes["airflow.dag_run.run_type"] = str(run_type)
    return attributes


def trace_sampled_override(conf) -> bool | None:
    """
    Head-sampling override from the ``airflow/trace_sampled`` run conf key.

    Returns the forced SAMPLED flag only when the conf value is an explicit bool
    (True = always trace this run, False = never); otherwise None, meaning no
    override and the configured sampler decides. Non-bool values are ignored
    rather than coerced, so a malformed value never silently flips sampling or
    fails run creation.
    """
    if not conf:
        return None
    raw = conf.get(TRACE_SAMPLED_KEY)
    if isinstance(raw, bool):
        return raw
    return None


def parent_trace_context(conf) -> context.Context | None:
    """
    External parent trace context from the ``airflow/dagrun_parent_trace_context`` run conf key.

    Lets a run be embedded in a trace owned by an external system (an upstream
    orchestrator, event pipeline, CI job, another Airflow) instead of being a root
    trace. The value is a W3C ``traceparent`` string, or a carrier dict carrying
    ``traceparent`` (and optionally ``tracestate``); anything else -- including a
    malformed traceparent -- is ignored so it can neither silently mis-parent the
    run nor fail run creation. Returns an OpenTelemetry ``Context`` when a valid
    parent is present, else None (root trace, the default).
    """
    if not conf:
        return None
    match conf.get(DAGRUN_PARENT_TRACE_CONTEXT_KEY):
        case str() as traceparent:
            carrier = {"traceparent": traceparent}
        case {"traceparent": str()} as raw:
            # Keep only str members: a non-str tracestate reaches TraceState.from_header
            # unvalidated and raises TypeError, which would drop the otherwise-valid parent.
            carrier = {k: raw[k] for k in ("traceparent", "tracestate") if isinstance(raw.get(k), str)}
        case _:
            return None
    try:
        ctx = TraceContextTextMapPropagator().extract(carrier)
    except Exception:
        # Never let a malformed conf value fail run creation; fall back to a root trace.
        return None
    if not trace.get_current_span(ctx).get_span_context().is_valid:
        return None
    return ctx


class DagRun(Base, LoggingMixin):
    """
    Invocation instance of a DAG.

    A DAG run can be created by the scheduler (i.e. scheduled runs), or by an
    external trigger (i.e. manual runs).
    """

    __tablename__ = "dag_run"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    dag_id: Mapped[str] = mapped_column(StringID(), nullable=False)
    queued_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    logical_date: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    start_date: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    end_date: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    _state: Mapped[str | None] = mapped_column("state", String(50), default=DagRunState.QUEUED, nullable=True)
    run_id: Mapped[str] = mapped_column(StringID(), nullable=False)
    creating_job_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    run_type: Mapped[str] = mapped_column(String(50), nullable=False)
    triggered_by: Mapped[DagRunTriggeredByType | None] = mapped_column(
        Enum(DagRunTriggeredByType, native_enum=False, length=50), nullable=True
    )  # Airflow component that triggered the run.
    triggering_user_name: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
    )  # The user that triggered the DagRun, if applicable
    conf: Mapped[dict[str, Any] | None] = mapped_column(
        JSON().with_variant(postgresql.JSONB, "postgresql"), nullable=True
    )
    # These two must be either both NULL or both datetime.
    data_interval_start: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    data_interval_end: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    # Earliest time when this DagRun can start running.
    run_after: Mapped[datetime] = mapped_column(UtcDateTime, default=_default_run_after, nullable=False)
    # When a scheduler last attempted to schedule TIs for this DagRun
    last_scheduling_decision: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    # Foreign key to LogTemplate. DagRun rows created prior to this column's
    # existence have this set to NULL. Later rows automatically populate this on
    # insert to point to the latest LogTemplate entry.
    log_template_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("log_template.id", name="task_instance_log_template_id_fkey", ondelete="NO ACTION"),
        default=select(func.max(LogTemplate.__table__.c.id)),
        nullable=True,
    )
    # This is nullable because it's too costly to migrate dagruns created prior
    # to this column's addition (Airflow 3.2.0). If you want a reasonable
    # meaningful non-null value, use ``dr.created_at or dr.run_after``.
    created_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True, default=timezone.utcnow)
    updated_at: Mapped[datetime | None] = mapped_column(
        UtcDateTime, default=timezone.utcnow, onupdate=timezone.utcnow, nullable=True
    )
    # Keeps track of the number of times the dagrun had been cleared.
    # This number is incremented only when the DagRun is re-Queued,
    # when the DagRun is cleared.
    clear_number: Mapped[int] = mapped_column(Integer, default=0, nullable=False, server_default="0")
    backfill_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("backfill.id"), nullable=True)
    """
    The backfill this DagRun is currently associated with.

    It's possible this could change if e.g. the dag run is cleared to be rerun, or perhaps re-backfilled.
    """
    bundle_version: Mapped[str | None] = mapped_column(StringID(), nullable=True)

    scheduled_by_job_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # Span context carrier, used for context propagation.
    context_carrier: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(ExtendedJSON), nullable=True
    )
    created_dag_version_id: Mapped[UUID | None] = mapped_column(
        Uuid(),
        ForeignKey("dag_version.id", name="created_dag_version_id_fkey", ondelete="set null"),
        nullable=True,
    )
    """The id of the dag version column that was in effect at dag run creation time.

    :meta private:
    """

    partition_key: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    partition_date: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    # Remove this `if` after upgrading Sphinx-AutoAPI
    if not TYPE_CHECKING and "BUILDING_AIRFLOW_DOCS" in os.environ:
        dag: SerializedDAG | None
    else:
        dag: SerializedDAG | None = None

    __table_args__ = (
        Index("dag_id_state", dag_id, _state),
        UniqueConstraint("dag_id", "run_id", name="dag_run_dag_id_run_id_key"),
        UniqueConstraint("dag_id", "logical_date", name="dag_run_dag_id_logical_date_key"),
        Index("idx_dag_run_dag_id", dag_id),
        Index("idx_dag_run_run_after", run_after),
        Index("idx_dag_run_dag_id_run_after", dag_id, run_after),
        Index("idx_dag_run_created_dag_version_id", created_dag_version_id),
        Index(
            "idx_dag_run_running_dags",
            "state",
            "dag_id",
            postgresql_where=text("state='running'"),
            sqlite_where=text("state='running'"),
        ),
        # since mysql lacks filtered/partial indices, this creates a
        # duplicate index on mysql. Not the end of the world
        Index(
            "idx_dag_run_queued_dags",
            "state",
            "dag_id",
            postgresql_where=text("state='queued'"),
            sqlite_where=text("state='queued'"),
        ),
    )

    task_instances = relationship(
        TI,
        back_populates="dag_run",
        primaryjoin="and_(DagRun.dag_id == TaskInstance.dag_id, DagRun.run_id == TaskInstance.run_id, TaskInstance.working_set.is_(True))",
        cascade="save-update, merge, delete, delete-orphan",
        passive_deletes=True,
    )
    historical_task_instances = relationship(
        TI,
        primaryjoin="and_(DagRun.dag_id == TaskInstance.dag_id, DagRun.run_id == TaskInstance.run_id, TaskInstance.working_set.is_(None))",
        viewonly=True,
    )
    dag_model = relationship(
        "DagModel",
        primaryjoin="foreign(DagRun.dag_id) == DagModel.dag_id",
        uselist=False,
        viewonly=True,
    )
    dag_run_note = relationship(
        "DagRunNote",
        back_populates="dag_run",
        uselist=False,
        cascade="all, delete, delete-orphan",
    )

    deadlines = relationship(
        "Deadline",
        back_populates="dagrun",
        uselist=True,
        cascade="all, delete, delete-orphan",
    )

    created_dag_version = relationship("DagVersion", uselist=False, passive_deletes=True)
    """
    The dag version that was active when the dag run was created, if available.

    :meta private:
    """

    backfill = relationship(Backfill, uselist=False)
    backfill_max_active_runs = association_proxy("backfill", "max_active_runs")
    max_active_runs = association_proxy("dag_model", "max_active_runs")

    @property
    def team_name(self) -> str | None:
        """Name of the team owning this run's Dag, or ``None`` when it is not team-owned."""
        # Gate before touching ``dag_model``: single-team deployments must not pay for the load.
        if not airflow_conf.getboolean("core", "multi_team"):
            return None
        return self.dag_model.team_name if self.dag_model else None

    note = association_proxy("dag_run_note", "content", creator=_creator_note)

    DEFAULT_DAGRUNS_TO_EXAMINE = airflow_conf.getint(
        "scheduler",
        "max_dagruns_per_loop_to_schedule",
        fallback=20,
    )
    _ti_dag_versions = association_proxy("task_instances", "dag_version")
    _historical_dag_versions = association_proxy("historical_task_instances", "dag_version")

    # Can be set by manual prefetch, such as attach_dag_versions_to_runs()
    # as an alternative to traversing all current and historical attempts. Maps version_id -> DagVersion.
    _prefetched_dag_version_ids: dict[UUID, DagVersion] | None = None

    def __init__(
        self,
        dag_id: str | None = None,
        run_id: str | None = None,
        *,
        queued_at: datetime | None | ArgNotSet = NOTSET,
        logical_date: datetime | None = None,
        run_after: datetime | None = None,
        start_date: datetime | None = None,
        conf: Any | None = None,
        state: DagRunState | None = None,
        run_type: str | None = None,
        creating_job_id: int | None = None,
        data_interval: tuple[datetime, datetime] | None = None,
        triggered_by: DagRunTriggeredByType | None = None,
        triggering_user_name: str | None = None,
        backfill_id: NonNegativeInt | None = None,
        bundle_version: str | None = None,
        partition_key: str | None = None,
        partition_date: datetime | None = None,
        note: str | None = None,
    ):
        # For manual runs where logical_date is None, ensure no data_interval is set.
        if logical_date is None and data_interval is not None:
            raise ValueError("data_interval must be None if logical_date is None")

        if data_interval is None:
            # Legacy: Only happen for runs created prior to Airflow 2.2.
            self.data_interval_start = self.data_interval_end = None
        else:
            self.data_interval_start, self.data_interval_end = data_interval
        self.bundle_version = bundle_version
        if dag_id is not None:
            self.dag_id = dag_id
        if run_id is not None:
            self.run_id = run_id
        self.logical_date = logical_date
        if run_after is not None:
            self.run_after = run_after
        self.start_date = start_date
        self.conf = conf or {}
        self.note = note
        if state is not None:
            self.state = state
        if not is_arg_set(queued_at):
            self.queued_at = timezone.utcnow() if state == DagRunState.QUEUED else None
        elif queued_at is not None:
            self.queued_at = queued_at
        if run_type is not None:
            self.run_type = run_type
        self.creating_job_id = creating_job_id
        self.backfill_id = backfill_id
        self.clear_number = 0
        self.triggered_by = triggered_by
        self.triggering_user_name = triggering_user_name
        self.scheduled_by_job_id = None
        self.context_carrier: dict[str, str] = new_dagrun_trace_carrier(
            task_span_detail_level=self.conf.get(TASK_SPAN_DETAIL_LEVEL_KEY, None),
            attributes=dagrun_trace_attributes(self),  # these are for potential use by head sampler
            force_sampled=trace_sampled_override(self.conf),
            parent_context=parent_trace_context(self.conf),
        )

        if not isinstance(partition_key, str | None):
            raise ValueError(
                f"Expected partition_key to be a `str` or `None` but got `{partition_key.__class__.__name__}`"
            )
        self.partition_key = partition_key
        self.partition_date = partition_date
        super().__init__()

    def __repr__(self):
        return (
            f"<DagRun {self.dag_id} @ {self.logical_date}: {self.run_id}, state:{self.state}, "
            f"queued_at: {self.queued_at}. run_type: {self.run_type}>"
        )

    @validates("run_id")
    def validate_run_id(self, key: str, run_id: str) -> str | None:
        if not run_id:
            return None
        if ".." in run_id and not airflow_conf.getboolean("core", "allow_double_dot_in_ids", fallback=False):
            raise ValueError(f"The run_id '{run_id}' must not contain '..' to prevent path traversal")
        if re.match(RUN_ID_REGEX, run_id):
            return run_id
        regex = airflow_conf.get("scheduler", "allowed_run_id_pattern").strip()
        if regex and re.match(regex, run_id):
            return run_id
        raise ValueError(
            f"The run_id provided '{run_id}' does not match regex pattern '{regex}' or '{RUN_ID_REGEX}'"
        )

    @property
    def dag_run_data(self) -> DRDataModel:
        from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun as DRDataModel

        return DRDataModel(
            dag_id=self.dag_id,
            run_id=self.run_id,
            logical_date=self.logical_date,
            data_interval_start=self.data_interval_start,
            data_interval_end=self.data_interval_end,
            run_after=self.run_after,
            start_date=self.start_date or timezone.utcnow(),
            end_date=self.end_date,
            run_type=DagRunType(self.run_type),
            state=self.state,
            conf=self.conf,
            consumed_asset_events=[],
            partition_key=self.partition_key,
            partition_date=self.partition_date,
        )

    @classmethod
    def fetch_dag_versions_for_runs(
        cls, run_keys: Collection[tuple[str, str]], *, session: Session
    ) -> dict[tuple[str, str], dict[UUID, DagVersion]]:
        """Distinct DagVersions per (dag_id, run_id) across current and archived attempts, one query."""
        from airflow.models.dag_version import DagVersion

        if not run_keys:
            return {}
        # Distinct on the id only. DagVersion.version_data is JSON, which PostgreSQL cannot DISTINCT.
        distinct_versions = (
            select(TI.dag_id, TI.run_id, TI.dag_version_id)
            .where(TI.dag_version_id.is_not(None), tuple_(TI.dag_id, TI.run_id).in_(list(run_keys)))
            .distinct()
            .subquery()
        )
        rows = session.execute(
            select(distinct_versions.c.dag_id, distinct_versions.c.run_id, DagVersion)
            .join(DagVersion, DagVersion.id == distinct_versions.c.dag_version_id)
            .options(joinedload(DagVersion.bundle))
            .execution_options(include_all_attempts=True)
        ).all()
        out: dict[tuple[str, str], dict[UUID, DagVersion]] = defaultdict(dict)
        for dag_id, run_id, dv in rows:
            out[(dag_id, run_id)][dv.id] = dv
        return out

    @property
    def dag_versions(self) -> list[DagVersion]:
        """Return the Dag versions used by any attempt of this DagRun, current or archived."""
        versions: Iterable[DagVersion | None]
        if self._prefetched_dag_version_ids is not None:
            versions = self._prefetched_dag_version_ids.values()
        elif (session := object_session(self)) is not None:
            # One DISTINCT query; never loads task_instances / historical_task_instances.
            versions = (
                self.fetch_dag_versions_for_runs([(self.dag_id, self.run_id)], session=session)
                .get((self.dag_id, self.run_id), {})
                .values()
            )
        else:
            # Transient run (e.g. built in memory in tests): use the in-memory relationships.
            versions = dict.fromkeys(list(self._historical_dag_versions) + list(self._ti_dag_versions))
        return sorted((dv for dv in versions if dv is not None), key=lambda dv: dv.id)

    @property
    def version_number(self) -> int | None:
        """Return the DAG version number associated with the latest TI of this DagRun."""
        dag_versions = self.dag_versions
        if dag_versions:
            return dag_versions[-1].version_number
        return None

    @hybrid_property
    def duration(self) -> float | None:
        if self.end_date and self.start_date:
            return (self.end_date - self.start_date).total_seconds()
        return None

    @duration.expression  # type: ignore[no-redef]
    @provide_session
    def duration(cls: type[DagRun], *, session: Session = NEW_SESSION) -> ColumnElement[Any]:
        dialect_name = get_dialect_name(session)
        if dialect_name == "mysql":
            return func.timestampdiff(text("SECOND"), cls.start_date, cls.end_date)

        if dialect_name == "sqlite":
            duration_expr = (func.julianday(cls.end_date) - func.julianday(cls.start_date)) * 86400

        else:
            duration_expr = func.extract("epoch", cls.end_date - cls.start_date)

        when_condition = (
            (cls.end_date != None) & (cls.start_date != None),  # noqa: E711
            duration_expr,
        )

        return case(when_condition, else_=None)

    @provide_session
    def check_version_id_exists_in_dr(self, dag_version_id: UUID, *, session: Session = NEW_SESSION):
        select_stmt = (
            select(TI.dag_version_id)
            .where(TI.dag_id == self.dag_id, TI.dag_version_id == dag_version_id, TI.run_id == self.run_id)
            .limit(1)
            .execution_options(include_all_attempts=True)
        )
        return session.scalar(select_stmt)

    def dag_tags_for_stats(self) -> dict[str, str]:
        """Convert dag tags to metric tags. Tags with ':' become key:value; others are standalone (empty value)."""
        if not airflow_conf.getboolean("metrics", "dag_tags_in_metrics", fallback=False):
            return {}
        try:
            # Lazy-loads dag_model.tags if not already loaded. The scheduler hot loop
            # (get_running_dag_runs_to_examine) eager-loads these to avoid a per-DagRun query; other,
            # low-frequency emission paths fall back to this lazy load. On a detached/expired DagRun
            # the load raises — swallow it so metric tagging never breaks the caller.
            if not self.dag_model or not self.dag_model.tags:
                return {}
            return build_dag_metric_tags(tag.name for tag in self.dag_model.tags)
        except SQLAlchemyError:
            return {}

    @property
    def stats_tags(self) -> dict[str, str]:
        # prune_dict strips falsy values, so merge dag tags after it runs so standalone
        # tags (empty value) are preserved for DogStatsD emission.
        base = prune_dict(
            {
                "dag_id": self.dag_id,
                # bare value so it serializes as e.g. "scheduled", not "dagruntype.scheduled"
                "run_type": getattr(self.run_type, "value", self.run_type),
                "team_name": getattr(self, "_team_name", None),
            }
        )
        dag_tags = self.dag_tags_for_stats()
        # Built-in keys win on collision; dag tags fill in everything else.
        return {**dag_tags, **base}

    def get_state(self):
        return self._state

    def set_state(self, state: DagRunState) -> None:
        """
        Change the state of the DagRun.

        Changes to attributes are implemented in accordance with the following table
        (rows represent old states, columns represent new states):

        .. list-table:: State transition matrix
           :header-rows: 1
           :stub-columns: 1

           * -
             - QUEUED
             - RUNNING
             - SUCCESS
             - FAILED
           * - None
             - queued_at = timezone.utcnow()
             - if empty: start_date = timezone.utcnow()
               end_date = None
             - end_date = timezone.utcnow()
             - end_date = timezone.utcnow()
           * - QUEUED
             - queued_at = timezone.utcnow()
             - if empty: start_date = timezone.utcnow()
               end_date = None
             - end_date = timezone.utcnow()
             - end_date = timezone.utcnow()
           * - RUNNING
             - queued_at = timezone.utcnow()
               start_date = None
               end_date = None
             -
             - end_date = timezone.utcnow()
             - end_date = timezone.utcnow()
           * - SUCCESS
             - queued_at = timezone.utcnow()
               start_date = None
               end_date = None
             - start_date = timezone.utcnow()
               end_date = None
             -
             -
           * - FAILED
             - queued_at = timezone.utcnow()
               start_date = None
               end_date = None
             - start_date = timezone.utcnow()
               end_date = None
             -
             -

        """
        if state not in State.dag_states:
            raise ValueError(f"invalid DagRun state: {state}")
        if self._state != state:
            if state == DagRunState.QUEUED:
                self.queued_at = timezone.utcnow()
                self.start_date = None
                self.end_date = None
            if state == DagRunState.RUNNING:
                if self._state in State.finished_dr_states:
                    self.start_date = timezone.utcnow()
                else:
                    self.start_date = self.start_date or timezone.utcnow()
                self.end_date = None
            if self._state in State.unfinished_dr_states or self._state is None:
                if state in State.finished_dr_states:
                    self.end_date = timezone.utcnow()
            self._state = state
        else:
            if state == DagRunState.QUEUED:
                self.queued_at = timezone.utcnow()

    @declared_attr
    def state(self):
        return synonym("_state", descriptor=property(self.get_state, self.set_state))

    @provide_session
    def refresh_from_db(self, *, session: Session = NEW_SESSION) -> None:
        """
        Reload the current dagrun from the database.

        :param session: database session
        """
        dr = session.scalars(
            select(DagRun).where(DagRun.dag_id == self.dag_id, DagRun.run_id == self.run_id)
        ).one()
        self.id = dr.id
        self.state = dr.state

    def requeue(self, *, session: Session) -> None:
        """Requeue the run, removing pending execution-start deadlines."""
        if self.state != DagRunState.QUEUED:
            Deadline.remove_pending_execution_started_deadlines(self.id, session=session)
        self.state = DagRunState.QUEUED

    @classmethod
    @provide_session
    def active_runs_of_dags(
        cls,
        *,
        dag_ids: Iterable[str],
        exclude_backfill: bool,
        session: Session = NEW_SESSION,
    ) -> dict[str, int]:
        """
        Get the number of active dag runs for each dag.

        :meta private:
        """
        query = (
            select(cls.dag_id, func.count("*"))
            .where(cls.dag_id.in_(set(dag_ids)))
            .where(cls.state.in_((DagRunState.RUNNING, DagRunState.QUEUED)))
            .group_by(cls.dag_id)
        )
        if exclude_backfill:
            query = query.where(cls.run_type != DagRunType.BACKFILL_JOB)
        return {dag_id: count for dag_id, count in session.execute(query)}

    @classmethod
    @retry_db_transaction
    def get_running_dag_runs_to_examine(
        cls, *, session: Session, eagerly_load_dag_tags: bool
    ) -> ScalarResult[DagRun]:
        """
        Return the next DagRuns that the scheduler should attempt to schedule.

        This will return zero or more DagRun rows that are row-level-locked with a "SELECT ... FOR UPDATE"
        query, you should ensure that any scheduling decisions are made in a single transaction -- as soon as
        the transaction is committed it will be unlocked.

        :meta private:
        """
        from airflow.models.dag import DagModel

        query = (
            select(cls)
            .with_hint(cls, "USE INDEX (idx_dag_run_running_dags)", dialect_name="mysql")
            .where(cls.state == DagRunState.RUNNING)
            .join(DagModel, DagModel.dag_id == cls.dag_id)
            .where(
                DagModel.is_paused == false(),
                DagModel.is_stale == false(),
            )
            .order_by(
                nulls_first(cast("ColumnElement[Any]", cls.last_scheduling_decision), session=session),
                cls.run_after,
            )
            .limit(cls.DEFAULT_DAGRUNS_TO_EXAMINE)
        )

        # When dag tags are emitted as metric tags, eagerly load dag_model.tags so stats_tags does not
        # fire a per-DagRun N+1 lazy load in the scheduler loop. The caller owns the feature decision;
        # the scheduler passes its cached flag so the loop never reads conf.
        if eagerly_load_dag_tags:
            query = query.options(joinedload(cls.dag_model).selectinload(DagModel.tags))

        query = query.where(DagRun.run_after <= func.now())

        result = session.scalars(with_row_locks(query, of=cls, session=session, skip_locked=True)).unique()
        return result

    @classmethod
    @retry_db_transaction
    def get_queued_dag_runs_to_set_running(cls, session: Session) -> ScalarResult[DagRun]:
        """
        Return the next queued DagRuns that the scheduler should attempt to schedule.

        This will return zero or more DagRun rows that are row-level-locked with a "SELECT ... FOR UPDATE"
        query, you should ensure that any scheduling decisions are made in a single transaction -- as soon as
        the transaction is committed it will be unlocked.

        :meta private:
        """
        from airflow.models.backfill import Backfill, BackfillDagRun
        from airflow.models.dag import DagModel

        # For dag runs in the queued state, we check if they have reached the max_active_runs limit
        # and if so we drop them
        running_drs = (
            select(
                DagRun.dag_id,
                DagRun.backfill_id,
                func.count(DagRun.id).label("num_running"),
            )
            .where(DagRun.state == DagRunState.RUNNING)
            .group_by(DagRun.dag_id, DagRun.backfill_id)
            .subquery()
        )

        query = (
            select(cls)
            .where(cls.state == DagRunState.QUEUED)
            .join(
                DagModel,
                and_(
                    DagModel.dag_id == cls.dag_id,
                    DagModel.is_paused == false(),
                    DagModel.is_stale == false(),
                ),
            )
            .join(
                BackfillDagRun,
                and_(
                    BackfillDagRun.dag_run_id == DagRun.id,
                    BackfillDagRun.backfill_id == DagRun.backfill_id,
                ),
                isouter=True,
            )
            .join(Backfill, isouter=True)
            .join(
                running_drs,
                and_(
                    running_drs.c.dag_id == DagRun.dag_id,
                    coalesce(running_drs.c.backfill_id, text("-1"))
                    == coalesce(DagRun.backfill_id, text("-1")),
                ),
                isouter=True,
            )
            .where(
                # there are two levels of checks for num_running
                # the one done in this query verifies that the dag is not maxed out
                # it could return many more dag runs than runnable if there is even
                # capacity for 1.  this could be improved.
                coalesce(running_drs.c.num_running, text("0"))
                < coalesce(Backfill.max_active_runs, DagModel.max_active_runs),
                # don't set paused dag runs as running
                not_(coalesce(cast("ColumnElement[bool]", Backfill.is_paused), False)),
            )
            .order_by(
                # ordering by backfill sort ordinal first ensures that backfill dag runs
                # have lower priority than all other dag run types (since sort_ordinal >= 1).
                # additionally, sorting by sort_ordinal ensures that the backfill
                # dag runs are created in the right order when that matters.
                # todo: AIP-78 use row_number to avoid starvation; limit the number of returned runs per-dag
                nulls_first(cast("ColumnElement[Any]", BackfillDagRun.sort_ordinal), session=session),
                nulls_first(cast("ColumnElement[Any]", cls.last_scheduling_decision), session=session),
                nulls_first(running_drs.c.num_running, session=session),  # many running -> lower priority
                cls.run_after,
            )
            .limit(cls.DEFAULT_DAGRUNS_TO_EXAMINE)
        )

        query = query.where(DagRun.run_after <= func.now())

        return session.scalars(with_row_locks(query, of=cls, session=session, skip_locked=True))

    @classmethod
    @provide_session
    def find(
        cls,
        dag_id: str | list[str] | None = None,
        run_id: Iterable[str] | None = None,
        logical_date: datetime | Iterable[datetime] | None = None,
        state: DagRunState | None = None,
        no_backfills: bool = False,
        run_type: DagRunType | None = None,
        logical_start_date: datetime | None = None,
        logical_end_date: datetime | None = None,
        *,
        session: Session = NEW_SESSION,
    ) -> list[DagRun]:
        """
        Return a set of dag runs for the given search criteria.

        :param dag_id: the dag_id or list of dag_id to find dag runs for
        :param run_id: defines the run id for this dag run
        :param run_type: type of DagRun
        :param logical_date: the logical date
        :param state: the state of the dag run
        :param no_backfills: return no backfills (True), return all (False).
            Defaults to False
        :param session: database session
        :param logical_start_date: dag run that was executed from this date
        :param logical_end_date: dag run that was executed until this date
        """
        qry = select(cls)
        dag_ids = [dag_id] if isinstance(dag_id, str) else dag_id
        if dag_ids:
            qry = qry.where(cls.dag_id.in_(dag_ids))

        if is_container(run_id):
            qry = qry.where(cls.run_id.in_(run_id))
        elif run_id is not None:
            qry = qry.where(cls.run_id == run_id)
        if is_container(logical_date):
            qry = qry.where(cls.logical_date.in_(logical_date))
        elif logical_date is not None:
            qry = qry.where(cls.logical_date == logical_date)
        if logical_start_date and logical_end_date:
            qry = qry.where(cls.logical_date.between(logical_start_date, logical_end_date))
        elif logical_start_date:
            qry = qry.where(cls.logical_date >= logical_start_date)
        elif logical_end_date:
            qry = qry.where(cls.logical_date <= logical_end_date)
        if state:
            qry = qry.where(cls.state == state)
        if run_type:
            qry = qry.where(cls.run_type == run_type)
        if no_backfills:
            qry = qry.where(cls.run_type != DagRunType.BACKFILL_JOB)

        return list(session.scalars(qry.order_by(cls.logical_date)).all())

    @classmethod
    @provide_session
    def find_duplicate(cls, dag_id: str, run_id: str, *, session: Session = NEW_SESSION) -> DagRun | None:
        """
        Return an existing run for the DAG with a specific run_id.

        *None* is returned if no such DAG run is found.

        :param dag_id: the dag_id to find duplicates for
        :param run_id: defines the run id for this dag run
        :param session: database session
        """
        return session.scalars(select(cls).where(cls.dag_id == dag_id, cls.run_id == run_id)).one_or_none()

    @staticmethod
    def generate_run_id(
        *, run_type: DagRunType, logical_date: datetime | None = None, run_after: datetime
    ) -> str:
        """
        Generate Run ID based on Run Type, run_after and logical Date.

        :param run_type: type of DagRun
        :param logical_date: the logical date
        :param run_after: the date before which dag run won't start.
        """
        # _Ensure_ run_type is a DagRunType, not just a string from user code
        if logical_date:
            return DagRunType(run_type).generate_run_id(suffix=run_after.isoformat())
        return DagRunType(run_type).generate_run_id(suffix=f"{run_after.isoformat()}_{get_random_string()}")

    @overload
    @staticmethod
    def fetch_task_instances(
        dag_id: str | None = ...,
        run_id: str | None = ...,
        task_ids: list[str] | None = ...,
        state: TaskInstanceState | Iterable[TaskInstanceState | None] | None = ...,
        *,
        columns: None = None,
        session: Session = ...,
    ) -> list[TI]: ...

    @overload
    @staticmethod
    def fetch_task_instances(
        dag_id: str | None = ...,
        run_id: str | None = ...,
        task_ids: list[str] | None = ...,
        state: TaskInstanceState | Iterable[TaskInstanceState | None] | None = ...,
        *,
        columns: Sequence[InstrumentedAttribute[Any]],
        session: Session = ...,
    ) -> Sequence[Row[Any]]: ...

    @staticmethod
    @start_debug_span("dagrun.fetch_task_instances")
    @provide_session
    def fetch_task_instances(
        dag_id: str | None = None,
        run_id: str | None = None,
        task_ids: list[str] | None = None,
        state: TaskInstanceState | Iterable[TaskInstanceState | None] | None = None,
        *,
        columns: Sequence[InstrumentedAttribute[Any]] | None = None,
        session: Session = NEW_SESSION,
    ) -> list[TI] | Sequence[Row[Any]]:
        """
        Return the task instances for this dag run.

        If ``columns`` is provided then the result is plain rows with the
        values of these columns, otherwise the result is ORM objects.
        """
        # The joined run comes back on every row. Its conf can be large, so it loads on first
        # access instead of being decoded once per task instance.
        stmt = (
            (select(*columns) if columns else select(TI).options(joinedload(TI.dag_run).defer(DagRun.conf)))
            .where(TI.dag_id == dag_id, TI.run_id == run_id)
            .order_by(TI.task_id, TI.region_id, TI.region_index)
        )

        if state:
            if isinstance(state, str):
                stmt = stmt.where(TI.state == state)
            else:
                # this is required to deal with NULL values
                if None in state:
                    if all(x is None for x in state):
                        stmt = stmt.where(TI.state.is_(None))
                    else:
                        not_none_state = (s for s in state if s)
                        stmt = stmt.where(or_(TI.state.in_(not_none_state), TI.state.is_(None)))
                else:
                    stmt = stmt.where(TI.state.in_(state))

        if task_ids is not None:
            stmt = stmt.where(TI.task_id.in_(task_ids))
        if columns:
            return session.execute(stmt).all()
        return list(session.scalars(stmt).all())

    def _check_last_n_dagruns_failed(self, dag_id, max_consecutive_failed_dag_runs, session):
        """Check if last N dags failed."""
        dag_runs = session.scalars(
            select(DagRun)
            .where(DagRun.dag_id == dag_id)
            .order_by(DagRun.run_after.desc(), DagRun.id.desc())
            .limit(max_consecutive_failed_dag_runs)
        ).all()
        # Mark dag as paused, if needed
        to_be_paused = len(dag_runs) >= max_consecutive_failed_dag_runs and all(
            dag_run.state == DagRunState.FAILED for dag_run in dag_runs
        )

        if to_be_paused:
            from airflow.models.dag import DagModel

            self.log.info(
                "Pausing DAG %s because last %s DAG runs failed.",
                self.dag_id,
                max_consecutive_failed_dag_runs,
            )
            filter_query = [
                DagModel.dag_id == self.dag_id,
            ]
            session.execute(
                update(DagModel)
                .where(or_(*filter_query))
                .values(is_paused=True, is_draining=False)
                .execution_options(synchronize_session="fetch")
            )
            stats.incr("dag.auto_paused", tags={"dag_id": self.dag_id})
            session.add(
                Log(
                    event="paused",
                    dag_id=self.dag_id,
                    owner="scheduler",
                    owner_display_name="Scheduler",
                    extra=f"[('dag_id', '{self.dag_id}'), ('is_paused', True)]",
                )
            )
        else:
            self.log.debug(
                "Limit of consecutive DAG failed dag runs is not reached, DAG %s will not be paused.",
                self.dag_id,
            )

    @provide_session
    def get_task_instances(
        self,
        state: TaskInstanceState | Iterable[TaskInstanceState | None] | None = None,
        *,
        session: Session = NEW_SESSION,
    ) -> list[TI]:
        """
        Return the task instances for this dag run.

        Redirect to DagRun.fetch_task_instances method.
        Keep this method because it is widely used across the code.
        """
        task_ids = DagRun._get_partial_task_ids(self.dag)
        return DagRun.fetch_task_instances(
            dag_id=self.dag_id, run_id=self.run_id, task_ids=task_ids, state=state, session=session
        )

    @provide_session
    def get_task_instance(
        self,
        task_id: str,
        *,
        map_index: int = -1,
        region_id: UUID | None = None,
        session: Session = NEW_SESSION,
    ) -> TI | None:
        """
        Return the task instance specified by task_id for this dag run.

        :param task_id: the task id
        :param region_id: the exact region; by default the task instance addressed by its public ``map_index``
        :param session: Sqlalchemy ORM Session
        """
        return DagRun.fetch_task_instance(
            dag_id=self.dag_id,
            dag_run_id=self.run_id,
            task_id=task_id,
            session=session,
            map_index=map_index,
            region_id=region_id,
        )

    @staticmethod
    @provide_session
    def fetch_task_instance(
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        *,
        map_index: int = -1,
        region_id: UUID | None = None,
        session: Session = NEW_SESSION,
    ) -> TI | None:
        """
        Return the task instance specified by task_id for this dag run.

        :param dag_id: the DAG id
        :param dag_run_id: the DAG run id
        :param task_id: the task id
        :param session: Sqlalchemy ORM Session
        """
        query = select(TI).filter_by(
            dag_id=dag_id, run_id=dag_run_id, task_id=task_id, region_index=map_index
        )
        query = query.where(
            public_region_filter(TI, dag_ids=dag_id, run_ids=dag_run_id, task_ids=task_id)
            if region_id is None
            else TI.region_id == region_id
        )
        return session.scalars(query).one_or_none()

    def get_dag(self) -> SerializedDAG:
        """
        Return the Dag associated with this DagRun.

        :return: DAG
        """
        if not self.dag:
            raise AirflowException(f"The DAG (.dag) for {self} needs to be set")

        return self.dag

    @staticmethod
    @provide_session
    def get_previous_dagrun(
        dag_run: DagRun, state: DagRunState | None = None, *, session: Session = NEW_SESSION
    ) -> DagRun | None:
        """
        Return the previous DagRun, if there is one.

        :param dag_run: the dag run
        :param session: SQLAlchemy ORM Session
        :param state: the dag run state
        """
        if not dag_run or dag_run.logical_date is None:
            return None
        filters = [
            DagRun.dag_id == dag_run.dag_id,
            DagRun.logical_date < dag_run.logical_date,
        ]
        if state is not None:
            filters.append(DagRun.state == state)
        return session.scalar(select(DagRun).where(*filters).order_by(DagRun.logical_date.desc()).limit(1))

    @staticmethod
    @provide_session
    def get_previous_scheduled_dagrun(
        dag_run_id: int,
        *,
        session: Session = NEW_SESSION,
    ) -> DagRun | None:
        """
        Return the previous SCHEDULED DagRun, if there is one.

        :param dag_run_id: the DAG run ID
        :param session: SQLAlchemy ORM Session
        """
        dag_run = session.get(DagRun, dag_run_id)
        if not dag_run or not dag_run.logical_date:
            return None
        return session.scalar(
            select(DagRun)
            .where(
                DagRun.dag_id == dag_run.dag_id,
                DagRun.logical_date < dag_run.logical_date,
                DagRun.run_type != DagRunType.MANUAL,
            )
            .order_by(DagRun.logical_date.desc())
            .limit(1)
        )

    def _tis_for_dagrun_state(self, *, dag, tis):
        """
        Return the collection of tasks that should be considered for evaluation of terminal dag run state.

        Teardown tasks by default are not considered for the purpose of dag run state.  But
        users may enable such consideration with on_failure_fail_dagrun.
        """

        def is_effective_leaf(task):
            for down_task_id in task.downstream_task_ids:
                down_task = dag.get_task(down_task_id)
                if not down_task.is_teardown or down_task.on_failure_fail_dagrun:
                    # we found a down task that is not ignorable; not a leaf
                    return False
            # we found no ignorable downstreams
            # evaluate whether task is itself ignorable
            return not task.is_teardown or task.on_failure_fail_dagrun

        leaf_task_ids = {x.task_id for x in dag.tasks if is_effective_leaf(x)}
        if not leaf_task_ids:
            # can happen if dag is exclusively teardown tasks
            leaf_task_ids = {x.task_id for x in dag.tasks if not x.downstream_list}
        leaf_tis = {ti for ti in tis if ti.task_id in leaf_task_ids if ti.state != TaskInstanceState.REMOVED}
        return leaf_tis

    def _emit_dagrun_span(self, state: DagRunState):
        # just to be safe
        if not isinstance(self.context_carrier, dict):
            return

        ctx = TraceContextTextMapPropagator().extract(self.context_carrier)
        span = trace.get_current_span(context=ctx)
        span_context = span.get_span_context()

        # Skip if the run was head-sampled out. Unlike the task spans, this guard is
        # required (not just an optimization): the span below is started as a root span
        # (or under an external parent) rather than under the carrier, so the configured
        # sampler is not driven by the carrier's flag. A valid-but-unsampled carrier means
        # head-sampled out; an invalid/empty carrier (legacy DagRun) recorded no decision,
        # so it falls through and still emits — prior behavior we may want to reconsider.
        if span_context.is_valid and not span_context.trace_flags.sampled:
            return

        with override_ids(span_context.trace_id, span_context.span_id):
            attributes: dict[str, str] = {
                **dagrun_trace_attributes(self),
            }
            if self.start_date:
                attributes["airflow.dag_run.start_date"] = str(self.start_date)
            if self.end_date:
                attributes["airflow.dag_run.end_date"] = str(self.end_date)
            if self.queued_at:
                attributes["airflow.dag_run.queued_at"] = str(self.queued_at)
            if self.created_at:
                attributes["airflow.dag_run.created_at"] = str(self.created_at)
            if self.logical_date:
                attributes["airflow.dag_run.logical_date"] = str(self.logical_date)
            if self.partition_key:
                attributes["airflow.dag_run.partition_key"] = str(self.partition_key)
            if self.partition_date:
                attributes["airflow.dag_run.partition_date"] = self.partition_date.isoformat()

            # Root by default: an Airflow-initiated run owns its own trace, so we do not
            # attach to whatever span is incidentally active in the scheduler. When the run
            # opted into an external trace via airflow/dagrun_parent_trace_context, start under that
            # parent so the run nests inside it. The carrier was already built riding the same
            # external trace_id (both read the same conf), so the override_ids trace_id is a
            # no-op here — only the span_id override takes effect and the parent link comes
            # from parent_ctx. The emitted span's sampling then follows the external parent, so
            # an unsampled external trace drops this dag_run span even when airflow/trace_sampled
            # forced the head decision that the task/worker spans ride.
            parent_ctx = parent_trace_context(self.conf)
            span = tracer.start_span(
                name=f"dag_run.{self.dag_id}",
                start_time=int((self.queued_at or self.start_date or timezone.utcnow()).timestamp() * 1e9),
                attributes=attributes,
                context=parent_ctx or context.Context(),
            )
            status_code = StatusCode.OK if state == DagRunState.SUCCESS else StatusCode.ERROR
            span.set_status(status_code)
            span.end()

    @provide_session
    @start_debug_span("dagrun.update_state")
    def update_state(
        self, *, session: Session = NEW_SESSION, execute_callbacks: bool = True
    ) -> tuple[list[TI], DagCallbackRequest | None]:
        """
        Determine the overall state of the DagRun based on the state of its TaskInstances.

        :param session: Sqlalchemy ORM Session
        :param execute_callbacks: Should dag callbacks (success/failure, SLA etc.) be invoked
            directly (default: true) or recorded as a pending request in the ``returned_callback`` property
        :return: Tuple containing tis that can be scheduled in the current loop & `returned_callback` that
            needs to be executed
        """
        # Callback to execute in case of Task Failures
        callback: DagCallbackRequest | None = None

        class _UnfinishedStates(NamedTuple):
            tis: Sequence[TI]

            @classmethod
            def calculate(cls, unfinished_tis: Sequence[TI]) -> _UnfinishedStates:
                return cls(tis=unfinished_tis)

            @property
            def should_schedule(self) -> bool:
                return (
                    bool(self.tis)
                    and all(not getattr(t.task, "depends_on_past", False) for t in self.tis if t.task)
                    and all(
                        t.state not in (TaskInstanceState.DEFERRED, TaskInstanceState.AWAITING_INPUT)
                        for t in self.tis
                    )
                )

            def recalculate(self) -> _UnfinishedStates:
                return self._replace(tis=[t for t in self.tis if t.state in State.unfinished])

        start_dttm = timezone.utcnow()
        self.last_scheduling_decision = start_dttm
        with stats.timer(
            "dagrun.dependency-check",
            tags=self.stats_tags,
        ):
            dag = self.get_dag()
            info = self.task_instance_scheduling_decisions(session=session)

            tis = info.tis
            schedulable_tis = info.schedulable_tis
            changed_tis = info.changed_tis
            finished_tis = info.finished_tis
            unfinished = _UnfinishedStates.calculate(info.unfinished_tis)

            if unfinished.should_schedule:
                are_runnable_tasks = schedulable_tis or changed_tis
                # small speed up
                if not are_runnable_tasks:
                    are_runnable_tasks, changed_by_upstream = self._are_premature_tis(
                        unfinished.tis, finished_tis, session
                    )
                    if changed_by_upstream:  # Something changed, we need to recalculate!
                        unfinished = unfinished.recalculate()

        tis_for_dagrun_state = self._tis_for_dagrun_state(dag=dag, tis=tis)

        # if all tasks finished and at least one failed, the run failed
        if not unfinished.tis and any(x.state in State.failed_states for x in tis_for_dagrun_state):
            self.log.info("Marking run %s failed", self)
            self.set_state(DagRunState.FAILED)
            self.notify_dagrun_state_changed(msg="task_failure")

            if dag.has_on_failure_callback:
                ti_causing_failure = max(
                    (ti for ti in tis if ti.state == TaskInstanceState.FAILED),
                    key=lambda ti: ti.end_date or timezone.make_aware(datetime.min),
                    default=None,
                )
                callback = self.produce_dag_callback(
                    dag=dag,
                    success=False,
                    relevant_ti=self._ensure_type_task_instance(ti_causing_failure, session=session),
                    reason="task_failure",
                    execute=execute_callbacks,
                    session=session,
                )

            # Check if the max_consecutive_failed_dag_runs has been provided and not 0
            # and last consecutive failures are more
            if dag.max_consecutive_failed_dag_runs > 0:
                self.log.debug(
                    "Checking consecutive failed DAG runs for DAG %s, limit is %s",
                    self.dag_id,
                    dag.max_consecutive_failed_dag_runs,
                )
                self._check_last_n_dagruns_failed(dag.dag_id, dag.max_consecutive_failed_dag_runs, session)

        # if all leaves succeeded and no unfinished tasks, the run succeeded
        elif not unfinished.tis and all(x.state in State.success_states for x in tis_for_dagrun_state):
            self.log.info("Marking run %s successful", self)
            self.set_state(DagRunState.SUCCESS)
            self.notify_dagrun_state_changed(msg="success")

            if dag.has_on_success_callback:
                last_succeeded_ti: SchedulingTI | None = max(
                    (ti for ti in tis if ti.state == TaskInstanceState.SUCCESS),
                    key=lambda ti: ti.end_date or timezone.make_aware(datetime.min),
                    default=None,
                )
                callback = self.produce_dag_callback(
                    dag=dag,
                    success=True,
                    relevant_ti=self._ensure_type_task_instance(last_succeeded_ti, session=session),
                    reason="success",
                    execute=execute_callbacks,
                    session=session,
                )

            if dag.deadline:
                # The dagrun has succeeded.  If there were any Deadlines for it which were not breached, they are no longer needed.
                Deadline.prune_deadlines(session=session, conditions={DagRun.id: self.id})

        # if *all tasks* are deadlocked, the run failed
        elif unfinished.should_schedule and not are_runnable_tasks:
            self.log.error("Task deadlock (no runnable tasks); marking run %s failed", self)
            self.set_state(DagRunState.FAILED)
            self.notify_dagrun_state_changed(msg="all_tasks_deadlocked")

            if dag.has_on_failure_callback:
                finished_task_ids = {ti.task_id for ti in finished_tis}
                blocking_ti = next(
                    (
                        ti
                        for ti in unfinished.tis
                        if ti.task
                        and not (ti.task.get_direct_relative_ids(upstream=True).isdisjoint(finished_task_ids))
                    ),
                    None,
                )
                callback = self.produce_dag_callback(
                    dag=dag,
                    success=False,
                    relevant_ti=blocking_ti,
                    reason="all_tasks_deadlocked",
                    execute=execute_callbacks,
                    session=session,
                )

        # finally, if the leaves aren't done, the dag is still running
        else:
            self.set_state(DagRunState.RUNNING)

        if self._state == DagRunState.FAILED or self._state == DagRunState.SUCCESS:
            msg = (
                "DagRun Finished: dag_id=%s, logical_date=%s, run_id=%s, "
                "run_start_date=%s, run_end_date=%s, run_duration=%s, "
                "state=%s, run_type=%s, "
                "data_interval_start=%s, data_interval_end=%s, "
                "partition_key=%s,"
            )
            self.log.info(
                msg,
                self.dag_id,
                self.logical_date,
                self.run_id,
                self.start_date,
                self.end_date,
                (
                    (self.end_date - self.start_date).total_seconds()
                    if self.start_date and self.end_date
                    else None
                ),
                self._state,
                self.run_type,
                self.data_interval_start,
                self.data_interval_end,
                self.partition_key,
            )
            session.flush()
            try:
                self._emit_dagrun_span(state=self.state)
            except Exception:
                self.log.warning("Failed to emit dag run span", exc_info=True)

        self._emit_true_scheduling_delay_stats_for_finished_state(finished_tis)
        self._emit_duration_stats_for_finished_state()

        session.merge(self)
        # We do not flush here for performance reasons(It increases queries count by +20)

        set_debug_span_attributes(
            {
                "airflow.dag_id": self.dag_id,
                "airflow.dag_run.run_id": self.run_id,
                "airflow.dag_run.state": str(self.state),
                "airflow.dag_run.num_schedulable_tis": len(schedulable_tis),
            }
        )

        return schedulable_tis, callback

    @start_debug_span("dagrun.task_instance_scheduling_decisions")
    @provide_session
    def task_instance_scheduling_decisions(self, *, session: Session = NEW_SESSION) -> TISchedulingDecision:
        # Fetch finished task instances as lightweight read-only rows and only the
        # unfinished ones as full ORM objects. Scheduling only reads finished ones, so
        # hydrating them is pure overhead.
        #
        # Check if there are any pending TI changes.
        has_pending_ti_changes = any(
            isinstance(obj, TI) and obj.dag_id == self.dag_id and obj.run_id == self.run_id
            for obj in itertools.chain(session.new, session.dirty, session.deleted)
        )
        if has_pending_ti_changes:
            # Flush here to avoid task instances ending up in the wrong list or in both,
            # in case of a pending in-session state change.
            # The airflow session maker sets autoflush=False (ref settings.configure_orm).
            session.flush()
        # Both queries restrict a partial Dag to the same subset, so no row outside it is
        # mistaken for an orphan and marked REMOVED.
        task_ids = DagRun._get_partial_task_ids(self.dag)
        unfinished_tis = DagRun.fetch_task_instances(
            dag_id=self.dag_id,
            run_id=self.run_id,
            task_ids=task_ids,
            state=State.unfinished,
            session=session,
        )
        finished_rows = DagRun.fetch_task_instances(
            dag_id=self.dag_id,
            run_id=self.run_id,
            task_ids=task_ids,
            state=State.finished,
            columns=FINISHED_TI_COLUMNS,
            session=session,
        )
        self.log.debug(
            "number of tis tasks for %s: %s task(s)", self, len(unfinished_tis) + len(finished_rows)
        )

        def _filter_tis_and_exclude_removed(dag: SerializedDAG, tis: list[TI]) -> Iterable[TI]:
            """Populate ``ti.task`` while excluding those missing one, marking them as REMOVED."""
            for ti in tis:
                try:
                    ti.task = dag.get_task(ti.task_id)
                except TaskNotFound:
                    if ti.state != TaskInstanceState.REMOVED:
                        self.log.error("Failed to get task for ti %s. Marking it as removed.", ti)
                        ti.state = TaskInstanceState.REMOVED
                        session.flush()
                else:
                    yield ti

        def _build_finished_tis(dag: SerializedDAG, rows) -> list[FinishedTI]:
            """Attach the serialized task, dropping (and marking REMOVED) rows whose task is gone."""
            finished: list[FinishedTI] = []
            orphaned: set[str] = set()
            for row in rows:
                try:
                    task = dag.get_task(row.task_id)
                except TaskNotFound:
                    if row.state != TaskInstanceState.REMOVED:
                        orphaned.add(row.task_id)
                    continue
                finished.append(FinishedTI(*row, task=task))
            if orphaned:
                self.log.error("Failed to get task for finished tis %s. Marking them as removed.", orphaned)
                session.execute(
                    update(TI)
                    .where(
                        TI.dag_id == self.dag_id,
                        TI.run_id == self.run_id,
                        TI.task_id.in_(orphaned),
                        TI.state != TaskInstanceState.REMOVED,
                    )
                    .values(state=TaskInstanceState.REMOVED)
                )
            return finished

        dag = self.get_dag()
        unfinished_tis = list(_filter_tis_and_exclude_removed(dag, unfinished_tis))
        finished_tis: list[SchedulingTI] = list(_build_finished_tis(dag, finished_rows))

        if unfinished_tis:
            schedulable_tis = [ut for ut in unfinished_tis if ut.state in SCHEDULEABLE_STATES]
            self.log.debug("number of scheduleable tasks for %s: %s task(s)", self, len(schedulable_tis))
            schedulable_tis, changed_tis, expansion_happened = self._get_ready_tis(
                schedulable_tis,
                finished_tis,
                session=session,
            )

            # During expansion, we may change some tis into non-schedulable
            # states, so we need to re-compute.
            if expansion_happened:
                changed_tis = True
                new_unfinished_tis = [t for t in unfinished_tis if t.state in State.unfinished]
                finished_tis.extend(t for t in unfinished_tis if t.state in State.finished)
                unfinished_tis = new_unfinished_tis
        else:
            schedulable_tis = []
            changed_tis = False

        tis: list[SchedulingTI] = [*unfinished_tis, *finished_tis]

        set_debug_span_attributes(
            {
                "airflow.dag_run.num_tis": len(tis),
                "airflow.dag_run.num_schedulable_tis": len(schedulable_tis),
                "airflow.dag_run.num_unfinished_tis": len(unfinished_tis),
                "airflow.dag_run.num_finished_tis": len(finished_tis),
            }
        )

        return TISchedulingDecision(
            tis=tis,
            schedulable_tis=schedulable_tis,
            changed_tis=changed_tis,
            unfinished_tis=unfinished_tis,
            finished_tis=finished_tis,
        )

    def notify_dagrun_state_changed(self, msg: str):
        try:
            if self.state == DagRunState.RUNNING:
                get_listener_manager().hook.on_dag_run_running(dag_run=self, msg=msg)
            elif self.state == DagRunState.SUCCESS:
                get_listener_manager().hook.on_dag_run_success(dag_run=self, msg=msg)
            elif self.state == DagRunState.FAILED:
                get_listener_manager().hook.on_dag_run_failed(dag_run=self, msg=msg)
        except Exception:
            self.log.exception("Error while calling listener")
        # deliberately not notifying on QUEUED
        # we can't get all the state changes on SchedulerJob,
        # or LocalTaskJob, so we don't want to "falsely advertise" we notify about that

    def _build_callback_last_ti(self, relevant_ti: TI, *, session: Session) -> TIDataModel | None:
        """
        Build a callback context's ``last_ti``, standing in a Dag version if the record has none.

        ``session`` is required, not defaulted: ``settings.Session`` is a ``scoped_session``,
        so acquiring one here would hand back the caller's own and then commit and close it.

        Unlike ``_ensure_ti_has_dag_version_id`` in the scheduler, the stand-in is reported
        but never written back: this path only describes a task instance to a callback, and
        healing the row belongs to the paths that own it. The consequence is that a purge
        which heals the row to the latest version first wins, and the run's own version is
        then never reported here.
        """
        from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
            TaskInstance as TIDataModel,
            task_instance_to_runtime,
        )
        from airflow.models.dag_version import DagVersion
        from airflow.models.task_coordinates import TaskCoordinateResolver

        coordinates = TaskCoordinateResolver.for_dag(self.dag, session)

        if relevant_ti.dag_version_id is not None:
            return task_instance_to_runtime(
                relevant_ti, model=TIDataModel, map_index=coordinates.public_map_index(relevant_ti)
            )

        dag_version_id = self.created_dag_version_id
        if dag_version_id is not None:
            self.log.info(
                "Task instance %s has no dag_version_id; reporting it under the run's version %s "
                "in the Dag callback context.",
                relevant_ti,
                dag_version_id,
            )
        else:
            latest_dag_version = DagVersion.get_latest_version(self.dag_id, session=session)
            if latest_dag_version is None:
                self.log.warning(
                    "Task instance %s has no dag_version_id and Dag %s has no version to stand in; "
                    "omitting last_ti from the Dag callback context.",
                    relevant_ti,
                    self.dag_id,
                )
                return None
            dag_version_id = latest_dag_version.id
            self.log.info(
                "Task instance %s and its run both have no dag_version_id (pre-versioning records); "
                "reporting it under the latest version %s in the Dag callback context.",
                relevant_ti,
                dag_version_id,
            )
        # The datamodel rejects a null version, so the stand-in has to be spliced in
        # before validation rather than copied onto a validated model.
        values = {
            name: getattr(relevant_ti, name)
            for name in TIDataModel.model_fields
            if hasattr(relevant_ti, name)
        }
        values["dag_version_id"] = dag_version_id
        values["map_index"] = coordinates.public_map_index(relevant_ti, dag_version_id=dag_version_id)
        return TIDataModel.model_validate(values)

    def produce_dag_callback(
        self,
        dag: SerializedDAG,
        success: bool = True,
        relevant_ti: TI | None = None,
        reason: str = "success",
        execute: bool = False,
        *,
        session: Session,
    ) -> DagCallbackRequest | None:
        """Create a callback request for the DAG, or execute the callbacks directly if instructed, and return None."""
        if not execute:
            from airflow.models.dag_version import _resolve_version_data

            last_ti = (
                self._build_callback_last_ti(relevant_ti, session=session)
                if relevant_ti is not None
                else None
            )
            # Only carry version_data for pinned runs so the callback initializes the bundle
            # against the same version the run used.
            version_data = _resolve_version_data(self.created_dag_version, self.bundle_version)
            return DagCallbackRequest(
                filepath=self.dag_model.relative_fileloc,
                dag_id=self.dag_id,
                run_id=self.run_id,
                bundle_name=self.dag_model.bundle_name,
                bundle_version=self.bundle_version,
                version_data=version_data,
                context_from_server=DagRunContext(
                    dag_run=self,
                    last_ti=last_ti,
                ),
                is_failure_callback=(not success),
                msg=reason,
            )
        self.execute_dag_callbacks(
            dag=cast("SDKDAG", dag),
            success=success,
            relevant_ti=relevant_ti,
            reason=reason,
            session=session,
        )
        return None

    def execute_dag_callbacks(
        self,
        dag: SDKDAG,
        success: bool = True,
        relevant_ti: TI | None = None,
        reason: str = "success",
        *,
        session: Session,
    ):
        """Only needed for `dag.test` where `execute_callbacks=True` is passed to `update_state`."""
        from airflow.api_fastapi.execution_api.datamodels.taskinstance import TIRunContext
        from airflow.models.dag import DagModel
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        if relevant_ti and (last_ti_model := self._build_callback_last_ti(relevant_ti, session=session)):
            task = dag.get_task(relevant_ti.task_id)

            runtime_ti = RuntimeTaskInstance.model_construct(
                **last_ti_model.model_dump(exclude_unset=True),
                task=task,
                _ti_context_from_server=TIRunContext(
                    dag_run=self.dag_run_data,
                    max_tries=relevant_ti.max_tries,
                    variables=[],
                    connections=[],
                    xcom_keys_to_clear=[],
                ),
                max_tries=relevant_ti.max_tries,
            )
            context = runtime_ti.get_template_context()
        else:
            context = {
                "dag": dag,
                "run_id": self.run_id,
            }

        context["reason"] = reason
        context["callback"] = CallbackMeta(source=CallbackSource.DAG)

        callbacks = dag.on_success_callback if success else dag.on_failure_callback
        if not callbacks:
            self.log.warning("Callback requested, but dag didn't have any for DAG: %s.", dag.dag_id)
            return
        callbacks = callbacks if isinstance(callbacks, list) else [callbacks]

        for callback in callbacks:
            self.log.info(
                "Executing on_%s dag callback: %s",
                "success" if success else "failure",
                callback.__name__ if hasattr(callback, "__name__") else repr(callback),
            )
            try:
                callback(context)
            except Exception:
                self.log.exception("Callback failed for %s", dag.dag_id)
                stats.incr(
                    "dag.callback_exceptions",
                    tags=prune_dict(
                        {
                            "dag_id": dag.dag_id,
                            "team_name": (
                                DagModel.get_team_name(dag.dag_id)
                                if airflow_conf.getboolean("core", "multi_team")
                                else None
                            ),
                        }
                    ),
                )

    @start_debug_span("dagrun._get_ready_tis")
    def _get_ready_tis(
        self,
        schedulable_tis: list[TI],
        finished_tis: list[SchedulingTI],
        session: Session,
    ) -> tuple[list[TI], bool, bool]:
        not_ready: list[tuple[TI, str | None]] = []
        ready_tis: list[TI] = []
        changed_tis = False

        if not schedulable_tis:
            return ready_tis, changed_tis, False

        # If we expand TIs, we need a new list so that we iterate over them too. (We can't alter
        # `schedulable_tis` in place and have the `for` loop pick them up
        additional_tis: list[TI] = []
        debug_traces_on = is_debug_traces_on()
        dep_context = DepContext(
            flag_upstream_failed=True,
            ignore_unmapped_tasks=True,  # Ignore this Dep, as we will expand it if we can.
            finished_tis=finished_tis,
            dep_timings={} if debug_traces_on else None,
        )
        # Per task id: [number of checks, total seconds, slowest check in seconds]
        check_timings: dict[str, list] = {}

        def _record_dependency_check(ti: TI, duration: float) -> None:
            timing = check_timings.setdefault(ti.task_id, [0, 0.0, 0.0])
            timing[0] += 1
            timing[1] += duration
            timing[2] = max(timing[2], duration)
            if duration >= _SLOW_DEP_CHECK_SPAN_THRESHOLD:
                end_time = time.time_ns()
                with start_debug_span(
                    "dagrun.resolve_dependencies_for_ti",
                    start_time=end_time - int(duration * 1e9),
                    attributes={
                        "airflow.task_id": ti.task_id,
                        **get_coordinate_span_attributes(ti),
                    },
                    end_on_exit=False,
                ) as span:
                    span.end(end_time=end_time)

        def _expand_mapped_task_if_needed(ti: TI) -> Iterable[TI] | None:
            """
            Try to expand the ti, if needed.

            Expansion replaces the placeholder with newly created task instances.

            If the ti does not need expansion, either because the task is not
            mapped, or has already been expanded, *None* is returned.
            """
            from airflow.serialization.definitions.mappedoperator import is_mapped

            if TYPE_CHECKING:
                assert ti.task

            if ti.region_index >= 0:  # Already expanded, we're good.
                return None

            if is_mapped(ti.task):
                # If we get here, it could be that we are moving from non-mapped to mapped
                # after task instance clearing or this ti is not yet expanded. Safe to clear
                # the db references.
                ti.clear_db_references(session=session)
            try:
                expanded_tis, _ = ti.expand_mapped_task(session=session)
            except NotMapped:  # Not a mapped task, nothing needed.
                return None
            if expanded_tis:
                return expanded_tis
            return ()

        from airflow.models.task_coordinates import get_coordinate_span_attributes

        # Check dependencies.
        expansion_happened = False
        # (task id, region id) pairs for which _revise_map_indexes_if_mapped was already done
        revised_expansion_keys: set[tuple[str, UUID]] = set()
        now = timezone.utcnow()
        for schedulable in itertools.chain(schedulable_tis, additional_tis):
            check_start = time.monotonic() if debug_traces_on else 0.0
            try:
                if TYPE_CHECKING:
                    assert isinstance(schedulable.task, Operator)
                old_state = schedulable.state
                if old_state == TaskInstanceState.UP_FOR_RETRY:
                    # Worker-reported retries arrive without one; storing it spares later passes the
                    # previous-attempt lookup.
                    if schedulable.retry_at is None:
                        schedulable.retry_at = schedulable.next_retry_datetime()
                    # Not due yet, so no dependency of it can pass; _are_premature_tis still counts it
                    # as runnable when the run looks for a deadlock.
                    if schedulable.retry_at >= now:
                        continue
                if not schedulable.are_dependencies_met(session=session, dep_context=dep_context):
                    not_ready.append((schedulable, old_state))
                    continue
                # If schedulable is not yet expanded, try doing it now. This is
                # called in two places: First and ideally in the mini scheduler at
                # the end of LocalTaskJob, and then as an "expansion of last resort"
                # in the scheduler to ensure that the mapped task is correctly
                # expanded before executed. Also see _revise_map_indexes_if_mapped
                # docstring for additional information.
                new_tis = None
                if schedulable.region_index < 0:
                    new_tis = _expand_mapped_task_if_needed(schedulable)
                    if new_tis is not None:
                        additional_tis.extend(new_tis)
                        expansion_happened = True
                        # Expansion changes a mapped task's instance count, which invalidates the
                        # trigger-rule upstream-count memo on this DepContext (a downstream evaluated
                        # later in this same pass must see the post-expansion count).
                        dep_context.invalidate_upstream_task_id_counts()
                if new_tis is None and schedulable.state in SCHEDULEABLE_STATES:
                    # It's enough to revise map index once per task and region,
                    # checking the map index for each mapped task significantly slows down scheduling
                    expansion_key = (schedulable.task.task_id, schedulable.region_id)
                    if expansion_key not in revised_expansion_keys:
                        revised_tis, removed_indexes = self._revise_map_indexes_if_mapped(
                            schedulable,
                            session=session,
                        )
                        if removed_indexes:
                            # Mirror the bulk UPDATE onto the frozen views, as the session does for ORM rows.
                            for i, fti in enumerate(finished_tis):
                                if (
                                    isinstance(fti, FinishedTI)
                                    and fti.task_id == schedulable.task_id
                                    and fti.region_id == schedulable.region_id
                                    and fti.region_index in removed_indexes
                                ):
                                    finished_tis[i] = replace(fti, state=TaskInstanceState.REMOVED)
                        ready_tis.extend(revised_tis)
                        revised_expansion_keys.add(expansion_key)
                        if revised_tis:
                            # Revising a mapped task can add new instances, growing its instance count
                            # the same way expansion does. Drop the upstream-count memo so a downstream
                            # evaluated later in this pass recomputes it instead of reading a stale value.
                            dep_context.invalidate_upstream_task_id_counts()

                    # _revise_map_indexes_if_mapped might mark the current task as REMOVED
                    # after calculating mapped task length, so we need to re-check
                    # the task state to ensure it's still schedulable
                    if schedulable.state in SCHEDULEABLE_STATES:
                        ready_tis.append(schedulable)
            finally:
                if debug_traces_on:
                    _record_dependency_check(schedulable, time.monotonic() - check_start)

        # The dependency checks change states through these objects (set_state merges and flushes), so a check
        # that changes states with a bulk UPDATE must also update these objects.
        changed_tis = any(ti.state != old_state for ti, old_state in not_ready)

        if debug_traces_on:
            num_dep_checks = len(schedulable_tis) + len(additional_tis)
            set_debug_span_attributes(
                {
                    "airflow.dag_run.num_ready_tis": len(ready_tis),
                    "airflow.dag_run.num_dep_checks": num_dep_checks,
                }
            )
            # The dict entries are set as attributes in the root span of the scheduler loop.
            debug_trace_loop_totals["airflow.scheduler.num_ready_tis"] += len(ready_tis)
            debug_trace_loop_totals["airflow.scheduler.num_dep_checks"] += num_dep_checks
            slowest_tasks = sorted(check_timings.items(), key=lambda item: item[1][1], reverse=True)
            for task_id, (count, total, slowest) in slowest_tasks[:_MAX_TASKS_IN_DEP_CHECK_EVENTS]:
                add_debug_span_event(
                    "airflow.dag_run.dep_checks.task",
                    {
                        "airflow.task_id": task_id,
                        "airflow.dep_checks.count": count,
                        "airflow.dep_checks.total_ms": round(total * 1000, 3),
                        "airflow.dep_checks.max_ms": round(slowest * 1000, 3),
                    },
                )
            for dep_name, (count, total) in (dep_context.dep_timings or {}).items():
                add_debug_span_event(
                    "airflow.dag_run.dep_checks.dep",
                    {
                        "airflow.dep.name": dep_name,
                        "airflow.dep_checks.count": count,
                        "airflow.dep_checks.total_ms": round(total * 1000, 3),
                    },
                )

        return ready_tis, changed_tis, expansion_happened

    def _ensure_type_task_instance(self, ti: SchedulingTI | None, *, session: Session) -> TI | None:
        """
        Return ``ti`` as a full TaskInstance, re-fetching it by primary key when it is a view.

        Full instances (and ``None``) pass through unchanged. Only the dag-callback path
        needs the full row, and only when a dag_run reaches a terminal state, so the
        re-fetch costs one query per finished dag_run rather than one per loop.

        The lookup is by primary key: a public ``map_index`` lookup would miss a finished
        instance that lives in an earlier loop iteration's region.
        """
        if ti is None or isinstance(ti, TI):
            return ti
        return session.get(TI, ti.id)

    def _are_premature_tis(
        self,
        unfinished_tis: Sequence[TI],
        finished_tis: list[SchedulingTI],
        session: Session,
    ) -> tuple[bool, bool]:
        dep_context = DepContext(
            flag_upstream_failed=True,
            ignore_in_retry_period=True,
            ignore_in_reschedule_period=True,
            finished_tis=finished_tis,
        )
        # there might be runnable tasks that are up for retry and for some reason(retry delay, etc.) are
        # not ready yet, so we set the flags to count them in
        return (
            any(ut.are_dependencies_met(dep_context=dep_context, session=session) for ut in unfinished_tis),
            dep_context.have_changed_ti_states,
        )

    def _emit_true_scheduling_delay_stats_for_finished_state(self, finished_tis: list[SchedulingTI]) -> None:
        """
        Emit the true scheduling delay stats.

        The true scheduling delay stats is defined as the time when the first
        task in DAG starts minus the expected DAG run datetime.

        This helper method is used in ``update_state`` when the state of the
        DAG run is updated to a completed status (either success or failure).
        It finds the first started task within the DAG, calculates the run's
        expected start time based on the logical date and timetable, and gets
        the delay from the difference of these two values.

        The emitted data may contain outliers (e.g. when the first task was
        cleared, so the second task's start date will be used), but we can get
        rid of the outliers on the stats side through dashboards tooling.

        Note that the stat will only be emitted for scheduler-triggered DAG runs
        (i.e. when ``run_type`` is *SCHEDULED* and ``clear_number`` is equal to 0).
        """
        if self.state == TaskInstanceState.RUNNING:
            return
        if self.run_type != DagRunType.SCHEDULED:
            return
        if self.clear_number > 0:
            return
        if not finished_tis:
            return

        try:
            dag = self.get_dag()

            if not dag.timetable.periodic:
                # We can't emit this metric if there is no following schedule to calculate from!
                return

            try:
                first_start_date = min(ti.start_date for ti in finished_tis if ti.start_date)
            except ValueError:  # No start dates at all.
                pass
            else:
                true_delay = first_start_date - self.run_after
                if true_delay.total_seconds() > 0:
                    stats.timing("dagrun.first_task_scheduling_delay", true_delay, tags=self.stats_tags)
                if self.queued_at is not None:
                    start_delay = first_start_date - self.queued_at
                    if start_delay.total_seconds() > 0:
                        stats.timing("dagrun.first_task_start_delay", start_delay, tags=self.stats_tags)
        except Exception:
            self.log.warning("Failed to record first_task_scheduling_delay metric:", exc_info=True)

    def _emit_duration_stats_for_finished_state(self):
        if self.state == DagRunState.RUNNING:
            return
        if self.start_date is None:
            self.log.warning("Failed to record duration of %s: start_date is not set.", self)
            return
        if self.end_date is None:
            self.log.warning("Failed to record duration of %s: end_date is not set.", self)
            return

        duration = self.end_date - self.start_date
        stats.timing(
            f"dagrun.duration.{self.state}",
            dt=duration,
            tags={**self.stats_tags, "dag_id": self.dag_id},
        )

    def reconcile_legacy_expansions(self, *, session: Session, dag_version_id: UUID | None = None) -> None:
        """
        Create the placeholder of a pre-region mapped expansion that a whole-task clear replaced.

        Called where the replacement arises, once every pre-region row of the task has been archived.
        """
        from airflow.models.task_coordinates import TaskCoordinateResolver

        pending = (
            select(DynamicRegion)
            .where(
                DynamicRegion.dag_id == self.dag_id,
                DynamicRegion.run_id == self.run_id,
                DynamicRegion.parent_region_id.is_(None),
                DynamicRegion.forked_from_region_id.is_(None),
                ~select(TI.id)
                .where(
                    TI.working_set.is_(True),
                    TI.dag_id == DynamicRegion.dag_id,
                    TI.run_id == DynamicRegion.run_id,
                    TI.region_id == DynamicRegion.id,
                )
                .exists(),
                ~select(TI.id)
                .where(
                    TI.working_set.is_(True),
                    TI.dag_id == DynamicRegion.dag_id,
                    TI.run_id == DynamicRegion.run_id,
                    TI.task_id == DynamicRegion.node_id,
                    TI.region_id == SENTINEL_REGION_ID,
                )
                .exists(),
                select(TI.id)
                .where(
                    TI.working_set.is_(None),
                    TI.dag_id == DynamicRegion.dag_id,
                    TI.run_id == DynamicRegion.run_id,
                    TI.task_id == DynamicRegion.node_id,
                    TI.region_id == SENTINEL_REGION_ID,
                    TI.archived_reason == "superseded",
                )
                .exists(),
            )
            .execution_options(include_all_attempts=True)
        )
        regions = session.scalars(pending).all()
        if not regions:
            return
        lock_dag_runs(session, [(self.dag_id, self.run_id)])
        version_id = dag_version_id or self.created_dag_version_id
        if version_id is None:
            return
        dag = TaskCoordinateResolver.for_dag(self.dag, session).get_dag(version_id)
        if dag is None:
            return
        if self.dag is None:
            self.dag = dag
        live = list(
            session.scalars(
                select(TI)
                .where(
                    TI.working_set.is_(True),
                    TI.dag_id == self.dag_id,
                    TI.run_id == self.run_id,
                    or_(
                        TI.region_id.in_([region.id for region in regions]),
                        and_(
                            TI.region_id == SENTINEL_REGION_ID,
                            TI.task_id.in_([region.node_id for region in regions]),
                        ),
                    ),
                )
                .execution_options(populate_existing=True)
            ).all()
        )
        occupied_regions = {ti.region_id for ti in live}
        archiving_tasks = {ti.task_id for ti in live if ti.region_id == SENTINEL_REGION_ID}
        for region in regions:
            if region.id in occupied_regions or region.node_id in archiving_tasks:
                continue
            if not dag.has_task(region.node_id):
                continue
            task = dag.get_task(region.node_id)
            if not task.get_needs_expansion():
                continue
            ti = TI(task, run_id=self.run_id, dag_version_id=version_id, region_id=region.id)
            _add_and_prime_mapped_ti(ti, task, self, session=session)
        session.flush()

    @provide_session
    def verify_integrity(self, *, session: Session = NEW_SESSION, dag_version_id: UUID) -> None:
        """
        Verify the DagRun by checking for removed tasks or tasks that are not in the database yet.

        It will set state to removed or add the task if required.

        :param dag_version_id: The DAG version ID
        :param session: Sqlalchemy ORM Session
        """
        from airflow.settings import task_instance_mutation_hook

        # Set for the empty default in airflow.settings -- if it's not set this means it has been changed
        # Note: Literal[True, False] instead of bool because otherwise it doesn't correctly find the overload.
        hook_is_noop: Literal[True, False] = getattr(task_instance_mutation_hook, "is_noop", False)

        dag = self.get_dag()
        if dag.has_dynamic_nodes:
            self.reconcile_legacy_expansions(session=session, dag_version_id=dag_version_id)
        task_ids = self._check_for_removed_or_restored_tasks(
            dag, task_instance_mutation_hook, session=session
        )

        def task_filter(task: Operator) -> bool:
            return task.task_id not in task_ids and (
                self.run_type == DagRunType.BACKFILL_JOB
                or (
                    task.start_date is None
                    or self.logical_date is None
                    or task.start_date <= self.logical_date
                )
                and (task.end_date is None or self.logical_date is None or self.logical_date <= task.end_date)
            )

        created_counts: dict[str, int] = defaultdict(int)
        task_creator = self._get_task_creator(
            created_counts, task_instance_mutation_hook, hook_is_noop, dag_version_id
        )

        # Create the missing tasks, including mapped tasks
        missing_tasks = [task for task in dag.task_dict.values() if task_filter(task)]
        tis_to_create = list(
            self._create_initial_tasks(
                missing_tasks,
                task_creator,
                session=session,
            )
        )
        self._create_task_instances(self.dag_id, tis_to_create, created_counts, hook_is_noop, session=session)
        empty_literal_tasks = [
            task.task_id
            for task in missing_tasks
            if not task.upstream_task_ids
            and not task.depends_on_past
            and not task.wait_for_downstream
            and self._get_literal_expansion_count(task) == 0
        ]
        if empty_literal_tasks:
            session.execute(
                update(TI)
                .where(
                    TI.working_set.is_(True),
                    TI.dag_id == self.dag_id,
                    TI.run_id == self.run_id,
                    TI.task_id.in_(empty_literal_tasks),
                    TI.region_index == -1,
                )
                .values(state=TaskInstanceState.SKIPPED)
                .execution_options(synchronize_session=False)
            )

    @staticmethod
    def _get_literal_expansion_count(task: Operator) -> int | None:
        """Return how many instances a task whose inputs are all literals expands to, else None."""
        from airflow.models.expandinput import NotFullyPopulated

        try:
            return task.get_parse_time_mapped_ti_count()
        except (NotMapped, NotFullyPopulated):
            return None

    def _return_unmapped_instance_to_sentinel(self, ti: TI, *, session: Session) -> bool:
        """
        Undo the placement of an unfinished instance whose task is no longer mapped.

        A mapped task's placeholder lives in the task's own region. When a later Dag version stops mapping the
        task, nothing else would move the placeholder back, and a plain task is looked up in the sentinel region.
        When the task was already expanded, its lowest unfinished slot takes the sentinel slot as the plain
        instance, provided no slot of that region has finished; the other slots are removed.
        Returns whether the instance was marked removed.

        A mapped task only turns plain mid-run when the run's definition is replaced: an unversioned bundle
        was reparsed, or a clear re-pinned the run to the latest version. Runs pinned to a versioned bundle
        never reach this.
        """
        if ti.region_id == SENTINEL_REGION_ID or (
            ti.state is not None
            and ti.state not in State.unfinished
            and ti.state != TaskInstanceState.REMOVED
        ):
            return False
        region = session.get(DynamicRegion, ti.region_id)
        if region is None or region.node_id != ti.task_id or region.parent_region_id is not None:
            return False
        sentinel_slot_taken = session.scalar(
            select(TI.id)
            .where(
                TI.dag_id == ti.dag_id,
                TI.run_id == ti.run_id,
                TI.task_id == ti.task_id,
                TI.region_id == SENTINEL_REGION_ID,
                TI.region_index == -1,
                TI.working_set.is_(True),
            )
            .limit(1)
        )
        if sentinel_slot_taken is not None or (
            ti.region_index >= 0 and not self._is_first_slot_of_untouched_region(ti, session=session)
        ):
            ti.state = TaskInstanceState.REMOVED
            return True
        ti.region_id = SENTINEL_REGION_ID
        ti.region_index = -1
        return False

    @staticmethod
    def _is_first_slot_of_untouched_region(ti: TI, *, session: Session) -> bool:
        """Return whether ti is the lowest unfinished slot of a region none of whose slots has finished."""
        if ti.state == TaskInstanceState.REMOVED:
            return False
        slots = session.execute(
            select(TI.region_index, TI.state).where(
                TI.dag_id == ti.dag_id,
                TI.run_id == ti.run_id,
                TI.task_id == ti.task_id,
                TI.region_id == ti.region_id,
                TI.working_set.is_(True),
            )
        ).all()
        if any(state not in State.unfinished and state != TaskInstanceState.REMOVED for _, state in slots):
            return False
        return ti.region_index == min(index for index, state in slots if state in State.unfinished)

    def _check_for_removed_or_restored_tasks(
        self, dag: SerializedDAG, ti_mutation_hook, *, session: Session
    ) -> set[str]:
        """
        Check for removed tasks/restored/missing tasks.

        :param dag: DAG object corresponding to the dagrun
        :param ti_mutation_hook: task_instance_mutation_hook function
        :param session: Sqlalchemy ORM Session

        :return: Task IDs in the DAG run

        """
        from airflow.models.expandinput import NotFullyPopulated
        from airflow.models.task_coordinates import TaskCoordinateResolver
        from airflow.serialization.definitions.mappedoperator import get_mapped_ti_count

        tis = self.get_task_instances(session=session)
        expanded_task_ids = {ti.task_id for ti in tis if ti.region_index >= 0}
        coordinates = TaskCoordinateResolver.for_dag(dag, session)

        # check for removed or restored tasks
        task_ids = set()
        for ti in tis:
            ti_mutation_hook(ti, dag_run=self)
            task_ids.add(ti.task_id)
            try:
                task = dag.get_task(ti.task_id)
            except AirflowException:
                if ti.state == TaskInstanceState.REMOVED:
                    pass  # ti has already been removed, just ignore it
                elif self.state != DagRunState.RUNNING and not dag.partial:
                    self.log.warning("Failed to get task '%s' for dag '%s'. Marking it as removed.", ti, dag)
                    stats.incr(
                        "task_removed_from_dag",
                        tags={**self.stats_tags, "dag_id": dag.dag_id},
                    )
                    ti.state = TaskInstanceState.REMOVED
                continue

            ti.task = task
            try:
                num_mapped_tis = task.get_parse_time_mapped_ti_count()
            except NotMapped:
                if self._return_unmapped_instance_to_sentinel(ti, session=session):
                    continue
            except NotFullyPopulated:
                # What if it is _now_ dynamically mapped, but wasn't before?
                try:
                    total_length = get_mapped_ti_count(
                        task,
                        self.run_id,
                        session=session,
                        producer_contexts=coordinates.producer_contexts(ti),
                    )
                except NotFullyPopulated:
                    # Not all upstreams finished, so the count isn't known yet. Keep the expanded
                    # instances and restore removed ones below; _revise_map_indexes_if_mapped trims
                    # or extends them once the upstreams finish, but never restores a removed index.
                    pass
                else:
                    # Upstreams finished, check there aren't any extras
                    if ti.region_index >= total_length:
                        self.log.debug(
                            "Removing task '%s' as the map_index is longer than the resolved mapping list (%d)",
                            ti,
                            total_length,
                        )
                        ti.state = TaskInstanceState.REMOVED
                        continue
            else:
                # Check if the number of mapped literals has changed, and we need to mark this TI as removed.
                if ti.region_index >= num_mapped_tis:
                    self.log.debug(
                        "Removing task '%s' as the map_index is longer than the literal mapping list (%s)",
                        ti,
                        num_mapped_tis,
                    )
                    ti.state = TaskInstanceState.REMOVED
                    continue
                # A sole unmapped instance must remain available for scheduler expansion.
                if ti.region_index < 0 and ti.task_id in expanded_task_ids:
                    self.log.debug("Removing the unmapped TI '%s' as the mapping can now be performed", ti)
                    ti.state = TaskInstanceState.REMOVED
                    continue

            if ti.state == TaskInstanceState.REMOVED:
                self.log.info("Restoring task '%s' which was previously removed from DAG '%s'", ti, dag)
                stats.incr(
                    "task_restored_to_dag",
                    tags={**self.stats_tags, "dag_id": dag.dag_id},
                )
                restored = ti.prepare_db_for_next_try(session) if ti.try_number > 0 else ti
                restored.state = None

        return task_ids

    @overload
    def _get_task_creator(
        self,
        created_counts: dict[str, int],
        ti_mutation_hook: Callable,
        hook_is_noop: Literal[True],
        dag_version_id: UUID,
    ) -> Callable[[Operator, Iterable[int], UUID], Iterator[dict[str, Any]]]: ...

    @overload
    def _get_task_creator(
        self,
        created_counts: dict[str, int],
        ti_mutation_hook: Callable,
        hook_is_noop: Literal[False],
        dag_version_id: UUID,
    ) -> Callable[[Operator, Iterable[int], UUID], Iterator[TI]]: ...

    def _get_task_creator(
        self,
        created_counts: dict[str, int],
        ti_mutation_hook: Callable,
        hook_is_noop: Literal[True, False],
        dag_version_id: UUID,
    ) -> Callable[[Operator, Iterable[int], UUID], Iterator[dict[str, Any]] | Iterator[TI]]:
        """
        Get the task creator function.

        This function also updates the created_counts dictionary with the number of tasks created.

        :param created_counts: Dictionary of task_type -> count of created TIs
        :param ti_mutation_hook: task_instance_mutation_hook function
        :param hook_is_noop: Whether the task_instance_mutation_hook is a noop

        """
        if hook_is_noop:

            def create_ti_mapping(
                task: Operator, indexes: Iterable[int], region_id: UUID
            ) -> Iterator[dict[str, Any]]:
                created_counts[task.task_type] += 1
                for region_index in indexes:
                    yield TI.insert_mapping(
                        self.run_id,
                        task,
                        region_index=region_index,
                        region_id=region_id,
                        dag_version_id=dag_version_id,
                        dag_run=self,
                    )

            creator = create_ti_mapping

        else:

            def create_ti(task: Operator, indexes: Iterable[int], region_id: UUID) -> Iterator[TI]:
                for region_index in indexes:
                    ti = TI(
                        task,
                        run_id=self.run_id,
                        region_index=region_index,
                        region_id=region_id,
                        dag_version_id=dag_version_id,
                    )
                    ti_mutation_hook(ti, dag_run=self)
                    if ti.operator:
                        created_counts[ti.operator] += 1
                    yield ti

            creator = create_ti
        return creator

    def complete_loop_gate(
        self,
        gate: TI,
        group: SerializedLoopTaskGroup,
        state: TaskInstanceState,
        *,
        stop: bool | None,
        reason: str | None,
        session: Session,
    ) -> None:
        """
        Apply a gate's decision and record its reason while the caller holds the DagRun and TI locks.

        A gate whose loop already has a later pass changes nothing, and its reason is not recorded.
        """
        # A module-level import of airflow.models.xcom is circular when this module is imported first.
        from airflow.models.xcom import XComModel
        from airflow.settings import task_instance_mutation_hook

        if gate.dag_version_id is None:
            raise InvalidLoopDecision("Loop gate requires a pinned DAG version")
        if gate.has_later_loop_pass(group, session=session):
            return
        if state == TaskInstanceState.SUCCESS:
            validate_loop_decision(stop, gate.region_index, group)
        if reason:
            XComModel.set_for_attempt(
                task_instance_id=gate.id,
                key=LOOP_DECISION_REASON_KEY,
                value=reason,
                serialize=False,
                session=session,
            )
        if state != TaskInstanceState.SUCCESS or stop:
            return
        created_counts: dict[str, int] = defaultdict(int)
        hook_is_noop: Literal[True, False] = getattr(task_instance_mutation_hook, "is_noop", False)
        creator = self._get_task_creator(
            created_counts, task_instance_mutation_hook, hook_is_noop, gate.dag_version_id
        )
        tasks = list(
            self._create_tasks(
                group.iter_tasks(),
                creator,
                session=session,
                parent_region=(gate.get_loop_successor_region_id(session=session), gate.region_index + 1),
            )
        )
        self._create_task_instances(
            self.dag_id, tasks, created_counts, hook_is_noop, session=session, propagate_errors=True
        )

    def _create_initial_tasks(
        self,
        tasks: Iterable[Operator],
        task_creator: Callable[[Operator, Iterable[int], UUID], CreatedTasks],
        *,
        session: Session,
    ) -> CreatedTasks:
        from airflow.models.task_coordinates import enclosing_loop

        ordinary_tasks = []
        loop_tasks = defaultdict(list)
        loops = {}
        for task in tasks:
            if loop := enclosing_loop(task):
                loops[loop.group_id] = loop
                loop_tasks[loop.group_id].append(task)
            else:
                ordinary_tasks.append(task)
        yield from self._create_tasks(ordinary_tasks, task_creator, session=session, expand_literals=True)
        regions = (
            {
                region.id: region
                for region in session.scalars(
                    select(DynamicRegion).where(
                        DynamicRegion.dag_id == self.dag_id, DynamicRegion.run_id == self.run_id
                    )
                )
            }
            if loop_tasks
            else {}
        )
        for group_id, members in loop_tasks.items():
            coordinates = (
                session.execute(
                    select(TI.region_id, TI.region_index).where(
                        TI.working_set.is_(True),
                        TI.dag_id == self.dag_id,
                        TI.run_id == self.run_id,
                        TI.task_id == loops[group_id].gate_task_id,
                    )
                )
                .tuples()
                .all()
            )
            if not coordinates:
                if session.scalar(
                    select(DynamicRegion.id)
                    .where(
                        DynamicRegion.dag_id == self.dag_id,
                        DynamicRegion.run_id == self.run_id,
                        DynamicRegion.node_id == group_id,
                    )
                    .limit(1)
                ):
                    log.warning(
                        "skipping loop that has regions but no live gate",
                        dag_id=self.dag_id,
                        run_id=self.run_id,
                        loop=group_id,
                    )
                    continue
                region = DynamicRegion.get_or_create(
                    dag_id=self.dag_id, run_id=self.run_id, node_id=loops[group_id].node_id, session=session
                )
                # Iterations count from one; a mapped expansion's slots still count from zero.
                coordinates = [(region.id, 1)]
            for region_id, region_index in coordinates:
                if DynamicRegion.is_coordinate_superseded(region_id, region_index, regions):
                    continue
                yield from self._create_tasks(
                    members,
                    task_creator,
                    session=session,
                    parent_region=(region_id, region_index),
                    expand_literals=True,
                )

    def _create_tasks(
        self,
        tasks: Iterable[Operator],
        task_creator: Callable[[Operator, Iterable[int], UUID], CreatedTasks],
        *,
        session: Session,
        parent_region: tuple[UUID, int] | None = None,
        expand_literals: bool = False,
    ) -> CreatedTasks:
        """
        Create ordinary tasks and a region-owned placeholder for each mapped task.

        :param tasks: Tasks to create jobs for in the DAG run
        :param task_creator: Function to create task instances
        :param expand_literals: Create the slots of a task whose inputs are all literals right away,
            so its placeholder is never expanded one task at a time.
        """
        tasks = list(tasks)
        regions = DynamicRegion.get_or_create_many(
            dag_id=self.dag_id,
            run_id=self.run_id,
            node_ids=[task.task_id for task in tasks if task.get_needs_expansion()],
            parent_region_id=parent_region[0] if parent_region else None,
            parent_region_index=parent_region[1] if parent_region else None,
            session=session,
        )
        for task in tasks:
            indexes: Iterable[int]
            if task.task_id in regions:
                region_id, indexes = regions[task.task_id].id, (-1,)
                if expand_literals and (count := self._get_literal_expansion_count(task)):
                    indexes = range(count)
            elif parent_region:
                region_id, indexes = parent_region[0], (parent_region[1],)
            else:
                region_id, indexes = SENTINEL_REGION_ID, (-1,)
            yield from task_creator(task, indexes, region_id)

    def _create_task_instances(
        self,
        dag_id: str,
        tasks: Iterable[dict[str, Any]] | Iterable[TI],
        created_counts: dict[str, int],
        hook_is_noop: bool,
        *,
        session: Session,
        propagate_errors: bool = False,
    ) -> None:
        """
        Create the necessary task instances from the given tasks.

        :param dag_id: DAG ID associated with the dagrun
        :param tasks: the tasks to create the task instances from
        :param created_counts: a dictionary of number of tasks -> total ti created by the task creator
        :param hook_is_noop: whether the task_instance_mutation_hook is noop
        :param session: the session to use

        """
        # Fetch the information we need before handling the exception to avoid
        # PendingRollbackError due to the session being invalidated on exception
        # see https://github.com/apache/superset/pull/530
        run_id = self.run_id
        try:
            if hook_is_noop:
                session.bulk_insert_mappings(TI.__mapper__, tasks)
            else:
                session.bulk_save_objects(tasks)

            for task_type, count in created_counts.items():
                stats.incr(
                    "task_instance_created",
                    count,
                    tags={**self.stats_tags, "task_type": task_type},
                )
            session.flush()
        except (IntegrityError, StaleDataError) as exc:
            if propagate_errors:
                raise
            self.log.info(
                "Hit %s while creating the TIs for %s- %s",
                type(exc).__name__,
                dag_id,
                run_id,
                exc_info=True,
            )
            self.log.info("Doing session rollback.")
            # Catching StaleDataError and rolling back is sufficient here because
            # the next scheduler loop will re-read the latest state from the DB.
            # TODO[HA]: We probably need to savepoint this so we can keep the transaction alive.
            session.rollback()

    def _revise_map_indexes_if_mapped(
        self,
        ti: TI,
        *,
        session: Session,
    ) -> tuple[list[TI], set[int]]:
        """
        Check if task increased or reduced in length and handle appropriately.

        Task instances that do not already exist are created and returned if
        possible. Expansion only happens if all upstreams are ready; otherwise
        we delay expansion to the "last resort". See comments at the call site
        for more details.
        """
        from airflow.models.expandinput import NotFullyPopulated
        from airflow.models.task_coordinates import TaskCoordinateResolver
        from airflow.serialization.definitions.mappedoperator import get_mapped_ti_count

        task = ti.task
        if task is None:
            raise ValueError(f"Task definition is required to revise {ti}")
        if not task.get_needs_expansion():
            return [], set()
        region_id = ti.region_id
        dag_version_id = ti.dag_version_id
        try:
            total_length = get_mapped_ti_count(
                task,
                self.run_id,
                session=session,
                producer_contexts=TaskCoordinateResolver.for_dag(self.dag, session).producer_contexts(ti),
            )
        except NotMapped:
            return [], set()  # Not a mapped task, don't need to do anything.
        except NotFullyPopulated:
            return [], set()  # Upstreams not ready, don't need to revise this yet.

        query = session.scalars(
            select(TI.region_index).where(
                TI.dag_id == self.dag_id,
                TI.task_id == task.task_id,
                TI.run_id == self.run_id,
                TI.region_id == region_id,
            )
        )
        existing_indexes = set(query)

        removed_indexes = existing_indexes.difference(range(total_length))
        if removed_indexes:
            session.execute(
                update(TI)
                .where(
                    TI.dag_id == self.dag_id,
                    TI.task_id == task.task_id,
                    TI.run_id == self.run_id,
                    TI.region_index.in_(removed_indexes),
                    TI.region_id == region_id,
                )
                .values(state=TaskInstanceState.REMOVED)
            )
            session.flush()

        missing_indexes = [index for index in range(total_length) if index not in existing_indexes]
        if not missing_indexes:
            return [], removed_indexes
        last_tries = TI.get_last_try_numbers(
            dag_id=self.dag_id,
            task_id=task.task_id,
            run_id=self.run_id,
            map_indexes=missing_indexes,
            region_id=region_id,
            session=session,
        )

        new_tis: list[TI] = []
        for index in missing_indexes:
            ti = TI(
                task,
                run_id=self.run_id,
                region_index=index,
                region_id=region_id,
                state=None,
                dag_version_id=dag_version_id,
            )
            ti.try_number = last_tries.get(index, -1) + 1
            ti.max_tries += ti.try_number
            self.log.debug("Expanding TIs upserted %s", ti)
            _add_and_prime_mapped_ti(ti, task, self, session=session)
            new_tis.append(ti)
        if new_tis:
            session.flush()
        return new_tis, removed_indexes

    @classmethod
    @provide_session
    def get_latest_runs(cls, *, session: Session = NEW_SESSION) -> list[DagRun]:
        """Return the latest DagRun for each DAG."""
        subquery = (
            select(cls.dag_id, func.max(cls.logical_date).label("logical_date"))
            .group_by(cls.dag_id)
            .subquery()
        )
        return list(
            session.scalars(
                select(cls).join(
                    subquery,
                    and_(cls.dag_id == subquery.c.dag_id, cls.logical_date == subquery.c.logical_date),
                )
            ).all()
        )

    @start_debug_span("dagrun.schedule_tis")
    @provide_session
    def schedule_tis(
        self,
        schedulable_tis: Iterable[TI],
        *,
        session: Session = NEW_SESSION,
        max_tis_per_query: int | None = None,
    ) -> int:
        """
        Set the given task instances in to the scheduled state.

        Each element of ``schedulable_tis`` should have its ``task`` attribute already set.

        Any EmptyOperator without ``on_execute_callback`` or ``on_success_callback`` or ``inlets`` or
        ``outlets`` is instead set straight to the success state, without execution.

        All the TIs should belong to this DagRun, but this code is in the hot-path, this is not checked -- it
        is the caller's responsibility to call this function only with TIs from a single dag run.
        """
        # Get list of TI IDs that do not need to executed, these are
        # tasks using EmptyOperator and without on_execute_callback / on_success_callback
        empty_ti_ids: list[UUID] = []
        schedulable_ti_ids: list[UUID] = []
        debug_try_number_check = self.log.isEnabledFor(logging.DEBUG)
        expected_try_number_by_ti_id: dict[UUID, tuple[int, int, str | None]] = {}
        for ti in schedulable_tis:
            if ti.state == TaskInstanceState.UP_FOR_RETRY:
                if TYPE_CHECKING:
                    assert ti.task
                ti.refresh_from_task(ti.task, dag_run=self)
            if not ti.is_schedulable:
                empty_ti_ids.append(ti.id)
            # The defer_task method will check "start_trigger_args" to see whether the operator
            # start execution from triggerer. If so, we'll also check "start_from_trigger"
            # to see whether this feature is turned on and defer this task.
            # If not, we'll add this "ti" into "schedulable_ti_ids" and later
            # execute it to run in the worker.
            elif not ti.defer_task(session=session):
                schedulable_ti_ids.append(ti.id)
                if debug_try_number_check:
                    expected_try_number_by_ti_id[ti.id] = (
                        max(1, ti.try_number),
                        ti.try_number,
                        ti.state,
                    )

        count = 0
        # Don't only check if the TI.id is in id_chunk
        # but also check if the TI.state is in the schedulable states.
        # Plus, a scheduled empty operator should not be scheduled again.
        non_null_schedulable_states = tuple(s for s in SCHEDULEABLE_STATES if s is not None)
        schedulable_state_clause = or_(
            TI.state.is_(None),
            TI.state.in_(non_null_schedulable_states),
        )
        # Allocate the first attempt; retries and clears allocate theirs when rotating the TI id.
        next_try_number = case((TI.try_number == 0, 1), else_=TI.try_number)
        if schedulable_ti_ids:
            schedulable_ti_ids_chunks = chunks(
                schedulable_ti_ids, max_tis_per_query or len(schedulable_ti_ids)
            )
            for id_chunk in schedulable_ti_ids_chunks:
                result = session.execute(
                    update(TI)
                    .where(TI.id.in_(id_chunk), schedulable_state_clause)
                    .values(
                        state=TaskInstanceState.SCHEDULED,
                        scheduled_dttm=timezone.utcnow(),
                        try_number=next_try_number,
                        # Already archived with the finished try; the new one must not inherit it.
                        retry_reason=None,
                        retry_delay_override=None,
                        retry_at=None,
                    )
                    .execution_options(synchronize_session=False)
                )
                count += getattr(result, "rowcount", 0)
                if debug_try_number_check:
                    rows = session.execute(
                        select(TI.id, TI.try_number, TI.state).where(TI.id.in_(id_chunk))
                    ).all()
                    rows_by_ti_id = {
                        ti_id: (db_try_number, db_state) for ti_id, db_try_number, db_state in rows
                    }
                    for ti_id in id_chunk:
                        expected = expected_try_number_by_ti_id.get(ti_id)
                        if expected is None:
                            continue
                        db_row = rows_by_ti_id.get(ti_id)
                        if db_row is None:
                            continue
                        expected_try_number, pre_update_try_number, pre_update_state = expected
                        db_try_number, db_state = db_row
                        if db_try_number != expected_try_number:
                            self.log.warning(
                                "schedule_tis: try_number mismatch after scheduling for ti_id=%s "
                                "dag_run=%s/%s scheduler_job_id=%s "
                                "pre_state=%s pre_try_number=%d expected_try_number=%d "
                                "db_state=%s db_try_number=%d",
                                ti_id,
                                self.dag_id,
                                self.run_id,
                                self.scheduled_by_job_id,
                                pre_update_state,
                                pre_update_try_number,
                                expected_try_number,
                                db_state,
                                db_try_number,
                            )

        # Tasks using EmptyOperator should not be executed, mark them as success
        if empty_ti_ids:
            dummy_ti_ids_chunks = chunks(empty_ti_ids, max_tis_per_query or len(empty_ti_ids))
            for id_chunk in dummy_ti_ids_chunks:
                result = session.execute(
                    update(TI)
                    .where(TI.id.in_(id_chunk), schedulable_state_clause)
                    .values(
                        state=TaskInstanceState.SUCCESS,
                        start_date=timezone.utcnow(),
                        end_date=timezone.utcnow(),
                        duration=0,
                        try_number=next_try_number,
                        retry_reason=None,
                        retry_delay_override=None,
                        retry_at=None,
                    )
                    .execution_options(
                        synchronize_session=False,
                    )
                )
                count += getattr(result, "rowcount", 0)

        set_debug_span_attributes({"airflow.dag_run.num_scheduled_tis": count})

        return count

    @provide_session
    def get_log_template(self, *, session: Session = NEW_SESSION) -> LogTemplate:
        return DagRun._get_log_template(log_template_id=self.log_template_id, session=session)

    @staticmethod
    @provide_session
    def _get_log_template(log_template_id: int | None, *, session: Session = NEW_SESSION) -> LogTemplate:
        template: LogTemplate | None
        if log_template_id is None:  # DagRun created before LogTemplate introduction.
            template = session.scalar(select(LogTemplate).order_by(LogTemplate.id).limit(1))
        else:
            template = session.get(LogTemplate, log_template_id)
        if template is None:
            raise AirflowException(
                f"No log_template entry found for ID {log_template_id!r}. "
                f"Please make sure you set up the metadatabase correctly."
            )
        return template

    @staticmethod
    def _get_partial_task_ids(dag: SerializedDAG | None) -> list[str] | None:
        return dag.task_ids if dag and dag.partial else None

    @staticmethod
    def apply_partition_date_window(
        stmt: Select,
        *,
        timetable: Timetable,
        start: datetime | None,
        end: datetime | None,
        end_exclusive: bool = False,
    ) -> Select:
        """
        Filter stmt to a partition_date window bounded by *start* and *end*.

        The lower bound is always inclusive. The upper bound is inclusive by default;
        pass ``end_exclusive=True`` when *end* is the open edge of the window, as with
        a date-only filter widened to the following local midnight.
        """
        if start is not None:
            lower = timetable.localize_partition_datetime(start)
            stmt = stmt.where(DagRun.partition_date >= lower)
        if end is not None:
            upper = timetable.localize_partition_datetime(end)
            if end_exclusive:
                stmt = stmt.where(DagRun.partition_date < upper)
            else:
                stmt = stmt.where(DagRun.partition_date <= upper)
        return stmt


class DagRunNote(Base):
    """For storage of arbitrary notes concerning the dagrun instance."""

    __tablename__ = "dag_run_note"

    user_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    dag_run_id: Mapped[int] = mapped_column(Integer, primary_key=True, nullable=False)
    content: Mapped[str | None] = mapped_column(String(1000).with_variant(Text(1000), "mysql"))
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        UtcDateTime, default=timezone.utcnow, onupdate=timezone.utcnow, nullable=False
    )

    dag_run = relationship("DagRun", back_populates="dag_run_note")

    __table_args__ = (
        PrimaryKeyConstraint("dag_run_id", name="dag_run_note_pkey"),
        ForeignKeyConstraint(
            (dag_run_id,),
            ["dag_run.id"],
            name="dag_run_note_dr_fkey",
            ondelete="CASCADE",
        ),
    )

    def __init__(self, content, user_id=None):
        self.content = content
        self.user_id = user_id

    def __repr__(self):
        prefix = f"<{self.__class__.__name__}: {self.dag_id}.{self.dagrun_id} {self.run_id}"
        if self.map_index != -1:
            prefix += f" map_index={self.map_index}"
        return prefix + ">"


_TI_CHUNK_SIZE = 500

_LOCKED_DAG_RUNS_KEY = "airflow.locked_dag_runs"


def lock_dag_runs(session: Session, run_keys: Iterable[tuple[str, str]], *, refresh: bool = False) -> None:
    """
    Lock Dag runs ``FOR UPDATE`` in ``(dag_id, run_id)`` order.

    Every path that changes task instances under their runs' locks takes the locks here, so paths over
    overlapping runs acquire them in the same order and cannot deadlock each other. Runs this function
    already locked in the current transaction are skipped, so nested callers along one path do not lock
    them again. With ``refresh``, every requested run is locked and its loaded ``DagRun`` is reloaded.
    """
    keys = set(run_keys)
    held_by, held = session.info.get(_LOCKED_DAG_RUNS_KEY, (None, frozenset()))
    transaction = session.get_nested_transaction() or session.get_transaction()
    if transaction is None or held_by is not transaction:
        held = frozenset()
    wanted = sorted(keys if refresh else keys - held)
    if not wanted:
        return
    session.execute(
        select(DagRun if refresh else DagRun.id)
        .where(tuple_(DagRun.dag_id, DagRun.run_id).in_(wanted))
        .order_by(DagRun.dag_id, DagRun.run_id)
        .with_for_update()
        .execution_options(populate_existing=refresh)
    ).all()
    # A savepoint's rollback releases the locks taken inside it, so they are recorded per savepoint.
    transaction = session.get_nested_transaction() or session.get_transaction()
    session.info[_LOCKED_DAG_RUNS_KEY] = (transaction, held | frozenset(wanted))


def clear_partition_runs(
    *,
    dag: SerializedDAG | None,
    dag_id: str,
    run_id: str | None,
    partition_key: str | None,
    partition_date_start: datetime | None,
    partition_date_end: datetime | None,
    clear_tis: bool,
    dry_run: bool,
    session: Session,
    on_run_matched: Callable[[DagRun, bool], None] | None = None,
) -> tuple[int, int]:
    """
    Reset partition_key and partition_date to None on matching Dag runs.

    Selector priority: run_id → partition_key → date-window (datetime-precision, localized
    through the timetable timezone). Runs already cleared (both fields None) are skipped unless
    clear_tis is True.

    The date-window selector requires a non-None ``dag`` to resolve the timetable timezone.
    The run_id and partition_key selectors do not use ``dag`` and accept ``None``.

    Returns (dag_runs_cleared, task_instances_cleared).

    ``on_run_matched`` is called once per matched run, before any mutation, with
    ``(run, had_partition_fields)`` where ``had_partition_fields`` is True when the run's
    partition fields are non-None at the time of the call (i.e. they will be reset).

    :meta private:
    """
    from airflow.models.taskinstance import clear_task_instances_for_runs

    stmt = select(DagRun).where(DagRun.dag_id == dag_id)
    if run_id is not None:
        stmt = stmt.where(DagRun.run_id == run_id)
    elif partition_key is not None:
        stmt = stmt.where(DagRun.partition_key == partition_key)
    else:
        if dag is None:
            raise ValueError(
                "The date-window selector requires a loaded Dag to resolve the timetable timezone; "
                "dag must not be None when partition_date_start or partition_date_end is used."
            )
        stmt = stmt.where(or_(DagRun.partition_key.is_not(None), DagRun.partition_date.is_not(None)))
        stmt = DagRun.apply_partition_date_window(
            stmt,
            timetable=dag.timetable,
            start=partition_date_start,
            end=partition_date_end,
        )
    stmt = stmt.order_by(DagRun.partition_date, DagRun.run_id)

    if clear_tis and not dry_run:
        lock_dag_runs(
            session,
            session.execute(
                stmt.with_only_columns(DagRun.dag_id, DagRun.run_id)
                .where(select(TI.id).where(TI.dag_id == DagRun.dag_id, TI.run_id == DagRun.run_id).exists())
                .order_by(None)
            ).tuples(),
        )

    dag_runs_cleared = 0
    ti_buffer_run_ids: list[str] = []
    tis_cleared_total = 0
    dry_run_matched_ids: list[str] = []

    def _flush_ti_buffer() -> int:
        if not ti_buffer_run_ids:
            return 0
        tis_by_run: dict[str, list[TI]] = defaultdict(list)
        for ti in session.scalars(
            select(TI).where(TI.dag_id == dag_id, TI.run_id.in_(ti_buffer_run_ids)).order_by(TI.run_id)
        ):
            tis_by_run[ti.run_id].append(ti)
        ti_buffer_run_ids.clear()
        flushed = 0
        batch: list[TI] = []

        def clear_batch() -> None:
            nonlocal flushed
            clear_task_instances_for_runs(
                list(batch),
                session=session,
                whole_task_keys={(ti.dag_id, ti.run_id, ti.task_id) for ti in batch},
            )
            flushed += len(batch)
            batch.clear()

        for run_tis in tis_by_run.values():
            batch.extend(run_tis)
            if len(batch) >= _TI_CHUNK_SIZE:
                clear_batch()
        if batch:
            clear_batch()
        return flushed

    for run in session.scalars(stmt).yield_per(100):
        fields_already_cleared = run.partition_key is None and run.partition_date is None
        if on_run_matched is not None:
            on_run_matched(run, not fields_already_cleared)
        if fields_already_cleared and not clear_tis:
            continue
        if not fields_already_cleared:
            if not dry_run:
                run.partition_key = None
                run.partition_date = None
            dag_runs_cleared += 1
        if clear_tis:
            if dry_run:
                dry_run_matched_ids.append(run.run_id)
            else:
                ti_buffer_run_ids.append(run.run_id)
                if len(ti_buffer_run_ids) >= _TI_CHUNK_SIZE:
                    tis_cleared_total += _flush_ti_buffer()

    if clear_tis and not dry_run:
        tis_cleared_total += _flush_ti_buffer()

    if dry_run and clear_tis:
        if dry_run_matched_ids:
            for i in range(0, len(dry_run_matched_ids), _TI_CHUNK_SIZE):
                chunk = dry_run_matched_ids[i : i + _TI_CHUNK_SIZE]
                tis_cleared_total += (
                    session.scalar(
                        select(func.count())
                        .select_from(TI)
                        .where(
                            TI.dag_id == dag_id,
                            TI.run_id.in_(chunk),
                        )
                    )
                    or 0
                )

    return dag_runs_cleared, tis_cleared_total


def get_or_create_dagrun(
    *,
    dag: SerializedDAG,
    run_id: str,
    logical_date: datetime | None,
    data_interval: tuple[datetime, datetime] | None,
    run_after: datetime,
    conf: dict | None,
    triggered_by: DagRunTriggeredByType,
    triggering_user_name: str | None,
    start_date: datetime,
    session: Session,
) -> DagRun:
    """
    Create a DAG run, replacing an existing instance if needed to prevent collisions.

    This function is only meant to be used by :meth:`DAG.test` and ``airflow tasks test``
    as a helper function.

    :param dag: DAG to be used to find run.
    :param conf: Configuration to pass to newly created run.
    :param start_date: Start date of new run.
    :param logical_date: Logical date for finding an existing run to replace. ``None`` skips
        the lookup, since NULL dates cannot violate the ``(dag_id, logical_date)`` unique key.
    :param run_id: Run ID for the new DAG run.
    :param triggered_by: the entity which triggers the dag_run
    :param triggering_user_name: the user name who triggers the dag_run

    :return: The newly created DAG run.
    """
    # ``== None`` compiles to ``IS NULL``, which would match an unrelated dateless run.
    if logical_date is not None:
        dr = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag.dag_id, DagRun.logical_date == logical_date)
        )
        if dr:
            session.delete(dr)
            session.flush()
    dr = dag.create_dagrun(
        run_id=run_id,
        logical_date=logical_date,
        data_interval=data_interval,
        run_after=run_after,
        conf=conf,
        run_type=DagRunType.MANUAL,
        state=DagRunState.RUNNING,
        triggered_by=triggered_by,
        triggering_user_name=triggering_user_name,
        start_date=start_date or timezone.utcnow(),
        session=session,
    )
    log.info("Created dag run.", dagrun=dr)
    return dr

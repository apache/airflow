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
"""
Internal classes for management of dag backfills.

:meta private:
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa
import structlog
from sqlalchemy import (
    Boolean,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
    case,
    delete,
    func,
    select,
    text,
)
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import Mapped, mapped_column, relationship, validates

from airflow._shared.timezones import timezone
from airflow.exceptions import AirflowException, DagNotFound, DagRunTypeNotAllowed
from airflow.models.base import Base, StringID
from airflow.utils.db import get_dialect_name
from airflow.utils.helpers import chunks
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.sqlalchemy import (
    UtcDateTime,
    is_lock_not_available_error,
    with_row_locks,
)
from airflow.utils.state import DagRunState, State
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement

    from airflow.models.dagrun import DagRun
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.timetables.base import DagRunInfo

log = structlog.get_logger(__name__)


class AlreadyRunningBackfill(AirflowException):
    """
    Raised when attempting to create backfill and one already active.

    :meta private:
    """


class DagNonPeriodicScheduleException(AirflowException):
    """
    Raised when attempting to backfill a Dag whose schedule is fundamentally incompatible with backfills.

    This covers the following timetable types:
    - NullTimetable
    - OnceTimetable
    - ContinuousTimetable
    - AssetTriggeredTimetable
    - PartitionedAssetTimetable

    :meta private:
    """


class InvalidBackfillDirection(AirflowException):
    """
    Raised when backfill is attempted in reverse order with tasks that depend on past runs.

    :meta private:
    """


class InvalidReprocessBehavior(AirflowException):
    """
    Raised when a backfill cannot be completed because the reprocess behavior is not valid.

    :meta private:
    """


class InvalidBackfillDate(AirflowException):
    """
    Raised when a backfill is requested for future date.

    :meta private:
    """


class InvalidBackfillDateRange(AirflowException):
    """
    Raised when from_date is after to_date in a backfill request.

    :meta private:
    """


class InvalidBackfillConf(AirflowException):
    """
    Raised when the provided ``dag_run_conf`` fails validation against the DAG's params.

    :meta private:
    """


class NoBackfillRunsToCreate(ValueError):
    """
    Raised when a backfill request yields no Dag runs for the given date range.

    This happens when the from/to date range falls entirely outside the Dag's
    scheduled intervals (e.g. the range predates the first partition boundary).

    :meta private:
    """


class UnknownActiveBackfills(AirflowException):
    """
    Raised when the quantity of active backfills cannot be determined.

    :meta private:
    """

    def __init__(self, dag_id: str):
        super().__init__(f"Unable to determine the number of active backfills for DAG {dag_id}")


class ReprocessBehavior(StrEnum):
    """
    Internal enum for setting reprocess behavior in a backfill.

    :meta private:
    """

    FAILED = "failed"
    COMPLETED = "completed"
    NONE = "none"


class Backfill(Base):
    """Model representing a backfill job."""

    __tablename__ = "backfill"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    dag_id: Mapped[str] = mapped_column(StringID(), nullable=False)
    from_date: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False)
    to_date: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False)
    dag_run_conf: Mapped[dict] = mapped_column(sa.JSON(), nullable=False, default={})
    is_paused: Mapped[bool | None] = mapped_column(Boolean, default=False, nullable=True)
    """
    Controls whether new dag runs will be created for this backfill.

    Does not pause existing dag runs.
    """
    reprocess_behavior: Mapped[str] = mapped_column(
        StringID(), nullable=False, default=ReprocessBehavior.NONE
    )
    max_active_runs: Mapped[int] = mapped_column(Integer, default=10, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        UtcDateTime, default=timezone.utcnow, onupdate=timezone.utcnow, nullable=False
    )
    triggering_user_name: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
    )  # The user that triggered the Backfill, if applicable

    __table_args__ = (Index("idx_backfill_dag_id_completed_at", dag_id, completed_at),)

    backfill_dag_run_associations = relationship("BackfillDagRun", back_populates="backfill")

    dag_model = relationship(
        "DagModel",
        primaryjoin="DagModel.dag_id == Backfill.dag_id",
        viewonly=True,
        foreign_keys=[dag_id],
    )

    def __repr__(self):
        return f"Backfill({self.dag_id=}, {self.from_date=}, {self.to_date=})"

    @hybrid_property
    def duration(self) -> float | None:
        if self.completed_at and self.created_at:
            return (self.completed_at - self.created_at).total_seconds()
        return None

    @duration.expression  # type: ignore[no-redef]
    def duration(cls: type[Backfill]) -> ColumnElement[Any]:
        @provide_session
        def _get_dialect(*, session: Session = NEW_SESSION) -> str | None:
            return get_dialect_name(session=session)

        dialect_name = _get_dialect()

        duration_expr: Any
        if dialect_name == "mysql":
            duration_expr = func.timestampdiff(text("SECOND"), cls.created_at, cls.completed_at)
        elif dialect_name == "sqlite":
            duration_expr = (func.julianday(cls.completed_at) - func.julianday(cls.created_at)) * 86400
        else:
            duration_expr = func.extract("epoch", cls.completed_at - cls.created_at)

        when_condition = (
            cls.completed_at.isnot(None) & cls.created_at.isnot(None),
            duration_expr,
        )

        return case(when_condition, else_=None)


class BackfillDagRunExceptionReason(StrEnum):
    """
    Enum for storing reasons why Dag run not created.

    :meta private:
    """

    IN_FLIGHT = "in flight"
    ALREADY_EXISTS = "already exists"
    UNKNOWN = "unknown"


class BackfillDagRun(Base):
    """Mapping table between backfill run and Dag run."""

    __tablename__ = "backfill_dag_run"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    backfill_id: Mapped[int] = mapped_column(Integer, nullable=False)
    dag_run_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    exception_reason: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    logical_date: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    partition_key: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    sort_ordinal: Mapped[int] = mapped_column(Integer, nullable=False)

    backfill = relationship("Backfill", back_populates="backfill_dag_run_associations")
    dag_run = relationship("DagRun")

    def __repr__(self):
        return f"BackfillDagRun(id={self.id}, backfill_id={self.backfill_id}, logical_date='{self.logical_date}')"

    __table_args__ = (
        UniqueConstraint("backfill_id", "dag_run_id", name="ix_bdr_backfill_id_dag_run_id"),
        ForeignKeyConstraint(
            [backfill_id],
            ["backfill.id"],
            name="bdr_backfill_fkey",
            ondelete="cascade",
        ),
        ForeignKeyConstraint(
            [dag_run_id],
            ["dag_run.id"],
            name="bdr_dag_run_fkey",
            ondelete="set null",
        ),
    )

    @validates("sort_ordinal")
    def validate_sort_ordinal(self, key: str, val: int) -> int:
        if val < 1:
            raise ValueError("sort_ordinal must be >= 1")
        return val


def _get_latest_dag_run_row_query(*, dag_id: str, info: DagRunInfo):
    from airflow.models import DagRun

    stmt = select(DagRun).where(DagRun.dag_id == dag_id)
    if info.partition_date is not None:
        # Filter the runs whose partition_date matches (the UTC instant of the partition
        # tick), not the partition_key string. partition_date is the canonical, format-
        # independent identity of a partition: a scheduled run and a backfill run for the
        # same tick always agree on it, even if partition_key is later formatted differently
        # (e.g. relabelled in the timetable timezone). Filtering by the string would let a
        # backfill create duplicate runs whenever the key format changed.
        stmt = stmt.where(DagRun.partition_date == info.partition_date)
    if info.logical_date is not None:
        stmt = stmt.where(DagRun.logical_date == info.logical_date)
    # Unfinished runs sort first: a partition can have several runs, and any queued or
    # running one must be found whatever its timestamps (a requeued run has no start_date).
    stmt = stmt.order_by(
        DagRun.state.in_(State.unfinished_dr_states).desc(),
        DagRun.start_date.is_(None),
        DagRun.start_date.desc(),
    )
    return stmt.limit(1)


def _get_dag_run_no_create_reason(state: str | None, reprocess_behavior: ReprocessBehavior) -> str | None:
    non_create_reason = None
    if state not in (DagRunState.SUCCESS, DagRunState.FAILED):
        non_create_reason = BackfillDagRunExceptionReason.IN_FLIGHT
    elif reprocess_behavior is ReprocessBehavior.NONE:
        non_create_reason = BackfillDagRunExceptionReason.ALREADY_EXISTS
    elif reprocess_behavior is ReprocessBehavior.FAILED:
        if state != DagRunState.FAILED:
            non_create_reason = BackfillDagRunExceptionReason.ALREADY_EXISTS
    return non_create_reason


def _validate_backfill_params(
    dag: SerializedDAG,
    reverse: bool,
    from_date: datetime,
    to_date: datetime,
    reprocess_behavior: ReprocessBehavior | None,
    dag_run_conf: dict | None = None,
) -> None:

    if from_date > to_date:
        raise InvalidBackfillDateRange(
            f"from_date ({from_date.isoformat()}) must not be after to_date ({to_date.isoformat()})."
        )

    current_time = timezone.utcnow()
    if from_date >= current_time and to_date >= current_time:
        raise InvalidBackfillDate("Backfill cannot be executed for future dates.")

    depends_on_past = any(x.depends_on_past for x in dag.tasks)
    if depends_on_past:
        if reverse is True:
            raise InvalidBackfillDirection(
                "Backfill cannot be run in reverse when the Dag has tasks where depends_on_past=True."
            )
        if reprocess_behavior in (None, ReprocessBehavior.NONE):
            raise InvalidReprocessBehavior(
                "Dag has tasks for which depends_on_past=True. "
                "You must set reprocess behavior to reprocess completed or reprocess failed."
            )
    try:
        dag.params.deep_merge(dag_run_conf).validate()
    except ValueError as e:
        raise InvalidBackfillConf(str(e)) from e


_RUN_BATCH_SIZE = 500


def _iter_no_create_reasons(
    dag_id: str,
    infos: list[DagRunInfo],
    reprocess_behavior: ReprocessBehavior,
    *,
    session: Session,
) -> Iterable[tuple[DagRunInfo, str | None]]:
    from airflow.models.dagrun import DagRun

    for batch in chunks(infos, _RUN_BATCH_SIZE):
        dates: list[datetime | None]
        if all(i.logical_date is not None and i.partition_date is None for i in batch):
            column = DagRun.logical_date
            dates = [i.logical_date for i in batch]
        elif all(i.partition_date is not None and i.logical_date is None for i in batch):
            column = DagRun.partition_date
            dates = [i.partition_date for i in batch]
        else:
            column = None
            dates = [None] * len(batch)

        # A partition can have several Dag runs; their order only matters if their reasons differ.
        reasons: dict[datetime, set[str | None]] = defaultdict(set)
        if column is not None:
            stmt = (
                select(column.label("tick"), DagRun.state)
                .where(DagRun.dag_id == dag_id, column.in_(dates))
                .distinct()
            )
            for row in session.execute(stmt):
                reasons[row.tick].add(_get_dag_run_no_create_reason(row.state, reprocess_behavior))
            # Bind first to reject naive dates, then normalize folds to match UTC result keys.
            dates = [timezone.convert_to_utc(tick) for tick in dates]
        decisions = []
        for info, tick in zip(batch, dates, strict=True):
            if tick is None or ((choices := reasons.get(tick)) and len(choices) > 1):
                dr = session.scalar(_get_latest_dag_run_row_query(dag_id=dag_id, info=info))
                decisions.append(
                    (info, _get_dag_run_no_create_reason(dr.state, reprocess_behavior) if dr else None)
                )
            elif choices:
                decisions.append((info, next(iter(choices))))
            else:
                decisions.append((info, None))
        yield from decisions


def _add_skipped_backfill_dag_run(
    *, backfill_id: int, info: DagRunInfo, reason: str, sort_ordinal: int, session: Session
) -> None:
    session.add(
        BackfillDagRun(
            backfill_id=backfill_id,
            dag_run_id=None,
            logical_date=info.logical_date,
            partition_key=info.partition_key,
            exception_reason=reason,
            sort_ordinal=sort_ordinal,
        )
    )


def _record_skips_and_iter_candidates(
    backfill: Backfill, infos: list[DagRunInfo], *, session: Session
) -> Iterable[tuple[int, DagRunInfo]]:
    """Record batch skip decisions and yield candidates for the per-run creation checks."""
    if backfill.reprocess_behavior != ReprocessBehavior.NONE:
        yield from enumerate(infos, start=1)
        return

    skip_counts: Counter[str] = Counter()
    decisions = _iter_no_create_reasons(backfill.dag_id, infos, ReprocessBehavior.NONE, session=session)
    for ordinal, (info, reason) in enumerate(decisions, start=1):
        if reason is None:
            yield ordinal, info
        else:
            _add_skipped_backfill_dag_run(
                backfill_id=backfill.id, info=info, reason=reason, sort_ordinal=ordinal, session=session
            )
            skip_counts[reason] += 1
    if skip_counts:
        log.info(
            "Skipped backfill Dag runs from batch history.",
            dag_id=backfill.dag_id,
            backfill_id=backfill.id,
            skip_reasons=dict(skip_counts),
        )


def _do_dry_run(
    *,
    dag_id: str,
    from_date: datetime,
    to_date: datetime,
    reverse: bool,
    reprocess_behavior: ReprocessBehavior,
    session: Session,
    dag_run_conf: dict | None = None,
) -> Iterable[DagRunInfo]:
    from airflow.models.serialized_dag import SerializedDagModel

    serdag = session.scalar(SerializedDagModel.latest_item_select_object(dag_id))
    if not serdag:
        raise DagNotFound(f"Could not find Dag {dag_id}")
    dag = serdag.dag

    if not dag.timetable.periodic:
        raise DagNonPeriodicScheduleException(
            f"{dag_id} has a non-periodic schedule that does not support backfills"
        )
    if dag.allowed_run_types is not None and DagRunType.BACKFILL_JOB not in dag.allowed_run_types:
        raise DagRunTypeNotAllowed(f"Dag with dag_id: '{dag_id}' does not allow backfill runs")

    _validate_backfill_params(
        dag,
        reverse,
        from_date,
        to_date,
        reprocess_behavior,
        dag_run_conf,
    )
    dagrun_info_list = _get_info_list(
        dag=dag,
        from_date=from_date,
        to_date=to_date,
        reverse=reverse,
    )

    for info, reason in _iter_no_create_reasons(
        dag_id, dagrun_info_list, reprocess_behavior, session=session
    ):
        if reason is None:
            yield info


def _create_backfill_dag_run_non_partitioned(
    *,
    dag: SerializedDAG,
    info: DagRunInfo,
    reprocess_behavior: ReprocessBehavior,
    backfill_id: int,
    dag_run_conf: dict | None,
    backfill_sort_ordinal: int,
    triggering_user_name: str | None,
    run_on_latest_version: bool,
    session: Session,
) -> None:
    from airflow.models.dagrun import DagRun

    with session.begin_nested() as nested:
        dr = session.scalar(_get_latest_dag_run_row_query(dag_id=dag.dag_id, info=info))
        if dr:
            non_create_reason = _get_dag_run_no_create_reason(dr.state, reprocess_behavior)
            if non_create_reason:
                _add_skipped_backfill_dag_run(
                    backfill_id=backfill_id,
                    info=info,
                    reason=non_create_reason,
                    sort_ordinal=backfill_sort_ordinal,
                    session=session,
                )
                return
            lock = session.execute(
                with_row_locks(
                    query=select(DagRun).where(
                        DagRun.logical_date == info.logical_date,
                        DagRun.dag_id == dag.dag_id,
                    ),
                    session=session,
                    skip_locked=True,
                )
            )
            if lock:
                _handle_clear_run(
                    session=session,
                    dag=dag,
                    dr=dr,
                    info=info,
                    backfill_id=backfill_id,
                    sort_ordinal=backfill_sort_ordinal,
                    run_on_latest=run_on_latest_version,
                    dag_run_conf=dag_run_conf,
                )
            else:
                _add_skipped_backfill_dag_run(
                    backfill_id=backfill_id,
                    info=info,
                    reason=BackfillDagRunExceptionReason.IN_FLIGHT,
                    sort_ordinal=backfill_sort_ordinal,
                    session=session,
                )
            return

        try:
            dr = dag.create_dagrun(
                run_id=DagRun.generate_run_id(
                    run_type=DagRunType.BACKFILL_JOB, logical_date=info.logical_date, run_after=info.run_after
                ),
                logical_date=info.logical_date,
                partition_key=info.partition_key,
                data_interval=info.data_interval if info.logical_date else None,
                run_after=info.run_after,
                conf=dag_run_conf,
                run_type=DagRunType.BACKFILL_JOB,
                triggered_by=DagRunTriggeredByType.BACKFILL,
                triggering_user_name=triggering_user_name,
                state=DagRunState.QUEUED,
                start_date=timezone.utcnow(),
                backfill_id=backfill_id,
                session=session,
            )
            session.add(
                BackfillDagRun(
                    backfill_id=backfill_id,
                    dag_run_id=dr.id,
                    sort_ordinal=backfill_sort_ordinal,
                    logical_date=info.logical_date,
                    partition_key=info.partition_key,
                )
            )
        except IntegrityError:
            log.info(
                "Backfill Dag run already exists; skipping.",
                dag_id=dag.dag_id,
                backfill_id=backfill_id,
                logical_date=info.logical_date,
            )
            nested.rollback()

            _add_skipped_backfill_dag_run(
                backfill_id=backfill_id,
                info=info,
                reason=BackfillDagRunExceptionReason.IN_FLIGHT,
                sort_ordinal=backfill_sort_ordinal,
                session=session,
            )


def _create_backfill_dag_run_partitioned(
    *,
    dag: SerializedDAG,
    info: DagRunInfo,
    reprocess_behavior: ReprocessBehavior,
    backfill_id: int,
    dag_run_conf: dict | None,
    backfill_sort_ordinal: int,
    triggering_user_name: str | None,
    session: Session,
) -> None:
    stmt = _get_latest_dag_run_row_query(dag_id=dag.dag_id, info=info)
    dr = session.scalar(stmt)
    if dr:
        non_create_reason = _get_dag_run_no_create_reason(dr.state, reprocess_behavior)
        if non_create_reason:
            _add_skipped_backfill_dag_run(
                backfill_id=backfill_id,
                info=info,
                reason=non_create_reason,
                sort_ordinal=backfill_sort_ordinal,
                session=session,
            )
            log.warning(
                "Skipping dag run creation.", non_create_reason=non_create_reason, backfill_id=backfill_id
            )
            return

    # reprocess_behavior allows a retry: create a new run alongside the existing
    # one rather than clearing it. The prior run is kept as a historical record;
    # _get_latest_dag_run_row_query returns unfinished runs first, then the newest
    # by start_date, so the new backfill run becomes the active one going forward.
    dr = dag.create_dagrun(
        run_id=dag.timetable.generate_run_id(
            run_type=DagRunType.BACKFILL_JOB,
            data_interval=info.data_interval,
            partition_key=info.partition_key,
            run_after=info.run_after,
        ),
        logical_date=info.logical_date,
        partition_key=info.partition_key,
        partition_date=info.partition_date,
        data_interval=info.data_interval if info.logical_date else None,
        run_after=info.run_after,
        conf=dag_run_conf,
        run_type=DagRunType.BACKFILL_JOB,
        triggered_by=DagRunTriggeredByType.BACKFILL,
        triggering_user_name=triggering_user_name,
        state=DagRunState.QUEUED,
        start_date=timezone.utcnow(),
        backfill_id=backfill_id,
        session=session,
    )
    session.add(
        BackfillDagRun(
            backfill_id=backfill_id,
            dag_run_id=dr.id,
            sort_ordinal=backfill_sort_ordinal,
            logical_date=info.logical_date,
            partition_key=info.partition_key,
        )
    )


def _get_info_list(
    *,
    from_date: datetime,
    to_date: datetime,
    reverse: bool,
    dag: SerializedDAG,
) -> list[DagRunInfo]:
    infos = dag.iter_dagrun_infos_between(from_date, to_date)
    if not dag.timetable.partitioned:
        now = timezone.utcnow()
        dagrun_info_list = [x for x in infos if x.data_interval and x.data_interval.end < now]
    else:
        dagrun_info_list = list(infos)
    if reverse:
        dagrun_info_list = list(reversed(dagrun_info_list))
    return dagrun_info_list


def _handle_clear_run(
    *,
    session: Session,
    dag: SerializedDAG,
    dr: DagRun,
    info: DagRunInfo,
    backfill_id: int,
    sort_ordinal: int,
    run_on_latest: bool = False,
    dag_run_conf: dict | None = None,
) -> None:
    """Update backfill metadata on the existing Dag run, then clear it."""
    from sqlalchemy.sql import update

    from airflow.models import DagRun
    from airflow.utils.state import DagRunState
    from airflow.utils.types import DagRunType

    # Update backfill_id, run_type, and optionally conf in DagRun table before clearing, so the
    # task_instance_mutation_hook that the clear re-runs sees the backfill's run_type and conf.
    stmt = (
        update(DagRun)
        .where(DagRun.logical_date == info.logical_date, DagRun.dag_id == dag.dag_id)
        .values(
            backfill_id=backfill_id,
            run_type=DagRunType.BACKFILL_JOB,
            triggered_by=DagRunTriggeredByType.BACKFILL,
        )
    )
    if dag_run_conf is not None:
        stmt = stmt.values(conf=dag_run_conf)
    session.execute(stmt)
    dag.clear(
        run_id=dr.run_id,
        dag_run_state=DagRunState.QUEUED,
        session=session,
        dry_run=False,
        run_on_latest_version=run_on_latest,
    )
    session.add(
        BackfillDagRun(
            backfill_id=backfill_id,
            dag_run_id=dr.id,
            logical_date=info.logical_date,
            partition_key=info.partition_key,
            sort_ordinal=sort_ordinal,
        )
    )


def _create_backfill(
    *,
    dag_id: str,
    from_date: datetime,
    to_date: datetime,
    max_active_runs: int,
    reverse: bool,
    dag_run_conf: dict | None,
    triggering_user_name: str | None,
    reprocess_behavior: ReprocessBehavior | None = None,
    run_on_latest_version: bool = False,
    drain_dag: bool = False,
) -> Backfill:
    from airflow.models import DagModel
    from airflow.models.serialized_dag import SerializedDagModel

    with create_session() as session:
        serdag = session.scalar(SerializedDagModel.latest_item_select_object(dag_id))
        if not serdag:
            raise DagNotFound(f"Could not find dag {dag_id}")

        dag_model = session.scalar(select(DagModel).where(DagModel.dag_id == dag_id).limit(1))
        if dag_model:
            if (
                dag_model.allowed_run_types is not None
                and DagRunType.BACKFILL_JOB not in dag_model.allowed_run_types
            ):
                raise DagRunTypeNotAllowed(f"Dag with dag_id: '{dag_id}' does not allow backfill runs")

        dag = serdag.dag
        if not dag.timetable.periodic:
            raise DagNonPeriodicScheduleException(
                f"{dag_id} has a non-periodic schedule that does not support backfills"
            )

        num_active = session.scalar(
            select(func.count()).where(
                Backfill.dag_id == dag_id,
                Backfill.completed_at.is_(None),
            )
        )
        if num_active is None:
            raise UnknownActiveBackfills(dag_id)
        if num_active > 0:
            raise AlreadyRunningBackfill(
                f"Another backfill is running for Dag {dag_id}. "
                f"There can be only one running backfill per Dag."
            )

        _validate_backfill_params(
            dag,
            reverse,
            from_date,
            to_date,
            reprocess_behavior,
            dag_run_conf,
        )

        dagrun_info_list = _get_info_list(
            from_date=from_date,
            to_date=to_date,
            reverse=reverse,
            dag=dag,
        )
        if not dagrun_info_list:
            raise NoBackfillRunsToCreate(
                f"No runs to create for Dag {dag_id} in the range [{from_date}, {to_date}]"
            )

        backfill = Backfill(
            dag_id=dag_id,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=max_active_runs,
            dag_run_conf=dag_run_conf,
            reprocess_behavior=reprocess_behavior,
            dag_model=dag,
            triggering_user_name=triggering_user_name,
        )
        session.add(backfill)
        # Commit immediately so the backfill is visible to concurrent requests
        # checking num_active backfills, preventing duplicate active backfills
        # for the same dag.
        session.commit()

        session.scalars(select(DagModel).where(DagModel.dag_id == dag_id)).one()

        first_info = dagrun_info_list[0]
        try:
            if first_info.partition_key:
                _create_runs_partitioned(
                    backfill=backfill,
                    dag=dag,
                    dagrun_info_list=dagrun_info_list,
                    session=session,
                )
            else:
                _create_runs_non_partitioned(
                    backfill=backfill,
                    dag=dag,
                    dagrun_info_list=dagrun_info_list,
                    run_on_latest_version=run_on_latest_version,
                    session=session,
                )
            if drain_dag:
                DagModel.start_drain(dag_id, session=session)
        except OperationalError as e:
            if is_lock_not_available_error(e):
                # Lock error: clean up the orphan so the user can retry. The
                # helper is best-effort; if it fails the original error still
                # surfaces and the route returns 503.
                _cleanup_partial_backfill(backfill, session)
            raise
    return backfill


def _cleanup_partial_backfill(backfill: Backfill, session: Session) -> None:
    """Best-effort removal of a partially-created backfill after a lock error."""
    from airflow.models.dagrun import DagRun

    try:
        session.rollback()
        session.execute(delete(BackfillDagRun).where(BackfillDagRun.backfill_id == backfill.id))
        session.execute(delete(DagRun).where(DagRun.backfill_id == backfill.id))
        session.delete(backfill)
        session.commit()
    except Exception:
        session.rollback()


def _create_runs_partitioned(
    *,
    backfill: Backfill,
    dag: SerializedDAG,
    dagrun_info_list: list[DagRunInfo],
    session: Session,
) -> None:
    for info in dagrun_info_list:
        if not info.partition_key:
            raise RuntimeError("Expected all Dag run infos to have partition key and no logical date.")
    for backfill_sort_ordinal, info in _record_skips_and_iter_candidates(
        backfill, dagrun_info_list, session=session
    ):
        _create_backfill_dag_run_partitioned(
            dag=dag,
            info=info,
            backfill_id=backfill.id,
            dag_run_conf=backfill.dag_run_conf,
            reprocess_behavior=ReprocessBehavior(backfill.reprocess_behavior),
            backfill_sort_ordinal=backfill_sort_ordinal,
            triggering_user_name=backfill.triggering_user_name,
            session=session,
        )
        log.info(
            "Created backfill Dag run.",
            dag_id=dag.dag_id,
            backfill_id=backfill.id,
            logical_date=info.logical_date,
        )


def _create_runs_non_partitioned(
    *,
    backfill: Backfill,
    dag: SerializedDAG,
    dagrun_info_list: list[DagRunInfo],
    run_on_latest_version: bool,
    session: Session,
) -> None:
    for info in dagrun_info_list:
        if info.partition_key or not info.logical_date:
            raise RuntimeError("Expected all Dag run infos to have logical date and no partition key.")

    for backfill_sort_ordinal, info in _record_skips_and_iter_candidates(
        backfill, dagrun_info_list, session=session
    ):
        _create_backfill_dag_run_non_partitioned(
            dag=dag,
            info=info,
            backfill_id=backfill.id,
            dag_run_conf=backfill.dag_run_conf,
            reprocess_behavior=ReprocessBehavior(backfill.reprocess_behavior),
            backfill_sort_ordinal=backfill_sort_ordinal,
            triggering_user_name=backfill.triggering_user_name,
            run_on_latest_version=run_on_latest_version,
            session=session,
        )
        log.info(
            "Created backfill Dag run.",
            dag_id=dag.dag_id,
            backfill_id=backfill.id,
            logical_date=info.logical_date,
        )

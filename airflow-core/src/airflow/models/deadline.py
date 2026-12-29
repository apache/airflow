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

import logging
import warnings
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from inspect import signature
from typing import TYPE_CHECKING, Any, Protocol, cast
from uuid import UUID

import uuid6
from sqlalchemy import Boolean, ForeignKey, Index, Integer, String, Uuid, and_, false, func, select, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from airflow._shared.observability.metrics import stats
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.exceptions import RemovedInAirflow4Warning
from airflow.executors.workloads.callback import DEADLINE_CONTEXT_KEY
from airflow.models.base import Base
from airflow.models.callback import (
    Callback,
    ExecutorCallback,
    TriggererCallback,
)
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import provide_session
from airflow.utils.sqlalchemy import (
    PROHIBIT_COMMIT_ERROR_MESSAGE,
    UtcDateTime,
    get_dialect_name,
    with_row_locks,
)
from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql import ColumnElement

    from airflow.models.callback import CallbackDefinitionProtocol
    from airflow.models.deadline_alert import DeadlineAlert
    from airflow.models.serialized_dag import SerializedDagModel


logger = logging.getLogger(__name__)

CALLBACK_METRICS_PREFIX = "deadline_alerts"

# Must be in sync with the identically named constants in airflow.sdk.definitions.deadline
EVALUATION_TIMING_FIELD = "evaluation_timing"
DAGRUN_CREATED_TIMING = "DAGRUN_CREATED"
DAGRUN_QUEUED_TIMING = "DAGRUN_QUEUED"
DAGRUN_EXECUTION_STARTED_TIMING = "DAGRUN_EXECUTION_STARTED"


class DeadlineDagRunProtocol(Protocol):
    """The Dag run interface deadline references are evaluated against."""

    dag_id: str
    logical_date: datetime | None
    queued_at: datetime | None
    start_date: datetime | None


def _is_static_mapper(mapper: Any) -> bool:
    """Return True if a mapper produces static/repeating keys rather than preserving upstream time keys."""
    from airflow.partition_mappers.allowed_key import AllowedKeyMapper
    from airflow.partition_mappers.base import RollupMapper
    from airflow.partition_mappers.chain import ChainMapper
    from airflow.partition_mappers.fixed_key import FixedKeyMapper
    from airflow.partition_mappers.product import ProductMapper

    if isinstance(mapper, (FixedKeyMapper, AllowedKeyMapper)):
        return True
    if isinstance(mapper, ProductMapper):
        return all(_is_static_mapper(child) for child in mapper.mappers)
    if isinstance(mapper, RollupMapper):
        return _is_static_mapper(mapper.upstream_mapper)
    if isinstance(mapper, ChainMapper):
        return any(_is_static_mapper(child) for child in mapper.mappers)
    return False


def _extract_static_mapper_keys(mapper: Any) -> list[str]:
    """Return statically declared downstream partition keys for mappers without upstream schedules."""
    from airflow.partition_mappers.allowed_key import AllowedKeyMapper
    from airflow.partition_mappers.base import RollupMapper
    from airflow.partition_mappers.chain import ChainMapper
    from airflow.partition_mappers.fixed_key import FixedKeyMapper

    if isinstance(mapper, FixedKeyMapper):
        return [mapper.downstream_key]
    if isinstance(mapper, AllowedKeyMapper):
        return list(mapper.allowed_keys)
    if isinstance(mapper, RollupMapper):
        return _extract_static_mapper_keys(mapper.upstream_mapper)
    if isinstance(mapper, ChainMapper):
        keys: list[str | None] = []
        for child in mapper.mappers:
            keys = list(_apply_partition_mapper(child, keys))
        return [k for k in keys if k is not None]
    return []


def _apply_partition_mapper(mapper: Any, upstream_keys: Sequence[str | None]) -> list[str]:
    """Map resolved upstream partition keys through a PartitionMapper."""
    concrete_keys = [k for k in upstream_keys if k is not None]
    if not concrete_keys:
        return _extract_static_mapper_keys(mapper)

    results: list[str] = []
    seen: set[str] = set()
    for up_key in concrete_keys:
        try:
            mapped = mapper.to_downstream(up_key)
        except Exception:
            # Mappers can be user code, and this runs in the scheduler loop and when an event is registered.
            logger.debug(
                "Could not map upstream partition key %r using %s",
                up_key,
                type(mapper).__name__,
                exc_info=True,
            )
            continue
        mapped_items = [mapped] if isinstance(mapped, str) else list(mapped)
        for item in mapped_items:
            if isinstance(item, str) and item not in seen:
                seen.add(item)
                results.append(item)
    return results


def _get_evaluation_kwargs(reference: Any, evaluator: Any, kwargs: dict[str, Any]) -> dict[str, Any]:
    """Return the evaluation arguments accepted by a deadline reference."""
    required_kwargs: set[str] | None = getattr(reference, "required_kwargs", None)
    if required_kwargs is not None:
        warnings.warn(
            "required_kwargs is deprecated. Declare the keyword-only parameters your "
            "_evaluate_with() implementation needs instead.",
            RemovedInAirflow4Warning,
            stacklevel=3,
        )
        kwargs = {key: value for key, value in kwargs.items() if key in required_kwargs}
        if missing_kwargs := required_kwargs - kwargs.keys():
            raise ValueError(
                f"{reference.__class__.__name__} is missing required parameters: {', '.join(missing_kwargs)}"
            )
        return kwargs

    parameters = signature(evaluator).parameters
    if any(param.kind is param.VAR_KEYWORD for param in parameters.values()):
        return kwargs

    return {key: value for key, value in kwargs.items() if key in parameters}


class classproperty:
    """
    Decorator that converts a method with a single cls argument into a property.

    Mypy won't let us use both @property and @classmethod together, this is a workaround
    to combine the two.

    Usage:

    class Circle:
        def __init__(self, radius):
            self.radius = radius

        @classproperty
        def pi(cls):
            return 3.14159

    print(Circle.pi)  # Outputs: 3.14159
    """

    def __init__(self, method):
        self.method = method

    def __get__(self, instance, cls=None):
        return self.method(cls)


class Deadline(Base):
    """A Deadline is a 'need-by' date which triggers a callback if the provided time has passed."""

    __tablename__ = "deadline"

    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid6.uuid7)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False, default=timezone.utcnow)
    last_updated_at: Mapped[datetime] = mapped_column(
        UtcDateTime, nullable=False, default=timezone.utcnow, onupdate=timezone.utcnow
    )

    # If the Deadline Alert is for a DAG, store the DAG run ID from the dag_run.
    dagrun_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("dag_run.id", ondelete="CASCADE"), nullable=True
    )
    dagrun = relationship("DagRun", back_populates="deadlines")

    # If the Deadline Alert is for an Asset, store the asset ID and optional partition key.
    asset_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("asset.id", ondelete="CASCADE"), nullable=True
    )
    asset = relationship("AssetModel")
    partition_key: Mapped[str | None] = mapped_column(String(250), nullable=True)

    # The time after which the Deadline has passed and the callback should be triggered.
    deadline_time: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False)

    # Whether the deadline has been marked as missed by the scheduler
    missed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    resolved_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    # Callback that will run when this deadline is missed
    callback_id: Mapped[UUID] = mapped_column(
        Uuid(), ForeignKey("callback.id", ondelete="CASCADE"), nullable=False
    )
    callback = relationship("Callback", uselist=False, cascade="all, delete-orphan", single_parent=True)

    # The DeadlineAlert that generated this deadline
    deadline_alert_id: Mapped[UUID | None] = mapped_column(
        Uuid(), ForeignKey("deadline_alert.id", ondelete="SET NULL"), nullable=True
    )
    deadline_alert: Mapped[DeadlineAlert | None] = relationship("DeadlineAlert")

    __table_args__ = (
        Index("deadline_missed_deadline_time_idx", missed, deadline_time, unique=False),
        Index("deadline_callback_id_idx", callback_id, unique=False),
        Index("deadline_asset_id_partition_idx", asset_id, partition_key, unique=False),
    )

    def __init__(
        self,
        deadline_time: datetime,
        callback: CallbackDefinitionProtocol,
        dagrun_id: int | None = None,
        deadline_alert_id: UUID | None = None,
        dag_id: str | None = None,
        bundle_name: str | None = None,
        asset_id: int | None = None,
        partition_key: str | None = None,
    ):
        super().__init__()
        self.deadline_time = deadline_time
        self.dagrun_id = dagrun_id
        self.asset_id = asset_id
        self.partition_key = partition_key
        self.missed = False
        self.resolved_at = None
        self.callback = Callback.create_from_sdk_def(
            callback_def=callback, prefix=CALLBACK_METRICS_PREFIX, dag_id=dag_id
        )
        self.callback.bundle_name = bundle_name
        self.deadline_alert_id = deadline_alert_id

    def __repr__(self):
        def _determine_resource() -> tuple[str, str]:
            """Determine the type of resource based on which values are present."""
            if self.dagrun_id:
                # Guard the relationship: the FK can be set while ``dagrun`` resolves to None (e.g.
                # after a cascade delete). __repr__ must not raise, so fall back to the id-only form.
                dag_id = self.dagrun.dag_id if self.dagrun is not None else "<unknown>"
                return "DagRun", f"Dag: {dag_id} Run: {self.dagrun_id}"
            if self.asset_id:
                asset_name = self.asset.name if self.asset is not None else "<unknown>"
                part = f" Partition: {self.partition_key}" if self.partition_key else ""
                return "Asset", f"Asset: {asset_name} (id={self.asset_id}){part}"

            return "Unknown", ""

        resource_type, resource_details = _determine_resource()

        return (
            f"[{resource_type} Deadline] "
            f"created at {self.created_at}, "
            f"{resource_details}, "
            f"needed by {self.deadline_time} "
            f"or run: {self.callback}"
        )

    @classmethod
    def prune_deadlines(cls, *, session: Session, conditions: dict[Mapped, Any]) -> int:
        """
        Remove deadlines from the table which match the provided conditions and return the number removed.

        NOTE: This should only be used to remove deadlines which are associated with
            successful events (DagRuns, etc). If the deadline was missed, it will be
            handled by the scheduler.

        :param conditions: Dictionary of conditions to evaluate against.
        :param session: Session to use.
        """
        from airflow.models import DagRun  # Avoids circular import
        from airflow.models.dag import DagModel

        # Assemble the filter conditions.
        filter_conditions = [column == value for column, value in conditions.items()]
        if not filter_conditions:
            return 0

        try:
            # Exclude deadlines already marked ``missed``: the scheduler owns their (queued)
            # callbacks, so prune must never cascade-delete them.
            deadline_dagrun_pairs = session.execute(
                select(Deadline, DagRun).join(DagRun).where(and_(*filter_conditions)).where(~Deadline.missed)
            ).all()

        except AttributeError as e:
            logger.exception("Error resolving deadlines: %s", e)
            raise

        if not deadline_dagrun_pairs:
            return 0

        deleted_count = 0
        dagruns_to_refresh = set()

        for deadline, dagrun in deadline_dagrun_pairs:
            if dagrun.end_date is not None and dagrun.end_date <= deadline.deadline_time:
                # If the DagRun finished before the Deadline:
                session.delete(deadline)
                team_name = (
                    DagModel.get_team_name(dagrun.dag_id, session=session)
                    if conf.getboolean("core", "multi_team")
                    else None
                )
                stats.incr(
                    "deadline_alerts.deadline_not_missed",
                    tags=prune_dict(
                        {"dag_id": dagrun.dag_id, "dagrun_id": dagrun.run_id, "team_name": team_name}
                    ),
                )
                deleted_count += 1
                dagruns_to_refresh.add(dagrun)
        session.flush()

        logger.debug("%d deadline records were deleted matching the conditions %s", deleted_count, conditions)

        # Refresh any affected DAG runs.
        for dagrun in dagruns_to_refresh:
            session.refresh(dagrun)

        return deleted_count

    @property
    def is_late(self) -> bool:
        return self.missed and self.resolved_at is None

    @classmethod
    def _get_asset_dag_ids(cls, *, session: Session, asset_id: int, is_producer: bool) -> list[str]:
        from airflow.models.asset import DagScheduleAssetReference, TaskOutletAssetReference
        from airflow.models.dag import DagModel
        from airflow.models.deadline_alert import DeadlineAlert
        from airflow.models.serialized_dag import SerializedDagModel

        ref_model = TaskOutletAssetReference if is_producer else DagScheduleAssetReference
        dag_ids = set(
            session.scalars(
                select(ref_model.dag_id)
                .join(DagModel, DagModel.dag_id == ref_model.dag_id)
                .where(ref_model.asset_id == asset_id, DagModel.is_stale.is_(False))
            ).all()
        )
        latest_active_sdag_ids = (
            SerializedDagModel._latest_by_version_select()
            .join(SerializedDagModel.dag_model)
            .where(DagModel.is_stale.is_(False))
            .with_only_columns(SerializedDagModel.id)
        )
        dag_ids.update(
            session.scalars(
                select(SerializedDagModel.dag_id)
                .join(DeadlineAlert, DeadlineAlert.serialized_dag_id == SerializedDagModel.id)
                .where(
                    DeadlineAlert.asset_id == asset_id,
                    DeadlineAlert.is_producer.is_(is_producer),
                    DeadlineAlert.is_retired.is_(False),
                    SerializedDagModel.id.in_(latest_active_sdag_ids),
                )
            ).all()
        )
        return sorted(dag_ids)

    @classmethod
    def _discover_asset_partition_keys_with_kind(
        cls,
        *,
        session: Session,
        asset_id: int,
        deadline_time: datetime | None = None,
        now: datetime | None = None,
        _visited_asset_ids: set[int] | None = None,
    ) -> list[tuple[str | None, bool]]:
        """
        Discover expected partition keys for an asset with a ``is_time_based`` flag.

        Returns ``(partition_key, is_time_based)`` pairs derived from non-stale producer
        timetables (and static consumer mapper fallbacks). Time-based keys come from
        ``CronPartitionTimetable`` (and non-static downstream mappers preserving them),
        while static/repeating keys come from ``FixedKeyMapper``, ``AllowedKeyMapper``,
        or ``RollupMapper`` over ``FixedKeyMapper``/``SegmentWindow``.

        For assets with ``PartitionedAtRuntime`` producers or without any producer
        declaring expected partition keys, falls back to ``[(None, False)]`` so a single
        unkeyed deadline is scheduled per window and satisfied by any arriving key.
        """
        from airflow.models.asset import AssetModel, resolve_ref_to_asset
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.partition_mappers.allowed_key import AllowedKeyMapper
        from airflow.partition_mappers.base import RollupMapper
        from airflow.partition_mappers.fixed_key import FixedKeyMapper
        from airflow.partition_mappers.window import SegmentWindow
        from airflow.serialization.definitions.assets import SerializedAssetNameRef, SerializedAssetUriRef
        from airflow.timetables.simple import PartitionedAssetTimetable
        from airflow.timetables.trigger import CronPartitionTimetable

        visited = set(_visited_asset_ids or ())
        if asset_id in visited:
            return []
        visited.add(asset_id)

        target_dt = timezone.coerce_datetime(deadline_time or now or timezone.utcnow())

        key_kinds: dict[str, bool] = {}

        def _record(key: str, is_time_based: bool) -> None:
            if key in key_kinds:
                key_kinds[key] = key_kinds[key] and is_time_based
            else:
                key_kinds[key] = is_time_based

        has_unpartitioned_producer = False
        for dag_id in cls._get_asset_dag_ids(session=session, asset_id=asset_id, is_producer=True):
            sdag = SerializedDagModel.get(dag_id=dag_id, session=session)
            if sdag is None:
                continue
            timetable = sdag.dag.timetable
            if not timetable.partitioned:
                has_unpartitioned_producer = True
                continue
            if isinstance(timetable, CronPartitionTimetable):
                run_date = timetable._get_prev(target_dt)
                _, part_key = timetable._get_partition_info(run_date=run_date)
                _record(part_key, True)
                continue
            if not isinstance(timetable, PartitionedAssetTimetable):
                continue

            upstream_specs: list[tuple[int | None, Any]] = []
            for unique_key, _ in timetable.asset_condition.iter_assets():
                up_asset_id = session.scalar(
                    select(AssetModel.id).where(
                        AssetModel.name == unique_key.name, AssetModel.uri == unique_key.uri
                    )
                )
                mapper = timetable.get_partition_mapper(name=unique_key.name, uri=unique_key.uri)
                upstream_specs.append((up_asset_id, mapper))
            for s_asset_ref in timetable.asset_condition.iter_asset_refs():
                if isinstance(s_asset_ref, SerializedAssetNameRef):
                    up_asset = resolve_ref_to_asset(name=s_asset_ref.name, session=session)
                    mapper = timetable.get_partition_mapper(name=s_asset_ref.name)
                elif isinstance(s_asset_ref, SerializedAssetUriRef):
                    up_asset = resolve_ref_to_asset(uri=s_asset_ref.uri, session=session)
                    mapper = timetable.get_partition_mapper(uri=s_asset_ref.uri)
                else:
                    continue
                upstream_specs.append((up_asset.id if up_asset is not None else None, mapper))

            for up_asset_id, mapper in upstream_specs:
                up_entries: list[tuple[str | None, bool]] = (
                    cls._discover_asset_partition_keys_with_kind(
                        session=session,
                        asset_id=up_asset_id,
                        deadline_time=target_dt,
                        now=now,
                        _visited_asset_ids=visited,
                    )
                    if up_asset_id is not None
                    else []
                )
                concrete_entries = [(k, is_tb) for k, is_tb in up_entries if k is not None]
                if not concrete_entries:
                    for static_key in _extract_static_mapper_keys(mapper):
                        _record(static_key, False)
                else:
                    mapper_is_static = _is_static_mapper(mapper)
                    for up_key, up_is_tb in concrete_entries:
                        for mapped_key in _apply_partition_mapper(mapper, [up_key]):
                            _record(mapped_key, up_is_tb and not mapper_is_static)

        if key_kinds:
            return list(key_kinds.items())

        if not has_unpartitioned_producer:
            asset = session.get(AssetModel, asset_id)
            if asset is not None:
                for dag_id in cls._get_asset_dag_ids(session=session, asset_id=asset_id, is_producer=False):
                    sdag = SerializedDagModel.get(dag_id=dag_id, session=session)
                    if sdag is None or not isinstance(sdag.dag.timetable, PartitionedAssetTimetable):
                        continue
                    mapper = sdag.dag.timetable.get_partition_mapper(name=asset.name, uri=asset.uri)
                    if isinstance(mapper, AllowedKeyMapper):
                        for allowed_key in mapper.allowed_keys:
                            _record(allowed_key, False)
                    elif (
                        isinstance(mapper, RollupMapper)
                        and isinstance(mapper.upstream_mapper, FixedKeyMapper)
                        and isinstance(mapper.window, SegmentWindow)
                    ):
                        for expected_key in sorted(mapper.to_upstream(mapper.upstream_mapper.downstream_key)):
                            _record(expected_key, False)

        return list(key_kinds.items()) if key_kinds else [(None, False)]

    @classmethod
    def _discover_asset_partition_keys(
        cls,
        *,
        session: Session,
        asset_id: int,
        deadline_time: datetime | None = None,
        now: datetime | None = None,
        _visited_asset_ids: set[int] | None = None,
    ) -> list[str | None]:
        """
        Return expected partition keys for an asset.

        Falls back to ``[None]`` for unpartitioned assets, ``PartitionedAtRuntime``
        producers, or assets without a producer declaring expected keys, so a single
        unkeyed deadline is scheduled per window and satisfied by any arriving key.
        """
        return [
            key
            for key, _ in cls._discover_asset_partition_keys_with_kind(
                session=session,
                asset_id=asset_id,
                deadline_time=deadline_time,
                now=now,
                _visited_asset_ids=_visited_asset_ids,
            )
        ]

    @classmethod
    def _discover_dag_partition_keys_with_kind(
        cls,
        *,
        session: Session,
        sdag: Any,
        deadline_time: datetime | None = None,
        now: datetime | None = None,
    ) -> list[tuple[str | None, bool]]:
        """Discover expected partition keys and ``is_time_based`` flags for a ``PartitionedAssetTimetable`` Dag."""
        from airflow.models.asset import AssetModel, resolve_ref_to_asset
        from airflow.partition_mappers.allowed_key import AllowedKeyMapper
        from airflow.partition_mappers.base import RollupMapper
        from airflow.partition_mappers.fixed_key import FixedKeyMapper
        from airflow.partition_mappers.window import SegmentWindow
        from airflow.serialization.definitions.assets import SerializedAssetNameRef, SerializedAssetUriRef
        from airflow.timetables.simple import PartitionedAssetTimetable

        timetable = sdag.dag.timetable
        if not isinstance(timetable, PartitionedAssetTimetable):
            return [(None, False)]

        target_dt = timezone.coerce_datetime(deadline_time or now or timezone.utcnow())
        key_kinds: dict[str, bool] = {}

        def _record(key: str, is_time_based: bool) -> None:
            if key in key_kinds:
                key_kinds[key] = key_kinds[key] and is_time_based
            else:
                key_kinds[key] = is_time_based

        upstream_specs: list[tuple[int | None, Any]] = []
        for unique_key, _ in timetable.asset_condition.iter_assets():
            up_asset_id = session.scalar(
                select(AssetModel.id).where(
                    AssetModel.name == unique_key.name, AssetModel.uri == unique_key.uri
                )
            )
            mapper = timetable.get_partition_mapper(name=unique_key.name, uri=unique_key.uri)
            upstream_specs.append((up_asset_id, mapper))
        for s_asset_ref in timetable.asset_condition.iter_asset_refs():
            if isinstance(s_asset_ref, SerializedAssetNameRef):
                up_asset = resolve_ref_to_asset(name=s_asset_ref.name, session=session)
                mapper = timetable.get_partition_mapper(name=s_asset_ref.name)
            elif isinstance(s_asset_ref, SerializedAssetUriRef):
                up_asset = resolve_ref_to_asset(uri=s_asset_ref.uri, session=session)
                mapper = timetable.get_partition_mapper(uri=s_asset_ref.uri)
            else:
                continue
            upstream_specs.append((up_asset.id if up_asset is not None else None, mapper))

        for up_asset_id, mapper in upstream_specs:
            up_entries: list[tuple[str | None, bool]] = (
                cls._discover_asset_partition_keys_with_kind(
                    session=session,
                    asset_id=up_asset_id,
                    deadline_time=target_dt,
                    now=now,
                )
                if up_asset_id is not None
                else []
            )
            concrete_entries = [(k, is_tb) for k, is_tb in up_entries if k is not None]
            if not concrete_entries:
                for static_key in _extract_static_mapper_keys(mapper):
                    _record(static_key, False)
            else:
                mapper_is_static = _is_static_mapper(mapper)
                for up_key, up_is_tb in concrete_entries:
                    for mapped_key in _apply_partition_mapper(mapper, [up_key]):
                        _record(mapped_key, up_is_tb and not mapper_is_static)

        if not key_kinds:
            for _, mapper in upstream_specs:
                if isinstance(mapper, AllowedKeyMapper):
                    for allowed_key in mapper.allowed_keys:
                        _record(allowed_key, False)
                elif (
                    isinstance(mapper, RollupMapper)
                    and isinstance(mapper.upstream_mapper, FixedKeyMapper)
                    and isinstance(mapper.window, SegmentWindow)
                ):
                    for expected_key in sorted(mapper.to_upstream(mapper.upstream_mapper.downstream_key)):
                        _record(expected_key, False)

        return list(key_kinds.items()) if key_kinds else [(None, False)]

    @classmethod
    def _discover_dag_partition_keys(
        cls,
        *,
        session: Session,
        sdag: Any,
        deadline_time: datetime | None = None,
        now: datetime | None = None,
    ) -> list[str | None]:
        """Return expected partition keys for a Dag's ``PartitionedAssetTimetable``, or ``[None]``."""
        return [
            key
            for key, _ in cls._discover_dag_partition_keys_with_kind(
                session=session,
                sdag=sdag,
                deadline_time=deadline_time,
                now=now,
            )
        ]

    @classmethod
    def _enqueue_resolution_callback(
        cls, *, session: Session, deadline: Deadline, resolved_at: datetime, dag_id: str | None = None
    ) -> None:
        from airflow.models.deadline_alert import DeadlineAlert
        from airflow.serialization.decoders import _decode_deadline_callback

        alert = (
            session.get(DeadlineAlert, deadline.deadline_alert_id)
            if deadline.deadline_alert_id is not None
            else deadline.deadline_alert
        )
        if alert is None or not alert.on_resolve_callback_def:
            return
        callback_def = _decode_deadline_callback(alert.on_resolve_callback_def)
        cb = Callback.create_from_sdk_def(callback_def=callback_def, prefix=CALLBACK_METRICS_PREFIX)
        subject: dict[str, Any]
        if deadline.asset_id is None:
            subject = {"dag_id": dag_id}
        elif deadline.asset is not None:
            subject = {
                "asset": {"id": deadline.asset.id, "name": deadline.asset.name, "uri": deadline.asset.uri}
            }
        else:
            subject = {"asset": {"id": deadline.asset_id}}
        context = {
            **subject,
            "partition_key": deadline.partition_key,
            "resolved": True,
            "resolved_at": resolved_at.isoformat(),
            "deadline": {"id": str(deadline.id), "deadline_time": deadline.deadline_time.isoformat()},
        }
        if isinstance(cb, (TriggererCallback, ExecutorCallback)):
            cb.data = {**cb.data, "kwargs": {**(cb.data.get("kwargs") or {}), "context": context}}
        cb.queue(session=session)
        session.add(cb)

    @classmethod
    def remove_pending_execution_started_deadlines(cls, dagrun_id: int, *, session: Session) -> None:
        """Remove pending execution-start deadlines for a DagRun."""
        from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel

        stmt = (
            select(cls)
            .join(DeadlineAlertModel, cls.deadline_alert_id == DeadlineAlertModel.id)
            .where(
                cls.dagrun_id == dagrun_id,
                cls.missed == false(),
                DeadlineAlertModel.reference[EVALUATION_TIMING_FIELD].as_string()
                == DAGRUN_EXECUTION_STARTED_TIMING,
            )
        )
        stmt = with_row_locks(
            stmt,
            session=session,
            of=cls,
            key_share=False,
        )

        for deadline in session.scalars(stmt).all():
            session.delete(deadline)

    @classmethod
    def prune_asset_deadlines(cls, *, session: Session, asset_event: Any) -> int:
        base_filter = [cls.asset_id == asset_event.asset_id]
        if asset_event.partition_key is not None:
            base_filter.append((cls.partition_key == asset_event.partition_key) | cls.partition_key.is_(None))
        else:
            base_filter.append(cls.partition_key.is_(None))

        pending = session.scalars(
            select(cls).where(*base_filter, ~cls.missed, cls.deadline_time >= asset_event.timestamp)
        ).all()
        deleted_count = 0
        for deadline in pending:
            session.delete(deadline)
            stats.incr(
                "deadline_alerts.deadline_not_missed",
                tags=prune_dict(
                    {"asset_id": str(asset_event.asset_id), "partition_key": asset_event.partition_key}
                ),
            )
            deleted_count += 1

        late_deadlines_query = select(cls).where(
            *base_filter, cls.missed.is_(True), cls.resolved_at.is_(None)
        )
        late_deadlines = session.scalars(
            with_row_locks(
                late_deadlines_query,
                of=cls,
                session=session,
                skip_locked=True,
                key_share=False,
            )
        ).all()
        for late_dl in late_deadlines:
            late_dl.resolved_at = asset_event.timestamp
            cls._enqueue_resolution_callback(
                session=session, deadline=late_dl, resolved_at=asset_event.timestamp
            )

        session.flush()
        cls.schedule_asset_deadlines(session=session, asset_id=asset_event.asset_id)
        return deleted_count

    @classmethod
    def prune_run_deadlines(cls, *, session: Session, dagrun: Any) -> int:
        from airflow.models.deadline_alert import DeadlineAlert
        from airflow.models.serialized_dag import SerializedDagModel

        run_ts = timezone.coerce_datetime(
            dagrun.created_at or dagrun.start_date or dagrun.logical_date or timezone.utcnow()
        )
        dag_sdag_ids = select(SerializedDagModel.id).where(SerializedDagModel.dag_id == dagrun.dag_id)
        dag_alert_ids = select(DeadlineAlert.id).where(
            DeadlineAlert.asset_id.is_(None),
            DeadlineAlert.serialized_dag_id.in_(dag_sdag_ids),
        )
        base_filter = [
            cls.asset_id.is_(None),
            cls.dagrun_id.is_(None),
            cls.deadline_alert_id.in_(dag_alert_ids),
        ]
        if dagrun.partition_key is not None:
            base_filter.append((cls.partition_key == dagrun.partition_key) | cls.partition_key.is_(None))
        else:
            base_filter.append(cls.partition_key.is_(None))

        pending = session.scalars(
            select(cls).where(*base_filter, ~cls.missed, cls.deadline_time >= run_ts)
        ).all()
        deleted_count = 0
        for deadline in pending:
            session.delete(deadline)
            stats.incr(
                "deadline_alerts.deadline_not_missed",
                tags=prune_dict({"dag_id": dagrun.dag_id, "partition_key": dagrun.partition_key}),
            )
            deleted_count += 1

        late_deadlines = session.scalars(
            with_row_locks(
                select(cls).where(*base_filter, cls.missed.is_(True), cls.resolved_at.is_(None)),
                of=cls,
                session=session,
                skip_locked=True,
                key_share=False,
            )
        ).all()
        for late_deadline in late_deadlines:
            late_deadline.resolved_at = run_ts
            cls._enqueue_resolution_callback(
                session=session, deadline=late_deadline, resolved_at=run_ts, dag_id=dagrun.dag_id
            )

        if deleted_count or late_deadlines:
            session.flush()
            cls.schedule_asset_deadlines(session=session, dag_id=dagrun.dag_id)
        return deleted_count

    @classmethod
    def schedule_asset_deadlines(
        cls,
        *,
        session: Session,
        asset_id: int | None = None,
        dag_id: str | None = None,
        now: datetime | None = None,
    ) -> int:
        """
        Schedule upcoming ``Deadline`` rows for active, non-retired asset and ``run_deadline`` alerts.

        Only alerts belonging to standalone assets (``serialized_dag_id IS NULL``) or the latest
        ``SerializedDagModel`` version of a non-stale Dag (``DagModel.is_stale IS FALSE``) are
        evaluated; paused non-stale Dags remain eligible.

        For cron deadlines, an event or DagRun satisfies the window if it arrives strictly after
        the previous cron tick (``prev_dt``) and at or before ``deadline_time`` (for example, a
        daily ``0 5 * * *`` cron counts an event from 06:00 the prior day). Time-based partition
        keys skip the lower ``prev_dt`` bound so an already-landed partition does not retrigger
        on faster cron ticks, while static/repeating partition keys keep the per-tick ``prev_dt``
        window. For ``PartitionedAtRuntime`` producers or assets without a producer declaring
        expected keys, a single unkeyed deadline (``partition_key=None``) is scheduled per window
        and satisfied by any arriving key.

        For interval deadlines, each static/repeating partition key is measured from its own latest
        event or DagRun, or from the creation of the alert if there is none, whereas time-based
        partition keys share one unkeyed deadline satisfied by any arriving key: which of them is due
        when the interval ends says nothing about whether the asset is stale. A single missing
        time-based partition is only detected by cron deadlines.

        :param session: Database session.
        :param asset_id: If given, only schedule deadlines of this asset.
        :param dag_id: If given, only schedule the ``run_deadline`` of this Dag.
        :param now: Time to schedule from, defaults to the current time.
        """
        import json

        from croniter import croniter

        from airflow.models.asset import AssetEvent, AssetModel
        from airflow.models.dag import DagModel
        from airflow.models.dagrun import DagRun
        from airflow.models.deadline_alert import ASSET_DEADLINE_REFERENCE_TYPES, DeadlineAlert
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.serialization.decoders import _decode_deadline_callback, _decode_deadline_interval
        from airflow.serialization.definitions.deadline import SerializedVariableInterval

        current_time = now or timezone.utcnow()
        latest_active_sdag_ids = (
            SerializedDagModel._latest_by_version_select()
            .join(SerializedDagModel.dag_model)
            .where(DagModel.is_stale.is_(False))
            .with_only_columns(SerializedDagModel.id)
        )
        alert_query = select(DeadlineAlert).where(
            DeadlineAlert.is_retired.is_(False),
            (DeadlineAlert.asset_id.isnot(None))
            | (DeadlineAlert.cron.isnot(None))
            | (DeadlineAlert.reference["reference_type"].as_string().in_(ASSET_DEADLINE_REFERENCE_TYPES)),
            (DeadlineAlert.serialized_dag_id.is_(None))
            | (DeadlineAlert.serialized_dag_id.in_(latest_active_sdag_ids)),
        )
        if asset_id is not None:
            alert_query = alert_query.where(DeadlineAlert.asset_id == asset_id)
        if dag_id is not None:
            alert_query = alert_query.where(
                DeadlineAlert.asset_id.is_(None),
                DeadlineAlert.serialized_dag_id.in_(
                    select(SerializedDagModel.id).where(SerializedDagModel.dag_id == dag_id)
                ),
            )

        locked_alert_ids = set(
            session.scalars(
                with_row_locks(
                    alert_query.with_only_columns(DeadlineAlert.id),
                    of=DeadlineAlert,
                    session=session,
                    skip_locked=True,
                    key_share=False,
                )
            )
        )
        if not locked_alert_ids:
            return 0
        alerts = session.scalars(alert_query).all()
        created_count = 0

        def _get_pool_key(alert: DeadlineAlert) -> tuple[Any, ...]:
            return (
                alert.asset_id,
                alert.serialized_dag_id if alert.asset_id is None else None,
                alert.cron,
                json.dumps(alert.interval, sort_keys=True, default=str),
                json.dumps(alert.callback_def, sort_keys=True, default=str),
                json.dumps(alert.on_resolve_callback_def, sort_keys=True, default=str),
            )

        def _has_callback_of(deadline: Deadline, alert: DeadlineAlert) -> bool:
            """Compare callbacks for a deadline whose own alert was deleted along with its Dag."""
            expected = _decode_deadline_callback(alert.callback_def).serialize()
            # A miss adds the context to the arguments.
            stored = {
                **deadline.callback.data,
                "kwargs": {
                    key: value
                    for key, value in (deadline.callback.data.get("kwargs") or {}).items()
                    if key != "context"
                },
            }
            return json.dumps(
                {**expected, "kwargs": expected.get("kwargs") or {}}, sort_keys=True, default=str
            ) == json.dumps({key: stored.get(key) for key in expected}, sort_keys=True, default=str)

        pools: dict[tuple[Any, ...], list[DeadlineAlert]] = {}

        for alert in alerts:
            ref_type = alert.reference.get("reference_type") if isinstance(alert.reference, dict) else None
            if alert.asset_id is None and ref_type not in {"AssetScheduleDeadline", "AssetLastEventDeadline"}:
                continue

            pools.setdefault(_get_pool_key(alert), []).append(alert)

        for pool_key, pool_alerts in pools.items():
            alert = pool_alerts[0]
            pool_alert_ids = [a.id for a in pool_alerts]
            if not locked_alert_ids.issuperset(pool_alert_ids):
                # Another transaction is working on this rule. Its deadline may belong to an alert that is
                # not locked here, so going on with the others could create it twice.
                continue
            pool_created_at = min(a.created_at for a in pool_alerts)

            latest_event = None
            latest_run = None
            sdag = None
            partition_key_entries: list[tuple[str | None, bool]] = [(None, False)]
            if alert.asset_id is not None:
                asset = session.get(AssetModel, alert.asset_id)
                if asset is None or not asset.active:
                    continue
                latest_event = session.scalar(
                    select(AssetEvent)
                    .where(AssetEvent.asset_id == alert.asset_id)
                    .order_by(AssetEvent.timestamp.desc(), AssetEvent.id.desc())
                    .limit(1)
                )
                anchor = latest_event.timestamp if latest_event is not None else pool_created_at
            else:
                if alert.serialized_dag_id is None:
                    continue
                sdag = session.get(SerializedDagModel, alert.serialized_dag_id)
                if sdag is None:
                    continue
                latest_run = session.scalar(
                    select(DagRun).where(DagRun.dag_id == sdag.dag_id).order_by(DagRun.id.desc()).limit(1)
                )
                anchor = (
                    (
                        latest_run.created_at
                        or latest_run.start_date
                        or latest_run.logical_date
                        or pool_created_at
                    )
                    if latest_run is not None
                    else pool_created_at
                )

            alert_id = alert.id
            deadline_time: datetime
            interval: timedelta | None = None
            try:
                if alert.cron:
                    base = max(anchor, current_time - timedelta(seconds=1))
                    deadline_time = timezone.coerce_datetime(croniter(alert.cron, base).get_next(datetime))
                elif alert.interval is not None:
                    resolved_interval = _decode_deadline_interval(alert.interval)
                    if isinstance(resolved_interval, SerializedVariableInterval):
                        resolved_interval = resolved_interval.resolve(session=session)
                    interval = resolved_interval
                    deadline_time = anchor + interval
                else:
                    continue

                if alert.asset_id is not None:
                    partition_key_entries = cls._discover_asset_partition_keys_with_kind(
                        session=session,
                        asset_id=alert.asset_id,
                        deadline_time=deadline_time,
                        now=current_time,
                    )
                elif sdag is not None:
                    partition_key_entries = cls._discover_dag_partition_keys_with_kind(
                        session=session,
                        sdag=sdag,
                        deadline_time=deadline_time,
                        now=current_time,
                    )
            except Exception as exc:
                if isinstance(exc, RuntimeError) and PROHIBIT_COMMIT_ERROR_MESSAGE in str(exc):
                    raise
                logger.warning(
                    "Skipping deadline alert %s because computing its deadline failed",
                    alert_id,
                    exc_info=True,
                )
                continue

            run_ts = func.coalesce(DagRun.created_at, DagRun.start_date, DagRun.logical_date)
            targets: list[tuple[str | None, bool, datetime]] = []
            if interval is None:
                targets = [
                    (key, is_time_based, deadline_time) for key, is_time_based in partition_key_entries
                ]
            else:
                static_keys = [
                    key
                    for key, is_time_based in partition_key_entries
                    if key is not None and not is_time_based
                ]
                if len(static_keys) < len(partition_key_entries):
                    targets.append((None, False, deadline_time))
                if static_keys:
                    if sdag is None:
                        latest_by_key = (
                            select(AssetEvent.partition_key, func.max(AssetEvent.timestamp))
                            .where(
                                AssetEvent.asset_id == alert.asset_id,
                                AssetEvent.partition_key.in_(static_keys),
                            )
                            .group_by(AssetEvent.partition_key)
                        )
                    else:
                        latest_by_key = (
                            select(DagRun.partition_key, func.max(run_ts))
                            .where(DagRun.dag_id == sdag.dag_id, DagRun.partition_key.in_(static_keys))
                            .group_by(DagRun.partition_key)
                        )
                    key_anchors = {key: latest for key, latest in session.execute(latest_by_key)}
                    targets.extend(
                        (key, False, key_anchors.get(key, pool_created_at) + interval) for key in static_keys
                    )

            for part_key, is_time_based, deadline_time in targets:
                existing = session.scalar(
                    select(cls).where(
                        cls.deadline_alert_id.in_(pool_alert_ids),
                        cls.asset_id == alert.asset_id,
                        cls.partition_key == part_key,
                        cls.deadline_time == deadline_time,
                    )
                )
                if existing is not None:
                    continue

                window_start: datetime | None = None
                if interval is not None:
                    # The interval of a VariableInterval can change while its deadline is pending.
                    for outdated in session.scalars(
                        select(cls).where(
                            cls.deadline_alert_id.in_(pool_alert_ids),
                            cls.partition_key == part_key,
                            cls.deadline_time > current_time,
                            ~cls.missed,
                        )
                    ).all():
                        session.delete(outdated)
                    if alert.asset_id is not None and deadline_time <= current_time:
                        # Another Dag that declared this rule may have alerted already before it was removed.
                        missed_by_removed_dag = next(
                            (
                                deadline
                                for deadline in session.scalars(
                                    select(cls).where(
                                        cls.asset_id == alert.asset_id,
                                        cls.partition_key == part_key,
                                        cls.deadline_time == deadline_time,
                                        cls.missed,
                                    )
                                )
                                if (
                                    _get_pool_key(deadline.deadline_alert) == pool_key
                                    if deadline.deadline_alert is not None
                                    else _has_callback_of(deadline, alert)
                                )
                            ),
                            None,
                        )
                        if missed_by_removed_dag is not None:
                            missed_by_removed_dag.deadline_alert = alert
                            session.flush()
                            continue
                    window_start = deadline_time - interval
                elif alert.cron and (part_key is None or not is_time_based):
                    window_start = timezone.coerce_datetime(
                        croniter(alert.cron, deadline_time).get_prev(datetime)
                    )
                if alert.asset_id is not None:
                    satisfied_query = select(AssetEvent.id).where(
                        AssetEvent.asset_id == alert.asset_id,
                        AssetEvent.timestamp <= deadline_time,
                    )
                    if window_start is not None:
                        satisfied_query = satisfied_query.where(AssetEvent.timestamp > window_start)
                    if part_key is not None:
                        satisfied_query = satisfied_query.where(AssetEvent.partition_key == part_key)
                    if session.scalar(satisfied_query.limit(1)) is not None:
                        continue
                elif sdag is not None:
                    run_query = select(DagRun.id).where(
                        DagRun.dag_id == sdag.dag_id,
                        run_ts <= deadline_time,
                    )
                    if window_start is not None:
                        run_query = run_query.where(run_ts > window_start)
                    if part_key is not None:
                        run_query = run_query.where(DagRun.partition_key == part_key)
                    if session.scalar(run_query.limit(1)) is not None:
                        continue

                callback_def = _decode_deadline_callback(alert.callback_def)
                session.add(
                    cls(
                        deadline_time=deadline_time,
                        callback=callback_def,
                        asset_id=alert.asset_id,
                        partition_key=part_key,
                        deadline_alert_id=alert.id,
                    )
                )
                created_count += 1

        if created_count:
            session.flush()
        return created_count

    def _has_time_based_partition_key(
        self, *, session: Session, sdag: SerializedDagModel | None = None
    ) -> bool:
        """Return whether the key of this asset deadline, or ``run_deadline`` of ``sdag``, is time-based."""
        if self.partition_key is None:
            return False
        try:
            if sdag is not None:
                key_kinds = self._discover_dag_partition_keys_with_kind(
                    session=session, sdag=sdag, deadline_time=self.deadline_time
                )
            elif self.asset_id is not None:
                key_kinds = self._discover_asset_partition_keys_with_kind(
                    session=session, asset_id=self.asset_id, deadline_time=self.deadline_time
                )
            else:
                return False
        except Exception as exc:
            if isinstance(exc, RuntimeError) and PROHIBIT_COMMIT_ERROR_MESSAGE in str(exc):
                raise
            logger.warning(
                "Could not discover the partition keys of deadline %s during miss check",
                self.id,
                exc_info=True,
            )
            return False
        return dict(key_kinds).get(self.partition_key, False)

    def _is_satisfied_by_asset_event(self, *, session: Session) -> bool:
        """
        Check whether a matching AssetEvent already satisfied this pending asset deadline.

        For cron deadlines, matches events arriving strictly after the previous cron tick
        (``prev_dt``) and at or before ``deadline_time`` (for example, a daily ``0 5 * * *``
        cron counts an event from 06:00 the prior day). Time-based partition keys skip the
        lower ``prev_dt`` bound once that partition lands, whereas static/repeating keys and
        unkeyed fallback deadlines (e.g. ``PartitionedAtRuntime`` or no producer) enforce it.
        """
        from croniter import croniter

        from airflow.models.asset import AssetEvent
        from airflow.models.deadline_alert import DeadlineAlert
        from airflow.serialization.decoders import _decode_deadline_interval
        from airflow.serialization.definitions.deadline import SerializedVariableInterval

        alert = self.deadline_alert or (
            session.get(DeadlineAlert, self.deadline_alert_id) if self.deadline_alert_id is not None else None
        )
        satisfied_query = select(AssetEvent.id).where(
            AssetEvent.asset_id == self.asset_id,
            AssetEvent.timestamp <= self.deadline_time,
        )
        if alert is not None and alert.cron:
            if not self._has_time_based_partition_key(session=session):
                prev_dt = timezone.coerce_datetime(
                    croniter(alert.cron, self.deadline_time).get_prev(datetime)
                )
                satisfied_query = satisfied_query.where(AssetEvent.timestamp > prev_dt)
        else:
            window_start: datetime | None = None
            if alert is not None and alert.interval is not None:
                try:
                    resolved_interval = _decode_deadline_interval(alert.interval)
                    if isinstance(resolved_interval, SerializedVariableInterval):
                        resolved_interval = resolved_interval.resolve(session=session)
                    window_start = self.deadline_time - resolved_interval
                except Exception as exc:
                    if isinstance(exc, RuntimeError) and PROHIBIT_COMMIT_ERROR_MESSAGE in str(exc):
                        raise
                    logger.warning(
                        "Could not resolve interval for deadline alert %s during miss check",
                        alert.id,
                        exc_info=True,
                    )
            if window_start is not None:
                satisfied_query = satisfied_query.where(AssetEvent.timestamp > window_start)
            else:
                satisfied_query = satisfied_query.where(AssetEvent.timestamp >= self.created_at)

        if self.partition_key is not None:
            satisfied_query = satisfied_query.where(AssetEvent.partition_key == self.partition_key)

        return session.scalar(satisfied_query.limit(1)) is not None

    def _is_satisfied_by_dagrun(self, *, session: Session) -> bool:
        """Check whether a matching DagRun already satisfied this pending run_deadline."""
        from croniter import croniter

        from airflow.models.dagrun import DagRun
        from airflow.models.deadline_alert import DeadlineAlert
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.serialization.decoders import _decode_deadline_interval
        from airflow.serialization.definitions.deadline import SerializedVariableInterval

        alert = self.deadline_alert or (
            session.get(DeadlineAlert, self.deadline_alert_id) if self.deadline_alert_id is not None else None
        )
        if alert is None or alert.serialized_dag_id is None:
            return False
        sdag = session.get(SerializedDagModel, alert.serialized_dag_id)
        if sdag is None:
            return False

        run_ts = func.coalesce(DagRun.created_at, DagRun.start_date, DagRun.logical_date)
        satisfied_query = select(DagRun.id).where(
            DagRun.dag_id == sdag.dag_id,
            run_ts <= self.deadline_time,
        )
        if alert.cron:
            if not self._has_time_based_partition_key(session=session, sdag=sdag):
                prev_dt = timezone.coerce_datetime(
                    croniter(alert.cron, self.deadline_time).get_prev(datetime)
                )
                satisfied_query = satisfied_query.where(run_ts > prev_dt)
        else:
            window_start: datetime | None = None
            if alert.interval is not None:
                try:
                    resolved_interval = _decode_deadline_interval(alert.interval)
                    if isinstance(resolved_interval, SerializedVariableInterval):
                        resolved_interval = resolved_interval.resolve(session=session)
                    window_start = self.deadline_time - resolved_interval
                except Exception as exc:
                    if isinstance(exc, RuntimeError) and PROHIBIT_COMMIT_ERROR_MESSAGE in str(exc):
                        raise
                    logger.warning(
                        "Could not resolve interval for run_deadline alert %s during miss check",
                        alert.id,
                        exc_info=True,
                    )
            if window_start is not None:
                satisfied_query = satisfied_query.where(run_ts > window_start)
            else:
                satisfied_query = satisfied_query.where(run_ts >= self.created_at)

        if self.partition_key is not None:
            satisfied_query = satisfied_query.where(DagRun.partition_key == self.partition_key)

        return session.scalar(satisfied_query.limit(1)) is not None

    def _has_inactive_alert(self, *, session: Session) -> bool:
        """Return whether the rule behind this deadline was removed, along with its Dag or on its own."""
        from airflow.models.dag import DagModel
        from airflow.models.deadline_alert import DeadlineAlert
        from airflow.models.serialized_dag import SerializedDagModel

        alert = session.get(DeadlineAlert, self.deadline_alert_id) if self.deadline_alert_id else None
        if alert is None:
            # Deleting a Dag deletes its alerts, which clears the reference to them.
            return True
        if alert.serialized_dag_id is None:
            return False
        if alert.is_retired:
            return True
        dag_id = session.scalars(
            select(SerializedDagModel.dag_id).where(SerializedDagModel.id == alert.serialized_dag_id)
        ).one()
        active_sdag_id = session.scalar(
            SerializedDagModel._latest_by_version_select(dag_ids=[dag_id])
            .join(SerializedDagModel.dag_model)
            .where(DagModel.is_stale.is_(False))
            .with_only_columns(SerializedDagModel.id)
        )
        return active_sdag_id != alert.serialized_dag_id

    def handle_miss(self, session: Session):
        """Handle a missed deadline by queueing the callback."""
        from airflow.models.dag import DagModel  # Avoids circular import

        if self.dagrun_id is None and self._has_inactive_alert(session=session):
            # If other Dags still declare the rule, scheduling creates a deadline that belongs to one of them.
            session.delete(self)
            session.flush()
            return

        if self.asset_id is not None and self._is_satisfied_by_asset_event(session=session):
            session.delete(self)
            session.flush()
            stats.incr(
                "deadline_alerts.deadline_not_missed",
                tags=prune_dict({"asset_id": str(self.asset_id), "partition_key": self.partition_key}),
            )
            return

        if self.asset_id is None and self.dagrun_id is None and self._is_satisfied_by_dagrun(session=session):
            session.delete(self)
            session.flush()
            stats.incr(
                "deadline_alerts.deadline_not_missed",
                tags=prune_dict({"partition_key": self.partition_key}),
            )
            return

        run_dag_id: str | None = None
        if self.asset_id is None and self.dagrun_id is None:
            from airflow.models.deadline_alert import DeadlineAlert
            from airflow.models.serialized_dag import SerializedDagModel

            alert = self.deadline_alert or (
                session.get(DeadlineAlert, self.deadline_alert_id)
                if self.deadline_alert_id is not None
                else None
            )
            if alert is not None and alert.serialized_dag_id is not None:
                sdag = session.get(SerializedDagModel, alert.serialized_dag_id)
                if sdag is not None:
                    run_dag_id = sdag.dag_id

        data = self.callback.data.copy()
        if self.dagrun is not None:
            # Store only the ids needed to load the Dag run; the context is built where the callback runs.
            data["dag_id"] = self.dagrun.dag_id
            data[DEADLINE_CONTEXT_KEY] = {
                "run_id": self.dagrun.run_id,
                "deadline_id": str(self.id),
                "deadline_time": self.deadline_time.isoformat(),
            }
        else:
            kwargs = dict(data.get("kwargs") or {})
            if self.asset_id is not None:
                from airflow.models.asset import AssetModel

                asset = session.get(AssetModel, self.asset_id)
                asset_payload = (
                    {"id": asset.id, "name": asset.name, "uri": asset.uri}
                    if asset is not None
                    else {"id": self.asset_id}
                )
                kwargs["context"] = {
                    "asset": asset_payload,
                    "partition_key": self.partition_key,
                    "missing_partition_keys": [self.partition_key] if self.partition_key is not None else [],
                    "deadline": {"id": str(self.id), "deadline_time": self.deadline_time},
                }
            else:
                ctx: dict[str, Any] = {
                    "deadline": {"id": str(self.id), "deadline_time": self.deadline_time},
                }
                if run_dag_id is not None:
                    ctx["dag_id"] = run_dag_id
                if self.partition_key is not None:
                    ctx["partition_key"] = self.partition_key
                kwargs["context"] = ctx
            data["kwargs"] = kwargs
            if run_dag_id is not None and not data.get("dag_id"):
                data["dag_id"] = run_dag_id

        if isinstance(self.callback, TriggererCallback):
            self.callback.data = data
            self.callback.queue(session=session)
            session.add(self.callback)
            session.flush()

        elif isinstance(self.callback, ExecutorCallback):
            if self.dagrun is not None:
                data["dag_run_id"] = str(self.dagrun.id)
                # The worker's config may not match the scheduler's, so it gets the scheduler's value.
                data[DEADLINE_CONTEXT_KEY]["multi_team"] = conf.getboolean("core", "multi_team")
            else:
                data["deadline_id"] = str(self.id)
                if self.asset_id is not None:
                    data["asset_id"] = str(self.asset_id)
                elif run_dag_id is not None:
                    data["dag_id"] = run_dag_id
            self.callback.data = data

            self.callback.state = CallbackState.PENDING
            session.add(self.callback)
            session.flush()

        else:
            raise TypeError(f"Unknown Callback type: {type(self.callback).__name__}")

        self.missed = True
        session.add(self)

        if self.dagrun is not None:
            team_name = (
                DagModel.get_team_name(self.dagrun.dag_id, session=session)
                if conf.getboolean("core", "multi_team")
                else None
            )
            metric_tags = {
                "dag_id": self.dagrun.dag_id,
                "dagrun_id": self.dagrun.run_id,
                "team_name": team_name,
            }
        elif self.asset_id is not None:
            metric_tags = {"asset_id": str(self.asset_id), "partition_key": self.partition_key}
        else:
            team_name = (
                DagModel.get_team_name(run_dag_id, session=session)
                if run_dag_id is not None and conf.getboolean("core", "multi_team")
                else None
            )
            metric_tags = {"dag_id": run_dag_id, "team_name": team_name}

        stats.incr(
            "deadline_alerts.deadline_missed",
            tags=prune_dict(metric_tags),
        )


class ReferenceModels:
    """
    Store the implementations for the different Deadline References.

    After adding the implementations here, all DeadlineReferences should be added
    to the user interface in airflow.sdk.definitions.deadline.DeadlineReference
    """

    REFERENCE_TYPE_FIELD = "reference_type"

    @classmethod
    def get_reference_class(cls, reference_name: str) -> type[BaseDeadlineReference]:
        """
        Get a reference class by its name.

        :param reference_name: The name of the reference class to find
        """
        try:
            return next(
                ref_class
                for name, ref_class in vars(cls).items()
                if isinstance(ref_class, type)
                and issubclass(ref_class, cls.BaseDeadlineReference)
                and ref_class.__name__ == reference_name
            )
        except StopIteration:
            raise ValueError(f"No reference class found with name: {reference_name}")

    class BaseDeadlineReference(LoggingMixin, ABC):
        """Base class for all Deadline implementations."""

        evaluation_timing: str = DAGRUN_CREATED_TIMING

        @classproperty
        def reference_name(cls: Any) -> str:
            return cls.__name__

        def evaluate_with(self, *, session: Session, interval: timedelta, **kwargs: Any) -> datetime | None:
            """Evaluate this deadline with the supplied context."""
            evaluation_kwargs = _get_evaluation_kwargs(self, self._evaluate_with, kwargs)
            base_time = self._evaluate_with(session=session, **evaluation_kwargs)
            return base_time + interval if base_time is not None else None

        @abstractmethod
        def _evaluate_with(self, *, session: Session, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            """Must be implemented by subclasses to perform the actual evaluation."""
            raise NotImplementedError

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            """
            Deserialize a reference type from its dictionary representation.

            While the base implementation doesn't use reference_data, this parameter is required
            for subclasses that need additional data for initialization (like FixedDatetimeDeadline
            which needs a datetime value).

            :param reference_data: Dictionary containing serialized reference data.
                Always includes a 'reference_type' field, and may include additional
                fields needed by specific reference implementations.
            """
            return cls()

        def serialize_reference(self) -> dict:
            """
            Serialize this reference type into a dictionary representation.

            This method assumes that the reference doesn't require any additional data.
            Override this method in subclasses if additional data is needed for serialization.
            """
            return {ReferenceModels.REFERENCE_TYPE_FIELD: self.reference_name}

    @dataclass
    class FixedDatetimeDeadline(BaseDeadlineReference):
        """A deadline that always returns a fixed datetime."""

        _datetime: datetime

        def _evaluate_with(self, *, session: Session, **kwargs) -> datetime | None:
            return self._datetime

        def serialize_reference(self) -> dict:
            return {
                ReferenceModels.REFERENCE_TYPE_FIELD: self.reference_name,
                "datetime": self._datetime.timestamp(),
            }

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            return cls(_datetime=timezone.from_timestamp(reference_data["datetime"]))

    class DagRunLogicalDateDeadline(BaseDeadlineReference):
        """A deadline that returns a DagRun's logical date."""

        def _evaluate_with(self, *, session: Session, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            return dagrun.logical_date

    class DagRunQueuedAtDeadline(BaseDeadlineReference):
        """A deadline that returns when a DagRun was queued."""

        evaluation_timing: str = DAGRUN_QUEUED_TIMING

        def _evaluate_with(self, *, session: Session, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            return dagrun.queued_at

    class DagRunExecutionStartedDeadline(BaseDeadlineReference):
        """A deadline reference based on when the DagRun enters the running state."""

        evaluation_timing: str = DAGRUN_EXECUTION_STARTED_TIMING

        def _evaluate_with(self, *, session: Session, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            return dagrun.start_date

    @dataclass
    class AverageRuntimeDeadline(BaseDeadlineReference):
        """A deadline that calculates the average runtime from past DAG runs."""

        DEFAULT_LIMIT = 10
        max_runs: int
        min_runs: int | None = None

        def __post_init__(self):
            if self.min_runs is None:
                self.min_runs = self.max_runs
            if self.min_runs < 1:
                raise ValueError("min_runs must be at least 1")

        @provide_session
        def _evaluate_with(self, *, session: Session, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            from airflow.models import DagRun

            dag_id = dagrun.dag_id

            # Get database dialect to use appropriate time difference calculation
            dialect = get_dialect_name(session)

            # Create database-specific expression for calculating duration in seconds
            duration_expr: ColumnElement[Any]
            if dialect == "postgresql":
                duration_expr = func.extract("epoch", DagRun.end_date - DagRun.start_date)
            elif dialect == "mysql":
                # Use TIMESTAMPDIFF to get exact seconds like PostgreSQL EXTRACT(epoch FROM ...)
                duration_expr = func.timestampdiff(text("SECOND"), DagRun.start_date, DagRun.end_date)
            elif dialect == "sqlite":
                duration_expr = (func.julianday(DagRun.end_date) - func.julianday(DagRun.start_date)) * 86400
            else:
                raise ValueError(f"Unsupported database dialect: {dialect}")

            # Query for completed DAG runs with both start and end dates
            # Order by logical_date descending to get most recent runs first
            query = (
                select(duration_expr)
                .filter(DagRun.dag_id == dag_id, DagRun.start_date.isnot(None), DagRun.end_date.isnot(None))
                .order_by(DagRun.logical_date.desc())
            )

            # Apply max_runs
            query = query.limit(self.max_runs)

            # Get all durations and calculate average
            durations: Sequence = session.execute(query).scalars().all()

            if len(durations) < cast("int", self.min_runs):
                logger.info(
                    "Only %d completed DAG runs found for dag_id: %s (need %d), skipping deadline creation",
                    len(durations),
                    dag_id,
                    self.min_runs,
                )
                return None
            # Convert to float to handle Decimal types from MySQL while preserving precision
            # Use Decimal arithmetic for higher precision, then convert to float
            from decimal import Decimal

            decimal_durations = [Decimal(str(d)) for d in durations]
            avg_seconds = float(sum(decimal_durations) / len(decimal_durations))
            logger.info(
                "Average runtime for dag_id %s (from %d runs): %.2f seconds",
                dag_id,
                len(durations),
                avg_seconds,
            )
            return timezone.utcnow() + timedelta(seconds=avg_seconds)

        def serialize_reference(self) -> dict:
            return {
                ReferenceModels.REFERENCE_TYPE_FIELD: self.reference_name,
                "max_runs": self.max_runs,
                "min_runs": self.min_runs,
            }

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            max_runs = reference_data.get("max_runs", cls.DEFAULT_LIMIT)
            min_runs = reference_data.get("min_runs", max_runs)
            if min_runs < 1:
                raise ValueError("min_runs must be at least 1")
            return cls(
                max_runs=max_runs,
                min_runs=min_runs,
            )


DeadlineReferenceType = ReferenceModels.BaseDeadlineReference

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
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from inspect import signature
from typing import TYPE_CHECKING, Any, Protocol, cast
from uuid import UUID

import uuid6
from sqlalchemy import Boolean, ForeignKey, Index, Integer, Uuid, and_, false, func, select, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from airflow._shared.observability.metrics import stats
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.exceptions import RemovedInAirflow4Warning
from airflow.models.base import Base, StringID
from airflow.models.callback import (
    Callback,
    ExecutorCallback,
    TriggererCallback,
)
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import provide_session
from airflow.utils.sqlalchemy import UtcDateTime, get_dialect_name, with_row_locks
from airflow.utils.state import CallbackState, State, TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql import ColumnElement

    from airflow.models.callback import CallbackDefinitionProtocol
    from airflow.models.dagbag import DBDagBag
    from airflow.models.dagrun import DagRun
    from airflow.models.deadline_alert import DeadlineAlert
    from airflow.serialization.definitions.dag import SerializedDAG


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

    # Set when the Deadline Alert is for a task. map_index is None when the deadline covers every
    # mapped instance of the task, and set when it belongs to a single task instance.
    task_id: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    map_index: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # The time after which the Deadline has passed and the callback should be triggered.
    deadline_time: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False)

    # Whether the deadline has been marked as missed by the scheduler
    missed: Mapped[bool] = mapped_column(Boolean, nullable=False)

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
        Index("deadline_task_id_dagrun_id_idx", task_id, dagrun_id, unique=False),
    )

    def __init__(
        self,
        deadline_time: datetime,
        callback: CallbackDefinitionProtocol,
        dagrun_id: int,
        deadline_alert_id: UUID | None,
        dag_id: str | None = None,
        bundle_name: str | None = None,
        task_id: str | None = None,
        map_index: int | None = None,
    ):
        super().__init__()
        self.deadline_time = deadline_time
        self.dagrun_id = dagrun_id
        self.task_id = task_id
        self.map_index = map_index
        self.missed = False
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
                if self.task_id:
                    task = self.task_id if self.map_index is None else f"{self.task_id}[{self.map_index}]"
                    return "Task", f"Dag: {dag_id} Run: {self.dagrun_id} Task: {task}"
                return "DagRun", f"Dag: {dag_id} Run: {self.dagrun_id}"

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
    def prune_finished_task_deadlines(
        cls, deadlines: Sequence[Deadline], *, dag_bag: DBDagBag, session: Session
    ) -> list[Deadline]:
        """
        Delete the expired task deadlines whose task finished in time and return the rest.

        A task deadline is met when every instance it covers, ignoring removed ones, succeeded or was
        skipped no later than the deadline. A task inside a loop is only finished once every loop around
        it has stopped, so the gate tasks of those loops must have finished in time too. Task deadlines
        are not removed when each task finishes, so this check runs once, when the deadline expires.

        :param deadlines: Expired deadlines that are not marked as missed yet.
        :param dag_bag: Dag bag to look up the loops around each task.
        :param session: Session to use.
        """
        from airflow.models import DagRun, TaskInstance
        from airflow.models.dag import DagModel
        from airflow.models.task_coordinates import enclosing_loop, enclosing_loop_of_group

        # (task_id, map_index) pairs each task deadline waits for; a map_index of None covers every instance.
        covered: dict[UUID, list[tuple[str, int | None]]] = {}
        dags: dict[int | None, SerializedDAG | None] = {}
        for deadline in deadlines:
            if (task_id := deadline.task_id) is None:
                continue
            covered[deadline.id] = [(task_id, deadline.map_index)]
            if deadline.dagrun_id not in dags:
                dags[deadline.dagrun_id] = dag_bag.get_dag_for_run(deadline.dagrun, session=session)
            dag = dags[deadline.dagrun_id]
            if dag is None or not dag.has_task(task_id):
                continue
            loop = enclosing_loop(dag.get_task(task_id))
            while loop is not None:
                covered[deadline.id].append((loop.gate_task_id, None))
                loop = enclosing_loop_of_group(loop.parent_group)
        if not covered:
            return list(deadlines)

        rows = session.execute(
            select(
                DagRun.id,
                TaskInstance.task_id,
                TaskInstance.map_index,
                TaskInstance.state,
                TaskInstance.end_date,
            )
            .join(DagRun, and_(TaskInstance.dag_id == DagRun.dag_id, TaskInstance.run_id == DagRun.run_id))
            .where(
                DagRun.id.in_({deadline.dagrun_id for deadline in deadlines if deadline.id in covered}),
                TaskInstance.task_id.in_({task_id for pairs in covered.values() for task_id, _ in pairs}),
            )
        ).all()
        task_instances = defaultdict(list)
        for dagrun_id, task_id, map_index, state, end_date in rows:
            if state != TaskInstanceState.REMOVED:
                task_instances[(dagrun_id, task_id)].append((map_index, state, end_date))

        missed = []
        for deadline in deadlines:
            if deadline.id not in covered:
                missed.append(deadline)
                continue
            finished_in_time = all(
                state in State.success_states and (end_date is None or end_date <= deadline.deadline_time)
                for task_id, map_index in covered[deadline.id]
                for ti_map_index, state, end_date in task_instances[(deadline.dagrun_id, task_id)]
                if map_index is None or ti_map_index == map_index
            )
            if not finished_in_time:
                missed.append(deadline)
                continue
            session.delete(deadline)
            team_name = (
                DagModel.get_team_name(deadline.dagrun.dag_id, session=session)
                if conf.getboolean("core", "multi_team")
                else None
            )
            stats.incr(
                "deadline_alerts.deadline_not_missed",
                tags=prune_dict(
                    {
                        "dag_id": deadline.dagrun.dag_id,
                        "dagrun_id": deadline.dagrun.run_id,
                        "task_id": deadline.task_id,
                        "team_name": team_name,
                    }
                ),
            )
        return missed

    def _task_context(self, dagrun: DagRun, session: Session) -> dict[str, Any] | None:
        """Describe the task instance this deadline belongs to, or None if it covers several."""
        from airflow.models.taskinstance import TaskInstance

        query = select(TaskInstance).where(
            TaskInstance.dag_id == dagrun.dag_id,
            TaskInstance.run_id == dagrun.run_id,
            TaskInstance.task_id == self.task_id,
        )
        if self.map_index is not None:
            query = query.where(TaskInstance.map_index == self.map_index)
        task_instances = session.scalars(query.limit(2)).all()
        if len(task_instances) != 1:
            return None
        ti = task_instances[0]
        return {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
            "state": None if ti.state is None else str(ti.state),
            "try_number": ti.try_number,
            "start_date": ti.start_date,
            "end_date": ti.end_date,
        }

    def handle_miss(self, session: Session):
        """Handle a missed deadline by queueing the callback."""
        from airflow.models.dag import DagModel  # Avoids circular import

        def get_simple_context():
            from airflow.api_fastapi.core_api.datamodels.dag_run import DAGRunResponse
            from airflow.models import DagRun

            # TODO: Use the TaskAPI from within Triggerer to fetch full context instead of sending this context
            #  from the scheduler

            # Fetch the DagRun from the database again to avoid errors when self.dagrun's relationship fields
            # are not in the current session.
            dagrun = session.get(DagRun, self.dagrun_id)

            context = {
                "dag_run": DAGRunResponse.model_validate(dagrun).model_dump(mode="json"),
                "deadline": {"id": str(self.id), "deadline_time": self.deadline_time},
            }
            if self.task_id:
                context["deadline"] |= {"task_id": self.task_id, "map_index": self.map_index}
                if (task_instance := self._task_context(dagrun, session)) is not None:
                    context["task_instance"] = task_instance
            return context

        def callback_data_with_context():
            data = self.callback.data.copy()
            kwargs = dict(data.get("kwargs") or {})
            kwargs["context"] = get_simple_context()
            data["kwargs"] = kwargs
            return data

        callback_failed = False
        if isinstance(self.callback, TriggererCallback):
            from airflow.api_fastapi.core_api.datamodels.common import find_reserved_keys

            data = callback_data_with_context()
            # The triggerer decodes the context with full serde, which rebuilds a value in either
            # encoding as an object, and strict serialize raises on the current one. Fail the
            # callback instead of queueing it: raising here would abort the scheduler loop, and the
            # deadline would be picked up and raise again on every restart.
            if found := find_reserved_keys(data["kwargs"]["context"], root="context"):
                _, keys = found
                logger.error(
                    "Not queueing the callback of deadline %s for Dag %s, run %s: its context holds "
                    "reserved serialization keys %s",
                    self.id,
                    self.dagrun.dag_id,
                    self.dagrun.run_id,
                    ", ".join(keys),
                )
                self.callback.state = CallbackState.FAILED
                self.callback.output = (
                    f"Not queued: the callback context holds reserved serialization keys {', '.join(keys)}"
                )
                callback_failed = True
            else:
                self.callback.data = data
                self.callback.queue(session=session)
            session.add(self.callback)
            session.flush()

        elif isinstance(self.callback, ExecutorCallback):
            data = callback_data_with_context()
            data["deadline_id"] = str(self.id)
            data["dag_run_id"] = str(self.dagrun.id)
            data["dag_id"] = self.dagrun.dag_id
            self.callback.data = data

            self.callback.state = CallbackState.PENDING
            session.add(self.callback)
            session.flush()

        else:
            raise TypeError(f"Unknown Callback type: {type(self.callback).__name__}")

        self.missed = True
        session.add(self)

        team_name = (
            DagModel.get_team_name(self.dagrun.dag_id, session=session)
            if conf.getboolean("core", "multi_team")
            else None
        )
        stats.incr(
            "deadline_alerts.deadline_missed",
            tags=prune_dict(
                {
                    "dag_id": self.dagrun.dag_id,
                    "dagrun_id": self.dagrun.run_id,
                    "task_id": self.task_id,
                    "team_name": team_name,
                }
            ),
        )
        if callback_failed:
            stats.incr(
                **self.callback.get_metric_info(
                    CallbackState.FAILED, self.callback.output, team_name=team_name
                )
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

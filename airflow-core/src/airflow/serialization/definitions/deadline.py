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
from dataclasses import dataclass
from datetime import datetime, timedelta
from inspect import isclass, signature
from typing import TYPE_CHECKING, Any

import attrs
from sqlalchemy import select

from airflow._shared.timezones import timezone
from airflow.exceptions import RemovedInAirflow4Warning
from airflow.models.deadline import (
    DAGRUN_CREATED_TIMING,
    DAGRUN_EXECUTION_STARTED_TIMING,
    DAGRUN_QUEUED_TIMING,
    _get_evaluation_kwargs,
    classproperty,
)
from airflow.models.variable import Variable
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.sqlalchemy import get_dialect_name

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy import ColumnElement
    from sqlalchemy.orm import Session

    from airflow.models.deadline import DeadlineDagRunProtocol

logger = logging.getLogger(__name__)


def get_recent_run_durations(dag_id: str, max_runs: int, *, session: Session) -> Sequence[Any]:
    """Query durations (in seconds) of the most recent successful DagRuns for a Dag."""
    from sqlalchemy import func, text

    from airflow.models import DagRun
    from airflow.utils.state import DagRunState

    dialect = get_dialect_name(session)

    duration_expr: ColumnElement[Any]
    if dialect == "postgresql":
        duration_expr = func.extract("epoch", DagRun.end_date - DagRun.start_date)
    elif dialect == "mysql":
        duration_expr = func.timestampdiff(text("SECOND"), DagRun.start_date, DagRun.end_date)
    elif dialect == "sqlite":
        duration_expr = (func.julianday(DagRun.end_date) - func.julianday(DagRun.start_date)) * 86400
    else:
        raise ValueError(f"Unsupported database dialect: {dialect}")

    # Only SUCCESSFUL runs represent a "normal" runtime. A run that failed fast or hung
    # before failing would otherwise skew the average and produce a misleading deadline
    # (too short -> spurious misses, or too long -> real slowness never trips it).
    query = (
        select(duration_expr)
        .filter(
            DagRun.dag_id == dag_id,
            DagRun.state == DagRunState.SUCCESS,
            DagRun.start_date.isnot(None),
            DagRun.end_date.isnot(None),
        )
        .order_by(DagRun.logical_date.desc())
        .limit(max_runs)
    )

    return session.execute(query).scalars().all()


class DeadlineAlertFields:
    """
    Define field names used in DeadlineAlert serialization/deserialization.

    These constants provide a single source of truth for the field names used when
    serializing DeadlineAlert instances to and from their dictionary representation.
    """

    NAME = "name"
    REFERENCE = "reference"
    INTERVAL = "interval"
    CALLBACK = "callback"


class SerializedReferenceModels:
    """
    Store the implementations for the different Deadline References.

    :meta private:
    """

    REFERENCE_TYPE_FIELD = "reference_type"

    @classmethod
    def is_builtin_reference(cls, ref_name: str) -> bool:
        """Check if a reference type is a built-in reference."""
        return any(
            r.__name__ == ref_name
            for r in vars(cls).values()
            if isclass(r) and issubclass(r, cls.SerializedBaseDeadlineReference)
        )

    @classmethod
    def get_reference_class(cls, reference_name: str) -> type[SerializedBaseDeadlineReference]:
        """
        Get a reference class by its name.

        :param reference_name: The name of the reference class to find
        """
        try:
            return next(
                ref_class
                for name, ref_class in vars(cls).items()
                if isinstance(ref_class, type)
                and issubclass(ref_class, cls.SerializedBaseDeadlineReference)
                and ref_class.__name__ == reference_name
            )
        except StopIteration:
            raise ValueError(f"No reference class found with name: {reference_name}")

    class SerializedBaseDeadlineReference(LoggingMixin, ABC):
        """Base class for all serialized Deadline implementations."""

        evaluation_timing: str = DAGRUN_CREATED_TIMING

        @classproperty
        def reference_name(cls: Any) -> str:
            return cls.__name__

        def evaluate_with(self, *, interval: timedelta, **kwargs: Any) -> datetime | None:
            """Evaluate this deadline with the supplied context."""
            evaluation_kwargs = _get_evaluation_kwargs(self, self._evaluate_with, kwargs)
            base_time = self._evaluate_with(**evaluation_kwargs)
            return base_time + interval if base_time is not None else None

        @abstractmethod
        def _evaluate_with(self, *, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            """Must be implemented by subclasses to perform the actual evaluation."""
            raise NotImplementedError

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            """
            Deserialize a reference type from its dictionary representation.

            :param reference_data: Dictionary containing serialized reference data.
            """
            return cls()

        def serialize_reference(self) -> dict:
            """Serialize this reference type into a dictionary representation."""
            return {SerializedReferenceModels.REFERENCE_TYPE_FIELD: self.reference_name}

        def __eq__(self, other) -> bool:
            if not isinstance(other, SerializedReferenceModels.SerializedBaseDeadlineReference):
                return NotImplemented("Comparison not implemented for other types.")
            return self.serialize_reference() == other.serialize_reference()

        def __hash__(self) -> int:
            return hash(frozenset(self.serialize_reference().items()))

    @dataclass
    class FixedDatetimeDeadline(SerializedBaseDeadlineReference):
        """A deadline that always returns a fixed datetime."""

        _datetime: datetime

        def _evaluate_with(self, **kwargs: Any) -> datetime | None:
            return self._datetime

        def serialize_reference(self) -> dict:
            return {
                SerializedReferenceModels.REFERENCE_TYPE_FIELD: self.reference_name,
                "datetime": self._datetime.timestamp(),
            }

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            return cls(_datetime=timezone.from_timestamp(reference_data["datetime"]))

    class DagRunLogicalDateDeadline(SerializedBaseDeadlineReference):
        """A deadline that returns a DagRun's logical date."""

        def _evaluate_with(self, *, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            return dagrun.logical_date

    class DagRunQueuedAtDeadline(SerializedBaseDeadlineReference):
        """A deadline that returns when a DagRun was queued."""

        evaluation_timing: str = DAGRUN_QUEUED_TIMING

        def _evaluate_with(self, *, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            return dagrun.queued_at

    class DagRunExecutionStartedDeadline(SerializedBaseDeadlineReference):
        """A deadline reference based on when the DagRun enters the running state."""

        evaluation_timing: str = DAGRUN_EXECUTION_STARTED_TIMING

        def _evaluate_with(self, *, dagrun: DeadlineDagRunProtocol) -> datetime | None:
            return dagrun.start_date

    @dataclass
    class AverageRuntimeDeadline(SerializedBaseDeadlineReference):
        """A deadline that calculates the average runtime from past DAG runs."""

        DEFAULT_LIMIT = 10
        max_runs: int
        min_runs: int | None = None

        def __post_init__(self):
            if self.min_runs is None:
                self.min_runs = self.max_runs
            if self.min_runs < 1:
                raise ValueError("min_runs must be at least 1")

        def _evaluate_with(
            self,
            *,
            dagrun: DeadlineDagRunProtocol,
            durations: Sequence[Any] = (),
        ) -> datetime | None:
            dag_id = dagrun.dag_id

            min_runs = self.min_runs or 0
            if len(durations) < min_runs:
                logger.info(
                    "Not enough completed runs to calculate average runtime for dag_id=%s "
                    "(found %d, need %d)",
                    dag_id,
                    len(durations),
                    min_runs,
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
                SerializedReferenceModels.REFERENCE_TYPE_FIELD: self.reference_name,
                "max_runs": self.max_runs,
                "min_runs": self.min_runs,
            }

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            return cls(max_runs=reference_data["max_runs"], min_runs=reference_data.get("min_runs"))

    class SerializedCustomReference(SerializedBaseDeadlineReference):
        """
        Wrapper for custom deadline references.

        This class dynamically delegates to the wrapped reference's evaluation logic.
        """

        def __init__(self, inner_ref):
            self.inner_ref = inner_ref
            self.evaluation_timing = getattr(inner_ref, "evaluation_timing", DAGRUN_CREATED_TIMING)

        @property
        def reference_name(self) -> str:
            return self.inner_ref.reference_name

        def evaluate_with(self, *, interval: timedelta, **kwargs: Any) -> datetime | None:
            """Evaluate the wrapped custom reference with the supplied context."""
            # Deprecated compat shim for custom references that still accept `session`.
            params = signature(self.inner_ref._evaluate_with).parameters
            has_session_param = "session" in params
            has_var_kwargs = any(p.kind is p.VAR_KEYWORD for p in params.values())
            required_kwargs = getattr(self.inner_ref, "required_kwargs", None)
            requests_session_via_required = required_kwargs is not None and "session" in required_kwargs

            if has_session_param:
                warnings.warn(
                    "The `session` parameter in `_evaluate_with()` is deprecated and will be removed in "
                    "Airflow 4.0. Remove `session` from your `_evaluate_with()` signature.",
                    RemovedInAirflow4Warning,
                    stacklevel=2,
                )
            if has_session_param or requests_session_via_required:
                kwargs = {**kwargs, "session": None}

            evaluation_kwargs = _get_evaluation_kwargs(self.inner_ref, self.inner_ref._evaluate_with, kwargs)

            if has_session_param or (requests_session_via_required and has_var_kwargs):
                evaluation_kwargs["session"] = None
            else:
                evaluation_kwargs.pop("session", None)

            if (
                ("dagrun" in params or has_var_kwargs)
                and "dagrun" not in evaluation_kwargs
                and "dagrun" in kwargs
            ):
                evaluation_kwargs["dagrun"] = kwargs["dagrun"]

            deadline = self.inner_ref._evaluate_with(**evaluation_kwargs)
            return deadline + interval if deadline is not None else None

        def _evaluate_with(self, **kwargs: Any) -> datetime | None:
            return self.inner_ref._evaluate_with(**kwargs)

        def serialize_reference(self) -> dict:
            return self.inner_ref.serialize_reference()

        @classmethod
        def deserialize_reference(cls, reference_data: dict):
            from airflow.serialization.helpers import find_registered_custom_deadline_reference

            class_path = reference_data.get("__class_path")
            if not class_path:
                raise ValueError(
                    "Cannot deserialize deadline reference: unrecognized reference_type "
                    f"{reference_data.get(SerializedReferenceModels.REFERENCE_TYPE_FIELD)!r} with no "
                    "'__class_path' to import. The stored reference is corrupt, from a newer "
                    "Airflow version, or references a custom class whose plugin is no longer installed."
                )
            custom_class = find_registered_custom_deadline_reference(class_path)
            inner_ref = custom_class.deserialize_reference(reference_data)
            return cls(inner_ref)

        def __eq__(self, other) -> bool:
            if not isinstance(other, SerializedReferenceModels.SerializedCustomReference):
                return False
            return self.inner_ref == other.inner_ref

        def __hash__(self) -> int:
            return hash(self.inner_ref)

    class TYPES:
        """Collection of SerializedDeadlineReference types for type checking."""

        # Deadlines that should be created when the DagRun is created.
        DAGRUN_CREATED: tuple = ()

        # Deadlines that should be created when the DagRun is queued.
        DAGRUN_QUEUED: tuple = ()

        # Deadlines that should be created when the DagRun starts running.
        DAGRUN_EXECUTION_STARTED: tuple = ()

        # All DagRun-related deadline types.
        DAGRUN: tuple = ()


SerializedReferenceModels.TYPES.DAGRUN_CREATED = (
    SerializedReferenceModels.DagRunLogicalDateDeadline,
    SerializedReferenceModels.FixedDatetimeDeadline,
    SerializedReferenceModels.AverageRuntimeDeadline,
)
SerializedReferenceModels.TYPES.DAGRUN_QUEUED = (SerializedReferenceModels.DagRunQueuedAtDeadline,)
SerializedReferenceModels.TYPES.DAGRUN_EXECUTION_STARTED = (
    SerializedReferenceModels.DagRunExecutionStartedDeadline,
)
SerializedReferenceModels.TYPES.DAGRUN = (
    *SerializedReferenceModels.TYPES.DAGRUN_CREATED,
    *SerializedReferenceModels.TYPES.DAGRUN_QUEUED,
    *SerializedReferenceModels.TYPES.DAGRUN_EXECUTION_STARTED,
    SerializedReferenceModels.SerializedCustomReference,
)


@attrs.define(frozen=True)
class SerializedVariableInterval:
    """Core-side serialized representation of a variable-backed deadline interval."""

    key: str

    def resolve(self, *, session: Session | None = None) -> timedelta:
        """
        Get the Airflow Variable and return it as a ``timedelta``.

        :param session: Existing SQLAlchemy Session. Callers holding an open transaction must pass it.
        """
        try:
            value = Variable.get(self.key, session=session)
        except KeyError as e:
            raise ValueError(f"VariableInterval '{self.key}' not found") from e

        try:
            seconds = int(value)
        except (TypeError, ValueError) as e:
            raise ValueError(
                f"VariableInterval '{self.key}' must be an integer (seconds), got: {value!r}"
            ) from e

        try:
            return timedelta(seconds=seconds)
        except OverflowError as e:
            # ``timedelta`` raises OverflowError, which is not a ValueError, so callers
            # inspecting for a bad interval would otherwise miss it.
            raise ValueError(
                f"VariableInterval '{self.key}' is too large to be a valid interval: {seconds} seconds"
            ) from e


@attrs.define
class SerializedDeadlineAlert:
    """Serialized representation of a deadline alert."""

    reference: SerializedReferenceModels.SerializedBaseDeadlineReference
    interval: timedelta | SerializedVariableInterval
    callback: Any
    name: str | None = None

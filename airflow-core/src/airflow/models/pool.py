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

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import UUID

from sqlalchemy import (
    Boolean,
    ForeignKey,
    Integer,
    String,
    Text,
    and_,
    case,
    exists,
    func,
    inspect,
    or_,
    select,
)
from sqlalchemy.orm import InstanceState, Mapped, mapped_column

from airflow._shared.observability.metrics.stats import normalize_name_for_stats
from airflow.exceptions import AirflowException, PoolNotFound
from airflow.models.base import Base
from airflow.ti_deps.dependencies_states import EXECUTION_STATES
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import get_dialect_name, with_row_locks
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm.session import Session
    from sqlalchemy.sql import Select
    from sqlalchemy.sql.elements import ColumnElement

    from airflow.models.taskinstance import TaskInstance

logger = logging.getLogger(__name__)


def normalize_pool_name_for_stats(name: str) -> str:
    """
    Normalize pool name for stats reporting by replacing invalid characters.

    This is a convenience wrapper around normalize_name_for_stats that provides
    a pool-specific warning message.

    :param name: The pool name to normalize
    :return: Normalized pool name safe for stats reporting
    """
    normalized = normalize_name_for_stats(name, log_warning=False)
    if normalized != name:
        logger.warning(
            "Pool name '%s' contains invalid characters for stats reporting. "
            "Reporting stats with normalized name '%s'. "
            "Consider renaming the pool to avoid this warning.",
            name,
            normalized,
        )
    return normalized


def _has_hitl_detail(ti: TaskInstance, *, session: Session) -> bool:
    """Return whether ``ti`` has a ``hitl_detail`` row without triggering ``lazy='raise'``."""
    from airflow.models.hitl import HITLDetail

    insp: Any = inspect(ti, raiseerr=False)
    if isinstance(insp, InstanceState):
        if "hitl_detail" not in insp.unloaded:
            return ti.hitl_detail is not None
        if ti.id is None:
            return False
        return bool(session.scalar(select(exists().where(HITLDetail.ti_id == ti.id))))

    ti_id = getattr(ti, "id", None)
    if isinstance(ti_id, UUID):
        return bool(session.scalar(select(exists().where(HITLDetail.ti_id == ti_id))))
    return False


class PoolStats(TypedDict):
    """Dictionary containing Pool Stats."""

    total: int | float  # Note: float("inf") is used to mark infinite slots
    running: int
    deferred: int
    queued: int
    open: int | float  # Note: float("inf") is used to mark infinite slots
    scheduled: int


class Pool(Base):
    """the class to get Pool info."""

    __tablename__ = "slot_pool"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    pool: Mapped[str | None] = mapped_column(String(256), unique=True, nullable=True)
    # -1 for infinite
    slots: Mapped[int] = mapped_column(Integer, default=0)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    include_deferred: Mapped[bool] = mapped_column(Boolean, nullable=False)
    team_name: Mapped[str | None] = mapped_column(
        String(50), ForeignKey("team.name", ondelete="SET NULL"), nullable=True
    )

    DEFAULT_POOL_NAME = "default_pool"

    def __repr__(self):
        return str(self.pool)

    @staticmethod
    @provide_session
    def get_pools(*, session: Session = NEW_SESSION) -> Sequence[Pool]:
        """Get all pools."""
        return session.scalars(select(Pool)).all()

    @staticmethod
    @provide_session
    def get_pool(pool_name: str, *, session: Session = NEW_SESSION) -> Pool | None:
        """
        Get the Pool with specific pool name from the Pools.

        :param pool_name: The pool name of the Pool to get.
        :param session: SQLAlchemy ORM Session
        :return: the pool object
        """
        return session.scalar(select(Pool).where(Pool.pool == pool_name))

    @staticmethod
    @provide_session
    def get_default_pool(*, session: Session = NEW_SESSION) -> Pool | None:
        """
        Get the Pool of the default_pool from the Pools.

        :param session: SQLAlchemy ORM Session
        :return: the pool object
        """
        return Pool.get_pool(Pool.DEFAULT_POOL_NAME, session=session)

    @staticmethod
    def get_default_team_pool_name(team_name: str) -> str:
        return f"default_pool_{team_name}"

    @staticmethod
    @provide_session
    def create_or_update_pool(
        name: str,
        slots: int,
        description: str,
        include_deferred: bool,
        *,
        team_name: str | None = None,
        session: Session = NEW_SESSION,
    ) -> Pool:
        """Create a pool with given parameters or update it if it already exists."""
        from airflow.configuration import conf

        if not name:
            raise ValueError("Pool name must not be empty")

        if team_name and not conf.getboolean("core", "multi_team"):
            raise ValueError(
                "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            )

        pool = session.scalar(select(Pool).filter_by(pool=name))
        if pool is None:
            pool = Pool(
                pool=name,
                slots=slots,
                description=description,
                include_deferred=include_deferred,
                team_name=team_name,
            )
            session.add(pool)
        else:
            pool.slots = slots
            pool.description = description
            pool.include_deferred = include_deferred
            pool.team_name = team_name

        return pool

    @staticmethod
    @provide_session
    def delete_pool(name: str, *, session: Session = NEW_SESSION) -> Pool:
        """Delete pool by a given name."""
        if name == Pool.DEFAULT_POOL_NAME:
            raise AirflowException(f"{Pool.DEFAULT_POOL_NAME} cannot be deleted")

        pool = session.scalar(select(Pool).filter_by(pool=name))
        if pool is None:
            raise PoolNotFound(f"Pool '{name}' doesn't exist")

        session.delete(pool)

        return pool

    @staticmethod
    @provide_session
    def slots_stats(
        *,
        lock_rows: bool = False,
        pool_names: Sequence[str] | None = None,
        include_scheduled: bool = True,
        session: Session = NEW_SESSION,
    ) -> dict[str, PoolStats]:
        """
        Get Pool stats (Number of Running, Queued, Open & Total tasks).

        If ``lock_rows`` is True, and the database engine in use supports the ``NOWAIT`` syntax, then a
        non-blocking lock will be attempted -- if the lock is not available then SQLAlchemy will throw an
        OperationalError.

        :param lock_rows: Should we attempt to obtain a row-level lock on all the Pool rows returns
        :param pool_names: Pool names to include. If ``None``, include all pools.
        :param include_scheduled: Whether to count all SCHEDULED task instances in ``scheduled``.
            When ``False``, ``scheduled`` is 0 and only post-deferral resuming SCHEDULED task instances
            in ``include_deferred`` pools are queried so ``open`` remains accurate without scanning the
            SCHEDULED backlog of other pools.
        :param session: SQLAlchemy ORM Session
        """
        from airflow.models.hitl import HITLDetail  # Avoid circular import
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        pools: dict[str, PoolStats] = {}
        pool_includes_deferred: dict[str, bool] = {}

        query = select(Pool.pool, Pool.slots, Pool.include_deferred)
        if pool_names is not None:
            query = query.where(Pool.pool.in_(pool_names))

        if lock_rows:
            query = with_row_locks(query, session=session, nowait=True)

        pool_rows = session.execute(query)
        for pool_name, total_slots_in, include_deferred in pool_rows:
            if pool_name is None:
                continue
            total_slots = float("inf") if total_slots_in == -1 else total_slots_in
            pools[pool_name] = PoolStats(
                total=total_slots, running=0, queued=0, open=0, deferred=0, scheduled=0
            )
            pool_includes_deferred[pool_name] = include_deferred

        include_deferred_pools = [
            pool_name for pool_name, include_deferred in pool_includes_deferred.items() if include_deferred
        ]
        allowed_execution_states = EXECUTION_STATES | {TaskInstanceState.DEFERRED}
        if include_scheduled:
            allowed_execution_states |= {TaskInstanceState.SCHEDULED}

        use_pool_join = pool_names is not None or get_dialect_name(session) == "mysql"
        count_resuming_separately = include_scheduled and bool(include_deferred_pools)
        deferred_pool_filter = (
            Pool.include_deferred.is_(True)
            if use_pool_join
            else TaskInstance.pool.in_(include_deferred_pools)
        )

        if include_scheduled or not include_deferred_pools:
            state_filter: ColumnElement[bool] = TaskInstance.state.in_(allowed_execution_states)
        else:
            # The outer state guard keeps the predicate indexable on MySQL, where the cross-table
            # OR alone would prevent folding state into an index range.
            state_filter = and_(
                TaskInstance.state.in_(allowed_execution_states | {TaskInstanceState.SCHEDULED}),
                or_(
                    TaskInstance.state.in_(allowed_execution_states),
                    and_(deferred_pool_filter, Pool.get_resuming_scheduled_filter()),
                ),
            )

        resuming_scheduled_sum = func.sum(
            case(
                (
                    and_(
                        deferred_pool_filter,
                        TaskInstance.state == TaskInstanceState.SCHEDULED,
                        TaskInstance.next_method.is_not(None),
                        HITLDetail.ti_id.is_(None),
                    ),
                    TaskInstance.pool_slots,
                ),
                else_=0,
            )
        )

        # MySQL plans the pool-first join more efficiently for unfiltered statistics. On other
        # databases it adds work to the scheduler critical section without reducing query count.
        state_count_query: Select[Any]
        if not use_pool_join:
            if count_resuming_separately:
                state_count_query = (
                    select(
                        TaskInstance.pool,
                        TaskInstance.state,
                        func.sum(TaskInstance.pool_slots),
                        resuming_scheduled_sum,
                    )
                    .select_from(TaskInstance)
                    .outerjoin(
                        HITLDetail,
                        and_(
                            HITLDetail.ti_id == TaskInstance.id,
                            TaskInstance.state == TaskInstanceState.SCHEDULED,
                            TaskInstance.next_method.is_not(None),
                        ),
                    )
                    .filter(state_filter)
                    .group_by(TaskInstance.pool, TaskInstance.state)
                )
            else:
                state_count_query = (
                    select(TaskInstance.pool, TaskInstance.state, func.sum(TaskInstance.pool_slots))
                    .filter(state_filter)
                    .group_by(TaskInstance.pool, TaskInstance.state)
                )
        else:
            if count_resuming_separately:
                state_count_query = (
                    select(
                        Pool.pool,
                        TaskInstance.state,
                        func.sum(TaskInstance.pool_slots),
                        resuming_scheduled_sum,
                    )
                    .select_from(Pool)
                    .join(TaskInstance, TaskInstance.pool == Pool.pool)
                    .outerjoin(
                        HITLDetail,
                        and_(
                            HITLDetail.ti_id == TaskInstance.id,
                            TaskInstance.state == TaskInstanceState.SCHEDULED,
                            TaskInstance.next_method.is_not(None),
                        ),
                    )
                    .filter(state_filter)
                    .group_by(Pool.pool, TaskInstance.state)
                )
            else:
                state_count_query = (
                    select(Pool.pool, TaskInstance.state, func.sum(TaskInstance.pool_slots))
                    .join(TaskInstance, TaskInstance.pool == Pool.pool)
                    .filter(state_filter)
                    .group_by(Pool.pool, TaskInstance.state)
                )
            if pool_names is not None:
                state_count_query = state_count_query.filter(
                    Pool.pool.in_(pool_names),
                    TaskInstance.pool.in_(pool_names),
                )
        state_count_by_pool = session.execute(state_count_query)

        resuming_scheduled_by_pool: dict[str, int] = {}

        # calculate queued and running metrics
        for row in state_count_by_pool:
            pool_name, state, decimal_count = row[0], row[1], row[2]
            # Some databases return decimal.Decimal here.
            count = int(decimal_count)

            stats_dict: PoolStats | None = pools.get(pool_name)
            if not stats_dict:
                continue
            # TypedDict key must be a string literal, so we use if-statements to set value
            if state == TaskInstanceState.RUNNING:
                stats_dict["running"] = count
            elif state == TaskInstanceState.QUEUED:
                stats_dict["queued"] = count
            elif state == TaskInstanceState.DEFERRED:
                stats_dict["deferred"] = count
            elif state == TaskInstanceState.SCHEDULED:
                if include_scheduled:
                    stats_dict["scheduled"] = count
                    if count_resuming_separately:
                        resuming_scheduled_by_pool[pool_name] = int(row[3] or 0)
                else:
                    # When include_scheduled is False, only post-deferral resuming SCHEDULED TIs
                    # in include_deferred pools are queried so open reflects their held slots.
                    resuming_scheduled_by_pool[pool_name] = count
            else:
                raise AirflowException(f"Unexpected state. Expected values: {allowed_execution_states}.")

        # calculate open metric
        for pool_name, stats_dict in pools.items():
            stats_dict["open"] = stats_dict["total"] - stats_dict["running"] - stats_dict["queued"]
            if pool_includes_deferred[pool_name]:
                stats_dict["open"] -= stats_dict["deferred"] + resuming_scheduled_by_pool.get(pool_name, 0)

        return pools

    def to_json(self) -> dict[str, Any]:
        """
        Get the Pool in a json structure.

        :return: the pool object in json format
        """
        return {
            "id": self.id,
            "pool": self.pool,
            "slots": self.slots,
            "description": self.description,
            "include_deferred": self.include_deferred,
            "team": self.team_name,
        }

    @staticmethod
    def get_resuming_scheduled_filter() -> ColumnElement[bool]:
        """
        Return SQL predicate for post-deferral SCHEDULED task instances.

        Excludes HITL tasks (identified by a ``hitl_detail`` row): ``AWAITING_INPUT`` tasks never hold
        a pool slot while waiting for human input, so resuming from HITL must not be treated as
        already occupying a slot.
        """
        from airflow.models.hitl import HITLDetail  # Avoid circular import
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        return and_(
            TaskInstance.state == TaskInstanceState.SCHEDULED,
            TaskInstance.next_method.is_not(None),
            ~exists().where(HITLDetail.ti_id == TaskInstance.id),
        )

    @provide_session
    def is_ti_occupying_slot(self, ti: TaskInstance, *, session: Session = NEW_SESSION) -> bool:
        """Return whether ``ti`` currently holds a slot in this pool."""
        if ti.state in self.get_occupied_states():
            return True
        if not self.include_deferred or ti.state != TaskInstanceState.SCHEDULED or ti.next_method is None:
            return False
        return not _has_hitl_detail(ti, session=session)

    @provide_session
    def occupied_slots(self, *, session: Session = NEW_SESSION) -> int:
        """
        Get the number of slots used by running/queued tasks at the moment.

        :param session: SQLAlchemy ORM Session
        :return: the used number of slots
        """
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        occupied_states = self.get_occupied_states()
        state_filter: ColumnElement[bool] = TaskInstance.state.in_(occupied_states)
        if self.include_deferred:
            state_filter = or_(state_filter, Pool.get_resuming_scheduled_filter())

        return int(
            session.scalar(
                select(func.sum(TaskInstance.pool_slots))
                .filter(TaskInstance.pool == self.pool)
                .filter(state_filter)
            )
            or 0
        )

    def get_occupied_states(self):
        if self.include_deferred:
            return EXECUTION_STATES | {
                TaskInstanceState.DEFERRED,
            }
        return EXECUTION_STATES

    @provide_session
    def running_slots(self, *, session: Session = NEW_SESSION) -> int:
        """
        Get the number of slots used by running tasks at the moment.

        :param session: SQLAlchemy ORM Session
        :return: the used number of slots
        """
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        return int(
            session.scalar(
                select(func.sum(TaskInstance.pool_slots))
                .filter(TaskInstance.pool == self.pool)
                .filter(TaskInstance.state == TaskInstanceState.RUNNING)
            )
            or 0
        )

    @provide_session
    def queued_slots(self, *, session: Session = NEW_SESSION) -> int:
        """
        Get the number of slots used by queued tasks at the moment.

        :param session: SQLAlchemy ORM Session
        :return: the used number of slots
        """
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        return int(
            session.scalar(
                select(func.sum(TaskInstance.pool_slots))
                .filter(TaskInstance.pool == self.pool)
                .filter(TaskInstance.state == TaskInstanceState.QUEUED)
            )
            or 0
        )

    @provide_session
    def scheduled_slots(self, *, session: Session = NEW_SESSION) -> int:
        """
        Get the number of slots scheduled at the moment.

        :param session: SQLAlchemy ORM Session
        :return: the number of scheduled slots
        """
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        return int(
            session.scalar(
                select(func.sum(TaskInstance.pool_slots))
                .filter(TaskInstance.pool == self.pool)
                .filter(TaskInstance.state == TaskInstanceState.SCHEDULED)
            )
            or 0
        )

    @provide_session
    def deferred_slots(self, *, session: Session = NEW_SESSION) -> int:
        """
        Get the number of slots deferred at the moment.

        :param session: SQLAlchemy ORM Session
        :return: the number of deferred slots
        """
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        return int(
            session.scalar(
                select(func.sum(TaskInstance.pool_slots)).where(
                    TaskInstance.pool == self.pool,
                    TaskInstance.state == TaskInstanceState.DEFERRED,
                )
            )
            or 0
        )

    @provide_session
    def open_slots(self, *, session: Session = NEW_SESSION) -> float:
        """
        Get the number of slots open at the moment.

        :param session: SQLAlchemy ORM Session
        :return: the number of slots
        """
        if self.slots == -1:
            return float("inf")
        return self.slots - self.occupied_slots(session=session)

    @staticmethod
    @provide_session
    def get_name_to_team_name_mapping(
        pool_names: list[str], *, session: Session = NEW_SESSION
    ) -> dict[str, str | None]:
        stmt = select(Pool.pool, Pool.team_name).where(Pool.pool.in_(pool_names))
        return {pool: team_name for pool, team_name in session.execute(stmt) if pool is not None}

    @staticmethod
    @provide_session
    def get_include_deferred_pool_names(
        pool_names: Sequence[str], *, session: Session = NEW_SESSION
    ) -> set[str]:
        """Return the subset of ``pool_names`` configured with ``include_deferred=True``."""
        if not pool_names:
            return set()
        stmt = select(Pool.pool).where(Pool.pool.in_(pool_names), Pool.include_deferred.is_(True))
        return {pool for pool in session.scalars(stmt) if pool is not None}

    @staticmethod
    @provide_session
    def get_resuming_scheduled_slots(
        pool_names: Sequence[str], *, session: Session = NEW_SESSION
    ) -> dict[str, int]:
        """Return summed ``pool_slots`` of post-deferral resuming SCHEDULED TIs per pool."""
        from airflow.models.taskinstance import TaskInstance  # Avoid circular import

        if not pool_names:
            return {}
        stmt = (
            select(Pool.pool, func.sum(TaskInstance.pool_slots))
            .join(TaskInstance, TaskInstance.pool == Pool.pool)
            .where(
                Pool.pool.in_(pool_names),
                TaskInstance.pool.in_(pool_names),
                Pool.get_resuming_scheduled_filter(),
            )
            .group_by(Pool.pool)
        )
        return {
            pool_name: int(slot_sum or 0)
            for pool_name, slot_sum in session.execute(stmt)
            if pool_name is not None
        }

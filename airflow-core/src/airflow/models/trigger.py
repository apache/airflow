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

import datetime
import json
import logging
from collections.abc import Callable, Iterable
from enum import Enum
from functools import singledispatch
from traceback import format_exception
from typing import TYPE_CHECKING, Any, NamedTuple

from sqlalchemy import (
    JSON,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    and_,
    case,
    delete,
    func,
    or_,
    select,
    update,
)
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.ext.associationproxy import association_proxy
from sqlalchemy.orm import Mapped, Session, mapped_column, relationship, selectinload
from sqlalchemy.sql.functions import coalesce

from airflow._shared.state import AssetScope
from airflow._shared.timezones import timezone
from airflow.assets.manager import asset_manager
from airflow.configuration import conf
from airflow.models.asset import AssetModel, AssetWatcherModel
from airflow.models.base import Base, StringID
from airflow.models.taskinstance import TaskInstance
from airflow.serialization.enums import stringify_encoding_keys
from airflow.state.metastore import set_watcher_asset_state_store
from airflow.triggers.base import AssetTriggerEvent, BaseTaskEndEvent
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import (
    UtcDateTime,
    get_dialect_name,
    is_deadlock_error,
    is_lock_not_available_error,
    with_row_locks,
)
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from pydantic import JsonValue
    from sqlalchemy import Row
    from sqlalchemy.sql import ColumnElement, Select

    from airflow.models.dagbag import DBDagBag
    from airflow.triggers.base import BaseTrigger, TriggerEvent

TRIGGER_FAIL_REPR = "__fail__"
"""String value to represent trigger failure.

Internal use only.

:meta private:
"""

log = logging.getLogger(__name__)


class RecordedFailure(NamedTuple):
    """
    A trigger failure, as recorded on its trigger row.

    :meta private:
    """

    consecutive_failures: int
    # Exception type and message only, already redacted and truncated
    error: str


class TriggerKind(str, Enum):
    """What a trigger runs for, worked out from what it is used by rather than stored."""

    TASK = "task"
    CALLBACK = "callback"
    ASSET_WATCHER = "asset_watcher"


class TriggerStatus(str, Enum):
    """How a trigger is doing, worked out the same way for every kind from its row and its triggerer's heartbeat."""

    # pending: not picked up yet. running: on a live triggerer and not failed since it last recovered.
    # failing: on a live triggerer and failed since it last recovered. orphaned: its triggerer stopped
    # sending heartbeats; another triggerer will take it. finished: unreferenced, failed, and kept for the
    # failure-retention window; it is never run again and is then deleted. paused: all asset watchers on the
    # trigger are paused.
    PENDING = "pending"
    RUNNING = "running"
    FAILING = "failing"
    ORPHANED = "orphaned"
    FINISHED = "finished"
    PAUSED = "paused"


def get_triggerer_alive_clauses(health_check_threshold: float) -> tuple[ColumnElement[bool], ...]:
    """Conditions under which a triggerer job still owns its triggers; otherwise any triggerer may take them."""
    from airflow.jobs.job import Job  # To avoid circular import

    return (
        Job.end_date.is_(None),
        Job.latest_heartbeat > timezone.utcnow() - datetime.timedelta(seconds=health_check_threshold),
    )


class TriggerFailureReason(str, Enum):
    """
    Reasons for trigger failures.

    Internal use only.

    :meta private:
    """

    TRIGGER_TIMEOUT = "Trigger timeout"
    TRIGGER_FAILURE = "Trigger failure"


class Trigger(Base):
    """
    Base Trigger class.

    Triggers are a workload that run in an asynchronous event loop shared with
    other Triggers, and fire off events that will unpause deferred Tasks,
    start linked DAGs, etc.

    They are persisted into the database and then re-hydrated into a
    "triggerer" process, where many are run at once. We model it so that
    there is a many-to-one relationship between Task and Trigger, for future
    deduplication logic to use.

    Rows will be evicted from the database when the triggerer detects no
    active Tasks/DAGs using them. Events are not stored in the database;
    when an Event is fired, the triggerer will directly push its data to the
    appropriate Task/DAG.
    """

    __tablename__ = "trigger"
    __table_args__ = (Index("idx_trigger_triggerer_queue_id", "triggerer_id", "queue", "id"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    classpath: Mapped[str] = mapped_column(String(1000), nullable=False)
    encrypted_kwargs: Mapped[str] = mapped_column("kwargs", Text, nullable=False)
    created_date: Mapped[datetime.datetime] = mapped_column(UtcDateTime, nullable=False)
    triggerer_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    queue: Mapped[str | None] = mapped_column(String(256), nullable=True)

    # What the triggerer records for every trigger, whatever its kind, and only when it changes: a failure,
    # a recovery (clears the count and its start; last_failed_at and last_error survive it) or an event.
    consecutive_failures: Mapped[int | None] = mapped_column(Integer, nullable=True)
    first_failed_at: Mapped[datetime.datetime | None] = mapped_column(UtcDateTime, nullable=True)
    last_failed_at: Mapped[datetime.datetime | None] = mapped_column(UtcDateTime, nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_event_at: Mapped[datetime.datetime | None] = mapped_column(UtcDateTime, nullable=True)
    # Set once a failed trigger is unreferenced and released from its triggerer; the row is kept
    # (readable via the API) until it has been finished for [triggerer] failed_trigger_retention seconds.
    finished_at: Mapped[datetime.datetime | None] = mapped_column(UtcDateTime, nullable=True)

    # What the trigger is used by, written once by whoever creates it: ``dag_id`` is its Dag and
    # ``used_by_ref`` the task instance, callback or asset within it, ``{"ti_id": ...}``,
    # ``{"callback_id": ...}`` or ``{"kind": "asset_watcher", "asset_id": ..., "watcher_name": ...}``.
    # A watcher's row is shared and changes as Dags are parsed, so the recorded asset is the one that
    # first created it; it is kept after the watcher goes so a finished trigger stays readable.
    dag_id: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    used_by_ref: Mapped[dict[str, Any] | None] = mapped_column(JSON(none_as_null=True), nullable=True)

    # Denormalized from dag_bundle_team to keep the triggerer's ~1s polling queries join-free,
    # especially since it's eventually consistent and trigger rows are ephemeral.
    # Without this, filtering by team requires 2-3 joins depending on trigger type.
    # Performance testing confirmed the denormalized column avoids measurable overhead in the
    # triggerer loop under load.
    team_name: Mapped[str | None] = mapped_column(
        String(50), ForeignKey("team.name", ondelete="SET NULL"), nullable=True, index=True
    )

    triggerer_job = relationship(
        "Job",
        primaryjoin="Job.id == Trigger.triggerer_id",
        foreign_keys=triggerer_id,
        uselist=False,
    )

    task_instance = relationship("TaskInstance", back_populates="trigger", lazy="selectin", uselist=False)

    asset_watchers = relationship("AssetWatcherModel", back_populates="trigger")
    assets = association_proxy("asset_watchers", "asset")

    callback = relationship("Callback", back_populates="trigger", uselist=False)

    max_trigger_to_select_per_loop = conf.getint("triggerer", "max_trigger_to_select_per_loop", fallback=50)

    def __init__(
        self,
        classpath: str,
        kwargs: dict[str, Any],
        created_date: datetime.datetime | None = None,
        queue: str | None = None,
        team_name: str | None = None,
        *,
        dag_id: str | None = None,
        used_by_ref: dict[str, Any] | None = None,
    ) -> None:
        super().__init__()
        self.classpath = classpath
        self.encrypted_kwargs = self.encrypt_kwargs(kwargs)
        self.created_date = created_date or timezone.utcnow()
        self.queue = queue
        self.team_name = team_name
        self.dag_id = dag_id
        self.used_by_ref = used_by_ref

    @property
    def kwargs(self) -> dict[str, Any]:
        """Return the decrypted kwargs of the trigger."""
        return self._decrypt_kwargs(self.encrypted_kwargs)

    @kwargs.setter
    def kwargs(self, kwargs: dict[str, Any]) -> None:
        """Set the encrypted kwargs of the trigger."""
        self.encrypted_kwargs = self.encrypt_kwargs(kwargs)

    @staticmethod
    def encrypt_kwargs(kwargs: dict[str, Any]) -> str:
        """Encrypt the kwargs of the trigger."""
        from airflow.sdk.serde import serialize

        return Trigger._encrypt_serialized_kwargs(serialize(stringify_encoding_keys(kwargs)))

    @staticmethod
    def _encrypt_serialized_kwargs(serialized_kwargs: dict[str, Any]) -> str:
        import json

        from airflow.crypto import get_fernet

        return get_fernet().encrypt(json.dumps(serialized_kwargs).encode("utf-8")).decode("utf-8")

    @staticmethod
    def _decrypt_kwargs(encrypted_kwargs: str) -> dict[str, Any]:
        """Decrypt the kwargs of the trigger."""
        import json

        from airflow.crypto import get_fernet
        from airflow.sdk.serde import deserialize

        # Plaintext JSON comes from running without a fernet key, the offline 2.9 migration,
        # or task deferrals in older Airflow 3 releases.
        if encrypted_kwargs.startswith("{"):
            decrypted_kwargs = json.loads(encrypted_kwargs)
        else:
            decrypted_kwargs = json.loads(
                get_fernet().decrypt(encrypted_kwargs.encode("utf-8")).decode("utf-8")
            )

        try:
            result = deserialize(decrypted_kwargs)
            if TYPE_CHECKING:
                assert isinstance(result, dict)
            return result
        except (ImportError, KeyError, AttributeError, TypeError):
            # Backward compatibility: fall back to BaseSerialization for old format
            from airflow.serialization.serialized_objects import BaseSerialization

            return BaseSerialization.deserialize(decrypted_kwargs)

    def rotate_fernet_key(self):
        """Encrypts data with a new key. See: :ref:`security/fernet`."""
        from airflow.crypto import get_fernet

        fernet = get_fernet()
        if self.encrypted_kwargs.startswith("{"):
            self.encrypted_kwargs = fernet.encrypt(self.encrypted_kwargs.encode("utf-8")).decode("utf-8")
        else:
            self.encrypted_kwargs = fernet.rotate(self.encrypted_kwargs.encode("utf-8")).decode("utf-8")

    @classmethod
    def from_object(cls, trigger: BaseTrigger) -> Trigger:
        """Alternative constructor that creates a trigger row based directly off of a Trigger object."""
        classpath, kwargs = trigger.serialize()
        return cls(classpath=classpath, kwargs=kwargs, queue=trigger.queue)

    @classmethod
    def from_serialized_kwargs(
        cls,
        classpath: str,
        serialized_kwargs: dict[str, Any],
        queue: str | None = None,
        team_name: str | None = None,
        *,
        dag_id: str | None = None,
        used_by_ref: dict[str, Any] | None = None,
    ) -> Trigger:
        """
        Create a trigger row from kwargs that are already in their serde-encoded form.

        The kwargs are encrypted without being re-serialized and decoded by the triggerer when it
        creates the trigger, the same as kwargs stored by :meth:`from_object`.
        """
        trigger = cls(
            classpath=classpath,
            kwargs={},
            queue=queue,
            team_name=team_name,
            dag_id=dag_id,
            used_by_ref=used_by_ref,
        )
        trigger.encrypted_kwargs = cls._encrypt_serialized_kwargs(serialized_kwargs)
        return trigger

    @classmethod
    @provide_session
    def bulk_fetch(cls, ids: Iterable[int], *, session: Session = NEW_SESSION) -> dict[int, Trigger]:
        """Fetch all the Triggers by ID and return a dict mapping ID -> Trigger instance."""
        stmt = (
            select(cls)
            .where(cls.id.in_(ids))
            .options(
                selectinload(cls.task_instance)
                .joinedload(TaskInstance.trigger)
                .joinedload(Trigger.triggerer_job)
            )
        )
        return {obj.id: obj for obj in session.scalars(stmt)}

    @classmethod
    @provide_session
    def fetch_trigger_ids_with_non_task_associations(cls, *, session: Session = NEW_SESSION) -> set[int]:
        """Fetch all trigger IDs actively associated with non-task entities like assets and callbacks."""
        from airflow.models.callback import Callback  # to avoid circular import: Callback -> Trigger

        query = select(AssetWatcherModel.trigger_id).union_all(
            select(Callback.trigger_id).where(Callback.trigger_id.is_not(None))
        )

        return set(session.scalars(query))

    @classmethod
    @provide_session
    def clean_unused(cls, *, session: Session = NEW_SESSION) -> None:
        """
        Delete up to one batch of triggers that have no dependent tasks, assets, or callbacks.

        Triggers have a one-to-many relationship to task instances, so we need to clean those up first.
        Afterward we can drop unreferenced triggers; later triggerer loops drain any remaining batches.
        Triggers that are still failing are kept in ``finished`` status (never run again) for
        ``[triggerer] failed_trigger_retention`` seconds before they are deleted; the API keeps listing them.

        Database errors are not retried; to retry, run the call again in a new transaction.
        """
        batch_size = conf.getint("triggerer", "unreferenced_triggers_cleanup_batch_size", fallback=500)
        if batch_size <= 0:
            raise ValueError("[triggerer] unreferenced_triggers_cleanup_batch_size must be at least 1")

        # Update all task instances with trigger IDs that are not DEFERRED to remove them.
        # A NULL state never satisfies ``!=`` in SQL, so match it explicitly. Clearing a task no longer
        # leaves a NULL state with a ``trigger_id``, but rows written before 3.4 can still have one.
        session.execute(
            update(TaskInstance)
            .where(
                or_(TaskInstance.state.is_(None), TaskInstance.state != TaskInstanceState.DEFERRED),
                TaskInstance.trigger_id.is_not(None),
            )
            .values(trigger_id=None)
        )
        cls._delete_unused_batch(batch_size, session=session)

    @classmethod
    def _failed_trigger_retention(cls) -> int:
        """Seconds an unreferenced, failed trigger is kept (marked finished) before it is deleted."""
        retention = conf.getint("triggerer", "failed_trigger_retention")
        if retention < 0:
            raise ValueError("[triggerer] failed_trigger_retention must be at least 0")
        return retention

    @classmethod
    def _finish_or_delete_unreferenced(
        cls,
        unreferenced: tuple[ColumnElement[bool], ...],
        *,
        session: Session,
        batch_size: int | None = None,
    ) -> None:
        """
        Keep failing unreferenced triggers for the retention window, delete the rest.

        A trigger that is still failing is finished on becoming unreferenced: it is released from
        its triggerer and never run again, and deleted once it has been finished for
        ``[triggerer] failed_trigger_retention`` seconds. Triggers that are not failing are deleted
        right away, so the table does not grow with every deferred task; one that failed and then
        recovered is not failing.
        """
        now = timezone.utcnow()
        retention = cls._failed_trigger_retention()
        # A failing trigger's owner has let go by the time it is unreferenced, so keep the reference it
        # recorded. Watcher triggers record their asset when it is added; old rows may only carry this
        # marker, which still tells the API what kind of trigger it was. Recovery clears the count but
        # leaves ``last_failed_at``, so only the count says whether it was failing when released.
        unfinished_failing = and_(cls.consecutive_failures > 0, cls.finished_at.is_(None))
        if batch_size is not None:
            finish_ids = select(cls.id).where(*unreferenced, unfinished_failing).order_by(cls.id)
            finish_ids = with_row_locks(
                finish_ids.limit(batch_size), session, of=cls, skip_locked=True, key_share=False
            )
            finished = list(session.scalars(finish_ids))
        else:
            finished = list(session.scalars(select(cls.id).where(*unreferenced, unfinished_failing)))
        if finished:
            session.execute(
                update(cls)
                .where(cls.id.in_(finished), cls.finished_at.is_(None), *unreferenced)
                .values(finished_at=now, triggerer_id=None)
                .execution_options(synchronize_session=False)
            )
            session.execute(
                update(cls)
                .where(cls.id.in_(finished), cls.used_by_ref.is_(None))
                .values(used_by_ref={"kind": "asset_watcher"})
                .execution_options(synchronize_session=False)
            )
        cutoff = now - datetime.timedelta(seconds=retention)
        deletable = or_(
            cls.consecutive_failures.is_(None),
            cls.consecutive_failures <= 0,
            and_(cls.finished_at.is_not(None), cls.finished_at <= cutoff),
        )
        if batch_size is None:
            session.execute(
                delete(cls).where(*unreferenced, deletable).execution_options(synchronize_session=False)
            )
            return
        ids = select(cls.id).where(*unreferenced, deletable).order_by(cls.id)
        ids = with_row_locks(ids.limit(batch_size), session, of=cls, skip_locked=True, key_share=False)
        ids_list = list(session.scalars(ids))
        if not ids_list:
            return
        session.execute(
            delete(cls)
            .where(cls.id.in_(ids_list), *unreferenced)
            .execution_options(synchronize_session=False)
        )

    @classmethod
    def _delete_unused_batch(cls, batch_size: int, *, session: Session) -> None:
        unreferenced = (~cls.assets.any(), ~cls.callback.has(), ~cls.task_instance.has())
        cls._finish_or_delete_unreferenced(unreferenced, session=session, batch_size=batch_size)

    @classmethod
    @provide_session
    def submit_event(
        cls,
        trigger_id,
        event: TriggerEvent,
        *,
        session: Session = NEW_SESSION,
        callback_sink: list[Callable[[], None]] | None = None,
        asset_state_writes: dict[str, dict[str, JsonValue]] | None = None,
    ) -> bool:
        """
        Fire an event.

        Resume all tasks that were in deferred state.
        Send an event to all assets associated to the trigger.

        :param callback_sink: If specified, asset listener callbacks are added into the
            list instead of executed inline, so the caller can run them after commit.
        :param asset_state_writes: Asset state store values to save with the event, by asset name
            and then key. They are written in this transaction, so they commit only with the event.
            If they cannot be written, the event is saved without them.
        :return: False if the event was discarded because every asset watcher on the trigger is
            paused and no deferred task or callback took it. The caller then reports it discarded,
            not persisted, to a shared stream; the event is dropped, not kept for when a watcher
            resumes.
        """
        from airflow.models.dagbag import DBDagBag

        # One Dag bag for the whole event, so a trigger that ends many tasks of a Dag loads it once.
        dag_bag = DBDagBag()
        resumed_task = False
        # Resume deferred tasks
        for task_instance in session.scalars(
            select(TaskInstance).where(
                TaskInstance.trigger_id == trigger_id, TaskInstance.state == TaskInstanceState.DEFERRED
            )
        ):
            handle_event_submit(event, task_instance=task_instance, session=session, dag_bag=dag_bag)
            resumed_task = True

        # Send an event to assets
        trigger = session.scalars(
            select(cls)
            .where(cls.id == trigger_id)
            .options(selectinload(cls.asset_watchers).selectinload(AssetWatcherModel.asset))
        ).one_or_none()
        if trigger is None:
            # Already deleted for some reason
            return True
        active_watchers = [watcher for watcher in trigger.asset_watchers if not watcher.is_paused]
        discarded = (
            bool(trigger.asset_watchers)
            and not active_watchers
            and not resumed_task
            and trigger.callback is None
        )
        if asset_state_writes and not discarded:
            _save_event_asset_state(trigger_id, trigger, asset_state_writes, session=session)
        for asset_watcher in active_watchers:
            asset_manager.register_asset_change(
                asset=asset_watcher.asset.to_serialized(),
                extra={"from_trigger": True, "payload": event.payload},
                partition_key=event.partition_key if isinstance(event, AssetTriggerEvent) else None,
                source_asset_watcher=asset_watcher,
                session=session,
                callback_sink=callback_sink,
            )
        if trigger.callback:
            trigger.callback.handle_event(event, session)
        # Recorded for every kind of trigger; written with the rest of this transaction.
        trigger.last_event_at = timezone.utcnow()
        if discarded:
            # A trigger that consumes what it reads, as SQS does, has nothing left to redeliver on resume.
            log.warning(
                "Dropped an event of trigger %s: its asset watchers %s are paused",
                trigger_id,
                sorted(watcher.name for watcher in trigger.asset_watchers),
            )
            return False
        return True

    @classmethod
    @provide_session
    def submit_failure(
        cls,
        trigger_id,
        exc=None,
        *,
        triggerer_id: int | None = None,
        failure: RecordedFailure | None = None,
        session: Session = NEW_SESSION,
    ) -> None:
        """
        When a trigger has failed unexpectedly, mark everything that depended on it as failed.

        With ``triggerer_id``, only act while that triggerer still owns the trigger: a reassigned
        trigger is being run elsewhere, so a failure from its previous owner must not fail the task.

        ``failure`` is recorded on the trigger row for every kind of trigger, so the failure shows the same
        way whether a task depended on the trigger or not (an asset watcher has no task to fail).

        Notably, we have to actually run the failure code from a worker as it may
        have linked callbacks, so hilariously we have to re-schedule the task
        instances to a worker just so they can then fail.

        We use a special __fail__ value for next_method to achieve this that
        the runtime code understands as immediate-fail, and pack the error into
        next_kwargs.
        """
        query = select(TaskInstance).where(
            TaskInstance.trigger_id == trigger_id, TaskInstance.state == TaskInstanceState.DEFERRED
        )
        if triggerer_id is not None:
            query = query.join(cls, cls.id == TaskInstance.trigger_id).where(cls.triggerer_id == triggerer_id)
        for task_instance in session.scalars(query):
            # Add the error and set the next_method to the fail state
            if isinstance(exc, BaseException):
                traceback = format_exception(type(exc), exc, exc.__traceback__)
            else:
                traceback = exc
            task_instance.next_method = TRIGGER_FAIL_REPR
            task_instance.next_kwargs = {
                "error": TriggerFailureReason.TRIGGER_FAILURE,
                "traceback": traceback,
            }
            # Remove ourselves as its trigger
            task_instance.trigger_id = None
            # Finally, mark it as scheduled so it gets re-queued
            task_instance.state = TaskInstanceState.SCHEDULED
            task_instance.scheduled_dttm = timezone.utcnow()

        if failure is not None:
            now = timezone.utcnow()
            stmt = update(cls).where(cls.id == trigger_id)
            if triggerer_id is not None:
                stmt = stmt.where(cls.triggerer_id == triggerer_id)
            session.execute(
                stmt.values(
                    consecutive_failures=failure.consecutive_failures,
                    first_failed_at=now
                    if failure.consecutive_failures == 1
                    else coalesce(cls.first_failed_at, now),
                    last_failed_at=now,
                    last_error=failure.error,
                ).execution_options(synchronize_session=False)
            )

    @classmethod
    @provide_session
    def clear_recorded_failures(
        cls, trigger_ids: Iterable[int], *, triggerer_id: int | None = None, session: Session = NEW_SESSION
    ) -> None:
        """Record that these triggers recovered; their last error is kept."""
        stmt = update(cls).where(cls.id.in_(trigger_ids), cls.consecutive_failures.is_not(None))
        if triggerer_id is not None:
            stmt = stmt.where(cls.triggerer_id == triggerer_id)
        session.execute(
            stmt.values(consecutive_failures=None, first_failed_at=None).execution_options(
                synchronize_session=False
            )
        )

    @property
    def kind(self) -> TriggerKind | None:
        """What the trigger runs for, from what it is used by; keep in step with :meth:`kind_expression`."""
        used_by_ref = self.used_by_ref or {}
        if "ti_id" in used_by_ref:
            return TriggerKind.TASK
        if "callback_id" in used_by_ref:
            return TriggerKind.CALLBACK
        if used_by_ref.get("kind") == "asset_watcher":
            return TriggerKind.ASSET_WATCHER
        if self.asset_watchers:
            return TriggerKind.ASSET_WATCHER
        return None

    @classmethod
    def kind_expression(cls) -> ColumnElement[str | None]:
        """Return the SQL for :attr:`kind`."""
        return case(
            (cls.used_by_ref["ti_id"].as_string().is_not(None), TriggerKind.TASK.value),
            (cls.used_by_ref["callback_id"].as_string().is_not(None), TriggerKind.CALLBACK.value),
            (cls.used_by_ref["kind"].as_string() == "asset_watcher", TriggerKind.ASSET_WATCHER.value),
            (cls.id.in_(select(AssetWatcherModel.trigger_id)), TriggerKind.ASSET_WATCHER.value),
            else_=None,
        )

    @classmethod
    def still_used_expression(cls) -> ColumnElement[bool]:
        """
        Whether what the trigger is recorded as used by still refers to it.

        A trigger it no longer refers to (a task that resumed or failed, a finished callback, a removed
        watcher) is deleted on the triggerer's next cleanup.
        """
        from airflow.models.callback import Callback  # to avoid circular import: Callback -> Trigger

        # Uncorrelated IN subqueries: Postgres plans each once, where a correlated EXISTS is costed per row
        # and sets off its JIT on large tables.
        return or_(
            and_(
                cls.used_by_ref["ti_id"].as_string().is_not(None),
                cls.id.in_(select(TaskInstance.trigger_id).where(TaskInstance.trigger_id.is_not(None))),
            ),
            and_(
                cls.used_by_ref["callback_id"].as_string().is_not(None),
                cls.id.in_(select(Callback.trigger_id).where(Callback.trigger_id.is_not(None))),
            ),
            cls.id.in_(select(AssetWatcherModel.trigger_id)),
        )

    @classmethod
    def status_expression(cls) -> ColumnElement[str]:
        """
        Return the SQL for :class:`TriggerStatus`; needs ``Trigger.triggerer_job`` outer-joined.

        Keep in step with :meth:`status`.
        """
        threshold = conf.getfloat("triggerer", "triggerer_health_check_threshold")
        # Positive conditions only: a NULL from the outer join (job row gone, no heartbeat) is not true, so
        # it falls through to "orphaned" as it does in Python.
        alive = and_(*get_triggerer_alive_clauses(threshold))
        return case(
            (cls.finished_at.is_not(None), TriggerStatus.FINISHED.value),
            (cls.is_paused_clause(), TriggerStatus.PAUSED.value),
            (cls.triggerer_id.is_(None), TriggerStatus.PENDING.value),
            (and_(alive, cls.consecutive_failures > 0), TriggerStatus.FAILING.value),
            (alive, TriggerStatus.RUNNING.value),
            else_=TriggerStatus.ORPHANED.value,
        )

    def is_owner_alive(self) -> bool:
        """Whether the triggerer that owns this trigger still holds it (see :meth:`assign_unassigned`)."""
        job = self.triggerer_job
        threshold = conf.getfloat("triggerer", "triggerer_health_check_threshold")
        return (
            job is not None
            and job.end_date is None
            and job.latest_heartbeat is not None
            and job.latest_heartbeat > timezone.utcnow() - datetime.timedelta(seconds=threshold)
        )

    @classmethod
    def is_paused_clause(cls) -> ColumnElement[bool]:
        """
        Match triggers whose asset watchers are all paused and that no deferred task or callback uses.

        Keep in step with :meth:`is_paused`.
        """
        from airflow.models.callback import Callback  # to avoid circular import: Callback -> Trigger

        return and_(
            cls.id.in_(select(AssetWatcherModel.trigger_id)),
            cls.id.not_in(select(AssetWatcherModel.trigger_id).where(~AssetWatcherModel.is_paused)),
            cls.id.not_in(select(TaskInstance.trigger_id).where(TaskInstance.trigger_id.is_not(None))),
            cls.id.not_in(select(Callback.trigger_id).where(Callback.trigger_id.is_not(None))),
        )

    def is_paused(self) -> bool:
        """Whether all asset watchers are paused and no deferred task or callback uses this trigger."""
        return (
            bool(self.asset_watchers)
            and all(watcher.is_paused for watcher in self.asset_watchers)
            and self.task_instance is None
            and self.callback is None
        )

    def status(self) -> TriggerStatus:
        """Return the :class:`TriggerStatus` of this trigger; needs ``triggerer_job`` and ``asset_watchers`` loaded."""
        if self.finished_at is not None:
            return TriggerStatus.FINISHED
        if self.is_paused():
            return TriggerStatus.PAUSED
        if self.triggerer_id is None:
            return TriggerStatus.PENDING
        if not self.is_owner_alive():
            return TriggerStatus.ORPHANED
        if self.consecutive_failures:
            return TriggerStatus.FAILING
        return TriggerStatus.RUNNING

    @classmethod
    @provide_session
    def ids_for_triggerer(
        cls,
        triggerer_id,
        queues: set[str] | None = None,
        team_name: str | None = None,
        *,
        session: Session = NEW_SESSION,
    ) -> list[int]:
        """Retrieve a list of trigger ids."""
        query = select(cls.id).where(cls.triggerer_id == triggerer_id)
        # By default, there is no trigger queue assignment. Only filter by queue when explicitly set in the triggerer CLI.
        # Filter by queues if the triggerer explicitly was called with `--queues`, otherwise, filter out
        # Triggers which have an explicit `queue` value since there may be other triggerer hosts explicitly assigned to that queue.
        if queues:
            query = query.filter(cls.queue.in_(queues))
        else:
            query = query.filter(cls.queue.is_(None))

        # Check config instead of team_name: if multi-team is disabled after triggers were
        # created with a team, those triggers must still be picked up instead of being orphaned.
        if conf.getboolean("core", "multi_team"):
            if team_name:
                query = query.filter(cls.team_name == team_name)
            else:
                query = query.filter(cls.team_name.is_(None))

        return list(session.scalars(query.where(cls.finished_at.is_(None))).all())

    @classmethod
    @provide_session
    def fetch_assignments(
        cls, ids: Iterable[int], *, session: Session = NEW_SESSION
    ) -> dict[int, int | None]:
        """Map each of ``ids`` that still has an unfinished trigger row to its current ``triggerer_id``."""
        rows = session.execute(
            select(cls.id, cls.triggerer_id).where(cls.id.in_(ids), cls.finished_at.is_(None))
        )
        return {trigger_id: triggerer_id for trigger_id, triggerer_id in rows}

    @classmethod
    @provide_session
    def assign_unassigned(
        cls,
        triggerer_id,
        capacity,
        health_check_threshold,
        queues: set[str] | None = None,
        team_name: str | None = None,
        *,
        session: Session = NEW_SESSION,
    ) -> None:
        """
        Assign unassigned triggers based on a number of conditions.

        Takes a triggerer_id, the capacity for that triggerer, the Triggerer job heartrate
        health check threshold, and the queues and assigns unassigned triggers until that
        capacity is reached, or there are no more unassigned triggers.
        """
        from airflow.jobs.job import Job  # To avoid circular import

        cls.release_paused(triggerer_id, session=session)

        count = session.scalar(select(func.count(cls.id)).filter(cls.triggerer_id == triggerer_id))
        capacity -= count

        if capacity <= 0:
            log.info(
                "Triggerer %s has reached the maximum capacity triggers assigned (%d). Not assigning any more triggers",
                triggerer_id,
                count,
            )
            return

        alive_triggerer_ids = select(Job.id).where(
            *get_triggerer_alive_clauses(health_check_threshold),
            Job.job_type == "TriggererJob",
        )

        # Find triggers who do NOT have an alive triggerer_id, and then assign
        # up to `capacity` of those to us.
        trigger_ids_query = cls.get_sorted_triggers(
            capacity=capacity,
            alive_triggerer_ids=alive_triggerer_ids,
            queues=queues,
            team_name=team_name,
            session=session,
        )
        if trigger_ids_query:
            session.execute(
                update(cls)
                .where(cls.id.in_([i[0] for i in trigger_ids_query]))
                .values(triggerer_id=triggerer_id)
                .execution_options(synchronize_session=False)
            )

        session.commit()

    @classmethod
    def release_paused(cls, triggerer_id: int, *, session: Session) -> None:
        """
        Unassign this triggerer's triggers that became paused, so its runner drops them and frees their slots.

        Pausing a watcher and removing watchers on reparse only write watcher rows; the owner releases
        the trigger here, so overlapping pauses or a removed unpaused watcher cannot keep it running.
        """
        paused_ids = session.scalars(
            select(cls.id).where(cls.triggerer_id == triggerer_id, cls.is_paused_clause())
        ).all()
        if not paused_ids:
            return
        # The clause is repeated so a watcher resumed since the select keeps its trigger assigned.
        session.execute(
            update(cls)
            .where(cls.id.in_(paused_ids), cls.triggerer_id == triggerer_id, cls.is_paused_clause())
            .values(triggerer_id=None)
            .execution_options(synchronize_session=False)
        )
        log.info("Released paused triggers from triggerer %s: %s", triggerer_id, paused_ids)

    @classmethod
    def get_sorted_triggers(
        cls,
        capacity: int,
        alive_triggerer_ids: list[int] | Select,
        queues: set[str] | None,
        session: Session,
        team_name: str | None = None,
    ):
        """
        Get sorted triggers based on capacity and alive triggerer ids.

        :param capacity: The capacity of the triggerer.
        :param alive_triggerer_ids: The alive triggerer ids as a list or a select query.
        :param queues: The optional set of trigger queues to filter triggers by.
        :param session: The database session.
        :param team_name: The team to filter triggers for (None = global triggerer).
        """
        from airflow.models.callback import Callback  # to avoid circular import: Callback -> Trigger

        result: list[Row[Any]] = []

        # Add triggers associated to callbacks first, then tasks, then assets
        # It prioritizes callbacks, then DAGs over event driven scheduling which is fair
        queries = [
            # Callback triggers
            select(cls.id)
            .join(Callback, isouter=False)
            .where(
                or_(cls.triggerer_id.is_(None), cls.triggerer_id.not_in(alive_triggerer_ids)),
                cls.finished_at.is_(None),
            )
            .order_by(Callback.priority_weight.desc(), cls.created_date),
            # Task Instance triggers
            select(cls.id)
            .prefix_with("STRAIGHT_JOIN", dialect="mysql")
            .join(TaskInstance, cls.id == TaskInstance.trigger_id, isouter=False)
            .where(
                or_(cls.triggerer_id.is_(None), cls.triggerer_id.not_in(alive_triggerer_ids)),
                cls.finished_at.is_(None),
            )
            .order_by(coalesce(TaskInstance.priority_weight, 0).desc(), cls.created_date),
            # Asset triggers
            select(cls.id)
            .where(
                cls.asset_watchers.any(~AssetWatcherModel.is_paused),
                or_(cls.triggerer_id.is_(None), cls.triggerer_id.not_in(alive_triggerer_ids)),
                cls.finished_at.is_(None),
            )
            .order_by(cls.created_date),
        ]

        # Process each query while avoiding unnecessary queries when capacity is reached
        for query in queries:
            remaining_capacity = capacity - len(result)
            if remaining_capacity <= 0:
                break

            # Limit the number of triggers selected per loop to avoid one triggerer
            # picking up too many triggers and starving other triggerers for HA setup.
            remaining_capacity = min(remaining_capacity, cls.max_trigger_to_select_per_loop)

            # Filter by queues if the triggerer explicitly was called with `--queues`, otherwise, filter out
            # Triggers which have an explicit `queue` value since there may be other triggerer hosts explicitly
            # assigned to that queue.
            if queues:
                filtered_query = query.filter(cls.queue.in_(queues))
            else:
                filtered_query = query.filter(cls.queue.is_(None))

            # Check config instead of team_name: if multi-team is disabled after triggers were
            # created with a team, those triggers must still be picked up instead of being orphaned.
            if conf.getboolean("core", "multi_team"):
                if team_name:
                    filtered_query = filtered_query.filter(cls.team_name == team_name)
                else:
                    filtered_query = filtered_query.filter(cls.team_name.is_(None))

            # Without of=cls the joined task_instance/callback rows are locked too, blocking scheduler
            # writes to them until commit, and SKIP LOCKED skips triggers whose joined rows are locked.
            locked_query = with_row_locks(
                filtered_query.limit(remaining_capacity), session, of=cls, skip_locked=True
            )
            result.extend(session.execute(locked_query).all())

        return result


def _split_stored_next_kwargs(next_kwargs_raw: Any) -> tuple[dict[str, Any], bool]:
    """
    Return the top-level mapping of the stored ``next_kwargs``, with its values still encoded.

    The values are deliberately left encoded. Only the worker resuming the task needs them as
    objects; decoding them here would reconstruct task-supplied values in the scheduler, the
    triggerer and the API server for nothing, since all the caller does is add the event.

    Two encodings are accepted: serde, which stores a dict as a plain dict of encoded values, and
    the legacy ``{"__type": "dict", "__var": {...}}`` form of rows written before the switch to
    serde, which a deferred task may still carry across an upgrade.

    :return: The encoded mapping, and whether it came from the legacy form.
    :raise ValueError: The stored payload is not an encoded dict.
    """
    from airflow._shared.serialization import CLASSNAME, OLD_DATA, OLD_DICT, OLD_TYPE, SCHEMA_ID

    if not isinstance(next_kwargs_raw, dict):
        raise ValueError(f"next_kwargs is stored as {type(next_kwargs_raw).__name__}, expected a dict")
    if OLD_TYPE in next_kwargs_raw and OLD_DATA in next_kwargs_raw:
        if next_kwargs_raw[OLD_TYPE] != OLD_DICT or not isinstance(next_kwargs_raw[OLD_DATA], dict):
            raise ValueError(
                f"next_kwargs is stored as a legacy {next_kwargs_raw[OLD_TYPE]!r}, expected a dict"
            )
        return next_kwargs_raw[OLD_DATA], True
    if CLASSNAME in next_kwargs_raw or SCHEMA_ID in next_kwargs_raw:
        raise ValueError(
            f"next_kwargs is stored as an encoded {next_kwargs_raw.get(CLASSNAME)!r}, expected a dict"
        )
    return next_kwargs_raw, False


def _fail_unresumable_task_instance(
    task_instance: TaskInstance, reason: str, exc: BaseException, *, session: Session
) -> None:
    """
    Route through ``__fail__`` so a worker fails the task normally instead of stranding it.

    Mirrors ``Trigger.submit_failure``: without this the task is left with no event to resume it.
    Traceback goes into ``next_kwargs`` as a list -- the only channel reaching the task log --
    since ``format_exception`` returns it that way and the runtime joins it.
    """
    task_instance.next_method = TRIGGER_FAIL_REPR
    task_instance.next_kwargs = {
        "error": reason,
        "traceback": format_exception(type(exc), exc, exc.__traceback__),
    }
    task_instance.trigger_id = None
    task_instance.state = TaskInstanceState.SCHEDULED
    task_instance.scheduled_dttm = timezone.utcnow()
    session.flush()


def _is_transient_db_error(error: BaseException | None) -> bool:
    # A failed savepoint rollback raises its own error, with the deadlock as its context.
    while error is not None:
        if isinstance(error, DBAPIError) and is_deadlock_error(error):
            return True
        if isinstance(error, OperationalError) and (
            error.connection_invalidated or is_lock_not_available_error(error)
        ):
            return True
        error = error.__context__
    return False


def _save_event_asset_state(
    trigger_id: int,
    trigger: Trigger,
    asset_state_writes: dict[str, dict[str, JsonValue]],
    *,
    session: Session,
) -> None:
    if get_dialect_name(session) == "sqlite":
        # pysqlite commits a savepoint opened outside a transaction when it is released, which
        # would save the state before the event. SQLite also has no column limits to refuse it.
        _save_asset_state_writes(trigger, asset_state_writes, session=session)
        return
    try:
        with session.begin_nested():
            _save_asset_state_writes(trigger, asset_state_writes, session=session)
    except Exception as error:
        if _is_transient_db_error(error):
            # A MySQL deadlock rolls back the whole transaction, so the event must be retried too.
            raise
        # The database or a custom backend refused the values, for example a key the column
        # cannot hold. Saving the event without them means a restart sends it again, instead of
        # the same event stopping the triggerer on every retry.
        reason = error.orig if isinstance(error, DBAPIError) and error.orig is not None else error
        # Not the SQLAlchemy error itself: its message holds the bound values.
        log.warning(
            "Saving an event of trigger %s without its asset state, which could not be written: %s: %s",
            trigger_id,
            type(reason).__name__,
            reason,
        )


def _save_asset_state_writes(
    trigger: Trigger, asset_state_writes: dict[str, dict[str, JsonValue]], *, session: Session
) -> None:
    # Paused watchers too, as asset_state_store.aset writes to every watched asset.
    names = {watcher.asset.name for watcher in trigger.asset_watchers} & asset_state_writes.keys()
    # Resolved like the Execution API: by name, among active assets only.
    # Sorted, so triggerers writing the same rows lock them in the same order.
    asset_ids = session.execute(
        select(AssetModel.name, AssetModel.id)
        .where(AssetModel.name.in_(names), AssetModel.active.has())
        .order_by(AssetModel.name)
    ).all()
    for name, asset_id in asset_ids:
        # MySQL collations can match a name that differs in trailing spaces.
        if (values := asset_state_writes.get(name)) is None:
            continue
        for key, value in sorted(values.items()):
            set_watcher_asset_state_store(
                AssetScope(asset_id=asset_id), key, json.dumps(value), session=session
            )


@singledispatch
def handle_event_submit(
    event: TriggerEvent, *, task_instance: TaskInstance, session: Session, dag_bag: DBDagBag | None = None
) -> None:
    """
    Handle the submit event for a given task instance.

    This function sets the next method and next kwargs of the task instance,
    as well as its state to scheduled. It also adds the event's payload
    into the kwargs for the task.

    A task instance whose stored kwargs cannot be decoded, or which the event payload cannot be
    encoded into, is failed rather than resumed. This runs in the triggerer, the scheduler and the
    API processes, each of which handles every waiting task instance in one pass, so a single
    unusable payload must not be able to abort the caller. The triggerer had the worst of it: an
    event whose submit raised was left unconfirmed and redelivered indefinitely.

    Failing the task instance is not free for every caller: a Human-in-the-loop response whose
    ``params_input`` serde cannot encode is now recorded and discarded rather than rejected, which
    the submitter cannot retry. That wants validating on the write side; tracked at
    https://github.com/apache/airflow/issues/71036

    :param task_instance: The task instance to handle the submit event for.
    :param session: The session to be used for the database callback sink.
    :param dag_bag: Unused here; accepted so callers can pass one Dag bag for every event type.
    """
    from airflow.sdk.serde import serialize

    next_kwargs_raw = task_instance.next_kwargs or {}

    # Decoding and re-encoding fail for different reasons and are reported separately: blaming the
    # stored kwargs for a payload the trigger just yielded would point the author at DB state that
    # was never the problem.
    try:
        stored_kwargs, is_legacy = _split_stored_next_kwargs(next_kwargs_raw)
    except Exception as exc:
        log.exception(
            "Could not decode the stored next_kwargs of %s; failing it instead of resuming it",
            task_instance,
        )
        _fail_unresumable_task_instance(
            task_instance,
            "Could not resume the task: its stored next_kwargs could not be decoded "
            f"({type(exc).__name__}: {exc})",
            exc,
            session=session,
        )
        return

    # Encode only the event and add it next to the stored values, keeping the stored encoding. The
    # Execution API version converter (ModifyDeferredTaskKwargsToJsonValue) handles converting
    # serde to BaseSerialization format when serving old workers.
    try:
        if is_legacy:
            from airflow._shared.serialization import OLD_DATA
            from airflow.serialization.serialized_objects import BaseSerialization

            serialized_next_kwargs = {
                **next_kwargs_raw,
                OLD_DATA: {**stored_kwargs, "event": BaseSerialization.serialize(event.payload, strict=True)},
            }
        else:
            serialized_next_kwargs = {**stored_kwargs, "event": serialize(event.payload)}
    except Exception as exc:
        log.exception(
            "Could not serialize the event payload for %s; failing it instead of resuming it",
            task_instance,
        )
        _fail_unresumable_task_instance(
            task_instance,
            f"Could not resume the task: the event payload could not be serialized "
            f"({type(exc).__name__}: {exc})",
            exc,
            session=session,
        )
        return

    task_instance.next_kwargs = serialized_next_kwargs

    # Remove ourselves as its trigger
    task_instance.trigger_id = None

    # Set the state of the task instance to scheduled
    task_instance.state = TaskInstanceState.SCHEDULED
    task_instance.scheduled_dttm = timezone.utcnow()
    session.flush()


@handle_event_submit.register(BaseTaskEndEvent)
def _(
    event: BaseTaskEndEvent, *, task_instance: TaskInstance, session: Session, dag_bag: DBDagBag | None = None
) -> None:
    """
    Submit event for the given task instance.

    Marks the task with the state `task_instance_state` and optionally pushes xcom if applicable.

    :param task_instance: The task instance to be submitted.
    :param session: The session to be used for the database callback sink.
    :param dag_bag: Dag bag to load the task's Dag from; pass one shared bag when submitting the
        same event for several task instances so each Dag version is deserialized once.
    """
    from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
        TaskInstance as TIDataModel,
        task_instance_to_runtime,
    )
    from airflow.callbacks.callback_requests import TaskCallbackRequest
    from airflow.callbacks.database_callback_sink import DatabaseCallbackSink
    from airflow.models.dagbag import DBDagBag
    from airflow.models.task_coordinates import TaskCoordinateResolver
    from airflow.utils.state import TaskInstanceState

    callback_type = event.task_instance_state
    should_retry = False
    needs_callback = True
    if dag_bag is None:
        dag_bag = DBDagBag()

    if event.task_instance_state == TaskInstanceState.FAILED:
        # Load the serialized task so retry eligibility matches the normal task path.
        try:
            dag = dag_bag.get_dag_for_run(dag_run=task_instance.dag_run, session=session)
            if dag is not None:
                task_instance.task = dag.get_task(task_instance.task_id)
                should_retry = task_instance.is_eligible_to_retry()
        except Exception:
            log.exception(
                "Could not load task for %s; failing terminally without retry routing", task_instance
            )
        if should_retry:
            callback_type = TaskInstanceState.UP_FOR_RETRY
    elif event.task_instance_state == TaskInstanceState.SUCCESS:
        # The Dag processor parses the whole Dag file to serve a callback request, so skip the
        # request when the task has no success callback to run.
        try:
            dag = dag_bag.get_dag_for_run(dag_run=task_instance.dag_run, session=session)
            if dag is not None:
                needs_callback = dag.get_task(task_instance.task_id).has_on_success_callback
        except Exception:
            log.exception("Could not load task for %s; sending its success callback request", task_instance)

    def _submit_callback_if_necessary() -> None:
        """Submit a callback request if the task state is SUCCESS, FAILED, or UP_FOR_RETRY."""
        if needs_callback and callback_type in (
            TaskInstanceState.SUCCESS,
            TaskInstanceState.FAILED,
            TaskInstanceState.UP_FOR_RETRY,
        ):
            if task_instance.dag_model.relative_fileloc is None:
                raise RuntimeError("relative_fileloc should not be None for a finished task")
            from airflow.models.dag_version import _resolve_ti_callback_bundle_info

            bundle_name, bundle_version, version_data = _resolve_ti_callback_bundle_info(task_instance)
            request = TaskCallbackRequest(
                filepath=task_instance.dag_model.relative_fileloc,
                ti=task_instance_to_runtime(
                    task_instance,
                    model=TIDataModel,
                    map_index=TaskCoordinateResolver(dag_bag, session).public_map_index(task_instance),
                ),
                task_callback_type=callback_type,
                bundle_name=bundle_name,
                bundle_version=bundle_version,
                version_data=version_data,
            )
            log.info("Sending callback: %s", request)
            try:
                DatabaseCallbackSink().send(callback=request, session=session)
            except Exception:
                log.exception("Failed to send callback.")

    def _push_xcoms_if_necessary() -> None:
        """Pushes XComs to the database if they are provided."""
        from airflow.models.xcom import XComModel

        if event.xcoms and callback_type != TaskInstanceState.UP_FOR_RETRY:
            for key, value in event.xcoms.items():
                XComModel.set_for_attempt(
                    task_instance_id=task_instance.id,
                    key=key,
                    value=value,
                    serialize=False,
                    session=session,
                )

    # Send the callback before mutating task state so it reflects the retry-vs-terminal
    # decision derived above.
    _submit_callback_if_necessary()

    if should_retry:
        task_instance.end_date = timezone.utcnow()
        task_instance.set_duration()
        task_instance.clear_next_method_args()
        task_instance = task_instance.prepare_db_for_next_try(session)
        task_instance.state = TaskInstanceState.UP_FOR_RETRY
    else:
        task_instance.trigger_id = None
        task_instance.set_state(event.task_instance_state, session=session)

    _push_xcoms_if_necessary()
    session.flush()

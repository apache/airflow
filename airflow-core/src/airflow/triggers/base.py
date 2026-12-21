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

import abc
import json
import math
from collections.abc import AsyncIterator, Hashable
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Annotated, Any, Literal

import structlog
from pydantic import (
    BaseModel,
    Discriminator,
    JsonValue,
    StringConstraints,
    Tag,
    field_validator,
    model_serializer,
)

from airflow.sdk.definitions._internal.templater import Templater
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.state import TaskInstanceState

log = structlog.get_logger(logger_name=__name__)

if TYPE_CHECKING:
    from typing import TypeAlias

    import jinja2

    from airflow.models.mappedoperator import MappedOperator
    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.execution_time.context import AssetStateStoreAccessors
    from airflow.serialization.serialized_objects import SerializedBaseOperator
    from airflow.triggers.shared_stream import SharedStreamProducer

    Operator: TypeAlias = MappedOperator | SerializedBaseOperator


@dataclass
class StartTriggerArgs:
    """Arguments required for start task execution from triggerer."""

    trigger_cls: str
    next_method: str
    trigger_kwargs: dict[str, Any] | None = None
    next_kwargs: dict[str, Any] | None = None
    timeout: timedelta | None = None


class BaseTrigger(abc.ABC, Templater, LoggingMixin):
    """
    Base class for all triggers.

    A trigger has two contexts it can exist in:

     - Inside an Operator, when it's passed to TaskDeferred
     - Actively running in a trigger worker

    We use the same class for both situations, and rely on all Trigger classes
    to be able to return the arguments (possible to encode with Airflow-JSON) that will
    let them be re-instantiated elsewhere.
    """

    # Whether a deferred task's queue should be inherited by this trigger when
    # ``triggerer.queues_enabled`` is set. Subclasses that assign their own ``queue``
    # directly (e.g. ``BaseEventTrigger``, ``CallbackTrigger``) must set this to False,
    # or ``_defer_task`` will overwrite that queue with the deferring task's queue.
    trigger_queue_inherited_from_task: bool = True

    # Trigger queue assignment. None means no explicit assignment; ``BaseEventTrigger`` and
    # ``CallbackTrigger`` set this in their ``__init__``, see `trigger_queue_inherited_from_task`.
    # Declared as a class attribute since many provider triggers don't call ``super().__init__()``.
    queue: str | None = None

    def __init__(self, **kwargs):
        super().__init__()
        # these values are set by triggerer when preparing to run the instance
        # when run, they are injected into logger record.
        self._task_instance = None
        self.trigger_id = None
        self.template_fields = ()
        self.template_ext = ()
        self.task_id = None

    def _set_context(self, context):
        """Part of LoggingMixin and used mainly for configuration of task logging; not used for triggers."""
        pass

    @property
    def task(self) -> Operator | None:
        # We must check if the TaskInstance is the generated Pydantic one or the RuntimeTaskInstance
        if self.task_instance and hasattr(self.task_instance, "task"):
            return self.task_instance.task
        return None

    @property
    def task_instance(self) -> TaskInstance | None:
        return getattr(self, "_task_instance", None)

    @task_instance.setter
    def task_instance(self, value: TaskInstance | None) -> None:
        self._task_instance = value
        if self.task_instance:
            self.task_id = self.task_instance.task_id
        if self.task:
            self.template_ext = self.task.template_ext
            # Only keep operator template_fields that are also keys in
            # start_trigger_args.trigger_kwargs *and* exist on the trigger.
            # Using the full operator template_fields would cause
            # AttributeError when the trigger does not have attributes with
            # the same names as the operator (e.g. "bash_command").
            #
            # When start_trigger_args is None (normal defer path), the triggerer
            # does not build a template context, so render_template_fields is
            # never called and empty template_fields is safe.
            start_trigger_args = getattr(self.task, "start_trigger_args", None)
            if start_trigger_args:
                from airflow.serialization.enums import Encoding

                raw = start_trigger_args.trigger_kwargs or {}
                # trigger_kwargs may be BaseSerialization-encoded; extract inner dict keys
                if isinstance(raw, dict) and Encoding.TYPE in raw:
                    raw = raw.get(Encoding.VAR) or {}
                trigger_kwarg_keys = set(raw.keys())
            else:
                trigger_kwarg_keys = set()
            if trigger_kwarg_keys:
                self.template_fields = tuple(
                    f for f in self.task.template_fields if f in trigger_kwarg_keys and hasattr(self, f)
                )
            else:
                self.template_fields = ()

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        """
        Template all attributes listed in *self.template_fields*.

        This mutates the attributes in-place and is irreversible.

        :param context: Context dict with values to apply on content.
        :param jinja_env: Jinja's environment to use for rendering.
        """
        if not jinja_env:
            jinja_env = self.get_template_env()
        # self.template_fields is already filtered (in the task_instance setter) to only
        # include fields present in start_trigger_args.trigger_kwargs and on this trigger.
        self._do_render_template_fields(self, self.template_fields, context, jinja_env, set())

    @abc.abstractmethod
    def serialize(self) -> tuple[str, dict[str, Any]]:
        """
        Return the information needed to reconstruct this Trigger.

        :return: Tuple of (class path, keyword arguments needed to re-instantiate).
        """
        raise NotImplementedError("Triggers must implement serialize()")

    @abc.abstractmethod
    async def run(self) -> AsyncIterator[TriggerEvent]:
        """
        Run the trigger in an asynchronous context.

        The trigger should yield an Event whenever it wants to fire off
        an event, and return None if it is finished. Single-event triggers
        should thus yield and then immediately return.

        If it yields, it is likely that it will be resumed very quickly,
        but it may not be (e.g. if the workload is being moved to another
        triggerer process, or a multi-event trigger was being used for a
        single-event task defer).

        In either case, Trigger classes should assume they will be persisted,
        and then rely on cleanup() being called when they are no longer needed.
        """
        raise NotImplementedError("Triggers must implement run()")
        yield  # To convince Mypy this is an async iterator.

    async def cleanup(self) -> None:
        """
        Cleanup the trigger.

        Called when the trigger is no longer needed, and it's being removed
        from the active triggerer process.

        This method follows the async/await pattern to allow to run the cleanup
        in triggerer main event loop. Exceptions raised by the cleanup method
        are logged as a warning with the traceback and not re-raised.
        """

    async def on_kill(self) -> None:
        """
        Kill the external job managed by this trigger when the task is killed by a user.

        Symmetric with ``BaseOperator.on_kill()`` on the worker side: override this method
        to stop external work (e.g. cancel a BigQuery job, terminate a Databricks run) when
        a user explicitly acts on the deferred task via mark-failed, clear, or mark-succeeded.

        **Distinction from** ``cleanup()``:

        - ``cleanup()`` runs on every trigger exit — success, timeout, shutdown, and user
          kill. It is meant for releasing local resources held by this trigger instance.
          Putting external job cancellation in ``cleanup()`` would cancel in-flight work
          on every triggerer restart or rolling deploy.
        - ``on_kill()`` runs only when a user explicitly kills the task. It is the right
          place to cancel external work you do not want to keep running after the user performs an action.

        This only fires when a user acts on the task. It does not fire on:

        - Triggerer shutdown or restart — the trigger is redistributed, not cancelled.
        - Triggerer redistribution to another triggerer process.
        - Trigger timeout — the trigger is killed, not cancelled by user.
        - Normal trigger completion (the trigger fired an event).

        This method runs in the triggerer's asyncio event loop, so
        it must be async-safe. Use ``await`` for any I/O; do not block the event loop.

        Exceptions raised here are logged as warnings and do not
        propagate — they will not affect the task state or the triggerer. Implement your
        own retry or error handling inside this method if needed.

        ``on_kill()`` is given a bounded time to complete. Implementations
        that call slow external APIs should apply their own timeouts rather than relying on
        the framework bound.
        """

    @staticmethod
    def repr(classpath: str, kwargs: dict[str, Any]):
        kwargs_str = ", ".join(f"{k}={v}" for k, v in kwargs.items())
        return f"<{classpath} {kwargs_str}>"

    def __repr__(self) -> str:
        classpath, kwargs = self.serialize()
        return self.repr(classpath, kwargs)


class BaseEventTrigger(BaseTrigger):
    """
    Base class for triggers used to schedule DAGs based on external events.

    ``BaseEventTrigger`` is a subclass of ``BaseTrigger`` designed to identify triggers compatible with
    event-driven scheduling.

    **Sharing an underlying I/O stream between triggers**

    A subclass that polls an upstream resource which can be safely consumed
    by multiple sibling triggers (e.g. a directory scan, a polling REST API)
    may opt in to having the triggerer run a single underlying poll loop
    and fan its raw events out to every trigger in the group. To do so,
    override:

    * :meth:`shared_stream_key` — return a key identifying the
      shared stream (a ``tuple`` of strings is a common choice). Triggers
      whose key compares equal share one poll.
    * :meth:`open_shared_stream` — open the shared stream and yield raw
      events. Called once per group in the triggerer.
    * :meth:`filter_shared_stream` — convert the shared raw stream into this
      trigger's own ``TriggerEvent`` instances, applying any per-trigger
      filtering or transformation. The stream has the same shape in ack
      mode as on the fast path, so the filter needs no mode-specific
      branches.

    Triggers whose ``shared_stream_key`` returns ``None`` (the default)
    keep the existing behavior: each trigger gets its own poll loop via
    :meth:`run`.

    **Producer factory (ack mode)**

    Override :meth:`create_shared_stream_producer` to enable ack mode. The
    manager calls this classmethod once per group; the returned
    :class:`~airflow.triggers.shared_stream.SharedStreamProducer` owns the
    broker connection, supplies events through its ``open_stream`` method
    (instead of :meth:`open_shared_stream`), and is told to advance the
    broker — commit, delete, or ack the messages — through per-lane batches
    of events whose subscribers have all moved past them and whose derived
    trigger events were persisted to the metadata database. Subscribers
    receive raw events in both modes; ack mode changes only the bookkeeping
    behind the stream, never the filter code.

    See :mod:`airflow.triggers.shared_stream` for the full ack-mode design,
    including snapshot-at-fan-out semantics, per-event timeout behavior, and
    triggerer-restart redeliver notes.

    **Trigger queue assignment**

    Pass ``queue`` to assign this trigger to a specific trigger queue (see
    :ref:`config:triggerer__queues_enabled` and the ``--queues`` option of
    ``airflow triggerer``). When used with team-based triggerer node assignment,
    the team and queue function as a logical 'AND'.
    """

    # BaseEventTrigger sets its own `queue` directly (see `__init__` below), so
    # `_defer_task` must not overwrite it with the deferring task's queue.
    trigger_queue_inherited_from_task: bool = False

    def __init__(self, *, queue: str | None = None, **kwargs):
        super().__init__(**kwargs)

        # Injected by the triggerer before run() is called
        self.asset_state_store: AssetStateStoreAccessors | None = None
        # Read by Dag processing when registering the trigger; unused once running.
        self.queue = queue

    @staticmethod
    def hash(classpath: str, kwargs: dict[str, Any]) -> int:
        """
        Return the hash of the trigger classpath and kwargs. This is used to uniquely identify a trigger.

        We do not want to have this logic in ``BaseTrigger`` because, when used to defer tasks, 2 triggers
        can have the same classpath and kwargs. This is not true for event driven scheduling.
        """
        from airflow.serialization.encoders import encode_trigger
        from airflow.serialization.serialized_objects import BaseSerialization

        normalized = encode_trigger({"classpath": classpath, "kwargs": kwargs})["kwargs"]
        return hash((classpath, json.dumps(BaseSerialization.serialize(normalized)).encode("utf-8")))

    def shared_stream_key(self) -> Hashable | None:
        """
        Identify an underlying I/O stream that can be shared with sibling triggers.

        Two trigger instances whose ``shared_stream_key()`` return values
        compare equal (and are not ``None``) will share a single underlying
        poll loop in the triggerer. Each instance still receives the events
        it cares about through its own :meth:`filter_shared_stream` call.

        Returning ``None`` (the default) opts out of sharing — the trigger
        runs its own independent poll loop via :meth:`run`, exactly as today.

        The return value is read **once** when ``run_trigger`` first starts
        this trigger; any change to the key afterwards has no effect on
        group membership for this instance. To share one poll across a set
        of sibling triggers, ensure every trigger in the set returns the
        same key from the outset.

        The key must be deterministic — derive it from configuration fields,
        never from per-call values such as ``time.time()`` or ``uuid.uuid4()``,
        because the comparison must be stable across the lifetime of the group.

        .. note::

           This method is called **after** :meth:`render_template_fields`,
           so any templated attribute (for example a ``directory`` derived
           from a Jinja expression) is already resolved when the key is
           constructed. Two sibling triggers that render to the same path
           will correctly share their poll.
        """
        return None

    @classmethod
    async def open_shared_stream(cls, kwargs: dict[str, Any]) -> AsyncIterator[Any]:
        """
        Open the shared underlying stream and yield raw events.

        Called **once per shared-stream group** in the triggerer. ``kwargs``
        is taken from one trigger in the group; implementations should rely
        only on fields whose values participate in :meth:`shared_stream_key`,
        because other fields may differ between siblings in the group.

        Implementations are expected to run for the lifetime of the group —
        the triggerer drives the iterator from a single task and cancels it
        when the last subscriber leaves. Returning without raising (e.g.
        because the upstream resource closed) is treated as an error and
        propagated to every subscriber, so the contract is "yield forever, or
        raise". If an upstream EOF is a meaningful end-of-life condition,
        raise an exception that conveys it.

        Declared as a classmethod (not staticmethod) so subclasses can
        compose via ``super().open_shared_stream(kwargs)`` and reach
        ``cls`` for class-scoped state or diagnostics.

        Required only when :meth:`shared_stream_key` returns non-``None``
        and :meth:`create_shared_stream_producer` is not overridden. In ack
        mode the events come from the producer's ``open_stream`` instead and
        this method is not called.
        """
        raise NotImplementedError(
            f"{cls.__name__} declares a shared_stream_key but does not implement open_shared_stream"
        )
        yield  # pragma: no cover - convince mypy this is an async iterator

    @classmethod
    def create_shared_stream_producer(cls, kwargs: dict[str, Any]) -> SharedStreamProducer:
        """
        Build the broker-side producer for this trigger's shared stream (ack mode).

        Overriding this classmethod opts the shared stream into ack mode.
        The manager calls it once per shared-stream group; the returned
        :class:`~airflow.triggers.shared_stream.SharedStreamProducer` owns
        the broker connection for the lifetime of one poll — it supplies
        events through ``open_stream``, is told to advance the broker in
        per-lane batches of events whose subscribers have all moved past
        them and had their derived trigger events confirmed persisted, and
        is closed when the poll ends. Do not open the broker connection
        here; open it lazily inside the producer's ``open_stream``.

        Triggers that do not override this method run the fast path:
        subscribers receive raw events from :meth:`open_shared_stream`
        exactly as before. The stream shape is the same in both modes.
        """
        raise NotImplementedError(f"{cls.__name__} does not implement create_shared_stream_producer")

    async def filter_shared_stream(self, shared_stream: AsyncIterator[Any]) -> AsyncIterator[TriggerEvent]:
        """
        Transform the shared raw event stream into this trigger's events.

        The triggerer calls this method (instead of :meth:`run`) when this
        trigger participates in a shared-stream group. Iterate
        ``shared_stream`` to receive raw events from the shared poll, and
        ``yield`` a :class:`TriggerEvent` for each one that should fire this
        trigger.

        In ack mode, to have the broker terminally drop a raw event rather
        than producing a trigger event from it, call
        :func:`~airflow.triggers.shared_stream.reject_shared_stream_event`
        while handling that raw event instead of yielding.

        Required only when :meth:`shared_stream_key` returns non-``None``.
        """
        raise NotImplementedError(
            f"{type(self).__name__} declares a shared_stream_key but does not implement filter_shared_stream"
        )
        yield  # pragma: no cover - convince mypy this is an async iterator


class TriggerEvent(BaseModel):
    """
    Something that a trigger can fire when its conditions are met.

    Events must have a uniquely identifying value that would be the same
    wherever the trigger is run; this is to ensure that if the same trigger
    is being run in two locations (for HA reasons) that we can deduplicate its
    events.
    """

    payload: Any = None
    """
    The payload for the event to send back to the task.

    Must be natively JSON-serializable, or registered with the airflow serialization code.
    """

    def __init__(self, payload, **kwargs):
        super().__init__(payload=payload, **kwargs)

    def __repr__(self) -> str:
        return f"TriggerEvent<{self.payload!r}>"


def _has_non_finite_number(value: JsonValue) -> bool:
    if isinstance(value, float):
        return not math.isfinite(value)
    if isinstance(value, dict):
        return any(_has_non_finite_number(item) for item in value.values())
    if isinstance(value, list):
        return any(_has_non_finite_number(item) for item in value)
    return False


class AssetTriggerEvent(TriggerEvent):
    """
    An asset update emitted by a watcher, optionally identifying a native partition.

    The partition key applies to every asset associated with the trigger. The payload
    remains available in each asset event's extras and to any deferred task resumed
    by the same trigger.

    ``asset_state_updates`` maps asset state store keys to the values a watcher trigger wants
    saved with this event. The triggerer writes them to every asset the trigger watches, in the
    same database transaction as the asset events, so a crash cannot save one without the other.
    Saving a cursor this way, instead of calling ``asset_state_store.aset`` around the ``yield``,
    means a restarted trigger does not skip the event; at worst it sends it again. The values are
    readable only once that transaction commits, so a trigger that keeps running after the
    ``yield`` must keep its cursor in memory instead of reading it back.
    """

    type: Literal["AssetTriggerEvent"] = "AssetTriggerEvent"
    partition_key: Annotated[str, StringConstraints(pattern=r"\S", max_length=250)] | None = None
    # max_length matches asset_state_store.key, so a key the column rejects fails in the trigger.
    asset_state_updates: (
        dict[Annotated[str, StringConstraints(min_length=1, max_length=512)], JsonValue] | None
    ) = None

    def __init__(
        self,
        payload,
        *,
        partition_key: str | None = None,
        asset_state_updates: dict[str, JsonValue] | None = None,
        **kwargs,
    ):
        # Explicitly set type so serialization includes it. The triggerer supervisor
        # needs it to reconstruct AssetTriggerEvent and preserve the partition key.
        super().__init__(
            payload=payload,
            type=kwargs.pop("type", "AssetTriggerEvent"),
            partition_key=partition_key,
            asset_state_updates=asset_state_updates,
            **kwargs,
        )

    @field_validator("asset_state_updates")
    @classmethod
    def validate_asset_state_values(cls, updates: dict[str, JsonValue] | None) -> dict[str, JsonValue] | None:
        # Checked here, so the trigger fails before it yields: past the yield, an invalid value can
        # only be dropped. json.dumps would store NaN and Inf as text that is not JSON.
        if updates is not None:
            if any(value is None for value in updates.values()):
                raise ValueError("asset_state_updates values cannot be None")
            if any(_has_non_finite_number(value) for value in updates.values()):
                raise ValueError("asset_state_updates values must not contain NaN or Inf")
        return updates


class BaseTaskEndEvent(TriggerEvent):
    """
    Base event class to end the task without resuming on worker.

    :meta private:
    """

    task_instance_state: TaskInstanceState
    xcoms: dict[str, JsonValue] | None = None

    def __init__(self, *, xcoms: dict[str, JsonValue] | None = None, **kwargs) -> None:
        """
        Initialize the class with the specified parameters.

        :param xcoms: A dictionary of XComs or None.
        :param kwargs: Additional keyword arguments.
        """
        if "payload" in kwargs:
            raise ValueError("Param 'payload' not supported for this class.")
        # Yes this is _odd_. It's to support both constructor from users of
        # `TaskSuccessEvent(some_xcom_value)` and deserialization by pydantic.
        state = kwargs.pop("task_instance_state", self.__pydantic_fields__["task_instance_state"].default)
        super().__init__(payload=str(state), task_instance_state=state, **kwargs)
        self.xcoms = xcoms

    @model_serializer
    def ser_model(self) -> dict[str, Any]:
        # We need to customize the serialized schema so it works for the custom constructor we have to keep
        # the interface to this class "nice"
        return {"task_instance_state": self.task_instance_state, "xcoms": self.xcoms}


class TaskSuccessEvent(BaseTaskEndEvent):
    """Yield this event in order to end the task successfully."""

    task_instance_state: TaskInstanceState = TaskInstanceState.SUCCESS


class TaskFailedEvent(BaseTaskEndEvent):
    """Yield this event in order to end the task with failure."""

    task_instance_state: TaskInstanceState = TaskInstanceState.FAILED


class TaskSkippedEvent(BaseTaskEndEvent):
    """Yield this event in order to end the task with status 'skipped'."""

    task_instance_state: TaskInstanceState = TaskInstanceState.SKIPPED


def trigger_event_discriminator(v):
    if isinstance(v, dict):
        if v.get("type") == "AssetTriggerEvent":
            return "_asset_"
        return v.get("task_instance_state", "_event_")
    if isinstance(v, AssetTriggerEvent):
        return "_asset_"
    if isinstance(v, TriggerEvent):
        return getattr(v, "task_instance_state", "_event_")


DiscrimatedTriggerEvent = Annotated[
    Annotated[TriggerEvent, Tag("_event_")]
    | Annotated[AssetTriggerEvent, Tag("_asset_")]
    | Annotated[TaskSuccessEvent, Tag(TaskInstanceState.SUCCESS)]
    | Annotated[TaskFailedEvent, Tag(TaskInstanceState.FAILED)]
    | Annotated[TaskSkippedEvent, Tag(TaskInstanceState.SKIPPED)],
    Discriminator(trigger_event_discriminator),
]

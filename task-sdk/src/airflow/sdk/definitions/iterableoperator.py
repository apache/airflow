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

import asyncio
import copy
import itertools
import os
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass
from functools import partial, wraps
from typing import TYPE_CHECKING, Any, ClassVar, TypeVar

from airflow.sdk import BaseXCom, TaskInstanceState, TriggerRule
from airflow.sdk.bases.operator import BaseOperator, event_loop
from airflow.sdk.bases.sensor import BaseSensorOperator
from airflow.sdk.bases.skipmixin import SkipMixin
from airflow.sdk.bases.xcom import XComIterable, build_own_coordinate
from airflow.sdk.definitions._internal.fingerprint import InputFingerprint
from airflow.sdk.definitions._internal.mixins import ResolveMixin
from airflow.sdk.definitions._internal.templater import Templater
from airflow.sdk.definitions.param import ParamsDict, process_params
from airflow.sdk.definitions.retry_policy import RetryAction, RetryDecision
from airflow.sdk.definitions.xcom_arg import XComArg
from airflow.sdk.exceptions import (
    AirflowFailException,
    AirflowRescheduleException,
    AirflowSensorTimeout,
    AirflowSkipException,
    AirflowTaskTerminated,
    AirflowTaskTimeout,
    DagRunTriggerException,
    DownstreamTasksSkipped,
    TaskDeferred,
)
from airflow.sdk.execution_time.context import build_asset_context
from airflow.sdk.execution_time.executor import AsyncAwareExecutor, MapInterrupted
from airflow.sdk.execution_time.task_runner import (
    CheckpointDeserializationError,
    CheckpointSerializationError,
    IndexedTaskInstance,
    IndexedTaskRunner,
    IndexedTaskState,
    _push_xcom_if_needed,
    _reschedule_limit_reached,
)

if TYPE_CHECKING:
    import jinja2

    from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator
    from airflow.sdk.definitions._internal.expandinput import ExpandInput, Resolved
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.mappedoperator import MappedOperator
    from airflow.sdk.execution_time.context import TaskStateStoreAccessor
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
    from airflow.sdk.types import Logger


# The outcome an indexed task's step returns, kept as it is by keeps_failure_to_its_indexed_task: None is
# the replay's "no checkpoint, run the indexed task".
Outcome = TypeVar("Outcome", bound="IndexedTaskOutcome | None")

# The trigger rules under which one skipped upstream task instance skips a task, whatever the other
# upstream task instances did (see TriggerRuleDep). A skipped iteration has the same effect on a
# downstream task with one of these rules as a skipped mapped task instance would.
SKIPPED_WITH_A_SKIPPED_UPSTREAM = frozenset(
    {TriggerRule.ALL_SUCCESS, TriggerRule.NONE_SKIPPED, TriggerRule.ALL_DONE_MIN_ONE_SUCCESS}
)


# Raised by an indexed task, these fail the task without a retry, as the runner does for a task that raises
# them itself (see _run_task_and_map_outcome and _handle_handler_failure).
FAIL_WITHOUT_RETRY = (AirflowFailException, AirflowSensorTimeout, AirflowTaskTerminated)


class IteratedTaskKilled(Exception):
    """
    An iterated task was asked to stop (``on_kill``) while its indexed tasks ran, and did not finish.

    An ordinary failure on purpose, not ``AirflowTaskTerminated``, which the runner fails without a
    retry: the indexed tasks that finished are checkpointed, so a retry only runs the others.
    """


def _retryable(exception: BaseException) -> bool:
    """Whether ``exception`` is a failure the runner may retry, judged member by member for a group."""
    match exception:
        case BaseExceptionGroup():
            return all(_retryable(exc) for exc in exception.exceptions)
        # The classes of FAIL_WITHOUT_RETRY: a class pattern cannot take the tuple.
        case AirflowFailException() | AirflowSensorTimeout() | AirflowTaskTerminated():
            return False
        case Exception() | AirflowTaskTimeout():
            return True
        case _:
            return False


@dataclass(frozen=True)
class IndexedTaskOutcome:
    """
    How one indexed task ended: what it returned, or what it raised.

    Every step of :class:`IndexedTaskLifecycle` ends with one, and :meth:`IndexedTaskOutcomes.record`
    takes it. ``task`` is an :class:`UnreadIndex` when the index's input could not be read.
    """

    task: IndexedTaskInstance | UnreadIndex
    result: Any = None
    exception: BaseException | None = None
    #: Whether the indexed task succeeded with no return value to push, which its position in the
    #: result reads as ``None`` (see ``XComIterable.returned_none``).
    returned_none: bool = False

    def fail_fast(self) -> AirflowFailException | None:
        """
        Return the failure that ends the task at once for an outcome the iteration cannot carry.

        An indexed task is not a task instance of its own: it cannot defer, reschedule, trigger a
        Dag run or skip downstream tasks, and a ``BaseException`` that is no ``Exception``
        (``KeyboardInterrupt``, ``SystemExit``) must never be swallowed into a retry. Each of these
        fails the whole task without a retry, with a message saying why. Any other exception, an
        ``AirflowTaskTimeout`` the operator raised itself included, is the indexed task's own
        failure, which :meth:`IndexedTaskOutcomes.record` collects.
        """
        indexed_task_name = f"Indexed task {self.task.task_id}[{self.task.index}]"
        match self.exception:
            case TaskDeferred():
                return AirflowFailException(
                    f"{indexed_task_name} attempted to defer. Deferrable operators are not supported "
                    "inside IterableOperator."
                )
            case DagRunTriggerException() | DownstreamTasksSkipped():
                return AirflowFailException(
                    f"{indexed_task_name} raised {type(self.exception).__name__}. Triggering Dag runs "
                    "(TriggerDagRunOperator) and skipping downstream tasks (ShortCircuitOperator and "
                    "similar) are not supported inside IterableOperator: an indexed task has no "
                    "downstream tasks or Dag run of its own for the effect to apply to."
                )
            case AirflowRescheduleException():
                return AirflowFailException(
                    f"{indexed_task_name} attempted to reschedule (raised AirflowRescheduleException). "
                    "Reschedule-mode sensors are not supported inside IterableOperator: an indexed "
                    "task has no task instance of its own to reschedule."
                )
            case None | Exception() | AirflowTaskTimeout():
                # An AirflowTaskTimeout here is the operator's own, raised off the main thread (the
                # parent's never gets here, IndexedTaskLifecycle.run re-raises it), and the runner
                # judges it as it does for a plain task that raises it: a failure it retries.
                return None
            case _:
                return AirflowFailException(
                    f"{indexed_task_name} raised a non-Exception BaseException: "
                    f"{type(self.exception).__name__}: {self.exception}"
                )


def keeps_failure_to_its_indexed_task(
    step: Callable[..., Awaitable[Outcome]],
) -> Callable[..., Awaitable[Outcome | IndexedTaskOutcome]]:
    """
    Make what an indexed task's step raises that indexed task's outcome, not the end of the task.

    ``step`` is a coroutine method of :class:`IndexedTaskLifecycle`, whose ``task`` the outcome is.
    Whatever it raises, a ``BaseException`` included, is returned as that task's
    :class:`IndexedTaskOutcome`: the siblings go on, the run counts it with the other outcomes, and a
    non-``Exception`` still fails the task at once (see :meth:`IndexedTaskOutcome.fail_fast`). A
    cancellation and the parent's ``execution_timeout`` are not the step's outcome and go on unchanged.
    """

    @wraps(step)
    async def kept(self: IndexedTaskLifecycle, *args: Any, **kwargs: Any) -> Outcome | IndexedTaskOutcome:
        try:
            return await step(self, *args, **kwargs)
        except (asyncio.CancelledError, AirflowTaskTimeout):
            raise
        except BaseException as e:
            return IndexedTaskOutcome(self.task, exception=e)

    return kept


@dataclass(frozen=True)
class CheckpointBatch:
    """
    The serialized outcomes of indexed tasks, by index, that one store key holds.

    Batches are numbered in the order they are written, and the number names the key.
    """

    # The task state store is already scoped to the parent task instance (dag, run, task and map
    # index), so the key carries no identity, only a namespace that keeps the operator's own entries
    # apart from anything user code stores from inside an indexed task (see
    # IndexedTaskStateStoreAccessor.RESERVED_PREFIX).
    KEY_PREFIX: ClassVar[str] = "_iterable_batch_"

    number: int
    # As stored: IndexedTaskState.deserialize restores an entry, and takes one that is not a
    # checkpoint for none.
    outcomes: Mapping[int, Any]

    @classmethod
    def read(cls, store: TaskStateStoreAccessor, number: int) -> CheckpointBatch | None:
        """Read the batch numbered ``number``, or None when it is missing or not a batch."""
        return cls._of(number, store.get(f"{cls.KEY_PREFIX}{number}"))

    @classmethod
    async def aread(cls, store: TaskStateStoreAccessor, number: int) -> CheckpointBatch | None:
        """:meth:`read` from inside the event loop, where the synchronous store call would block it."""
        return cls._of(number, await store.aget(f"{cls.KEY_PREFIX}{number}"))

    @classmethod
    def _of(cls, number: int, value: Any) -> CheckpointBatch | None:
        if not isinstance(value, Mapping):
            return None
        try:
            return cls(number, {int(index): raw for index, raw in value.items()})
        except (TypeError, ValueError):
            return None

    @property
    def key(self) -> str:
        return f"{self.KEY_PREFIX}{self.number}"

    def to_value(self) -> dict[str, Any]:
        """Return the value to store: a JSON object, whose keys are strings."""
        return {str(index): raw for index, raw in self.outcomes.items()}

    def __len__(self) -> int:
        return len(self.outcomes)


class PendingCheckpoints:
    """The outcomes of indexed tasks recorded since the last batch was written, by index."""

    def __init__(self) -> None:
        self._outcomes: dict[int, dict[str, Any]] = {}

    def __len__(self) -> int:
        return len(self._outcomes)

    def __contains__(self, index: object) -> bool:
        return index in self._outcomes

    def add(self, index: int, state: IndexedTaskState) -> None:
        self._outcomes[index] = state.serialize()

    def put_back(self, outcomes: Mapping[int, Any]) -> None:
        """Take serialized ``outcomes`` back, behind the ones pending; one recorded again since stays."""
        for index, raw in outcomes.items():
            self._outcomes.setdefault(index, raw)

    def batch(self, number: int, limit: int) -> CheckpointBatch:
        """Return the first ``limit`` outcomes pending now as the batch to write under ``number``."""
        return CheckpointBatch(number, dict(itertools.islice(self._outcomes.items(), limit)))

    def remove(self, written: CheckpointBatch) -> None:
        """Drop the outcomes ``written`` holds, but not one recorded again while it was written."""
        for index, raw in written.outcomes.items():
            if self._outcomes.get(index) is raw:
                del self._outcomes[index]


class ReportedMarkers:
    """
    The outcomes of this attempt whose callback has run since they were recorded, still to be written.

    An outcome is recorded before its success or skip callback runs, marked as not reported yet (see
    ``IndexedTaskState.unreported``). That the callback ran is kept here, apart from the outcomes, and
    added to whichever batch is written next: taken off the outcome itself when the batch holds it,
    as a marker of a few bytes when the outcome was written before. It never counts towards a
    round, never causes a write of its own, and never makes an outcome be written twice.
    """

    def __init__(self) -> None:
        # The attempt that recorded the outcome, by index.
        self._attempts: dict[int, int] = {}

    def __bool__(self) -> bool:
        return bool(self._attempts)

    def add(self, index: int, try_number: int) -> None:
        self._attempts[index] = try_number

    def discard(self, index: int) -> None:
        """Forget ``index``: its outcome was recorded again, and says for itself whether it was reported."""
        self._attempts.pop(index, None)

    def apply_to(
        self, batch: CheckpointBatch, is_waiting: Callable[[int], bool]
    ) -> tuple[dict[str, Any], list[int]]:
        """
        Return the value to store for ``batch`` with what is known here, and the indices it settles.

        ``is_waiting`` says whether the outcome of an index is still to be written in a later
        batch: its marker then waits for that batch, as a marker written before its outcome would
        be taken for an older one.
        """
        value = batch.to_value()
        settled = []
        for index, try_number in self._attempts.items():
            raw = batch.outcomes.get(index)
            if raw is not None:
                value[str(index)] = {key: item for key, item in raw.items() if key != "unreported"}
            elif is_waiting(index):
                continue
            else:
                value[str(index)] = IndexedTaskState.build_reported_marker(try_number)
            settled.append(index)
        return value, settled

    def drop(self, settled: Iterable[int]) -> None:
        """Forget the indices a batch that is now written settled."""
        for index in settled:
            self._attempts.pop(index, None)


class EarlierCheckpoints:
    """
    The checkpoints earlier attempts of the task instance left, read once when an attempt starts.

    The batches are read in order until the first missing or unreadable one. An index run again
    appears in several, and the entry of the latest attempt wins, the later batch among those of one
    attempt. The attempt comes first because batch numbers only follow the order of writing while no
    batch is missing: an attempt that finds an early batch gone (expired) numbers its own from
    there, below older batches it did not read, whose entries must not replace its own on the next
    read.

    The values a checkpoint carries (the result and the other pushed XComs) are not kept from that
    read: on a large input they are the whole dataset, gigabytes a retry would hold for its full
    length. An entry without values is kept as it is; for one with values only the number of its
    batch is, and the batch is fetched again when one of its indexed tasks is replayed. The last
    :attr:`CACHED_BATCHES` batches fetched stay in memory: batches follow completion order and the
    indexed tasks are replayed about in index order, so each batch is fetched about once. A retry
    therefore holds :attr:`CACHED_BATCHES` batches plus the indexed tasks in flight, not the dataset.
    """

    #: How many fetched batches stay in memory while their indexed tasks are replayed. Two are enough
    #: for the indexed tasks in flight to straddle a batch boundary without fetching a batch twice;
    #: each batch more costs a batch of memory and saves no read.
    CACHED_BATCHES: ClassVar[int] = 2

    def __init__(self) -> None:
        self._store: TaskStateStoreAccessor | None = None
        # The entries without values, as stored.
        self._entries: dict[int, Any] = {}
        # The batch number of the entries with values.
        self._batch_numbers: dict[int, int] = {}
        self._cached: OrderedDict[int, Mapping[int, Any]] = OrderedDict()
        # The attempt whose outcome a marker reported, by index (see IndexedTaskState.build_reported_marker).
        self._reported: dict[int, int] = {}
        # A fetch in flight per batch number, which the indexed tasks replayed meanwhile await
        # instead of fetching the batch again.
        self._fetches: dict[int, asyncio.Future[Mapping[int, Any]]] = {}
        #: How many batches were read, which is the number the next batch gets.
        self.count = 0

    def read(self, store: TaskStateStoreAccessor) -> None:
        self._store = store
        attempts: dict[int, int] = {}
        while (batch := CheckpointBatch.read(store, self.count)) is not None:
            for index, raw in batch.outcomes.items():
                attempt = IndexedTaskState.read_try_number(raw)
                if IndexedTaskState.marks_reported(raw):
                    # For the outcome read before it; one of an older attempt, in a batch left
                    # above this attempt's, says nothing about the outcome kept.
                    if attempt >= attempts.get(index, 0):
                        self._reported[index] = attempt
                    continue
                if attempt < attempts.get(index, 0):
                    continue
                # A new outcome of the index: an earlier marker was for the one it replaces.
                self._reported.pop(index, None)
                attempts[index] = attempt
                if IndexedTaskState.holds_values(raw):
                    self._batch_numbers[index] = batch.number
                    self._entries.pop(index, None)
                else:
                    self._entries[index] = raw
                    self._batch_numbers.pop(index, None)
            self.count += 1

    async def state_of(self, index: int) -> IndexedTaskState | None:
        """
        Return the checkpoint of ``index``, or None when it has none.

        A checkpoint with values is fetched with its batch; a batch gone since it was read (expired)
        leaves the indexed task without a checkpoint, so it runs again. Raises
        :class:`CheckpointDeserializationError` when the checkpoint cannot be restored.
        """
        if (number := self._batch_numbers.get(index)) is None:
            state = IndexedTaskState.deserialize(self._entries.get(index))
        else:
            state = IndexedTaskState.deserialize((await self._outcomes_of(number)).get(index))
        if state is not None and state.unreported and self._reported.get(index) == state.try_number:
            # Its callback ran after the outcome was written, which a marker of its own says.
            state.unreported = False
        return state

    async def _outcomes_of(self, number: int) -> Mapping[int, Any]:
        if (outcomes := self._cached.get(number)) is not None:
            self._cached.move_to_end(number)
            return outcomes
        fetch = self._fetches.get(number)
        # A fetch of an earlier pass, whose event loop has closed since (a kill or a deferral during
        # the fetch), is never awaited from this one.
        if fetch is None or fetch.get_loop() is not asyncio.get_running_loop():
            fetch = self._fetches[number] = asyncio.ensure_future(self._fetch(number))
            fetch.add_done_callback(
                lambda done: self._fetches.pop(number, None) if self._fetches.get(number) is done else None
            )
        # Shielded: an indexed task cancelled while it waits does not cancel the fetch the others
        # wait for.
        return await asyncio.shield(fetch)

    async def _fetch(self, number: int) -> Mapping[int, Any]:
        if self._store is None:
            raise RuntimeError("EarlierCheckpoints.read() must run before a checkpoint is fetched")
        batch = await CheckpointBatch.aread(self._store, number)
        outcomes = batch.outcomes if batch is not None else {}
        self._cached[number] = outcomes
        while len(self._cached) > self.CACHED_BATCHES:
            self._cached.popitem(last=False)
        return outcomes


class BatchLimit:
    """
    How many outcomes one store key may hold, and how many pending outcomes start a write.

    A write can fail for the size of what it carries (a column or a backend that takes no more),
    and nothing tells that apart from a store that was briefly away. So a failed write halves the
    limit, and what it carried goes out again in smaller batches; :attr:`RAISED_AFTER` writes that
    succeed in a row double it again, up to the round. A store with a size limit then settles
    just under it, paying one refused write every :attr:`RAISED_AFTER`, and a store that was away
    gets its full rounds back. A failed write also lets a round more come in before the next one
    (:attr:`write_at`), so the outcomes it kept are not tried again with every outcome that follows.
    """

    #: Writes that must succeed in a row before a lowered limit is doubled.
    RAISED_AFTER: ClassVar[int] = 8

    def __init__(self, round_size: int) -> None:
        self._round_size = round_size
        self._written_since = 0
        self.value = round_size
        #: The pending outcomes that start the next write: a round, after a failed write a round
        #: more than were pending then.
        self.write_at = round_size

    def lower_after_failing(self, size: int, *, pending: int) -> None:
        """
        Halve the limit below the ``size`` of the batch whose write failed, down to one outcome.

        The next write waits until a round more than the ``pending`` outcomes have come in.
        """
        self.value = max(size // 2, 1)
        self._written_since = 0
        self.write_at = pending + self._round_size

    def note_written(self) -> None:
        self.write_at = self._round_size
        self._written_since += 1
        if self.value < self._round_size and self._written_since >= self.RAISED_AFTER:
            self.value = min(self.value * 2, self._round_size)
            self._written_since = 0


class CheckpointBatches:
    """
    Write the checkpoints of a run's indexed tasks a round at a time.

    One key per indexed task would cost one task state store request per index, each through the
    supervisor to the API server, and a run over a large input floods both. An indexed task's outcome is
    kept pending instead, and the pending outcomes are written as one key, ``_iterable_batch_<n>``, once
    they make a round: as many as indexed tasks run at once (``round_size``). Rounds follow completion
    order, as the indexed tasks finish in any order, so a slow indexed task holds back no outcome but its
    own. What is left when the run's event loop has closed is written by :meth:`flush`, before the
    completion marker (see :class:`Checkpoints`).

    The batches are numbered on from the ones earlier attempts left (:meth:`start_at`), so an attempt
    writes after the batches it read. Batches beyond a missing one were not read and can be
    overwritten, or survive next to this attempt's: the next read sorts that out by attempt (see
    :class:`EarlierCheckpoints`).

    A key never holds more than a round, and fewer after a write failed (see :class:`BatchLimit`): the
    outcomes of a failed write are kept and written a round later, in smaller batches, so a write
    refused for its size is not followed by a bigger one. An outcome that cannot be written even on
    its own is logged as an error and set aside, so that it does not hold up the others, and is
    tried once more at the end. What still fails then is logged: those indexed tasks run again on a
    retry. A hard kill loses the outcomes not written yet, a round at most unless a write failed
    before it: those indexed tasks run again on the retry, and as they were reported when they
    finished, their success callbacks fire again.
    """

    #: How many outcomes in a row may fail on their own at the end before the store is taken for gone.
    GIVEN_UP_AFTER: ClassVar[int] = 2

    def __init__(self, store: TaskStateStoreAccessor, *, round_size: int, log: Logger) -> None:
        self._store = store
        self._log = log
        self._number = 0
        self._pending = PendingCheckpoints()
        self._reported = ReportedMarkers()
        self._limit = BatchLimit(max(round_size, 1))
        # The serialized outcomes whose write failed on their own, by index: tried again at the end.
        self._set_aside: dict[int, Any] = {}
        # Bound to the run's event loop when first used, as asyncio's primitives are.
        self._lock = asyncio.Lock()

    def start_at(self, number: int) -> None:
        """Start numbering this attempt's batches at ``number``, after the ones earlier attempts left."""
        self._number = number

    async def add(self, index: int, state: IndexedTaskState) -> None:
        """Keep an indexed task's outcome pending, and write the round once it is full."""
        # Recorded again: the earlier outcome must not be written after this one, and this one says
        # for itself whether it was reported.
        self._set_aside.pop(index, None)
        self._reported.discard(index)
        self._pending.add(index, state)
        if len(self._pending) >= self._limit.write_at:
            await self._write_round()

    def mark_reported(self, index: int, try_number: int) -> None:
        """
        Note that the callback of ``index`` has run, for the outcome the attempt ``try_number`` recorded.

        Kept until the next batch is written (see :class:`ReportedMarkers`). A hard kill before
        that only means the callback fires again on the retry, as it does for an outcome not yet
        written.
        """
        self._reported.add(index, try_number)

    def _is_waiting(self, index: int) -> bool:
        """Whether the outcome of ``index`` is still to be written: pending, or set aside."""
        return index in self._pending or index in self._set_aside

    async def _write_round(self) -> None:
        async with self._lock:
            # Another indexed task may have written the round while this one waited for the lock.
            # Several batches when outcomes were kept after a failed write.
            while len(self._pending) >= self._limit.write_at:
                batch = self._pending.batch(self._number, self._limit.value)
                value, settled = self._reported.apply_to(batch, self._is_waiting)
                try:
                    await self._store.aset(batch.key, value)
                except Exception:
                    self._handle_failed_write(batch)
                    return
                self._written(batch, settled)

    def _handle_failed_write(self, batch: CheckpointBatch) -> None:
        """Keep the outcomes of ``batch``, whose write failed, for smaller batches a round later."""
        if len(batch) == 1:
            # Kept apart, so that it does not count towards the next write.
            self._set_aside_single(batch)
        self._limit.lower_after_failing(len(batch), pending=len(self._pending))
        if len(batch) > 1:
            self._log.warning(
                "Could not write the checkpoints of %d indexed tasks, kept for the next write, "
                "in batches of %d at most",
                len(batch),
                self._limit.value,
                exc_info=True,
            )
        else:
            self._log.error(
                "Could not write the checkpoint of indexed task %d on its own; it is tried once more "
                "when the task ends. A result too large for the task state store needs a "
                "[workers] state_store_backend",
                next(iter(batch.outcomes)),
                exc_info=True,
            )

    def _set_aside_single(self, batch: CheckpointBatch) -> None:
        self._pending.remove(batch)
        self._set_aside.update(batch.outcomes)

    @contextmanager
    def flushed(self) -> Generator[None]:
        """
        Write the outcomes left when the block ends, however it ends.

        Entered before the run's event loop, so it exits after the loop closed (see :meth:`flush`).
        """
        try:
            yield
        finally:
            self.flush()

    def flush(self) -> None:
        """
        Write the outcomes left, with the synchronous store call.

        Called once the run's event loop has closed, so no asynchronous call of an indexed task is in
        flight, where :class:`Checkpoints` also writes its marker. The outcomes set aside are tried
        again, last. A batch that fails is split, down to single outcomes; one that fails on its
        own is logged, and after :attr:`GIVEN_UP_AFTER` of those in a row the store is taken for
        gone and the rest is left: those indexed tasks run again on a retry.
        """
        self._pending.put_back(self._set_aside)
        self._set_aside.clear()
        failed_in_a_row = 0
        while self._pending and failed_in_a_row < self.GIVEN_UP_AFTER:
            batch = self._pending.batch(self._number, self._limit.value)
            value, settled = self._reported.apply_to(batch, self._is_waiting)
            try:
                self._store.set(batch.key, value)
            except Exception:
                self._limit.lower_after_failing(len(batch), pending=len(self._pending))
                if len(batch) > 1:
                    continue
                failed_in_a_row += 1
                self._set_aside_single(batch)
                self._log.exception(
                    "Could not write the checkpoint of indexed task %d: a retry runs it again",
                    next(iter(batch.outcomes)),
                )
                continue
            failed_in_a_row = 0
            self._written(batch, settled)
        if self._pending:
            self._log.error(
                "Could not write the checkpoints of %d more indexed tasks: a retry runs them again",
                len(self._pending),
            )
        elif self._reported:
            self._flush_reported()

    def _flush_reported(self) -> None:
        """Write, as a batch of their own, the markers no outcome was left to carry."""
        markers = CheckpointBatch(self._number, {})
        value, settled = self._reported.apply_to(markers, self._is_waiting)
        if not value:
            return
        try:
            self._store.set(markers.key, value)
        except Exception:
            self._log.exception(
                "Could not note that the callbacks of %d indexed tasks ran: a retry that replays "
                "them runs their callbacks again",
                len(settled),
            )
            return
        self._written(markers, settled)

    def _written(self, batch: CheckpointBatch, settled: Iterable[int] = ()) -> None:
        self._number += 1
        self._limit.note_written()
        self._pending.remove(batch)
        self._reported.drop(settled)


class Checkpoints:
    """
    Decide whether one attempt of an IterableOperator may resume from its indexed tasks' checkpoints.

    Checkpoints are only consulted when the task ran before: from the second attempt onwards, and in
    an attempt a retry policy rescheduled, which runs again under the same try number and resumes
    like a retry.

    A completion marker left by a previous attempt whose iterations all finished means this attempt
    follows a manual clear when
    ``max_tries`` changed since: a clear sets it to ``try_number + retries``, a retry leaves it
    alone, and it can go down when the retries were lowered, so any change counts. Every index then
    runs again: the stale ``SUCCESS`` checkpoints are ignored, and the rerun's outcomes are written in
    batches after them, where the latest entry of an index wins. With ``max_tries``
    unchanged, the iterations finished but the task failed afterwards (the worker died, or
    ``post_execute`` or the result push failed), and this retry resumes from the checkpoints that
    attempt could trust; only a clear that leaves ``max_tries`` exactly as it was (the retries
    lowered by as many attempts as ran since) is taken for such a retry. A marker without
    ``max_tries`` counts as a clear. On entry after a clear the marker is replaced by the
    attempt the rerun starts at, so that a crash during the rerun resumes from the checkpoints
    written since, and only from those: an index the crashed rerun did not reach still holds its
    checkpoint from before the clear, which must not be replayed. The marker is written again when
    the block exits without an exception, and when every iteration skipped: the task is then
    ``SKIPPED``, a final state, and a clear of it must run every iteration again rather than
    replay the skips, as a cleared mapped task instance would. An attempt that fails, even with
    some iterations skipped, writes no marker, so a retry, or a clear that keeps the task state,
    resumes after it: iterations that succeeded or skipped keep that outcome and only the others
    run again. A clear, of the task instance or of its Dag run, discards the task state unless
    ``keep_task_state`` is set, and then finds neither marker nor checkpoints, so every iteration
    runs again.

    The outcomes are written a round of ``task_concurrency`` at a time (see :class:`CheckpointBatches`),
    each round as one ``_iterable_batch_<n>`` key in the ``task_state_store`` table, or behind a
    reference with a ``[workers] state_store_backend``: a run makes about ``input length /
    task_concurrency`` writes, and a retry about as many reads, instead of one per index, plus one
    more per batch whose values it replays (see :class:`EarlierCheckpoints`). The marker
    is written after the last batch. A last batch that cannot be written is logged and the marker still
    written: the attempt's indexed tasks did finish, and on a retry those without a checkpoint run
    again, as they would without the marker.

    The checkpoints themselves are never deleted: one marker write costs the same whatever the indexed
    task count, and the store is scoped to the parent task instance, so state an indexed task stored for
    itself is never touched. They expire with the store's default retention (``[state_store]
    default_retention_days``, 30 days unless configured, 0 disables expiry), which also bounds how
    long a task that exhausted its retries keeps them. Keeping them until then is intended: a manual
    clear of such a task resumes from the checkpoints instead of re-running every index, and the
    marker is what tells a clear-after-success apart from that. Batches expire one by one, so a
    clear after that retention may find the earlier ones gone and the later ones not: the reading then
    stops at the first one missing, and the indexed tasks it does not cover run again.
    """

    # Same namespace as CheckpointBatch.KEY_PREFIX, for the same reason.
    COMPLETION_KEY = "_iterable_completed"

    def __init__(self, context: Context, *, round_size: int, log: Logger) -> None:
        self._store = context["task_state_store"]
        self._try_number = context["ti"].try_number
        self._max_tries = context["ti"].max_tries
        # A rescheduled attempt keeps its try number, so the try number alone does not say whether
        # the task ran before.
        self._reschedule_count = context.get("task_reschedule_count", 0)
        self._log = log
        self._warned_no_fingerprint = False
        self.trust_checkpoints = False
        # The attempt from which checkpoints may be resumed; older ones predate a manual clear.
        self.since = 0
        self.earlier = EarlierCheckpoints()
        self.batches = CheckpointBatches(self._store, round_size=round_size, log=log)

    def __enter__(self) -> Checkpoints:
        if self._try_number > 1 or self._reschedule_count > 0:
            # Read after a clear too: this attempt writes its batches after the ones there.
            self.earlier.read(self._store)
            self.batches.start_at(self.earlier.count)
            marker = self._store.get(self.COMPLETION_KEY)
            if (
                isinstance(marker, Mapping)
                and marker.get("completed")
                and marker.get("max_tries") != self._max_tries
            ):
                self.since = self._try_number
                self._store.set(self.COMPLETION_KEY, {"completed": False, "since": self.since})
            else:
                self.trust_checkpoints = True
                since = marker.get("since") if isinstance(marker, Mapping) else None
                if isinstance(since, int):
                    self.since = since
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        # The outcomes left first, also after a failure: a retry resumes from them, and the marker
        # comes after them.
        self.batches.flush()
        if exc_type is None or issubclass(exc_type, AirflowSkipException):
            self._mark_completed()

    def _mark_completed(self) -> None:
        """
        Write the completion marker, or log that it could not be written.

        Best effort, like the batches: the indexed tasks did finish, and a store that is away must
        not fail a task whose work is done, nor turn a skip into a failure. Without the marker a
        later clear that keeps the task state resumes from the checkpoints instead of running
        every index again, as it does after a last batch that was lost.
        """
        try:
            self._store.set(
                self.COMPLETION_KEY,
                {
                    "completed": True,
                    "try_number": self._try_number,
                    "max_tries": self._max_tries,
                    "since": self.since,
                },
            )
        except Exception:
            self._log.exception(
                "Could not write the completion marker of the iterated task: a clear that keeps the "
                "task state will resume from its checkpoints instead of running every index again"
            )

    def trusts(self, checkpoint: IndexedTaskState, input_fingerprint: str | None) -> bool:
        """
        Whether an indexed task's ``checkpoint`` may settle it: written since the last clear, for its input.

        A checkpoint from before a clear (an older ``try_number`` than :attr:`since`) or for another
        input (another ``input_fingerprint``) is not trusted. Nor is any checkpoint of an input
        that has no fingerprint, one serde cannot serialize (a ``Path``, ``bytes``): nothing says
        the index still holds what the checkpoint was written for, and replaying a result for an
        input that changed hands downstream a wrong value. That indexed task runs again, which is
        said once per run.
        """
        if input_fingerprint is None:
            self._warn_no_fingerprint()
            return False
        return checkpoint.try_number >= self.since and checkpoint.fingerprint == input_fingerprint

    def _warn_no_fingerprint(self) -> None:
        if not self._warned_no_fingerprint:
            self._warned_no_fingerprint = True
            self._log.warning(
                "An input of the iterated task has no fingerprint (serde cannot serialize it), so "
                "its checkpoint cannot be matched to it: such indexed tasks run again on a retry "
                "instead of being replayed"
            )

    async def read(self, task: IndexedTaskInstance) -> IndexedTaskState | None:
        """
        Return the checkpoint an earlier attempt left for ``task`` (see :class:`EarlierCheckpoints`).

        None, without a read, for an input that has no fingerprint: no checkpoint can be matched to
        it (see :meth:`trusts`), so its values are not fetched from the store to be thrown away.
        """
        if task.input_fingerprint is None:
            self._warn_no_fingerprint()
            return None
        return await self.earlier.state_of(task.index)

    async def record(self, task: IndexedTaskInstance, state: IndexedTaskState) -> None:
        """Record ``task``'s outcome; it is written with its round (see :class:`CheckpointBatches`)."""
        await self.batches.add(task.index, state)

    def mark_reported(self, task: IndexedTaskInstance, state: IndexedTaskState) -> None:
        """
        Note that ``task``'s success or skip callback has run, for the outcome ``state``.

        By the attempt that recorded the outcome, which on a replay is an earlier one (see
        :meth:`CheckpointBatches.mark_reported`).
        """
        state.unreported = False
        self.batches.mark_reported(task.index, state.try_number)

    def flushed(self) -> AbstractContextManager[None]:
        """Write the outcomes left when the run's event loop closed (see :meth:`CheckpointBatches.flushed`)."""
        return self.batches.flushed()


class IndexedTaskInstanceNotStarted(Exception):
    """
    The outcome of an indexed task instance pulled before a kill and reached after it.

    Never raised: :meth:`IndexedTaskLifecycle.run` returns it as the instance's outcome, so that
    :meth:`IndexedTaskOutcomes.record` counts it apart from the failures. It ran no code, wrote
    no checkpoint and fires no callback; the next attempt runs it.
    """


@dataclass(frozen=True)
class UnreadIndex:
    """
    An index whose input could not be read or rendered, in place of its indexed task instance.

    A ``.map()`` callable runs, and template fields are rendered, when an index is read: what
    they raise is that index's outcome, as it is the mapped task instance's under ``.expand()``.
    A skip leaves the index out of the result, anything else fails it, and the siblings go on.
    No operator was created for it, so unlike a mapped task instance it fires no callback; nor
    does it write a checkpoint, so the next attempt reads its input again.
    """

    task_id: str
    index: int


class IterationState:
    """
    What a kill of one run of an iterated task must reach, kept apart from the operator's configuration.

    It holds the indexed operators in flight and those already killed, so that
    :meth:`IterableOperator.on_kill` reaches each one once; the stop flag a kill sets, which the
    executor consults before starting the next indexed task; and the threads the indexed operators
    are killed from. The rest of what a run holds is :class:`IterationRun`'s, which only exists while
    the run goes; this exists before it, so that a kill that arrives first still stops the run.

    A copy of the operator (``copy.copy`` in ``prepare_for_execution``, the deep copy of
    ``dag.partial_subset``) is another task with nothing in flight and no kill pending, so copying
    the state gives a fresh one. The
    operator renews it once a run ended, not when one starts: a rerun in the same process starts
    clean, while a kill that arrives before the run sets the stop flag on the state the run uses.
    """

    def __init__(self, log: Logger) -> None:
        # Keyed by identity: BaseOperator equality compares fields such as task_id, which every
        # indexed operator of one iterated task shares, so a set would hold one of them at most.
        self._in_flight: dict[int, BaseOperator] = {}
        self._lock = threading.Lock()
        # The runner calls on_kill() again after the execution timeout that made the run call
        # it first, and an indexed operator is killed once.
        self._killed: set[int] = set()
        # Plain attributes, not an Event and not guarded by the lock: on_kill() runs in the runner's
        # SIGTERM handler, on the main thread, between two bytecodes of whatever the loop thread was
        # doing, register() or unregister() under the lock included. A lock the handler takes that
        # its own thread holds would hang it, and starting a thread takes threading's own lock, so
        # request_stop() and request_kill() take none and start nothing: the killer thread of
        # killing() serves the requests and calls take_in_flight() itself. The requests travel on a
        # SimpleQueue, whose put() is reentrant and so safe in a handler that interrupts its thread.
        self._stop_requested = False
        self._kill_requests: queue.SimpleQueue[bool] = queue.SimpleQueue()
        self._kills_requested = 0
        self._kills_served = 0
        # The threads start_kill() started to kill the indexed operators in flight; see await_kill.
        self._kill_threads: list[threading.Thread] = []
        #: The iterated task's logger, which :meth:`kill` reports an ``on_kill`` failure to.
        self._log = log

    def __copy__(self) -> IterationState:
        return IterationState(self._log)

    def __deepcopy__(self, memo: dict[int, Any]) -> IterationState:
        return IterationState(self._log)

    def register(self, operator: BaseOperator) -> None:
        """Note that ``operator`` is executing, so a kill reaches it."""
        with self._lock:
            self._in_flight[id(operator)] = operator

    def unregister(self, operator: BaseOperator) -> None:
        """Note that ``operator`` is done, one way or another."""
        with self._lock:
            self._in_flight.pop(id(operator), None)

    def __contains__(self, operator: object) -> bool:
        with self._lock:
            return id(operator) in self._in_flight

    def take_in_flight(self) -> list[BaseOperator]:
        """Return the indexed operators in flight that were not handed out before, and mark them killed."""
        with self._lock:
            operators = [op for key, op in self._in_flight.items() if key not in self._killed]
            self._killed.update(map(id, operators))
        return operators

    def request_stop(self) -> None:
        """Ask the iteration to start nothing else; see :meth:`stop_requested`. Takes no lock."""
        self._stop_requested = True

    def request_kill(self) -> None:
        """
        Ask the killer thread of :meth:`killing` to kill the indexed operators in flight.

        Starts no thread and takes no lock a handler can hang on, so the runner's SIGTERM handler can
        call it: ``SimpleQueue.put`` is reentrant.
        """
        self._kills_requested += 1
        self._kill_requests.put(True)

    @contextmanager
    def killing(self, grace: KillGrace | None = None) -> Generator[None]:
        """
        Serve :meth:`request_kill` from a thread of its own while the block runs.

        The thread is started here, outside any signal handler, and sleeps on the queue of requests
        until one arrives. A request made before the block is served when the thread starts.

        With a ``grace``, the thread also keeps its time: once the first kill is served it waits
        that long for the next request, and tells the grace when none came. The run needs no
        timer for it, and the event loop none either.
        """

        def serve() -> None:
            # The grace runs from the first kill served; a later request does not start it again.
            started = False
            deadline: float | None = None
            while True:
                try:
                    # False closes the block; True is a request.
                    requested = self._kill_requests.get(
                        timeout=None if deadline is None else max(deadline - time.monotonic(), 0.0)
                    )
                except queue.Empty:
                    if grace is not None:
                        grace.expire()
                    deadline = None
                    continue
                if not requested:
                    return
                self.kill(self.take_in_flight())
                self._kills_served += 1
                if grace is not None and not started:
                    started = True
                    deadline = time.monotonic() + grace.seconds

        thread = threading.Thread(target=serve, name="iterable-operator-on-kill", daemon=True)
        thread.start()
        try:
            yield
        finally:
            self._kill_requests.put(False)

    def start_kill(self, kill: Callable[[], None]) -> None:
        """
        Run ``kill`` in a thread of its own, kept so that :meth:`await_kill` can wait for it.

        Starting a thread takes threading's own lock, so this is not for a signal handler: the
        handler's :meth:`IterableOperator.on_kill` calls :meth:`request_kill` instead.
        """
        thread = threading.Thread(target=kill, name="iterable-operator-on-kill", daemon=True)
        self._kill_threads.append(thread)
        thread.start()

    def kill(self, operators: list[BaseOperator]) -> None:
        """Call ``on_kill`` of each of ``operators``; what one raises does not keep the kill from the others."""
        # Whatever one raises, a BaseException included, is caught here as a plain error is.
        for operator in operators:
            try:
                operator.on_kill()
            except BaseException:
                self._log.exception("Error calling on_kill() for indexed task operator %s", operator.task_id)

    def await_kill(self, timeout: float) -> None:
        """
        Wait up to ``timeout`` seconds for the kills :meth:`start_kill` and :meth:`request_kill` started.

        Called by :meth:`IterationRun.run` once the loop closed and before the run
        concludes, so the task does not end, and the process with it, while an indexed operator's
        ``on_kill`` is still cleaning up. The threads are daemon threads: one that never returns
        holds the run for ``timeout`` at most, and the supervisor's SIGKILL bounds the rest.
        """
        deadline = time.monotonic() + timeout
        for thread in list(self._kill_threads):
            thread.join(max(0.0, deadline - time.monotonic()))
        while self._kills_served < self._kills_requested and time.monotonic() < deadline:
            time.sleep(0.01)

    def stop_requested(self) -> bool:
        """Whether :meth:`request_stop` was called; passed to the executor as its ``stop``."""
        return self._stop_requested


class KillGrace:
    """
    The time a kill leaves the indexed tasks in flight to come back, and what ends the wait for them.

    A sync indexed task stuck in blocking code cannot be interrupted, and its ``on_kill`` may not
    end it. The thread that serves the kill (see :meth:`IterationState.killing`) calls
    :meth:`expire` once ``seconds`` have passed since the kill was served, which completes the
    future the run's executor waits for next to the indexed tasks (see :meth:`watch`). Nothing
    is scheduled on the event loop until then: a timer pending there costs every iteration of
    the loop, kill or no kill.
    """

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self._lock = threading.Lock()
        self._expired = False
        self._watch: tuple[asyncio.AbstractEventLoop, asyncio.Future[None]] | None = None

    def watch(self, loop: asyncio.AbstractEventLoop) -> asyncio.Future[None]:
        """Return a future of ``loop`` that completes once the grace ran out; already done when it has."""
        future: asyncio.Future[None] = loop.create_future()
        with self._lock:
            self._watch = (loop, future)
            expired = self._expired
        if expired:
            future.set_result(None)
        return future

    def expire(self) -> None:
        """Complete the future being watched; called off the loop thread, so handed to the loop."""
        with self._lock:
            self._expired = True
            watch = self._watch
        if watch is not None:
            loop, future = watch
            # The loop may have closed since: the run is over then, and nobody waits.
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(self._complete, future)

    @staticmethod
    def _complete(future: asyncio.Future[None]) -> None:
        if not future.done():
            future.set_result(None)


class IndexedTaskOutcomes:
    """
    What the indexed tasks of one run ended with, and what the task ends with because of it.

    Entered by :meth:`IterationRun.run` around the loop that drives the indexed tasks.
    :meth:`record` takes each outcome: a skip is noted, an outcome the iteration cannot carry
    raises at once, any other failure is logged and collected. :meth:`conclude` turns what was
    collected, and whether the run's :class:`IterationState` was asked to stop, into the task's
    own outcome and raises it: killed, failed on the exception the runner judges, skipped over
    an empty input or because every indexed task skipped. Whatever
    exception leaves the block, those included, the failed indexed tasks' callbacks are reported
    on exit with the task's fate, so they say what the runner then does: retry, or fail for good.
    """

    #: How strongly a retry policy decision speaks for the task when several indexed tasks failed:
    #: one the policy fails the task on outweighs one it retries on, which outweighs the default.
    #: A reschedule weighs least: it uses no try, so it must not hide a sibling's failure that
    #: counts against the retries, and decides only when every failure is rescheduled.
    _DECISION_WEIGHT = {
        RetryAction.FAIL: 3,
        RetryAction.RETRY: 2,
        RetryAction.DEFAULT: 1,
        RetryAction.RESCHEDULE: 0,
    }
    _MAX_DECISION_WEIGHT = max(_DECISION_WEIGHT.values())

    #: How many failures are kept with their tracebacks, for the cause of the task's own failure. The
    #: others are counted: each was logged with its traceback when it was recorded, and keeping them
    #: all would hold every failed index's frames until the run ends.
    _KEPT_FAILURES = 10

    #: How many failures the retry policy is asked about in one go (see :meth:`_weigh`). One loop
    #: over a batch costs less per failure than one evaluation between the other work of each
    #: :meth:`record`, and a batch bounds the failures held for it.
    _WEIGHED_TOGETHER = 256

    def __init__(self, operator: IterableOperator, state: IterationState, context: Context) -> None:
        self._operator = operator
        self._state = state
        self._context = context
        self.total = 0
        #: Pulled before a kill and never started (see :class:`IndexedTaskInstanceNotStarted`).
        self.not_started = 0
        #: Still running when the wait for a kill ended (see :meth:`note_abandoned`).
        self.abandoned = 0
        self.failed = 0
        #: The first :attr:`_KEPT_FAILURES` failures, in the order they were recorded.
        self._failures: list[BaseException] = []
        #: The failure handed to the runner (see :meth:`_pick_failure_for_runner`), picked as the
        #: failures are recorded, and the retry policy's decision for it: None while there is no
        #: policy, or when it fails without a retry.
        self._failure_for_runner: BaseException | None = None
        self._decision: RetryDecision | None = None
        #: Read once: the policy and the attempt stay the same for every failure of the run.
        self._retry_policy = operator.retry_policy
        self._ti = context["ti"]
        #: The failures recorded since the retry policy was last asked, at most :attr:`_WEIGHED_TOGETHER`.
        self._unweighed: list[BaseException] = []
        #: The skipped indices, which the result leaves out, and the first skip, raised when every
        #: indexed task skipped.
        self.skipped: list[int] = []
        self._first_skip: AirflowSkipException | None = None
        #: The indices that succeeded with no return value to push, which the result reads as None
        #: without a fetch: a value missing at any other position was lost.
        self.returned_none: list[int] = []
        self._failed_runners: list[IndexedTaskRunner] = []

    def __enter__(self) -> IndexedTaskOutcomes:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        # Whatever the task ends with decides every failed indexed task's callback, so they agree.
        if exc_value is not None and self._failed_runners:
            self._report(exc_value)

    def note_failed(self, runner: IndexedTaskRunner) -> None:
        """
        Remember a failed indexed task's runner when it has a callback to wait for the task's fate.

        Without an ``on_failure_callback`` or ``on_retry_callback`` its report would only set the
        state of an indexed task instance nothing reads afterwards, so the runner, and the failure and
        context it holds, are not kept.
        """
        operator = runner.operator
        if operator.on_failure_callback or operator.on_retry_callback:
            self._failed_runners.append(runner)

    def note_abandoned(self, in_flight: int) -> None:
        """Remember that ``in_flight`` indexed tasks were still running when the wait for a kill ended."""
        self.abandoned = in_flight

    @property
    def log(self) -> Logger:
        """The operator's logger: the outcomes are logged under the task they belong to."""
        return self._operator.log

    @property
    def failed_runners(self) -> tuple[IndexedTaskRunner, ...]:
        """The runners of the indexed tasks that failed in this run, in the order they failed."""
        return tuple(self._failed_runners)

    def record(self, outcome: IndexedTaskOutcome) -> None:
        """Take one indexed task's outcome: nothing, a skip, not started, a failure, or one ending it."""
        task, exception = outcome.task, outcome.exception
        if isinstance(exception, IndexedTaskInstanceNotStarted):
            self.not_started += 1
            return
        self.total += 1
        if exception is None:
            if outcome.returned_none:
                self.returned_none.append(task.index)
            return
        if isinstance(exception, AirflowSkipException):
            self.skipped.append(task.index)
            if self._first_skip is None:
                self._first_skip = exception
            return
        # An outcome the iteration cannot carry stops it at once: every later indexed task would
        # end the same way.
        if (fail_fast := outcome.fail_fast()) is not None:
            raise fail_fast from exception
        self.log.exception(
            "An exception occurred for task_id %s with index %s", task.task_id, task.index, exc_info=exception
        )
        self.failed += 1
        if self.failed <= self._KEPT_FAILURES:
            self._failures.append(exception)
        if isinstance(exception, FAIL_WITHOUT_RETRY):
            # The first one is handed to the runner, which fails the task on it without asking the
            # retry policy: nothing outweighs it. Kept unless one is kept already.
            if self._failure_for_runner is None or self._decision is not None:
                self._failure_for_runner, self._decision = exception, None
        elif self._retry_policy is not None:
            self._unweighed.append(exception)
            if len(self._unweighed) == self._WEIGHED_TOGETHER:
                self._weigh()

    def _weigh(self) -> None:
        """
        Ask the retry policy about the failures recorded since it was last asked, and keep the heaviest.

        The first failure of the heaviest decision is kept (see :attr:`_DECISION_WEIGHT`), until a
        fail-fast exception or a failure the policy fails the task on is kept: nothing outweighs
        either, so the failures after it are not evaluated. Picking it as the failures come in, not
        from a list of every failure once the run ends, is what lets the failures past the first
        :attr:`_KEPT_FAILURES` go.
        """
        unweighed, self._unweighed = self._unweighed, []
        if self._failure_for_runner is None:
            weight = -1
        elif (
            self._decision is None
            or (weight := self._DECISION_WEIGHT[self._decision.action]) == self._MAX_DECISION_WEIGHT
        ):
            # A fail-fast exception, or a failure the policy fails the task on, is kept: nothing
            # outweighs it.
            return
        policy, ti = self._retry_policy, self._ti
        if TYPE_CHECKING:
            assert policy is not None  # Failures are only held for a policy.
        for exception in unweighed:
            try:
                decision = policy.evaluate(
                    exception=exception,
                    try_number=ti.try_number,
                    max_tries=ti.max_tries,
                    context=self._context,
                )
            except Exception:
                # As the runner does: a policy that fails to evaluate leaves the default.
                self.log.exception("Retry policy evaluation failed for an indexed task failure")
                decision = RetryDecision.default()
            # The heaviest decision speaks for the task, the default included: with a policy, the
            # runner is always handed an exception an indexed task raised. It evaluates the policy on
            # what it gets, and a rule written for the indexed tasks' exceptions would judge a group as
            # "anything else" (a catch-all FAIL rule fails for good what each failure alone would retry).
            if (heavier := self._DECISION_WEIGHT[decision.action]) > weight:
                self._failure_for_runner, self._decision, weight = exception, decision, heavier
                if weight == self._MAX_DECISION_WEIGHT:
                    return

    def conclude(self, length: int | None) -> list[int]:
        """
        Raise the task's outcome from what was recorded, or return the skipped indices.

        ``length`` is how many indexed tasks the resolved input gives, None while it was still being
        resolved; a kill names it.

        A kill comes first: with every killed indexed task returning normally there would be no
        failure to raise, the completion marker would be written and a result returned over
        XComs that do not exist, and a kill while the input resolves is not an empty input. The
        task then fails with :class:`IteratedTaskKilled`, an ordinary failure: a kill the API
        server did not order (a drained node, missed heartbeats, the supervisor enforcing the
        timeout) is retried when the task has retries left, as it is for a plain task, and one
        the server ordered ends as the server says, whatever is raised here. No marker is
        written, so the retry, or a later clear, resumes from the checkpoints of the indexed
        tasks that did finish. Then the failures, handed to the runner as the exception it judges; then an empty
        input, skipped as a mapped task over nothing is; then every indexed task skipped, which
        skips the task too.
        """
        if self._state.stop_requested():
            raise IteratedTaskKilled(self._killed_message(length)) from (
                self._kept_failures("Indexed task failures") if self.failed else None
            )
        if self.failed:
            self._weigh()
            raise self._pick_failure_for_runner()
        if self.total == 0:
            raise AirflowSkipException("The input to iterate over is empty.")
        if self._first_skip is not None and len(self.skipped) == self.total:
            raise self._first_skip
        return sorted(self.skipped)

    def _kept_failures(self, message: str) -> BaseExceptionGroup:
        """Group the failures kept with their tracebacks, with a note counting those that were not."""
        group = BaseExceptionGroup(message, self._failures)
        if (not_kept := self.failed - len(self._failures)) > 0:
            group.add_note(f"{not_kept} more indexed task(s) failed, each logged when it failed.")
        return group

    def _killed_message(self, length: int | None) -> str:
        """
        Say what a kill left behind, naming only the counts that are not zero.

        Before the input was resolved there is no count to give. Once it is, the indexed tasks
        that ran (the killed ones among them, which came back as failures), those the kill did
        not make return, those pulled before the kill and never started, and those never pulled
        add up to the length.
        """
        if length is None:
            return "The iterated task was killed before its input was resolved."
        parts = [f"{self.total} of {length} indexed tasks ran"]
        if self.abandoned:
            parts.append(f"{self.abandoned} still running when the wait for the kill ended")
        if self.not_started:
            parts.append(f"{self.not_started} pulled but never started")
        if never_pulled := length - self.total - self.abandoned - self.not_started:
            parts.append(f"{never_pulled} never pulled")
        return f"The iterated task was killed: {', '.join(parts)}."

    def _report(self, exception: BaseException) -> None:
        """
        Report each failed indexed task as what happens to the task: rescheduled, retried, or failed for good.

        Their callbacks were held back until every indexed task had run, so the retry callback of
        one no longer announces a retry a sibling's ``AirflowFailException`` then rules out. They
        run one after another, on the thread that ran the iteration. A task the retry policy
        reschedules fires none, as the runner fires none for it.
        """
        decision = self._get_decision(exception)
        if self._task_will_reschedule(decision):
            for runner in self._failed_runners:
                runner.report_reschedule()
            return
        task_will_retry = self._task_will_retry(exception, decision)
        for runner in self._failed_runners:
            runner.report_failure(task_will_retry=task_will_retry)

    def _get_decision(self, exception: BaseException) -> RetryDecision | None:
        """
        Return the retry policy's decision for ``exception``, None when no policy decides on it.

        No policy decides on a failure the runner never retries, nor when it fails to evaluate. The
        decision is the one :meth:`_weigh` kept for ``exception`` when it picked it for the runner,
        so inside the operator the policy is evaluated once per failure. The
        runner evaluates it once more on the exception handed over: with a policy that may answer
        differently each time (one that calls a model), the task can end otherwise than the
        callbacks announced.
        """
        if not _retryable(exception) or (policy := self._operator.retry_policy) is None:
            return None
        if self._decision is not None and self._failure_for_runner is exception:
            return self._decision
        ti = self._context["ti"]
        try:
            return policy.evaluate(
                exception=exception, try_number=ti.try_number, max_tries=ti.max_tries, context=self._context
            )
        except Exception:
            return None

    def _task_will_reschedule(self, decision: RetryDecision | None) -> bool:
        """
        Whether the runner reschedules the task on ``decision``: a RESCHEDULE within its bounds.

        Asked before the retries are looked at: a reschedule uses no try, so it goes ahead with none
        left. Past its bounds the task is retried or failed as for any other failure.
        """
        if decision is None or decision.action != RetryAction.RESCHEDULE:
            return False
        ti = self._context["ti"]
        if TYPE_CHECKING:
            assert isinstance(ti, RuntimeTaskInstance)
        return _reschedule_limit_reached(ti, decision, self._context) is None

    def _task_will_retry(self, exception: BaseException, decision: RetryDecision | None) -> bool:
        """
        Whether the runner retries the task for ``exception``, by the runner's own rules.

        No retry for the fail-fast exceptions nor for what is not an ``Exception`` (other than an
        ``AirflowTaskTimeout``), none when the retry policy's ``decision`` is FAIL, and otherwise a
        retry while the parent has attempts left (``IndexedTaskInstance.is_eligible_to_retry``). A
        group of failures is retried when each of them is: an indexed task's own
        ``AirflowTaskTimeout`` next to another indexed task's ``ValueError`` makes a
        ``BaseExceptionGroup``, which the runner retries like any failure.
        """
        if not _retryable(exception):
            return False
        if not self._failed_runners[0].task_instance.is_eligible_to_retry:
            return False
        return decision is None or decision.action != RetryAction.FAIL

    def _pick_failure_for_runner(self) -> BaseException:
        """
        Pick the exception the runner decides the task's outcome on.

        The runner classifies by exception type: a fail-fast exception fails without a retry, and a
        ``retry_policy`` matches rules against the type. A ``BaseExceptionGroup`` defeats both, so
        an indexed task's own exception is handed over whenever one decides: the first fail-fast
        one, the only one, or the one whose policy decision weighs most (see
        :attr:`_DECISION_WEIGHT`; a rescheduled one only when every failure is rescheduled). With
        several failures the others stay attached as its cause: the first :attr:`_KEPT_FAILURES`
        with their tracebacks, the rest counted, each logged with its traceback when it was
        recorded. Without a retry policy, several failures are raised as a group, which the task's
        own retries then apply to; with one, the first failure of the heaviest decision is handed
        over even when that decision is the default, as the runner evaluates the policy on what
        it is handed. The failure is picked as they are recorded (see :meth:`_weigh`), and the
        decision for it is kept for the callbacks (see :meth:`_get_decision`, also for the
        runner's own evaluation).
        """
        chosen = self._failure_for_runner
        if chosen is None:
            if self.failed == 1:
                return self._failures[0]
            return self._kept_failures("Multiple indexed task failures")
        if self.failed > 1:
            if chosen.__cause__ is None and chosen.__context__ is None:
                chosen.__cause__ = self._kept_failures("Multiple indexed task failures")
            else:
                # Raised from another exception, or while one was handled: that chain stays (setting
                # a cause would hide an implicit one), and the other failures kept are named.
                named = [repr(exc) for exc in self._failures if exc is not chosen]
                if not_named := self.failed - 1 - len(named):
                    named.append(f"{not_named} more, each logged when it failed")
                chosen.add_note(
                    f"{self.failed - 1} other indexed task(s) failed as well: " + "; ".join(named)
                )
        return chosen


def _resolve_alike(params: ParamsDict | dict, other: ParamsDict | dict) -> bool:
    """
    Whether ``params`` resolve to the values ``other`` do, as ``params == other`` says.

    ``ParamsDict.__eq__`` resolves every ``Param`` of both, validating each against its JSON schema,
    which an indexed task would pay for on every index. When each ``Param`` holds the same value
    under the same schema they resolve alike without that; only otherwise is the comparison made.
    A plain dict, which an operator's ``params`` may be typed as, holds no ``Param`` to look at.
    """
    if not isinstance(params, ParamsDict) or not isinstance(other, ParamsDict):
        return params == other
    if len(params) == len(other) and all(
        key in other
        and (param := params.get_param(key)).value == (other_param := other.get_param(key)).value
        and param.schema == other_param.schema
        for key in params
    ):
        return True
    return params == other


def _rendered_in_place(value: Any, *, renders_other_objects: bool) -> bool:
    """
    Whether rendering may change ``value`` itself.

    Rendering builds new strings, lists, tuples, sets and dicts for plain data and resolves an XComArg
    into a new value, leaving them as they are. It sets the attributes of an object with
    ``template_fields`` of its own, and of any other object only when ``renders_other_objects``: the
    operator overrides ``_render_nested_template_fields`` for types it knows, as the Kubernetes
    operator does for ``V1EnvVar``.
    """
    if value is None or isinstance(value, (str, bytes, int, float, bool, ResolveMixin)):
        return False
    if isinstance(value, (list, tuple, set)):
        return any(_rendered_in_place(item, renders_other_objects=renders_other_objects) for item in value)
    if isinstance(value, dict):
        return any(
            _rendered_in_place(item, renders_other_objects=renders_other_objects) for item in value.values()
        )
    return renders_other_objects or hasattr(value, "template_fields")


def _iter_resolvables(value: Any) -> Iterator[ResolveMixin]:
    """Yield the XComArgs in ``value``, where rendering finds them: in containers and template fields."""
    if isinstance(value, ResolveMixin):
        yield value
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_resolvables(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from _iter_resolvables(item)
    else:
        for field in getattr(value, "template_fields", ()):
            yield from _iter_resolvables(getattr(value, field, None))


class PartialObjectCopies:
    """
    The ``.partial()`` values of an iterated operator that each index renders a copy of.

    Rendering changes some objects in place (see :func:`_rendered_in_place`), and the partial kwargs
    are shared by every index of a run, rendered at the same time from several threads, where a
    mapped task instance unmaps in its own process. Each index gets its own copy of every value
    rendering changes, found by walking the lists, tuples, sets and dicts of those template fields;
    any other value stays shared, a lock or a large DataFrame included. What a copy keeps as it is:
    the Dag and its tasks, every XComArg (rendering resolves it into a new value without changing it)
    and the index's own mapped values. When ``copy.deepcopy`` refuses a value rendering changes (an
    object with a template that also holds a lock or a client), it gets a shallow copy whose template
    fields are copied the same way, so rendering never writes into the shared object.
    """

    def __init__(self, operator: IterableOperator, mapped_operator: MappedOperator) -> None:
        renders_other_objects = (
            mapped_operator.operator_class._render_nested_template_fields
            is not Templater._render_nested_template_fields
        )
        partial_kwargs = mapped_operator.partial_kwargs
        self._fields = [
            field
            for field in mapped_operator.template_fields
            if _rendered_in_place(partial_kwargs.get(field), renders_other_objects=renders_other_objects)
        ]
        self._renders_other_objects = renders_other_objects
        dag = operator.dag
        kept = itertools.chain(
            (dag, *dag.tasks, mapped_operator, operator),
            *(_iter_resolvables(partial_kwargs[field]) for field in self._fields),
        )
        self._kept = {id(value): value for value in kept}
        self._log = operator.log

    def copy_into(self, task: BaseOperator, mapped_kwargs: Mapping[str, Any]) -> None:
        """Give ``task`` its own copy of each template field that holds a value rendering changes in place."""
        if not self._fields:
            return
        memo = dict(self._kept)
        for value in mapped_kwargs.values():
            memo[id(value)] = value
            if isinstance(value, Mapping):  # a @task's op_kwargs
                memo.update((id(item), item) for item in value.values())
        for field in self._fields:
            setattr(task, field, self._copy(getattr(task, field), memo))

    def _copy(self, value: Any, memo: dict[int, Any]) -> Any:
        """Return ``value`` with a copy of each part rendering changes in place, the rest shared."""
        if id(value) in memo:
            return memo[id(value)]
        if isinstance(value, list):
            return [self._copy(item, memo) for item in value]
        if isinstance(value, tuple):
            items = (self._copy(item, memo) for item in value)
            return type(value)(*items) if hasattr(value, "_fields") else tuple(items)
        if isinstance(value, set):
            return {self._copy(item, memo) for item in value}
        if isinstance(value, dict):
            return {key: self._copy(item, memo) for key, item in value.items()}
        if not _rendered_in_place(value, renders_other_objects=self._renders_other_objects):
            return value
        try:
            return copy.deepcopy(value, memo)
        except Exception as e:
            # A templated object holding a lock or a client: its own fields are what rendering sets.
            try:
                shallow = copy.copy(value)
            except Exception:
                self._log.warning("Rendering the shared %r, which cannot be copied: %s", value, e)
                return value
            for name in getattr(value, "template_fields", ()):
                setattr(shallow, name, self._copy(getattr(value, name, None), memo))
            return shallow


class IndexedTaskUnmapper:
    """
    Build the indexed task of each index of one run: unmapped, with its params, rendered and fingerprinted.

    Unmapping and rendering go together, as in :meth:`MappedOperator.render_template_fields`: the
    operator is unmapped from the index's ``mapped_kwargs`` and its template fields rendered against
    the context the indexed task will run with. It holds what that needs and is the same for every
    index of the run: the mapped operator, the template environment and the run's
    :class:`InputFingerprint`. Called from worker threads, one index at a time per thread.
    """

    def __init__(
        self,
        operator: IterableOperator,
        mapped_operator: MappedOperator,
        context: Context,
        *,
        stop_requested: Callable[[], bool],
    ) -> None:
        self._params = operator.params
        self._expand_input = operator.expand_input
        self._inlets = operator.inlets
        self._outlets = operator.outlets
        self._mapped_operator = mapped_operator
        self._context = context
        self._jinja_env = operator.get_template_env(dag=operator.dag)
        self._partial_object_copies = PartialObjectCopies(operator, mapped_operator)
        # One per run, as it keeps what is the same for every index of the run.
        self._input_fingerprint = InputFingerprint(
            operator.partial_kwargs, stop_requested=stop_requested, log=operator.log
        )
        #: The outlets the indexed operators have that the iterated task does not declare, added in
        #: their ``__init__`` or while they ran, in the order they were noted; appended to from worker
        #: threads and from the loop, duplicates included.
        self.added_outlets: list[Any] = []
        #: Whether the operator the task iterates pushes its results, as built for an indexed task:
        #: an operator may set ``do_xcom_push`` in its own ``__init__``, not only through
        #: ``partial()``. The same for every indexed task; True until one is built.
        self.do_xcom_push = True

    def _with_own_params(self, mapped_kwargs: Mapping[str, Any]) -> Mapping[str, Any]:
        """
        Return ``mapped_kwargs`` with params of the indexed task's own, copied deeply from the partial ones.

        ``MappedOperator.unmap`` shares the partial params' ``Param`` objects with the operator it
        builds, and setting a value resolves it into that ``Param``. A mapped task instance is the
        only operator built in its process, but every indexed task is built in the iterated task's,
        so a param one indexed operator sets, in its ``__init__`` or while it runs, would reach the
        others. Handed to ``unmap`` as the mapped params, the copies replace every ``Param`` it
        shares, with the index's own mapped params merged in. Without partial params there is
        nothing to share.
        """
        partial_params = self._mapped_operator.params
        if not partial_params:
            return mapped_kwargs
        params = copy.deepcopy(partial_params)
        if "params" in mapped_kwargs:
            params.update(mapped_kwargs["params"])
        return {**mapped_kwargs, "params": params}

    def unmap(self, index: int, mapped_kwargs: Mapping[str, Any]) -> IndexedTaskInstance:
        """Build the indexed task of ``index`` from its ``mapped_kwargs``, rendered and fingerprinted."""
        context = self._context
        unmapped_task = self._mapped_operator.unmap(self._with_own_params(mapped_kwargs))
        self._partial_object_copies.copy_into(unmapped_task, mapped_kwargs)
        self.do_xcom_push = unmapped_task.do_xcom_push
        # Make sure deferred operators will always raise a DeferredTask exception when executed
        unmapped_task.start_from_trigger = False
        # The Dag result is the iterated task's XComIterable, pushed by the parent; what an indexed
        # task pushes under its ``<key>_<index>`` is a part of it, not a result of its own.
        unmapped_task.returns_dag_result = False

        indexed_ti = IndexedTaskInstance.create_indexed_task(
            context=context,
            index=index,
            operator=unmapped_task,
        )
        if not _resolve_alike(unmapped_task.params, self._params):
            # Processed as a mapped task instance's are; the parent's processed params, which
            # clone_context copies into every indexed context, stand for any other index.
            indexed_ti.own_params = process_params(
                context["dag"], unmapped_task, context["dag_run"].conf, suppress_exception=False
            )
        if unmapped_task.inlets != self._inlets or unmapped_task.outlets != self._outlets:
            indexed_ti.own_assets = self._build_own_assets(indexed_ti)

        # Rendered against the context the indexed task will execute with (its own ti, task, params
        # and store view), not the parent's: a template must read the same values as execute() does.
        unmapped_task._do_render_template_fields(
            parent=unmapped_task,
            template_fields=self._mapped_operator.template_fields,
            context=indexed_ti.context_for(context),
            jinja_env=self._jinja_env,
            # The values an upstream returned are data, not templates, as for a mapped task instance.
            seen_oids=self._expand_input.get_resolved_oids(mapped_kwargs),
        )
        # Taken once rendered, so the partial kwargs an upstream provides are in it with their value.
        indexed_ti.input_fingerprint = self._input_fingerprint.compute(mapped_kwargs, unmapped_task)
        return indexed_ti

    def note_outlets(self, outlets: Iterable[Any]) -> list[Any]:
        """
        Note those of an indexed operator's ``outlets`` the iterated task does not declare; return them.

        An indexed operator comes by outlets of its own in its ``__init__`` or while it runs, as a
        ``@task`` that returns an Asset does. Both are noted once it succeeded, and from its
        checkpoint when a retry replays it instead of running it. Not before: an indexed task that
        skips or fails wrote nothing, and reporting its outlet would register an asset event for
        it, as no skipped mapped task instance does. An outlet a callback adds is not noted: a
        task's outlets are reported before its success callbacks run, for a plain task too.
        """
        added = [outlet for outlet in outlets if outlet not in self._outlets]
        self.added_outlets.extend(added)
        return added

    @staticmethod
    def _build_own_assets(indexed_ti: IndexedTaskInstance) -> dict[str, Any]:
        """
        Build the asset keys of the context for an operator whose ``__init__`` changed its inlets or outlets.

        What ``context_update_for_unmapped`` sets for a mapped task instance, with the accessors built
        here, on the worker thread, as the task runner builds the parent's before execute: building
        makes blocking supervisor calls, which an async operator would otherwise make on the event loop.
        """
        own_assets = build_asset_context(indexed_ti)
        own_assets["inlet_events"].build_lookups()
        if (asset_state_store := own_assets.get("asset_state_store")) is not None:
            asset_state_store.build_lookups()
        return dict(own_assets)


class IndexedTaskLifecycle:
    """
    One indexed task of a run, from its checkpoint to its outcome.

    :meth:`run` settles it from its checkpoint on a retry, or runs its operator, writes its checkpoint
    and then publishes it, records its skip or records its failure. Every step returns the outcome
    :class:`IndexedTaskOutcome` the run records; what a step raises is the indexed task's outcome
    (see :func:`keeps_failure_to_its_indexed_task`), not the end of the run.
    """

    def __init__(self, run: IterationRun, task: IndexedTaskInstance, executor: AsyncAwareExecutor) -> None:
        self._run = run
        self.task = task
        self._executor = executor
        # The indexed task runs against its own view of the context (see IndexedTaskRunner.indexed_context),
        # with its own outlet events: indexed tasks run concurrently and each needs its events
        # attributed correctly so they can be checkpointed and merged individually (see
        # IndexedTaskState.record_outlet_events and IndexedTaskRunner.merge_outlet_events_into).
        self._runner = IndexedTaskRunner(task_instance=task, register=run.state)

    async def run(self) -> IndexedTaskOutcome:
        """Settle the indexed task from its checkpoint, or run it; return its outcome."""
        task = self.task
        runner = self._runner
        context = self._run.context
        # Checkpoints are consulted only on a retry that is not a rerun after a clear (see Checkpoints).
        if (
            self._run.checkpoints.trust_checkpoints
            and (replayed := await self._replay_checkpoint()) is not None
        ):
            return replayed

        # Pulled before the kill and reached after it. on_kill() reaches the operators that started
        # and the stop flag keeps the executor from pulling more; an indexed task is neither until its runner
        # starts, so a kill that lands while its checkpoint is read above would otherwise start it
        # after the kill. A sync indexed task is still handed to the pool below, whose threads are as many
        # as the calls in flight, so only that pickup remains.
        if self._run.state.stop_requested():
            return IndexedTaskOutcome(
                task,
                exception=IndexedTaskInstanceNotStarted(
                    f"Indexed task {task.task_id}[{task.index}] was pulled before the kill and never started"
                ),
            )

        try:
            if task.is_async:
                with runner:
                    result = await runner.arun(context)
            else:
                # Entered and exited in the worker thread with execute, so what the exit does runs
                # there too, as the reports below do (see _report).

                def run_indexed_task():
                    with runner:
                        return runner.run(context)

                result = await self._executor.run_sync(run_indexed_task)

            indexed_task_state = IndexedTaskState(
                status=TaskInstanceState.SUCCESS,
                fingerprint=task.input_fingerprint,
                try_number=task.try_number,
                # Until its callback ran; nothing to wait for without one.
                unreported=bool(task.task.on_success_callback),
            )
            # The result is checkpointed as well as pushed to XCom: the runner deletes every XCom
            # key listed by the server before each attempt (xcom_keys_to_clear), so XCom alone
            # cannot survive a retry, while the state store does. The checkpoint is recorded here,
            # inside the coroutine, and written with its round (see CheckpointBatches), so the
            # writes overlap with the indexed tasks still running. With a state_store_backend
            # configured the checkpoint holds only a reference to the payload.
            if result is not None and task.do_xcom_push:
                indexed_task_state.result = result
            elif task.pushed_return_value is not None:
                # Pushed by the operator itself, which do_xcom_push does not govern: the retry
                # replays it as it replays the other pushed XComs.
                indexed_task_state.result = task.pushed_return_value
            indexed_task_state.record_outlet_events(runner.outlet_events)
            if task.task.outlets:
                indexed_task_state.record_outlets(self._run.unmapper.note_outlets(task.task.outlets))
            # Written with the one checkpoint, not per push: a retry that skips this indexed task pushes
            # them again, as the runner has deleted them by then.
            if task.pushed_xcoms:
                indexed_task_state.xcoms = dict(task.pushed_xcoms)
            await self._run.checkpoints.record(task, indexed_task_state)
        except (asyncio.CancelledError, AirflowTaskTimeout) as stopped:
            if isinstance(stopped, AirflowTaskTimeout) and runner.timed_out_on_its_own:
                # Raised by the operator in its worker thread, which the parent's signal never
                # reaches: this indexed task's own failure, as it is the mapped task instance's under
                # .expand(); the siblings go on.
                return await self._record_failure(stopped)
            # Not this indexed task's outcome: it is being stopped from outside, by the executor
            # cancelling it or by the parent's execution_timeout, whose signal handler raises on the
            # main thread in whichever indexed task happens to run there. Both go on unchanged, so a
            # cancellation stays one and the timeout reaches the runner, which retries the task. The
            # indexed task the timeout struck is reported with the others (a cancelled one has nothing).
            if isinstance(stopped, asyncio.CancelledError):
                if not self._cancellation_requested():
                    # Nobody cancelled this indexed task: its operator let a cancellation of its own
                    # escape (a client library cancelling what it awaited). That is its failure, as
                    # it is the mapped task instance's under .expand(), and the siblings go on.
                    return await self._record_failure(
                        RuntimeError(
                            f"Indexed task {task.task_id}[{task.index}] ended with an "
                            "asyncio.CancelledError nobody asked for: its operator let one escape"
                        )
                    )
                # A sync indexed task's thread may still be running: it gets no checkpoint from here on,
                # so its exit must report nothing either (see IndexedTaskRunner.cancel).
                runner.cancel()
            if runner.failure is not None:
                self._run.outcomes.note_failed(runner)
            raise
        except AirflowSkipException as skipped:
            return await self._record_skip(skipped)
        except CheckpointSerializationError as refused:
            return await self._publish_without_checkpoint(indexed_task_state, result, refused)
        except BaseException as e:
            return await self._record_failure(e)

        return await self._publish(indexed_task_state, result)

    @staticmethod
    def _cancellation_requested() -> bool:
        """Whether the asyncio task running this indexed task was asked to cancel, by the run or a kill."""
        current = asyncio.current_task()
        return current is None or current.cancelling() > 0

    @keeps_failure_to_its_indexed_task
    async def _replay_checkpoint(self) -> IndexedTaskOutcome | None:
        """
        Settle the indexed task from its checkpoint on a retry, or return None for it to run.

        A checkpoint the run's :class:`Checkpoints` does not trust (from before a clear, or for
        another input) is not replayed. A SUCCESS checkpoint is replayed: its result, other XComs and
        outlet events are pushed again, as the runner deleted the XComs before this attempt. A
        SKIPPED one is skipped again. A read or a replay that fails is the indexed task's outcome and
        leaves the checkpoint as it is: the indexed task cannot tell whether it already succeeded, so
        it does not run, and the next retry reads or replays the checkpoint again. A checkpoint serde
        refuses to restore is the exception: it would be refused on every retry, so the indexed
        task runs again as if there were none, with a warning.
        """
        task = self.task
        log = self._run.log
        try:
            indexed_task_state = await self._run.checkpoints.read(task)
        except CheckpointDeserializationError as e:
            # Refused on this attempt, it is refused on every one: kept as the outcome, the indexed
            # task could never finish again, so it runs as if there were no checkpoint.
            log.warning(
                "Running task instance %s for %s again: its checkpoint cannot be restored: %s",
                task.index,
                task.task_id,
                e,
            )
            return None
        if indexed_task_state is None:
            return None
        if not self._run.checkpoints.trusts(indexed_task_state, task.input_fingerprint):
            log.info(
                "Running task instance %s for %s again: its checkpoint is from before the task was "
                "cleared or for another input",
                task.index,
                task.task_id,
            )
            return None
        if indexed_task_state.status == TaskInstanceState.SUCCESS:
            log.info(
                "Skipping task instance %s for %s which already succeeded on a previous attempt",
                task.index,
                task.task_id,
            )
            if indexed_task_state.result is not None:
                await self._push_result(indexed_task_state.result)
            for key, value in (indexed_task_state.xcoms or {}).items():
                await task.axcom_push(key=key, value=value)
            if indexed_task_state.outlet_events:
                indexed_task_state.replay_outlet_events(self._run.context["outlet_events"])
            if indexed_task_state.outlets:
                self._run.unmapper.note_outlets(indexed_task_state.rebuild_outlets())
            if indexed_task_state.unreported:
                # The attempt that recorded it ended before its success callback ran.
                self._runner.adopt_context(self._run.context)
                await self._report_success(indexed_task_state)
            return IndexedTaskOutcome(task, returned_none=indexed_task_state.result is None)
        if indexed_task_state.status == TaskInstanceState.SKIPPED:
            for key, value in (indexed_task_state.xcoms or {}).items():
                await task.axcom_push(key=key, value=value)
            if indexed_task_state.unreported:
                # The attempt that recorded it ended before its skip callback ran.
                self._runner.adopt_context(self._run.context)
                await self._report_skip(indexed_task_state)
            return IndexedTaskOutcome(
                task,
                exception=AirflowSkipException(
                    f"Indexed task {task.task_id}[{task.index}] was skipped on a previous attempt"
                ),
            )
        return None

    @keeps_failure_to_its_indexed_task
    async def _publish(self, indexed_task_state: IndexedTaskState, result: Any | None) -> IndexedTaskOutcome:
        """
        Publish the result of the succeeded indexed task and report it, once its SUCCESS outcome is recorded.

        The outcome becomes durable with its round (see :class:`CheckpointBatches`), so neither step
        waits for the write: an attempt killed hard before the round was written runs the indexed
        task again on the retry, and its success callback fires again, as the operator's own work
        would run again after a kill during ``execute``. A push or a report that fails, a callback
        raising a BaseException included, leaves the recorded SUCCESS as it is, so the retry replays
        the result (see :meth:`_replay_checkpoint`) instead of running the operator again. The
        callback runs once per outcome: the outcome says whether it has still to run
        (``IndexedTaskState.unreported``), so a push that failed before it leaves it to the replay,
        and a replay of an outcome whose callback ran does not run it again. What the callback
        pushed or emitted is recorded once it ran (see :meth:`_record_what_the_callback_added`).
        """
        # The checkpoint holds a result when the indexed task returned one with do_xcom_push, or pushed
        # return_value itself, so it alone decides whether there is a return_value_<index> to push.
        if indexed_task_state.result is not None:
            await self._push_result(indexed_task_state.result)
        await self._report_success(indexed_task_state)
        return IndexedTaskOutcome(self.task, result, returned_none=indexed_task_state.result is None)

    async def _report_success(self, indexed_task_state: IndexedTaskState) -> None:
        """
        Run the success report of an indexed task whose outcome is recorded and whose result is pushed.

        After the push, as for a plain task: the callback can read the result, and does not fire for
        a result nobody can read. Then the outcome loses its "not reported yet" mark, with what the
        callback pushed or emitted recorded next to it.
        """
        await self._report_once(
            self._runner.report_success, self.task.task.on_success_callback, indexed_task_state
        )
        self._runner.merge_outlet_events_into(self._run.context["outlet_events"])
        if indexed_task_state.unreported:
            await self._record_what_the_callback_added(indexed_task_state)

    async def _record_what_the_callback_added(self, state: IndexedTaskState) -> None:
        """
        Note that the callback of the outcome ``state`` ran, recording the outcome again when it added to it.

        The outcome was recorded before its success or skip callback ran, so that the callback speaks
        for recorded work. A retry replays the checkpoint without running the callback again, and the
        runner has deleted the XComs by then: the XComs the callback pushed, and for a success the
        outlet events it emitted, must be in the checkpoint to survive. The second record replaces
        the first while it is pending, or lands in a later batch, where the reader takes the later
        one. A hard kill in between loses the additions, not the outcome. Without additions, or
        when they cannot be serialized, the recorded outcome is only marked as reported: the
        callback did run, and must not run again for it.
        """
        task = self.task
        recorded = (state.xcoms, state.result, state.outlet_events, state.try_number)
        xcoms = state.xcoms or {}
        # By identity: a pushed value may not compare (an array), and a key pushed again is a new value.
        if len(task.pushed_xcoms) != len(xcoms) or any(
            xcoms.get(key) is not value for key, value in task.pushed_xcoms.items()
        ):
            state.xcoms = dict(task.pushed_xcoms)
        if state.status == TaskInstanceState.SUCCESS:
            if state.result is None and task.pushed_return_value is not None:
                state.result = task.pushed_return_value
            state.add_outlet_events(self._runner.outlet_events)
        if (state.xcoms, state.result, state.outlet_events) == recorded[:3]:
            self._run.checkpoints.mark_reported(task, state)
            return
        state.unreported = False
        # Recorded by this attempt, also for a replay: the outcome is written again, and wins.
        state.try_number = task.try_number
        try:
            await self._run.checkpoints.record(task, state)
        except CheckpointSerializationError as refused:
            self._run.log.warning(
                "What the callback of task instance %s for %s pushed is not replayed on a retry: "
                "it cannot be serialized for the task state store: %s",
                task.index,
                task.task_id,
                refused,
            )
            state.xcoms, state.result, state.outlet_events, state.try_number = recorded
            self._run.checkpoints.mark_reported(task, state)

    async def _publish_without_checkpoint(
        self, indexed_task_state: IndexedTaskState, result: Any | None, refused: CheckpointSerializationError
    ) -> IndexedTaskOutcome:
        """
        Publish a succeeded indexed task whose result or pushed XCom a checkpoint cannot hold.

        A checkpoint is serialized with serde for the task state store, whatever XCom backend is
        configured, and a custom backend may take a value serde refuses. The XCom backend decides,
        as it does for a mapped task instance: the result is pushed first, and only a push that
        works makes the indexed task a success. It then has no checkpoint, so a retry runs it
        again. A push that fails is the indexed task's failure, reported with its retry or failure
        callback, and not with the success callback of a result nobody can read.
        """
        task = self.task
        self._run.log.warning(
            "Task instance %s for %s gets no checkpoint, so a retry of the task runs it again: its "
            "result or a pushed XCom cannot be serialized for the task state store: %s",
            task.index,
            task.task_id,
            refused,
        )
        try:
            if indexed_task_state.result is not None:
                await self._push_result(indexed_task_state.result)
        except (asyncio.CancelledError, AirflowTaskTimeout):
            raise
        except BaseException as e:
            return await self._record_failure(e)
        return await self._report_success_of_pushed(result, pushed=indexed_task_state.result is not None)

    @keeps_failure_to_its_indexed_task
    async def _report_success_of_pushed(self, result: Any | None, *, pushed: bool) -> IndexedTaskOutcome:
        await self._report(self._runner.report_success, self.task.task.on_success_callback)
        self._runner.merge_outlet_events_into(self._run.context["outlet_events"])
        # Decided after the callback, which may push return_value itself.
        returned_none = not pushed and self.task.pushed_return_value is None
        return IndexedTaskOutcome(self.task, result, returned_none=returned_none)

    @keeps_failure_to_its_indexed_task
    async def _record_skip(self, skipped: AirflowSkipException) -> IndexedTaskOutcome:
        """
        Checkpoint the skipped indexed task as SKIPPED, report it and return the skip as the outcome.

        A BaseException from ``on_skipped_callback`` is the indexed task's outcome, as for a success,
        and leaves the recorded SKIPPED, which the retry replays. The XComs it pushed before it
        skipped are recorded with it: the runner deletes them before a retry, and a skipped mapped
        task instance keeps its own.
        """
        task = self.task
        skipped_state = IndexedTaskState(
            status=TaskInstanceState.SKIPPED,
            fingerprint=task.input_fingerprint,
            try_number=task.try_number,
            xcoms=dict(task.pushed_xcoms) or None,
            unreported=bool(task.task.on_skipped_callback),
        )
        try:
            await self._run.checkpoints.record(task, skipped_state)
        except CheckpointSerializationError as refused:
            self._run.log.warning(
                "The XComs task instance %s for %s pushed before it skipped are not replayed on a "
                "retry: they cannot be serialized for the task state store: %s",
                task.index,
                task.task_id,
                refused,
            )
            skipped_state.xcoms = None
            await self._run.checkpoints.record(task, skipped_state)
        await self._report_skip(skipped_state)
        return IndexedTaskOutcome(task, exception=skipped)

    async def _report_skip(self, skipped_state: IndexedTaskState) -> None:
        """Run the skip report of an indexed task whose SKIPPED outcome is recorded, and note that it ran."""
        await self._report_once(self._runner.report_skip, self.task.task.on_skipped_callback, skipped_state)
        if skipped_state.unreported:
            await self._record_what_the_callback_added(skipped_state)

    async def _report_once(
        self, report: Callable[[], None], callbacks: Sequence[Callable], state: IndexedTaskState
    ) -> None:
        """
        Run ``report``, and note that it ran even when a callback raised what nothing catches.

        A callback that raises a ``BaseException`` did fire: left as not reported, it would fire,
        and fail, again on every retry that replays the indexed task. A cancellation or the
        parent's timeout is another matter: the callback may not have started, so the outcome
        stays as it is and the retry reports it, at the price of a callback that may fire twice.
        """
        try:
            await self._report(report, callbacks)
        except (asyncio.CancelledError, AirflowTaskTimeout):
            raise
        except BaseException:
            if state.unreported:
                self._run.checkpoints.mark_reported(self.task, state)
            raise

    async def _record_failure(self, exception: BaseException) -> IndexedTaskOutcome:
        """Note the failed indexed task for its callbacks, checkpoint it as UP_FOR_RETRY and return it as the outcome."""
        task = self.task
        if self._runner.failure is None:
            self._runner.fail_after_its_run(exception)
        self._run.outcomes.note_failed(self._runner)
        # Recorded with the input and the attempt, like the other outcomes, so the next attempt
        # tells a plain retry apart from a clear or a changed input and logs only the latter. A
        # round write that fails keeps the outcome for the next one (see CheckpointBatches); anything
        # else recording raises leaves the outcome as it is too: the indexed task failed either way,
        # and without the checkpoint the retry runs it again, as it would after UP_FOR_RETRY.
        try:
            await self._run.checkpoints.record(
                task,
                IndexedTaskState(
                    status=TaskInstanceState.UP_FOR_RETRY,
                    fingerprint=task.input_fingerprint,
                    try_number=task.try_number,
                ),
            )
        except (asyncio.CancelledError, AirflowTaskTimeout):
            raise
        except Exception:
            self._run.log.exception(
                "Could not checkpoint task instance %s for %s as up for retry", task.index, task.task_id
            )
        return IndexedTaskOutcome(task, exception=exception)

    async def _report(self, report: Callable[[], None], callbacks: Sequence[Callable]) -> None:
        """
        Run the indexed task's success or skip report where its code ran.

        On the loop for an async operator, in a worker thread for a sync one, where a synchronous
        SDK call made from the callback waits its turn for the channel instead of holding up the loop.
        Without ``callbacks`` the report only sets the state and ``end_date``, which makes no SDK
        call, so it runs on the loop and spares the indexed task a thread hand-off.
        """
        if self.task.is_async or not callbacks:
            report()
        else:
            await self._executor.run_sync(report)

    async def _push_result(self, value: Any) -> None:
        """Push ``value`` as the indexed task's return value."""
        await self.task.axcom_push(key=BaseXCom.XCOM_RETURN_KEY, value=value)


class SwallowedTimeout:
    """
    Keep the parent's ``execution_timeout`` when the event loop swallows it.

    The timeout is an ``AirflowTaskTimeout`` raised by a signal handler on the main thread, wherever
    that thread is. While the loop waits, or runs a step of an indexed task's coroutine, the exception
    reaches the run. While the loop runs one of its own callbacks (a wake-up from a worker thread, the
    result of a sync indexed task being handed over), asyncio catches it there, reports it to the
    loop's exception handler and goes on: the task would run past its timeout and could end as a
    success, or wait forever for a result whose hand-over was interrupted.

    As the loop's exception handler while the indexed tasks run, this keeps such a timeout, asks
    the run to stop and stops the loop, so that the run gets control back; leaving the block raises
    the timeout as if it had arrived there. Anything else goes to the loop's default handler.

    Stopping the loop is not enough on its own: it interrupts nothing when what the loop was run
    for completes in the same iteration. The loop then returns normally, and the indexed tasks in
    flight would go on unkilled until the next of them finishes. So the run also asks
    :meth:`raise_kept` each time the loop hands control back.
    """

    def __init__(self, state: IterationState) -> None:
        self._state = state
        self._kept: AirflowTaskTimeout | None = None

    @contextmanager
    def watching(self, loop: asyncio.AbstractEventLoop) -> Generator[None]:
        """Watch ``loop`` for the block; on leaving it, raise the timeout kept, over whatever ended it."""
        loop.set_exception_handler(self._handle)
        try:
            yield
        finally:
            loop.set_exception_handler(None)
            self.raise_kept()

    def raise_kept(self) -> None:
        """Raise the timeout kept, if any."""
        if self._kept is not None:
            raise self._kept

    def _handle(self, loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        exception = context.get("exception")
        # Only out of a callback the loop ran ("handle"): a timeout a task ended with reaches the
        # run through that task.
        if not isinstance(exception, AirflowTaskTimeout) or "handle" not in context:
            loop.default_exception_handler(context)
            return
        if self._kept is None:
            self._kept = exception
            self._state.request_stop()
            loop.stop()


class IterationRun:
    """
    One run of an iterated task, driving every index of its input to an outcome.

    Made by :meth:`IterableOperator.execute` and dropped with the run. It holds what the run shares
    between its indexed tasks, which the operator, a Dag node, has no use for between runs: the
    context, the :class:`Checkpoints`, the :class:`IndexedTaskOutcomes` and the resolved input. Its
    collaborators do the rest: the :class:`IndexedTaskUnmapper` builds each index's indexed task, an
    :class:`IndexedTaskLifecycle` takes that task to its outcome, and the operator's
    :class:`IterationState`, handed in as it exists before the run, is what a kill reaches.
    """

    # How long the run waits for its threads to end once it is over: the executor's worker and
    # coroutine shutdown, and the thread on_kill() kills the indexed operators from.
    _SHUTDOWN_TIMEOUT: float = 10.0
    #: How much longer than the kill itself the run waits for the loop to hand its end back.
    _KILL_HAND_OVER_MARGIN: float = 1.0

    def __init__(
        self,
        *,
        operator: IterableOperator,
        unmapper: IndexedTaskUnmapper,
        state: IterationState,
        context: Context,
    ) -> None:
        self._operator = operator
        self.unmapper = unmapper
        self.state = state
        self.context = context
        #: How many indexed tasks run at once, which is also how many outcomes a checkpoint batch holds.
        self.max_workers = operator.max_workers
        self.checkpoints = Checkpoints(context, round_size=self.max_workers, log=self.log)
        self.outcomes = IndexedTaskOutcomes(operator, state, context)
        #: The input resolved for this task instance, once ``aresolve`` returned.
        self.resolved: Resolved | None = None

    @property
    def log(self) -> Logger:
        """The iterated task's logger: what the run logs belongs to that task."""
        return self._operator.log

    @property
    def length(self) -> int | None:
        """How many indexed tasks the resolved input gives, or None while it is still being resolved."""
        return self.resolved.length if self.resolved is not None else None

    def run(self) -> tuple[XComIterable | None, list[int]]:
        """Run every index to completion; return the task's result and the skipped indices."""
        try:
            skipped = self._run_indexed_tasks()
        except AirflowSkipException:
            # The task skips as a whole: its input was empty, or every indexed task skipped. The
            # runner pushes nothing for a skipped task, so the result, with no item to read, is
            # pushed here: a downstream task that still runs (none_failed) then gets an empty
            # sequence, as it does after a mapped task over nothing, not None.
            if (nothing := self._build_result([], length=0)) is not None:
                ti = self.context["ti"]
                if TYPE_CHECKING:
                    assert isinstance(ti, RuntimeTaskInstance)
                _push_xcom_if_needed(nothing, ti, self.log)
            raise
        return self._build_result(skipped, returned_none=self.outcomes.returned_none), skipped

    def _build_result(
        self, skipped: list[int], *, length: int | None = None, returned_none: Sequence[int] = ()
    ) -> XComIterable | None:
        """
        Return the task's result, which reads the items left once ``skipped`` are taken out, or None.

        ``length`` is the resolved input's unless given: a task that skips as a whole has no item
        to read, which a length of zero says without listing every index as skipped.
        """
        if not (self.unmapper.do_xcom_push and self.resolved):
            return None
        ti = self.context["ti"]
        # Where the items were pushed: inside a loop, every reader then reads this pass's items.
        own = build_own_coordinate(ti)
        return XComIterable(
            task_id=self._operator.task_id,
            dag_id=self._operator.dag_id,
            run_id=self.context["run_id"],
            length=self.length if length is None else length,
            map_index=ti.map_index,
            skipped=skipped,
            region_id=own.region_id,
            region_index=own.region_index,
            returned_none=returned_none,
            try_number=ti.try_number,
        )

    async def _indices(self) -> AsyncIterator[int]:
        # Resolved by the executor on the running event loop, so the input's XCom reads go
        # through asend and do not hold up the indexed tasks' own SDK calls (see
        # AsyncAwareExecutor.imap_unordered). Each index is read by its own indexed task (see
        # _run_index), so what reading it raises is that index's outcome.
        self.resolved = await self._operator.expand_input.aresolve(self.context)
        for index in range(self.resolved.length):
            yield index

    def _run_indexed_tasks(self) -> list[int]:
        """Run every index to completion; return the skipped indices."""
        max_workers = self.max_workers
        self.log.info("Running tasks with %d workers", max_workers)
        # Until when a kill started below is waited for; None while none was.
        kill_deadline: float | None = None
        kill_grace = KillGrace(self._SHUTDOWN_TIMEOUT)
        with self.checkpoints, self.outcomes, self.state.killing(kill_grace):
            try:
                # The checkpoints left are written once the loop closed, failure or not.
                with (
                    self.checkpoints.flushed(),
                    event_loop() as loop,
                    AsyncAwareExecutor(
                        loop=loop, max_workers=max_workers, shutdown_timeout=self._SHUTDOWN_TIMEOUT
                    ) as executor,
                ):
                    try:
                        swallowed_timeout = SwallowedTimeout(self.state)
                        with swallowed_timeout.watching(loop):
                            for outcome in executor.imap_unordered(
                                partial(self._run_index, executor),
                                self._indices(),
                                stop=self.state.stop_requested,
                                until=kill_grace.watch(loop),
                                check=swallowed_timeout.raise_kept,
                            ):
                                self.outcomes.record(outcome)
                    except BaseException:
                        # Whatever ends the loop early (the parent's execution_timeout, a failure that
                        # stops the task) is followed by the executor cancelling the coroutines, which
                        # would leave nothing registered for on_kill(); kill what is in flight first,
                        # off the loop thread, so that an indexed operator's synchronous SDK call in on_kill
                        # waits its turn while the loop goes on serving the indexed tasks' calls in flight.
                        # Awaited here, unlike on_kill()'s own thread: the loop keeps running meanwhile.
                        self.state.request_stop()
                        in_flight = self.state.take_in_flight()
                        # On a thread of its own, as on_kill()'s is, and waited for as long as the
                        # SIGTERM path waits: an on_kill that never returns (a cancel call with no
                        # network timeout) holds the run for _SHUTDOWN_TIMEOUT, not forever. One
                        # deadline for this wait and the one below; the executor's shutdown in
                        # between has its own, for the indexed tasks to unwind.
                        self.state.start_kill(partial(self.state.kill, in_flight))
                        kill_deadline = time.monotonic() + self._SHUTDOWN_TIMEOUT
                        # The wait is bounded on the loop's side too: the result of the thread is
                        # handed back in a callback of the loop, and the parent's timeout landing
                        # there is caught and dropped by asyncio, which would leave this waiting
                        # for a result that never comes.
                        try:
                            loop.run_until_complete(
                                asyncio.wait_for(
                                    asyncio.to_thread(self.state.await_kill, self._SHUTDOWN_TIMEOUT),
                                    timeout=self._SHUTDOWN_TIMEOUT + self._KILL_HAND_OVER_MARGIN,
                                )
                            )
                        except TimeoutError:
                            pass
                        except RuntimeError:
                            self.state.await_kill(self._SHUTDOWN_TIMEOUT)
                        raise
            except MapInterrupted as expired:
                # A kill was requested and an indexed task did not come back from it: a sync one
                # stuck in blocking code that its on_kill does not end. Its thread cannot be
                # interrupted, so the run stops waiting for it and concludes as killed. The thread
                # is a daemon thread and ends with the process.
                self.log.error(
                    "%d indexed task(s) of %s still running %.1fs after the kill; no longer waiting for them",
                    expired.in_flight,
                    self._operator.task_id,
                    self._SHUTDOWN_TIMEOUT,
                )
                self.outcomes.note_abandoned(expired.in_flight)
            finally:
                # The kill on_kill() requested runs on the killer thread and may still be cleaning an
                # indexed operator up once the killed indexed tasks came back and the loop closed. Waited
                # for here, before the failure callbacks fire and the run concludes, so the task does
                # not end with that cleanup half done. The loop is closed, so a synchronous SDK call
                # in that on_kill no longer has an asend to wait for. What a kill started above was
                # already waited for counts: a kill that hangs is not given the timeout twice.
                self.state.await_kill(
                    self._SHUTDOWN_TIMEOUT
                    if kill_deadline is None
                    else max(kill_deadline - time.monotonic(), 0.0)
                )
            return self.outcomes.conclude(self.length)

    async def _run_index(self, executor: AsyncAwareExecutor, index: int) -> IndexedTaskOutcome:
        """
        Read the input of ``index`` and run its indexed task.

        Reading the input is part of the index's run, as resolving its input is part of a mapped
        task instance's run under ``.expand()``: a ``.map()`` callable that raises, or a template
        that fails to render, ends this index and no other (see :class:`UnreadIndex`).
        Only an ``Exception`` is taken as the index's outcome; a cancellation or the parent's
        timeout stops the run as a whole.
        """
        task_id = self._operator.task_id
        if self.state.stop_requested():
            return IndexedTaskOutcome(
                UnreadIndex(task_id, index),
                exception=IndexedTaskInstanceNotStarted(
                    f"Indexed task {task_id}[{index}] was pulled before the kill and never started"
                ),
            )
        resolved = self.resolved
        if TYPE_CHECKING:
            assert resolved is not None
        try:
            mapped_kwargs = await resolved.aget(index)
            # Rendering may call the supervisor synchronously (an XComArg in a partial kwarg,
            # ``{{ var.value.x }}``, ``{{ conn.x }}``): on the loop thread that call would hold up
            # every indexed task for its round trip, from a worker thread it waits its turn while the
            # loop runs, as in XComArg.aresolve.
            task = await asyncio.to_thread(self.unmapper.unmap, index, mapped_kwargs)
        except Exception as exception:
            return IndexedTaskOutcome(UnreadIndex(task_id, index), exception=exception)
        return await IndexedTaskLifecycle(self, task, executor).run()


class IterableOperator(BaseOperator):
    """
    Operator used for Iterable Tasks (IT) that runs a mapped operator over an iterable input.

    The IterableOperator wraps a :class:`MappedOperator` together with an
    :class:`ExpandInput` and is responsible for creating and running the
    per-index runtime task instances. The IterableOperator itself participates
    in Airflow's native retry mechanism — its ``retries`` and ``retry_delay``
    are inherited from the wrapped operator so that when any indexed task needs
    a retry the whole IterableOperator is retried by Airflow. Already-succeeded
    indexed tasks are skipped on each retry attempt because their state is
    checkpointed in the ``task_state_store``.

    The IterableOperator executes the mapped operator instances using a
    concurrent executor with a configurable number of workers. By default
    the worker count is taken from the mapped operator's ``partial_kwargs``
    (``task_concurrency``) if present, otherwise falls back to
    ``os.cpu_count()`` and finally to ``1``. ``os.cpu_count()`` counts the CPUs of
    the machine: a worker in a container with a CPU limit still sees every CPU of
    its node, so set ``task_concurrency`` there.

    **Crash recovery:** When the worker crashes mid-iteration and the task is run again (a retry,
    or a manual clear that keeps the task state), already-succeeded indexed tasks are skipped and
    only the pending/failed ones are executed again. Every indexed task inherits its ``try_number`` from the IterableOperator's own task
    instance, so the attempt count reported to an indexed task matches the attempt Airflow is currently
    running. The checkpoint is only consulted when the task ran before (a retry, or an attempt a retry
    policy rescheduled), and solely to decide whether an index already succeeded.
    Once every index has succeeded, a completion marker is written
    so that a *subsequent* manual clear (which does not reset ``try_number``) re-runs every index from
    scratch instead of replaying the previous run's stale results (see :class:`Checkpoints`). A
    checkpoint carries the indexed task's full result (plus its extra XComs and outlet events) and lives in
    the ``task_state_store`` table for the store's retention, unless a ``[workers]
    state_store_backend`` is configured and only a reference is stored; a custom XCom backend alone
    does not keep large results out of the metadata database.

    :param operator: The :class:`MappedOperator` to unmap and execute for
        each element of ``expand_input``. Each indexed task runs a new instance of it,
        built by ``unmap()`` from that index's kwargs; the partial kwargs are shared
        between the instances, not copied (see the warning on shared inputs below).

    :param expand_input: Provider of the values to iterate
        over. Its ``aresolve(context)`` method gives the indexed task count and the
        per-index ``mapped_kwargs`` used to unmap the operator.

    :param kwargs: Additional keyword arguments forwarded to
        :class:`BaseOperator` when instantiating the IterableOperator
        (e.g. ``dag``, ``start_date``).

    :returns: An :class:`XComIterable` if the mapped operator pushes XComs, otherwise ``None``.

    .. note::
        ``multiple_outputs`` is ignored for iterated tasks. Each indexed task's return value is pushed
        whole as ``return_value_<index>`` and the task's own return value is the ``XComIterable``
        over them, so a ``Mapping`` return annotation on the wrapped ``@task`` does not fan its
        keys out into separate XComs the way it does for ``.expand()``.

    .. note::
        Deferred operators (those that raise :class:`~airflow.sdk.exceptions.TaskDeferred`) are not
        supported yet inside IterableOperator. A ``TaskDeferred`` exception raised by an indexed task
        instance will propagate as an error rather than pausing and resuming the task.

        Reschedule-mode sensors (those that raise :class:`~airflow.sdk.exceptions.AirflowRescheduleException`)
        are also not supported. A reschedule raised by an indexed task instance will fail the whole
        IterableOperator immediately with a clear error rather than being silently mishandled.

        Triggering Dag runs (:class:`~airflow.sdk.exceptions.DagRunTriggerException`, raised by
        ``TriggerDagRunOperator``) and skipping downstream tasks are not supported either: an indexed task
        index has no Dag run or downstream tasks of its own for the trigger/skip to apply to.
        Operators that can skip downstream tasks (``ShortCircuitOperator``, the branch operators,
        ``@task.short_circuit``, ``@task.branch`` and any other ``SkipMixin``) are rejected by
        ``.iterate()`` itself, since inside an iteration they would find nothing to skip and let
        every downstream task run. A trigger, or a
        :class:`~airflow.sdk.exceptions.DownstreamTasksSkipped` raised anyway, fails the whole
        IterableOperator immediately with a clear error rather than silently doing nothing.

        Indexed task outcomes are classified before being aggregated: if any indexed task raises
        :class:`~airflow.sdk.exceptions.AirflowFailException`, that exception is re-raised directly so
        the IterableOperator fails without retrying. An indexed task that raises
        :class:`~airflow.sdk.exceptions.AirflowSkipException` is skipped, as a mapped task instance
        would be: it pushes no XCom, does not fail the task and is not run again on a retry. It is
        left out of the task's :class:`~airflow.sdk.bases.xcom.XComIterable`, so downstream tasks
        only see the values that exist. An indexed task that returns ``None`` is not skipped: it succeeds,
        pushes no XCom and keeps its position in the sequence, which reads ``None`` there, so a
        downstream ``.expand()`` over the result runs over it; ``.expand()`` leaves a mapped task
        instance that returned ``None`` out of the count instead. A direct downstream task whose trigger rule skips it when an
        upstream task instance is skipped (``all_success``, ``none_skipped``,
        ``all_done_min_one_success``) is skipped, as after a mapped upstream; one with a rule such
        as ``none_failed`` runs over the remaining values. If *every* indexed task is skipped, a single
        ``AirflowSkipException`` is re-raised so the IterableOperator itself is marked ``SKIPPED``, and
        so is it over an empty input, as a mapped task over nothing is. All other exceptions of the
        indexed tasks are aggregated into a :class:`BaseExceptionGroup` and treated as a regular
        retryable failure.

    .. warning::
        **Inputs are shared between iterations.**

        All iterations run in one process, so a value handed to several of them is the same object
        in each of them: every value passed through ``.partial()``, and with
        ``.iterate(a=..., b=...)`` what the elements of ``a`` and of ``b`` hold, as the cross product
        hands each of them to more than one iteration. A mapped task instance gets its own copy,
        because it runs in its own process; an iteration does not. Such an element that is a list,
        dict or set is copied for each iteration, one level: adding, removing or replacing its items
        stays with that iteration, but the values it holds are still shared (see
        :func:`~airflow.sdk.definitions._internal.expandinput.own_copy`). Rendering changes some
        objects in place, so within a ``.partial()`` value in a template field each object that
        rendering changes is copied for each iteration before it is rendered: an object with
        ``template_fields``, or, for an operator that renders other types itself (such as a
        Kubernetes ``V1EnvVar``), anything but plain data. Everything else in the value stays shared (see :class:`PartialObjectCopies`). Treat inputs as
        read-only, or copy what the task changes in place.

        The same holds for the context: each iteration gets its own ``ti``, ``task``, ``params``,
        ``templates_dict``, ``inlets``, ``outlets`` and ``outlet_events``, while the other entries,
        ``dag_run`` and its ``conf`` among them, are shared by every iteration (see ``clone_context``).

    .. note::
        **Callbacks run per indexed task, and a failed one's wait for the task's fate.**

        ``on_success_callback`` and ``on_skipped_callback`` run once the indexed task's outcome is
        recorded, where it ran: in its worker thread for a sync operator, on the event loop for an
        async one. The outcome becomes durable when its round of checkpoints is written (see
        :class:`CheckpointBatches`), so after a hard kill before that the indexed task runs again on
        the retry and its callback fires again, as an operator's own work killed during ``execute``
        runs again. A failed indexed task's
        ``on_failure_callback`` or ``on_retry_callback`` runs once every indexed task has run, on the
        thread that ran the iteration, and says what happens to the task: retried or failed for good
        (see :class:`IndexedTaskOutcomes`). A failure no indexed task
        owns, such as an error resolving the input, fires no callback, and neither does an indexed
        task pulled before a kill and never started: the iterated task has no callbacks of its own.
        Listeners fire once, for the task instance, as for any task; an indexed task is not a task
        instance and fires none.

    .. note::
        **Pools count the task instance, not its iterations.**

        The scheduler reserves ``pool_slots`` once for the iterated task, while up to
        ``task_concurrency`` iterations run inside it. A pool sized to cap the load on a shared
        resource (database connections, the rate limit of an API) therefore sees one reservation
        for that many concurrent uses. Choose ``task_concurrency`` with the pool in mind; reserving
        slots per iteration needs support in the scheduler, which does not exist yet.

    .. note::
        **``map_index_template`` is not applied.**

        Under ``.expand()`` the template names each mapped task instance after its item. An
        iterated task is one task instance with no item of its own, so the wrapped operator's
        template is left out: rendered against the task's context, a template that reads an item's
        kwargs (``{{ task.op_kwargs['x'] }}``) or a value an indexed task set in its context would fail.

    .. note::
        **Async indexed tasks should prefer async SDK calls.**

        IterableOperator runs multiple async indexed tasks concurrently on the same event loop, each
        making async SDK calls of its own (checkpointing, XCom push). If an async indexed task's
        ``aexecute()`` — or a hook/callback it calls — issues a *synchronous* SDK call instead (e.g.
        ``Variable.get``, ``BaseHook.get_connection``/``get_hook``, ``ti.xcom_pull``, or a sync
        ``on_success_callback``/``pre_execute``), the call works but blocks the event loop, and so
        every indexed task on it, for its round trip to the supervisor, waiting first for a sibling's
        call in flight. Use the async equivalents inside async operators:
        :meth:`~airflow.sdk.bases.hook.BaseHook.aget_connection`/``aget_hook``,
        ``ti.axcom_pull`` and ``Variable.aget``/``aset``. Sync indexed tasks are not concerned: they run
        in worker threads, their ``execute``, hooks and callbacks included, where a synchronous SDK
        call waits its turn without holding up the loop; so does ``on_kill`` of the indexed operators,
        which :meth:`on_kill` runs off the loop thread.

    .. warning::
        **``execution_timeout`` caps the whole iteration, not each indexed task.**

        The IterableOperator keeps the wrapped operator's ``execution_timeout`` as a wall-clock limit
        on the entire task instance. The runner enforces it on the main thread exactly as for any
        other task, so an iteration that overruns fails with ``AirflowTaskTimeout`` and
        :meth:`on_kill` is propagated to every indexed task still in flight. Since ``.iterate()`` runs
        all indexed tasks in one task instance, this is the per-instance limit of ``.expand()`` applied
        to the whole iteration rather than to each indexed task: no limit applies per indexed task,
        sync or async (one of the same value, started later, could never fire first). An
        ``AirflowTaskTimeout`` a sync indexed task raises itself (a hook that gave up waiting) is that
        indexed task's own failure, as it is the mapped task instance's under ``.expand()``.
    """

    _operator: MappedOperator
    expand_input: ExpandInput
    partial_kwargs: dict[str, Any]
    shallow_copy_attrs: Sequence[str] = (
        "_operator",
        "expand_input",
        "partial_kwargs",
        "_log",
    )

    def __init__(
        self,
        *,
        operator: MappedOperator,
        expand_input: ExpandInput,
        **kwargs,
    ):
        if operator.get_closest_mapped_task_group() is not None:
            raise NotImplementedError("operator expansion in an expanded task group is not yet supported")
        # An iteration has no downstream tasks of its own, so ShortCircuitOperator, the branch operators
        # and any other SkipMixin would skip nothing and let every downstream task run. Checked on the
        # class: MappedOperator._can_skip_downstream is only derived from SkipMixin on the classic path,
        # while the @task path copies a class default that is False even for @task.short_circuit and
        # @task.branch.
        if issubclass(operator.operator_class, SkipMixin):
            raise TypeError(
                f"{operator.operator_name} can skip downstream tasks and cannot be iterated: an iteration "
                f"of {operator.task_id!r} has no downstream tasks of its own, so it would skip nothing and "
                "every downstream task would run. Use .expand() for it instead."
            )
        # Caught here when the mode is set through .partial() or default_args. A mode that only shows
        # once the sensor is built (its class's own default, an iterated ``mode``) fails the task
        # when the indexed task reschedules, with the same explanation (see IndexedTaskOutcome.fail_fast).
        if (
            issubclass(operator.operator_class, BaseSensorOperator)
            and self._declared_sensor_mode(operator) == "reschedule"
        ):
            raise TypeError(
                f"{operator.operator_name} cannot be iterated in reschedule mode: an indexed task has no "
                f"task instance of its own to reschedule, so {operator.task_id!r} would fail once it "
                "runs. Use mode='poke', or .expand() for a sensor that reschedules."
            )
        # A stub has no operator code in this process: the task runner hands the whole task instance to
        # a handler of another runtime, bound to the arguments of the task instance, not of an index.
        if operator.is_stub:
            raise TypeError(
                f"{operator.operator_name} is a stub task and cannot be iterated: its code runs in another "
                f"runtime, which gets {operator.task_id!r} as one task instance. Use .expand() for it instead."
            )

        super().__init__(
            **{
                **kwargs,
                "task_id": operator.task_id_without_group_prefix,
                "owner": operator.owner,
                "email": operator.email,
                "email_on_retry": operator.email_on_retry,
                "email_on_failure": operator.email_on_failure,
                "retries": operator.retries,
                "retry_delay": operator.retry_delay,
                "retry_exponential_backoff": operator.retry_exponential_backoff,
                "max_retry_delay": operator.max_retry_delay,
                "retry_policy": operator.retry_policy,
                "start_date": operator.start_date,
                "end_date": operator.end_date,
                "depends_on_past": operator.depends_on_past,
                "ignore_first_depends_on_past": operator.ignore_first_depends_on_past,
                "wait_for_past_depends_before_skipping": operator.wait_for_past_depends_before_skipping,
                "wait_for_downstream": operator.wait_for_downstream,
                "dag": operator.dag,
                "params": operator.params,
                "priority_weight": operator.priority_weight,
                "weight_rule": operator.weight_rule,
                "queue": operator.queue,
                "pool": operator.pool,
                "pool_slots": operator.pool_slots,
                # Kept as the wall-clock cap on the whole iteration, enforced by the runner (see the
                # class docstring); no limit applies per indexed task.
                "execution_timeout": operator.execution_timeout,
                "trigger_rule": operator.trigger_rule,
                "resources": operator.resources,
                "run_as_user": operator.run_as_user,
                # Not forwarded: the template names a mapped task instance after its item, and the
                # iterated task instance has no item of its own. Rendered for it against the
                # parent's context, a template that reads an item's kwargs or a value one indexed task set
                # would fail the task after every indexed task succeeded, and every retry with it.
                "map_index_template": None,
                "max_active_tis_per_dag": operator.max_active_tis_per_dag,
                "max_active_tis_per_dagrun": operator.max_active_tis_per_dagrun,
                "executor": operator.executor,
                "executor_config": operator.executor_config,
                "do_xcom_push": operator.partial_kwargs.get("do_xcom_push", True),
                # Ignored for iterated tasks (also when passed explicitly): the return value pushed by the
                # runner is the XComIterable aggregate, not a dict, and every indexed task result is pushed
                # whole under return_value_<index>. The wrapped @task may still infer True from a
                # Mapping return annotation, which would make the runner reject the aggregate.
                "multiple_outputs": False,
                "inlets": operator.inlets,
                "outlets": operator.outlets,
                "task_group": operator.task_group,
                "doc": operator.doc,
                "doc_md": operator.doc_md,
                "doc_json": operator.doc_json,
                "doc_yaml": operator.doc_yaml,
                "doc_rst": operator.doc_rst,
                "task_display_name": operator.task_display_name,
                "allow_nested_operators": operator.allow_nested_operators,
                # The iterated task has no callbacks and no execute hooks of its own: they run per
                # indexed task, from the wrapped operator's partial kwargs. Passed explicitly, since
                # _apply_defaults would otherwise fill them from the Dag's default_args and the
                # runner would run them for the task on top of the indexed tasks' own.
                "on_execute_callback": None,
                "on_success_callback": None,
                "on_failure_callback": None,
                "on_retry_callback": None,
                "on_skipped_callback": None,
                "pre_execute": None,
                "post_execute": None,
            }
        )
        self._operator = operator
        self.expand_input = expand_input
        self.partial_kwargs = dict(operator.partial_kwargs) if operator.partial_kwargs else {}
        task_concurrency = self.partial_kwargs.pop("task_concurrency", None)
        if task_concurrency is not None:
            # Checked here for every way of writing an iterated task: a float would only fail at
            # run time, and True is an int.
            if not isinstance(task_concurrency, int) or isinstance(task_concurrency, bool):
                raise TypeError(
                    f"Expected 'task_concurrency' to be {int}, "
                    f"got {type(task_concurrency).__name__}: {task_concurrency!r}"
                )
            if task_concurrency < 1:
                raise ValueError(f"task_concurrency must be at least 1, got {task_concurrency}")
        # pool_slots is reserved once for the task instance, not per iteration: see the class docstring.
        self.max_workers = task_concurrency if task_concurrency is not None else (os.cpu_count() or 1)
        # unmap() would normally apply these three flags to each generated indexed operator, and
        # __attrs_post_init__ would apply them (plus the upstream-relationship wiring below) to the
        # MappedOperator itself; since IterableOperator skips __attrs_post_init__ entirely (it isn't a
        # MappedOperator), it must reproduce that part of the contract for its own single Dag node.
        self.is_setup = bool(self.partial_kwargs.get("is_setup", False))
        self.is_teardown = bool(self.partial_kwargs.get("is_teardown", False))
        on_failure_fail_dagrun = self.partial_kwargs.get("on_failure_fail_dagrun", False)
        if on_failure_fail_dagrun:
            self.on_failure_fail_dagrun = on_failure_fail_dagrun
        XComArg.apply_upstream_relationship(self, self.expand_input.value)
        # Mirrors MappedOperator.__attrs_post_init__: partial kwargs corresponding to the wrapped
        # operator's own template fields may themselves be XComArgs (e.g. `.partial(some_field=xcom)`),
        # and those upstream edges must be recorded too, not just the ones from expand_input.
        for key, value in self.partial_kwargs.items():
            if key in self._operator.template_fields:
                XComArg.apply_upstream_relationship(self, value)
        # What a kill of the run must reach (see IterationState); fresh for every run and for every
        # copy of the operator.
        self._state = IterationState(self.log)

    def __copy__(self) -> IterableOperator:
        # prepare_for_execution copies the operator with copy.copy, which would share the state of
        # the run with the Dag's operator: a kill in one attempt would then stop the next one under
        # dag.test(). The copy is another run and starts with a state of its own (see IterationState).
        other = type(self).__new__(type(self))
        other.__setstate__({**self.__getstate__(), "_state": copy.copy(self._state)})
        return other

    def on_kill(self) -> None:
        # The default BaseOperator.on_kill() is a no-op, which would otherwise leave every
        # currently in-flight indexed task unaware that the IterableOperator itself was killed
        # (SIGTERM) or hit its execution_timeout: propagate to each active indexed operator instead.
        # First stop the iteration from starting anything else: the killed indexed tasks come back
        # as failures and free their slots, which would otherwise be filled with the next ones.
        state = self._state
        state.request_stop()
        # Always on the killer thread of IterationState.killing, which takes the indexed operators in
        # flight itself. The runner's SIGTERM handler calls this on the main thread, between two
        # bytecodes of the loop thread: a lock taken here that register() or unregister() holds at
        # that moment would hang the handler, and so would starting a thread, which takes threading's
        # own lock, so nothing here takes one or starts one (see IterationState). On that thread a
        # synchronous SDK call in an indexed operator's on_kill would also hold up the event loop, and
        # every indexed task on it, for its round trip; in its own thread the call waits its turn and
        # the loop goes on serving the indexed tasks. IterationRun.run kills what is in
        # flight through IterationState.kill directly, from a thread the loop drives, and waits for
        # the requested kill before the run concludes (see IterationState.await_kill).
        state.request_kill()

    def deserialization_allowed_values(self) -> list[Any]:
        """Return the values the operator this task iterates declares: every indexed task pushes what it does."""
        return self._operator.deserialization_allowed_values()

    @property
    def returns_dag_result(self) -> bool:
        return self._operator.returns_dag_result

    @returns_dag_result.setter
    def returns_dag_result(self, value: bool) -> None:
        self._operator.returns_dag_result = value

    @property
    def operator_name(self) -> str:
        # Shown as the wrapped operator (its class name, or a @task callable's custom_operator_name).
        # task_type is not forwarded: it names the class that runs, and what resolves a class from it
        # (the task's class reference, OpenLineage's extractors) would otherwise get the wrapped
        # operator's, whose attributes this one does not have.
        return self._operator.operator_name

    @property
    def task_retries(self) -> int:
        return self._operator.retries or 0

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        # IterableOperator doesn't need to render template fields as the actual operator's template fields
        # will be rendered in the IndexedTaskRunner when running each mapped task instance.
        pass

    def _get_specified_expand_input(self) -> ExpandInput:
        return self.expand_input

    def iter_expansion_sources(self) -> Iterator[AbstractOperator]:
        # The upstream tasks of the input it iterates. Not reported as mapped dependencies: the
        # iterated task is not mapped, and the scheduler must not count those upstream items.
        for operator, _ in XComArg.iter_xcom_references(self.expand_input):
            yield operator

    def _skip_downstream_of_a_partial_skip(self, context: Context, result: XComIterable | None) -> None:
        """
        Skip the downstream tasks a skipped mapped task instance would have skipped.

        Some iterations skipped and the others succeeded, so the task succeeds. Downstream tasks whose
        trigger rule is satisfied by that are left to run over the values that exist; those whose
        rule skips them when any upstream task instance skipped are skipped here, as they would be
        after a mapped upstream. ``DownstreamTasksSkipped`` ends ``execute`` before the runner
        pushes the return value, so it is pushed here first, for the downstream tasks that do run.
        """
        to_skip = [
            task.task_id
            for task in self.downstream_list
            if task.trigger_rule in SKIPPED_WITH_A_SKIPPED_UPSTREAM
        ]
        if not to_skip:
            return
        ti = context["ti"]
        if TYPE_CHECKING:
            assert isinstance(ti, RuntimeTaskInstance)
        _push_xcom_if_needed(result, ti, self.log)
        raise DownstreamTasksSkipped(tasks=to_skip)

    @staticmethod
    def _declared_sensor_mode(operator: MappedOperator) -> Any:
        """Return the sensor mode set in ``.partial()``, else in the task group's or the Dag's ``default_args``."""
        if "mode" in operator.partial_kwargs:
            return operator.partial_kwargs["mode"]
        task_group, dag = operator.task_group, operator.dag
        if task_group is not None and "mode" in (task_group.default_args or {}):
            return task_group.default_args["mode"]
        return (dag.default_args or {}).get("mode") if dag is not None else None

    def _add_outlets(self, outlets: Iterable[Any]) -> None:
        """
        Add the outlets the indexed operators came by on their own to the ones this task reports.

        The runner reports a succeeded task's outlets from ``ti.task``, which is this operator, and the
        API server registers asset events for those only; a mapped task instance reports its unmapped
        operator's. A new list, so the mapped operator's own is left as it was.

        Every indexed task may bring an outlet of its own, so each is looked up in a set: comparing
        it with every outlet before it would cost the square of their number.
        """
        seen: set[Any] = set()
        unhashable: list[Any] = []

        def is_new(outlet: Any) -> bool:
            try:
                known = outlet in seen
                seen.add(outlet)
            except TypeError:
                # Not an asset: a lineage object without a hash, compared one by one.
                known = outlet in unhashable
                unhashable.append(outlet)
            return not known

        for outlet in self.outlets:
            is_new(outlet)
        added = [outlet for outlet in outlets if is_new(outlet)]
        if added:
            self.outlets = [*self.outlets, *added]

    def execute(self, context: Context):
        try:
            state = self._state
            unmapper = IndexedTaskUnmapper(self, self._operator, context, stop_requested=state.stop_requested)
            try:
                result, skipped = IterationRun(
                    operator=self, unmapper=unmapper, state=state, context=context
                ).run()
            finally:
                self._add_outlets(unmapper.added_outlets)
            if skipped:
                self._skip_downstream_of_a_partial_skip(context, result)
            return result
        finally:
            # Renewed once the run ended, not when it starts (see IterationState): a kill that lands
            # before the run must stop it, and a rerun in the same process must not see that kill.
            self._state = IterationState(self.log)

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
The durable journal: replay an agent's completed steps when Airflow retries its task.

An Airflow task retry is a fresh process that runs the agent again from the top. The
journal records each step an agent run completes (a model response, a tool result, a
capability operation) under the step's position in that run, and on the retry hands
back the recorded result instead of running the step again. Steps the previous
attempt never reached run live and are recorded in turn.

A step is replayed only when the step at the same position in the previous attempt
had the same name and the same fingerprint. The name says what kind of step it was
(``agent__model.request``, ``agent__function_toolset__x.call_tool:query``); the
fingerprint, computed by the framework adapter, says what it was asked (the message
history, the tool arguments). The first mismatch means the run took a different path
from the previous attempt, so that step and every step after it run live. So does
everything the previous attempt did after a step that raised, and, when the previous
attempt failed on the model's answers, everything from the model's last request on. A
tool call that raised on two attempts in a row counts as such an answer: the next retry
asks the model again from the request that chose the call.

A :class:`DurableJournal` belongs to one task attempt. Each agent run in it is a
:class:`DurableRun`, numbered in the order the runs start, with positions of its own,
so a task that runs several agents replays each of them independently. How a task that
resumes after a deferral numbers its runs is in :meth:`DurableJournal.skip_earlier_runs`.

Nothing here depends on an agent framework. Payloads are JSON-compatible values and
fingerprints are opaque strings.
:class:`~airflow.providers.common.ai.durable.capability.AirflowDurability` drives the
journal for pydantic-ai. Another framework's adapter starts a run with
:meth:`DurableJournal.start_run` and calls one of two shapes of API on it:

* :meth:`DurableRun.run` wraps a step:
  ``await run.run(name, kind=..., fingerprint=..., body=...)``.
* :meth:`DurableRun.claim` and :meth:`JournalStep.record` split it in two, for a
  framework whose hooks see a step's input and its output in separate callbacks.

An adapter that stops the task to wait for input (``request_input()``) calls
:meth:`DurableRun.pause` first, so that the resumed task replays what this attempt recorded.
"""

from __future__ import annotations

import collections
import threading
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, TypedDict

from airflow.providers.common.ai.durable.base import RUN_ID_KEY, RUNS_KEY, build_run_meta_key, build_step_key
from airflow.providers.common.ai.durable.listener import _durable_journal_listener
from airflow.providers.common.ai.durable.storage import DurableStorage
from airflow.providers.common.ai.exceptions import DurableJournalError
from airflow.providers.common.ai.observability import make_task_instance_run_key
from airflow.providers.common.ai.utils.task_logger import get_task_logger
from airflow.providers.common.compat.sdk import (
    AirflowException,
    BaseSensorOperator,
    get_current_context,
    get_listener_manager,
)
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    import logging
    from collections.abc import Sequence

    from airflow.providers.common.ai.durable.base import DurableStorageProtocol
    from airflow.sdk import Context

log = get_task_logger()

StepKind = Literal["model", "tool", "other"]
"""What a step is, for the end-of-run summary and for adapters that treat model steps specially."""

# Attempts in a row a tool call may fail before a retry asks the model again; the first retry runs
# the same call again, in case the failure was transient.
_TOOL_FAILURES_BEFORE_ASKING_MODEL = 2


class _ToolCall(TypedDict):
    """A tool call in the run's entry, told apart from another by its position, name and fingerprint."""

    position: int
    name: str
    fingerprint: str | None


class _ToolFailure(TypedDict):
    """The tool call that failed a run, in the run's entry, and on how many attempts in a row it did."""

    call: _ToolCall
    attempts: int


class _FirstStep(TypedDict):
    """The first step a run claimed, in the run's entry, for the run that goes on with it after a deferral."""

    name: str
    fingerprint: str | None
    # What the run was asked, for a step without a fingerprint: its name alone fits every run of the agent.
    input_fingerprint: str | None
    # For an adapter whose step names do not name the agent.
    agent_name: str | None


@dataclass(frozen=True)
class Unrecordable:
    """
    A step result an adapter could not encode as JSON: the live value, and why.

    A step body returns it in place of the payload; :meth:`JournalStep.run` passes it to
    :meth:`JournalStep.cannot_record` instead of recording it, and returns it to the adapter.
    """

    value: Any
    error: Exception


@dataclass
class JournalStep:
    """
    One position in a run, claimed by :meth:`DurableRun.claim`.

    When :attr:`replayed` is true, :attr:`payload` holds what the previous attempt
    recorded and the caller returns it instead of running the step. Otherwise the
    caller runs the step inside :meth:`executing` and passes its result to
    :meth:`record`, or the exception it raised to :meth:`fail`; :meth:`run` does all three.
    """

    durable_run: DurableRun = field(repr=False)
    position: int
    name: str
    kind: StepKind
    fingerprint: str | None
    replayable: bool = True
    replayed: bool = False
    payload: Any = None
    # Whether this step's replay is in ``stats.replayed``; see :meth:`DurableRun.reserve`.
    _replay_counted: bool = field(default=False, init=False, repr=False)
    # The position of the model request that chose this step: the last model step claimed before it.
    _choosing_model_position: int | None = field(default=None, init=False, repr=False)
    # Agent runs started while this step executes; they are numbered under it.
    nested_runs: int = field(default=0, repr=False)

    def count_as_replayed(self) -> None:
        """
        Count this step as replayed, once.

        For a step from :meth:`DurableRun.reserve`, which :meth:`DurableRun.claim_reserved` does;
        a step from :meth:`DurableRun.claim` is already counted.
        """
        if self.replayed and not self._replay_counted:
            self._replay_counted = True
            self.durable_run.journal.stats.replayed[self.kind] += 1

    async def run(
        self, body: Callable[[], Awaitable[Any]], *, to_record: Callable[[Any], Any] | None = None
    ) -> Any:
        """
        Run a step that was not replayed and record what ``body`` returns, or that it raised.

        :param to_record: Transforms the live result before it is recorded, such as
            masking secrets in a tool result. The live result is returned unchanged.
        """
        try:
            with self.executing():
                payload = await body()
        except Exception as error:
            self.fail(error)
            raise
        if not self.replayable:
            return payload
        if isinstance(payload, Unrecordable):
            self.cannot_record(payload.error)
        else:
            self.record(payload if to_record is None else to_record(payload))
        return payload

    @contextmanager
    def executing(self) -> Iterator[None]:
        """
        Mark the code in the ``with`` block as this step's work.

        An agent run that starts inside the block, such as an agent a tool calls, is
        numbered under this step, so the runs of later steps keep their numbers on a
        retry that replays this step instead of running it.
        """
        self.durable_run._live_kinds.add(self.kind)
        token = _EXECUTING_STEP.set(self)
        executing = self.durable_run.journal._executing_steps
        executing[id(self)] = self
        try:
            yield
        finally:
            executing.pop(id(self), None)
            _EXECUTING_STEP.reset(token)

    def record(self, payload: Any) -> bool:
        """
        Record the step's result so a retry can replay it.

        :param payload: A JSON-compatible value.
        :return: Whether it was recorded. A step that was not recorded runs again on retry,
            and one claimed with ``replayable=False`` is never recorded.
        """
        if not self.replayable:
            return False
        entry = {"name": self.name, "kind": self.kind, "fingerprint": self.fingerprint, "payload": payload}
        if self.durable_run.save(self.position, entry):
            self.durable_run.journal.stats.recorded[self.kind] += 1
            log.debug("Durable: recorded step", position=self.position, step=self.name)
            return True
        self._mark_not_recorded()
        return False

    def cannot_record(self, error: Exception) -> None:
        """
        Note that the step's result has no form the journal can hold, such as a value with no JSON form.

        :raises DurableJournalError: When the journal fails on such results, as it does by default.
            Otherwise the step is left unrecorded, as when storage skips a write, and runs again on retry.
        """
        if not self.replayable:
            # Never recorded anyway, so there is nothing to fail or report.
            return
        if self.durable_run.journal.fail_on_unrecordable:
            # The same value fails the same way on every retry, so retrying the task cannot help.
            raise DurableJournalError(
                f"durable execution could not record a step's result, because it is not JSON-serializable: {error}"
            ) from error
        log.warning("Durable: step result is not JSON-serializable", step=self.name, error=str(error))
        self._mark_not_recorded()

    def _mark_not_recorded(self) -> None:
        self.durable_run.journal.stats.not_recorded.append((self.kind, self.name))
        # Named here, not only in the summary: this line is logged on every path,
        # including the failed attempt that Airflow retries.
        log.warning(
            "Durable: step not recorded; a retry runs it again, and may run the steps after it again",
            position=self.position,
            step=self.name,
        )

    def fail(self, error: BaseException) -> None:
        """
        Note that the step raised ``error``.

        Nothing is recorded for the step, so it runs again on retry. If ``error`` goes on to
        fail the run, :meth:`DurableRun.fail` uses this to tell which steps the run had
        already started when it failed; a run that recovers from the error is unaffected.
        """
        self.durable_run._raised.append((error, self.durable_run.position, self))


@dataclass
class JournalStats:
    """What one task attempt replayed and recorded, by step kind; a review counts each regeneration on its own."""

    replayed: collections.Counter[StepKind] = field(default_factory=collections.Counter)
    recorded: collections.Counter[StepKind] = field(default_factory=collections.Counter)
    # Steps that ran live and could not be recorded, so a retry runs them again.
    not_recorded: list[tuple[StepKind, str]] = field(default_factory=list)


class DurableRun:
    """
    One agent run's steps in the journal.

    Positions are handed out in the order steps are claimed. A step must be claimed
    before its first ``await``, so concurrent steps take their positions in the order they
    were started rather than the order they finish. An adapter whose concurrent steps can
    be delayed before their claim must claim them itself in a deterministic order.

    Besides its steps, a run keeps one entry about itself: where the last attempt that
    failed stopped being trustworthy, and the furthest position any attempt reached, so
    a successful run deletes every step an earlier attempt left behind.
    """

    def __init__(
        self,
        journal: DurableJournal,
        key: str,
        *,
        started_before: bool = True,
        fingerprint_input: Callable[[], str | None] | None = None,
        agent_name: str | None = None,
        pending_number: int | None = None,
    ) -> None:
        self.journal = journal
        # Empty while ``_pending_number`` is set.
        self.key = key
        self._fingerprint_input = fingerprint_input
        self._agent_name = agent_name
        # In a task that resumed after a deferral: the number this run gets, unless its first step
        # shows that it goes on with an unfinished run or the number is taken.
        self._pending_number = pending_number
        # From the first claim, or else read with the rest of the run's entry.
        self._first_step: Mapping[str, Any] | None = None
        self.diverged = False
        # Where this attempt stopped replaying, when it did.
        self._diverged_at: int | None = None
        self._position = 0
        # Whether an earlier attempt started this run. When none did, the journal holds nothing
        # of it to read back: no step, no entry about the run, no step beyond this attempt's.
        self._started_before = started_before
        # Read on first use: where the last failed attempt's entries stop being trusted,
        # and how far any attempt got.
        self._diverge_from: int | None = None
        self._high_water = 0
        self._meta_loaded = False
        # Whether this attempt sent a write for the run's entry.
        self._meta_written = False
        # Whether the step claimed last replayed; a step without a fingerprint replays only
        # if it did, so it is never matched against a different preceding conversation.
        self._previous_replayed = True
        # Entries read ahead by ``peek`` and not yet claimed.
        self._peeked: dict[int, dict[str, Any] | None] = {}
        # Exceptions steps raised this attempt, with the next position when each was raised
        # and the step that raised it.
        self._raised: list[tuple[BaseException, int, JournalStep]] = []
        # The furthest position this attempt recorded a step at, and every position it recorded.
        self._last_saved = -1
        self._saved: set[int] = set()
        # Every position this attempt replayed; with ``_saved``, what this attempt holds a record of.
        self._replayed: set[int] = set()
        # Every position this attempt sent a write for, including writes reported as failed,
        # which may still have landed; cleanup of a run no earlier attempt started deletes these.
        self._written_positions: set[int] = set()
        # The kinds of step this attempt ran rather than replayed, whether they returned or raised.
        self._live_kinds: set[StepKind] = set()
        # The position of the last model step this attempt claimed.
        self._last_model_position: int | None = None
        # Read with the rest of the run's entry: whether the previous attempt failed because
        # of the model's answers, which changes why the retry runs live from ``_diverge_from``.
        self._model_at_fault = False
        # Read with the rest of the run's entry: whether ``_diverge_from`` is where the task paused
        # rather than where an attempt failed.
        self._paused = False
        # Read with the rest of the run's entry: whether a person was ever asked about the run. Never
        # unset, as a rerun of such a run would ask again, ahead of the answers the task reads after it.
        self._asked_person = False
        # Whether the run's entry, as last read or written, says that the run succeeded.
        self._completed = False
        # Read with the rest of the run's entry: the position of the run's last model request, noted
        # by every completion that writes the entry and by a pause that trusts this attempt's steps,
        # and rewritten by a completion whose last model request is elsewhere, as ``ask_model_again``
        # trusts it over the steps. A pause that only notes how far the attempt got keeps it; a
        # failure and ``ask_model_again`` write the entry without it, so the steps decide then.
        self._noted_last_model: int | None = None
        # Read with the rest of the run's entry: the tool call that failed the previous attempt,
        # and on how many attempts in a row it did.
        self._tool_failure: dict[str, Any] = {}
        # Steps ``reserve`` numbered for the latest model response, by tool call id, until taken.
        self._reserved: dict[str, JournalStep] = {}

    @property
    def position(self) -> int:
        """The position the next claimed step will take."""
        return self._position

    def ran_steps(self) -> bool:
        """
        Whether this attempt ran a step of this run that running it live again would repeat.

        Any step it recorded counts, and any other step it started, even one that raised or is never
        recorded: a tool or a capability's hook may act before raising. A model request that raised
        does not, so a run ``ModelFallback`` moved off a failed request can go again.
        """
        return bool(self._written_positions or self._live_kinds - {"model"})

    def is_completed(self) -> bool:
        """
        Whether an earlier process noted that this run succeeded.

        A run without a note counts as not completed: its worker may have been killed, or it is from
        a version that did not note completion, which deleted the runs of a plain task that succeeded.
        """
        self._load_meta()
        return self._completed

    def _load_meta(self) -> None:
        if self._meta_loaded or not self._started_before:
            return
        self._meta_loaded = True
        meta = self.journal.storage.load_step(build_run_meta_key(self.key)) or {}
        diverge_from, high_water = meta.get("diverge_from"), meta.get("high_water")
        self._diverge_from = diverge_from if isinstance(diverge_from, int) else None
        self._high_water = high_water if isinstance(high_water, int) else 0
        self._model_at_fault = meta.get("model_at_fault") is True
        self._paused = meta.get("paused") is True
        self._asked_person = meta.get("asked_person") is True
        self._completed = meta.get("completed") is True
        tool_failure = meta.get("tool_failure")
        self._tool_failure = tool_failure if isinstance(tool_failure, dict) else {}
        first_step = meta.get("first_step")
        if self._first_step is None and isinstance(first_step, dict):
            self._first_step = first_step
        last_model = meta.get("last_model")
        self._noted_last_model = last_model if isinstance(last_model, int) else None

    def peek(self, position: int) -> dict[str, Any] | None:
        """
        Return the entry the previous attempt recorded at ``position``, without claiming it.

        ``None`` when nothing usable was recorded there, no earlier attempt started the run, or
        the run has already diverged. The entry is a dict with ``name``, ``kind``,
        ``fingerprint`` and ``payload``.
        """
        if not self._started_before:
            return None
        self._load_meta()
        if self.diverged or (self._diverge_from is not None and position >= self._diverge_from):
            return None
        if position not in self._peeked:
            self._peeked[position] = self.journal.storage.load_step(build_step_key(self.key, position))
        return self._peeked[position]

    def may_replay_model_request(self) -> bool:
        """
        Whether the first model request of a run that has claimed no step yet may be a replay.

        A run that may still go on with an unfinished one may replay that one's.
        """
        runs = [self] if self._pending_number is None else list(self.journal._unfinished_runs)
        return any(durable_run._has_recorded_model_request() for durable_run in runs)

    def _has_recorded_model_request(self) -> bool:
        position = 0
        while (entry := self.peek(position)) is not None:
            if entry.get("kind") == "model":
                return True
            position += 1
        return False

    def _load_first_step(self) -> Mapping[str, Any] | None:
        """Return what an earlier process started this run with."""
        self._load_meta()
        # A run that was killed, or is from a version that did not note its first step, has only the step.
        return self._first_step or self.peek(0)

    def _is_same_agent(self, step: _FirstStep) -> bool:
        """Whether an earlier process may have run the agent that starts with ``step`` in this run."""
        if (first := self._load_first_step()) is None:
            return True
        agent_name = step["agent_name"]
        return first.get("name") == step["name"] and first.get("agent_name", agent_name) == agent_name

    def _starts_with(self, step: _FirstStep) -> bool:
        """Whether an earlier process started this run with ``step``."""
        first = self._load_first_step()
        if first is None or not self._is_same_agent(step) or first.get("fingerprint") != step["fingerprint"]:
            return False
        if step["fingerprint"] is not None:
            return True
        asked = step["input_fingerprint"]
        return asked is not None and first.get("input_fingerprint", asked) == asked

    def _note_first_step(self, name: str, fingerprint: str | None) -> None:
        """Keep what this run's first step is, and give the run its number if it has none yet."""
        input_fingerprint = None
        if fingerprint is None and self._fingerprint_input is not None:
            input_fingerprint = self._fingerprint_input()
        first_step: _FirstStep = {
            "name": name,
            "fingerprint": fingerprint,
            "input_fingerprint": input_fingerprint,
            "agent_name": self._agent_name,
        }
        self._first_step = first_step
        if self._pending_number is not None:
            self.journal._number_run(self, self._pending_number, first_step)
            self._pending_number = None

    def reserve(self, calls: Sequence[tuple[str, str, str | None]], *, kind: StepKind) -> None:
        """
        Take a position for each of ``calls`` in order, and keep them for :meth:`claim_reserved`.

        For an adapter that has to number steps before it knows whether they will run. Each call
        is ``(call_id, name, fingerprint)``. A replay counts in the stats only once the step is
        taken. Replaces what an earlier ``reserve`` left unclaimed, and a call whose id is
        already in ``calls`` takes no position. Like :meth:`claim`, call it before the first ``await``.
        """
        reserved: dict[str, JournalStep] = {}
        for call_id, name, fingerprint in calls:
            if call_id not in reserved:
                reserved[call_id] = self._claim(
                    name, kind=kind, fingerprint=fingerprint, replayable=True, count_replay=False
                )
        self._reserved = reserved

    def has_recorded(self, call_id: str) -> bool:
        """Whether the step :meth:`reserve` kept for ``call_id`` holds a result an earlier attempt recorded."""
        step = self._reserved.get(call_id)
        return step is not None and step.replayed

    def claim_reserved(
        self, call_id: str, name: str, *, kind: StepKind, fingerprint: str | None
    ) -> JournalStep:
        """
        Take the step :meth:`reserve` kept for ``call_id``, counting its replay.

        A call whose id was not reserved, or whose reservation is already taken or belongs to
        another call sharing the id (some non-OpenAI adapters), takes a new position as
        :meth:`claim` does. Call it before the first ``await``.
        """
        step = self._reserved.pop(call_id, None)
        if step is not None and (step.name, step.fingerprint) != (name, fingerprint):
            self._reserved[call_id] = step
            step = None
        if step is None:
            step = self.claim(name, kind=kind, fingerprint=fingerprint)
        step.count_as_replayed()
        return step

    def claim(
        self, name: str, *, kind: StepKind, fingerprint: str | None, replayable: bool = True
    ) -> JournalStep:
        """
        Take the next position and look up what the previous attempt recorded there.

        :param name: What kind of step this is. Must be the same on every attempt for the
            same step, and should differ between steps that are not interchangeable.
        :param kind: ``"model"``, ``"tool"`` or ``"other"``.
        :param fingerprint: What the step was asked, or ``None`` when it cannot be
            fingerprinted. A step without one replays on a matching name, and only right
            after a step that replayed.
        :param replayable: ``False`` for a step that must always run live, such as a tool
            whose effect Airflow cannot observe or one its metadata opts out. It still takes
            a position, so the steps after it keep theirs, but nothing is looked up or
            recorded for it.
        """
        return self._claim(name, kind=kind, fingerprint=fingerprint, replayable=replayable, count_replay=True)

    def _claim(
        self, name: str, *, kind: StepKind, fingerprint: str | None, replayable: bool, count_replay: bool
    ) -> JournalStep:
        position = self._position
        if position == 0:
            self._note_first_step(name, fingerprint)
        self._position += 1
        step = JournalStep(self, position, name, kind, fingerprint, replayable=replayable)
        step._choosing_model_position = self._last_model_position
        if kind == "model":
            self._last_model_position = position
        self._load_meta()
        if not self.diverged and self._diverge_from is not None and position >= self._diverge_from:
            if self._paused:
                # Nothing went wrong: the task paused here and resumed with the input it waited for.
                self.diverged, self._diverged_at = True, position
                self._peeked.clear()
                log.info(
                    "Durable: the task resumed after a pause; this step and the ones after it run live",
                    position=position,
                    step=name,
                )
            else:
                self._diverge(
                    position,
                    name,
                    reason=(
                        "the model's answers from this step on failed the previous attempt, so it is asked again"
                        if self._model_at_fault
                        else "the previous attempt failed before reaching this step"
                    ),
                )
        entry = self.peek(position) if replayable else None
        self._peeked.pop(position, None)
        previous_replayed, self._previous_replayed = self._previous_replayed, False
        if entry is None:
            return step
        if entry.get("name") == name and entry.get("fingerprint") == fingerprint:
            if fingerprint is None and not previous_replayed:
                return step
            step.replayed = self._previous_replayed = True
            self._replayed.add(position)
            step.payload = entry.get("payload")
            if count_replay:
                step._replay_counted = True
                self.journal.stats.replayed[kind] += 1
            log.debug("Durable: replayed step", position=position, step=name)
            return step
        self._diverge(
            position,
            name,
            reason=(
                f"the previous attempt ran {entry.get('name')!r} here"
                if entry.get("name") != name
                else "the request differs from the previous attempt's (prompt, model, settings, "
                "tools, arguments or conversation so far)"
            ),
        )
        return step

    async def run(
        self,
        name: str,
        *,
        kind: StepKind,
        fingerprint: str | None,
        body: Callable[[], Awaitable[Any]],
        replayable: bool = True,
        to_record: Callable[[Any], Any] | None = None,
    ) -> Any:
        """Replay the step at the next position, or run ``body`` and record what it returns."""
        step = self.claim(name, kind=kind, fingerprint=fingerprint, replayable=replayable)
        if step.replayed:
            return step.payload
        return await step.run(body, to_record=to_record)

    def save(self, position: int, entry: dict[str, Any]) -> bool:
        """Store ``entry`` at ``position``; ``False`` when the storage skipped it."""
        self._last_saved = max(self._last_saved, position)
        if not self.journal._ensure_runs_listed():
            return False
        self._written_positions.add(position)
        if not self.journal.storage.save_step(build_step_key(self.key, position), entry):
            return False
        self._saved.add(position)
        return True

    def fail(self, error: BaseException, *, model_at_fault: bool = False) -> None:
        """
        Record that the run failed with ``error``, so a retry does not replay its error path.

        Steps the run started before the step that raised ``error`` (tool calls running
        alongside it, say) still replay on retry; everything from then on, including what
        error handling recorded, runs again.

        :param model_at_fault: The run failed because of what the model answered rather than
            in a step, such as the framework giving up after the model's answers failed its
            checks too many times. Those answers were recorded and would replay into the same
            failure on every retry, so the retry asks the model again from its last request.
            Ignored when a step raised ``error``: that step decides where the retry runs live.

        A tool call that raises ``error`` on two attempts in a row, with the same arguments, is
        treated as a failure the model caused as well: the first retry runs the call again in
        case its failure was transient, and the next asks the model again from the request that
        chose the call, rather than replay that choice into the same failure.
        """
        failed_steps, causes, failed_at = self._find_failed_steps(error)
        self._load_meta()
        # An attempt that was still replaying an earlier one when it failed, and recorded
        # nothing from the failure on, leaves that earlier attempt's steps as they were.
        diverge_from = failed_at if self.diverged or self._last_saved >= failed_at else self._diverge_from
        failed_step = min(failed_steps, key=lambda step: step.position, default=None)
        # If so, this run's model did not choose what failed, and this run does not count it.
        owned_by_nested_run = self._is_failure_owned_by_nested_run(failed_steps, causes)
        tool_failure = None if owned_by_nested_run else self._next_tool_failure(failed_step)
        # The model request a retry asks again, if the failure is the model's.
        ask_model_from: int | None = None
        if failed_step is None:
            if model_at_fault:
                # Unlike a step that raised, the failure is known to come after every recorded
                # step, so this holds even for an attempt that was still replaying.
                ask_model_from = self._last_model_position
        elif (
            tool_failure is not None
            and tool_failure["attempts"] >= _TOOL_FAILURES_BEFORE_ASKING_MODEL
            and failed_step._choosing_model_position is not None
        ):
            ask_model_from = failed_step._choosing_model_position
            log.warning(
                "Durable: the same tool call failed on consecutive attempts; a retry asks the model "
                "again from the request that chose it",
                position=failed_step.position,
                step=failed_step.name,
                attempts=tool_failure["attempts"],
            )
            # The count starts over with the model's next answer, even one whose call cannot be
            # told from this one (no fingerprint), so that call too is retried once as it is.
            tool_failure = None
        if owned_by_nested_run or tool_failure is not None or ask_model_from is not None:
            self.journal._run_failures.append((error, self.key))
        rerun_model = False
        if ask_model_from is not None and (diverge_from is None or ask_model_from <= diverge_from):
            diverge_from, rerun_model = ask_model_from, True
        previous = self._diverge_from
        if (
            previous is not None
            and previous not in self._saved
            and (diverge_from is None or previous < diverge_from)
        ):
            # The entry at the previous attempt's point is still that attempt's, as this one
            # recorded nothing over it (the step there raised, say), so a retry must not replay it.
            diverge_from, rerun_model = previous, self._model_at_fault
        self._save_meta(diverge_from, model_at_fault=rerun_model, tool_failure=tool_failure)

    def _find_failed_steps(self, error: BaseException) -> tuple[list[JournalStep], list[BaseException], int]:
        """
        Find the steps of this attempt that raised ``error`` or one of its causes.

        :return: those steps; ``error`` and its causes; and the position the run had reached when
            the earliest of those steps raised, or the current position if none did.
        """
        failed_at = self._position
        failed_steps: list[JournalStep] = []
        causes: list[BaseException] = []
        cause: BaseException | None = error
        while cause is not None:
            causes.append(cause)
            for raised, position, step in self._raised:
                if raised is cause:
                    failed_steps.append(step)
                    failed_at = min(failed_at, position)
            cause = cause.__cause__ or cause.__context__
        return failed_steps, causes, failed_at

    def _is_failure_owned_by_nested_run(
        self, failed_steps: list[JournalStep], causes: list[BaseException]
    ) -> bool:
        """
        Whether an agent run started inside one of ``failed_steps`` took one of ``causes`` as its own.

        Such a run failed with the error first, and counted its tool call's failure or asked its
        model again. Only runs numbered under those steps count (a tool can raise through an
        operation step it started).
        """
        # A run that only has the error in its context, such as a fallback agent started in an
        # ``except``, does not own it.
        inside = tuple(f"{self.key}.{step.position}." for step in failed_steps)
        return any(
            seen is cause and key.startswith(inside)
            for seen, key in self.journal._run_failures
            for cause in causes
        )

    def note_asked_person(self) -> None:
        """
        Note that a person is asked about the run, where it does not :meth:`pause` for it.

        Either one of the run's steps stopped the task, a tool that asked itself or one whose own
        agent run did, and the adapter records that with :meth:`fail` so that the step runs live
        again, or the run returns or continues deferred tool requests, which the task's own code
        settles. :meth:`fail` writes the note with the run's entry. :meth:`complete` writes it only
        when it has something else to write, which is enough: a run that replays is noted again.
        """
        if self.journal.runs_can_opt_out:
            self._load_meta()
            self._asked_person = True

    def pause(self) -> None:
        """
        Record that the task is about to pause, so that resuming it replays what this attempt recorded.

        An adapter calls this before it stops the task to wait for input. Where an earlier
        attempt's failure, or a different path this attempt took, left entries that must not
        replay, this attempt has run live from there: what it recorded becomes trusted, and
        the earlier entries at positions it left empty (a call still waiting for approval, a
        tool that raised) are deleted. Positions from here on still run live after the pause.
        Otherwise it only notes how far this attempt got, when that is further than any before, or
        that a run an earlier attempt completed no longer is. Where a run may opt out of being kept,
        its first pause also notes that it asked a person, which :meth:`finish` reads.
        """
        self._load_meta()
        is_first_ask = self.journal.runs_can_opt_out and not self._asked_person
        if is_first_ask:
            self._asked_person = True
        start = min((p for p in (self._diverge_from, self._diverged_at) if p is not None), default=None)
        if start is None or self._position <= start:
            # This attempt has not run anything live past the untrusted entries yet. Past a step
            # it did not record (a tool set to run on every attempt), a later completion or
            # cleanup cannot find how far it got, so note that and leave the rest as it was. A run
            # noted as completed is written without that note, or the resume would skip it.
            if is_first_ask or self._position > self._high_water or self._completed:
                self._save_meta(
                    self._diverge_from,
                    model_at_fault=self._model_at_fault,
                    paused=self._paused,
                    tool_failure=self._tool_failure or None,
                    last_model=self._noted_last_model,
                )
            return
        survived = self._delete_unrecorded(range(start, self._position))
        trusted_until = survived[0] if survived else self._position
        self._diverge_from, self._model_at_fault = trusted_until, False
        # A pause is not a failure, and the task resumes in the same attempt, so the count of
        # attempts in a row a tool call failed carries over to a failure after the resume.
        self._save_meta(
            trusted_until,
            model_at_fault=False,
            paused=True,
            tool_failure=self._tool_failure or None,
            last_model=self._last_model_position,
        )

    def finish(self, *, keep_until_task_succeeds: bool = True) -> None:
        """
        Delete the run's steps, or note that it succeeded, once an adapter's run has its result.

        :param keep_until_task_succeeds: With ``False``, delete the run's steps and those of the runs
            started inside it now, unless a person is asked about the run: the task paused during it,
            whether one of its own steps asked or a run inside it did, or it returned or continued
            deferred tool requests (:meth:`note_asked_person`). Without effect in a journal the
            operator manages.
        """
        if self.journal.clean_up_after_run:
            self.cleanup()
            return
        if self.journal.runs_can_opt_out and not keep_until_task_succeeds:
            self._load_meta()
            if not self._asked_person:
                self.journal._delete_run_and_nested(self)
                return
            log.info(
                "Durable: keeping the steps of this agent run until the task succeeds, despite "
                "keep_until_task_succeeds=False, because a person is asked about it",
                run=self.key,
            )
        # The journal outlives the run: until the task succeeds, or across a review.
        self.complete()

    def complete(self) -> None:
        """
        Note that the run succeeded, for a task that keeps the journal after it, such as for a review.

        An earlier attempt that failed left a note saying where a retry stops replaying. Once a
        run succeeds, a later attempt must replay what this one recorded instead, as for a pause,
        and not an entry an earlier attempt left at a position this one ran without recording,
        or past where this one ended. Also notes how far the run went, and where its last model
        request was, when a step it ran is not in the journal (a tool set to run on every attempt,
        say), as a later reader cannot find either past such a gap; and rewrites that note when
        this attempt's last model request is elsewhere. Writes nothing on a first attempt that
        recorded every step, or a retry that replayed every step, when no earlier attempt left a
        note and none went further. A retry that ran a step live always writes the note: an
        attempt that was killed leaves none, and may have recorded steps past where this run
        ended. Reads back each stale entry it deletes, so that one the storage failed to delete
        is not trusted. A journal with ``note_completed_runs`` has every top-level run noted, once.
        """
        self._load_meta()
        gap = len(self._saved | self._replayed) < self._position
        is_note_due = self.journal.note_completed_runs and "." not in self.key and not self._completed
        if not (
            is_note_due
            or gap
            or (self._started_before and len(self._replayed) < self._position)
            or self.diverged
            or self._diverge_from is not None
            or self._model_at_fault
            or self._tool_failure
            or self._noted_last_model not in (None, self._last_model_position)
            or self._position < self._high_water
        ):
            return
        end = max(self._high_water, self._position)
        # Before both points every claimed step replayed, so no position there holds a stale entry;
        # past where this run ended, every entry is an earlier attempt's.
        untrusted = [p for p in (self._diverged_at, self._diverge_from) if p is not None]
        survived = self._delete_unrecorded(range(min([*untrusted, self._position]), end))
        if not survived:
            # Nothing is left past where this run ended, so a later run as long has nothing to delete.
            self._high_water = self._position
        # Every entry left replays on a later attempt, unless one could not be deleted.
        self._save_meta(
            survived[0] if survived else None,
            model_at_fault=False,
            last_model=self._last_model_position,
            completed=True,
        )

    def _delete_unrecorded(self, positions: range) -> list[int]:
        """
        Delete the entries at ``positions`` that this attempt did not record, and return those still there.

        Deleting is best-effort, so an entry that survived must still not replay.
        """
        stale = {
            position: build_step_key(self.key, position)
            for position in positions
            if position not in self._saved
        }
        if stale:
            self.journal.storage.delete_steps(stale.values())
        survived = [position for position, key in stale.items() if self.journal.storage.load_step(key)]
        if survived:
            log.warning("Durable: could not delete entries this attempt replaced", positions=survived)
        return survived

    def ask_model_again(self) -> None:
        """
        Make a retry ask the model again for this run's final answer, which succeeded but was turned down.

        For a run whose answer a reviewer rejected, possibly in a later process than the run's: a
        retry replays the run's steps up to its last model request, then asks the model again from
        there. A run with no model step recorded runs again from its start.
        """
        self._load_meta()
        position, last_model = 0, 0
        # Read to the end of what any attempt recorded, as cleanup does.
        while (entry := self.journal.storage.load_step(build_step_key(self.key, position))) is not None or (
            position < self._high_water
        ):
            if entry is not None and entry.get("kind") == "model":
                last_model = position
            position += 1
        if self._noted_last_model is not None:
            # The run's last model request may itself be missing, such as a write the storage refused.
            last_model = self._noted_last_model
        # The scan found how far any attempt got, which the entry keeps for cleanup.
        self._high_water = position
        self._save_meta(last_model, model_at_fault=True)

    def _save_meta(
        self,
        diverge_from: int | None,
        *,
        model_at_fault: bool,
        paused: bool = False,
        tool_failure: Mapping[str, Any] | None = None,
        last_model: int | None = None,
        completed: bool = False,
    ) -> None:
        if self._pending_number is not None:
            # A run without a number claimed no step, so there is nothing to say about it.
            return
        meta = {
            "diverge_from": diverge_from,
            "high_water": max(self._high_water, self._position),
            "model_at_fault": model_at_fault,
            "paused": paused,
            "tool_failure": tool_failure,
            "last_model": last_model,
            "first_step": self._first_step,
            **({"asked_person": True} if self._asked_person else {}),
            **({"completed": True} if completed else {}),
        }
        if self.journal._ensure_runs_listed():
            self._meta_written = True
            self.journal.storage.save_step(build_run_meta_key(self.key), meta)
        self._completed = completed

    def _next_tool_failure(self, step: JournalStep | None) -> _ToolFailure | None:
        """
        Describe the tool call ``step`` for the run's entry, with how many attempts in a row it failed.

        The call counts as the one that failed the previous attempt when its position, name and
        fingerprint match; the fingerprint holds the call's arguments and the call id from the
        model's answer, so a call from a new answer starts the count over.

        ``None`` when ``step`` is not a tool call.
        """
        if step is None or step.kind != "tool":
            return None
        call: _ToolCall = {"position": step.position, "name": step.name, "fingerprint": step.fingerprint}
        attempts = self._tool_failure.get("attempts")
        if self._tool_failure.get("call") != call or not isinstance(attempts, int):
            attempts = 0
        return {"call": call, "attempts": attempts + 1}

    def cleanup(self) -> None:
        """Delete this run's steps. Call only once the run, and anything that consumes it, has succeeded."""
        self.journal._delete_runs([self])

    def _get_keys(self) -> list[str]:
        """Return the keys this run may hold in the journal: its steps, from any attempt, and its entry."""
        if not self._started_before:
            keys = [build_step_key(self.key, position) for position in sorted(self._written_positions)]
            return [*keys, build_run_meta_key(self.key)] if self._meta_written else keys
        self._load_meta()
        end = max(self._high_water, self._position)
        # An attempt killed before it could note how far it got may have gone further.
        while self.journal.storage.load_step(build_step_key(self.key, end)) is not None:
            end += 1
        keys = [build_step_key(self.key, position) for position in range(end)]
        return [*keys, build_run_meta_key(self.key)]

    def reject(self, step: JournalStep, *, reason: str) -> None:
        """
        Run a step that was going to replay live instead, and every step after it.

        For an adapter that finds the recorded payload unusable after :meth:`claim`
        matched it, such as one written by a version whose types have changed since.
        """
        if not step.replayed:
            return
        step.replayed = False
        self._replayed.discard(step.position)
        step.payload = None
        self._previous_replayed = False
        if step._replay_counted:
            step._replay_counted = False
            self.journal.stats.replayed[step.kind] -= 1
        self._diverge(step.position, step.name, reason=reason)

    def _diverge(self, position: int, name: str, *, reason: str) -> None:
        if not self.diverged:
            self.diverged, self._diverged_at = True, position
        self._peeked.clear()
        log.warning(
            "Durable: the run took a different path from the previous attempt; this step and "
            "every step after it run again",
            position=position,
            step=name,
            reason=reason,
        )


class DurableJournal:
    """
    One task attempt's view of the durable journal.

    :param storage: Where steps are stored; see :func:`build_task_storage`.
    :param clean_up_after_run: Delete a run's steps as soon as it succeeds. For a journal nothing
        deletes later. Off for one the operator manages, which calls :meth:`cleanup` after the
        task's own post-run work has succeeded, and for a plain task's, which is deleted when the
        task succeeds (``_delete_ended_task_journal``).
    :param fail_on_unrecordable: Fail the task on a step result the journal cannot hold
        (see :meth:`JournalStep.cannot_record`). With ``False`` the step is logged and runs
        again on retry instead.
    :param first_run: The number of the first top-level run this journal starts, for a task that
        starts later runs in a later process than the runs before them, such as a regeneration
        after a review round.
    :param note_completed_runs: Always note that a top-level run succeeded, which takes one write,
        so that :meth:`skip_earlier_runs` in a later process can tell it from one that was cut short.
    :param runs_can_opt_out: A run may ask to have its steps deleted as soon as it succeeds (see
        :meth:`DurableRun.finish`). Only :func:`current_journal` turns it on, for a plain task's
        journal; one the operator manages keeps them, as it reads them again later.
    """

    def __init__(
        self,
        storage: DurableStorageProtocol,
        *,
        clean_up_after_run: bool = False,
        fail_on_unrecordable: bool = True,
        first_run: int = 0,
        note_completed_runs: bool = False,
        runs_can_opt_out: bool = False,
    ) -> None:
        self.storage = storage
        self.clean_up_after_run = clean_up_after_run
        self.runs_can_opt_out = runs_can_opt_out
        self.note_completed_runs = note_completed_runs
        self.fail_on_unrecordable = fail_on_unrecordable
        self.stats = JournalStats()
        self._runs: list[DurableRun] = []
        self._top_level_runs = first_run
        # Whether the task resumed after a deferral, and whether it did from the top of ``execute``.
        self._is_resumed = self._starts_over = False
        # Top-level runs an earlier process left unfinished and no run of this one went on with yet.
        self._unfinished_runs: list[DurableRun] = []
        # Top-level runs that finished before a task resumed in ``execute``, by number, until a run of
        # this process takes their number.
        self._finished_runs: dict[int, DurableRun] = {}
        # Agents may run in several threads, and share the run numbers and the run list.
        self._runs_lock = threading.RLock()
        self._run_id: str | None = None
        # Keys of every run any attempt started, read on first use. Cleanup walks it, so a run
        # an earlier attempt started that this one never reaches (an agent called from a tool
        # that now replays) is still deleted.
        self._known_runs: list[str] | None = None
        # Whether the stored run list holds every run in ``_known_runs``. A retry looks up only the
        # runs on it, so a run's steps are written only once it is listed.
        self._runs_listed = True
        # Errors a run of this attempt failed with and took as its own, with the run's key. An agent
        # run inside a step fails before the run the step belongs to, so that run can tell.
        self._run_failures: list[tuple[BaseException, str]] = []
        # Steps whose work is running now, by id. Kept on the journal rather than read from the
        # context, so a thread that did not inherit the context still sees them.
        self._executing_steps: dict[int, JournalStep] = {}

    def find_executing_tool_steps(self) -> list[JournalStep]:
        """
        Return the tool calls of this journal whose work is running now, in any thread.

        It sees a call from code that runs in another thread without a copy of the call's
        context, such as an agent the tool runs with ``loop.run_in_executor``.
        """
        # list() copies in one go, so a step another thread starts or ends meanwhile cannot break it.
        return [step for step in list(self._executing_steps.values()) if step.kind == "tool"]

    def get_run_id(self, *, default: str) -> str:
        """
        Return the id that names the task's agent run on every attempt.

        The first attempt stores ``default`` beside the journal; a retry reads it back. It
        is deleted with the journal when the task succeeds, so a later clear of the task
        starts over with a new id. Capabilities that key their own state on the agent's
        ``run_id``, such as pydantic-ai-harness ``SpendLimits`` and ``StepPersistence``,
        need it to stay the same across a replay.

        :param default: The id to use when no earlier attempt stored one, such as the
            first attempt's task instance id.
        """
        if self._run_id is None:
            entry = self.storage.load_step(RUN_ID_KEY)
            stored = entry.get("run_id") if entry is not None else None
            if isinstance(stored, str):
                self._run_id = stored
            else:
                self._run_id = default
                self.storage.save_step(RUN_ID_KEY, {"run_id": default})
        return self._run_id

    def start_run(
        self,
        *,
        fingerprint_input: Callable[[], str | None] | None = None,
        agent_name: str | None = None,
    ) -> DurableRun:
        """
        Start an agent run.

        A run started while a step of this journal executes (an agent a tool calls) is
        numbered under that step; any other run takes the next top-level number. In a task that
        resumed after a deferral, a top-level run gets its number when it claims its first step.

        :param fingerprint_input: Returns a fingerprint of what the agent is asked. For an adapter
            whose runs can start with a step that has no fingerprint, such as tool discovery: it
            tells apart two runs that start with the same one.
        :param agent_name: The agent's name, for an adapter whose step names do not hold it: it tells
            apart another agent from the same one asked something else.
        """
        parent = _EXECUTING_STEP.get()
        if parent is not None and parent.durable_run.journal is not self:
            parent = None
        with self._runs_lock:
            if parent is not None:
                parent.nested_runs += 1
                key = f"{parent.durable_run.key}.{parent.position}.{parent.nested_runs}"
            else:
                number = self._top_level_runs
                self._top_level_runs += 1
                if self._is_resumed:
                    durable_run = DurableRun(
                        self,
                        "",
                        started_before=False,
                        fingerprint_input=fingerprint_input,
                        agent_name=agent_name,
                        pending_number=number,
                    )
                    self._runs.append(durable_run)
                    return durable_run
                key = str(number)
            known = self._load_known_runs()
            durable_run = DurableRun(
                self,
                key,
                started_before=key in known,
                fingerprint_input=fingerprint_input,
                agent_name=agent_name,
            )
            self._runs.append(durable_run)
            if key not in known:
                self._list_run(key)
            return durable_run

    def _list_run(self, key: str) -> None:
        self._load_known_runs().append(key)
        self._runs_listed = False
        self._ensure_runs_listed()

    def _number_run(self, durable_run: DurableRun, number: int, first_step: _FirstStep) -> None:
        """
        Give a run of a resumed task its number, now that its first step is known.

        It is the number of the unfinished run that started with ``first_step``, which
        ``durable_run`` then goes on with; each is gone on with once. Otherwise it is ``number``,
        whose finished run is deleted, or the next one no run has. Runs that start the same are told
        apart by ``number``.
        """
        with self._runs_lock:
            unfinished = None
            finished = self._finished_runs.get(number)
            if finished is None or not finished._starts_with(first_step):
                by_number = sorted(self._unfinished_runs, key=lambda run: run.key != str(number))
                unfinished = next((run for run in by_number if run._starts_with(first_step)), None)
                if unfinished is None and self._starts_over:
                    unfinished = self._find_changed_run(number, first_step)
            if unfinished is None:
                if self._finished_runs.pop(number, None) is not None:
                    self._delete_runs(
                        [
                            DurableRun(self, key)
                            for key in self._load_known_runs()
                            if key.split(".", 1)[0] == str(number)
                        ]
                    )
                known = self._load_known_runs()
                while str(number) in known:
                    number += 1
                durable_run.key = str(number)
                self._list_run(durable_run.key)
                return
            self._unfinished_runs.remove(unfinished)
            durable_run.key, durable_run._started_before = unfinished.key, True
            if self._top_level_runs == number + 1:
                # The runs after this one follow the run it goes on with, as they do on a retry. Not
                # if another thread has started one of them already.
                self._top_level_runs = int(unfinished.key) + 1
        log.info("Durable: going on with an agent run the task had not finished", run=durable_run.key)

    def _find_changed_run(self, number: int, first_step: _FirstStep) -> DurableRun | None:
        """
        Return the unfinished run ``number`` if it is the same agent's, asked something else this time.

        The run then starts over under that number, which is where a retry looks for it.
        """
        for durable_run in self._unfinished_runs:
            if durable_run.key == str(number) and durable_run._is_same_agent(first_step):
                return durable_run
        return None

    def ask_model_again(self, number: int) -> None:
        """
        Make a retry ask the model again for the final answer of top-level run ``number``.

        See :meth:`DurableRun.ask_model_again`. The top-level runs after it followed from that
        answer, so they are deleted: a retry starts them over. A run not on the run list recorded
        nothing, since a run's steps are written only once it is listed, and runs from its start
        anyway; a note for it would be on no list either, so nothing would ever delete it.
        """
        self.drop_runs_from(number + 1)
        if str(number) in self._load_known_runs():
            DurableRun(self, str(number)).ask_model_again()

    def drop_runs_from(self, number: int) -> None:
        """
        Delete top-level run ``number`` and every later one, with the runs started inside them.

        For runs that followed from an answer that no longer stands, such as the regenerations
        after a review round the reviewer answered again: a later run with that number starts over.
        """
        known = self._load_known_runs()
        later = {key for key in known if "." not in key and int(key) >= number}
        if dropped := [DurableRun(self, key) for key in known if key.split(".", 1)[0] in later]:
            self._delete_runs(dropped)

    @property
    def next_run_number(self) -> int:
        """The number the next top-level run started outside any step takes."""
        return self._top_level_runs

    def skip_earlier_runs(self, *, starts_over: bool = False) -> None:
        """
        Skip the runs that finished before the deferral when numbering a resumed task's runs.

        The first new run whose first step matches an unfinished run picks that run up.

        :param starts_over: The task resumed in ``execute``, so it starts the same runs as a retry does.
            The numbers start from 0 again, and a finished run is deleted, with the runs started inside
            it, once a new run takes its number. Otherwise the finished runs stay, and the next runs are
            numbered after them.
        """
        numbers = sorted(int(key) for key in self._load_known_runs() if "." not in key)
        runs = [DurableRun(self, str(number)) for number in numbers]
        self._is_resumed, self._starts_over = True, starts_over
        self._unfinished_runs = [durable_run for durable_run in runs if not durable_run.is_completed()]
        if starts_over:
            self._finished_runs = {int(run.key): run for run in runs if run.is_completed()}
        else:
            self._top_level_runs = numbers[-1] + 1 if numbers else 0

    def holds_steps(self) -> bool:
        """
        Whether running the agent again without durable execution could repeat a step.

        See :meth:`DurableRun.ran_steps`. A run an earlier attempt started counts too, as it may
        hold steps this attempt has not reached.
        """
        if self.stats.not_recorded or any(durable_run.ran_steps() for durable_run in self._runs):
            return True
        started_now = {durable_run.key for durable_run in self._runs if not durable_run._started_before}
        return any(key not in started_now for key in self._load_known_runs())

    def _ensure_runs_listed(self) -> bool:
        """Store the run list if a write of it failed or is due; return whether it holds every run."""
        with self._runs_lock:
            if not self._runs_listed:
                self._runs_listed = self.storage.save_step(RUNS_KEY, {"runs": self._load_known_runs()})
            return self._runs_listed

    def _load_known_runs(self) -> list[str]:
        if self._known_runs is None:
            entry = self.storage.load_step(RUNS_KEY) or {}
            runs = entry.get("runs")
            self._known_runs = [key for key in runs if isinstance(key, str)] if isinstance(runs, list) else []
        return self._known_runs

    def cleanup(self) -> None:
        """Delete the steps of every run in this attempt. Call only once the task's work has succeeded."""
        started = {durable_run.key: durable_run for durable_run in self._runs}
        runs = [
            started.get(key) or DurableRun(self, key)
            for key in dict.fromkeys([*self._load_known_runs(), *started])
        ]
        self._delete_runs(runs, also=[RUN_ID_KEY])
        log.debug("Durable journal cleaned up")

    def _delete_run_and_nested(self, durable_run: DurableRun) -> None:
        """Delete ``durable_run`` and the runs started inside it, and forget them."""
        with self._runs_lock:
            started = {run.key: run for run in self._runs}
            # The object this process started knows which positions it wrote.
            nested = [
                started.get(key) or DurableRun(self, key)
                for key in self._load_known_runs()
                if key.startswith(f"{durable_run.key}.")
            ]
            gone = [durable_run, *nested]
            self._delete_runs(gone)
            # Otherwise ``cleanup`` would delete their keys again when the task succeeds. By object, not
            # key: the runs of a resumed task that have no number yet all have an empty one.
            self._runs = [run for run in self._runs if run not in gone]

    def _delete_runs(self, runs: Sequence[DurableRun], *, also: Sequence[str] = ()) -> None:
        """
        Delete the keys of ``runs`` and ``also``, and take the runs off the run list.

        One delete call, with the run list in it once no run is left on it; when other runs stay
        listed, the shorter list is saved after it. The runs' keys go first, so a task killed
        partway through keeps the list that leads a later cleanup to what is left.
        """
        keys = [key for durable_run in runs for key in durable_run._get_keys()]
        deleted = {durable_run.key for durable_run in runs}
        with self._runs_lock:
            known = self._load_known_runs()
            self._known_runs = [key for key in known if key not in deleted]
            if not self._known_runs and known:
                keys.append(RUNS_KEY)
            self.storage.delete_steps([*keys, *also])
            if self._known_runs and len(self._known_runs) < len(known):
                self.storage.save_step(RUNS_KEY, {"runs": self._known_runs})

    def log_summary(self, logger: logging.Logger | Any, *, mode: str) -> None:
        """
        Log what this attempt replayed and recorded, and which steps a retry would run again.

        :param mode: How durable execution was turned on, such as ``"on by default"``.
        """
        replayed, recorded = self.stats.replayed, self.stats.recorded
        logger.info(
            "Durable (%s): replayed %d steps (%d model, %d tool, %d other), recorded %d new steps "
            "(%d model, %d tool, %d other)",
            mode,
            replayed.total(),
            replayed["model"],
            replayed["tool"],
            replayed["other"],
            recorded.total(),
            recorded["model"],
            recorded["tool"],
            recorded["other"],
        )
        if tools := [name for kind, name in self.stats.not_recorded if kind == "tool"]:
            counts = collections.Counter(tools)
            logger.warning(
                "Durable: %d tool results were not recorded, and a retry runs them again: %s",
                len(tools),
                ", ".join(name if n == 1 else f"{name} (x{n})" for name, n in counts.items()),
            )
        if models := sum(1 for kind, _ in self.stats.not_recorded if kind == "model"):
            logger.warning(
                "Durable: %d model responses were not recorded, and a retry re-runs them "
                "and every step after the first of them",
                models,
            )


def build_task_storage(context: Context) -> DurableStorageProtocol:
    """
    Return the journal storage for the task instance ``context`` belongs to.

    On Airflow >= 3.3 the journal lives in the AIP-103 task state store, which handles
    persistence and large-value offload, so ``[common.ai] durable_cache_path`` is not
    needed. On older versions it is a JSON file under that ObjectStorage path.
    """
    if AIRFLOW_V_3_3_PLUS:
        # Imported lazily: NEVER_EXPIRE and the task state store accessor do not
        # exist on Airflow versions before 3.3.
        from airflow.providers.common.ai.durable.task_state_store import TaskStateStoreDurableStorage

        return TaskStateStoreDurableStorage(context["task_state_store"])

    ti = context["task_instance"]
    return DurableStorage(
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        run_id=ti.run_id,
        map_index=ti.map_index if ti.map_index is not None else -1,
    )


_ACTIVE_JOURNAL: ContextVar[DurableJournal | None] = ContextVar("commonai_durable_journal", default=None)
_EXECUTING_STEP: ContextVar[JournalStep | None] = ContextVar("commonai_durable_step", default=None)


def get_executing_step() -> JournalStep | None:
    """Return the step whose work is running in this context, such as a tool call, or ``None``."""
    return _EXECUTING_STEP.get()


# The journal for the task attempt this process is running, when no caller set one
# explicitly. Keyed by the attempt, so a second attempt in the same process (a test,
# a long-lived worker) never reuses the first attempt's runs.
_task_journal: tuple[str, DurableJournal] | None = None

# Held while the journal is looked up and opened, as agents may start in several threads: each would
# open one of its own, and registering the listener twice raises.
_TASK_JOURNAL_LOCK = threading.Lock()


@contextmanager
def journal_scope(journal: DurableJournal) -> Iterator[DurableJournal]:
    """Make ``journal`` the active journal for the code in the ``with`` block."""
    token = _ACTIVE_JOURNAL.set(journal)
    try:
        yield journal
    finally:
        _ACTIVE_JOURNAL.reset(token)


def _get_task_context_and_attempt() -> tuple[Any, str] | None:
    """Return the running task's context and attempt key, or ``None`` outside a task."""
    try:
        context = get_current_context()
    except (RuntimeError, AirflowException):
        # Airflow 3 raises RuntimeError outside a task, Airflow 2 AirflowException.
        return None
    return context, make_task_instance_run_key(context["task_instance"])


def _find_attempt_journal(attempt: str) -> DurableJournal | None:
    """Return the cached journal if it belongs to ``attempt``, else ``None``."""
    if _task_journal is not None and _task_journal[0] == attempt:
        return _task_journal[1]
    return None


def find_active_journal() -> DurableJournal | None:
    """
    Return the journal already recording this run, without creating one.

    A journal set with :func:`journal_scope` wins. Otherwise, inside a running task, this
    returns the task attempt's journal if something already created it. ``None`` means no
    journal is recording: outside a task, or inside one where nothing has used durable
    execution yet.
    """
    if (journal := _ACTIVE_JOURNAL.get()) is not None:
        return journal
    if (found := _get_task_context_and_attempt()) is None:
        return None
    _, attempt = found
    return _find_attempt_journal(attempt)


def current_journal() -> DurableJournal | None:
    """
    Return the active journal, or ``None`` outside an Airflow task.

    A journal set with :func:`journal_scope` wins. Otherwise, inside a running task,
    this returns the task attempt's own journal, created on first use. It keeps its steps
    until the task succeeds, and creating it registers the listener that deletes them then;
    a run with ``keep_until_task_succeeds=False`` deletes its own as soon as it succeeds,
    unless a person is asked about it.
    For a sensor, an iteration of ``.iterate()``, a capability given to ``AgentOperator``, and
    ``airflow tasks test`` on Airflow 2, it deletes the steps of each run as soon as that run
    succeeds instead. In a task that resumed after a deferral, its runs do not replay the ones
    that finished before it (:meth:`DurableJournal.skip_earlier_runs`). Outside
    a task there is nothing to replay into, so durable execution is off and the agent runs as
    it would without it. To read the journal without creating it, use :func:`find_active_journal`.
    """
    global _task_journal

    if (journal := _ACTIVE_JOURNAL.get()) is not None:
        return journal
    if (found := _get_task_context_and_attempt()) is None:
        return None
    context, attempt = found
    with _TASK_JOURNAL_LOCK:
        if (journal := _find_attempt_journal(attempt)) is not None:
            return journal
        ti = context["task_instance"]
        is_kept = _should_keep_until_success(ti)
        journal = DurableJournal(
            build_task_storage(context),
            clean_up_after_run=not is_kept,
            note_completed_runs=is_kept,
            runs_can_opt_out=is_kept,
        )
        if (next_method := _get_resume_method(ti)) is not None:
            journal.skip_earlier_runs(starts_over=next_method == "execute")
        if is_kept:
            _register_listener()
        _task_journal = (attempt, journal)
        return journal


def _should_keep_until_success(ti: Any) -> bool:
    """Whether the journal of ``ti`` is kept until the task succeeds, rather than until each run does."""
    # An iteration of ``.iterate()`` keeps its steps under keys of its own. A retry runs only the
    # iterations that have not succeeded, so it would never delete the steps of the others.
    if getattr(ti, "index", None) is not None:
        return False
    # ``airflow tasks test`` on Airflow 2 calls no listeners.
    if getattr(ti, "test_mode", False):
        return False
    task = getattr(ti, "task", None)
    # Every poke of a sensor must ask the agent again, also on a retry.
    if isinstance(task, BaseSensorOperator):
        return False
    # ``AgentOperator`` sets its own journal with ``journal_scope()``, so this one belongs to a
    # capability it was given. Kept, it would replay an answer a reviewer turned down. Told by its
    # ``manages_durable_journal`` class marker, since importing the operator here would be circular.
    return not getattr(task, "manages_durable_journal", False)


def _get_resume_method(ti: Any) -> str | None:
    """Return the method in which ``ti`` goes on after a deferral, or ``None`` if it did not defer."""
    # Airflow 3 keeps it in the context the API server sent, Airflow 2 on the task instance.
    server_context = getattr(ti, "_ti_context_from_server", None)
    next_method = getattr(ti if server_context is None else server_context, "next_method", None)
    # ``request_input()`` resumes in ``resume_with_input``, which runs the callable again from the top.
    return None if next_method == "resume_with_input" else next_method


def _register_listener() -> None:
    """Register the listener that deletes the journal when the task succeeds."""
    # Not through a plugin: while a plugin has listeners, Airflow refuses to load any Dag with an
    # operator that sets ``end_from_trigger=True``.
    get_listener_manager().add_listener(_durable_journal_listener)


def _delete_ended_task_journal(ti: Any) -> None:
    """
    Delete the journal this process opened for a task that succeeded or skipped itself.

    Called by the listener in :mod:`~airflow.providers.common.ai.durable.listener`. Does nothing if
    this process opened none, nor for a journal set with :func:`journal_scope`, whose owner deletes it.
    """
    global _task_journal

    if (journal := _find_attempt_journal(make_task_instance_run_key(ti))) is not None:
        _task_journal = None
        journal.cleanup()

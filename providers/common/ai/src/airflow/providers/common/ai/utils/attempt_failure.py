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
Let a tool's attempt-failing error reach Airflow when the tool was called from ``run_code``.

That is the ``run_code`` of ``CodeMode`` or ``IPythonCodeMode``.
"""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from pydantic_ai.capabilities import AbstractCapability, CapabilityOrdering
from pydantic_ai.messages import ModelResponse, ToolCallPart

from airflow.providers.common.ai.exceptions import AttemptFailingError
from airflow.providers.common.compat.sdk import AirflowFailException

if TYPE_CHECKING:
    from collections.abc import Iterable

    from pydantic_ai._run_context import RunContext
    from pydantic_ai.agent import AgentRunResult
    from pydantic_ai.capabilities.abstract import ValidatedToolArgs, WrapToolExecuteHandler
    from pydantic_ai.tools import ToolDefinition

_MARK = "_airflow_fails_attempt"

_RUN_CODE_KINDS = frozenset({"code_mode.run_code", "ipython_code_mode.run_code"})
_NESTED_CALL_ID = re.compile(r".+__(?:spec_)?\d+", re.DOTALL)


def mark_attempt_failing(error: Exception) -> Exception:
    """
    Mark ``error``, an exception of any type, as one that fails the attempt even from ``run_code``.

    Raise what this returns: ``error`` itself, or, for an exception that refuses new attributes,
    a marked ``RuntimeError`` chained from it, so the original is never replaced by an
    ``AttributeError``.
    """
    try:
        setattr(error, _MARK, True)
    except (AttributeError, TypeError):
        wrapper = RuntimeError(f"{type(error).__name__}: {error}")
        wrapper.__cause__ = error
        setattr(wrapper, _MARK, True)
        return wrapper
    return error


def fails_attempt(error: BaseException) -> bool:
    """
    Whether ``error`` fails the attempt even from ``run_code``.

    That is an :class:`AttemptFailingError`, an ``AirflowFailException``, or one marked by
    :func:`mark_attempt_failing`.
    """
    return (
        isinstance(error, (AttemptFailingError, AirflowFailException)) or getattr(error, _MARK, False) is True
    )


def _is_run_code(tool_def: ToolDefinition) -> bool:
    """
    Whether ``tool_def`` is the ``run_code`` of ``CodeMode`` or ``IPythonCodeMode``.

    Also after a capability renamed or prefixed it. pydantic-ai-harness 0.79.0 gives the
    ``run_code`` of ``IPythonCodeMode`` a kind of its own.
    """
    if tool_def.tool_kind is not None:
        return tool_def.tool_kind in _RUN_CODE_KINDS
    # pydantic-ai-harness 0.35, the oldest the ``code-mode`` extra allows, gives run_code no kind.
    return tool_def.name.endswith("run_code") and "code_arg_name" in (tool_def.metadata or {})


def _is_nested_in_run_code(ctx: RunContext[Any], call: ToolCallPart) -> bool:
    """
    Whether a ``run_code`` snippet made ``call``, as opposed to the model directly.

    pydantic-ai-harness 0.83.0 has a public ``running_cell(ctx)`` that gives a nested call the
    ``tool_call_id`` of its ``run_code`` call. Some releases the ``code-mode`` extra still allows,
    such as 0.78.0, have no public link between the two, so this relies on the ids they give
    nested calls: ``<run_code id>__<n>``, and ``<run_code id>__spec_<n>`` for one that
    ``speculate`` starts. ``eager`` and ``speculate`` start calls before the ``run_code`` call
    itself runs, so a flag this capability set around that call would miss them.
    """
    if _NESTED_CALL_ID.fullmatch(call.tool_call_id) is None:
        return False
    # A provider can give a direct call an id of that form too, but then the model's response holds it.
    response = next((m for m in reversed(ctx.messages) if isinstance(m, ModelResponse)), None)
    return response is None or call.tool_call_id not in {part.tool_call_id for part in response.tool_calls}


@dataclass
class _NestedFailures:
    """The attempt-failing errors of one run's nested calls, by ``tool_call_id``."""

    errors: dict[str, Exception] = field(default_factory=dict)
    # Ids whose tool ran and failed. A skipped call is in ``errors`` only.
    failed: set[str] = field(default_factory=set)

    def record(self, call_id: str, error: Exception) -> None:
        self.errors[call_id] = error
        self.failed.add(call_id)

    def record_skipped(self, call_id: str, error: Exception) -> None:
        """Keep ``error`` for a call that did not run because of it."""
        self.errors[call_id] = error

    def find_blocking(self, call_id: str) -> Exception | None:
        """
        Return the error that stops ``call_id`` from running, if any.

        A retry of a failed call runs. A skipped call runs again once no call that failed is left,
        whatever other calls were skipped. Any other call is stopped by every record.
        """
        if call_id in self.failed:
            return None
        if call_id in self.errors:
            return _pick(e for i, e in self.errors.items() if i in self.failed)
        return _pick(self.errors.values())

    def find(self) -> Exception | None:
        return _pick(self.errors.values())

    def discard(self, call_id: str) -> None:
        self.errors.pop(call_id, None)
        self.failed.discard(call_id)

    def take(self) -> Exception | None:
        """Return the error to raise, and forget all of them."""
        error = self.find()
        self.errors.clear()
        self.failed.clear()
        return error


def _pick(errors: Iterable[Exception]) -> Exception | None:
    """Return the one of ``errors`` to raise: an ``AirflowFailException`` first, else the earliest."""
    # min() keeps the first of equals, and False sorts before True.
    return min(errors, key=lambda e: not isinstance(e, AirflowFailException), default=None)


@dataclass
class AttemptFailureCapability(AbstractCapability[Any]):
    """
    Fail the attempt with the error of a tool called from ``run_code``.

    That is the ``run_code`` of ``CodeMode`` or ``IPythonCodeMode``.

    Both hand the model an uncaught error of a nested tool call as a ``ModelRetry``, let the
    snippet catch it, and run each nested call through the capability hooks, so
    this sees it fail; when the ``run_code`` call ends, retry or result, an error that
    :func:`fails_attempt` recognizes is raised instead. Of several, an ``AirflowFailException`` is
    raised first, so Airflow does not retry a task a tool said not to, and otherwise the earliest
    one. A capability of yours recovers the call by running it again from ``wrap_tool_execute``,
    where the last run of the tool is what counts, or from ``on_tool_execute_error`` by returning
    a value, or raising ``ModelRetry`` or a new exception that :func:`fails_attempt` does not
    recognize; raising the error it was handed again does not recover the call. pydantic-ai 2.78.0
    runs that hook inside the handler this capability wraps, so only its outcome is seen. One that answers a
    failed call from ``wrap_tool_execute`` without running the tool again, with another value or a
    ``ModelRetry``, does not recover it, and the attempt still fails.

    ``eager`` and ``speculate`` start calls before ``run_code`` does, and since the tool did run,
    its error counts even if the snippet does not use the call or never runs: the next
    ``run_code`` call to end raises it, or else the end of the run does. While such an error
    stands, no other tool a snippet calls runs, and a call skipped for that fails the attempt too,
    unless it is run again once every call that failed is recovered. A tool the model calls
    directly is left alone.

    :meth:`~airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook.create_agent` adds it to
    every agent it builds, so add it yourself only to an agent you build with ``Agent(...)``.
    """

    # CodeMode marks run_code sequential, so no two run_code calls of a run overlap, and the one that
    # ends can take every record.
    _failures: _NestedFailures = field(default_factory=_NestedFailures, init=False, repr=False)

    @classmethod
    def get_serialization_name(cls) -> str | None:
        """Return ``None``: an agent spec file cannot name this capability."""
        return None

    def get_ordering(self) -> CapabilityOrdering:
        """
        Join the innermost capabilities, so the hook sits next to the tool.

        An error from a tool under a :class:`~airflow.providers.common.ai.utils.toolset_base.MaskingToolset`
        reaches it already masked and without its cause.
        """
        return CapabilityOrdering(position="innermost")

    async def for_run(self, ctx: RunContext[Any]) -> AbstractCapability[Any]:
        """Return a copy that holds the state of this run."""
        run_copy = copy.copy(self)
        run_copy._failures = _NestedFailures()
        return run_copy

    async def after_run(self, ctx: RunContext[Any], *, result: AgentRunResult[Any]) -> AgentRunResult[Any]:
        """Fail a run that would succeed although no ``run_code`` call raised a recorded error."""
        if (failure := self._failures.find()) is not None:
            raise failure
        return result

    async def on_run_error(self, ctx: RunContext[Any], *, error: BaseException) -> AgentRunResult[Any]:
        """
        Raise a recorded error in place of ``error``, unless ``error`` fails the attempt itself.

        A recorded ``AirflowFailException`` also replaces an ``error`` that Airflow would retry.
        """
        # Here and not in wrap_run: pydantic-ai raises the original error over one wrap_run replaces it with.
        if isinstance(error, Exception) and (failure := self._failures.find()) is not None:
            outranks = isinstance(failure, AirflowFailException) and not isinstance(
                error, AirflowFailException
            )
            if outranks or not fails_attempt(error):
                # Taken, so a capability that recovers the run from it does not get it again from after_run.
                self._failures.take()
                raise failure from error
        raise error

    async def wrap_tool_execute(
        self,
        ctx: RunContext[Any],
        *,
        call: ToolCallPart,
        tool_def: ToolDefinition,
        args: ValidatedToolArgs,
        handler: WrapToolExecuteHandler,
    ) -> Any:
        """Record the error of a nested call, and raise it when its ``run_code`` call ends."""
        if _is_run_code(tool_def):
            try:
                result = await handler(args)
            except Exception as e:
                failure = self._failures.take()
                if failure is None or (
                    isinstance(e, AirflowFailException) and not isinstance(failure, AirflowFailException)
                ):
                    raise
            else:
                if (failure := self._failures.take()) is None:
                    return result
            # Raised outside the except block, so the retry CodeMode made of it is not chained on.
            raise failure
        if not _is_nested_in_run_code(ctx, call):
            return await handler(args)
        if (failure := self._failures.find_blocking(call.tool_call_id)) is not None:
            # The attempt is failing already, so a side effect of this call would only repeat on the retry.
            # Kept for this call too: it did not run, even if the other one is recovered later.
            self._failures.record_skipped(call.tool_call_id, failure)
            raise failure
        try:
            result = await handler(args)
        except Exception as e:
            if fails_attempt(e):
                self._failures.record(call.tool_call_id, e)
            else:
                self._failures.discard(call.tool_call_id)
            raise
        self._failures.discard(call.tool_call_id)
        return result

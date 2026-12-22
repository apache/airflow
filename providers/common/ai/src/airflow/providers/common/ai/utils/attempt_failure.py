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
"""Let a tool's attempt-failing error reach Airflow when the tool was called from ``CodeMode``'s ``run_code``."""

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
    from pydantic_ai._run_context import RunContext
    from pydantic_ai.agent import AgentRunResult
    from pydantic_ai.capabilities.abstract import ValidatedToolArgs, WrapToolExecuteHandler
    from pydantic_ai.tools import ToolDefinition

_MARK = "_airflow_fails_attempt"

_RUN_CODE_KIND = "code_mode.run_code"
_NESTED_CALL_ID = re.compile(r"(?P<parent>.+)__(?:spec_)?\d+", re.DOTALL)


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
    """Whether ``tool_def`` is ``CodeMode``'s ``run_code``, also after a capability renamed or prefixed it."""
    if tool_def.tool_kind is not None:
        return tool_def.tool_kind == _RUN_CODE_KIND
    # pydantic-ai-harness 0.35, the oldest the ``code-mode`` extra allows, gives run_code no kind.
    return tool_def.name.endswith("run_code") and "code_arg_name" in (tool_def.metadata or {})


def _get_model_call_ids(ctx: RunContext[Any]) -> set[str]:
    """Return the ids of the tool calls in the model's latest response."""
    response = next((m for m in reversed(ctx.messages) if isinstance(m, ModelResponse)), None)
    return (
        {part.tool_call_id for part in response.parts if isinstance(part, ToolCallPart)}
        if response
        else set()
    )


def _get_run_code_id(ctx: RunContext[Any], call: ToolCallPart) -> str | None:
    """
    Return the id of the ``run_code`` call that ``call`` is nested in, or ``None`` for a direct call.

    ``CodeMode`` has no public link from a nested call to its ``run_code`` call. This relies on
    the ids pydantic-ai-harness gives nested calls: ``<run_code id>__<n>``, and
    ``<run_code id>__spec_<n>`` for one that ``speculate`` starts. ``eager`` and ``speculate``
    start calls before ``run_code`` itself runs, so nothing ``run_code`` sets can reach them.
    """
    match = _NESTED_CALL_ID.fullmatch(call.tool_call_id)
    # A provider can give a direct call an id of that form too, but then the model's response holds it.
    if match is None or call.tool_call_id in _get_model_call_ids(ctx):
        return None
    return match["parent"]


@dataclass
class AttemptFailureCapability(AbstractCapability[Any]):
    """
    Fail the attempt with the error of a tool called from ``CodeMode``'s ``run_code``.

    ``CodeMode`` hands the model an uncaught error of a nested tool call as a ``ModelRetry``, and
    lets the snippet catch it. ``CodeMode`` runs each nested call through the capability hooks, so
    this sees it fail; when the ``run_code`` call ends, retry or result, the first such error that
    :func:`fails_attempt` recognizes is raised instead. ``eager`` and ``speculate`` start calls
    before ``run_code`` does, so an error is raised at the end of the run if its ``run_code`` call
    never ran or did not use the call that failed: the tool did run. A tool a snippet calls after
    such an error does not run. A tool the model calls directly is left alone.

    :meth:`~airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook.create_agent` adds it to
    every agent it builds, so add it yourself only to an agent you build with ``Agent(...)``.
    """

    # Both hold the state of one run, on the copy for_run makes for it.
    # The first failure of each run_code call, by that call's id, until something raises it.
    _failures: dict[str, Exception] = field(default_factory=dict[str, Exception], init=False, repr=False)
    _running: set[str] = field(default_factory=set[str], init=False, repr=False)

    @classmethod
    def get_serialization_name(cls) -> str | None:
        return None

    def get_ordering(self) -> CapabilityOrdering:
        """Join the innermost capabilities, so the hook sees an error as the tool raised it."""
        return CapabilityOrdering(position="innermost")

    async def for_run(self, ctx: RunContext[Any]) -> AbstractCapability[Any]:
        run_copy = copy.copy(self)
        run_copy._failures = {}
        run_copy._running = set()
        return run_copy

    async def after_run(self, ctx: RunContext[Any], *, result: AgentRunResult[Any]) -> AgentRunResult[Any]:
        if self._failures:
            raise next(iter(self._failures.values()))
        return result

    async def on_run_error(self, ctx: RunContext[Any], *, error: BaseException) -> AgentRunResult[Any]:
        # Here and not in wrap_run: pydantic-ai raises the original error over one wrap_run replaces it with.
        if self._failures and isinstance(error, Exception) and not fails_attempt(error):
            failure = next(iter(self._failures.values()))
            # A capability that recovers the run from this error must not get it again from after_run.
            self._failures.clear()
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
        if _is_run_code(tool_def):
            self._running.add(call.tool_call_id)
            try:
                result = await handler(args)
            except Exception:
                if (failed_id := self._find_failed(call.tool_call_id)) is None:
                    raise
            else:
                if (failed_id := self._find_failed(call.tool_call_id)) is None:
                    return result
            finally:
                self._running.discard(call.tool_call_id)
            # Raised outside the except block, so the retry CodeMode made of it is not chained on.
            raise self._failures.pop(failed_id)
        if (run_code_id := _get_run_code_id(ctx, call)) is None:
            return await handler(args)
        if (failed_id := self._find_failed(run_code_id)) is not None:
            # The attempt is failing already, so a side effect of this call would only repeat on the retry.
            raise self._failures[failed_id]
        try:
            return await handler(args)
        except Exception as e:
            if fails_attempt(e):
                self._failures.setdefault(run_code_id, e)
            raise

    def _find_failed(self, run_code_id: str) -> str | None:
        """
        Return the id of the ``run_code`` call whose failure the call with this id has to raise.

        That is its own, or that of one that is not running: it was skipped or rejected, or
        ``speculate`` started a call for it that a later snippet went on to use.
        """
        others = self._running - {run_code_id}
        return next((failed_id for failed_id in self._failures if failed_id not in others), None)

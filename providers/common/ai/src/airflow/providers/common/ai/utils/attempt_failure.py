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
    from pydantic_ai.capabilities.abstract import ValidatedToolArgs, WrapRunHandler, WrapToolExecuteHandler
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
    :func:`fails_attempt` recognizes is raised instead. A tool the snippet calls after such an
    error does not run. A call ``speculate`` starts counts even if the snippet never uses it,
    since the tool did run. A tool the model calls directly is left alone.

    :meth:`~airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook.create_agent` adds it to
    every agent it builds, so add it yourself only to an agent you build with ``Agent(...)``.
    """

    # The first failure of each run_code call, by run id and then run_code call id.
    _failures: dict[str, dict[str, Exception]] = field(
        default_factory=dict[str, dict[str, Exception]], init=False, repr=False
    )

    @classmethod
    def get_serialization_name(cls) -> str | None:
        return None

    def get_ordering(self) -> CapabilityOrdering:
        """Join the innermost capabilities, so the hook sees an error as the tool raised it."""
        return CapabilityOrdering(position="innermost")

    async def wrap_run(self, ctx: RunContext[Any], *, handler: WrapRunHandler) -> AgentRunResult[Any]:
        try:
            return await handler()
        finally:
            if ctx.run_id is not None:
                self._failures.pop(ctx.run_id, None)

    async def wrap_tool_execute(
        self,
        ctx: RunContext[Any],
        *,
        call: ToolCallPart,
        tool_def: ToolDefinition,
        args: ValidatedToolArgs,
        handler: WrapToolExecuteHandler,
    ) -> Any:
        if ctx.run_id is None:
            # Without an id, runs sharing this instance could not be told apart.
            return await handler(args)
        if _is_run_code(tool_def):
            try:
                result = await handler(args)
            except Exception:
                if (failure := self._take_failure(ctx, call.tool_call_id)) is None:
                    raise
            else:
                if (failure := self._take_failure(ctx, call.tool_call_id)) is None:
                    return result
            # Raised outside the except block, so the retry CodeMode made of it is not chained on.
            raise failure
        if (run_code_id := _get_run_code_id(ctx, call)) is None:
            return await handler(args)
        if (failure := self._failures.get(ctx.run_id, {}).get(run_code_id)) is not None:
            # The attempt is failing already, so a side effect of this call would only repeat on the retry.
            raise failure
        try:
            return await handler(args)
        except Exception as e:
            if fails_attempt(e):
                self._failures.setdefault(ctx.run_id, {}).setdefault(run_code_id, e)
            raise

    def _take_failure(self, ctx: RunContext[Any], run_code_id: str) -> Exception | None:
        """
        Remove and return the failure that the ``run_code`` call with this id has to raise.

        That is its own, or one recorded under an id the model's latest response does not hold: a
        snippet can use a call ``speculate`` started for an earlier ``run_code`` call, and a
        provider can change a call's id after ``eager`` or ``speculate`` started on it.
        """
        failures = self._failures.get(ctx.run_id or "", {})
        others = _get_model_call_ids(ctx) - {run_code_id}
        return next((failures.pop(id_) for id_ in list(failures) if id_ not in others), None)

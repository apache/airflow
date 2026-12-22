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

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from pydantic_ai.capabilities import AbstractCapability, CapabilityOrdering

from airflow.providers.common.ai.exceptions import AttemptFailingError

if TYPE_CHECKING:
    from pydantic_ai._run_context import RunContext
    from pydantic_ai.agent import AgentRunResult
    from pydantic_ai.capabilities.abstract import ValidatedToolArgs, WrapRunHandler, WrapToolExecuteHandler
    from pydantic_ai.messages import ToolCallPart
    from pydantic_ai.tools import ToolDefinition

_MARK = "_airflow_fails_attempt"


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
    """Whether ``error`` is an :class:`AttemptFailingError` or was marked by :func:`mark_attempt_failing`."""
    return isinstance(error, AttemptFailingError) or getattr(error, _MARK, False) is True


@dataclass
class AttemptFailureCapability(AbstractCapability[Any]):
    """
    Fail the attempt with the error of a tool called from ``CodeMode``'s ``run_code``.

    ``CodeMode`` hands the model an uncaught error of a nested tool call as a ``ModelRetry``, and
    lets the snippet catch it. ``CodeMode`` runs each nested call through the capability hooks, so
    this sees it fail; when the ``run_code`` call ends, retry or result, the first such error that
    :func:`fails_attempt` recognizes is raised instead. The nested call's own pass through the
    hook raises it as well, which changes nothing: it is the error that call raised. A tool the
    snippet calls after such an error does not run.
    """

    _failures: dict[str, Exception] = field(default_factory=dict[str, Exception], init=False, repr=False)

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
        if (failure := self._failures.get(ctx.run_id)) is not None:
            # The attempt is failing already, so a side effect of this call would only repeat on the retry.
            raise failure
        # CodeMode runs a nested call through the capability hooks too, so this sees each one fail.
        # The record is read, not taken: the ``run_code`` call that holds the nested calls must find it.
        # It stays until the run ends, so a later call in the same run raises the same error; the
        # run is failing already.
        try:
            result = await handler(args)
        except Exception as e:
            if fails_attempt(e):
                self._failures.setdefault(ctx.run_id, e)
            if (failure := self._failures.get(ctx.run_id)) is None:
                raise
        else:
            if (failure := self._failures.get(ctx.run_id)) is None:
                return result
        raise failure

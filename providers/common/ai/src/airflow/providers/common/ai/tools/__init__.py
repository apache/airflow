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
Framework-neutral tools backed by Airflow connections.

An :class:`AirflowTool` is one operation an agent can call: a name, a
description, a JSON Schema for its arguments, and an async function. Nothing in
it belongs to a particular agent framework, so the same tool can be handed to
Strands Agents, Google ADK, LangChain, the Anthropic SDK's tool runner, the OpenAI Agents SDK,
the Claude Agent SDK or the OpenAI Codex SDK through a small adapter, while the agent itself
stays native to that framework.

The toolsets this provider ships, such as
:class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset` and
:class:`~airflow.providers.common.ai.toolsets.hook.HookToolset`, implement
:class:`ToolProvider` and expose their tools through
:meth:`ToolProvider.airflow_tools`. Such a toolset wrapped with ``.filtered()``,
``.prefixed()`` or ``.renamed()`` is accepted too.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, TypeAlias

from pydantic_ai.toolsets.approval_required import ApprovalRequiredToolset
from pydantic_ai.toolsets.filtered import FilteredToolset
from pydantic_ai.toolsets.prefixed import PrefixedToolset
from pydantic_ai.toolsets.renamed import RenamedToolset

from airflow.providers.common.ai.exceptions import MCPToolsetNotSupportedError
from airflow.providers.common.ai.utils.masking import mask_secrets
from airflow.providers.common.ai.utils.tool_metrics import calling_framework, current_framework

if TYPE_CHECKING:
    from pydantic import JsonValue

log = logging.getLogger(__name__)

__all__ = ["AirflowTool", "ToolCallError", "ToolProvider", "ToolResult", "ToolSource", "collect_tools"]

# The first sentence of the error for an MCPToolset handed to an adapter; the second says what
# to use instead.
_MCP_TOOLSET_NOT_SUPPORTED = (
    "MCPToolset works in Pydantic AI agents and through the LangChain bridge, not through AirflowTools."
)


_APPROVAL_NOT_CARRIED = (
    "AirflowTools cannot carry a tool that needs approval (.approval_required() or "
    "needs_approval=True) to this framework's agent: only a Pydantic AI run, and an OpenAI Agents "
    "SDK run under run_durably, pause for the approval it asks for. Pass the tools without it, or "
    "run the agent with AgentOperator."
)


class ToolCallError(Exception):
    """
    A tool call failed in a way the model cannot fix by changing its arguments.

    The message has already been through Airflow's secret masker. Adapters let it
    propagate so the agent run, and with it the task, fails and Airflow's retry
    handles it, the same way an unhandled tool error fails an ``AgentOperator`` run.
    """


@dataclass(frozen=True)
class ToolResult:
    """
    The outcome of one tool call, as the agent framework receives it.

    :param content: What the model sees. A string or any JSON-compatible value.
    :param is_error: Whether the call failed in a way the model can correct, such as
        a query naming a column that does not exist. Adapters map this to the
        framework's own error status, so a failure is never inferred from the text of
        ``content``.
    """

    content: JsonValue
    is_error: bool = False


@dataclass(frozen=True)
class AirflowTool:
    """
    One operation an agent can call, independent of any agent framework.

    Call it through :meth:`call`, never ``function`` directly: :meth:`call` is the
    one path every adapter shares, and it is where Airflow's secret masker runs on
    everything returned to the model.

    :param name: Tool name shown to the model.
    :param description: What the tool does, shown to the model.
    :param parameters: JSON Schema (``"type": "object"``) for the tool's arguments.
    :param function: Async function that performs the operation. It receives the
        arguments the model supplied and returns a :class:`ToolResult`. It returns an
        error result for a failure the model can correct, and raises for anything else.
    :param needs_approval: Whether a person must approve each call before it runs. Only an
        adapter whose framework can pause for the answer accepts such a tool.
    """

    name: str
    description: str
    parameters: dict[str, Any]
    function: Callable[[dict[str, Any]], Awaitable[ToolResult]]
    needs_approval: bool = False

    async def call(self, arguments: dict[str, Any]) -> ToolResult:
        """
        Run the tool and return a result that is safe to hand back to the model.

        The content of the result, including error text, passes through Airflow's
        secret masker, so a connection password that ends up in a result is replaced
        with ``***`` before it reaches the model, the model provider, or anything the
        framework records. The masker only knows secrets Airflow has registered, such
        as connection passwords and sensitive connection extras.

        :raises ToolCallError: when ``function`` raises. The original exception is
            logged to the task log, which masks it; only the masked message travels
            on, because frameworks record a failed call's exception, cause included,
            in their traces.
        """
        log.info("::group::Tool call: %s", self.name)
        start = time.monotonic()
        failure: str | None = None
        try:
            # A call that reaches here without a framework adapter is counted as "none".
            with calling_framework(current_framework() or "none"):
                result = await self.function(arguments)
        except Exception as e:
            log.warning("Tool %s failed after %.2fs", self.name, time.monotonic() - start, exc_info=True)
            failure = (
                str(e) if isinstance(e, ToolCallError) else f"{self.name} failed: {type(e).__name__}: {e}"
            )
        else:
            outcome = "returned an error" if result.is_error else "returned"
            log.info("Tool %s %s in %.2fs", self.name, outcome, time.monotonic() - start)
        finally:
            log.info("::endgroup::")
        if failure is not None:
            # Raised outside the except block, so the original is not attached as its context.
            raise ToolCallError(mask_secrets(failure))
        return ToolResult(content=mask_secrets(result.content), is_error=result.is_error)


class ToolProvider(Protocol):
    """A source of :class:`AirflowTool` objects, such as a toolset bound to one connection."""

    def airflow_tools(self) -> Sequence[AirflowTool]:
        """Return the tools this provider exposes."""
        ...


ToolSource: TypeAlias = (
    ToolProvider
    | AirflowTool
    | ApprovalRequiredToolset[Any]
    | FilteredToolset[Any]
    | PrefixedToolset[Any]
    | RenamedToolset[Any]
)
"""
What a framework adapter accepts: a tool, or a toolset that ``.filtered()``, ``.prefixed()`` and ``.renamed()`` may wrap.

The OpenAI Agents SDK adapter also accepts ``.approval_required()``.
"""


def collect_tools(sources: Iterable[ToolSource]) -> list[AirflowTool]:
    """
    Flatten toolsets and individual tools, as a framework adapter receives them, into tools.

    A toolset wrapped with ``.filtered()``, ``.prefixed()`` or ``.renamed()`` contributes the
    tools the wrappers offer, under the names they give them. The ``.filtered()`` function runs
    once, here, with an inert run context, so a filter that reads per-run state does not
    re-evaluate it before each model turn.

    :raises TypeError: when a source is another wrapper, such as ``.prepared()``, has no
        ``airflow_tools()`` method, or needs approval, such as one wrapped with
        ``.approval_required()``.
    :raises MCPToolsetNotSupportedError: when a source is an ``MCPToolset``. Connect the
        framework's own MCP client to the server instead.
    :raises ValueError: when two tools share a name. Frameworks route a call by name, so one
        of them would silently never run; give the toolsets different ``tool_prefix`` values,
        where they take one, or wrap them with ``.prefixed()``. Also when a ``.renamed()`` map
        sends an offered name to a name the toolset does not have, such as a map written backwards.
    """
    return _collect_tools(sources)


def _collect_tools(
    sources: Iterable[ToolSource], *, mcp_hint: str | None = None, carries_approval: bool = False
) -> list[AirflowTool]:
    """
    :func:`collect_tools` for the adapters this provider ships.

    :param mcp_hint: How the adapter's framework connects to an MCP server, as a sentence. It
        replaces the generic advice in the error raised for an ``MCPToolset``.
    :param carries_approval: Whether the adapter's framework can pause for a person to approve
        a call. Without it, a tool that needs approval is refused.
    """
    # Circular import: _from_toolset imports AirflowTool from this module.
    from airflow.providers.common.ai.tools._from_toolset import resolve_airflow_tools

    tools: list[AirflowTool] = []
    for source in sources:
        if isinstance(source, AirflowTool):
            tools.append(source)
            continue
        try:
            tools.extend(resolve_airflow_tools(source))
        except MCPToolsetNotSupportedError:
            if mcp_hint is None:
                raise
            raise MCPToolsetNotSupportedError(f"{_MCP_TOOLSET_NOT_SUPPORTED} {mcp_hint}") from None
    if not carries_approval and any(tool.needs_approval for tool in tools):
        raise TypeError(_APPROVAL_NOT_CARRIED)
    names = [tool.name for tool in tools]
    if duplicates := sorted({name for name in names if names.count(name) > 1}):
        raise ValueError(
            f"More than one tool is named {', '.join(duplicates)}. "
            "Give the toolsets different tool_prefix values, where they take one, or wrap them with "
            ".prefixed(), so the model can call each of them."
        )
    return tools

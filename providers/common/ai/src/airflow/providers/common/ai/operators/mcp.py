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
"""Operator that calls one tool on an MCP server, with no model involved."""

from __future__ import annotations

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any

from airflow.providers.common.ai.hooks.mcp import MCPHook, join_text_blocks
from airflow.providers.common.compat.sdk import BaseOperator, determine_kwargs

if TYPE_CHECKING:
    from collections.abc import Callable

    from fastmcp.client.client import CallToolResult

    from airflow.sdk import Context


def _build_xcom_value(result: CallToolResult) -> Any:
    """
    Return the value ``MCPToolOperator`` pushes to XCom when no ``response_filter`` is set.

    - The tool's ``structuredContent``, when the server sent it.
    - Otherwise the text blocks joined one per line, when every block is text.
    - Otherwise every content block as a JSON-safe dict, so an image or a resource is kept.
    """
    from mcp.types import TextContent

    if result.structured_content is not None:
        return result.structured_content
    if all(isinstance(block, TextContent) for block in result.content):
        return join_text_blocks(result.content)
    return [block.model_dump(mode="json", by_alias=True, exclude_none=True) for block in result.content]


class MCPToolOperator(BaseOperator):
    """
    Call one tool on an MCP server and push its result to XCom.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Use it when the Dag already knows which tool to call and with what arguments, so no
    model needs to choose. To let a model choose among a server's tools, give
    :class:`~airflow.providers.common.ai.toolsets.mcp.MCPToolset` to ``AgentOperator`` instead.

    Each task opens one session, calls the tool once, and closes the session. A ``stdio``
    server starts and stops with the task. The task fails with
    :class:`~airflow.providers.common.ai.exceptions.MCPToolCallError` when the server answers
    with ``isError: true``.

    Without ``response_filter``, the XCom value is the tool's ``structuredContent`` when the
    server sends it; otherwise the result's text when every content block is text; otherwise
    every content block as a dict. A server that starts to send ``structuredContent`` changes
    the value from a string to a dict, so pass ``response_filter`` when a downstream task needs
    one fixed shape.

    :param tool_name: The name of the tool, as the server lists it.
    :param arguments: The tool's arguments. The server validates them against the tool's
        input schema.
    :param mcp_conn_id: The MCP connection to use.
    :param token_provider: A callable that returns a bearer token for an HTTP or SSE server,
        in place of the connection password. It runs once per task attempt.
    :param env_provider: A callable that returns environment variables for a ``stdio`` server,
        merged over the connection's ``Extra.env``. It runs once per task attempt.
    :param timeout: Seconds to wait for each response from the server. For HTTP and SSE it also
        bounds opening the session, and the task fails with ``TimeoutError`` when that takes
        longer; a ``stdio`` server's startup is bounded by the connection's ``Extra.timeout``.
        ``None`` or ``0`` sets no limit.
    :param response_filter: A callable that takes FastMCP's ``CallToolResult``, and the task
        context values it names as keyword arguments, and returns the value to push to XCom.
    :param log_response: Log the value pushed to XCom. Off by default, since a result can be
        large or hold data that should not reach the task log.
    """

    template_fields: Sequence[str] = ("mcp_conn_id", "tool_name", "arguments")
    template_fields_renderers = {"arguments": "json"}

    def __init__(
        self,
        *,
        tool_name: str,
        arguments: dict[str, Any] | None = None,
        mcp_conn_id: str = MCPHook.default_conn_name,
        token_provider: Callable[[], str] | None = None,
        env_provider: Callable[[], dict[str, str]] | None = None,
        timeout: float | None = None,
        response_filter: Callable[..., Any] | None = None,
        log_response: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.tool_name = tool_name
        self.arguments = arguments
        self.mcp_conn_id = mcp_conn_id
        self.token_provider = token_provider
        self.env_provider = env_provider
        self.timeout = timeout
        self.response_filter = response_filter
        self.log_response = log_response

    @cached_property
    def hook(self) -> MCPHook:
        return MCPHook(
            mcp_conn_id=self.mcp_conn_id,
            token_provider=self.token_provider,
            env_provider=self.env_provider,
        )

    def execute(self, context: Context) -> Any:
        self.log.info("Calling MCP tool %r on connection %r", self.tool_name, self.mcp_conn_id)
        result = self.hook.call_tool(self.tool_name, self.arguments, timeout=self.timeout)
        if self.response_filter is None:
            value = _build_xcom_value(result)
        else:
            value = self.response_filter(result, **determine_kwargs(self.response_filter, [result], context))
        if self.log_response:
            self.log.info("MCP tool %r returned: %s", self.tool_name, value)
        return value

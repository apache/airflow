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
import json
from typing import TYPE_CHECKING, Any

from airflow.providers.common.ai.exceptions import MCPToolCallError
from airflow.providers.common.ai.utils.coroutines import run_coroutine_sync
from airflow.providers.common.ai.utils.tool_prefix import validate_tool_prefix
from airflow.providers.common.ai.utils.toolset_base import validate_max_retries
from airflow.providers.common.compat.sdk import (
    AirflowOptionalProviderFeatureException,
    BaseHook,
    mask_secret,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from fastmcp import Client
    from fastmcp.client.client import CallToolResult
    from fastmcp.client.transports import ClientTransport
    from mcp.types import ContentBlock

_MCP_MISSING = 'MCP support requires the `mcp` package. Install it with: pip install "pydantic-ai-slim[mcp]"'


def join_text_blocks(content: Sequence[ContentBlock]) -> str:
    """Join the text blocks of an MCP result, one per line, skipping every other kind of block."""
    from mcp.types import TextContent

    return "\n".join(block.text for block in content if isinstance(block, TextContent))


class MCPHook(BaseHook):
    """
    Hook for connecting to MCP (Model Context Protocol) servers.

    Manages connection configuration for MCP servers. Supports three
    transport types: HTTP (Streamable HTTP), SSE, and stdio.

    Connection fields:
        - **host**: Server URL for HTTP/SSE transports (e.g. ``http://localhost:3001/mcp``)
        - **password**: Auth token (optional)
        - **Extra.transport**: Transport type — ``http`` (default), ``sse``, or ``stdio``
        - **Extra.command**: Command to run for stdio transport (e.g. ``uvx``)
        - **Extra.args**: Command arguments for stdio transport (e.g. ``["mcp-run-python"]``)
        - **Extra.env**: Environment variables for the stdio subprocess (e.g.
          ``{"API_KEY": "..."}``). Ignored for HTTP/SSE.
        - **Extra.timeout**: Connection init timeout in seconds for stdio (default: 10)

    For HTTP/SSE transports the ``Authorization`` header is, by default, a static
    ``Bearer`` token taken from the connection ``password``. Endpoints that require
    a freshly minted or short-lived token (e.g. a Snowflake managed MCP server
    authenticated with a key-pair JWT, OAuth/refresh tokens, Workload Identity
    Federation, or GitHub App installation tokens) can pass a ``token_provider``
    callable instead. Its return value is used as the bearer token, so a fresh token
    is minted without storing a long-lived secret in the connection.

    For the ``stdio`` transport, the subprocess environment is, by default, the
    static ``Extra.env`` mapping -- a fine place for a value that genuinely
    belongs to this connection. When the credential has no stable static form to
    store here at all -- it lives in a different connection (e.g. a Splunk
    credential a Splunk connection already manages), or is minted fresh per call
    (e.g. a Vault lease) -- pass an ``env_provider`` callable instead. Its return
    value is merged over ``Extra.env`` (``env_provider`` keys win on conflicts).

    Both callables run each time the hook builds a transport: once for
    :meth:`get_conn`, whose toolset is cached for the hook's lifetime, and again on
    every :meth:`get_client` or :meth:`call_tool` call.

    :param mcp_conn_id: Airflow connection ID for the MCP server.
    :param tool_prefix: Optional prefix prepended to tool names
        (e.g. ``"weather"`` → ``"weather_get_forecast"``). Must be a valid Python identifier.
        Defaults to ``""`` (no prefix).
    :param token_provider: Optional zero-argument callable returning a bearer
        token string. When set, it overrides the connection ``password`` for the
        ``Authorization`` header on HTTP/SSE transports. Ignored for the ``stdio``
        transport.
    :param env_provider: Optional zero-argument callable returning a
        ``dict[str, str]`` of environment variables for the ``stdio`` subprocess.
        Merged over ``Extra.env`` (``env_provider`` wins on key conflicts). Ignored
        for the ``http``/``sse`` transports.
    :param max_retries: How many times the model may correct a failed call to a tool of the
        :meth:`get_conn` toolset. ``None`` (the default) uses the agent's tool retry budget.
        Does not apply to :meth:`get_client` or :meth:`call_tool`. A negative value raises
        ``ValueError``.
    """

    conn_name_attr = "mcp_conn_id"
    default_conn_name = "mcp_default"
    conn_type = "mcp"
    hook_name = "MCP Server"

    def __init__(
        self,
        mcp_conn_id: str = default_conn_name,
        tool_prefix: str = "",
        *,
        token_provider: Callable[[], str] | None = None,
        env_provider: Callable[[], dict[str, str]] | None = None,
        max_retries: int | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.mcp_conn_id = mcp_conn_id
        validate_tool_prefix(tool_prefix)
        self.tool_prefix = tool_prefix
        self.token_provider = token_provider
        self.env_provider = env_provider
        self.max_retries = validate_max_retries(max_retries)
        self._server: Any = None

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        """Return custom field behaviour for the Airflow connection form."""
        return {
            "hidden_fields": ["schema", "port", "login"],
            "relabeling": {"password": "Auth Token"},
            "placeholders": {
                "host": "http://localhost:3001/mcp (for HTTP/SSE transport)",
            },
        }

    def _auth_headers(self, conn: Any) -> dict[str, str] | None:
        """
        Build the ``Authorization`` header for HTTP/SSE transports.

        Prefers ``token_provider`` (minted per connection) over the static
        connection ``password``. Returns ``None`` when neither yields a token.
        """
        if self.token_provider is not None:
            token = self.token_provider()
            if not isinstance(token, str) or not token:
                raise ValueError(
                    f"token_provider for connection {self.mcp_conn_id!r} must return a non-empty "
                    f"string token, got {type(token).__name__}."
                )
            # The static connection password is masked when the connection is
            # fetched; mask the minted token too so it never leaks into task logs.
            mask_secret(token)
            return {"Authorization": f"Bearer {token}"}
        if conn.password:
            return {"Authorization": f"Bearer {conn.password}"}
        return None

    def _validate_env_dict(self, env: dict[Any, Any], source: str) -> None:
        """Raise if ``env`` (from ``source``, for error messages) has non-string keys/values."""
        for key, value in env.items():
            if not isinstance(key, str) or not key:
                raise ValueError(
                    f"{source} for connection {self.mcp_conn_id!r} must have non-empty string keys, "
                    f"got {type(key).__name__}."
                )
            if not isinstance(value, str) or not value:
                raise ValueError(
                    f"{source} for connection {self.mcp_conn_id!r} must have non-empty string values, "
                    f"got {type(value).__name__} for key {key!r}."
                )

    def _stdio_env(self, extra: dict[str, Any]) -> dict[str, str] | None:
        """
        Build the subprocess environment for the ``stdio`` transport.

        Merges the static ``Extra.env`` mapping with ``env_provider`` (minted per
        connection), with ``env_provider`` keys taking precedence. Returns ``None``
        when neither yields anything, in which case the MCP stdio client falls back
        to a small allowlist of inherited variables (see the ``mcp`` package's
        ``get_default_environment()``), not the full parent process environment.
        """
        extra_env = extra.get("env")
        if extra_env is None:
            extra_env = {}
        if not isinstance(extra_env, dict):
            raise ValueError(
                f"'env' in extra for connection {self.mcp_conn_id!r} must be an object of "
                f"string keys/values, got {type(extra_env).__name__}."
            )
        self._validate_env_dict(extra_env, "'env' in extra")

        env: dict[str, str] = dict(extra_env)
        if self.env_provider is not None:
            provided = self.env_provider()
            if not isinstance(provided, dict):
                raise ValueError(
                    f"env_provider for connection {self.mcp_conn_id!r} must return a dict[str, str], "
                    f"got {type(provided).__name__}."
                )
            self._validate_env_dict(provided, "env_provider")
            # The static connection extra is masked when the connection is fetched;
            # mask minted values too so they never leak into task logs.
            for value in provided.values():
                mask_secret(value)
            env.update(provided)

        return env or None

    def get_conn(self) -> Any:
        """
        Return a configured PydanticAI MCP toolset instance.

        Builds a :class:`~pydantic_ai.mcp.MCPToolset` over the FastMCP transport
        matching the transport type in the connection's extra field:

        - ``http`` (default): ``fastmcp.client.transports.StreamableHttpTransport``
        - ``sse``: ``fastmcp.client.transports.SSETransport``
        - ``stdio``: ``fastmcp.client.transports.StdioTransport``

        When ``tool_prefix`` is set the toolset is wrapped via
        :meth:`~pydantic_ai.toolsets.abstract.AbstractToolset.prefixed`, so a
        prefix of ``"weather"`` yields tool names like ``weather_get_forecast``.

        The result is cached for the lifetime of this hook instance.
        """
        if self._server is not None:
            return self._server

        try:
            from pydantic_ai.mcp import MCPToolset
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(_MCP_MISSING) from e

        transport, init_timeout = self._build_transport(keep_alive=None)
        toolset_kwargs: dict[str, Any] = {}
        if init_timeout is not None:
            toolset_kwargs["init_timeout"] = init_timeout
        if self.max_retries is not None:
            toolset_kwargs["max_retries"] = self.max_retries
        toolset = MCPToolset(transport, **toolset_kwargs)
        self._server = toolset.prefixed(self.tool_prefix) if self.tool_prefix else toolset
        return self._server

    def get_client(self, *, timeout: float | None = None) -> Client:
        """
        Return a new FastMCP ``Client`` for calling the server directly, without an agent.

        .. note::

            Experimental: this returns FastMCP's own ``Client``, so it can change or be removed
            in a minor release of this provider. See :ref:`howto/stability`.

        Build the client before entering the event loop that uses it, since reading the
        connection is a blocking call. Then use it as an async context manager, which connects
        on entry and disconnects on exit::

            client = MCPHook("weather_mcp").get_client(timeout=30)


            async def list_tool_names() -> list[str]:
                async with client:
                    return [tool.name for tool in await client.list_tools()]

        Every call reads the connection again and builds a new client, so ``token_provider``
        and ``env_provider`` run again too. A ``stdio`` server process stops when the client
        disconnects. ``tool_prefix`` does not apply: it only renames tools for an agent.

        :param timeout: Seconds to wait for each response from the server. For HTTP and SSE it
            also bounds the ``initialize`` handshake; a ``stdio`` server's startup is bounded by
            the connection's ``Extra.timeout`` instead. ``None`` or ``0`` sets no limit. The handshake
            starts once the transport has connected, and an SSE server that accepts the request
            and never sends its ``endpoint`` event does not get that far, so put
            ``asyncio.timeout()`` around ``async with client`` for an SSE server.
            :meth:`call_tool` does that itself.
        """
        return self._build_client(timeout)[0]

    def _build_client(self, timeout: float | None) -> tuple[Client, float | None]:
        """
        Build a FastMCP ``Client``, and the seconds :meth:`call_tool` gives it to connect.

        The second value is ``None`` when ``timeout`` sets no limit, and for ``stdio``, whose
        startup the connection's ``Extra.timeout`` already bounds.
        """
        transport, stdio_init_timeout = self._build_transport(keep_alive=False)

        from fastmcp import Client

        is_stdio = stdio_init_timeout is not None
        # ``None`` and ``0`` both mean "no limit". FastMCP 3 reads ``timeout=0`` as a zero read
        # timeout, and FastMCP replaces ``init_timeout=None`` with its ``client_init_timeout``
        # setting, so each argument gets the value FastMCP reads as "no limit".
        client = Client(
            transport,
            timeout=timeout or None,
            init_timeout=stdio_init_timeout if is_stdio else timeout or 0,
        )
        return client, None if is_stdio else timeout or None

    def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> CallToolResult:
        """
        Call one tool on the server and return FastMCP's ``CallToolResult``.

        .. note::

            Experimental: this returns FastMCP's own ``CallToolResult``, so it can change or be
            removed in a minor release of this provider. See :ref:`howto/stability`.

        Opens a session, calls the tool, and closes the session, all on a new event loop.

        :param tool_name: The name of the tool, as the server lists it.
        :param arguments: The tool's arguments. The server validates them against the
            tool's input schema.
        :param timeout: Seconds to wait for an HTTP or SSE server to open the session, and then
            for each response from the server. A ``stdio`` server's startup is bounded by the
            connection's ``Extra.timeout`` instead. ``None`` or ``0`` sets no limit.
        :raises MCPToolCallError: If the server reports the call as an error (``isError``).
        :raises TimeoutError: If an HTTP or SSE server does not open the session within
            ``timeout`` seconds.
        """
        client, connect_timeout = self._build_client(timeout)
        result = run_coroutine_sync(self._call_tool(client, tool_name, arguments, connect_timeout))
        if result.is_error:
            raise MCPToolCallError(
                f"MCP tool {tool_name!r} on connection {self.mcp_conn_id!r} returned an error: "
                f"{join_text_blocks(result.content) or '(no message)'}"
            )
        return result

    async def _call_tool(
        self,
        client: Client,
        tool_name: str,
        arguments: dict[str, Any] | None,
        connect_timeout: float | None,
    ) -> CallToolResult:
        try:
            # FastMCP's own timeout starts with the handshake. An SSE stream that opens and
            # never sends its endpoint event does not get that far, so the connect is bounded here
            # and the limit is lifted once the session is open.
            async with asyncio.timeout(connect_timeout) as connect:
                async with client:
                    connect.reschedule(None)
                    return await client.call_tool(tool_name, arguments, raise_on_error=False)
        except TimeoutError as e:
            if not connect.expired():
                raise
            raise TimeoutError(
                f"MCP server on connection {self.mcp_conn_id!r} did not open a session "
                f"within {connect_timeout} seconds."
            ) from e

    def _build_transport(self, *, keep_alive: bool | None) -> tuple[ClientTransport, float | None]:
        """
        Build the FastMCP transport for the connection, and the stdio init timeout.

        The timeout is ``None`` for the HTTP and SSE transports, which do not read
        ``Extra.timeout``.
        """
        try:
            from fastmcp.client.transports import SSETransport, StdioTransport, StreamableHttpTransport
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(_MCP_MISSING) from e

        conn = self.get_connection(self.mcp_conn_id)
        extra = conn.extra_dejson
        transport = extra.get("transport", "http")

        if transport == "http":
            if not conn.host:
                raise ValueError(f"Connection {self.mcp_conn_id!r} requires a host URL for HTTP transport.")
            return StreamableHttpTransport(conn.host, headers=self._auth_headers(conn)), None
        if transport == "sse":
            if not conn.host:
                raise ValueError(f"Connection {self.mcp_conn_id!r} requires a host URL for SSE transport.")
            return SSETransport(conn.host, headers=self._auth_headers(conn)), None
        if transport == "stdio":
            command = extra.get("command")
            if not command:
                raise ValueError(
                    f"Connection {self.mcp_conn_id!r} requires 'command' in extra for stdio transport."
                )
            args = self._parse_stdio_args(extra)
            timeout = extra.get("timeout", 10)
            # ``None`` and ``0`` are both valid "no timeout" values, but fastmcp replaces
            # ``init_timeout=None`` with its global ``client_init_timeout`` setting, so ``None``
            # is mapped to ``0`` to keep ``FASTMCP_CLIENT_INIT_TIMEOUT`` from re-enabling a timeout.
            if timeout is not None and (
                isinstance(timeout, bool)
                or not isinstance(timeout, (int, float))
                or not 0 <= timeout < float("inf")
            ):
                raise ValueError(
                    f"'timeout' in extra for connection {self.mcp_conn_id!r} must be a non-negative "
                    f"finite number of seconds, got {timeout!r}."
                )
            return (
                StdioTransport(command=command, args=args, env=self._stdio_env(extra), keep_alive=keep_alive),
                0 if timeout is None else timeout,
            )
        raise ValueError(
            f"Unknown transport {transport!r} in connection {self.mcp_conn_id!r}. "
            "Supported: 'http', 'sse', 'stdio'."
        )

    def _parse_stdio_args(self, extra: dict[str, Any]) -> list[str]:
        args = extra.get("args")
        if args is None:
            return []
        if isinstance(args, str):
            if args.strip().startswith("["):
                try:
                    args = json.loads(args)
                except ValueError as e:
                    raise ValueError(
                        f"'args' in extra for connection {self.mcp_conn_id!r} looks like a JSON array "
                        "but is not valid JSON."
                    ) from e
            else:
                args = [args]
        if not isinstance(args, list):
            raise ValueError(
                f"'args' in extra for connection {self.mcp_conn_id!r} must be a string, a JSON "
                f"array of strings or a list of strings, got {type(args).__name__}."
            )
        for index, arg in enumerate(args):
            if not isinstance(arg, str):
                raise ValueError(
                    f"'args' in extra for connection {self.mcp_conn_id!r} must contain only strings, "
                    f"got {type(arg).__name__} at index {index}."
                )
        return args

    def test_connection(self) -> tuple[bool, str]:
        """
        Test connection by verifying configuration is valid.

        Validates that the connection has the required fields for the
        configured transport type. Does NOT connect to the MCP server: for
        ``stdio`` that would run the connection's command on the API server.
        """
        try:
            self.get_conn()
            return True, "MCP server configuration is valid."
        except Exception as e:
            return False, str(e)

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
from unittest.mock import MagicMock, create_autospec, patch

import pytest
from pydantic_ai import RunContext
from pydantic_ai.mcp import MCPToolset as PydanticAIMCPToolset
from pydantic_ai.toolsets.abstract import ToolsetTool

from airflow.providers.common.ai.exceptions import MCPToolsetNotSupportedError
from airflow.providers.common.ai.toolsets.mcp import MCPToolset

_HOOK_PATH = "airflow.providers.common.ai.hooks.mcp.MCPHook"


class TestMCPToolsetInit:
    def test_id_includes_conn_id(self):
        ts = MCPToolset("my_mcp_server")
        assert ts.id == "mcp-my_mcp_server"

    def test_stores_tool_prefix(self):
        ts = MCPToolset("my_mcp_server", tool_prefix="weather")
        assert ts._tool_prefix == "weather"

    def test_tool_prefix_defaults_to_empty_string(self):
        assert MCPToolset("my_mcp_server")._tool_prefix == ""

    @pytest.mark.parametrize("tool_prefix", ["my-prefix", "a b", "1abc"])
    def test_rejects_tool_prefix_that_is_not_an_identifier(self, tool_prefix):
        with pytest.raises(ValueError, match="tool_prefix must be a valid Python identifier"):
            MCPToolset("my_mcp_server", tool_prefix=tool_prefix)

    @pytest.mark.parametrize("tool_prefix", ["", None, "weather", "weather_"])
    def test_accepts_empty_none_or_identifier_tool_prefix(self, tool_prefix):
        ts = MCPToolset("my_mcp_server", tool_prefix=tool_prefix)
        assert ts._tool_prefix == tool_prefix


class TestMCPToolsetGetServer:
    @patch(_HOOK_PATH, autospec=True)
    def test_delegates_to_hook(self, mock_hook_cls):
        mock_server = create_autospec(PydanticAIMCPToolset, instance=True)
        mock_hook_cls.return_value.get_conn.return_value = mock_server

        ts = MCPToolset("mcp_conn")
        server = ts._get_server()

        mock_hook_cls.assert_called_once_with(
            mcp_conn_id="mcp_conn", tool_prefix="", token_provider=None, env_provider=None, max_retries=None
        )
        mock_hook_cls.return_value.get_conn.assert_called_once()
        assert server is mock_server

    @patch(_HOOK_PATH, autospec=True)
    def test_passes_tool_prefix_to_hook(self, mock_hook_cls):
        ts = MCPToolset("mcp_conn", tool_prefix="weather")
        ts._get_server()

        mock_hook_cls.assert_called_once_with(
            mcp_conn_id="mcp_conn",
            tool_prefix="weather",
            token_provider=None,
            env_provider=None,
            max_retries=None,
        )

    @patch(_HOOK_PATH, autospec=True)
    def test_passes_token_provider_to_hook(self, mock_hook_cls):
        def provider() -> str:
            return "minted"

        ts = MCPToolset("mcp_conn", token_provider=provider)
        ts._get_server()

        mock_hook_cls.assert_called_once_with(
            mcp_conn_id="mcp_conn",
            tool_prefix="",
            token_provider=provider,
            env_provider=None,
            max_retries=None,
        )

    @patch(_HOOK_PATH, autospec=True)
    def test_passes_env_provider_to_hook(self, mock_hook_cls):
        def env_provider() -> dict[str, str]:
            return {"SPLUNK_API_KEY": "minted"}

        ts = MCPToolset("mcp_conn", env_provider=env_provider)
        ts._get_server()

        mock_hook_cls.assert_called_once_with(
            mcp_conn_id="mcp_conn",
            tool_prefix="",
            token_provider=None,
            env_provider=env_provider,
            max_retries=None,
        )

    @pytest.mark.parametrize("max_retries", [0, 5])
    @patch(_HOOK_PATH, autospec=True)
    def test_passes_max_retries_to_hook(self, mock_hook_cls, max_retries):
        MCPToolset("mcp_conn", max_retries=max_retries)._get_server()

        assert mock_hook_cls.call_args.kwargs["max_retries"] == max_retries

    def test_rejects_negative_max_retries(self):
        with pytest.raises(ValueError, match="max_retries"):
            MCPToolset("mcp_conn", max_retries=-1)

    @patch(_HOOK_PATH, autospec=True)
    def test_caches_server(self, mock_hook_cls):
        mock_server = create_autospec(PydanticAIMCPToolset, instance=True)
        mock_hook_cls.return_value.get_conn.return_value = mock_server

        ts = MCPToolset("mcp_conn")
        first = ts._get_server()
        second = ts._get_server()

        assert first is second
        # Hook is only constructed once
        mock_hook_cls.assert_called_once()


class TestMCPToolsetDelegation:
    @patch(_HOOK_PATH, autospec=True)
    def test_get_tools_delegates(self, mock_hook_cls):
        mock_server = create_autospec(PydanticAIMCPToolset, instance=True)
        expected_tools = {"tool1": MagicMock(spec=ToolsetTool)}
        mock_server.get_tools.return_value = expected_tools
        mock_hook_cls.return_value.get_conn.return_value = mock_server

        ts = MCPToolset("mcp_conn")
        ctx = MagicMock(spec=RunContext)
        result = asyncio.run(ts.get_tools(ctx))

        assert result is expected_tools
        mock_server.get_tools.assert_awaited_once_with(ctx)

    @patch(_HOOK_PATH, autospec=True)
    def test_call_tool_delegates(self, mock_hook_cls):
        mock_server = create_autospec(PydanticAIMCPToolset, instance=True)
        mock_server.call_tool.return_value = "tool result"
        mock_hook_cls.return_value.get_conn.return_value = mock_server

        ts = MCPToolset("mcp_conn")
        ctx = MagicMock(spec=RunContext)
        tool = MagicMock(spec=ToolsetTool)
        result = asyncio.run(ts.call_tool("my_tool", {"arg": "value"}, ctx, tool))

        assert result == "tool result"
        mock_server.call_tool.assert_awaited_once_with("my_tool", {"arg": "value"}, ctx, tool)


class TestMCPToolsetOutsidePydanticAI:
    def test_points_other_frameworks_to_their_own_mcp_client(self):
        with pytest.raises(MCPToolsetNotSupportedError) as exc_info:
            MCPToolset(mcp_conn_id="mcp_default").airflow_tools()

        assert str(exc_info.value) == (
            "MCPToolset works in Pydantic AI agents and through the LangChain bridge, not through "
            "AirflowTools. Connect your framework's own MCP client to the server instead."
        )

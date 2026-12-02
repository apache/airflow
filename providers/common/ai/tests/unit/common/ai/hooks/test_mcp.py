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

import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from fastmcp.client.client import CallToolResult

from airflow.models.connection import Connection
from airflow.providers.common.ai.exceptions import MCPToolCallError
from airflow.providers.common.ai.hooks.mcp import MCPHook
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

# The hook imports these lazily inside get_conn(), so we patch them at their
# source modules rather than on the hook module. MCPToolset is the unified
# pydantic-ai entrypoint; the three transports come from FastMCP.
_MCP_TOOLSET = "pydantic_ai.mcp.MCPToolset"
_HTTP_TRANSPORT = "fastmcp.client.transports.StreamableHttpTransport"
_SSE_TRANSPORT = "fastmcp.client.transports.SSETransport"
_STDIO_TRANSPORT = "fastmcp.client.transports.StdioTransport"
_STDIO_SERVER = Path(__file__).parents[1] / "mcp_stdio_server.py"


class TestMCPHookInit:
    def test_default_conn_id(self):
        hook = MCPHook()
        assert hook.mcp_conn_id == "mcp_default"

    def test_custom_conn_id(self):
        hook = MCPHook(mcp_conn_id="my_mcp")
        assert hook.mcp_conn_id == "my_mcp"

    def test_tool_prefix_defaults_to_empty_string(self):
        assert MCPHook(mcp_conn_id="my_mcp").tool_prefix == ""

    def test_tool_prefix(self):
        hook = MCPHook(mcp_conn_id="my_mcp", tool_prefix="weather")
        assert hook.tool_prefix == "weather"


class TestMCPHookGetConn:
    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_transport(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/mcp",
        )
        with patch.object(hook, "get_connection", return_value=conn):
            result = hook.get_conn()

        mock_transport_cls.assert_called_once_with("http://localhost:3001/mcp", headers=None)
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value)
        assert result is mock_toolset_cls.return_value

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_is_default_transport(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/mcp",
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with("http://localhost:3001/mcp", headers=None)
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value)

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_with_auth_token(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/mcp",
            password="my-secret-token",
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            "http://localhost:3001/mcp",
            headers={"Authorization": "Bearer my-secret-token"},
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_empty_tool_prefix_does_not_wrap(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/mcp",
        )
        with patch.object(hook, "get_connection", return_value=conn):
            result = hook.get_conn()

        mock_toolset_cls.return_value.prefixed.assert_not_called()
        assert result is mock_toolset_cls.return_value

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_passes_tool_prefix(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn", tool_prefix="weather")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/mcp",
        )
        with patch.object(hook, "get_connection", return_value=conn):
            result = hook.get_conn()

        # tool_prefix is applied by wrapping the toolset, not via a constructor arg.
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value)
        mock_toolset_cls.return_value.prefixed.assert_called_once_with("weather")
        assert result is mock_toolset_cls.return_value.prefixed.return_value

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_SSE_TRANSPORT, autospec=True)
    def test_sse_transport(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/sse",
            extra=json.dumps({"transport": "sse"}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            result = hook.get_conn()

        mock_transport_cls.assert_called_once_with("http://localhost:3001/sse", headers=None)
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value)
        assert result is mock_toolset_cls.return_value

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_stdio_transport(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": ["mcp-run-python"]}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            result = hook.get_conn()

        mock_transport_cls.assert_called_once_with(command="uvx", args=["mcp-run-python"], env=None)
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value, init_timeout=10)
        assert result is mock_toolset_cls.return_value

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_stdio_custom_timeout(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {"transport": "stdio", "command": "python", "args": ["-m", "server"], "timeout": 30}
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(command="python", args=["-m", "server"], env=None)
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value, init_timeout=30)

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_args_string_converted_to_list(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": "mcp-run-python"}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(command="uvx", args=["mcp-run-python"], env=None)

    @pytest.mark.parametrize(
        ("raw_args", "expected_args"),
        [
            (None, []),
            ('["mcp-run-python"]', ["mcp-run-python"]),
            ('  ["-m", "server"]', ["-m", "server"]),
        ],
        ids=["null", "json_array_string", "json_array_string_leading_space"],
    )
    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_args_from_connection_form_shapes(
        self, mock_transport_cls, mock_toolset_cls, raw_args, expected_args
    ):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": raw_args}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(command="uvx", args=expected_args, env=None)

    def test_http_without_host_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(conn_id="test_conn", conn_type="mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="requires a host URL"):
                hook.get_conn()

    def test_sse_without_host_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "sse"}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="requires a host URL"):
                hook.get_conn()

    def test_stdio_without_command_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio"}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="requires 'command'"):
                hook.get_conn()

    def test_missing_mcp_dependency_raises_optional_feature_exception(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        with patch.dict(sys.modules, {"fastmcp.client.transports": None}):
            with pytest.raises(AirflowOptionalProviderFeatureException, match="pydantic-ai-slim"):
                hook.get_conn()

    @pytest.mark.parametrize(
        "bad_args",
        [{"a": 1}, ["-m", 1], 5, '["-m", 1]', '["-m"', '["-m"] trailing'],
        ids=["dict", "non_string_item", "int", "json_non_string_item", "malformed_json", "trailing_text"],
    )
    def test_stdio_invalid_args_raises(self, bad_args):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": bad_args}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="'args' in extra"):
                hook.get_conn()

    @pytest.mark.parametrize(
        "bad_args",
        [["--header", "Authorization: Bearer s3cr3t", 1], '["--header", "Bearer s3cr3t", 1]'],
        ids=["list", "json_string"],
    )
    def test_stdio_non_string_arg_error_reports_type_and_index_not_values(self, bad_args):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": bad_args}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match=r"int at index 2") as exc_info:
                hook.get_conn()
        assert "s3cr3t" not in str(exc_info.value)

    def test_stdio_non_list_args_error_does_not_echo_value(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": {"token": "s3cr3t"}}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="got dict") as exc_info:
                hook.get_conn()
        assert "s3cr3t" not in str(exc_info.value)

    def test_stdio_invalid_json_args_error_does_not_echo_value(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": '["Bearer s3cr3t"'}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="looks like a JSON array") as exc_info:
                hook.get_conn()
        assert "s3cr3t" not in str(exc_info.value)

    @pytest.mark.parametrize(
        "bad_timeout",
        ["30", -5, -0.5, float("nan"), float("inf"), True, [10]],
        ids=["str", "neg", "neg_float", "nan", "inf", "bool", "list"],
    )
    def test_stdio_invalid_timeout_raises(self, bad_timeout):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": [], "timeout": bad_timeout}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="'timeout' in extra"):
                hook.get_conn()

    @pytest.mark.parametrize(
        ("timeout", "expected_init_timeout"),
        [(2.5, 2.5), (0, 0), (0.0, 0.0), (None, 0)],
        ids=["float", "zero", "zero_float", "null_maps_to_zero"],
    )
    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_stdio_float_zero_and_null_timeout_accepted(
        self, mock_transport_cls, mock_toolset_cls, timeout, expected_init_timeout
    ):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": [], "timeout": timeout}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()
        mock_toolset_cls.assert_called_once_with(
            mock_transport_cls.return_value, init_timeout=expected_init_timeout
        )

    def test_unknown_transport_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "websocket"}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="Unknown transport"):
                hook.get_conn()

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_caches_server(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            first = hook.get_conn()
            second = hook.get_conn()

        assert first is second
        mock_toolset_cls.assert_called_once()


class TestMCPHookTestConnection:
    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_successful_config(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            success, message = hook.test_connection()

        assert success is True
        assert "valid" in message.lower()

    def test_failed_config(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(conn_id="test_conn", conn_type="mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            success, message = hook.test_connection()

        assert success is False
        assert "host URL" in message


class TestMCPHookUIFieldBehaviour:
    def test_hidden_fields(self):
        behaviour = MCPHook.get_ui_field_behaviour()
        assert "schema" in behaviour["hidden_fields"]
        assert "port" in behaviour["hidden_fields"]
        assert "login" in behaviour["hidden_fields"]

    def test_relabeling(self):
        behaviour = MCPHook.get_ui_field_behaviour()
        assert behaviour["relabeling"]["password"] == "Auth Token"


class TestMCPHookTokenProvider:
    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_uses_token_provider(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=lambda: "minted-jwt")
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            "http://localhost:3001/mcp",
            headers={"Authorization": "Bearer minted-jwt"},
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_token_provider_overrides_static_password(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=lambda: "fresh")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/mcp",
            password="static-pat",
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            "http://localhost:3001/mcp",
            headers={"Authorization": "Bearer fresh"},
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_token_provider_called_when_establishing_connection(self, mock_transport_cls, mock_toolset_cls):
        provider = MagicMock(return_value="tok")
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=provider)
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        provider.assert_called_once_with()

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_masks_minted_token(self, mock_transport_cls, mock_toolset_cls):
        """The minted token must be registered with secret masking, like conn.password."""
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=lambda: "minted-jwt")
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with (
            patch.object(hook, "get_connection", return_value=conn),
            patch("airflow.providers.common.ai.hooks.mcp.mask_secret", autospec=True) as mock_mask,
        ):
            hook.get_conn()

        mock_mask.assert_called_once_with("minted-jwt")

    @pytest.mark.parametrize("bad_token", ["", None], ids=["empty", "non_string"])
    def test_invalid_token_raises(self, bad_token):
        """A token_provider returning a non-string or empty value fails loud."""
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=lambda: bad_token)
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must return a non-empty string token"):
                hook.get_conn()

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_SSE_TRANSPORT, autospec=True)
    def test_sse_uses_token_provider(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=lambda: "minted")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            host="http://localhost:3001/sse",
            extra=json.dumps({"transport": "sse"}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            "http://localhost:3001/sse",
            headers={"Authorization": "Bearer minted"},
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_stdio_does_not_invoke_token_provider(self, mock_transport_cls, mock_toolset_cls):
        """stdio has no HTTP headers, so the token provider must not be called."""
        provider = MagicMock(return_value="tok")
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=provider)
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": ["mcp-run-python"]}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        provider.assert_not_called()
        mock_transport_cls.assert_called_once_with(command="uvx", args=["mcp-run-python"], env=None)
        mock_toolset_cls.assert_called_once_with(mock_transport_cls.return_value, init_timeout=10)


class TestMCPHookEnvProvider:
    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_stdio_uses_env_provider(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: {"SPLUNK_API_KEY": "minted"})
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "spacefarer-mcp", "args": []}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            command="spacefarer-mcp", args=[], env={"SPLUNK_API_KEY": "minted"}
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_static_extra_env_used_when_no_provider(self, mock_transport_cls, mock_toolset_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {
                    "transport": "stdio",
                    "command": "spacefarer-mcp",
                    "args": [],
                    "env": {"SPACEFARER_MCP_ALLOW_EXECUTION": "0"},
                }
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            command="spacefarer-mcp", args=[], env={"SPACEFARER_MCP_ALLOW_EXECUTION": "0"}
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_env_provider_merges_over_static_extra_env(self, mock_transport_cls, mock_toolset_cls):
        """env_provider keys win over Extra.env on conflicts; other static keys survive."""
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: {"SPLUNK_API_KEY": "fresh"})
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {
                    "transport": "stdio",
                    "command": "spacefarer-mcp",
                    "args": [],
                    "env": {"SPLUNK_API_KEY": "stale", "SPACEFARER_MCP_ALLOW_EXECUTION": "0"},
                }
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        mock_transport_cls.assert_called_once_with(
            command="spacefarer-mcp",
            args=[],
            env={"SPLUNK_API_KEY": "fresh", "SPACEFARER_MCP_ALLOW_EXECUTION": "0"},
        )

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_env_provider_called_when_establishing_connection(self, mock_transport_cls, mock_toolset_cls):
        provider = MagicMock(return_value={"SPLUNK_API_KEY": "minted"})
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=provider)
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "spacefarer-mcp", "args": []}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        provider.assert_called_once_with()

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_masks_provided_env_values(self, mock_transport_cls, mock_toolset_cls):
        """Minted env values must be registered with secret masking, like the minted token."""
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: {"SPLUNK_API_KEY": "minted"})
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "spacefarer-mcp", "args": []}),
        )
        with (
            patch.object(hook, "get_connection", return_value=conn),
            patch("airflow.providers.common.ai.hooks.mcp.mask_secret", autospec=True) as mock_mask,
        ):
            hook.get_conn()

        mock_mask.assert_called_once_with("minted")

    @pytest.mark.parametrize("bad_value", ["", None, 123], ids=["empty", "none", "non_string"])
    def test_invalid_env_provider_value_raises(self, bad_value):
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: {"SPLUNK_API_KEY": bad_value})
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "spacefarer-mcp", "args": []}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must have non-empty string values"):
                hook.get_conn()

    def test_invalid_env_provider_key_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: {1: "value"})
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "spacefarer-mcp", "args": []}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must have non-empty string keys"):
                hook.get_conn()

    def test_invalid_env_provider_return_type_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: "not-a-dict")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "spacefarer-mcp", "args": []}),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must return a dict\\[str, str\\]"):
                hook.get_conn()

    def test_invalid_extra_env_type_raises(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {"transport": "stdio", "command": "spacefarer-mcp", "args": [], "env": ["not", "a", "dict"]}
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must be an object of"):
                hook.get_conn()

    @pytest.mark.parametrize("falsy_bad_env", [[], 0, False, ""], ids=["list", "zero", "false", "str"])
    def test_falsy_invalid_extra_env_type_raises(self, falsy_bad_env):
        """A falsy-but-wrong-type ``env`` (``[]``, ``0``, ...) must not silently become ``{}``."""
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {
                    "transport": "stdio",
                    "command": "spacefarer-mcp",
                    "args": [],
                    "env": falsy_bad_env,
                }
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must be an object of"):
                hook.get_conn()

    def test_invalid_extra_env_value_raises(self):
        """A non-string value in the static Extra.env must fail with a clear message, not a bare
        TypeError deep inside subprocess.Popen when the transport actually spawns."""
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {
                    "transport": "stdio",
                    "command": "spacefarer-mcp",
                    "args": [],
                    "env": {"SPACEFARER_MCP_ALLOW_EXECUTION": 0},
                }
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            with pytest.raises(ValueError, match="must have non-empty string values"):
                hook.get_conn()

    @patch(_MCP_TOOLSET, autospec=True)
    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_does_not_invoke_env_provider(self, mock_transport_cls, mock_toolset_cls):
        """HTTP/SSE have no subprocess environment, so the env provider must not be called."""
        provider = MagicMock(return_value={"SPLUNK_API_KEY": "minted"})
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=provider)
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn):
            hook.get_conn()

        provider.assert_not_called()


class TestMCPHookGetClient:
    @patch(_STDIO_TRANSPORT, autospec=True)
    def test_stdio_client_stops_server_on_disconnect(self, mock_transport_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps({"transport": "stdio", "command": "uvx", "args": ["mcp-run-python"]}),
        )
        with (
            patch.object(hook, "get_connection", return_value=conn),
            patch("fastmcp.Client", autospec=True) as mock_client_cls,
        ):
            client = hook.get_client(timeout=7)

        mock_transport_cls.assert_called_once_with(
            command="uvx", args=["mcp-run-python"], env=None, keep_alive=False
        )
        mock_client_cls.assert_called_once_with(mock_transport_cls.return_value, timeout=7, init_timeout=10)
        assert client is mock_client_cls.return_value

    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_client_bounds_the_handshake_with_the_timeout(self, mock_transport_cls):
        hook = MCPHook(mcp_conn_id="test_conn")
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with (
            patch.object(hook, "get_connection", return_value=conn),
            patch("fastmcp.Client", autospec=True) as mock_client_cls,
        ):
            hook.get_client(timeout=12)

        mock_client_cls.assert_called_once_with(mock_transport_cls.return_value, timeout=12, init_timeout=12)

    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_http_client_ignores_tool_prefix(self, mock_transport_cls):
        hook = MCPHook(mcp_conn_id="test_conn", tool_prefix="weather")
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with (
            patch.object(hook, "get_connection", return_value=conn),
            patch("fastmcp.Client", autospec=True) as mock_client_cls,
        ):
            client = hook.get_client()

        mock_transport_cls.assert_called_once_with("http://localhost:3001/mcp", headers=None)
        mock_client_cls.assert_called_once_with(
            mock_transport_cls.return_value, timeout=None, init_timeout=None
        )
        assert client is mock_client_cls.return_value

    @patch(_HTTP_TRANSPORT, autospec=True)
    def test_mints_a_new_token_for_every_client(self, mock_transport_cls):
        tokens = iter(["first", "second"])
        hook = MCPHook(mcp_conn_id="test_conn", token_provider=lambda: next(tokens))
        conn = Connection(conn_id="test_conn", conn_type="mcp", host="http://localhost:3001/mcp")
        with patch.object(hook, "get_connection", return_value=conn), patch("fastmcp.Client", autospec=True):
            hook.get_client()
            hook.get_client()

        assert [c.kwargs["headers"] for c in mock_transport_cls.call_args_list] == [
            {"Authorization": "Bearer first"},
            {"Authorization": "Bearer second"},
        ]


class TestMCPHookCallTool:
    @pytest.fixture
    def stdio_hook(self):
        pytest.importorskip("mcp.server.mcpserver")
        hook = MCPHook(mcp_conn_id="test_conn", env_provider=lambda: {"MINTED": "from-provider"})
        conn = Connection(
            conn_id="test_conn",
            conn_type="mcp",
            extra=json.dumps(
                {"transport": "stdio", "command": sys.executable, "args": ["-I", str(_STDIO_SERVER)]}
            ),
        )
        with patch.object(hook, "get_connection", return_value=conn):
            yield hook

    def test_returns_the_result_from_a_real_stdio_server(self, stdio_hook):
        result = stdio_hook.call_tool("add", {"a": 2, "b": 3}, timeout=30)

        assert result.is_error is False
        assert result.structured_content == {"result": 5}

    def test_passes_env_provider_values_to_the_server(self, stdio_hook):
        result = stdio_hook.call_tool("read_env", {"name": "MINTED"}, timeout=30)

        assert result.structured_content == {"result": "from-provider"}

    def test_raises_when_the_tool_reports_an_error(self, stdio_hook):
        with pytest.raises(
            MCPToolCallError, match=r"MCP tool 'fail' on connection 'test_conn' returned an error"
        ):
            stdio_hook.call_tool("fail", timeout=30)

    def test_error_without_text_says_so(self):
        hook = MCPHook(mcp_conn_id="test_conn")
        result = CallToolResult(content=[], structured_content=None, meta=None, is_error=True)
        with (
            patch.object(hook, "get_client"),
            patch("airflow.providers.common.ai.hooks.mcp.run_coroutine_sync", return_value=result),
        ):
            with pytest.raises(MCPToolCallError, match=r"\(no message\)"):
                hook.call_tool("fail")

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
from unittest.mock import ANY, patch

import pytest

pytest.importorskip("fastmcp")

from fastmcp.client.client import CallToolResult
from mcp.types import ImageContent, TextContent

from airflow.models.connection import Connection
from airflow.providers.common.ai.exceptions import MCPToolCallError
from airflow.providers.common.ai.hooks.mcp import MCPHook
from airflow.providers.common.ai.operators.mcp import MCPToolOperator, _build_xcom_value

_STDIO_SERVER = Path(__file__).parents[1] / "mcp_stdio_server.py"


def _result(*content, structured=None):
    return CallToolResult(
        content=list(content), structured_content=structured, meta=None, data=None, is_error=False
    )


class TestBuildXcomValue:
    def test_prefers_structured_content(self):
        result = _result(TextContent(type="text", text='{"id": "LIN-1"}'), structured={"id": "LIN-1"})

        assert _build_xcom_value(result) == {"id": "LIN-1"}

    def test_joins_text_blocks_without_structured_content(self):
        result = _result(TextContent(type="text", text="first"), TextContent(type="text", text="second"))

        assert _build_xcom_value(result) == "first\nsecond"

    def test_empty_content_is_an_empty_string(self):
        assert _build_xcom_value(_result()) == ""

    def test_keeps_every_block_when_one_is_not_text(self):
        result = _result(
            TextContent(type="text", text="chart"),
            ImageContent(type="image", data="aGk=", mimeType="image/png"),
        )

        assert _build_xcom_value(result) == [
            {"type": "text", "text": "chart"},
            {"type": "image", "data": "aGk=", "mimeType": "image/png"},
        ]


class TestMCPToolOperator:
    def test_template_fields_render(self):
        op = MCPToolOperator(
            task_id="t",
            mcp_conn_id="{{ params.conn }}",
            tool_name="{{ params.tool }}",
            arguments={"title": "{{ ds }} failed"},
        )

        op.render_template_fields(
            context={"ds": "2026-12-02", "params": {"conn": "tracker_mcp", "tool": "create_issue"}}
        )

        assert op.mcp_conn_id == "tracker_mcp"
        assert op.tool_name == "create_issue"
        assert op.arguments == {"title": "2026-12-02 failed"}

    def test_hook_gets_the_credential_providers(self):
        def token_provider() -> str:
            return "token"

        def env_provider() -> dict[str, str]:
            return {"KEY": "value"}

        op = MCPToolOperator(
            task_id="t",
            mcp_conn_id="linear_mcp",
            tool_name="create_issue",
            token_provider=token_provider,
            env_provider=env_provider,
        )

        assert isinstance(op.hook, MCPHook)
        assert op.hook.mcp_conn_id == "linear_mcp"
        assert op.hook.token_provider is token_provider
        assert op.hook.env_provider is env_provider
        assert op.hook.tool_prefix == ""

    def test_execute_calls_the_tool_once_and_returns_the_default_value(self):
        op = MCPToolOperator(task_id="t", tool_name="add", arguments={"a": 1, "b": 2}, timeout=9)
        with patch.object(
            MCPHook, "call_tool", return_value=_result(structured={"result": 3}), autospec=True
        ) as call:
            assert op.execute(context={}) == {"result": 3}

        call.assert_called_once_with(ANY, "add", {"a": 1, "b": 2}, timeout=9)

    def test_response_filter_gets_the_raw_result_and_named_context(self):
        result = _result(structured={"id": "LIN-1"})
        seen = {}

        def response_filter(res, ds):
            seen["result"], seen["ds"] = res, ds
            return res.structured_content["id"]

        op = MCPToolOperator(task_id="t", tool_name="create_issue", response_filter=response_filter)
        with patch.object(MCPHook, "call_tool", return_value=result, autospec=True):
            assert op.execute(context={"ds": "2026-12-02", "run_id": "r"}) == "LIN-1"

        assert seen == {"result": result, "ds": "2026-12-02"}

    def test_log_response_logs_the_default_value(self):
        op = MCPToolOperator(task_id="t", tool_name="echo", log_response=True)
        with (
            patch.object(
                MCPHook, "call_tool", return_value=_result(TextContent(type="text", text="hi")), autospec=True
            ),
            patch.object(op.log, "info", autospec=True) as log_info,
        ):
            op.execute(context={})

        log_info.assert_any_call("MCP tool %r returned: %s", "echo", "hi")

    def test_log_response_logs_the_filtered_value(self):
        op = MCPToolOperator(
            task_id="t", tool_name="echo", log_response=True, response_filter=lambda result: "filtered"
        )
        with (
            patch.object(
                MCPHook, "call_tool", return_value=_result(TextContent(type="text", text="hi")), autospec=True
            ),
            patch.object(op.log, "info", autospec=True) as log_info,
        ):
            assert op.execute(context={}) == "filtered"

        log_info.assert_any_call("MCP tool %r returned: %s", "echo", "filtered")

    def test_does_not_log_the_response_by_default(self):
        op = MCPToolOperator(task_id="t", tool_name="echo")
        with (
            patch.object(
                MCPHook, "call_tool", return_value=_result(TextContent(type="text", text="hi")), autospec=True
            ),
            patch.object(op.log, "info", autospec=True) as log_info,
        ):
            op.execute(context={})

        assert all("returned" not in call.args[0] for call in log_info.call_args_list)

    def test_runs_against_a_real_stdio_server(self):
        pytest.importorskip("mcp.server.mcpserver")
        conn = Connection(
            conn_id="test_mcp",
            conn_type="mcp",
            extra=json.dumps(
                {
                    "transport": "stdio",
                    "command": sys.executable,
                    "args": ["-I", str(_STDIO_SERVER)],
                    "timeout": 60,
                }
            ),
        )
        add = MCPToolOperator(
            task_id="add", mcp_conn_id="test_mcp", tool_name="add", arguments={"a": 4, "b": 5}, timeout=30
        )
        fail = MCPToolOperator(task_id="fail", mcp_conn_id="test_mcp", tool_name="fail", timeout=30)
        with patch(
            "airflow.providers.common.compat.sdk.BaseHook.get_connection", return_value=conn, autospec=True
        ):
            assert add.execute(context={}) == {"result": 9}
            with pytest.raises(MCPToolCallError, match="returned an error"):
                fail.execute(context={})

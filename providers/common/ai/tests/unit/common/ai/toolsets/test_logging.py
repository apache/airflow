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
import logging
import re
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import BaseModel
from pydantic_ai import Agent, RunContext
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import (
    ApprovalRequired,
    CallDeferred,
    ModelRetry,
    SkipToolExecution,
    SkipToolValidation,
    ToolFailed,
)
from pydantic_ai.messages import ModelResponse, RetryPromptPart, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.toolsets import FunctionToolset, PrefixedToolset
from pydantic_ai.toolsets.abstract import AbstractToolset, ToolsetTool

from airflow.providers.common.ai.toolsets.logging import ToolLoggingCapability, _LoggingToolset


@pytest.fixture
def wrapped_toolset():
    ts = AsyncMock()
    ts.id = "test-toolset"
    ts.get_tools = AsyncMock(return_value={"tool_a": MagicMock()})
    return ts


@pytest.fixture
def logger():
    return logging.getLogger("test.logging_toolset")


@pytest.fixture
def logging_toolset(wrapped_toolset, logger):
    return _LoggingToolset(wrapped=wrapped_toolset, logger=logger)


class TestLoggingToolset:
    @pytest.mark.asyncio
    async def test_logs_tool_call_name(self, logging_toolset, wrapped_toolset, logger, caplog):
        wrapped_toolset.call_tool = AsyncMock(return_value="result")
        ctx = MagicMock()
        tool = MagicMock()

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            await logging_toolset.call_tool("list_tables", {"schema": "public"}, ctx, tool)

        assert any("::group::Tool call: list_tables" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_log_args_false_keeps_args_at_debug(self, wrapped_toolset, logger, caplog):
        wrapped_toolset.call_tool = AsyncMock(return_value="result")
        toolset = _LoggingToolset(wrapped=wrapped_toolset, logger=logger, log_args=False)

        with caplog.at_level(logging.DEBUG, logger="test.logging_toolset"):
            await toolset.call_tool(
                "list_tables", {"schema": "public"}, MagicMock(spec=RunContext), MagicMock(spec=ToolsetTool)
            )

        assert [r.levelno for r in caplog.records if r.message == 'Tool args: {"schema": "public"}'] == [
            logging.DEBUG
        ]

    @pytest.mark.asyncio
    async def test_a_result_that_cannot_be_rendered_does_not_fail_the_call(
        self, wrapped_toolset, logger, caplog
    ):
        result = Unrenderable()
        wrapped_toolset.call_tool = AsyncMock(spec=AbstractToolset.call_tool, return_value=result)
        toolset = _LoggingToolset(wrapped=wrapped_toolset, logger=logger, log_results=True)

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            returned = await toolset.call_tool(
                "make_handle", {"handle": result}, MagicMock(spec=RunContext), MagicMock(spec=ToolsetTool)
            )

        assert returned is result
        messages = [r.message for r in caplog.records]
        assert messages[1] == "Tool args: (could not be rendered)"
        assert re.fullmatch(
            r"Tool make_handle returned in \d+\.\d\ds \(result could not be rendered\)", messages[2]
        )
        assert not any(r.levelno >= logging.ERROR for r in caplog.records)

    @pytest.mark.asyncio
    async def test_logs_timing(self, logging_toolset, wrapped_toolset, logger, caplog):
        wrapped_toolset.call_tool = AsyncMock(return_value="ok")
        ctx = MagicMock()
        tool = MagicMock()

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            await logging_toolset.call_tool("query", {}, ctx, tool)

        assert any("Tool query returned in" in r.message for r in caplog.records)
        assert any("::endgroup::" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_logs_error_on_exception(self, logging_toolset, wrapped_toolset, logger, caplog):
        wrapped_toolset.call_tool = AsyncMock(side_effect=RuntimeError("boom"))
        ctx = MagicMock()
        tool = MagicMock()

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            with pytest.raises(RuntimeError, match="boom"):
                await logging_toolset.call_tool("bad_tool", {}, ctx, tool)

        end_group_index = next(
            i for i, record in enumerate(caplog.records) if record.message == "::endgroup::"
        )
        failure_index = next(
            i for i, record in enumerate(caplog.records) if "Tool bad_tool failed after" in record.message
        )
        assert end_group_index < failure_index
        assert caplog.records[failure_index].levelno == logging.ERROR

    @pytest.mark.asyncio
    async def test_closes_group_when_call_is_cancelled(
        self, logging_toolset, wrapped_toolset, logger, caplog
    ):
        wrapped_toolset.call_tool = AsyncMock(side_effect=asyncio.CancelledError())

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            with pytest.raises(asyncio.CancelledError):
                await logging_toolset.call_tool("slow_tool", {}, MagicMock(), MagicMock())

        assert caplog.records[-1].message == "::endgroup::"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "signal",
        [
            ModelRetry("retry"),
            ToolFailed("failed"),
            CallDeferred(),
            SkipToolExecution("result"),
        ],
        ids=lambda signal: type(signal).__name__,
    )
    async def test_logs_control_flow_at_info(self, logging_toolset, wrapped_toolset, logger, caplog, signal):
        wrapped_toolset.call_tool = AsyncMock(side_effect=signal)

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            with pytest.raises(type(signal)):
                await logging_toolset.call_tool("retrying_tool", {}, MagicMock(), MagicMock())

        assert any(
            record.message.startswith(f"Tool retrying_tool requested {type(signal).__name__} after")
            and record.levelno == logging.INFO
            for record in caplog.records
        )
        assert not any(record.levelno >= logging.ERROR for record in caplog.records)
        assert caplog.records[-1].message == "::endgroup::"

    @pytest.mark.asyncio
    async def test_logs_control_flow_reason(self, logging_toolset, wrapped_toolset, logger, caplog):
        wrapped_toolset.call_tool = AsyncMock(side_effect=ModelRetry("column X not found"))

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            with pytest.raises(ModelRetry, match="column X not found"):
                await logging_toolset.call_tool("retrying_tool", {}, MagicMock(), MagicMock())

        assert any("column X not found" in record.message for record in caplog.records)

    @pytest.mark.asyncio
    async def test_skip_tool_validation_is_logged_as_error(
        self, logging_toolset, wrapped_toolset, logger, caplog
    ):
        signal = SkipToolValidation({"value": 1})
        wrapped_toolset.call_tool = AsyncMock(side_effect=signal)

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            with pytest.raises(SkipToolValidation):
                await logging_toolset.call_tool("invalid_tool", {"value": 1}, MagicMock(), MagicMock())

        assert any(
            record.message.startswith("Tool invalid_tool failed after") and record.levelno == logging.ERROR
            for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_a_call_waiting_for_approval_is_not_logged_as_a_failure(
        self, logging_toolset, wrapped_toolset, caplog
    ):
        wrapped_toolset.call_tool = AsyncMock(spec=AbstractToolset.call_tool, side_effect=ApprovalRequired())

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            with pytest.raises(ApprovalRequired):
                await logging_toolset.call_tool(
                    "refund", {}, MagicMock(spec=RunContext), MagicMock(spec=ToolsetTool)
                )

        assert any("Tool refund is waiting to be approved" in r.message for r in caplog.records)
        assert not any(r.levelno >= logging.ERROR for r in caplog.records)

    @pytest.mark.asyncio
    async def test_delegates_get_tools(self, logging_toolset, wrapped_toolset):
        ctx = MagicMock()
        tools = await logging_toolset.get_tools(ctx)

        assert tools == {"tool_a": wrapped_toolset.get_tools.return_value["tool_a"]}
        wrapped_toolset.get_tools.assert_awaited_once_with(ctx)

    @pytest.mark.asyncio
    async def test_empty_args_not_logged(self, logging_toolset, wrapped_toolset, caplog):
        wrapped_toolset.call_tool = AsyncMock(return_value="ok")
        ctx = MagicMock()
        tool = MagicMock()

        with caplog.at_level(logging.DEBUG, logger="test.logging_toolset"):
            await logging_toolset.call_tool("list_tables", {}, ctx, tool)

        assert not any("Tool args:" in r.message for r in caplog.records)


class Row(BaseModel):
    id: int
    name: str


class Unrenderable:
    def __str__(self) -> str:
        raise RuntimeError("no text")


def _run_tool_call(tool, tool_args: dict[str, Any], capability: ToolLoggingCapability) -> None:
    """Run an agent whose model calls ``tool`` once with ``tool_args`` and then finishes."""

    def model_fn(messages, info):
        if any(
            isinstance(part, (ToolReturnPart, RetryPromptPart))
            for message in messages
            for part in message.parts
        ):
            return ModelResponse(parts=[TextPart(content="done")])
        return ModelResponse(
            parts=[ToolCallPart(tool_name=tool.__name__, args=tool_args, tool_call_id="call-1")]
        )

    Agent(FunctionModel(model_fn), tools=[tool], capabilities=[capability]).run_sync("go")


def _get_info_messages(caplog) -> list[str]:
    return [
        r.message for r in caplog.records if r.levelno == logging.INFO and r.name == "test.logging_toolset"
    ]


class TestToolCallContent:
    """What one tool call writes about its arguments and its result, through a real agent run."""

    def test_default_logs_args_and_the_size_of_the_result_only(self, logger, caplog):
        def run_command(command: str) -> str:
            return "customers.csv\norders.csv"

        with caplog.at_level(logging.DEBUG, logger="test.logging_toolset"):
            _run_tool_call(run_command, {"command": "ls /data"}, ToolLoggingCapability(logger=logger))

        messages = _get_info_messages(caplog)
        assert messages[:2] == ["::group::Tool call: run_command", 'Tool args: {"command": "ls /data"}']
        assert re.fullmatch(r"Tool run_command returned in \d+\.\d\ds \(24 characters\)", messages[2])
        assert messages[3] == "::endgroup::"
        assert not any("customers.csv" in message for message in messages)
        assert (logging.DEBUG, "Tool result: customers.csv\norders.csv") in [
            (r.levelno, r.message) for r in caplog.records
        ]

    def test_log_results_logs_the_result_inside_the_group(self, logger, caplog):
        def run_command(command: str) -> str:
            return "customers.csv\norders.csv"

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            _run_tool_call(
                run_command, {"command": "ls /data"}, ToolLoggingCapability(logger=logger, log_results=True)
            )

        messages = _get_info_messages(caplog)
        assert messages[2] == "Tool result: customers.csv\norders.csv"
        assert messages[3].startswith("Tool run_command returned in ")
        assert messages[4] == "::endgroup::"

    def test_a_structured_result_is_logged_as_json(self, logger, caplog):
        def count_rows(table: str) -> dict[str, Any]:
            return {"table": table, "rows": 3}

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            _run_tool_call(
                count_rows, {"table": "orders"}, ToolLoggingCapability(logger=logger, log_results=True)
            )

        messages = _get_info_messages(caplog)
        assert 'Tool result: {"table": "orders", "rows": 3}' in messages
        assert any(message.endswith("(30 characters)") for message in messages)

    @pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG], ids=["info", "debug"])
    def test_the_size_is_the_same_whether_or_not_the_result_is_logged(self, logger, caplog, level):
        def get_row(id: int) -> Row:
            return Row(id=id, name="x")

        with caplog.at_level(level, logger="test.logging_toolset"):
            _run_tool_call(get_row, {"id": 1}, ToolLoggingCapability(logger=logger))

        assert any(message.endswith("(22 characters)") for message in _get_info_messages(caplog))

    def test_long_args_and_results_keep_their_start_and_end(self, logger, caplog):
        def write_file(path: str, content: str) -> str:
            return "r" * 30 + "END"

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            _run_tool_call(
                write_file,
                {"path": "/tmp/a.txt", "content": "c" * 100},
                ToolLoggingCapability(logger=logger, log_results=True, max_chars=20),
            )

        messages = _get_info_messages(caplog)
        assert messages[1] == 'Tool args: {"path": " [... 117 characters omitted ...] cccccccc"}'
        assert messages[2] == "Tool result: rrrrrrrrrr [... 13 characters omitted ...] rrrrrrrEND"
        assert messages[3].endswith("(33 characters)")

    def test_an_error_for_the_model_keeps_its_end(self, logger, caplog):
        def run_query(sql: str) -> str:
            raise ModelRetry("x" * 50 + ' column "nme" does not exist')

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            _run_tool_call(
                run_query, {"sql": "SELECT nme FROM t"}, ToolLoggingCapability(logger=logger, max_chars=28)
            )

        reason = next(
            m for m in _get_info_messages(caplog) if m.startswith("Tool run_query requested ModelRetry")
        )
        assert reason.endswith(': [... 50 earlier characters omitted ...]  column "nme" does not exist')

    @pytest.mark.enable_redact
    def test_values_under_credential_keys_are_hidden(self, logger, caplog):
        def call_api(url: str, api_key: str, headers: dict[str, str]) -> dict[str, str]:
            return {"status": "ok", "token": "tok-issued-1"}

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            _run_tool_call(
                call_api,
                {
                    "url": "https://crm.example.com",
                    "api_key": "sk-live-1",
                    "headers": {"Authorization": "Bearer x"},
                },
                ToolLoggingCapability(logger=logger, log_results=True),
            )

        messages = _get_info_messages(caplog)
        assert messages[1] == (
            'Tool args: {"url": "https://crm.example.com", "api_key": "***", "headers": {"Authorization": "***"}}'
        )
        assert messages[2] == 'Tool result: {"status": "ok", "token": "***"}'

    @pytest.mark.enable_redact
    def test_registered_secrets_are_masked_before_the_cut(self, logger, caplog, registered_secret):
        def run_command(command: str) -> str:
            return f"PGPASSWORD={registered_secret}"

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            _run_tool_call(
                run_command,
                {"command": f"psql postgresql://app:{registered_secret}@db/app"},
                ToolLoggingCapability(logger=logger, log_results=True, max_chars=44),
            )

        messages = _get_info_messages(caplog)
        # Cut first, the kept end would start inside the password and no longer match it.
        assert messages[1] == (
            'Tool args: {"command": "psql post [... 3 characters omitted ...] sql://app:***@db/app"}'
        )
        assert messages[2] == "Tool result: PGPASSWORD=***"
        assert not any(registered_secret[-4:] in message for message in messages)


class TestToolLoggingCapability:
    def test_wraps_assembled_toolset(self, logger):
        toolset = FunctionToolset()

        wrapped = ToolLoggingCapability(
            logger=logger, log_args=False, log_results=True, max_chars=100
        ).get_wrapper_toolset(toolset)

        assert isinstance(wrapped, _LoggingToolset)
        assert wrapped.wrapped is toolset
        assert wrapped.logger is logger
        assert (wrapped.log_args, wrapped.log_results, wrapped.max_chars) == (False, True, 100)

    def test_ordering_keeps_logging_inside_other_capability_wrappers(self, logger, caplog):
        class PrefixingCapability(AbstractCapability[Any]):
            def get_wrapper_toolset(self, toolset):
                return PrefixedToolset(toolset, prefix="outer")

        def my_tool() -> str:
            return "tool-result"

        def model_fn(messages, info):
            if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
                return ModelResponse(parts=[TextPart(content="done")])
            return ModelResponse(
                parts=[ToolCallPart(tool_name="outer_my_tool", args={}, tool_call_id="call-1")]
            )

        agent = Agent(
            FunctionModel(model_fn),
            tools=[my_tool],
            capabilities=[PrefixingCapability(), ToolLoggingCapability(logger=logger)],
        )

        with caplog.at_level(logging.INFO, logger="test.logging_toolset"):
            result = agent.run_sync("run the tool")

        assert result.output == "done"
        assert any(record.message == "::group::Tool call: my_tool" for record in caplog.records)
        assert not any(record.message == "::group::Tool call: outer_my_tool" for record in caplog.records)

    def test_is_not_serializable(self):
        assert ToolLoggingCapability.get_serialization_name() is None

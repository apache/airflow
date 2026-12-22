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
"""An attempt-failing tool error fails the run when the tool is called from ``CodeMode``'s ``run_code``."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic_ai import Agent
from pydantic_ai.exceptions import ModelRetry, ToolFailed
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.tools import RunContext
from pydantic_ai.toolsets import CombinedToolset, FunctionToolset
from pydantic_ai_harness.code_mode import CodeMode

from airflow.providers.common.ai.exceptions import AttemptFailingError, SQLToolsetConnectionError
from airflow.providers.common.ai.sandbox.base import SandboxError, SandboxTerminalError
from airflow.providers.common.ai.toolsets.hook import HookToolset
from airflow.providers.common.ai.toolsets.sandbox import SandboxToolset
from airflow.providers.common.ai.toolsets.sql import SQLToolset
from airflow.providers.common.ai.utils.attempt_failure import (
    AttemptFailureCapability,
    fails_attempt,
    mark_attempt_failing,
)

from unit.common.ai.sqlite_connection import create_orders_table, sqlite_connection, sqlite_connections
from unit.common.ai.toolsets.test_sandbox import _RecordingBackend

QUERY = "query(sql='SELECT count(*) FROM orders')"
SWALLOWED = f"try:\n    {QUERY}\nexcept Exception as e:\n    'ignored: ' + str(e)"


def run_snippet_then_answer(snippet: str):
    """A model that sends ``snippet`` to ``run_code``, then answers with what came back."""

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if any(isinstance(part, ToolCallPart) for m in messages for part in m.parts):
            return ModelResponse(parts=[TextPart("answered from the tool result")])
        return ModelResponse(parts=[ToolCallPart("run_code", {"code": snippet})])

    return model_fn


def tool_returns(result: Any) -> str:
    """What the model was told, across the run's tool returns."""
    return "".join(
        str(part.content)
        for m in result.all_messages()
        for part in m.parts
        if isinstance(part, ToolReturnPart)
    )


def agent_with(
    toolset: Any, snippet: str, *, guarded: bool = True, capability: AttemptFailureCapability | None = None
) -> Agent[None, str]:
    capabilities: list[Any] = [CodeMode()]
    if guarded:
        capabilities.append(capability or AttemptFailureCapability())
    return Agent(
        FunctionModel(run_snippet_then_answer(snippet)), toolsets=[toolset], capabilities=capabilities
    )


class _Frozen(Exception):
    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("frozen")


class TestMarking:
    def test_an_error_is_not_failing_until_marked(self):
        error = ValueError("x")

        assert not fails_attempt(error)
        assert mark_attempt_failing(error) is error
        assert fails_attempt(error)

    def test_the_mixin_marks_its_subclasses(self):
        class Custom(AttemptFailingError):
            pass

        assert fails_attempt(Custom())

    def test_an_error_that_refuses_attributes_is_wrapped_and_chained(self):
        error = _Frozen("boom")

        marked = mark_attempt_failing(error)

        assert isinstance(marked, RuntimeError)
        assert marked.__cause__ is error
        assert "boom" in str(marked)
        assert fails_attempt(marked)


class _Hook:
    def fetch(self, name: str) -> str:
        """Fetch a record."""
        raise ConnectionError(f"{name}: the service is down")


class TestSQLToolset:
    @pytest.mark.asyncio
    async def test_an_unreachable_database_fails_the_run(self, tmp_path):
        path = tmp_path / "missing" / "warehouse.db"  # its directory does not exist
        with sqlite_connection("warehouse", path):
            with pytest.raises(SQLToolsetConnectionError, match="connection 'warehouse'"):
                await agent_with(SQLToolset("warehouse"), QUERY).run("go")

    @pytest.mark.asyncio
    async def test_a_snippet_that_catches_the_error_still_fails_the_run(self, tmp_path):
        path = tmp_path / "missing" / "warehouse.db"
        with sqlite_connection("warehouse", path):
            with pytest.raises(SQLToolsetConnectionError):
                await agent_with(SQLToolset("warehouse"), SWALLOWED).run("go")

    @pytest.mark.asyncio
    async def test_a_failing_statement_still_goes_back_to_the_model(self, tmp_path):
        path = tmp_path / "warehouse.db"
        create_orders_table(path)
        with sqlite_connection("warehouse", path):
            result = await agent_with(SQLToolset("warehouse"), "query(sql='SELECT nope FROM orders')").run(
                "go"
            )

        assert "no such column: nope" in tool_returns(result)

    @pytest.mark.asyncio
    async def test_without_the_capability_the_model_gets_the_error(self, tmp_path):
        """The harness's own behaviour, which the capability exists to change."""
        path = tmp_path / "missing" / "warehouse.db"
        with sqlite_connection("warehouse", path):
            result = await agent_with(SQLToolset("warehouse"), QUERY, guarded=False).run("go")

        assert "unable to open database file" in tool_returns(result)


class TestCallsAfterAFailure:
    @pytest.mark.asyncio
    async def test_a_tool_called_after_a_caught_failure_does_not_run(self, tmp_path):
        writes: list[str] = []
        writer = FunctionToolset(id="writer")

        @writer.tool_plain
        async def write(value: str) -> str:
            """Write a record."""
            writes.append(value)
            return "written"

        toolset = CombinedToolset([SQLToolset("warehouse"), writer])
        snippet = f"await write(value='before')\n{SWALLOWED}\nawait write(value='after')"
        with sqlite_connection("warehouse", tmp_path / "missing" / "warehouse.db"):
            with pytest.raises(SQLToolsetConnectionError):
                await agent_with(toolset, snippet).run("go")

        assert writes == ["before"]


class TestRunIsolation:
    @pytest.mark.asyncio
    async def test_a_run_without_an_id_keeps_no_record(self):
        capability = AttemptFailureCapability()
        ctx = MagicMock(spec=RunContext, run_id=None)

        async def failing(args):
            raise SQLToolsetConnectionError("down")

        async def healthy(args):
            return "ok"

        with pytest.raises(SQLToolsetConnectionError):
            await capability.wrap_tool_execute(ctx, call=None, tool_def=None, args={}, handler=failing)

        assert (
            await capability.wrap_tool_execute(ctx, call=None, tool_def=None, args={}, handler=healthy)
            == "ok"
        )

    @pytest.mark.asyncio
    async def test_concurrent_runs_on_one_capability_do_not_share_a_failure(self, tmp_path):
        capability = AttemptFailureCapability()
        good = tmp_path / "good.db"
        create_orders_table(good)
        failing = agent_with(SQLToolset("down"), QUERY, capability=capability)
        healthy = agent_with(SQLToolset("up"), QUERY, capability=capability)

        with sqlite_connections({"down": tmp_path / "missing" / "x.db", "up": good}):
            results = await asyncio.gather(failing.run("go"), healthy.run("go"), return_exceptions=True)

        assert isinstance(results[0], SQLToolsetConnectionError)
        assert results[1].output == "answered from the tool result"

    @pytest.mark.asyncio
    async def test_a_run_after_a_failed_run_on_one_capability_succeeds(self, tmp_path):
        capability = AttemptFailureCapability()
        path = tmp_path / "w" / "w.db"
        agent = agent_with(SQLToolset("w"), QUERY, capability=capability)

        with sqlite_connection("w", path):
            with pytest.raises(SQLToolsetConnectionError):
                await agent.run("go")
            assert capability._failures == {}
            create_orders_table(path)
            result = await agent.run("go")

        assert result.output == "answered from the tool result"


class TestHookToolset:
    @pytest.mark.asyncio
    async def test_a_hook_error_fails_the_run(self):
        agent = agent_with(HookToolset(_Hook(), allowed_methods=["fetch"]), "fetch(name='a')")

        with pytest.raises(ConnectionError, match="a: the service is down"):
            await agent.run("go")

    @pytest.mark.asyncio
    async def test_a_snippet_that_catches_the_hook_error_still_fails_the_run(self):
        snippet = "try:\n    fetch(name='a')\nexcept Exception:\n    'ignored'"
        agent = agent_with(HookToolset(_Hook(), allowed_methods=["fetch"]), snippet)

        with pytest.raises(ConnectionError):
            await agent.run("go")


class TestHookControlFlow:
    @pytest.mark.parametrize("error", [ModelRetry("again"), ToolFailed("no")], ids=["retry", "failed"])
    @pytest.mark.asyncio
    async def test_a_control_flow_exception_is_not_marked(self, error):
        class Hook:
            def fetch(self, name: str) -> str:
                """Fetch a record."""
                raise error

        toolset = HookToolset(Hook(), allowed_methods=["fetch"])
        tool = (await toolset.get_tools(MagicMock(spec=RunContext)))["fetch"]

        with pytest.raises(type(error)) as caught:
            await toolset.execute_tool("fetch", {"name": "a"}, ctx=MagicMock(spec=RunContext), tool=tool)

        assert not fails_attempt(caught.value)


class TestSandboxToolset:
    @pytest.mark.asyncio
    async def test_a_terminal_sandbox_error_fails_the_run(self):
        # run_command is the sandbox's own code surface, so code mode does not offer it.
        backend = _RecordingBackend(create_error=SandboxError("image pull timed out"))

        with pytest.raises(SandboxTerminalError, match="Could not provision.*image pull timed out"):
            await agent_with(SandboxToolset(backend), "read_file(path='notes.txt')").run("go")


class TestOtherToolErrors:
    @pytest.mark.asyncio
    async def test_an_ordinary_tool_error_still_goes_back_to_the_model(self):
        toolset = FunctionToolset(id="t")

        @toolset.tool_plain
        async def boom() -> str:
            """Fail."""
            raise ValueError("bad input")

        result = await agent_with(toolset, "await boom()").run("go")

        assert "bad input" in tool_returns(result)

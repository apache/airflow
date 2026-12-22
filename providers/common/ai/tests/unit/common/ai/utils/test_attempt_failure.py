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
import json
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic_ai import Agent
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import ModelRetry, ToolFailed
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, DeltaToolCall, DeltaToolCalls, FunctionModel
from pydantic_ai.tools import RunContext, ToolDefinition
from pydantic_ai.toolsets import FunctionToolset
from pydantic_ai_harness.code_mode import CodeMode

from airflow.providers.common.ai.exceptions import (
    AttemptFailingError,
    SQLToolsetConnectionError,
    UnsupportedToolDeferralError,
)
from airflow.providers.common.ai.sandbox.base import SandboxError, SandboxTerminalError
from airflow.providers.common.ai.toolsets.hook import HookToolset
from airflow.providers.common.ai.toolsets.sandbox import SandboxToolset
from airflow.providers.common.ai.toolsets.sql import SQLToolset
from airflow.providers.common.ai.utils.attempt_failure import (
    AttemptFailureCapability,
    fails_attempt,
    mark_attempt_failing,
)
from airflow.providers.common.compat.sdk import AirflowFailException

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


MODES = [
    pytest.param({}, id="plain"),
    pytest.param({"eager": True}, id="eager"),
    pytest.param({"speculate": ["fetch"]}, id="speculate"),
]


class _Streamed:
    """
    An agent whose model streams each snippet up to ``cut``, then waits for the tools that started.

    ``eager`` and ``speculate`` start a tool before the ``run_code`` call it belongs to exists. The
    wait lets such a tool fail first, and ``started_early`` tells whether one did start.
    """

    def __init__(self, options: dict[str, Any], *snippets: tuple[str, str]) -> None:
        self.options = options
        self.snippets = snippets
        self.fetched: list[str] = []
        self.written: list[str] = []
        self.started_early = False
        self.fetch_started = asyncio.Event()
        self.may_fail = asyncio.Event()
        self.may_fail.set()
        self.capability = AttemptFailureCapability()

    async def _stream(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> AsyncIterator[str | DeltaToolCalls]:
        sent = sum(isinstance(m, ModelResponse) for m in messages)
        if sent == len(self.snippets):
            yield "done"
            return
        code, cut = self.snippets[sent]
        args = json.dumps({"code": code})
        split = args.index(cut)
        yield {0: DeltaToolCall(name="run_code", json_args=args[:split])}
        if self.options:
            await asyncio.wait_for(self.fetch_started.wait(), timeout=5)
            self.started_early = True
            await asyncio.sleep(0)
        yield {0: DeltaToolCall(json_args=args[split:])}

    async def run(self, *capabilities: AbstractCapability[Any]) -> Any:
        toolset = FunctionToolset(id="t")

        @toolset.tool_plain
        async def fetch(name: str) -> str:
            """Fetch a record."""
            self.fetched.append(name)
            self.fetch_started.set()
            await self.may_fail.wait()
            raise SQLToolsetConnectionError(f"{name} is down")

        @toolset.tool_plain
        async def write(value: str) -> str:
            """Write a record."""
            self.written.append(value)
            return "written"

        async def consume(ctx, events) -> None:
            async for _ in events:
                pass

        agent = Agent(
            FunctionModel(stream_function=self._stream),
            toolsets=[toolset],
            capabilities=[*capabilities, CodeMode(**self.options), self.capability],
        )
        return await agent.run("go", event_stream_handler=consume)


class TestEveryCodeModeOption:
    """Real ``CodeMode`` throughout, so a harness that numbers its nested calls differently fails these."""

    @pytest.mark.parametrize("options", MODES)
    @pytest.mark.asyncio
    async def test_a_caught_failure_fails_the_run_and_stops_later_tools(self, options):
        code = (
            "try:\n    await fetch(name='a')\nexcept Exception:\n    'ignored'\n"
            "await write(value='after')\n'end'"
        )
        streamed = _Streamed(options, (code, "'end'"))

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run()

        assert streamed.started_early is bool(options)
        assert (streamed.fetched, streamed.written) == (["a"], [])
        assert streamed.capability._failures == {}

    @pytest.mark.parametrize("options", MODES)
    @pytest.mark.asyncio
    async def test_an_uncaught_failure_fails_the_run(self, options):
        streamed = _Streamed(options, ("await fetch(name='a')\nx = 1\n'end'", "'end'"))

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run()

    @pytest.mark.asyncio
    async def test_a_speculated_call_the_snippet_never_makes_fails_the_run(self):
        code = "if False:\n    await fetch(name='a')\n'end'"
        streamed = _Streamed({"speculate": ["fetch"]}, (code, "'end'"))

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run()

    @pytest.mark.asyncio
    async def test_a_call_started_for_a_rejected_snippet_fails_the_run_from_its_retry(self):
        """The retry adopts the call, whose id still names the ``run_code`` call it was started for."""
        call = "try:\n    await fetch(name='a')\nexcept Exception:\n    'ignored'\n"
        streamed = _Streamed({"speculate": ["fetch"]}, (f"{call}syntax error 'end'", "'end'"), (call, "'ign"))
        streamed.may_fail.clear()

        class FailDuringRetry(AbstractCapability[Any]):
            async def before_tool_execute(self, ctx, *, call, tool_def, args):
                if tool_def.name == "run_code" and "syntax error" not in args["code"]:
                    streamed.may_fail.set()
                return args

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run(FailDuringRetry())

        assert streamed.fetched == ["a"]


class TestRunIsolation:
    @pytest.mark.asyncio
    async def test_a_run_without_an_id_keeps_no_record(self):
        capability = AttemptFailureCapability()
        ctx = MagicMock(spec=RunContext, run_id=None, messages=[])

        async def failing(args):
            raise SQLToolsetConnectionError("down")

        with pytest.raises(SQLToolsetConnectionError):
            await capability.wrap_tool_execute(
                ctx,
                call=ToolCallPart("fetch", {}, tool_call_id="rc__1"),
                tool_def=ToolDefinition(name="fetch"),
                args={},
                handler=failing,
            )

        assert capability._failures == {}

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


class _Recover(AbstractCapability[Any]):
    """Answers a failed call of the tools it names with a placeholder, as a user's own capability can."""

    def __init__(self, *names: str) -> None:
        self.names = names

    async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
        try:
            return await handler(args)
        except SQLToolsetConnectionError:
            if call.tool_name not in self.names:
                raise
            return "recovered"


def flaky_toolset(outcomes: dict[str, Exception | str]) -> FunctionToolset[Any]:
    """One ``fetch`` tool that returns, or raises, the outcome its ``name`` argument selects."""
    toolset = FunctionToolset(id="flaky")

    @toolset.tool_plain
    async def fetch(name: str) -> str:
        """Fetch a record."""
        outcome = outcomes[name]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    return toolset


def call_in_turn(*calls: tuple[Any, ...]):
    """A model that makes each call in its own response, then answers."""

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        made = sum(isinstance(part, ToolCallPart) for m in messages for part in m.parts)
        if made < len(calls):
            return ModelResponse(parts=[ToolCallPart(*calls[made])])
        return ModelResponse(parts=[TextPart("done")])

    return model_fn


class TestOnlyRunCodeIsGuarded:
    @pytest.mark.asyncio
    async def test_a_direct_call_after_a_recovered_direct_failure_runs(self):
        agent = Agent(
            FunctionModel(call_in_turn(("fetch", {"name": "down"}), ("fetch", {"name": "up"}))),
            toolsets=[flaky_toolset({"down": SQLToolsetConnectionError("down"), "up": "up-data"})],
            capabilities=[_Recover("fetch"), AttemptFailureCapability()],
        )

        result = await agent.run("go")

        assert tool_returns(result) == "recoveredup-data"

    @pytest.mark.asyncio
    async def test_a_run_code_call_after_a_recovered_failed_one_runs(self):
        snippets = [("run_code", {"code": f"await fetch(name='{name}')"}) for name in ("down", "up")]
        agent = Agent(
            FunctionModel(call_in_turn(*snippets)),
            toolsets=[flaky_toolset({"down": SQLToolsetConnectionError("down"), "up": "up-data"})],
            capabilities=[_Recover("run_code"), CodeMode(), AttemptFailureCapability()],
        )

        result = await agent.run("go")

        assert "recovered" in tool_returns(result)
        assert "up-data" in tool_returns(result)

    @pytest.mark.asyncio
    async def test_direct_calls_with_ids_shaped_like_nested_ones_are_direct(self):
        calls = [
            ("fetch", {"name": "down"}, "call__1"),
            ("fetch", {"name": "up"}, "call__2"),
            ("run_code", {"code": "'ran'"}, "call"),
        ]
        toolset = flaky_toolset({"down": SQLToolsetConnectionError("down"), "up": "up-data"})
        agent = Agent(
            FunctionModel(call_in_turn(*calls)),
            toolsets=[toolset],
            capabilities=[_Recover("fetch"), CodeMode(tools=[]), AttemptFailureCapability()],
        )

        result = await agent.run("go")

        assert tool_returns(result) == "recoveredup-dataran"

    @pytest.mark.parametrize(
        "run_code",
        [
            pytest.param(ToolDefinition(name="run_code", tool_kind="code_mode.run_code"), id="by-kind"),
            pytest.param(
                ToolDefinition(name="py_run_code", metadata={"code_arg_name": "code"}),
                id="without-a-kind-as-in-harness-0.35",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_concurrent_run_code_calls_of_one_run_do_not_share_a_failure(self, run_code):
        """``CodeMode`` marks ``run_code`` sequential, so only calling the hook reaches this."""
        capability = AttemptFailureCapability()
        parts = [ToolCallPart(run_code.name, {}, tool_call_id=id_) for id_ in ("bad", "good")]
        ctx = MagicMock(spec=RunContext, run_id="run", messages=[ModelResponse(parts=parts)])
        failed, finished = asyncio.Event(), asyncio.Event()

        async def nested(parent: str, outcome: Exception | str):
            async def fetch(args):
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome

            return await capability.wrap_tool_execute(
                ctx,
                call=ToolCallPart("fetch", {}, tool_call_id=f"{parent}__1"),
                tool_def=ToolDefinition(name="fetch"),
                args={},
                handler=fetch,
            )

        async def bad_snippet(args):
            with pytest.raises(SQLToolsetConnectionError):
                await nested("bad", SQLToolsetConnectionError("down"))
            failed.set()
            await finished.wait()

        async def good_snippet(args):
            await failed.wait()
            return await nested("good", "up-data")

        async def execute(part, handler):
            try:
                return await capability.wrap_tool_execute(
                    ctx, call=part, tool_def=run_code, args={}, handler=handler
                )
            finally:
                finished.set()

        results = await asyncio.gather(
            execute(parts[0], bad_snippet), execute(parts[1], good_snippet), return_exceptions=True
        )

        assert isinstance(results[0], SQLToolsetConnectionError)
        assert results[1] == "up-data"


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


class TestAirflowFailException:
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(AirflowFailException("give up"), id="itself"),
            pytest.param(UnsupportedToolDeferralError("give up"), id="subclass"),
        ],
    )
    @pytest.mark.parametrize(
        "snippet",
        [
            pytest.param("await fetch(name='a')", id="uncaught"),
            pytest.param("try:\n    await fetch(name='a')\nexcept Exception:\n    'ignored'", id="caught"),
        ],
    )
    @pytest.mark.asyncio
    async def test_it_fails_the_run_with_its_own_type(self, snippet, error):
        with pytest.raises(AirflowFailException, match="give up") as caught:
            await agent_with(flaky_toolset({"a": error}), snippet).run("go")

        assert type(caught.value) is type(error)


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

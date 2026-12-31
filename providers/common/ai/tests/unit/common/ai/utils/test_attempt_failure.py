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
from dataclasses import replace
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic_ai import Agent, AgentRunResult, ToolOutput
from pydantic_ai.capabilities import AbstractCapability, CapabilityOrdering
from pydantic_ai.exceptions import ModelRetry, ToolFailed, UnexpectedModelBehavior
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
    TextPart,
    ToolCallPart,
    ToolKind,
    ToolReturnPart,
)
from pydantic_ai.models.function import AgentInfo, DeltaToolCall, DeltaToolCalls, FunctionModel
from pydantic_ai.tools import RunContext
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

from unit.common.ai.code_mode_snippets import AWAIT_SEQUENTIAL
from unit.common.ai.sqlite_connection import create_orders_table, sqlite_connection, sqlite_connections
from unit.common.ai.toolsets.test_sandbox import _RecordingBackend

QUERY = f"{AWAIT_SEQUENTIAL}query(sql='SELECT count(*) FROM orders')"
SWALLOWED = f"try:\n    {QUERY}\nexcept Exception as e:\n    'ignored: ' + str(e)"
# The kind of IPythonCodeMode's run_code. pydantic-ai rejects a kind that nothing defines, and the
# installed pydantic-ai-harness may be too old to define this one.
IPYTHON_RUN_CODE = ToolKind("ipython_code_mode", "run_code")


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
            result = await agent_with(
                SQLToolset("warehouse"), f"{AWAIT_SEQUENTIAL}query(sql='SELECT nope FROM orders')"
            ).run("go")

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

    def __init__(
        self,
        options: dict[str, Any],
        *snippets: tuple[str, str],
        error: type[Exception] = SQLToolsetConnectionError,
        first_call_invalid: bool = False,
        first_call_skipped: bool = False,
        fails_once: bool = False,
        capability: AttemptFailureCapability | None = None,
    ) -> None:
        self.options = options
        self.snippets = snippets
        self.error = error
        self.first_call_invalid = first_call_invalid
        self.first_call_skipped = first_call_skipped
        self.fails_once = fails_once
        self.fetched: list[str] = []
        self.written: list[str] = []
        self.started_early = False
        self.fetch_started = asyncio.Event()
        self.may_fail = asyncio.Event()
        self.may_fail.set()
        self.capability = capability or AttemptFailureCapability()

    async def _stream(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> AsyncIterator[str | DeltaToolCalls]:
        sent = sum(isinstance(m, ModelResponse) for m in messages)
        if sent == len(self.snippets):
            yield "done"
            return
        code, cut = self.snippets[sent]
        restart = {"restart": "not a bool"} if self.first_call_invalid and sent == 0 else {}
        args = json.dumps({"code": code, **restart})
        split = args.index(cut)
        yield {0: DeltaToolCall(name="run_code", json_args=args[:split])}
        if self.options:
            await asyncio.wait_for(self.fetch_started.wait(), timeout=5)
            self.started_early = True
            await asyncio.sleep(0)
        yield {0: DeltaToolCall(json_args=args[split:])}
        if self.first_call_skipped:
            yield {1: DeltaToolCall(name=info.output_tools[0].name, json_args='{"response": 1}')}

    async def run(self, *capabilities: AbstractCapability[Any], method: str = "run") -> Any:
        toolset = FunctionToolset(id="t")

        @toolset.tool_plain
        async def fetch(name: str) -> str:
            """Fetch a record."""
            self.fetched.append(name)
            self.fetch_started.set()
            await self.may_fail.wait()
            if self.fails_once and len(self.fetched) > 1:
                return f"{name}-data"
            raise self.error(f"{name} is down")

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
            output_type=ToolOutput(int) if self.first_call_skipped else str,
            end_strategy="early",
        )
        if method == "run_stream":
            async with agent.run_stream("go", event_stream_handler=consume) as streamed_run:
                return await streamed_run.get_output()
        if method == "iter":
            async with agent.iter("go") as agent_run:
                async for node in agent_run:
                    if Agent.is_model_request_node(node):
                        async with node.stream(agent_run.ctx) as stream:
                            await consume(agent_run.ctx, stream)
            assert agent_run.result is not None
            return agent_run.result.output
        return (await agent.run("go", event_stream_handler=consume)).output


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
        retry = f"{call}await write(value='after')"
        streamed = _Streamed(
            {"speculate": ["fetch"]}, (f"{call}syntax error 'end'", "'end'"), (retry, "'ign")
        )
        streamed.may_fail.clear()

        class FailDuringRetry(AbstractCapability[Any]):
            async def before_tool_execute(self, ctx, *, call, tool_def, args):
                if tool_def.name == "run_code" and "syntax error" not in args["code"]:
                    streamed.may_fail.set()
                return args

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run(FailDuringRetry())

        assert (streamed.fetched, streamed.written) == (["a"], [])


FETCH = ("await fetch(name='a')\nx = 1\n'end'", "'end'")


@pytest.mark.parametrize("options", MODES[1:])
class TestRunCodeThatNeverRuns:
    """``eager`` and ``speculate`` start a tool from a ``run_code`` call that then does not run."""

    @pytest.mark.parametrize("method", ["run", "iter", "run_stream"])
    @pytest.mark.parametrize("reason", ["first_call_invalid", "first_call_skipped"])
    @pytest.mark.asyncio
    async def test_the_run_fails_when_it_would_have_succeeded(self, options, reason, method):
        streamed = _Streamed(options, FETCH, **{reason: True})

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run(method=method)

        assert streamed.fetched == ["a"]
        # Its run kept the failure it raised at the end, so this shows the run had a state of its own.
        assert not streamed.capability._failures.errors

    @pytest.mark.asyncio
    async def test_the_next_snippet_calls_no_tools(self, options):
        streamed = _Streamed(
            options, FETCH, ("await write(value='after')\n'end'", "'end'"), first_call_invalid=True
        )

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run()

        assert streamed.written == []

    @pytest.mark.parametrize("method", ["run", "iter", "run_stream"])
    @pytest.mark.asyncio
    async def test_the_tool_error_replaces_the_error_that_ended_the_run(self, options, method):
        streamed = _Streamed(
            {**options, "max_retries": 0}, FETCH, first_call_invalid=True, error=AirflowFailException
        )

        with pytest.raises(AirflowFailException, match="a is down") as caught:
            await streamed.run(method=method)

        assert isinstance(caught.value.__cause__, UnexpectedModelBehavior)

    @pytest.mark.asyncio
    async def test_a_run_error_that_fails_the_attempt_itself_is_kept(self, options):
        class GiveUp(AbstractCapability[Any]):
            async def before_model_request(self, ctx, request_context):
                if ctx.run_step == 2:
                    raise AirflowFailException("give up")
                return request_context

        with pytest.raises(AirflowFailException, match="give up"):
            await _Streamed(options, FETCH, first_call_invalid=True).run(GiveUp())

    @pytest.mark.asyncio
    async def test_a_tool_airflow_fail_exception_replaces_a_run_error_airflow_would_retry(self, options):
        class Disconnect(AbstractCapability[Any]):
            async def before_model_request(self, ctx, request_context):
                if ctx.run_step == 2:
                    raise SQLToolsetConnectionError("lost")
                return request_context

        streamed = _Streamed(options, FETCH, first_call_invalid=True, error=AirflowFailException)

        with pytest.raises(AirflowFailException, match="a is down") as caught:
            await streamed.run(Disconnect())

        assert isinstance(caught.value.__cause__, SQLToolsetConnectionError)

    @pytest.mark.asyncio
    async def test_a_capability_can_recover_the_run_from_the_tool_error(self, options):
        class RecoverRun(AbstractCapability[Any]):
            async def on_run_error(self, ctx, *, error):
                assert isinstance(error, SQLToolsetConnectionError)
                return AgentRunResult(output="recovered")

        streamed = _Streamed({**options, "max_retries": 0}, FETCH, first_call_invalid=True)

        assert await streamed.run(RecoverRun()) == "recovered"

    @pytest.mark.asyncio
    async def test_another_run_on_the_same_capability_is_not_affected(self, options):
        failing = _Streamed(options, FETCH, first_call_invalid=True)
        failed = asyncio.Event()
        toolset = FunctionToolset(id="waiting")

        @toolset.tool_plain
        async def wait() -> str:
            """Wait for the other run to fail."""
            await asyncio.wait_for(failed.wait(), timeout=5)
            return "waited"

        async def fail() -> None:
            with pytest.raises(SQLToolsetConnectionError):
                await failing.run()
            failed.set()

        healthy = agent_with(toolset, "await wait()", capability=failing.capability)

        _, result = await asyncio.gather(fail(), healthy.run("go"))

        assert "waited" in tool_returns(result)

    @pytest.mark.asyncio
    async def test_a_subclass_with_its_own_constructor_works(self, options):
        class Named(AttemptFailureCapability):
            def __init__(self, name: str) -> None:
                super().__init__()
                self.name = name

        streamed = _Streamed(options, FETCH, first_call_invalid=True, capability=Named("mine"))

        with pytest.raises(SQLToolsetConnectionError, match="a is down"):
            await streamed.run()


@pytest.mark.asyncio
async def test_a_cancelled_run_stays_cancelled():
    capability = AttemptFailureCapability()
    capability._failures.record("call", SQLToolsetConnectionError("down"))

    with pytest.raises(asyncio.CancelledError):
        await capability.on_run_error(MagicMock(spec=RunContext), error=asyncio.CancelledError())


class TestRunIsolation:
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


class _AnswerFromErrorHook(AbstractCapability[Any]):
    """
    Returns ``outcome``, or raises it, from ``on_tool_execute_error``.

    With no ``outcome``, raises the error the hook was handed.
    """

    def __init__(self, outcome: Exception | str | None = None) -> None:
        self.outcome = outcome

    async def on_tool_execute_error(self, ctx, *, call, tool_def, args, error):
        if self.outcome is None:
            raise error
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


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

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", [None, IPYTHON_RUN_CODE.id], ids=["no_kind", "ipython"])
    async def test_run_code_is_recognized(self, kind):
        """
        pydantic-ai-harness 0.35 gives ``run_code`` no kind, and 0.79.0 gives the one of
        ``IPythonCodeMode`` another kind; a capability may prefix it as well.
        """

        async def set_kind(ctx, tool_defs):
            return [replace(tool_def, tool_kind=kind) for tool_def in tool_defs]

        class PrefixWithKind(AbstractCapability[Any]):
            def get_ordering(self):
                return CapabilityOrdering(position="outermost", wraps=[CodeMode])

            def get_wrapper_toolset(self, toolset):
                return toolset.prepared(set_kind).prefixed("py")

        agent = Agent(
            FunctionModel(call_in_turn(("py_run_code", {"code": "await fetch(name='down')"}))),
            toolsets=[flaky_toolset({"down": SQLToolsetConnectionError("down")})],
            capabilities=[
                PrefixWithKind(),
                _Recover("py_run_code"),
                CodeMode(),
                AttemptFailureCapability(),
            ],
        )

        result = await agent.run("go")

        # Only an error raised from run_code itself, not from the end of the run, can be recovered here.
        assert tool_returns(result) == "recovered"


class _RetryFetch(AbstractCapability[Any]):
    """Calls a failed ``fetch`` once more, after ``wait_for`` if given."""

    def __init__(self, wait_for: asyncio.Event | None = None) -> None:
        self.wait_for = wait_for

    async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
        try:
            return await handler(args)
        except SQLToolsetConnectionError:
            if call.tool_name != "fetch":
                raise
            if self.wait_for is not None:
                await asyncio.wait_for(self.wait_for.wait(), timeout=5)
            return await handler(args)


def fetch_and_write(outcomes: list[Exception | str], written: list[str]) -> FunctionToolset[Any]:
    """A ``fetch`` that returns, or raises, the next of ``outcomes``; ``write`` and ``load`` record a run."""
    toolset = FunctionToolset(id="t")

    @toolset.tool_plain
    async def fetch() -> str:
        """Fetch a record."""
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    @toolset.tool_plain
    async def write() -> str:
        """Write a record."""
        written.append("written")
        return "written"

    @toolset.tool_plain
    async def load() -> str:
        """Load a record."""
        written.append("loaded")
        return "loaded"

    return toolset


def snippet_agent(toolset: Any, capability: AbstractCapability[Any], snippet: str) -> Agent[None, str]:
    return Agent(
        FunctionModel(run_snippet_then_answer(snippet)),
        toolsets=[toolset],
        capabilities=[capability, CodeMode(), AttemptFailureCapability()],
    )


class _RetryAroundSkippedWrites(AbstractCapability[Any]):
    """
    Calls ``write`` only once ``fetch`` has failed, and retries ``fetch`` once every ``write`` was skipped.

    A skipped ``write`` is run again, either at once or after ``fetch`` has recovered.
    """

    def __init__(self, *, writes: int, after_recovery: bool) -> None:
        self.writes = writes
        self.after_recovery = after_recovery
        self.skipped = 0
        self.fetch_failed = asyncio.Event()
        self.all_skipped = asyncio.Event()
        self.fetch_recovered = asyncio.Event()

    async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
        if call.tool_name == "fetch":
            try:
                return await handler(args)
            except SQLToolsetConnectionError:
                self.fetch_failed.set()
                await asyncio.wait_for(self.all_skipped.wait(), timeout=5)
                result = await handler(args)
                self.fetch_recovered.set()
                return result
        if call.tool_name != "write":
            return await handler(args)
        await asyncio.wait_for(self.fetch_failed.wait(), timeout=5)
        try:
            return await handler(args)
        except SQLToolsetConnectionError:
            if self.after_recovery:
                self._count_skipped()
                await asyncio.wait_for(self.fetch_recovered.wait(), timeout=5)
                return await handler(args)
            try:
                return await handler(args)
            finally:
                self._count_skipped()

    def _count_skipped(self) -> None:
        self.skipped += 1
        if self.skipped == self.writes:
            self.all_skipped.set()


GATHER_FETCH_AND_WRITE = "import asyncio\nawait asyncio.gather(fetch(), write())"


class TestRetriedNestedCalls:
    """A capability of the user's recovers a call ``run_code`` made by running it again."""

    @pytest.mark.parametrize("options", MODES)
    @pytest.mark.asyncio
    async def test_a_successful_retry_does_not_fail_the_run(self, options):
        code = "record = await fetch(name='a')\nawait write(value=record)\n'end'"
        streamed = _Streamed(options, (code, "'end'"), fails_once=True)

        assert await streamed.run(_RetryFetch()) == "done"
        assert streamed.started_early is bool(options)
        assert (streamed.fetched, streamed.written) == (["a", "a"], ["a-data"])

    @pytest.mark.asyncio
    async def test_a_failed_retry_fails_the_run_with_its_own_error(self):
        outcomes = [SQLToolsetConnectionError("first"), SQLToolsetConnectionError("second")]
        agent = snippet_agent(fetch_and_write(outcomes, []), _RetryFetch(), "await fetch()")

        with pytest.raises(SQLToolsetConnectionError, match="second"):
            await agent.run("go")

    @pytest.mark.asyncio
    async def test_a_retry_that_raises_an_ordinary_error_does_not_fail_the_run(self):
        outcomes = [SQLToolsetConnectionError("down"), ModelRetry("ask differently")]
        agent = snippet_agent(fetch_and_write(outcomes, []), _RetryFetch(), "await fetch()")

        result = await agent.run("go")

        assert "ask differently" in tool_returns(result)

    @pytest.mark.parametrize("first", ["fetch", "load"])
    @pytest.mark.asyncio
    async def test_retrying_one_concurrent_failure_keeps_the_other(self, first):
        started = {"fetch": asyncio.Event(), "load": asyncio.Event()}
        first_failed, load_failed = asyncio.Event(), asyncio.Event()
        fetches: list[str] = []
        toolset = FunctionToolset(id="t")

        async def fail(name: str) -> str:
            started[name].set()
            for event in started.values():
                await asyncio.wait_for(event.wait(), timeout=5)
            if name != first:
                await asyncio.wait_for(first_failed.wait(), timeout=5)
            first_failed.set()
            if name == "load":
                load_failed.set()
            raise SQLToolsetConnectionError(f"{name} is down")

        @toolset.tool_plain
        async def fetch() -> str:
            """Fetch a record."""
            fetches.append("fetch")
            return "up-data" if len(fetches) > 1 else await fail("fetch")

        @toolset.tool_plain
        async def load() -> str:
            """Load a record."""
            return await fail("load")

        snippet = "import asyncio\nawait asyncio.gather(fetch(), load())"
        agent = snippet_agent(toolset, _RetryFetch(wait_for=load_failed), snippet)

        with pytest.raises(SQLToolsetConnectionError, match="load is down"):
            await agent.run("go")

        assert len(fetches) == 2

    @pytest.mark.asyncio
    async def test_a_skipped_call_does_not_run_and_fails_the_run(self):
        outcomes: list[Exception | str] = [SQLToolsetConnectionError("down"), "up-data"]
        written: list[str] = []
        capability = _RetryAroundSkippedWrites(writes=1, after_recovery=False)
        agent = snippet_agent(fetch_and_write(outcomes, written), capability, GATHER_FETCH_AND_WRITE)

        with pytest.raises(SQLToolsetConnectionError, match="down"):
            await agent.run("go")

        assert not outcomes
        assert written == []

    @pytest.mark.asyncio
    async def test_a_new_call_does_not_run_while_a_skipped_call_is_left(self):
        fetch_failed, write_skipped, fetch_recovered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        outcomes: list[Exception | str] = [SQLToolsetConnectionError("down"), "up-data"]
        written: list[str] = []

        class LeaveWriteSkipped(_RetryFetch):
            async def wrap_tool_execute(self, ctx, *, call, tool_def, args, handler):
                if call.tool_name == "fetch":

                    async def report_failure(args):
                        try:
                            return await handler(args)
                        except SQLToolsetConnectionError:
                            fetch_failed.set()
                            raise

                    result = await super().wrap_tool_execute(
                        ctx, call=call, tool_def=tool_def, args=args, handler=report_failure
                    )
                    fetch_recovered.set()
                    return result
                if call.tool_name == "write":
                    await asyncio.wait_for(fetch_failed.wait(), timeout=5)
                    try:
                        return await handler(args)
                    finally:
                        write_skipped.set()
                if call.tool_name == "load":
                    await asyncio.wait_for(fetch_recovered.wait(), timeout=5)
                return await handler(args)

        snippet = (
            "import asyncio\ntry:\n    await asyncio.gather(fetch(), write())\n"
            "except Exception:\n    'ignored'\nawait load()"
        )
        capability = LeaveWriteSkipped(wait_for=write_skipped)
        agent = snippet_agent(fetch_and_write(outcomes, written), capability, snippet)

        with pytest.raises(SQLToolsetConnectionError, match="down"):
            await agent.run("go")

        assert not outcomes
        assert written == []

    @pytest.mark.asyncio
    async def test_skipped_calls_run_again_after_the_retry_succeeds(self):
        outcomes: list[Exception | str] = [SQLToolsetConnectionError("down"), "up-data"]
        written: list[str] = []
        capability = _RetryAroundSkippedWrites(writes=2, after_recovery=True)
        snippet = "import asyncio\nawait asyncio.gather(fetch(), write(), write())"
        agent = snippet_agent(fetch_and_write(outcomes, written), capability, snippet)

        result = await agent.run("go")

        assert "up-data" in tool_returns(result)
        assert written == ["written", "written"]


class TestErrorHookRecovery:
    """A capability of the user's answers a failed nested call from ``on_tool_execute_error``."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("outcome", "seen_by_snippet"),
        [("recovered", "recovered"), (ModelRetry("again"), "caught"), (ValueError("other"), "caught")],
        ids=["returns_value", "raises_model_retry", "raises_ordinary_error"],
    )
    async def test_it_does_not_fail_the_run(self, outcome, seen_by_snippet):
        snippet = (
            "try:\n    first = await fetch(name='down')\n"
            "except Exception:\n    first = 'caught'\n"
            "first + ' ' + await fetch(name='up')"
        )
        agent = Agent(
            FunctionModel(call_in_turn(("run_code", {"code": snippet}))),
            toolsets=[flaky_toolset({"down": SQLToolsetConnectionError("down"), "up": "up-data"})],
            capabilities=[_AnswerFromErrorHook(outcome), CodeMode(), AttemptFailureCapability()],
        )

        result = await agent.run("go")

        assert tool_returns(result) == f"{seen_by_snippet} up-data"

    @pytest.mark.asyncio
    async def test_raising_the_handed_error_again_fails_the_run(self):
        snippet = "try:\n    await fetch(name='down')\nexcept Exception:\n    'ignored'"
        agent = Agent(
            FunctionModel(call_in_turn(("run_code", {"code": snippet}))),
            toolsets=[flaky_toolset({"down": SQLToolsetConnectionError("down")})],
            capabilities=[_AnswerFromErrorHook(), CodeMode(), AttemptFailureCapability()],
        )

        with pytest.raises(SQLToolsetConnectionError, match="down"):
            await agent.run("go")


class TestHookToolset:
    @pytest.mark.asyncio
    async def test_a_hook_error_fails_the_run(self):
        agent = agent_with(
            HookToolset(_Hook(), allowed_methods=["fetch"]), f"{AWAIT_SEQUENTIAL}fetch(name='a')"
        )

        with pytest.raises(ConnectionError, match="a: the service is down"):
            await agent.run("go")

    @pytest.mark.asyncio
    async def test_a_snippet_that_catches_the_hook_error_still_fails_the_run(self):
        snippet = f"try:\n    {AWAIT_SEQUENTIAL}fetch(name='a')\nexcept Exception:\n    'ignored'"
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
            await agent_with(SandboxToolset(backend), f"{AWAIT_SEQUENTIAL}read_file(path='notes.txt')").run(
                "go"
            )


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

    @pytest.mark.asyncio
    async def test_it_wins_over_an_earlier_error_of_a_concurrent_call(self):
        started = {"fetch": asyncio.Event(), "load": asyncio.Event()}
        fetch_failed = asyncio.Event()
        toolset = FunctionToolset(id="t")

        async def start(name: str) -> None:
            started[name].set()
            for event in started.values():
                await asyncio.wait_for(event.wait(), timeout=5)

        @toolset.tool_plain
        async def fetch() -> str:
            """Fetch a record."""
            await start("fetch")
            fetch_failed.set()
            raise SQLToolsetConnectionError("down")

        @toolset.tool_plain
        async def load() -> str:
            """Load a record."""
            await start("load")
            await asyncio.wait_for(fetch_failed.wait(), timeout=5)
            raise AirflowFailException("give up")

        snippet = "import asyncio\nawait asyncio.gather(fetch(), load())"

        with pytest.raises(AirflowFailException, match="give up"):
            await agent_with(toolset, snippet).run("go")

    @pytest.mark.asyncio
    async def test_one_from_run_code_itself_wins_over_a_recorded_error(self):
        class GiveUp(AbstractCapability[Any]):
            async def after_tool_execute(self, ctx, *, call, tool_def, args, result):
                if call.tool_name == "run_code":
                    raise AirflowFailException("give up")
                return result

        toolset = flaky_toolset({"a": SQLToolsetConnectionError("down")})
        snippet = "try:\n    await fetch(name='a')\nexcept Exception:\n    'ignored'"

        with pytest.raises(AirflowFailException, match="give up"):
            await snippet_agent(toolset, GiveUp(), snippet).run("go")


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

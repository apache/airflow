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
"""When the journal of a plain ``@task`` is deleted, with real task attempts over the real task state store."""

from __future__ import annotations

import datetime
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest
from pydantic_ai import Agent, DeferredToolRequests, DeferredToolResults
from pydantic_ai.exceptions import CallDeferred
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.toolsets import DynamicToolset, FunctionToolset
from sqlalchemy import select

from airflow.listeners.listener import get_listener_manager as get_core_listener_manager
from airflow.providers.common.ai.durable import (
    AirflowDurability,
    journal as journal_module,
    storage as storage_module,
)
from airflow.providers.common.ai.durable.base import (
    DURABLE_KEY_PREFIX,
    RUN_ID_KEY,
    RUNS_KEY,
    build_run_meta_key,
    build_step_key,
)
from airflow.providers.common.ai.durable.listener import _durable_journal_listener
from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.compat.sdk import (
    DAG,
    AirflowSkipException,
    BaseOperator,
    BaseSensorOperator,
    ObjectStoragePath,
    TaskDeferred,
    get_current_context,
    get_listener_manager,
    task,
)
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.db import clear_db_dags, clear_db_runs
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_3_PLUS, AIRFLOW_V_3_4_PLUS
from unit.common.ai.durable.task_journal import open_task_journal

if AIRFLOW_V_3_3_PLUS:
    from airflow.sdk.exceptions import TaskAwaitingInput

if TYPE_CHECKING:
    from airflow.providers.common.ai.durable.journal import DurableJournal, DurableRun, JournalStep

    from unit.common.ai.durable.memory_storage import MemoryStorage


class _Desk:
    """A pydantic-ai agent factory whose model asks for one ``lookup``, then answers; it counts both."""

    def __init__(self, *, keep_until_task_succeeds: bool = True) -> None:
        self.keep_until_task_succeeds = keep_until_task_succeeds
        self.model_calls = 0
        self.lookups: list[str] = []

    def _respond(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self.model_calls += 1
        results = [p for m in messages for p in m.parts if isinstance(p, ToolReturnPart)]
        if results:
            return ModelResponse(parts=[TextPart(f"{results[0].content} (answer {self.model_calls})")])
        return ModelResponse(parts=[ToolCallPart("lookup", {"key": "k"})])

    def build(self) -> Agent[None, str]:
        toolset = FunctionToolset(id="desk")

        @toolset.tool_plain
        def lookup(key: str) -> str:
            self.lookups.append(key)
            return f"{key}=42"

        return Agent(
            FunctionModel(self._respond),
            name="desk",
            toolsets=[toolset],
            capabilities=[AirflowDurability(keep_until_task_succeeds=self.keep_until_task_succeeds)],
        )

    def ask(self, prompt: str = "go") -> str:
        return self.build().run_sync(prompt).output

    def ask_and_fail_once(self) -> None:
        """Ask, but fail the run after the model answered on the first try."""
        agent = self.build()

        @agent.output_validator
        def reach_the_store(output: str) -> str:
            if _get_try() == 1:
                raise ConnectionError("lost")
            return output

        agent.run_sync("write")


class _Billing:
    """An agent factory whose model charges a card, waits in a tool until the charge is settled, then answers."""

    def __init__(
        self,
        wait_signal: BaseException,
        *,
        wait_metadata: dict[str, Any] | None = None,
        keep_until_task_succeeds: bool = True,
    ) -> None:
        self.keep_until_task_succeeds = keep_until_task_succeeds
        self.wait_signal = wait_signal
        self.wait_metadata = wait_metadata
        self.is_settled = False
        self.model_calls = 0
        self.charges = 0

    def _respond(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self.model_calls += 1
        results = [p for m in messages for p in m.parts if isinstance(p, ToolReturnPart)]
        if len(results) == 2:
            return ModelResponse(parts=[TextPart("paid")])
        return ModelResponse(parts=[ToolCallPart("wait" if results else "charge", {})])

    def ask(self) -> str:
        toolset = FunctionToolset(id="billing")

        @toolset.tool_plain
        def charge() -> str:
            self.charges += 1
            return "charged"

        @toolset.tool_plain(metadata=self.wait_metadata)
        def wait() -> str:
            if not self.is_settled:
                raise self.wait_signal
            return "settled"

        agent = Agent(
            FunctionModel(self._respond),
            name="billing",
            toolsets=[toolset],
            capabilities=[AirflowDurability(keep_until_task_succeeds=self.keep_until_task_succeeds)],
        )
        return agent.run_sync("go").output


def _get_try() -> int:
    return get_current_context()["ti"].try_number


def _start_new_process() -> None:
    """
    Forget the journal and the listener this process holds.

    In a deployment every attempt, and every time a deferred or rescheduled task goes on, is a new
    process. ``dag.test()`` runs them all in this one.
    """
    journal_module._task_journal = None
    plugin_manager = get_listener_manager().pm
    if plugin_manager.is_registered(_durable_journal_listener):
        plugin_manager.unregister(_durable_journal_listener)


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="request_input() needs Airflow >= 3.4")
@pytest.mark.parametrize(
    "inner_keeps",
    [
        pytest.param(None, id="own-tool"),
        pytest.param(True, id="inner-run"),
        pytest.param(False, id="inner-run-that-opted-out"),
    ],
)
def test_a_run_that_opted_out_but_paused_to_ask_a_person_keeps_its_steps(
    create_runtime_ti, mock_supervisor_comms, memory_storage: MemoryStorage, caplog, inner_keeps
):
    """Run again, it would repeat a tool call the person had approved."""
    from airflow.providers.standard.operators.hitl import request_input

    refunds: list[str] = []
    model_calls = 0

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        nonlocal model_calls
        model_calls += 1
        if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
            return ModelResponse(parts=[TextPart("refunded")])
        return ModelResponse(parts=[ToolCallPart("refund", {})])

    with DAG("asked_inside_a_run"):

        @task
        def support() -> str:
            toolset = FunctionToolset(id="payments")

            @toolset.tool_plain
            def refund() -> str:
                request_input(subject="Refund?", options=["Approve"], key="refund")
                refunds.append("refunded")
                return "ok"

            agent = Agent(
                FunctionModel(respond),
                name="support",
                toolsets=[toolset],
                capabilities=[AirflowDurability(keep_until_task_succeeds=bool(inner_keeps))],
            )
            if inner_keeps is not None:
                agent = _delegate_to(agent)
            with journal_module.journal_scope(
                journal_module.DurableJournal(memory_storage, runs_can_opt_out=True)
            ):
                answer = agent.run_sync("go").output
                request_input(subject="Close the ticket?", options=["Approve"], key="close")
            return answer

        op = support().operator

    caplog.set_level("INFO")
    state, error, asked = _run_approving_every_question(create_runtime_ti, op)

    assert (state, error) == (TaskInstanceState.SUCCESS, None)
    assert asked == ["refund", "close"]
    assert (refunds, model_calls) == (["refunded"], 2)
    assert {
        "event": "Durable: keeping the steps of this agent run until the task succeeds, despite "
        "keep_until_task_succeeds=False, because a person is asked about it",
        "run": "0",
    } in caplog


def _run_approving_every_question(create_runtime_ti, op) -> tuple[str, BaseException | None, list[str]]:
    """Run ``op``, approving each question it pauses on, and return how it ended and the questions' keys."""
    from airflow.sdk.execution_time.comms import AwaitInputTask
    from airflow.sdk.execution_time.task_runner import run
    from airflow.sdk.serde import deserialize, serialize

    ti = create_runtime_ti(task=op)
    current = ti
    asked: list[str] = []
    while True:
        state, msg, error = run(
            current, context=current.get_template_context(), log=mock.MagicMock(spec=["info"])
        )
        if not isinstance(msg, AwaitInputTask):
            return state, error, asked
        parked = deserialize(msg.next_kwargs)
        assert isinstance(parked, dict)
        asked.append(parked["key"])
        event: dict[str, Any] = {
            "chosen_options": ["Approve"],
            "params_input": {},
            "responded_by_user": None,
            "responded_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            "timedout": False,
        }
        current = create_runtime_ti(task=op, ti_id=ti.id)
        current._ti_context_from_server.next_method = msg.next_method
        current._ti_context_from_server.next_kwargs = serialize({**parked, "event": event})


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="request_input() needs Airflow >= 3.4")
@pytest.mark.parametrize(
    ("approves", "first_calls", "expected_model_calls"),
    [
        pytest.param(True, ["refund"], 2, id="approved"),
        pytest.param(False, ["refund"], 2, id="denied"),
        pytest.param(True, ["find_order", "refund"], 2, id="beside-a-tool-that-ran"),
        # The task supplies the result itself, and the run that goes on then refunds.
        pytest.param(True, ["fetch_order"], 3, id="external-call"),
    ],
)
def test_runs_that_opted_out_around_deferred_tool_calls_are_kept(
    create_runtime_ti,
    mock_supervisor_comms,
    memory_storage: MemoryStorage,
    approves,
    first_calls,
    expected_model_calls,
):
    """Neither run pauses; run again, the second would act on the earlier answer without asking."""
    from airflow.providers.standard.operators.hitl import request_input

    refunds: list[str] = []
    model_calls = 0
    is_external = first_calls == ["fetch_order"]

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        nonlocal model_calls
        model_calls += 1
        returned = {
            part.tool_name
            for message in messages
            for part in message.parts
            if isinstance(part, ToolReturnPart)
        }
        if "refund" in returned:
            return ModelResponse(parts=[TextPart("done")])
        calls = ["refund"] if "fetch_order" in returned else first_calls
        return ModelResponse(parts=[ToolCallPart(name, {}) for name in calls])

    with DAG("approval_the_task_asks_for"):

        @task
        def support() -> str:
            toolset = FunctionToolset(id="payments")

            @toolset.tool_plain(requires_approval=not is_external)
            def refund() -> str:
                refunds.append("refunded")
                return "ok"

            @toolset.tool_plain
            def find_order() -> str:
                return "order 42"

            @toolset.tool_plain
            def fetch_order() -> str:
                raise CallDeferred

            agent: Agent[object, str | DeferredToolRequests] = Agent(
                FunctionModel(respond),
                name="support",
                output_type=[str, DeferredToolRequests],
                toolsets=[toolset],
                capabilities=[AirflowDurability(keep_until_task_succeeds=False)],
            )
            with journal_module.journal_scope(
                journal_module.DurableJournal(memory_storage, runs_can_opt_out=True)
            ):
                requested = agent.run_sync("go")
                request_input(subject="Refund?", options=["Approve"], key="refund")
                assert isinstance(requested.output, DeferredToolRequests)
                decisions = DeferredToolResults(
                    approvals={call.tool_call_id: approves for call in requested.output.approvals},
                    calls={call.tool_call_id: "order 42" for call in requested.output.calls},
                )
                answer = agent.run_sync(
                    message_history=requested.all_messages(), deferred_tool_results=decisions
                ).output
                request_input(subject="Close the ticket?", options=["Approve"], key="close")
            assert isinstance(answer, str)
            return answer

        op = support().operator

    state, error, asked = _run_approving_every_question(create_runtime_ti, op)

    assert (state, error) == (TaskInstanceState.SUCCESS, None)
    assert asked == ["refund", "close"]
    assert refunds == (["refunded"] if approves else [])
    assert model_calls == expected_model_calls


def test_runs_that_opted_out_without_an_open_tool_call_are_deleted(memory_storage: MemoryStorage):
    """A conversation's next turn has a history, but no call in it awaits a result."""

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
            return ModelResponse(parts=[ToolCallPart(info.output_tools[0].name, {"response": 1})])
        return ModelResponse(parts=[ToolCallPart("find_order", {})])

    toolset = FunctionToolset(id="orders")

    @toolset.tool_plain
    def find_order() -> str:
        return "order 42"

    agent = Agent(
        FunctionModel(respond),
        name="support",
        output_type=int,
        toolsets=[toolset],
        capabilities=[AirflowDurability(keep_until_task_succeeds=False)],
    )

    with journal_module.journal_scope(journal_module.DurableJournal(memory_storage, runs_can_opt_out=True)):
        first = agent.run_sync("go")
        agent.run_sync("and again", message_history=first.all_messages())

    assert memory_storage.entries == {}


def _delegate_to(inner: Agent[object, str]) -> Agent[object, str]:
    """An agent that opted out, whose tool runs ``inner``."""

    def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
            return ModelResponse(parts=[TextPart("done")])
        return ModelResponse(parts=[ToolCallPart("delegate", {})])

    toolset = FunctionToolset(id="delegation")

    @toolset.tool_plain
    async def delegate() -> str:
        return (await inner.run("go")).output

    return Agent(
        FunctionModel(respond),
        name="lead",
        toolsets=[toolset],
        capabilities=[AirflowDurability(keep_until_task_succeeds=False)],
    )


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="the task state store needs Airflow >= 3.3")
@pytest.mark.usefixtures("listener_manager")
class TestTaskJournalAcrossAttempts:
    @pytest.fixture
    def run_dag(self, session):
        """Run a function as a ``@task``, or an operator, through its attempts; return its state and the journal keys left."""

        def run(work: Any, *, retries: int = 1) -> tuple[Any, list[str]]:
            from airflow.models.task_state_store import TaskStateStoreModel

            from tests_common.test_utils.dag import sync_dag_to_db

            task_args: dict[str, Any] = {
                "task_id": "work",
                "retries": retries,
                "retry_delay": datetime.timedelta(0),
            }
            with DAG("task_journal", schedule=None, start_date=datetime.datetime(2026, 1, 1)) as dag:
                if isinstance(work, type):
                    work(**task_args)
                else:
                    task(**task_args)(work)()
            sync_dag_to_db(dag, session=session)
            session.commit()

            dag_run = dag.test()

            session.expire_all()
            [ti] = dag_run.get_task_instances(session=session)
            keys = session.scalars(
                select(TaskStateStoreModel.key).where(TaskStateStoreModel.dag_id == dag.dag_id)
            )
            return ti.state, [key for key in keys if key.startswith(DURABLE_KEY_PREFIX)]

        clear_db_runs()
        clear_db_dags()
        yield run
        clear_db_runs()
        clear_db_dags()

    def test_a_task_that_fails_after_the_agent_answered_replays_the_whole_run(self, run_dag):
        desk, answers = _Desk(), []

        def work() -> None:
            _start_new_process()
            answers.append(desk.ask())
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert answers == ["k=42 (answer 2)", "k=42 (answer 2)"]
        assert desk.model_calls == 2
        assert desk.lookups == ["k"]
        assert keys_left == []

    def test_a_run_that_opted_out_is_asked_again_when_the_task_fails_after_it(self, run_dag):
        desk, answers, runs_kept = _Desk(keep_until_task_succeeds=False), [], []

        def work() -> None:
            _start_new_process()
            answers.append(desk.ask())
            runs_kept.append(get_current_context()["task_state_store"].get(RUNS_KEY))
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert answers == ["k=42 (answer 2)", "k=42 (answer 4)"]
        assert desk.model_calls == 4
        assert runs_kept == [None, None]
        assert keys_left == []

    @pytest.mark.parametrize(
        ("keep_until_task_succeeds", "model_calls", "tool_calls"),
        [pytest.param(True, 2, 1, id="kept"), pytest.param(False, 4, 2, id="opted-out")],
    )
    def test_an_openai_agents_run_replays_as_a_whole_too(
        self, run_dag, close_thread_event_loop, keep_until_task_succeeds, model_calls, tool_calls
    ):
        agents = pytest.importorskip("agents")
        from airflow.providers.common.ai.durable.openai_agents import run_durably_sync
        from airflow.providers.common.ai.tools.openai_agents import AirflowTools

        from unit.common.ai.durable.test_openai_agents import NO_TRACING, _CountingTool, _ScriptedModel

        model, tool, answers = _ScriptedModel(), _CountingTool(), []

        def work() -> None:
            agent = agents.Agent(name="analyst", model=model, tools=AirflowTools(tool.tool()))
            answers.append(
                run_durably_sync(
                    agent, "go", run_config=NO_TRACING, keep_until_task_succeeds=keep_until_task_succeeds
                ).final_output
            )
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert answers == ["answer: k0=42", "answer: k0=42"]
        assert model.calls == model_calls
        assert tool.calls == tool_calls
        assert keys_left == []

    @pytest.mark.parametrize(
        ("keep_until_task_succeeds", "model_calls", "files_after_each_run"),
        [pytest.param(True, 2, [1, 1], id="kept"), pytest.param(False, 4, [0, 0], id="opted-out")],
    )
    def test_a_journal_in_object_storage_replays_and_goes_too(
        self, run_dag, monkeypatch, tmp_path, keep_until_task_succeeds, model_calls, files_after_each_run
    ):
        """What Airflow before 3.3 uses instead of the task state store."""
        monkeypatch.setattr(journal_module, "AIRFLOW_V_3_3_PLUS", False)
        monkeypatch.setattr(storage_module, "_get_base_path", lambda: ObjectStoragePath(f"file://{tmp_path}"))
        desk, files_seen = _Desk(keep_until_task_succeeds=keep_until_task_succeeds), []

        def work() -> None:
            desk.ask()
            files_seen.append(len(list(tmp_path.iterdir())))
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, _ = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert desk.model_calls == model_calls
        assert files_seen == files_after_each_run
        assert list(tmp_path.iterdir()) == []

    def test_two_runs_of_the_same_agent_and_prompt_stay_apart(self, run_dag):
        """The second run must not replay the first one's steps, and a retry must replay each run's own."""
        desk, answers = _Desk(), []

        def work() -> None:
            answers.append([desk.ask(), desk.ask()])
            if _get_try() == 1:
                raise ConnectionError("could not write the answers")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert answers == [["k=42 (answer 2)", "k=42 (answer 4)"]] * 2
        assert desk.model_calls == 4
        assert desk.lookups == ["k", "k"]
        assert keys_left == []

    def test_a_run_that_returned_with_pending_approvals_replays(self, run_dag):
        """The run that asks for approval and the one that goes on with the answer are both kept."""
        refunds: list[int] = []
        model_calls = 0

        def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            nonlocal model_calls
            model_calls += 1
            if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
                return ModelResponse(parts=[TextPart("refunded")])
            return ModelResponse(parts=[ToolCallPart("refund", {"amount": 5})])

        def work() -> None:
            toolset = FunctionToolset(id="payments")

            @toolset.tool_plain(requires_approval=True)
            def refund(amount: int) -> str:
                refunds.append(amount)
                return "ok"

            agent = Agent(
                FunctionModel(respond),
                name="support",
                output_type=[str, DeferredToolRequests],
                toolsets=[toolset],
                capabilities=[AirflowDurability()],
            )
            asked = agent.run_sync("go")
            assert isinstance(asked.output, DeferredToolRequests)
            approved = DeferredToolResults(
                approvals={call.tool_call_id: True for call in asked.output.approvals}
            )
            answer = agent.run_sync(message_history=asked.all_messages(), deferred_tool_results=approved)
            assert answer.output == "refunded"
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert model_calls == 2
        assert refunds == [5]
        assert keys_left == []

    @pytest.mark.parametrize("keep_until_task_succeeds", [True, False])
    def test_a_run_after_a_failed_one_replays_the_first(self, run_dag, keep_until_task_succeeds):
        """The run that finished replays; the one that failed goes on from where it stopped."""
        researcher, writer = _Desk(), _Desk(keep_until_task_succeeds=keep_until_task_succeeds)

        def work() -> None:
            researcher.ask()
            writer.ask_and_fail_once()

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert (researcher.model_calls, len(researcher.lookups)) == (2, 1)
        assert len(writer.lookups) == 1
        assert keys_left == []

    def test_a_first_attempt_that_succeeds_leaves_nothing(self, run_dag):
        desk, runs_kept = _Desk(), []

        def work() -> None:
            desk.ask()
            runs_kept.append(get_current_context()["task_state_store"].get(RUNS_KEY))

        assert run_dag(work, retries=0) == (TaskInstanceState.SUCCESS, [])
        assert runs_kept == [{"runs": ["0"]}]

    def test_a_task_that_skips_itself_leaves_nothing(self, run_dag):
        desk = _Desk()

        def work() -> None:
            desk.ask()
            raise AirflowSkipException("nothing to report")

        assert run_dag(work) == (TaskInstanceState.SKIPPED, [])

    def test_a_task_out_of_retries_keeps_its_journal(self, run_dag):
        desk = _Desk()

        def work() -> None:
            desk.ask()
            raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.FAILED
        assert RUNS_KEY in keys_left
        assert desk.model_calls == 2

    def test_a_retry_that_does_not_reach_the_agent_leaves_the_journal(self, run_dag):
        """Only a process that ran an agent deletes the steps, as durable_execution.rst says."""
        desk = _Desk()

        def work() -> None:
            _start_new_process()
            if _get_try() == 1:
                desk.ask()
                raise ConnectionError("lost")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert RUNS_KEY in keys_left

    @pytest.mark.parametrize("resume_method", ["execute", "execute_complete"])
    def test_an_operator_that_resumes_asks_the_agent_again(self, run_dag, resume_method):
        """The question is the same each time, so a replay would give the answer from before the wait."""
        desk, answers = _Desk(), []

        class AskUntilReady(BaseOperator):
            def execute(self, context, event=None):
                _start_new_process()
                answers.append(desk.ask("is it ready?"))
                if len(answers) < 3:
                    raise TaskDeferred(
                        trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name=resume_method
                    )

            execute_complete = execute

        assert run_dag(AskUntilReady, retries=0) == (TaskInstanceState.SUCCESS, [])
        assert len(set(answers)) == len(answers) == 3

    @pytest.mark.parametrize("keep_until_task_succeeds", [True, False])
    @pytest.mark.parametrize("asks_another_agent_first", [False, True])
    def test_a_run_the_deferral_cut_short_goes_on_where_it_stopped(
        self, run_dag, asks_another_agent_first, keep_until_task_succeeds
    ):
        """Started over, it would charge the card again."""
        desk, answers = _Desk(), []
        billing = _Billing(
            TaskDeferred(trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete"),
            keep_until_task_succeeds=keep_until_task_succeeds,
        )

        class ChargeAndWait(BaseOperator):
            def execute(self, context):
                if asks_another_agent_first:
                    desk.ask()
                answers.append(billing.ask())

            def execute_complete(self, context, event=None):
                _start_new_process()
                billing.is_settled = True
                answers.append(billing.ask())

        state, keys_left = run_dag(ChargeAndWait, retries=0)

        assert state == TaskInstanceState.SUCCESS
        assert answers == ["paid"]
        assert (billing.charges, billing.model_calls) == (1, 3)
        assert keys_left == []

    @pytest.mark.parametrize("fails_after_the_answer", [False, True])
    @pytest.mark.parametrize("deferrals", [1, 2])
    @pytest.mark.parametrize("resume_method", ["execute", "execute_complete"])
    def test_a_run_the_deferral_cut_short_goes_on_after_another_agent(
        self, run_dag, resume_method, deferrals, fails_after_the_answer
    ):
        """The agent that runs first after the deferral must not take the place of the unfinished run."""
        desk, desk_answers, answers = _Desk(), [], []
        billing = _Billing(
            TaskDeferred(trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name=resume_method)
        )

        class AskThenCharge(BaseOperator):
            def execute(self, context, event=None):
                _start_new_process()
                desk_answers.append(desk.ask())
                billing.is_settled = len(desk_answers) > deferrals
                answers.append(billing.ask())
                if fails_after_the_answer and _get_try() == 1:
                    raise ConnectionError("could not write the answer")

            execute_complete = execute

        state, keys_left = run_dag(AskThenCharge)

        assert state == TaskInstanceState.SUCCESS
        assert (billing.charges, billing.model_calls) == (1, 3)
        # A run that had finished is asked again after a deferral.
        assert desk.model_calls == 2 * (deferrals + 1)
        if fails_after_the_answer:
            assert answers == ["paid", "paid"]
            # ``execute`` started over, so its last answer counts. Another method did not ask instead of it.
            assert desk_answers[-1] == desk_answers[-2 if resume_method == "execute" else 0]
        else:
            assert answers == ["paid"]
        assert keys_left == []

    @pytest.mark.parametrize(
        ("resume_method", "asks_first", "desk_runs"),
        [
            pytest.param("execute", lambda event: True, 2, id="execute"),
            # The first agent did not run after the deferral, so the retry replays its answer from before.
            pytest.param("execute", lambda event: event is None, 1, id="execute-skips-the-first-agent"),
            pytest.param("execute_complete", lambda event: False, 0, id="execute_complete"),
        ],
    )
    def test_an_agent_that_fails_after_the_deferral_goes_on_in_the_retry(
        self, run_dag, resume_method, asks_first, desk_runs
    ):
        """The retry finds each agent run under the number it had after the deferral."""
        desk, writer = _Desk(), _Desk()
        billing = _Billing(
            TaskDeferred(trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name=resume_method)
        )

        class AskChargeWrite(BaseOperator):
            def execute(self, context, event=None):
                _start_new_process()
                billing.is_settled = event is not None
                if asks_first(event):
                    desk.ask()
                billing.ask()
                writer.ask_and_fail_once()

            execute_complete = execute

        state, keys_left = run_dag(AskChargeWrite)

        assert state == TaskInstanceState.SUCCESS
        assert (billing.charges, billing.model_calls) == (1, 3)
        assert (len(writer.lookups), len(desk.lookups)) == (1, desk_runs)
        assert keys_left == []

    def test_an_agent_that_fails_in_another_method_goes_on_when_the_retry_gets_there(self, run_dag):
        desk, writer = _Desk(), _Desk()

        class AskWaitWrite(BaseOperator):
            def execute(self, context):
                _start_new_process()
                desk.ask()
                raise TaskDeferred(
                    trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete"
                )

            def execute_complete(self, context, event=None):
                _start_new_process()
                desk.ask()
                writer.ask_and_fail_once()

        state, keys_left = run_dag(AskWaitWrite)

        assert state == TaskInstanceState.SUCCESS
        assert len(writer.lookups) == 1
        # Asked before the deferral, which the retry replays, and after each of the two.
        assert len(desk.lookups) == 3
        assert keys_left == []

    def test_a_retry_replays_what_ran_before_the_deferral(self, run_dag):
        """The runs after the deferral are asked again, as their numbers are not kept."""
        desk, answers = _Desk(), []

        class AskWaitAsk(BaseOperator):
            def execute(self, context):
                _start_new_process()
                answers.append(desk.ask())
                raise TaskDeferred(
                    trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete"
                )

            def execute_complete(self, context, event=None):
                _start_new_process()
                answers.append(desk.ask())
                if _get_try() == 1:
                    raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(AskWaitAsk)

        assert state == TaskInstanceState.SUCCESS
        assert answers == ["k=42 (answer 2)", "k=42 (answer 4)", "k=42 (answer 2)", "k=42 (answer 6)"]
        assert keys_left == []

    def test_a_task_that_defers_after_the_agent_and_does_not_run_it_again_leaves_the_journal(self, run_dag):
        """Only a process that ran an agent deletes the steps, as durable_execution.rst says."""
        desk = _Desk()

        class AskThenWait(BaseOperator):
            def execute(self, context):
                desk.ask()
                raise TaskDeferred(
                    trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete"
                )

            def execute_complete(self, context, event=None):
                _start_new_process()

        state, keys_left = run_dag(AskThenWait, retries=0)

        assert state == TaskInstanceState.SUCCESS
        assert RUNS_KEY in keys_left
        assert desk.model_calls == 2

    @pytest.mark.parametrize("last_poke_asks", [True, False])
    def test_every_poke_of_a_rescheduled_sensor_asks_the_agent_again(self, run_dag, last_poke_asks):
        desk, answers = _Desk(), []

        class AskUntilReady(BaseSensorOperator):
            def __init__(self, **kwargs):
                super().__init__(mode="reschedule", poke_interval=0.1, **kwargs)

            def poke(self, context):
                _start_new_process()
                if len(answers) == 2 and not last_poke_asks:
                    return True
                answers.append(desk.ask("is it ready?"))
                return len(answers) == 3

        assert run_dag(AskUntilReady, retries=0) == (TaskInstanceState.SUCCESS, [])
        assert len(set(answers)) == len(answers) == (3 if last_poke_asks else 2)

    def test_a_retry_of_a_poking_sensor_asks_the_agent_again(self, run_dag):
        desk, answers = _Desk(), []

        class AskUntilReady(BaseSensorOperator):
            def __init__(self, **kwargs):
                super().__init__(mode="poke", poke_interval=0.01, **kwargs)

            def execute(self, context):
                _start_new_process()
                return super().execute(context)

            def poke(self, context):
                answers.append(desk.ask("is it ready?"))
                if len(answers) == 2:
                    raise ConnectionError("lost")
                return len(answers) == 3

        assert run_dag(AskUntilReady) == (TaskInstanceState.SUCCESS, [])
        assert len(set(answers)) == len(answers) == 3


@pytest.mark.usefixtures("listener_manager")
class TestCurrentJournalRetention:
    """Which journals wait for the listener, on every Airflow version."""

    @pytest.mark.usefixtures("task_storage")
    def test_a_plain_task_keeps_its_steps_after_a_run(self):
        journal, _ = open_task_journal()

        assert journal.clean_up_after_run is False

    @pytest.mark.usefixtures("task_storage")
    @pytest.mark.parametrize(
        "ti_fields",
        [
            pytest.param({"index": 0}, id="iteration"),
            pytest.param({"test_mode": True}, id="test-mode"),
            pytest.param({"task": BaseSensorOperator(task_id="t", mode="poke")}, id="poking-sensor"),
            pytest.param(
                {"task": BaseSensorOperator(task_id="t", mode="reschedule")}, id="rescheduled-sensor"
            ),
            *(
                pytest.param(
                    {
                        "task": AgentOperator(
                            task_id="t",
                            prompt="p",
                            llm_conn_id="c",
                            durable=durable,
                            capabilities=[AirflowDurability(name="analyst")],
                        )
                    },
                    id=f"capability-given-to-agent-operator-durable-{durable}",
                )
                for durable in (None, False)
            ),
        ],
    )
    def test_a_journal_not_kept_until_success_deletes_each_run_as_it_ends(self, ti_fields):
        journal, _ = open_task_journal(**ti_fields)

        assert journal.clean_up_after_run is True
        assert not get_listener_manager().pm.is_registered(_durable_journal_listener)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_2_PLUS, reason="tasks have a listener manager of their own from Airflow 3.2"
    )
    @pytest.mark.usefixtures("task_storage")
    def test_opening_a_journal_registers_the_listener_for_the_task_only(self):
        """A listener in the core manager would stop Dags that use ``end_from_trigger=True`` from loading."""
        open_task_journal()

        assert get_listener_manager().pm.is_registered(_durable_journal_listener)
        assert get_core_listener_manager().has_listeners is False

    def test_two_threads_of_a_resumed_task_share_a_journal_but_no_run(self, memory_storage: MemoryStorage):
        """Both threads start the same agent, and only one of them may go on with the unfinished run."""
        first_step = {"name": "model", "kind": "model", "fingerprint": "f", "payload": "recorded"}
        memory_storage.save_step(RUNS_KEY, {"runs": ["0"]})
        memory_storage.save_step(build_step_key("0", 0), first_step)
        ti = SimpleNamespace(id="ti-1", try_number=1, task=SimpleNamespace(), next_method="execute")
        meetings = {name: threading.Barrier(2) for name in ("open", "register", "take over")}

        def meet(name: str) -> None:
            # Lets a second thread catch up, if nothing keeps it out of the same code. If something
            # does, the wait ends on its own, so the outcome does not depend on the timing.
            with suppress(threading.BrokenBarrierError):
                meetings[name].wait(timeout=0.5)

        def build_task_storage(context):
            meet("open")
            return memory_storage

        plugin_manager = get_listener_manager().pm
        register, load_step = plugin_manager.register, memory_storage.load_step

        def register_after_meeting(*args, **kwargs):
            meet("register")
            return register(*args, **kwargs)

        def load_after_meeting(key: str):
            if key == build_step_key("0", 0):
                meet("take over")
            return load_step(key)

        started = threading.Barrier(2)

        def run_agent(_: int) -> tuple[DurableJournal | None, str, bool]:
            started.wait(timeout=10)
            journal = journal_module.current_journal()
            assert journal is not None
            started.wait(timeout=10)
            durable_run = journal.start_run()
            step = durable_run.claim("model", kind="model", fingerprint="f")
            if not step.replayed:
                step.record("answer")
            return journal, durable_run.key, step.replayed

        with (
            mock.patch.object(
                journal_module, "get_current_context", autospec=True, return_value={"task_instance": ti}
            ),
            mock.patch.object(journal_module, "build_task_storage", new=build_task_storage),
            mock.patch.object(plugin_manager, "register", new=register_after_meeting),
            mock.patch.object(memory_storage, "load_step", new=load_after_meeting),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            (one, *one_run), (other, *other_run) = pool.map(run_agent, range(2))

        assert one is other
        assert plugin_manager.is_registered(_durable_journal_listener)
        [taken_over, new] = sorted([one_run, other_run])
        assert taken_over == ["0", True]
        assert new[0] in ("1", "2")
        assert new[1] is False
        assert memory_storage.entries[RUNS_KEY] == {"runs": ["0", new[0]]}

    @pytest.mark.parametrize(
        ("ti_fields", "first_number"),
        [
            pytest.param({"_ti_context_from_server": SimpleNamespace(next_method=None)}, 0, id="started"),
            pytest.param(
                {"_ti_context_from_server": SimpleNamespace(next_method="resume_with_input")},
                0,
                id="request-input",
            ),
            pytest.param(
                {"_ti_context_from_server": SimpleNamespace(next_method="execute_complete")},
                11,
                id="resumed",
            ),
            pytest.param(
                {"_ti_context_from_server": SimpleNamespace(next_method="execute")},
                0,
                id="resumed-in-execute",
            ),
            pytest.param({"next_method": None}, 0, id="airflow-2-started"),
            pytest.param({"next_method": "execute_complete"}, 11, id="airflow-2-resumed"),
        ],
    )
    def test_only_a_task_resumed_in_another_method_numbers_its_runs_after_the_earlier_ones(
        self, task_storage: MemoryStorage, ti_fields, first_number
    ):
        task_storage.save_step(RUNS_KEY, {"runs": ["0", "9", "10", "10.0.1"]})
        task_storage.save_step(build_run_meta_key("10"), {"completed": True})

        journal, _ = open_task_journal(**ti_fields)

        assert journal.next_run_number == first_number

    @pytest.mark.parametrize(
        "last_run_entry",
        [
            # A killed worker leaves none.
            pytest.param(None, id="no-entry"),
            # What a run that failed leaves, in 1.3.0 too.
            pytest.param({"diverge_from": None, "high_water": 4, "paused": False}, id="failed"),
        ],
    )
    @pytest.mark.parametrize(
        "task_fields",
        [
            pytest.param({}, id="plain-task"),
            pytest.param(
                {
                    "task": AgentOperator(
                        task_id="t", prompt="p", llm_conn_id="c", capabilities=[AirflowDurability()]
                    )
                },
                id="capability-given-to-agent-operator",
            ),
        ],
    )
    def test_a_resumed_task_goes_on_with_an_unfinished_run_once_its_first_step_comes_back(
        self, task_storage: MemoryStorage, task_fields, last_run_entry
    ):
        task_storage.save_step(RUNS_KEY, {"runs": ["0", "1", "1.2.1", "2"]})
        for number in ("0", "2"):
            task_storage.save_step(build_run_meta_key(number), {"completed": True})
        # Whether a run started inside the unfinished one succeeded does not matter.
        task_storage.save_step(build_run_meta_key("1.2.1"), {"completed": True})
        for number in ("0", "1", "2"):
            task_storage.save_step(
                build_step_key(number, 0),
                {"name": "model", "kind": "model", "fingerprint": "f", "payload": f"answer {number}"},
            )
        if last_run_entry is not None:
            task_storage.save_step(build_run_meta_key("1"), last_run_entry)

        journal, _ = open_task_journal(
            _ti_context_from_server=SimpleNamespace(next_method="execute_complete"), **task_fields
        )
        started = []
        # Another name or fingerprint is another run, and the unfinished run is gone on with only once.
        for name, fingerprint in (("model", "g"), ("other", "f"), ("model", "f"), ("model", "f")):
            durable_run = journal.start_run()
            step = durable_run.claim(name, kind="model", fingerprint=fingerprint)
            started.append((durable_run.key, step.payload))

        assert started == [("3", None), ("4", None), ("1", "answer 1"), ("5", None)]
        assert task_storage.entries[RUNS_KEY] == {"runs": ["0", "1", "1.2.1", "2", "3", "4", "5"]}

    @pytest.mark.parametrize(
        ("name", "fingerprint", "key", "deleted"),
        [
            pytest.param("model", "0", "0", ["0", "0.1.1"], id="same-agent-again"),
            pytest.param("other", "o", "0", ["0", "0.1.1"], id="another-agent"),
            pytest.param("model", "1", "1", [], id="goes-on-with-another-run"),
        ],
    )
    def test_a_task_resumed_in_execute_deletes_a_finished_run_once_its_number_is_taken(
        self, task_storage: MemoryStorage, name, fingerprint, key, deleted
    ):
        known = ["0", "0.1.1", "1", "1.2.1"]
        task_storage.save_step(RUNS_KEY, {"runs": known})
        task_storage.save_step(RUN_ID_KEY, {"run_id": "kept"})
        for run_key in known:
            task_storage.save_step(build_step_key(run_key, 0), {"name": "model", "fingerprint": run_key})
        for run_key in ("0", "1.2.1"):
            task_storage.save_step(build_run_meta_key(run_key), {"completed": True})
        before = dict(task_storage.entries)

        journal, _ = open_task_journal(next_method="execute")
        durable_run = journal.start_run()
        assert task_storage.entries == before

        durable_run.claim(name, kind="model", fingerprint=fingerprint)

        assert durable_run.key == key
        gone = {k for run_key in deleted for k in (build_step_key(run_key, 0), build_run_meta_key(run_key))}
        assert set(task_storage.entries) == set(before) - gone
        # The run that took the number is listed anew.
        assert set(task_storage.entries[RUNS_KEY]["runs"]) == {*known} - {*deleted} | {key}

    @pytest.mark.usefixtures("task_storage")
    def test_runs_that_start_the_same_stay_apart_when_an_earlier_one_defers_the_task_again(self):
        charges = []

        def charge_customers(process: str, next_method: str | None, *, waits_for: str | None) -> list[str]:
            journal, _ = open_task_journal(id=process, next_method=next_method)
            answers = []
            for customer in ("c1", "c2", "c3"):
                durable_run = journal.start_run()
                step = durable_run.claim("charge", kind="tool", fingerprint="f")
                if not step.replayed:
                    charges.append(customer)
                    step.record(customer)
                if customer == waits_for:
                    durable_run.fail(TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute"))
                    break
                durable_run.complete()
                answers.append(step.payload if step.replayed else customer)
            return answers

        charge_customers("started", None, waits_for="c3")
        charge_customers("resumed", "execute", waits_for="c1")
        answers = charge_customers("resumed again", "execute", waits_for=None)

        assert answers == ["c1", "c2", "c3"]
        # The first two had finished before a deferral, so each is asked again once.
        assert charges == ["c1", "c2", "c3", "c1", "c2"]

    @pytest.mark.parametrize(
        ("asked", "keys"),
        [
            pytest.param(
                [("desk", "a"), ("billing", "b"), ("writer", "w")], ["0", "1", "2"], id="same-order"
            ),
            pytest.param([("billing", "b"), ("writer", "w")], ["1", "2"], id="first-agent-skipped"),
            # Under the same number, where the retry looks for it.
            pytest.param(
                [("desk", "a"), ("billing", "changed"), ("writer", "w")],
                ["0", "1", "2"],
                id="unfinished-agent-asked-something-else",
            ),
            pytest.param(
                [("desk", "a"), ("extra", "e"), ("billing", "b"), ("writer", "w")],
                ["0", "2", "1", "3"],
                id="another-agent-before-the-unfinished-one",
            ),
        ],
    )
    def test_a_task_resumed_in_execute_numbers_its_runs_as_a_retry_does(
        self, task_storage: MemoryStorage, asked, keys
    ):
        task_storage.save_step(RUNS_KEY, {"runs": ["0", "1"]})
        task_storage.save_step(build_run_meta_key("0"), {"completed": True})
        for key, name, fingerprint in (("0", "desk", "a"), ("1", "billing", "b")):
            task_storage.save_step(
                build_step_key(key, 0),
                {"name": name, "kind": "model", "fingerprint": fingerprint, "payload": "before"},
            )
        journal, _ = open_task_journal(id="resumed", next_method="execute")
        started = []
        for name, fingerprint in asked:
            durable_run = journal.start_run()
            step = durable_run.claim(name, kind="model", fingerprint=fingerprint)
            assert step.replayed is ((name, fingerprint) == ("billing", "b"))
            if not step.replayed:
                step.record("after")
            started.append(durable_run.key)

        assert started == keys
        if keys == ["0", "1", "2"]:
            journal, _ = open_task_journal(id="retry")
            for name, fingerprint in asked:
                assert journal.start_run().claim(name, kind="model", fingerprint=fingerprint).replayed

    @pytest.mark.parametrize("fingerprint", ["f", None])
    @pytest.mark.parametrize("claim_order", [(0, 1, 2), (2, 1, 0)])
    @pytest.mark.usefixtures("task_storage")
    def test_runs_that_start_the_same_are_told_apart_by_their_order_in_execute(
        self, claim_order, fingerprint
    ):
        """Such as one agent and one prompt for several customers, who are only in ``deps``."""

        def start(process: str, next_method: str | None) -> list[DurableRun]:
            journal, _ = open_task_journal(id=process, next_method=next_method)
            return [journal.start_run(fingerprint_input=lambda: "charge the customer") for _ in range(3)]

        for number, durable_run in enumerate(start("started", None)):
            durable_run.claim("model", kind="model", fingerprint=fingerprint).record(number)
            if number == 0:
                durable_run.complete()
            else:
                durable_run.fail(TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute"))

        durable_runs = start("resumed", "execute")
        payloads = {
            number: durable_runs[number].claim("model", kind="model", fingerprint=fingerprint).payload
            for number in claim_order
        }

        # The first one had finished, so it is asked again.
        assert payloads == {0: None, 1: 1, 2: 2}
        assert [durable_run.key for durable_run in durable_runs] == ["0", "1", "2"]

    @pytest.mark.usefixtures("task_storage")
    def test_an_unfinished_run_goes_on_when_the_finished_one_before_it_is_skipped_in_execute(self):
        """Their first step has no fingerprint, so what each was asked tells them apart, also once finished."""
        journal, _ = open_task_journal(id="started")
        for document in ("first", "second"):
            durable_run = journal.start_run(fingerprint_input=lambda document=document: document)
            durable_run.claim("discover", kind="other", fingerprint=None).record(document)
            if document == "first":
                durable_run.complete()
            else:
                durable_run.fail(TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute"))

        journal, _ = open_task_journal(id="resumed", next_method="execute")
        durable_run = journal.start_run(fingerprint_input=lambda: "second")

        assert durable_run.claim("discover", kind="other", fingerprint=None).payload == "second"

    @pytest.mark.parametrize(
        ("before", "after", "keys"),
        [
            pytest.param(["b"], ["c", "b"], ["1", "0"], id="first"),
            pytest.param(["a", "b"], ["a", "c", "b"], ["0", "2", "1"], id="between"),
        ],
    )
    @pytest.mark.usefixtures("task_storage")
    def test_another_agent_does_not_replace_the_unfinished_one_when_all_steps_have_one_name(
        self, before, after, keys
    ):
        """As in the OpenAI Agents SDK, where every run starts with a step named ``model``."""
        journal, _ = open_task_journal(id="started")
        for agent in before:
            durable_run = journal.start_run(agent_name=agent)
            durable_run.claim("model", kind="model", fingerprint=agent).record(agent)
            if agent == "b":
                durable_run.fail(TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute"))
            else:
                durable_run.complete()

        journal, _ = open_task_journal(id="resumed", next_method="execute")
        started = []
        for agent in after:
            durable_run = journal.start_run(agent_name=agent)
            step = durable_run.claim("model", kind="model", fingerprint=agent)
            assert step.replayed is (agent == "b")
            started.append(durable_run.key)

        assert started == keys

    def test_a_run_started_before_the_unfinished_one_goes_on_keeps_its_number(
        self, task_storage: MemoryStorage
    ):
        """The agents run at the same time, and a retry numbers them in the order they start."""
        task_storage.save_step(RUNS_KEY, {"runs": ["0"]})
        task_storage.save_step(build_step_key("0", 0), {"name": "b", "kind": "model", "fingerprint": "f"})
        journal, _ = open_task_journal(next_method="execute")

        unfinished, second = journal.start_run(), journal.start_run()
        unfinished.claim("b", kind="model", fingerprint="f")
        third = journal.start_run()
        third.claim("third", kind="model", fingerprint="f")
        second.claim("second", kind="model", fingerprint="f")

        assert (unfinished.key, second.key, third.key) == ("0", "1", "2")

    @pytest.mark.parametrize(
        ("name", "fingerprint_input", "is_same_run"),
        [
            pytest.param("discover", lambda: "second document", True, id="same-input"),
            pytest.param("discover", lambda: "first document", False, id="other-input"),
            pytest.param("discover", lambda: None, False, id="input-without-fingerprint"),
            pytest.param("other", lambda: "second document", False, id="other-name"),
        ],
    )
    @pytest.mark.usefixtures("task_storage")
    def test_a_first_step_without_a_fingerprint_is_told_apart_by_what_the_agent_is_asked(
        self, name, fingerprint_input, is_same_run
    ):
        journal, _ = open_task_journal(id="started")
        durable_run = journal.start_run(fingerprint_input=lambda: "second document")
        durable_run.claim("discover", kind="other", fingerprint=None).record("tools")
        durable_run.fail(TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute"))

        journal, _ = open_task_journal(id="resumed", next_method="execute_complete")
        durable_run = journal.start_run(fingerprint_input=fingerprint_input)
        step = durable_run.claim(name, kind="other", fingerprint=None)

        assert (durable_run.key, step.replayed) == (("0", True) if is_same_run else ("1", False))

    @pytest.mark.usefixtures("task_storage")
    def test_a_run_whose_first_step_deferred_the_task_goes_on_where_it_stopped(self):
        """That step recorded nothing, unlike the call that ran alongside it and the agent that call ran."""

        def start(process: str, next_method: str | None) -> tuple[DurableRun, JournalStep, JournalStep]:
            journal, _ = open_task_journal(id=process, next_method=next_method)
            durable_run = journal.start_run()
            wait = durable_run.claim("wait", kind="tool", fingerprint="w")
            return durable_run, wait, durable_run.claim("charge", kind="tool", fingerprint="c")

        durable_run, _, charge = start("started", None)
        with charge.executing():
            nested_run = durable_run.journal.start_run()
        charge.record("charged")
        assert nested_run.key == "0.1.1"
        durable_run.fail(TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute"))

        durable_run, wait, charge = start("resumed", "execute")

        assert durable_run.key == "0"
        assert (wait.replayed, charge.payload) == (False, "charged")
        with charge.executing():
            assert durable_run.journal.start_run().key == "0.1.1"

    @pytest.mark.usefixtures("task_storage")
    def test_an_agent_that_discovers_its_tools_first_goes_on_with_its_own_run(self):
        """Every run of the agent starts with the same discovery, so only the prompt tells them apart."""
        charges: list[str] = []
        is_settled = False

        def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            results = [p for m in messages for p in m.parts if isinstance(p, ToolReturnPart)]
            if len(results) == 2:
                return ModelResponse(parts=[TextPart("paid")])
            [invoice] = [p.content for p in messages[0].parts if isinstance(p, UserPromptPart)]
            return ModelResponse(parts=[ToolCallPart("wait" if results else "charge", {"invoice": invoice})])

        def build_tools(ctx) -> FunctionToolset:
            toolset = FunctionToolset(id="billing")

            @toolset.tool_plain
            def charge(invoice: str) -> str:
                charges.append(invoice)
                return "charged"

            @toolset.tool_plain
            def wait(invoice: str) -> str:
                if invoice == "second" and not is_settled:
                    raise TaskDeferred(trigger=mock.sentinel.trigger, method_name="execute")
                return "settled"

            return toolset

        def pay(process: str, next_method: str | None) -> None:
            journal, _ = open_task_journal(id=process, next_method=next_method)
            agent = Agent(
                FunctionModel(respond),
                name="billing",
                toolsets=[DynamicToolset(build_tools, id="billing")],
                capabilities=[AirflowDurability()],
            )
            with journal_module.journal_scope(journal):
                for invoice in ("first", "second"):
                    assert agent.run_sync(invoice).output == "paid"

        with pytest.raises(TaskDeferred):
            pay("started", None)
        is_settled = True
        pay("resumed", "execute")

        assert charges.count("second") == 1

    def test_a_completed_run_is_noted_once(self, task_storage: MemoryStorage):
        for ti_id in ("ti-1", "ti-2"):
            journal, _ = open_task_journal(id=ti_id)
            durable_run = journal.start_run()
            step = durable_run.claim("model", kind="model", fingerprint="f")
            if not step.replayed:
                step.record("answer")
            durable_run.complete()

        assert task_storage.saves().count(build_run_meta_key("0")) == 1

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="a task can wait for input from Airflow 3.3")
    @pytest.mark.usefixtures("task_storage")
    def test_a_completed_run_that_pauses_again_in_a_retry_goes_on_where_it_stopped(self):
        """Its tool that waits runs on every attempt, so the retry waits again before it is done replaying."""
        billing = _Billing(
            TaskAwaitingInput(method_name="execute_complete"), wait_metadata={"airflow": False}
        )

        def ask(process: str, next_method: str | None) -> str:
            journal, _ = open_task_journal(
                id=process, _ti_context_from_server=SimpleNamespace(next_method=next_method)
            )
            with journal_module.journal_scope(journal):
                return billing.ask()

        for attempt in ("first", "retry"):
            billing.is_settled = False
            with pytest.raises(TaskAwaitingInput):
                ask(f"{attempt}-started", None)
            billing.is_settled = True
            # The first attempt fails after this answer.
            assert ask(f"{attempt}-resumed", "execute_complete") == "paid"

        assert (billing.charges, billing.model_calls) == (1, 3)

    @pytest.mark.usefixtures("task_storage")
    def test_a_completed_run_that_fails_in_a_retry_no_longer_counts_as_completed(self):
        journal, _ = open_task_journal(id="first")
        durable_run = journal.start_run()
        durable_run.claim("model", kind="model", fingerprint="f").record("answer")
        durable_run.complete()

        journal, _ = open_task_journal(id="retry")
        durable_run = journal.start_run()
        assert durable_run.is_completed()
        durable_run.claim("model", kind="model", fingerprint="f")
        durable_run.fail(ConnectionError("lost"))

        journal, _ = open_task_journal(id="next-retry")
        assert not journal.start_run().is_completed()

    @pytest.mark.usefixtures("task_storage")
    def test_a_completed_run_that_pauses_and_succeeds_in_a_retry_counts_as_completed(self):
        for process in ("first", "retry"):
            journal, _ = open_task_journal(id=process)
            durable_run = journal.start_run()
            step = durable_run.claim("model", kind="model", fingerprint="f")
            if not step.replayed:
                step.record("answer")
            durable_run.pause()
            durable_run.complete()

        journal, _ = open_task_journal(id="next-retry")
        assert journal.start_run().is_completed()

    def test_a_run_that_opted_out_is_deleted_alone_among_the_runs_of_a_task(
        self, task_storage: MemoryStorage
    ):
        def attempt(ti_id: str) -> list[tuple[str, bool]]:
            journal, _ = open_task_journal(id=ti_id)
            runs = []
            for keep_until_task_succeeds in (False, True):
                durable_run = journal.start_run()
                step = durable_run.claim("model", kind="model", fingerprint="f")
                if not step.replayed:
                    step.record("answer")
                durable_run.finish(keep_until_task_succeeds=keep_until_task_succeeds)
                runs.append((durable_run.key, step.replayed))
            return runs

        assert attempt("first") == [("0", False), ("1", False)]
        assert set(task_storage.entries) == {RUNS_KEY, build_step_key("1", 0), build_run_meta_key("1")}
        assert task_storage.entries[RUNS_KEY] == {"runs": ["1"]}
        # The run that stayed keeps its number, so the retry finds it there.
        assert attempt("retry") == [("0", False), ("1", True)]

    @pytest.mark.parametrize(
        ("outer_keeps", "inner_keeps", "runs_left"),
        [
            pytest.param(False, True, [], id="outer-opted-out"),
            pytest.param(False, False, [], id="both-opted-out"),
            pytest.param(True, False, ["0"], id="inner-opted-out"),
        ],
    )
    def test_a_run_that_opted_out_takes_the_runs_started_inside_it(
        self, task_storage: MemoryStorage, outer_keeps, inner_keeps, runs_left
    ):
        journal, _ = open_task_journal()
        outer = journal.start_run()
        step = outer.claim("delegate", kind="tool", fingerprint="o")
        with step.executing():
            inner = journal.start_run()
            inner.claim("model", kind="model", fingerprint="i").record("answer")
            inner.finish(keep_until_task_succeeds=inner_keeps)
        step.record("done")

        outer.finish(keep_until_task_succeeds=outer_keeps)

        left = {
            key for run in runs_left for key in (build_step_key(run, 0), build_run_meta_key(run), RUNS_KEY)
        }
        assert set(task_storage.entries) == left
        assert task_storage.entries.get(RUNS_KEY, {"runs": []}) == {"runs": runs_left}

    def test_a_run_that_opted_out_takes_an_inner_run_an_earlier_attempt_left(
        self, task_storage: MemoryStorage
    ):
        """The retry replays the tool call, so the agent it ran never starts again."""
        journal, _ = open_task_journal(id="first")
        outer = journal.start_run()
        step = outer.claim("delegate", kind="tool", fingerprint="o")
        with step.executing():
            journal.start_run().claim("model", kind="model", fingerprint="i").record("answer")
        step.record("done")
        outer.fail(ConnectionError("lost"))

        journal, _ = open_task_journal(id="retry")
        outer = journal.start_run()
        assert outer.claim("delegate", kind="tool", fingerprint="o").replayed
        outer.finish(keep_until_task_succeeds=False)

        assert task_storage.entries == {}

    def test_a_run_that_opted_out_is_not_deleted_again_when_the_task_succeeds(
        self, task_storage: MemoryStorage
    ):
        journal, ti = open_task_journal()
        for _ in range(3):
            durable_run = journal.start_run()
            durable_run.claim("model", kind="model", fingerprint="f").record("answer")
            durable_run.finish(keep_until_task_succeeds=False)
        task_storage.calls.clear()

        journal_module._delete_ended_task_journal(ti)

        assert task_storage.calls == [("delete", [RUN_ID_KEY])]

    def test_a_replayed_run_that_now_opts_out_is_deleted(self, task_storage: MemoryStorage):
        """The Dag changed between the attempts: the old steps replay once, then go."""
        replayed = []
        for ti_id, keep_until_task_succeeds in (("first", True), ("retry", False)):
            journal, _ = open_task_journal(id=ti_id)
            durable_run = journal.start_run()
            step = durable_run.claim("model", kind="model", fingerprint="f")
            if not step.replayed:
                step.record("answer")
            durable_run.finish(keep_until_task_succeeds=keep_until_task_succeeds)
            replayed.append(step.replayed)

        assert replayed == [False, True]
        assert task_storage.entries == {}

    def test_a_task_that_opened_no_journal_deletes_none(self, task_storage: MemoryStorage):
        journal, _ = open_task_journal(id="ti-1")
        journal.start_run()
        entries = dict(task_storage.entries)
        assert entries
        task_storage.calls.clear()

        journal_module._delete_ended_task_journal(SimpleNamespace(id="ti-2", task=SimpleNamespace()))

        assert task_storage.entries == entries
        assert task_storage.calls == []

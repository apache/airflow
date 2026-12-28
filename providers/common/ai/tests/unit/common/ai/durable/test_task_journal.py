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
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest
from pydantic_ai import Agent, DeferredToolRequests, DeferredToolResults
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.toolsets import FunctionToolset
from sqlalchemy import select

from airflow.listeners.listener import get_listener_manager as get_core_listener_manager
from airflow.providers.common.ai.durable import (
    AirflowDurability,
    journal as journal_module,
    storage as storage_module,
)
from airflow.providers.common.ai.durable.base import DURABLE_KEY_PREFIX, RUNS_KEY, build_run_meta_key
from airflow.providers.common.ai.durable.listener import durable_journal_listener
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
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_3_PLUS
from unit.common.ai.durable.task_journal import open_task_journal

if AIRFLOW_V_3_3_PLUS:
    from airflow.sdk.exceptions import TaskAwaitingInput

if TYPE_CHECKING:
    from unit.common.ai.durable.memory_storage import MemoryStorage


class _Desk:
    """A pydantic-ai agent factory whose model asks for one ``lookup``, then answers; it counts both."""

    def __init__(self) -> None:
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
            capabilities=[AirflowDurability()],
        )

    def ask(self, prompt: str = "go") -> str:
        return self.build().run_sync(prompt).output


class _Billing:
    """An agent factory whose model charges a card, waits in a tool until the charge is settled, then answers."""

    def __init__(self, wait_signal: BaseException, *, wait_metadata: dict[str, Any] | None = None) -> None:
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
            capabilities=[AirflowDurability()],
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
    if plugin_manager.is_registered(durable_journal_listener):
        plugin_manager.unregister(durable_journal_listener)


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

    def test_an_openai_agents_run_replays_as_a_whole_too(self, run_dag, close_thread_event_loop):
        agents = pytest.importorskip("agents")
        from airflow.providers.common.ai.durable.openai_agents import run_durably_sync
        from airflow.providers.common.ai.tools.openai_agents import AirflowTools

        from unit.common.ai.durable.test_openai_agents import NO_TRACING, _CountingTool, _ScriptedModel

        model, tool, answers = _ScriptedModel(), _CountingTool(), []

        def work() -> None:
            agent = agents.Agent(name="analyst", model=model, tools=AirflowTools(tool.tool()))
            answers.append(run_durably_sync(agent, "go", run_config=NO_TRACING).final_output)
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, keys_left = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert answers == ["answer: k0=42", "answer: k0=42"]
        assert model.calls == 2
        assert tool.calls == 1
        assert keys_left == []

    def test_a_journal_in_object_storage_replays_and_goes_too(self, run_dag, monkeypatch, tmp_path):
        """What Airflow before 3.3 uses instead of the task state store."""
        monkeypatch.setattr(journal_module, "AIRFLOW_V_3_3_PLUS", False)
        monkeypatch.setattr(storage_module, "_get_base_path", lambda: ObjectStoragePath(f"file://{tmp_path}"))
        desk, files_seen = _Desk(), []

        def work() -> None:
            desk.ask()
            files_seen.append(len(list(tmp_path.iterdir())))
            if _get_try() == 1:
                raise ConnectionError("could not write the answer")

        state, _ = run_dag(work)

        assert state == TaskInstanceState.SUCCESS
        assert desk.model_calls == 2
        assert files_seen == [1, 1]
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

    def test_a_run_after_a_failed_one_replays_the_first(self, run_dag):
        """The run that finished replays; the one that failed goes on from where it stopped."""
        researcher, writer = _Desk(), _Desk()

        def work() -> None:
            researcher.ask()
            agent = writer.build()

            @agent.output_validator
            def reach_the_store(output: str) -> str:
                if _get_try() == 1:
                    raise ConnectionError("lost")
                return output

            agent.run_sync("write")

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

    def test_an_operator_that_resumes_asks_the_agent_again(self, run_dag):
        """The question is the same each time, so a replay would give the answer from before the wait."""
        desk, answers = _Desk(), []

        class AskUntilReady(BaseOperator):
            def execute(self, context):
                self._ask_or_wait()

            def execute_complete(self, context, event=None):
                _start_new_process()
                self._ask_or_wait()

            def _ask_or_wait(self):
                answers.append(desk.ask("is it ready?"))
                if len(answers) < 3:
                    raise TaskDeferred(
                        trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete"
                    )

        assert run_dag(AskUntilReady, retries=0) == (TaskInstanceState.SUCCESS, [])
        assert len(set(answers)) == len(answers) == 3

    @pytest.mark.parametrize("asks_another_agent_first", [False, True])
    def test_a_run_the_deferral_cut_short_goes_on_where_it_stopped(self, run_dag, asks_another_agent_first):
        """Started over, it would charge the card again."""
        desk, answers = _Desk(), []
        billing = _Billing(
            TaskDeferred(trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete")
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
        assert not get_listener_manager().pm.is_registered(durable_journal_listener)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_2_PLUS, reason="tasks have a listener manager of their own from Airflow 3.2"
    )
    @pytest.mark.usefixtures("task_storage")
    def test_opening_a_journal_registers_the_listener_for_the_task_only(self):
        """A listener in the core manager would stop Dags that use ``end_from_trigger=True`` from loading."""
        open_task_journal()

        assert get_listener_manager().pm.is_registered(durable_journal_listener)
        assert get_core_listener_manager().has_listeners is False

    def test_two_threads_can_register_the_listener_at_once(self, monkeypatch):
        plugin_manager = get_listener_manager().pm
        register = plugin_manager.register

        def register_slowly(*args, **kwargs):
            time.sleep(0.05)
            return register(*args, **kwargs)

        monkeypatch.setattr(plugin_manager, "register", register_slowly)
        barrier = threading.Barrier(2)

        def register_listener() -> None:
            barrier.wait(timeout=10)
            journal_module._register_listener()

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(register_listener) for _ in range(2)]

        assert [future.exception() for future in futures] == [None, None]
        assert plugin_manager.is_registered(durable_journal_listener)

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
            pytest.param({"next_method": None}, 0, id="airflow-2-started"),
            pytest.param({"next_method": "execute_complete"}, 11, id="airflow-2-resumed"),
        ],
    )
    def test_only_a_task_resumed_in_another_method_skips_the_earlier_runs(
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
    def test_a_resumed_task_goes_on_with_a_last_run_that_did_not_succeed(
        self, task_storage: MemoryStorage, task_fields, last_run_entry
    ):
        task_storage.save_step(RUNS_KEY, {"runs": ["0", "1", "1.2.1"]})
        task_storage.save_step(build_run_meta_key("0"), {"completed": True})
        # Whether a run started inside the last one succeeded does not matter.
        task_storage.save_step(build_run_meta_key("1.2.1"), {"completed": True})
        if last_run_entry is not None:
            task_storage.save_step(build_run_meta_key("1"), last_run_entry)

        journal, _ = open_task_journal(
            _ti_context_from_server=SimpleNamespace(next_method="execute_complete"), **task_fields
        )

        assert journal.next_run_number == 1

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

    def test_a_task_that_opened_no_journal_deletes_none(self, task_storage: MemoryStorage):
        journal, _ = open_task_journal(id="ti-1")
        journal.start_run()
        entries = dict(task_storage.entries)
        assert entries
        task_storage.calls.clear()

        journal_module.delete_ended_task_journal(SimpleNamespace(id="ti-2", task=SimpleNamespace()))

        assert task_storage.entries == entries
        assert task_storage.calls == []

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
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest
from pydantic_ai import Agent, DeferredToolRequests, DeferredToolResults
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.toolsets import FunctionToolset
from sqlalchemy import select

from airflow.providers.common.ai.durable import (
    AirflowDurability,
    journal as journal_module,
    storage as storage_module,
)
from airflow.providers.common.ai.durable.base import DURABLE_KEY_PREFIX, RUNS_KEY
from airflow.providers.common.ai.durable.journal import DurableJournal, current_journal
from airflow.providers.common.ai.durable.listener import DurableJournalListener, durable_journal_listener
from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.plugins.model_panel import ModelPanelPlugin
from airflow.providers.common.compat.sdk import (
    DAG,
    AirflowSkipException,
    BaseOperator,
    BaseSensorOperator,
    ObjectStoragePath,
    TaskDeferred,
    get_current_context,
    task,
)
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from unit.common.ai.durable.memory_storage import MemoryStorage


@pytest.fixture(autouse=True)
def _no_journal_of_another_test(monkeypatch):
    monkeypatch.setattr(journal_module, "_task_journal", None)


@pytest.fixture
def registered_listener(listener_manager):
    """Register the listener as the plugin does; other tests clear the listeners of the process."""
    listener_manager(durable_journal_listener)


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


def _get_try() -> int:
    return get_current_context()["ti"].try_number


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="the task state store needs Airflow >= 3.3")
@pytest.mark.usefixtures("registered_listener")
class TestTaskJournalAcrossAttempts:
    @pytest.fixture
    def run_dag(self, session):
        """Run a function as a ``@task``, or an operator, through its attempts; return its state and the journal keys left."""

        def run(work: Any, *, retries: int = 1) -> tuple[Any, list[str]]:
            from airflow.models.task_state_store import TaskStateStoreModel

            from tests_common.test_utils.dag import sync_dag_to_db

            task_args = {"task_id": "work", "retries": retries, "retry_delay": datetime.timedelta(0)}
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

    def test_a_retry_that_does_not_reach_the_agent_deletes_the_journal(self, run_dag):
        """Given that the retry's process imported the journal, as a Dag file's own import does."""
        desk = _Desk()

        def work() -> None:
            if _get_try() == 1:
                desk.ask()
                raise ConnectionError("lost")

        assert run_dag(work) == (TaskInstanceState.SUCCESS, [])

    def test_a_task_that_defers_after_the_agent_deletes_the_journal(self, run_dag):
        """The process that resumes the task runs no agent, so it holds no journal of its own."""
        from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger

        desk = _Desk()

        class AskThenWait(BaseOperator):
            def execute(self, context):
                desk.ask()
                raise TaskDeferred(
                    trigger=TimeDeltaTrigger(datetime.timedelta(0)), method_name="execute_complete"
                )

            def execute_complete(self, context, event=None):
                # As in a real deployment, where a new process resumes the task.
                journal_module._task_journal = None

        assert run_dag(AskThenWait, retries=0) == (TaskInstanceState.SUCCESS, [])
        assert desk.model_calls == 2

    @pytest.mark.parametrize("last_poke_asks", [True, False])
    def test_every_poke_of_a_rescheduled_sensor_asks_the_agent_again(self, run_dag, last_poke_asks):
        desk, answers = _Desk(), []

        class AskUntilReady(BaseSensorOperator):
            def __init__(self, **kwargs):
                super().__init__(mode="reschedule", poke_interval=0.1, **kwargs)

            def poke(self, context):
                # As in a real deployment, where every poke is a new process.
                journal_module._task_journal = None
                if len(answers) == 2 and not last_poke_asks:
                    return True
                answers.append(desk.ask("is it ready?"))
                return len(answers) == 3

        assert run_dag(AskUntilReady, retries=0) == (TaskInstanceState.SUCCESS, [])
        assert len(set(answers)) == len(answers) == (3 if last_poke_asks else 2)

    def test_a_failed_delete_does_not_fail_the_task(self, run_dag):
        desk = _Desk()

        def work() -> None:
            desk.ask()

        with mock.patch.object(
            DurableJournal, "cleanup", autospec=True, side_effect=OSError("gone")
        ) as cleanup:
            state, _ = run_dag(work)

        cleanup.assert_called_once()
        assert state == TaskInstanceState.SUCCESS


class TestCurrentJournalRetention:
    """Which journals wait for the listener, on every Airflow version."""

    @pytest.fixture
    def storage(self, memory_storage):
        with mock.patch.object(
            journal_module, "build_task_storage", autospec=True, return_value=memory_storage
        ):
            yield memory_storage

    @staticmethod
    def _open_journal(**ti_fields: Any) -> tuple[DurableJournal | None, SimpleNamespace]:
        ti = SimpleNamespace(**{"id": "ti-1", "try_number": 1, "task": SimpleNamespace(), **ti_fields})
        with mock.patch.object(
            journal_module, "get_current_context", autospec=True, return_value={"task_instance": ti}
        ):
            return current_journal(), ti

    def test_the_plugin_registers_the_listener(self):
        assert durable_journal_listener in ModelPanelPlugin.listeners

    @pytest.mark.usefixtures("registered_listener", "storage")
    def test_a_plain_task_keeps_its_steps_after_a_run(self):
        journal, _ = self._open_journal()

        assert journal is not None
        assert journal.clean_up_after_run is False

    @pytest.mark.usefixtures("registered_listener", "storage")
    @pytest.mark.parametrize(
        "ti_fields",
        [{"index": 0}, {"test_mode": True}, {"task": SimpleNamespace(reschedule=True)}],
        ids=["iteration", "test-mode", "rescheduled-sensor"],
    )
    def test_a_task_the_listener_does_not_serve_deletes_each_run_as_it_ends(self, ti_fields):
        journal, _ = self._open_journal(**ti_fields)

        assert journal is not None
        assert journal.clean_up_after_run is True

    @pytest.mark.usefixtures("storage")
    def test_without_the_listener_each_run_is_deleted_as_it_ends(self, listener_manager):
        journal, _ = self._open_journal()

        assert journal is not None
        assert journal.clean_up_after_run is True

    @pytest.mark.usefixtures("registered_listener")
    @pytest.mark.parametrize("hook", ["on_task_instance_success", "on_task_instance_skipped"])
    @pytest.mark.parametrize(
        ("previous_state", "is_kept"),
        [(TaskInstanceState.RUNNING, False), (None, True)],
        ids=["ran", "marked"],
    )
    def test_the_listener_deletes_the_journal_of_a_task_that_ran(
        self, storage: MemoryStorage, hook, previous_state, is_kept
    ):
        journal, ti = self._open_journal()
        assert journal is not None
        journal.start_run()

        getattr(DurableJournalListener(), hook)(previous_state=previous_state, task_instance=ti)

        assert bool(storage.entries) is is_kept

    def test_the_listener_does_not_import_the_journal_for_a_task_that_never_used_it(self, monkeypatch):
        monkeypatch.delitem(sys.modules, journal_module.__name__)

        DurableJournalListener().on_task_instance_success(
            previous_state=TaskInstanceState.RUNNING, task_instance=SimpleNamespace()
        )

        assert journal_module.__name__ not in sys.modules

    @pytest.mark.parametrize(
        ("ti_fields", "is_looked_up"),
        [
            ({}, False),
            ({"try_number": 2}, True),
            ({"_ti_context_from_server": SimpleNamespace(next_method="execute_complete")}, True),
            ({"try_number": 2, "task": AgentOperator(task_id="t", prompt="p", llm_conn_id="c")}, False),
            # No context from a server, and a deferral it resumed from is cleared by now.
            ({"_ti_context_from_server": None, "next_method": None}, True),
        ],
        ids=["first-attempt", "retry", "resumed", "agent-operator", "airflow-2"],
    )
    def test_the_store_is_read_only_where_an_earlier_process_may_have_left_steps(
        self, storage: MemoryStorage, ti_fields, is_looked_up
    ):
        DurableJournal(storage).start_run()
        storage.calls.clear()
        ti = SimpleNamespace(
            **{
                "id": "ti-9",
                "try_number": 1,
                "task": SimpleNamespace(),
                "get_template_context": dict,
                "_ti_context_from_server": SimpleNamespace(next_method=None),
                **ti_fields,
            }
        )

        journal_module.delete_ended_task_journal(ti)

        assert bool(storage.calls) is is_looked_up
        assert (storage.entries == {}) is is_looked_up

    @pytest.mark.parametrize(("cache_path", "is_looked_up"), [("", False), ("file:///tmp/journal", True)])
    def test_before_airflow_3_3_the_journal_is_looked_up_only_where_one_can_be_kept(
        self, storage: MemoryStorage, monkeypatch, cache_path, is_looked_up
    ):
        """Otherwise every task that succeeds would log that its journal could not be deleted."""
        monkeypatch.setattr(journal_module, "AIRFLOW_V_3_3_PLUS", False)
        ti = SimpleNamespace(id="ti-9", try_number=2, task=SimpleNamespace())

        with conf_vars({("common.ai", "durable_cache_path"): cache_path}):
            journal_module.delete_ended_task_journal(ti)

        assert bool(storage.calls) is is_looked_up

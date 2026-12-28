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

import copy
import json
from datetime import timedelta
from types import MappingProxyType, SimpleNamespace
from unittest.mock import MagicMock, call, patch

import httpx2
import pytest
from openai import OpenAI
from openai.pagination import SyncCursorPage
from openai.types.beta.agent_session import AgentSession, Outcome
from openai.types.beta.agents.sessions.outcome_evaluation import Error, OutcomeEvaluation
from openai.types.beta.agents.sessions.turn import Turn
from openai.types.beta.session_turn_error import SessionTurnError
from openai.types.beta.token_usage import TokenUsage

from airflow.providers.common.compat.sdk import DAG, AirflowException, TaskDeferred
from airflow.providers.openai.exceptions import OpenAIAgentSessionError
from airflow.providers.openai.hooks.openai import OpenAIHook
from airflow.providers.openai.operators.agent import OpenAIAgentSessionOperator
from airflow.providers.openai.triggers.agent import OpenAIAgentSessionTrigger
from airflow.serialization.helpers import serialize_template_field


@pytest.fixture
def hook():
    hook = OpenAIHook()
    with OpenAI(api_key="test") as client:
        hook.conn = MagicMock(spec=client)
        yield hook


@pytest.mark.parametrize("status", ["queued", "in_progress", "waiting", "completed", "failed", "cancelled"])
def test_poll_turn_status(hook, status):
    hook.conn.beta.agents.sessions.retrieve.return_value = AgentSession.model_construct(
        status="idle", required_actions=[], error=None
    )
    hook.conn.beta.agents.sessions.turns.list.return_value.data = [
        Turn.model_construct(id="turn", status=status, error=None, usage=None)
    ]
    result = hook.poll_agent_session("session")
    if status in {"queued", "in_progress", "waiting"}:
        assert result is None
    else:
        assert result["status"] == ("success" if status == "completed" else "error")
        assert result["turn_id"] == "turn"
    hook.conn.beta.agents.sessions.turns.list.assert_called_once_with("session", order="asc", limit=1)


def test_idle_without_visible_turn_keeps_waiting(hook):
    hook.conn.beta.agents.sessions.retrieve.return_value = AgentSession.model_construct(
        status="idle", required_actions=[], error=None
    )
    hook.conn.beta.agents.sessions.turns.list.return_value.data = []
    assert hook.poll_agent_session("session") is None


@pytest.mark.parametrize(
    ("status", "actions", "expected"),
    [
        ("failed", [], "error"),
        ("requires_action", [SimpleNamespace(type="function_call")], "error"),
        ("requires_action", [SimpleNamespace(type="environment_connection")], None),
    ],
)
def test_poll_session_failure_and_required_actions(hook, status, actions, expected):
    hook.conn.beta.agents.sessions.retrieve.return_value = AgentSession.model_construct(
        status=status, required_actions=actions, error="Environment failed"
    )
    hook.conn.beta.agents.sessions.turns.list.return_value.data = []
    result = hook.poll_agent_session("session")
    assert (result["status"] if result else None) == expected


def test_create_and_cancel_sdk_payload(hook):
    hook.create_agent_session(input="Hello", environment={"type": "none"}, agent_id="agent")
    hook.conn.beta.agents.sessions.create.assert_called_once_with(
        input="Hello", environment={"type": "none"}, agent_id="agent", stream=False
    )
    hook.cancel_agent_session("session")
    hook.conn.beta.agents.sessions.events.create.assert_called_once_with(
        "session", events=[{"type": "agent.session.input.cancel"}]
    )


@pytest.fixture
def operator():
    operator = OpenAIAgentSessionOperator(
        task_id="agent",
        input="Hello",
        environment={"type": "none"},
        agent_id="agent",
        do_xcom_push=False,
    )
    operator.hook = MagicMock(spec=OpenAIHook)
    operator.hook.create_agent_session.return_value = AgentSession.model_construct(id="session")
    return operator


def test_sync_completion(operator):
    operator.hook.poll_agent_session.return_value = {"status": "success", "session_id": "session"}
    assert operator.execute({}) == "session"
    operator.hook.cancel_agent_session.assert_not_called()


def test_deferral_roundtrip(operator):
    operator.deferrable = True
    with pytest.raises(TaskDeferred) as exc:
        operator.execute({})
    assert exc.value.kwargs == {"session_id": "session"}
    path, kwargs = exc.value.trigger.serialize()
    assert path.endswith(".OpenAIAgentSessionTrigger")
    assert OpenAIAgentSessionTrigger(**kwargs).serialize() == (path, kwargs)
    operator.hook.cancel_agent_session.assert_not_called()
    assert (
        operator.execute_complete({}, {"status": "success", "session_id": "session"}, session_id="session")
        == "session"
    )


@pytest.mark.parametrize("event", [None, {}, {"status": "success", "session_id": "other"}])
def test_invalid_event_cancels_owned_session(operator, event):
    with pytest.raises(AirflowException, match="Invalid"):
        operator.execute_complete({}, event, session_id="session")
    operator.hook.cancel_agent_session.assert_called_once_with("session")


@pytest.mark.parametrize("status", ["error", "timeout"])
def test_deferred_failure_cancels(operator, status):
    with pytest.raises(AirflowException, match="Failed"):
        operator.execute_complete(
            {}, {"status": status, "session_id": "session", "message": "Failed"}, session_id="session"
        )
    operator.hook.cancel_agent_session.assert_called_once_with("session")


def test_sync_poll_exception_cancels_and_preserves_error(operator):
    operator.hook.poll_agent_session.side_effect = RuntimeError("Read failed")
    operator.hook.cancel_agent_session.side_effect = RuntimeError("Cancel failed")
    with patch("airflow.providers.openai.operators.agent.time.sleep", autospec=True) as sleep:
        with pytest.raises(RuntimeError, match="Read failed"):
            operator.execute({})
    assert operator.hook.poll_agent_session.call_count == OpenAIHook.MAX_CONSECUTIVE_POLL_FAILURES
    assert sleep.call_count == OpenAIHook.MAX_CONSECUTIVE_POLL_FAILURES - 1


def test_sync_transient_poll_failure_recovers_without_cancelling(operator):
    operator.hook.poll_agent_session.side_effect = [
        RuntimeError("Read failed"),
        None,
        RuntimeError("Read failed again"),
        {"status": "success", "session_id": "session"},
    ]
    with patch("airflow.providers.openai.operators.agent.time.sleep", autospec=True):
        assert operator.execute({}) == "session"
    operator.hook.cancel_agent_session.assert_not_called()


def test_deferral_timeout_is_capped_by_execution_timeout(operator):
    operator.deferrable = True
    operator.execution_timeout = timedelta(seconds=60)
    with pytest.raises(TaskDeferred) as exc:
        operator.execute({})
    assert exc.value.timeout == timedelta(seconds=60)


def test_deferral_timeout_defaults_to_operator_timeout(operator):
    operator.deferrable = True
    with pytest.raises(TaskDeferred) as exc:
        operator.execute({})
    assert exc.value.timeout == timedelta(seconds=operator.timeout + operator.poll_interval + 60)


def test_sync_timeout_cancels(operator):
    with patch(
        "airflow.providers.openai.operators.agent.time.monotonic", side_effect=[0, 3601], autospec=True
    ):
        with pytest.raises(AirflowException, match="timed out"):
            operator.execute({})
    operator.hook.cancel_agent_session.assert_called_once_with("session")


@pytest.mark.parametrize(
    ("name", "value"), [("timeout", 0), ("poll_interval", -1), ("timeout", float("inf"))]
)
def test_invalid_wait_configuration(name, value):
    with pytest.raises(ValueError, match=name):
        OpenAIAgentSessionOperator(task_id="agent", input="Hi", environment={}, **{name: value})


@pytest.mark.parametrize("reserved", ["input", "environment", "agent_id", "stream"])
def test_reserved_kwargs_rejected_before_creation(operator, reserved):
    operator.session_kwargs = {reserved: "bad"}
    with pytest.raises(ValueError, match="Reserved"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


@pytest.mark.parametrize("agent", [None, "gpt-6-astra", ["gpt-6-astra"]])
def test_non_dict_agent_rejected_with_value_error(operator, agent):
    operator.agent_id = None
    operator.session_kwargs = {"agent": agent}
    with pytest.raises(ValueError, match="agent"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


@pytest.mark.parametrize(
    ("status", "error", "expected"),
    [
        ("cancelled", None, "Agent turn turn cancelled"),
        (
            "failed",
            SessionTurnError.model_construct(code="usage_limit_exceeded", message="Add credits."),
            "Agent turn turn failed (usage_limit_exceeded): Add credits.",
        ),
    ],
)
def test_failed_turn_message_formats_error(hook, status, error, expected):
    hook.conn.beta.agents.sessions.retrieve.return_value = AgentSession.model_construct(
        status="idle", required_actions=[], error=None
    )
    hook.conn.beta.agents.sessions.turns.list.return_value.data = [
        Turn.model_construct(id="turn", status=status, error=error, usage=None)
    ]
    assert hook.poll_agent_session("session")["message"] == expected


def test_real_sdk_request_and_response_contract():
    requests = []
    turn_reads = 0

    def respond(request):
        nonlocal turn_reads
        requests.append(request)
        assert request.headers["OpenAI-Beta"] == "agents=v1"
        if request.url.path.endswith("/events"):
            return httpx2.Response(204)
        if request.url.path.endswith("/turns"):
            turn_reads += 1
            return httpx2.Response(
                200,
                json={
                    "object": "list",
                    "has_more": False,
                    "data": []
                    if turn_reads == 1
                    else [
                        {
                            "id": "turn",
                            "session_id": "session",
                            "agent_id": "agent",
                            "object": "agent.session.turn",
                            "created_at": 0,
                            "status": "completed",
                            "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5},
                        }
                    ],
                },
            )
        return httpx2.Response(
            200,
            json={"id": "session", "status": "idle", "required_actions": [], "error": None},
        )

    with OpenAI(api_key="test", http_client=httpx2.Client(transport=httpx2.MockTransport(respond))) as client:
        hook = OpenAIHook()
        hook.conn = client
        session = hook.create_agent_session(input="Hello", environment={"type": "none"}, agent_id="agent")
        assert session.id == "session"
        assert hook.poll_agent_session(session.id) is None
        result = hook.poll_agent_session(session.id)
        assert result["status"] == "success"
        assert result["usage"]["total_tokens"] == 5
        hook.cancel_agent_session(session.id)
    assert json.loads(requests[0].content) == {
        "input": "Hello",
        "environment": {"type": "none"},
        "agent_id": "agent",
        "stream": False,
    }
    assert json.loads(requests[-1].content) == {"events": [{"type": "agent.session.input.cancel"}]}
    assert dict(requests[2].url.params) == {"order": "asc", "limit": "1"}


def test_usage_is_recorded_with_attempt(operator):
    operator.do_xcom_push = True
    push = MagicMock(spec=lambda **kwargs: None)
    context = {"ti": SimpleNamespace(xcom_push=push, try_number=2)}
    event = {"status": "success", "session_id": "session", "turn_id": "turn", "usage": {"total_tokens": 5}}
    assert operator.execute_complete(context, event, session_id="session") == "session"
    push.assert_any_call(key="turn_id", value="turn")
    push.assert_any_call(key="usage", value={"total_tokens": 5, "try_number": 2})
    assert event["usage"] == {"total_tokens": 5}


def test_usage_failure_does_not_mask_agent_failure(operator):
    operator.do_xcom_push = True
    push = MagicMock(spec=lambda **kwargs: None, side_effect=RuntimeError("XCom unavailable"))
    context = {"ti": SimpleNamespace(xcom_push=push, try_number=1)}
    with pytest.raises(AirflowException, match="Agent failed"):
        operator.execute_complete(
            context,
            {
                "status": "error",
                "session_id": "session",
                "turn_id": "turn",
                "message": "Agent failed",
            },
            session_id="session",
        )
    operator.hook.cancel_agent_session.assert_called_once_with("session")


def test_sync_failed_turn_cancels_once(operator):
    operator.hook.poll_agent_session.return_value = {
        "status": "error",
        "session_id": "session",
        "message": "Agent failed",
    }
    with pytest.raises(AirflowException, match="Agent failed"):
        operator.execute({})
    operator.hook.cancel_agent_session.assert_called_once_with("session")


OUTCOME = {"model": "gpt-6-astra", "input": "The report cites a source.", "max_iterations": 3}


def _evaluation(status="completed", verdict=None, error=None, feedback=None, turn_id="turn"):
    return OutcomeEvaluation.model_construct(
        outcome_id="outc",
        status=status,
        verdict=verdict,
        error=error,
        feedback=feedback,
        turn_id=turn_id,
    )


def _turn(status, turn_id="turn", subagent_id=None, usage=None):
    return Turn.model_construct(id=turn_id, status=status, subagent_id=subagent_id, error=None, usage=usage)


def _mock_outcome_session(hook, *, turns, evaluations=(), outcome=None, usage=None):
    sessions = hook.conn.beta.agents.sessions
    sessions.retrieve.return_value = AgentSession.model_construct(
        status="idle", required_actions=[], error=None, outcome=outcome, usage=usage
    )
    page = MagicMock(spec=SyncCursorPage)
    page.__iter__.return_value = turns
    sessions.turns.list.return_value = page
    sessions.outcome_evaluations.list.return_value.data = list(evaluations)
    return sessions


def _poll_outcome(hook, **kwargs):
    return hook.poll_agent_session("session", outcome_max_iterations=3, **kwargs)


@pytest.mark.parametrize(
    ("evaluations", "expected_status", "expected_fragments"),
    [
        pytest.param([_evaluation(verdict="pass")], "success", [], id="pass"),
        pytest.param(
            [_evaluation(verdict="pass")] + [_evaluation(verdict="needs_revision")] * 2,
            "success",
            [],
            id="pass-after-revisions",
        ),
        pytest.param(
            [_evaluation("failed", error=Error.model_construct(code="bad_model", message="No model."))],
            "error",
            ["outc", "bad_model", "No model."],
            id="failed",
        ),
        pytest.param([_evaluation("failed")], "error", ["outc"], id="failed-without-error"),
        pytest.param([_evaluation("interrupted")], "error", ["outc", "interrupted"], id="interrupted"),
        pytest.param(
            [_evaluation(verdict="needs_revision", feedback="Add a source.")]
            + [_evaluation(verdict="needs_revision")] * 2,
            "error",
            ["outc", "3 evaluation", "Add a source."],
            id="last-needs-revision",
        ),
        pytest.param(
            [_evaluation(verdict="needs_revision")] * 3,
            "error",
            ["outc", "3 evaluation"],
            id="last-needs-revision-without-feedback",
        ),
        pytest.param([_evaluation(verdict="needs_revision")] * 2, None, [], id="revision-remaining"),
        pytest.param([_evaluation("queued")], None, [], id="queued"),
        pytest.param([_evaluation("in_progress")], None, [], id="in-progress"),
        pytest.param([_evaluation()], None, [], id="no-verdict"),
        pytest.param([], None, [], id="no-evaluation"),
    ],
)
def test_poll_outcome_verdict(hook, evaluations, expected_status, expected_fragments):
    sessions = _mock_outcome_session(hook, turns=[_turn("completed")], evaluations=evaluations)
    result = _poll_outcome(hook, outcome_id="outc")
    if expected_status is None:
        assert result is None
    else:
        assert result["status"] == expected_status
        assert result["turn_id"] == "turn"
        for fragment in expected_fragments:
            assert fragment in result["message"]
    sessions.outcome_evaluations.list.assert_called_once_with(
        "outc", session_id="session", order="desc", limit=100
    )


@pytest.mark.parametrize(
    ("evaluation", "expected_turn_id"),
    [
        pytest.param(_evaluation(verdict="pass", turn_id="evaluated"), "evaluated", id="pass"),
        pytest.param(_evaluation("failed", turn_id="evaluated"), "latest", id="failed"),
    ],
)
def test_poll_outcome_reports_turn_id(hook, evaluation, expected_turn_id):
    _mock_outcome_session(
        hook,
        turns=[_turn("completed", turn_id="latest"), _turn("completed", turn_id="evaluated")],
        evaluations=[evaluation],
    )
    assert _poll_outcome(hook, outcome_id="outc")["turn_id"] == expected_turn_id


@pytest.mark.parametrize(("status", "expected"), [("in_progress", None), ("failed", "error")])
def test_poll_outcome_revision_turn(hook, status, expected):
    sessions = _mock_outcome_session(
        hook,
        turns=[
            _turn("completed", turn_id="subagent", subagent_id="sub"),
            _turn(status, turn_id="revision"),
            _turn("completed", turn_id="first"),
        ],
        evaluations=[_evaluation(verdict="pass")],
    )
    result = _poll_outcome(hook, outcome_id="outc")
    if expected is None:
        assert result is None
    else:
        assert result["status"] == expected
        assert result["turn_id"] == "revision"
    sessions.turns.list.assert_called_once_with("session", order="desc", limit=100)
    sessions.outcome_evaluations.list.assert_not_called()


@pytest.mark.parametrize(
    ("status", "actions"),
    [("failed", []), ("requires_action", [SimpleNamespace(type="function_call")])],
    ids=["session-failed", "function-call"],
)
def test_poll_outcome_open_verdict_still_reports_session_failure(hook, status, actions):
    sessions = _mock_outcome_session(
        hook, turns=[_turn("completed")], evaluations=[_evaluation("in_progress")]
    )
    sessions.retrieve.return_value = AgentSession.model_construct(
        status=status, required_actions=actions, error=None, outcome=None, usage=None
    )
    assert _poll_outcome(hook, outcome_id="outc")["status"] == "error"


@pytest.mark.parametrize("session_has_outcome", [True, False])
def test_poll_outcome_id_falls_back_to_session(hook, session_has_outcome):
    sessions = _mock_outcome_session(
        hook,
        turns=[_turn("completed")],
        evaluations=[_evaluation(verdict="pass")],
        outcome=Outcome.model_construct(id="from-session") if session_has_outcome else None,
    )
    result = _poll_outcome(hook)
    if session_has_outcome:
        assert result["status"] == "success"
        sessions.outcome_evaluations.list.assert_called_once_with(
            "from-session", session_id="session", order="desc", limit=100
        )
    else:
        assert result is None
        sessions.outcome_evaluations.list.assert_not_called()


def test_poll_outcome_reports_session_usage(hook):
    _mock_outcome_session(
        hook,
        turns=[_turn("completed", usage=TokenUsage.model_construct(total_tokens=5))],
        evaluations=[_evaluation(verdict="pass")],
        usage=TokenUsage.model_construct(total_tokens=12),
    )
    assert _poll_outcome(hook, outcome_id="outc")["usage"]["total_tokens"] == 12


@pytest.mark.parametrize("clear_fails", [False, True])
def test_cancel_clears_outcome_first(hook, clear_fails):
    create = hook.conn.beta.agents.sessions.events.create
    if clear_fails:
        create.side_effect = [RuntimeError("Clear failed"), None]
        with pytest.raises(RuntimeError, match="Clear failed"):
            hook.cancel_agent_session("session", clear_outcome=True)
    else:
        hook.cancel_agent_session("session", clear_outcome=True)
    assert create.call_args_list == [
        call("session", events=[{"type": "agent.session.input.clear_outcome"}]),
        call("session", events=[{"type": "agent.session.input.cancel"}]),
    ]


def test_outcome_is_sent_as_set_outcome_event(operator):
    operator.outcome = OUTCOME
    operator.hook.poll_agent_session.return_value = {"status": "success", "session_id": "session"}
    operator.execute({})
    operator.hook.create_agent_session.assert_called_once_with(
        input="Hello",
        environment={"type": "none"},
        agent_id="agent",
        events=[{"type": "agent.session.input.set_outcome", "outcome": OUTCOME}],
    )


@pytest.mark.parametrize(
    ("outcome", "session_kwargs", "match"),
    [
        pytest.param("Cite a source.", {}, "must be a dict", id="not-a-dict"),
        pytest.param({}, {}, "missing required keys", id="empty"),
        pytest.param({"input": "a", "max_iterations": 3}, {}, "model", id="no-model"),
        pytest.param({"model": "m", "max_iterations": 3}, {}, "input", id="no-input"),
        pytest.param({"model": "m", "input": "a"}, {}, "max_iterations", id="no-max-iterations"),
        pytest.param({**OUTCOME, "max_iterations": "3"}, {}, "render_template_as_native_obj", id="str"),
        pytest.param({**OUTCOME, "max_iterations": True}, {}, "from 1 to 10", id="bool"),
        pytest.param({**OUTCOME, "max_iterations": 0}, {}, "from 1 to 10", id="zero"),
        pytest.param({**OUTCOME, "max_iterations": 11}, {}, "from 1 to 10", id="above-maximum"),
        pytest.param(None, {}, "outcome is None", id="none"),
        pytest.param({**OUTCOME, "input": ""}, {}, "input.*must not be empty", id="empty-input"),
        pytest.param({**OUTCOME, "input": None}, {}, "input.*must not be empty", id="none-input"),
        pytest.param({**OUTCOME, "model": ""}, {}, "model.*must not be empty", id="empty-model"),
        pytest.param(OUTCOME, {"events": []}, "events", id="with-events"),
    ],
)
def test_invalid_outcome_rejected_before_creation(operator, outcome, session_kwargs, match):
    operator.outcome = outcome
    operator.session_kwargs = session_kwargs
    with pytest.raises(ValueError, match=match):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


def _render_none_outcome():
    with DAG("test_dag", schedule=None, render_template_as_native_obj=True):
        operator = OpenAIAgentSessionOperator(
            task_id="agent",
            input="Hello",
            environment={"type": "none"},
            agent_id="agent",
            outcome="{{ params.outcome }}",
        )
    operator.render_template_fields({"params": {"outcome": None}})
    return operator


def _unmap_none_outcome():
    mapped = OpenAIAgentSessionOperator.partial(
        task_id="agent", input="Hello", environment={"type": "none"}, agent_id="agent"
    ).expand(outcome=[None])
    return mapped.unmap({"outcome": None})


@pytest.mark.parametrize(
    "build_operator",
    [
        pytest.param(_render_none_outcome, id="template"),
        pytest.param(_unmap_none_outcome, id="mapped"),
    ],
)
def test_none_outcome_from_template_or_mapping_rejected(build_operator):
    operator = build_operator()
    operator.hook = MagicMock(spec=OpenAIHook)
    with pytest.raises(ValueError, match="outcome is None"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


MESSAGE_EVENT = {
    "type": "agent.session.input.message",
    "input": [{"role": "user", "content": [{"type": "input_text", "text": "Hi"}]}],
}
SET_OUTCOME_EVENT = {"type": "agent.session.input.set_outcome", "outcome": OUTCOME}


@pytest.mark.parametrize(
    "events",
    [
        pytest.param([SET_OUTCOME_EVENT], id="only"),
        pytest.param([MESSAGE_EVENT, SET_OUTCOME_EVENT], id="after-message"),
        pytest.param([MappingProxyType(SET_OUTCOME_EVENT)], id="non-dict-mapping"),
    ],
)
def test_set_outcome_event_without_outcome_rejected(operator, events):
    operator.session_kwargs = {"events": events}
    with pytest.raises(ValueError, match="Use the outcome argument"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


@pytest.mark.parametrize(
    "build_events",
    [
        pytest.param(lambda: iter([SET_OUTCOME_EVENT]), id="iterator"),
        pytest.param(lambda: (event for event in [MESSAGE_EVENT, SET_OUTCOME_EVENT]), id="generator"),
    ],
)
def test_set_outcome_event_from_one_shot_iterable_rejected(operator, build_events):
    operator.session_kwargs = {"events": build_events()}
    with pytest.raises(ValueError, match="Use the outcome argument"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


@pytest.mark.parametrize(
    ("build_events", "expected"),
    [
        pytest.param(lambda: [MESSAGE_EVENT], [MESSAGE_EVENT], id="message"),
        pytest.param(list, [], id="empty"),
        pytest.param(lambda: None, None, id="none"),
        pytest.param(lambda: iter([MESSAGE_EVENT]), [MESSAGE_EVENT], id="iterator"),
        pytest.param(lambda: (event for event in [MESSAGE_EVENT]), [MESSAGE_EVENT], id="generator"),
    ],
)
def test_events_without_set_outcome_passed_through(operator, build_events, expected):
    operator.session_kwargs = {"events": build_events()}
    operator.hook.poll_agent_session.return_value = {"status": "success", "session_id": "session"}
    assert operator.execute({}) == "session"
    assert operator.hook.create_agent_session.call_args.kwargs["events"] == expected


@pytest.mark.parametrize(
    "outcome",
    [pytest.param(None, id="no-outcome"), pytest.param(OUTCOME, id="outcome")],
)
@pytest.mark.parametrize(
    "events",
    [
        pytest.param([SET_OUTCOME_EVENT], id="set-outcome"),
        pytest.param([MESSAGE_EVENT], id="message"),
    ],
)
def test_events_in_extra_body_rejected(operator, outcome, events):
    if outcome is not None:
        operator.outcome = outcome
    operator.session_kwargs = {"extra_body": {"events": events}}
    with pytest.raises(ValueError, match="must not contain events"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


def test_events_in_rendered_extra_body_rejected():
    with DAG("test_dag", schedule=None, render_template_as_native_obj=True):
        operator = OpenAIAgentSessionOperator(
            task_id="agent",
            input="Hello",
            environment={"type": "none"},
            agent_id="agent",
            session_kwargs={"extra_body": "{{ params.extra_body }}"},
            do_xcom_push=False,
        )
    operator.render_template_fields({"params": {"extra_body": {"events": [SET_OUTCOME_EVENT]}}})
    operator.hook = MagicMock(spec=OpenAIHook)
    with pytest.raises(ValueError, match="must not contain events"):
        operator.execute({})
    operator.hook.create_agent_session.assert_not_called()


def test_extra_body_without_events_passed_through(operator):
    operator.session_kwargs = {"extra_body": {"new_parameter": "value"}}
    operator.hook.poll_agent_session.return_value = {"status": "success", "session_id": "session"}
    assert operator.execute({}) == "session"
    assert operator.hook.create_agent_session.call_args.kwargs["extra_body"] == {"new_parameter": "value"}


def test_omitted_outcome_after_copy_and_serialization():
    operator = OpenAIAgentSessionOperator(
        task_id="agent", input="Hello", environment={"type": "none"}, agent_id="agent", do_xcom_push=False
    )
    assert serialize_template_field(operator.outcome, "outcome") == "NOTSET"
    copied = copy.deepcopy(operator)
    copied.hook = MagicMock(spec=OpenAIHook)
    copied.hook.create_agent_session.return_value = AgentSession.model_construct(id="session")
    copied.hook.poll_agent_session.return_value = {"status": "success", "session_id": "session"}
    assert copied.execute({}) == "session"
    copied.hook.create_agent_session.assert_called_once_with(
        input="Hello", environment={"type": "none"}, agent_id="agent"
    )
    copied.on_kill()
    copied.hook.cancel_agent_session.assert_called_once_with("session")


@pytest.mark.parametrize(
    ("outcome", "outcome_id", "expected_pushes"),
    [
        pytest.param(
            OUTCOME,
            "outc",
            [call(key="session_id", value="session"), call(key="outcome_id", value="outc")],
            id="outcome",
        ),
        pytest.param(OUTCOME, None, [call(key="session_id", value="session")], id="unknown-outcome-id"),
        pytest.param(None, None, [call(key="session_id", value="session")], id="no-outcome"),
    ],
)
def test_outcome_id_pushed_before_waiting(operator, outcome, outcome_id, expected_pushes):
    if outcome is not None:
        operator.outcome = outcome
    operator.do_xcom_push = True
    operator.deferrable = True
    operator.hook.create_agent_session.return_value = AgentSession.model_construct(
        id="session", outcome=Outcome.model_construct(id=outcome_id) if outcome_id else None
    )
    push = MagicMock(spec=lambda **kwargs: None)
    with pytest.raises(TaskDeferred):
        operator.execute({"ti": SimpleNamespace(xcom_push=push)})
    assert push.call_args_list == expected_pushes


@pytest.mark.parametrize(
    ("outcome", "outcome_id", "expected_message"),
    [
        pytest.param(OUTCOME, "outc", "Agent session session timed out (outcome outc)", id="outcome"),
        pytest.param(OUTCOME, None, "Agent session session timed out", id="unknown-outcome-id"),
        pytest.param(None, None, "Agent session session timed out", id="no-outcome"),
    ],
)
def test_sync_timeout_message(operator, outcome, outcome_id, expected_message):
    if outcome is not None:
        operator.outcome = outcome
    operator.hook.create_agent_session.return_value = AgentSession.model_construct(
        id="session", outcome=Outcome.model_construct(id=outcome_id) if outcome_id else None
    )
    with patch("airflow.providers.openai.operators.agent.time", autospec=True) as clock:
        clock.monotonic.side_effect = [0, 3601]
        with pytest.raises(OpenAIAgentSessionError) as exc:
            operator.execute({})
    assert str(exc.value) == expected_message


def test_outcome_failure_clears_outcome(operator):
    operator.outcome = OUTCOME
    operator.hook.poll_agent_session.return_value = {
        "status": "error",
        "session_id": "session",
        "message": "Outcome failed",
    }
    with pytest.raises(OpenAIAgentSessionError, match="Outcome failed"):
        operator.execute({})
    operator.hook.poll_agent_session.assert_called_once_with(
        "session", outcome_id=None, outcome_max_iterations=3
    )
    operator.hook.cancel_agent_session.assert_called_once_with("session", clear_outcome=True)


@pytest.mark.parametrize("outcome_id", ["outc", None])
def test_outcome_deferral_roundtrip(operator, outcome_id):
    operator.outcome = OUTCOME
    operator.deferrable = True
    operator.hook.create_agent_session.return_value = AgentSession.model_construct(
        id="session", outcome=Outcome.model_construct(id=outcome_id) if outcome_id else None
    )
    with pytest.raises(TaskDeferred) as exc:
        operator.execute({})
    path, kwargs = exc.value.trigger.serialize()
    assert (kwargs["outcome_id"], kwargs["outcome_max_iterations"]) == (outcome_id, 3)
    assert OpenAIAgentSessionTrigger(**kwargs).serialize() == (path, kwargs)


def test_outcome_is_templated():
    operator = OpenAIAgentSessionOperator(
        task_id="agent",
        input="Hello",
        environment={"type": "none"},
        agent_id="agent",
        outcome={**OUTCOME, "input": "{{ params.criteria }}"},
    )
    operator.render_template_fields({"params": {"criteria": "Cite a source."}})
    assert operator.outcome["input"] == "Cite a source."


def test_real_sdk_outcome_contract():
    requests = []
    evaluation_pages = iter(
        [
            [],
            [{"id": "eval-1", "status": "completed", "verdict": "needs_revision"}],
            [{"id": "eval-2", "status": "completed", "verdict": "pass"}],
        ]
    )
    session_body = {
        "id": "session",
        "status": "idle",
        "required_actions": [],
        "error": None,
        "outcome": {**OUTCOME, "id": "outc", "remaining_iterations": 3},
    }

    def respond(request):
        requests.append(request)
        assert request.headers["OpenAI-Beta"] == "agents=v1"
        if request.url.path.endswith("/turns"):
            turn = {"id": "turn", "session_id": "session", "status": "completed"}
            return httpx2.Response(200, json={"object": "list", "has_more": False, "data": [turn]})
        if request.url.path.endswith("/evaluations"):
            data = [
                {"outcome_id": "outc", "session_id": "session", "turn_id": "turn", "iteration": 0, **item}
                for item in next(evaluation_pages)
            ]
            return httpx2.Response(200, json={"object": "list", "has_more": False, "data": data})
        return httpx2.Response(200, json=session_body)

    with OpenAI(api_key="test", http_client=httpx2.Client(transport=httpx2.MockTransport(respond))) as client:
        hook = OpenAIHook()
        hook.conn = client
        events = [{"type": "agent.session.input.set_outcome", "outcome": OUTCOME}]
        session = hook.create_agent_session(input="Hello", environment={"type": "none"}, events=events)
        assert session.outcome.id == "outc"
        results = [_poll_outcome(hook, outcome_id=session.outcome.id) for _ in range(3)]
    assert results[:2] == [None, None]
    assert results[2]["status"] == "success"
    assert json.loads(requests[0].content) == {
        "input": "Hello",
        "environment": {"type": "none"},
        "events": events,
        "stream": False,
    }
    evaluation_request = requests[-1]
    assert evaluation_request.url.path.endswith("/agents/sessions/session/outcomes/outc/evaluations")
    assert dict(evaluation_request.url.params) == {"order": "desc", "limit": "100"}


def test_poll_outcome_finds_root_turn_on_second_page():
    turn_requests = []
    subagent_turns = [
        {"id": f"sub-{index}", "session_id": "session", "status": "completed", "subagent_id": "sub"}
        for index in range(100)
    ]
    root_turn = {"id": "root", "session_id": "session", "status": "completed"}

    def respond(request):
        if request.url.path.endswith("/turns"):
            turn_requests.append(request)
            data = subagent_turns if "after" not in request.url.params else [root_turn]
            # More pages stay on offer after the root turn, so reading past it shows up as a third request.
            has_more = request.url.params.get("after") != "root"
            return httpx2.Response(200, json={"object": "list", "has_more": has_more, "data": data})
        if request.url.path.endswith("/evaluations"):
            evaluation = {"outcome_id": "outc", "turn_id": "root", "status": "completed", "verdict": "pass"}
            return httpx2.Response(200, json={"object": "list", "has_more": False, "data": [evaluation]})
        return httpx2.Response(
            200, json={"id": "session", "status": "idle", "required_actions": [], "error": None}
        )

    with OpenAI(api_key="test", http_client=httpx2.Client(transport=httpx2.MockTransport(respond))) as client:
        hook = OpenAIHook()
        hook.conn = client
        result = _poll_outcome(hook, outcome_id="outc")

    assert (result["status"], result["turn_id"]) == ("success", "root")
    assert [dict(request.url.params) for request in turn_requests] == [
        {"order": "desc", "limit": "100"},
        {"order": "desc", "limit": "100", "after": "sub-99"},
    ]

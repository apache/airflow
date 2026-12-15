#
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
"""How the sidecar evaluates a Python retry policy on the error of a language SDK task."""

from __future__ import annotations

import signal
import time
import traceback
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import TypeAdapter
from uuid6 import uuid7

from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.sdk._shared.secrets_masker import _secrets_masker
from airflow.sdk.api.datamodels._generated import TaskInstance
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.coordinators._sidecar.comms import (
    CUT_SHORT_ERROR,
    SidecarCallDone,
    SidecarCallFailed,
    is_timeout_failure,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.retry_policy import (
    RetryPolicyError,
    SidecarEvaluateRetryPolicy,
    evaluate,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, build_decoder, read_reply
from airflow.sdk.coordinators._sidecar.task import build_task_sidecar_app
from airflow.sdk.definitions.retry_policy import (
    ChainRetryPolicy,
    ExceptionRetryPolicy,
    RetryAction,
    RetryDecision,
    RetryPolicy,
    RetryRule,
)
from airflow.sdk.exceptions import LangSdkTaskError
from airflow.sdk.execution_time import context as execution_context
from airflow.sdk.execution_time.comms import (
    ConnectionResult,
    GetConnection,
    GetVariable,
    LangSdkError,
    PythonRetryPolicyRef,
    RetryDecisionResult,
    VariableResult,
)

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_START = datetime(2024, 12, 1, 1, 0, 5, tzinfo=UTC)
_HOOK = "airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook"
_SEEN: list[dict[str, Any]] = []
_BUILT: list[str] = []


class _ScriptedPolicy(RetryPolicy):
    """Records what it is asked, and decides as it was told."""

    def __init__(
        self,
        action: str = "default",
        delay: float | None = None,
        reason: str | None = None,
        max_reschedules: int | None = None,
        timeout: float | None = None,
    ) -> None:
        _BUILT.append("scripted")
        self.decision = RetryDecision(
            action=RetryAction(action),
            retry_delay=None if delay is None else timedelta(seconds=delay),
            reason=reason,
            max_reschedules=max_reschedules,
            reschedule_timeout=None if timeout is None else timedelta(seconds=timeout),
        )

    def evaluate(self, exception, try_number, max_tries, context=None):
        _SEEN.append(
            {
                "exception": exception,
                "try_number": try_number,
                "max_tries": max_tries,
                "context": context,
                "trace": "".join(traceback.format_exception(exception)),
            }
        )
        return self.decision


class _SlowPolicy(RetryPolicy):
    def __init__(self, seconds: float = 5.0) -> None:
        self.seconds = seconds

    def evaluate(self, exception, try_number, max_tries, context=None):
        time.sleep(self.seconds)
        return RetryDecision.default()


class _ReturnsNothing(RetryPolicy):
    def evaluate(self, exception, try_number, max_tries, context=None):
        return None  # type: ignore[return-value]


class _Raises(RetryPolicy):
    def evaluate(self, exception, try_number, max_tries, context=None):
        raise ZeroDivisionError("division by zero")


class _ReadsSupervisorData(RetryPolicy):
    def evaluate(self, exception, try_number, max_tries, context=None):
        limit = context["var"]["value"].retry_limit
        conn = context["conn"].get("llm")
        return RetryDecision.retry(reason=f"{limit} {conn.host}")


class _RecordsTeam(RetryPolicy):
    def __init__(self) -> None:
        self.built_for = execution_context._current_team_name

    def evaluate(self, exception, try_number, max_tries, context=None):
        return RetryDecision.fail(
            reason=f"built for {self.built_for}, evaluated for {execution_context._current_team_name}"
        )


def scripted_factory(**kwargs: Any) -> RetryPolicy:
    _BUILT.append("factory")
    return _ScriptedPolicy(**kwargs)


def exception_rules() -> RetryPolicy:
    return ExceptionRetryPolicy(
        rules=[
            RetryRule(exception="airflow.sdk.exceptions.LangSdkTaskError", action=RetryAction.FAIL),
        ]
    )


def chain() -> RetryPolicy:
    return ChainRetryPolicy(
        [
            ExceptionRetryPolicy(rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL)]),
            ExceptionRetryPolicy(
                rules=[
                    RetryRule(
                        exception=Exception,
                        action=RetryAction.RETRY,
                        retry_delay=timedelta(seconds=30),
                        reason="any",
                    )
                ]
            ),
        ]
    )


_INSTANCE = _ScriptedPolicy(action="fail", reason="module level")
not_a_policy = "text"


def returns_text() -> str:
    return "not a policy"


def _path(name: str) -> str:
    return f"{__name__}.{name}"


@pytest.fixture(autouse=True)
def _reset():
    _SEEN.clear()
    _BUILT.clear()


@pytest.fixture
def restore_sigalrm():
    """Restore the SIGALRM handler, which a call with a timeout replaces."""
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.signal(signal.SIGALRM, previous)


@pytest.fixture
def restore_team_name():
    previous = execution_context._current_team_name
    yield
    execution_context.set_current_team_name(previous)


def _ctx() -> SidecarContext:
    return SidecarContext(xcom=BaseXCom)


def _call(
    make_ti_context,
    path: str,
    kwargs: dict[str, Any] | None = None,
    *,
    message: str = "slow down",
    error_types: list[str] | None = None,
    stack: str | None = None,
    try_number: int = 1,
    max_tries: int = 2,
    timeout_seconds: float = 60.0,
    **context,
) -> SidecarEvaluateRetryPolicy:
    return SidecarEvaluateRetryPolicy(
        error=LangSdkError(
            language="typescript",
            error_types=error_types or ["RateLimitError", "HttpError", "Error"],
            message=message,
            stack=stack,
        ),
        ref=PythonRetryPolicyRef(path=path, kwargs=kwargs or {}),
        max_tries=max_tries,
        ti=TaskInstance(
            id=uuid7(),
            task_id="t",
            dag_id="d",
            run_id="r",
            try_number=try_number,
            dag_version_id=uuid7(),
        ),
        dag_run=make_ti_context(dag_id="d", run_id="r", **context).dag_run,
        start_date=_START,
        timeout_seconds=timeout_seconds,
    )


def _scripted(make_ti_context, **decision) -> SidecarEvaluateRetryPolicy:
    return _call(make_ti_context, _path("_ScriptedPolicy"), decision)


def test_the_job_takes_the_evaluate_call():
    assert dict(router.handlers) == {SidecarEvaluateRetryPolicy: evaluate}
    assert SidecarEvaluateRetryPolicy.reply_type is RetryDecisionResult
    assert SidecarEvaluateRetryPolicy.error_type is RetryPolicyError


class TestPolicyReference:
    def test_a_class_is_built_with_the_kwargs(self, make_ti_context):
        result = evaluate(_scripted(make_ti_context, action="retry", delay=2, reason="r"), _ctx())

        assert result == RetryDecisionResult(action=RetryAction.RETRY, retry_delay_seconds=2.0, reason="r")

    def test_a_function_is_called_with_the_kwargs(self, make_ti_context):
        call = _call(make_ti_context, _path("scripted_factory"), {"action": "fail", "reason": "from factory"})

        assert evaluate(call, _ctx()) == RetryDecisionResult(action=RetryAction.FAIL, reason="from factory")
        assert _BUILT == ["factory", "scripted"]

    def test_a_module_level_instance_is_used_as_it_is(self, make_ti_context):
        call = _call(make_ti_context, _path("_INSTANCE"))

        assert evaluate(call, _ctx()) == RetryDecisionResult(action=RetryAction.FAIL, reason="module level")
        assert _BUILT == []

    def test_an_instance_takes_no_kwargs(self, make_ti_context):
        call = _call(make_ti_context, _path("_INSTANCE"), {"action": "retry"})

        with pytest.raises(ValueError, match="takes no kwargs"):
            evaluate(call, _ctx())

    def test_a_function_that_returns_no_policy_is_refused(self, make_ti_context):
        with pytest.raises(TypeError, match="instead of a RetryPolicy"):
            evaluate(_call(make_ti_context, _path("returns_text")), _ctx())

    def test_a_path_that_is_not_callable_is_refused(self, make_ti_context):
        with pytest.raises(TypeError, match="neither a retry policy nor a callable"):
            evaluate(_call(make_ti_context, _path("not_a_policy")), _ctx())

    def test_a_path_that_does_not_import_is_refused(self, make_ti_context):
        with pytest.raises(ImportError):
            evaluate(_call(make_ti_context, "no_such_module.Policy"), _ctx())

    def test_a_policy_is_built_once_for_the_life_of_the_sidecar(self, make_ti_context):
        ctx = _ctx()

        evaluate(_scripted(make_ti_context, action="retry"), ctx)
        evaluate(_scripted(make_ti_context, action="retry"), ctx)

        assert _BUILT == ["scripted"]

    def test_the_order_of_the_kwargs_does_not_make_another_policy(self, make_ti_context):
        ctx = _ctx()

        evaluate(_call(make_ti_context, _path("_ScriptedPolicy"), {"action": "retry", "delay": 1}), ctx)
        evaluate(_call(make_ti_context, _path("_ScriptedPolicy"), {"delay": 1, "action": "retry"}), ctx)

        assert _BUILT == ["scripted"]

    def test_other_kwargs_build_another_policy(self, make_ti_context):
        ctx = _ctx()

        evaluate(_scripted(make_ti_context, action="retry", delay=1), ctx)
        evaluate(_scripted(make_ti_context, action="retry", delay=2), ctx)

        assert _BUILT == ["scripted", "scripted"]

    def test_a_policy_that_failed_to_build_is_built_again(self, make_ti_context):
        ctx = _ctx()
        call = _call(make_ti_context, _path("_ScriptedPolicy"), {"action": "bogus"})

        for _ in range(2):
            with pytest.raises(ValueError, match="bogus"):
                evaluate(call, ctx)

        assert ctx.retry_policies == {}

    def test_a_restarted_sidecar_builds_the_policy_again(self, make_ti_context):
        evaluate(_scripted(make_ti_context, action="retry"), _ctx())
        evaluate(_scripted(make_ti_context, action="retry"), _ctx())

        assert _BUILT == ["scripted", "scripted"]


class TestTheError:
    def test_the_policy_gets_a_lang_sdk_task_error(self, make_ti_context):
        call = _call(
            make_ti_context,
            _path("_ScriptedPolicy"),
            message="429 too many requests",
            error_types=["RateLimitError", "Error"],
        )

        evaluate(call, _ctx())

        exception = _SEEN[0]["exception"]
        assert isinstance(exception, LangSdkTaskError)
        assert exception.language == "typescript"
        assert exception.error_types == ["RateLimitError", "Error"]
        assert str(exception) == "RateLimitError: 429 too many requests"

    def test_the_stack_is_a_note_that_the_traceback_prints(self, make_ti_context):
        call = _call(make_ti_context, _path("_ScriptedPolicy"), stack="at run (task.ts:3)")

        evaluate(call, _ctx())

        assert "at run (task.ts:3)" in _SEEN[0]["trace"]
        assert _SEEN[0]["exception"].__notes__ == ["at run (task.ts:3)"]

    def test_no_stack_adds_no_note(self, make_ti_context):
        evaluate(_call(make_ti_context, _path("_ScriptedPolicy")), _ctx())

        assert not hasattr(_SEEN[0]["exception"], "__notes__")

    def test_the_policy_gets_the_try_number_and_the_max_tries(self, make_ti_context):
        evaluate(_call(make_ti_context, _path("_ScriptedPolicy"), try_number=3, max_tries=4), _ctx())

        assert (_SEEN[0]["try_number"], _SEEN[0]["max_tries"]) == (3, 4)


class TestTheContext:
    def test_it_has_the_task_instance_and_the_dag_run(self, make_ti_context):
        call = _call(make_ti_context, _path("_ScriptedPolicy"), try_number=2, max_tries=5)

        evaluate(call, _ctx())

        context = _SEEN[0]["context"]
        ti = context["ti"]
        assert context["task_instance"] is ti
        assert (ti.dag_id, ti.task_id, ti.run_id, ti.try_number) == ("d", "t", "r", 2)
        assert ti.max_tries == 5
        assert ti.start_date == _START
        assert ti.task is None
        assert context["dag_run"] == call.dag_run
        assert context["run_id"] == "r"

    def test_it_has_the_dates_of_the_run(self, make_ti_context):
        evaluate(_call(make_ti_context, _path("_ScriptedPolicy")), _ctx())

        context = _SEEN[0]["context"]
        assert context["logical_date"] == datetime(2024, 12, 1, 1, 0, tzinfo=UTC)
        assert (context["ds"], context["ds_nodash"]) == ("2024-12-01", "20241201")
        assert context["ts"] == "2024-12-01T01:00:00+00:00"
        assert context["data_interval_start"] == datetime(2024, 12, 1, 0, 0, tzinfo=UTC)
        assert context["data_interval_end"] == datetime(2024, 12, 1, 1, 0, tzinfo=UTC)

    def test_a_run_without_a_logical_date_has_no_date_keys(self, make_ti_context):
        evaluate(_call(make_ti_context, _path("_ScriptedPolicy"), logical_date=None), _ctx())

        context = _SEEN[0]["context"]
        assert not {"logical_date", "ds", "ts", "data_interval_start"} & set(context)
        assert context["run_id"] == "r"

    @pytest.mark.parametrize("key", ["task", "dag", "params"])
    def test_it_has_no_task_dag_or_params(self, make_ti_context, key):
        evaluate(_call(make_ti_context, _path("_ScriptedPolicy")), _ctx())

        assert key not in _SEEN[0]["context"]

    def test_the_team_of_the_run_is_set_before_the_policy_is_built(self, make_ti_context, restore_team_name):
        call = _call(make_ti_context, _path("_RecordsTeam"))
        call.dag_run.team_name = "team_a"

        assert evaluate(call, _ctx()).reason == "built for team_a, evaluated for team_a"

    @pytest.mark.parametrize("multi_team", [True, False])
    def test_the_macros_follow_the_team_of_the_run(self, make_ti_context, restore_team_name, multi_team):
        call = _call(make_ti_context, _path("_ScriptedPolicy"))
        call.dag_run.team_name = "team_a"
        call.multi_team = multi_team

        evaluate(call, _ctx())

        macros = _SEEN[0]["context"]["macros"]
        assert (macros._team_name, macros._multi_team) == ("team_a", multi_team)

    def test_a_variable_and_a_connection_are_read_through_the_supervisor(
        self, make_ti_context, mock_supervisor_comms
    ):
        replies = {
            GetVariable: VariableResult(key="retry_limit", value="3"),
            GetConnection: ConnectionResult(
                conn_id="llm",
                conn_type="http",
                host="llm.example.com",
                schema=None,
                login=None,
                password=None,
                port=None,
                extra=None,
            ),
        }
        mock_supervisor_comms.send.side_effect = lambda msg: replies.get(type(msg))

        result = evaluate(_call(make_ti_context, _path("_ReadsSupervisorData")), _ctx())

        assert result.reason == "3 llm.example.com"
        mock_supervisor_comms.send.assert_any_call(GetVariable(key="retry_limit"))
        mock_supervisor_comms.send.assert_any_call(GetConnection(conn_id="llm"))


class TestTheDecision:
    @pytest.mark.parametrize(
        ("decision", "expected"),
        [
            pytest.param(
                {"action": "retry", "delay": 2.5, "reason": "backoff"},
                RetryDecisionResult(action=RetryAction.RETRY, retry_delay_seconds=2.5, reason="backoff"),
                id="retry-with-delay",
            ),
            pytest.param(
                {"action": "retry"},
                RetryDecisionResult(action=RetryAction.RETRY),
                id="retry-with-no-delay",
            ),
            pytest.param(
                {"action": "retry", "delay": -3},
                RetryDecisionResult(action=RetryAction.RETRY, retry_delay_seconds=0.0),
                id="negative-delay-of-a-retry-is-0",
            ),
            pytest.param(
                {"action": "fail", "delay": 5, "reason": "no"},
                RetryDecisionResult(action=RetryAction.FAIL, reason="no"),
                id="delay-of-a-fail-is-dropped",
            ),
            pytest.param(
                {"action": "default", "delay": 5, "reason": "no decision"},
                RetryDecisionResult(action=RetryAction.DEFAULT, reason="no decision"),
                id="delay-of-a-default-is-dropped-and-its-reason-kept",
            ),
            pytest.param(
                {"action": "reschedule", "delay": 10, "max_reschedules": 3, "timeout": 3600},
                RetryDecisionResult(
                    action=RetryAction.RESCHEDULE,
                    retry_delay_seconds=10.0,
                    max_reschedules=3,
                    reschedule_timeout_seconds=3600.0,
                ),
                id="reschedule-with-both-bounds",
            ),
            pytest.param(
                {"action": "reschedule", "timeout": 90.5},
                RetryDecisionResult(action=RetryAction.RESCHEDULE, reschedule_timeout_seconds=90.5),
                id="reschedule-with-a-timeout-only",
            ),
            pytest.param(
                {"action": "reschedule", "delay": -1, "max_reschedules": 1},
                RetryDecisionResult(
                    action=RetryAction.RESCHEDULE, retry_delay_seconds=0.0, max_reschedules=1
                ),
                id="negative-delay-of-a-reschedule-is-0",
            ),
        ],
    )
    def test_the_result_follows_the_decision(self, make_ti_context, decision, expected):
        assert evaluate(_scripted(make_ti_context, **decision), _ctx()) == expected

    @pytest.mark.enable_redact
    def test_a_secret_in_the_reason_is_masked(self, make_ti_context):
        _secrets_masker().add_mask("hunter2", None)

        result = evaluate(_scripted(make_ti_context, action="fail", reason="login hunter2 refused"), _ctx())

        assert result.reason == "login *** refused"

    def test_a_policy_that_returns_no_decision_fails_the_call(self, make_ti_context):
        with pytest.raises(TypeError, match="_ReturnsNothing returned None"):
            evaluate(_call(make_ti_context, _path("_ReturnsNothing")), _ctx())

    def test_a_policy_that_raises_fails_the_call(self, make_ti_context):
        with pytest.raises(ZeroDivisionError):
            evaluate(_call(make_ti_context, _path("_Raises")), _ctx())


class TestPoliciesOfPython:
    def test_a_rule_policy_matches_a_lang_sdk_error(self, make_ti_context):
        result = evaluate(_call(make_ti_context, _path("exception_rules")), _ctx())

        assert result == RetryDecisionResult(
            action=RetryAction.FAIL, reason="Matched rule for LangSdkTaskError"
        )

    def test_a_chain_names_the_policy_that_decided(self, make_ti_context):
        result = evaluate(_call(make_ti_context, _path("chain")), _ctx())

        assert result == RetryDecisionResult(
            action=RetryAction.RETRY,
            retry_delay_seconds=30.0,
            reason="ExceptionRetryPolicy: any (after ExceptionRetryPolicy: no decision)",
        )

    def test_a_policy_decides_from_the_text_of_the_error(self, make_ti_context):
        retry = pytest.importorskip("airflow.providers.common.ai.policies.retry")
        prompts: list[str] = []

        class _Agent:
            def run_sync(self, prompt, **kwargs):
                prompts.append(prompt)
                return SimpleNamespace(
                    output=retry.ErrorClassification(
                        category="rate_limit", should_retry=True, suggested_delay_seconds=30, reasoning="429"
                    )
                )

        call = _call(
            make_ti_context,
            "airflow.providers.common.ai.policies.retry.LLMRetryPolicy",
            {"llm_conn_id": "llm"},
            message="429 too many requests",
            error_types=["RateLimitError", "Error"],
        )

        with patch(_HOOK, autospec=True) as hook:
            hook.get_hook.return_value.create_agent.return_value = _Agent()
            result = evaluate(call, _ctx())

        assert result == RetryDecisionResult(
            action=RetryAction.RETRY, retry_delay_seconds=30.0, reason="rate_limit: 429"
        )
        assert "LangSdkTaskError: RateLimitError: 429 too many requests" in prompts[0]
        assert "attempt 1 of 3" in prompts[0]

    def test_a_policy_with_fallback_rules_matches_only_the_rules_that_name_the_lang_sdk_error(self):
        retry = pytest.importorskip("airflow.providers.common.ai.policies.retry")

        def fallback(exception_name: str) -> RetryDecision:
            policy = retry.LLMRetryPolicy(
                llm_conn_id="llm",
                fallback_rules=[RetryRule(exception=exception_name, action=RetryAction.FAIL, reason="floor")],
            )
            with patch(_HOOK, autospec=True) as hook:
                hook.get_hook.return_value.create_agent.side_effect = RuntimeError("model down")
                return policy.evaluate(
                    LangSdkTaskError("slow", language="go", error_types=["*net.OpError"]), 1, 2, None
                )

        assert fallback("builtins.Exception").action is RetryAction.FAIL
        assert fallback("airflow.sdk.exceptions.LangSdkTaskError").action is RetryAction.FAIL
        assert fallback("builtins.ConnectionError").action is RetryAction.DEFAULT


@pytest.mark.usefixtures("restore_sigalrm")
class TestTimeout:
    def test_a_policy_that_runs_past_the_timeout_gets_the_default_decision(self, make_ti_context):
        call = _call(make_ti_context, _path("_SlowPolicy"), {"seconds": 5}, timeout_seconds=0.2)

        outcome = answer_call(evaluate, call, _ctx())

        assert isinstance(outcome, SidecarCallFailed)
        assert is_timeout_failure(outcome.error)
        assert call.get_fallback(outcome.error) == RetryDecisionResult(
            action=RetryAction.DEFAULT, reason="retry policy timed out"
        )

    def test_the_sidecar_serves_the_next_call_after_a_timeout(self, make_ti_context):
        ctx = _ctx()
        slow = _call(make_ti_context, _path("_SlowPolicy"), {"seconds": 5}, timeout_seconds=0.2)
        next_call = _call(make_ti_context, _path("_SlowPolicy"), {"seconds": 0}, timeout_seconds=5)

        assert isinstance(answer_call(evaluate, slow, ctx), SidecarCallFailed)
        outcome = answer_call(evaluate, next_call, ctx)

        assert read_reply(next_call, outcome) == RetryDecisionResult(action=RetryAction.DEFAULT)  # type: ignore[arg-type]

    def test_the_call_waits_as_long_as_its_timeout(self, make_ti_context):
        call = _call(make_ti_context, _path("_ScriptedPolicy"), timeout_seconds=7.5)

        assert call.get_timeout() == 7.5


class TestFallback:
    @pytest.fixture
    def call(self, make_ti_context):
        return _call(make_ti_context, _path("_ScriptedPolicy"))

    def test_a_call_that_the_sidecar_stopped(self, call):
        error = f"SidecarEvaluateRetryPolicy did not finish within its timeout of {call.timeout_seconds}s"

        assert call.get_fallback(error) == RetryDecisionResult(
            action=RetryAction.DEFAULT, reason="retry policy timed out"
        )

    def test_a_call_that_made_the_supervisor_kill_the_sidecar(self, call):
        error = "SidecarEvaluateRetryPolicy ran 5.0s past its timeout of 60.0s"

        assert call.get_fallback(error) == RetryDecisionResult(
            action=RetryAction.DEFAULT, reason="retry policy timed out"
        )

    def test_a_call_cut_short_by_the_execution_timeout(self, call):
        assert call.get_fallback(CUT_SHORT_ERROR) == RetryDecisionResult(
            action=RetryAction.DEFAULT, reason="retry policy cut short by execution_timeout"
        )

    @pytest.mark.parametrize(
        "error",
        [
            "The Python sidecar exited before it answered",
            "The Python sidecar was stopped",
            "ZeroDivisionError: division by zero",
            "AirflowTaskTimeout: LLM call timed out",
            "TypeError: _ReturnsNothing returned None instead of a RetryDecision",
            "ValueError: X did not finish within its timeout of 3.0s",
        ],
        ids=[
            "crash",
            "stopped",
            "raise",
            "timeout-raised-by-the-policy",
            "invalid-reply",
            "raise-with-timeout-text",
        ],
    )
    def test_any_other_failure_has_no_fallback(self, call, error):
        assert call.get_fallback(error) is None


class TestTheCall:
    def test_it_goes_through_the_wire_to_the_sidecar(self, make_ti_context):
        call = _call(make_ti_context, _path("_ScriptedPolicy"), {"action": "fail"}, stack="at run")
        decoder = build_decoder(build_task_sidecar_app())

        assert decoder.validate_python(call.model_dump(mode="json")) == call

    def test_it_takes_the_task_instance_of_the_worker(self, make_ti_context):
        dto = TaskInstanceDTO(
            id=uuid7(),
            task_id="t",
            dag_id="d",
            run_id="r",
            try_number=2,
            dag_version_id=uuid7(),
            map_index=-1,
            pool_slots=1,
            queue="default",
            priority_weight=1,
            executor_config=None,
        )
        call = SidecarEvaluateRetryPolicy(
            error=LangSdkError(language="go", error_types=["*errors.errorString"], message="x"),
            ref=PythonRetryPolicyRef(path=_path("_ScriptedPolicy")),
            max_tries=1,
            ti=dto,
            dag_run=make_ti_context().dag_run,
            start_date=_START,
            timeout_seconds=1,
        )

        assert isinstance(call.ti, TaskInstance)
        assert (call.ti.id, call.ti.try_number) == (dto.id, 2)

    def test_the_reply_round_trips_through_a_sidecar_answer(self, make_ti_context):
        call = _scripted(make_ti_context, action="retry", delay=2, reason="r")

        done = answer_call(router.handlers[SidecarEvaluateRetryPolicy], call, _ctx())

        assert isinstance(done, SidecarCallDone)
        assert read_reply(call, done) == RetryDecisionResult(
            action=RetryAction.RETRY, retry_delay_seconds=2.0, reason="r"
        )

    def test_the_reply_adapter_reads_what_a_sidecar_sends(self):
        reply = TypeAdapter(SidecarEvaluateRetryPolicy.reply_type).validate_python(
            {"type": "RetryDecisionResult", "action": "default", "reason": "r"}
        )

        assert reply == RetryDecisionResult(action=RetryAction.DEFAULT, reason="r")

    def test_the_error_is_not_in_its_repr(self, make_ti_context):
        text = repr(_call(make_ti_context, _path("_ScriptedPolicy"), message="secret-token", stack="s-stack"))

        assert "secret-token" not in text
        assert "s-stack" not in text

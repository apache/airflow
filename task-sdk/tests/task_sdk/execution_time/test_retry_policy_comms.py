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
"""Tests for the retry policy messages a Lang SDK runtime exchanges with its supervisor."""

from __future__ import annotations

import traceback
from datetime import timedelta

import msgspec
import pytest
from pydantic import TypeAdapter, ValidationError

from airflow.sdk.definitions.retry_policy import RetryAction, RetryDecision
from airflow.sdk.exceptions import AirflowException, LangSdkTaskError
from airflow.sdk.execution_time.comms import (
    EvaluateRetryPolicy,
    LangSdkError,
    PythonRetryPolicyRef,
    RetryDecisionResult,
    ToSupervisor,
    ToTask,
)


def _error(**overrides) -> dict:
    return {
        "language": "typescript",
        "error_types": ["RateLimitError", "Error"],
        "message": "slow",
        **overrides,
    }


class TestLangSdkError:
    def test_keeps_every_field(self):
        error = LangSdkError(**_error(stack="at run (task.ts:3)"))

        assert error.language == "typescript"
        assert error.error_types == ["RateLimitError", "Error"]
        assert error.message == "slow"
        assert error.stack == "at run (task.ts:3)"

    def test_stack_is_optional(self):
        assert LangSdkError(**_error()).stack is None

    @pytest.mark.parametrize("language", ["typescript", "go", "java", "rust"])
    def test_language_is_a_free_string(self, language):
        assert LangSdkError(**_error(language=language)).language == language

    @pytest.mark.parametrize(
        "overrides",
        [
            pytest.param({"error_types": []}, id="no-error-types"),
            pytest.param({"error_types": ["RateLimitError", ""]}, id="empty-name"),
            pytest.param({"language": ""}, id="empty-language"),
        ],
    )
    def test_rejects_what_the_adr_rejects(self, overrides):
        with pytest.raises(ValidationError):
            LangSdkError(**_error(**overrides))

    def test_repr_leaves_out_the_message_and_stack(self):
        text = repr(LangSdkError(**_error(message="secret-token", stack="secret-stack")))

        assert "secret-token" not in text
        assert "secret-stack" not in text


class TestRetryDecisionResult:
    @pytest.mark.parametrize(
        "fields",
        [
            pytest.param({"action": RetryAction.DEFAULT}, id="default"),
            pytest.param(
                {"action": RetryAction.DEFAULT, "reason": "retry policy timed out"}, id="default-reason"
            ),
            pytest.param({"action": RetryAction.FAIL, "reason": "not transient"}, id="fail"),
            pytest.param({"action": RetryAction.RETRY}, id="retry"),
            pytest.param({"action": RetryAction.RETRY, "retry_delay_seconds": 0.0}, id="retry-zero-delay"),
            pytest.param(
                {"action": RetryAction.RETRY, "retry_delay_seconds": 2.5, "reason": "x"}, id="retry-delay"
            ),
            pytest.param({"action": RetryAction.RESCHEDULE, "max_reschedules": 3}, id="reschedule-count"),
            pytest.param(
                {"action": RetryAction.RESCHEDULE, "reschedule_timeout_seconds": 60.0},
                id="reschedule-timeout",
            ),
            pytest.param(
                {
                    "action": RetryAction.RESCHEDULE,
                    "retry_delay_seconds": 5.0,
                    "max_reschedules": 1,
                    "reschedule_timeout_seconds": 0.5,
                },
                id="reschedule-both",
            ),
        ],
    )
    def test_valid_decisions(self, fields):
        assert RetryDecisionResult(**fields).action is fields["action"]

    @pytest.mark.parametrize(
        "fields",
        [
            pytest.param({"action": RetryAction.FAIL, "retry_delay_seconds": 1.0}, id="delay-on-fail"),
            pytest.param({"action": RetryAction.DEFAULT, "retry_delay_seconds": 1.0}, id="delay-on-default"),
            pytest.param({"action": RetryAction.RETRY, "retry_delay_seconds": -1.0}, id="negative-delay"),
            pytest.param({"action": RetryAction.RETRY, "retry_delay_seconds": float("nan")}, id="nan-delay"),
            pytest.param({"action": RetryAction.RETRY, "retry_delay_seconds": float("inf")}, id="inf-delay"),
            pytest.param(
                {"action": RetryAction.RESCHEDULE, "retry_delay_seconds": -0.1, "max_reschedules": 1},
                id="negative-reschedule-delay",
            ),
            pytest.param({"action": RetryAction.RESCHEDULE}, id="reschedule-without-bound"),
            pytest.param({"action": RetryAction.RESCHEDULE, "max_reschedules": 0}, id="zero-reschedules"),
            pytest.param(
                {"action": RetryAction.RESCHEDULE, "max_reschedules": -2}, id="negative-reschedules"
            ),
            pytest.param(
                {"action": RetryAction.RESCHEDULE, "reschedule_timeout_seconds": 0.0}, id="zero-timeout"
            ),
            pytest.param(
                {"action": RetryAction.RESCHEDULE, "reschedule_timeout_seconds": -5.0}, id="negative-timeout"
            ),
            pytest.param(
                {"action": RetryAction.RESCHEDULE, "reschedule_timeout_seconds": float("inf")},
                id="inf-timeout",
            ),
            pytest.param({"action": RetryAction.RETRY, "max_reschedules": 1}, id="count-on-retry"),
            pytest.param(
                {"action": RetryAction.FAIL, "reschedule_timeout_seconds": 1.0}, id="timeout-on-fail"
            ),
            pytest.param({"action": RetryAction.DEFAULT, "max_reschedules": 1}, id="count-on-default"),
        ],
    )
    def test_invalid_decisions(self, fields):
        with pytest.raises(ValidationError):
            RetryDecisionResult(**fields)

    @pytest.mark.parametrize(
        "decision",
        [
            pytest.param(RetryDecision.retry(timedelta(seconds=2.5), reason="backoff"), id="retry"),
            pytest.param(RetryDecision.fail("no"), id="fail"),
            pytest.param(RetryDecision.default(), id="default"),
            pytest.param(
                RetryDecision.reschedule(
                    timedelta(seconds=10), max_reschedules=3, reschedule_timeout=timedelta(hours=1)
                ),
                id="reschedule",
            ),
            pytest.param(RetryDecision.reschedule(reschedule_timeout=timedelta.max), id="longest-timeout"),
        ],
    )
    def test_a_decision_survives_the_round_trip(self, decision):
        assert RetryDecisionResult.from_decision(decision).to_decision() == decision

    def test_action_is_read_by_its_python_value(self):
        assert RetryDecisionResult.model_validate({"action": "reschedule", "max_reschedules": 2}).action is (
            RetryAction.RESCHEDULE
        )

    def test_unknown_action_is_rejected(self):
        with pytest.raises(ValidationError):
            RetryDecisionResult.model_validate({"action": "ignore"})


class TestRoundTrip:
    """Both bodies survive the msgpack frame between the supervisor and a runtime."""

    @staticmethod
    def _round_trip(union, body):
        wire = msgspec.msgpack.decode(msgspec.msgpack.encode(body.model_dump(mode="json")))
        return TypeAdapter(union).validate_python(wire)

    def test_evaluate_request(self):
        request = EvaluateRetryPolicy(
            error=LangSdkError(**_error(stack="at run (task.ts:3)")),
            ref=PythonRetryPolicyRef(
                path="my_policies.llm", kwargs={"llm_conn_id": "llm", "retries": [1, None]}
            ),
        )

        assert self._round_trip(ToSupervisor, request) == request

    def test_evaluate_request_without_kwargs(self):
        request = EvaluateRetryPolicy(
            error=LangSdkError(**_error()), ref=PythonRetryPolicyRef(path="p.policy")
        )

        decoded = self._round_trip(ToSupervisor, request)

        assert decoded == request
        assert decoded.ref.kwargs == {}

    def test_decision(self):
        decision = RetryDecisionResult(
            action=RetryAction.RESCHEDULE,
            retry_delay_seconds=30.0,
            reason="no capacity",
            max_reschedules=4,
            reschedule_timeout_seconds=3600.0,
        )

        assert self._round_trip(ToTask, decision) == decision

    def test_a_decision_that_breaks_the_rules_is_rejected_on_the_wire(self):
        wire = {"type": "RetryDecisionResult", "action": "reschedule"}

        with pytest.raises(ValidationError):
            TypeAdapter(ToTask).validate_python(wire)


class TestLangSdkTaskError:
    def test_message_starts_with_the_first_error_type(self):
        exc = LangSdkTaskError(
            "rate limit hit", language="typescript", error_types=["RateLimitError", "Error"]
        )

        assert str(exc) == "RateLimitError: rate limit hit"

    def test_keeps_language_and_error_types(self):
        exc = LangSdkTaskError(
            "x", language="java", error_types=["java.io.IOException", "java.lang.Exception"]
        )

        assert exc.language == "java"
        assert exc.error_types == ["java.io.IOException", "java.lang.Exception"]

    def test_needs_an_error_type(self):
        with pytest.raises(ValueError, match="error_types"):
            LangSdkTaskError("x", language="go", error_types=[])

    def test_is_not_an_airflow_exception(self):
        assert not issubclass(LangSdkTaskError, AirflowException)

    def test_stack_note_is_printed_with_the_traceback(self):
        exc = LangSdkTaskError("boom", language="typescript", error_types=["Error"])
        exc.add_note("at run (task.ts:3)")

        printed = "".join(traceback.format_exception(exc))

        assert "LangSdkTaskError: Error: boom" in printed
        assert "at run (task.ts:3)" in printed

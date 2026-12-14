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

from datetime import timedelta
from unittest.mock import MagicMock

import pytest
import structlog

from airflow.sdk.api.datamodels._generated import TaskInstanceState
from airflow.sdk.definitions.retry_policy import (
    ChainRetryPolicy,
    ExceptionRetryPolicy,
    RetryAction,
    RetryAfterPolicy,
    RetryDecision,
    RetryPolicy,
    RetryRule,
)
from airflow.sdk.execution_time.task_runner import (
    _evaluate_retry_policy,
    _handle_current_task_failed,
)

log = structlog.get_logger("test")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_mock_ti(policy=None, try_number=1, max_tries=3, should_retry=True, ti_context=True):
    """Create a mock RuntimeTaskInstance for retry policy tests."""
    ti = MagicMock()
    ti.task.retry_policy = policy
    ti.try_number = try_number
    ti.rendered_map_index = None
    ti.dag_id = "test_dag"
    ti.task_id = "test_task"
    ti.task.__class__.__name__ = "PythonOperator"
    if ti_context:
        ti._ti_context_from_server = MagicMock()
        ti._ti_context_from_server.max_tries = max_tries
        ti._ti_context_from_server.should_retry = should_retry
    else:
        ti._ti_context_from_server = None
    return ti


# ---------------------------------------------------------------------------
# RetryRule matching behaviour
# ---------------------------------------------------------------------------


class TestRetryRuleMatching:
    def test_matches_by_class(self):
        rule = RetryRule(exception=ValueError)
        assert rule.matches(ValueError("test"))
        assert not rule.matches(TypeError("test"))

    def test_matches_subclass_by_default(self):
        """OSError rule matches ConnectionError (a subclass)."""
        rule = RetryRule(exception=OSError)
        assert rule.matches(ConnectionError("test"))

    def test_exact_match_rejects_subclass(self):
        rule = RetryRule(exception=OSError, match_subclasses=False)
        assert rule.matches(OSError("test"))
        assert not rule.matches(ConnectionError("test"))

    def test_matches_by_dotted_string_path(self):
        rule = RetryRule(exception="builtins.ValueError")
        assert rule.matches(ValueError("test"))
        assert not rule.matches(TypeError("test"))

    def test_unresolvable_string_does_not_match(self):
        rule = RetryRule(exception="nonexistent.module.SomeError")
        assert not rule.matches(ValueError("test"))

    def test_invalid_string_without_dot_raises(self):
        with pytest.raises(ValueError, match="dotted import path"):
            RetryRule(exception="ValueError")

    def test_list_of_exceptions_matches_any(self):
        """A rule with a list of exceptions matches if any entry matches."""
        rule = RetryRule(exception=[ConnectionError, TimeoutError], action=RetryAction.RETRY)
        assert rule.matches(ConnectionError("refused"))
        assert rule.matches(TimeoutError("timed out"))
        assert not rule.matches(ValueError("bad"))

    def test_list_with_string_paths(self):
        rule = RetryRule(
            exception=["builtins.ValueError", "builtins.TypeError"],
            action=RetryAction.FAIL,
        )
        assert rule.matches(ValueError("x"))
        assert rule.matches(TypeError("x"))
        assert not rule.matches(ConnectionError("x"))

    def test_list_serialization_roundtrip(self):
        rule = RetryRule(
            exception=[ConnectionError, TimeoutError],
            action=RetryAction.RETRY,
            retry_delay=timedelta(seconds=10),
        )
        data = rule.serialize()
        assert isinstance(data["exception"], list)
        assert len(data["exception"]) == 2

        restored = RetryRule.deserialize(data)
        assert restored.matches(ConnectionError("x"))
        assert restored.matches(TimeoutError("x"))
        assert not restored.matches(ValueError("x"))

    def test_invalid_string_in_list_raises(self):
        with pytest.raises(ValueError, match="dotted import path"):
            RetryRule(exception=[ConnectionError, "ValueError"])

    def test_resolved_classes_are_cached(self):
        """Second call to matches() should not re-import."""
        rule = RetryRule(exception="builtins.ValueError")
        rule.matches(ValueError("first"))
        assert rule._resolved_classes is not object
        assert ValueError in rule._resolved_classes

    def test_failed_resolution_is_cached_as_none(self):
        rule = RetryRule(exception="nonexistent.module.Error")
        rule.matches(ValueError("x"))
        assert rule._resolved_classes is None
        assert not rule.matches(ValueError("x"))


class TestRetryRuleSerialization:
    def test_roundtrip_preserves_behaviour(self):
        rule = RetryRule(
            exception=ValueError,
            action=RetryAction.FAIL,
            retry_delay=timedelta(seconds=30),
            reason="bad data",
            match_subclasses=False,
        )
        restored = RetryRule.deserialize(rule.serialize())
        # Restored rule should match the same exceptions
        assert restored.matches(ValueError("test"))
        assert not restored.matches(TypeError("test"))
        assert restored.action == RetryAction.FAIL
        assert restored.retry_delay == timedelta(seconds=30)

    def test_minimal_roundtrip(self):
        rule = RetryRule(exception=ValueError)
        data = rule.serialize()
        assert "retry_delay" not in data
        assert "reason" not in data
        assert "max_reschedules" not in data
        assert "reschedule_timeout" not in data

    def test_reschedule_bounds_roundtrip(self):
        rule = RetryRule(
            exception=ConnectionError,
            action=RetryAction.RESCHEDULE,
            retry_delay=timedelta(minutes=10),
            max_reschedules=12,
            reschedule_timeout=timedelta(hours=4),
        )

        restored = RetryRule.deserialize(rule.serialize())

        assert restored.action == RetryAction.RESCHEDULE
        assert restored.retry_delay == timedelta(minutes=10)
        assert restored.max_reschedules == 12
        assert restored.reschedule_timeout == timedelta(hours=4)


# ---------------------------------------------------------------------------
# RESCHEDULE bounds
# ---------------------------------------------------------------------------


class TestRescheduleBounds:
    def test_reschedule_factory_sets_the_bounds(self):
        decision = RetryDecision.reschedule(
            timedelta(minutes=10), max_reschedules=6, reschedule_timeout=timedelta(hours=1), reason="full"
        )

        assert decision == RetryDecision(
            action=RetryAction.RESCHEDULE,
            retry_delay=timedelta(minutes=10),
            reason="full",
            max_reschedules=6,
            reschedule_timeout=timedelta(hours=1),
        )

    @pytest.mark.parametrize(
        ("bounds", "match"),
        [
            pytest.param({}, "needs max_reschedules, reschedule_timeout, or both", id="unbounded"),
            pytest.param({"max_reschedules": 0}, "max_reschedules must be at least 1", id="zero-reschedules"),
            pytest.param(
                {"reschedule_timeout": timedelta(0)}, "reschedule_timeout must be positive", id="zero-timeout"
            ),
        ],
    )
    def test_reschedule_needs_a_valid_bound(self, bounds, match):
        with pytest.raises(ValueError, match=match):
            RetryDecision.reschedule(**bounds)
        with pytest.raises(ValueError, match=match):
            RetryRule(exception=ConnectionError, action=RetryAction.RESCHEDULE, **bounds)

    @pytest.mark.parametrize("action", [RetryAction.RETRY, RetryAction.FAIL, RetryAction.DEFAULT])
    @pytest.mark.parametrize(
        "bounds",
        [{"max_reschedules": 3}, {"reschedule_timeout": timedelta(hours=1)}],
        ids=["count", "timeout"],
    )
    def test_bounds_only_apply_to_reschedule(self, action, bounds):
        with pytest.raises(ValueError, match="only apply to RetryAction.RESCHEDULE"):
            RetryDecision(action=action, **bounds)
        with pytest.raises(ValueError, match="only apply to RetryAction.RESCHEDULE"):
            RetryRule(exception=ConnectionError, action=action, **bounds)

    def test_exception_policy_default_cannot_reschedule(self):
        with pytest.raises(ValueError, match="default cannot be RESCHEDULE"):
            ExceptionRetryPolicy(rules=[], default=RetryAction.RESCHEDULE)

    def test_exception_policy_passes_the_rule_bounds_on(self):
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ConnectionError,
                    action=RetryAction.RESCHEDULE,
                    retry_delay=timedelta(minutes=10),
                    max_reschedules=6,
                    reschedule_timeout=timedelta(hours=1),
                    reason="cluster full",
                )
            ]
        )

        decision = policy.evaluate(ConnectionError("x"), try_number=1, max_tries=0)

        assert decision == RetryDecision.reschedule(
            timedelta(minutes=10),
            max_reschedules=6,
            reschedule_timeout=timedelta(hours=1),
            reason="cluster full",
        )


# ---------------------------------------------------------------------------
# ExceptionRetryPolicy evaluation
# ---------------------------------------------------------------------------


class TestExceptionRetryPolicy:
    def test_first_matching_rule_wins(self):
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(exception=ValueError, action=RetryAction.FAIL, reason="bad value"),
                RetryRule(exception=Exception, action=RetryAction.RETRY, reason="generic"),
            ]
        )
        decision = policy.evaluate(ValueError("test"), try_number=1, max_tries=3)
        assert decision.action == RetryAction.FAIL
        assert decision.reason == "bad value"

    def test_no_match_returns_configured_default(self):
        policy = ExceptionRetryPolicy(
            rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL)],
            default=RetryAction.RETRY,
        )
        decision = policy.evaluate(TypeError("test"), try_number=1, max_tries=3)
        assert decision.action == RetryAction.RETRY

    def test_empty_rules_returns_default(self):
        policy = ExceptionRetryPolicy(rules=[])
        decision = policy.evaluate(ValueError("test"), try_number=1, max_tries=3)
        assert decision.action == RetryAction.DEFAULT

    def test_custom_delay_on_rule(self):
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ConnectionError, action=RetryAction.RETRY, retry_delay=timedelta(seconds=10)
                ),
            ]
        )
        decision = policy.evaluate(ConnectionError("test"), try_number=1, max_tries=3)
        assert decision.retry_delay == timedelta(seconds=10)

    def test_serialization_roundtrip_preserves_evaluate_behaviour(self):
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(exception=ValueError, action=RetryAction.FAIL, reason="bad data"),
                RetryRule(
                    exception=ConnectionError, action=RetryAction.RETRY, retry_delay=timedelta(seconds=30)
                ),
            ]
        )
        restored = ExceptionRetryPolicy.deserialize(policy.serialize())
        assert restored.evaluate(ValueError("x"), 1, 3).action == RetryAction.FAIL
        assert restored.evaluate(ConnectionError("x"), 1, 3).action == RetryAction.RETRY
        assert restored.evaluate(TypeError("x"), 1, 3).action == RetryAction.DEFAULT


class ThrottledError(Exception):
    """A failure carrying the wait a service asked for, as a hook would raise it."""

    def __init__(self, retry_after):
        super().__init__("throttled")
        self.retry_after = retry_after


def _raise_wrapped(inner: BaseException, *, explicit: bool) -> BaseException:
    """Return a RuntimeError raised while handling *inner*, from it when *explicit*."""
    try:
        try:
            raise inner
        except BaseException as e:
            if explicit:
                raise RuntimeError("wrapped") from e
            raise RuntimeError("wrapped")
    except RuntimeError as wrapped:
        return wrapped


class TestRetryAfterPolicy:
    def test_without_rules_retries_after_the_wait_the_exception_carries(self):
        decision = RetryAfterPolicy().evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == timedelta(seconds=120)
        assert decision.reason == "ThrottledError asked to retry after 120s"

    def test_a_wait_of_zero_retries_at_once(self):
        decision = RetryAfterPolicy().evaluate(ThrottledError(0), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == timedelta(0)

    @pytest.mark.parametrize(
        ("default", "expected"),
        [(RetryAction.DEFAULT, RetryAction.DEFAULT), (RetryAction.FAIL, RetryAction.FAIL)],
    )
    def test_without_a_wait_and_a_rule_the_default_applies(self, default, expected):
        decision = RetryAfterPolicy(default=default).evaluate(ValueError("x"), try_number=1, max_tries=3)

        assert decision == RetryDecision(action=expected)

    @pytest.mark.parametrize(
        "retry_after",
        [
            pytest.param(None, id="none"),
            pytest.param("120", id="string"),
            pytest.param(True, id="bool"),
            pytest.param(-1, id="negative"),
            pytest.param(float("nan"), id="nan"),
            pytest.param(float("inf"), id="infinite"),
        ],
    )
    def test_an_unusable_wait_is_ignored(self, retry_after):
        decision = RetryAfterPolicy().evaluate(ThrottledError(retry_after), try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT

    @pytest.mark.parametrize(
        ("rule_delay", "expected"),
        [
            pytest.param(None, timedelta(seconds=120), id="rule without delay"),
            pytest.param(timedelta(seconds=30), timedelta(seconds=120), id="shorter rule delay"),
            pytest.param(timedelta(minutes=5), timedelta(minutes=5), id="longer rule delay"),
        ],
    )
    def test_a_retry_rule_waits_the_longer_of_its_delay_and_the_wait(self, rule_delay, expected):
        policy = RetryAfterPolicy(
            rules=[RetryRule(exception=ThrottledError, retry_delay=rule_delay, reason="throttled")]
        )

        decision = policy.evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == expected
        assert decision.reason == "throttled; ThrottledError asked to retry after 120s"

    def test_a_reschedule_rule_waits_the_wait_and_keeps_its_bounds(self):
        policy = RetryAfterPolicy(
            rules=[
                RetryRule(
                    exception=ThrottledError,
                    action=RetryAction.RESCHEDULE,
                    reschedule_timeout=timedelta(hours=1),
                )
            ]
        )

        decision = policy.evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RESCHEDULE
        assert decision.retry_delay == timedelta(seconds=120)
        assert decision.reschedule_timeout == timedelta(hours=1)

    @pytest.mark.parametrize("action", [RetryAction.FAIL, RetryAction.DEFAULT])
    def test_a_rule_that_does_not_wait_applies_as_it_is(self, action):
        rule = RetryRule(exception=ThrottledError, action=action, reason="by rule")

        decision = RetryAfterPolicy(rules=[rule]).evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision == RetryDecision(action=action, reason="by rule")

    def test_a_retry_rule_without_a_wait_applies_as_it_is(self):
        rule = RetryRule(exception=ConnectionError, retry_delay=timedelta(seconds=30), reason="refused")

        decision = RetryAfterPolicy(rules=[rule]).evaluate(ConnectionError("x"), try_number=1, max_tries=3)

        assert decision == RetryDecision.retry(delay=timedelta(seconds=30), reason="refused")

    @pytest.mark.parametrize("explicit", [True, False], ids=["raised from", "raised while handling"])
    def test_finds_the_wait_of_the_exception_it_was_raised_from(self, explicit):
        wrapped = _raise_wrapped(ThrottledError(60), explicit=explicit)

        decision = RetryAfterPolicy().evaluate(wrapped, try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(seconds=60)
        assert decision.reason == "ThrottledError asked to retry after 60s"

    def test_raise_from_none_hides_the_wait(self):
        try:
            try:
                raise ThrottledError(60)
            except ThrottledError:
                raise ValueError("unrelated") from None
        except ValueError as unrelated:
            decision = RetryAfterPolicy().evaluate(unrelated, try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT

    def test_the_cause_hides_the_exception_being_handled(self):
        try:
            try:
                raise ThrottledError(60)
            except ThrottledError:
                raise ValueError("unrelated") from KeyError("cause")
        except ValueError as unrelated:
            decision = RetryAfterPolicy().evaluate(unrelated, try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT

    def test_finds_the_wait_inside_an_exception_group(self):
        group = ExceptionGroup("several", [ValueError("x"), ThrottledError(45)])

        decision = RetryAfterPolicy().evaluate(group, try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(seconds=45)

    def test_the_outermost_wait_wins(self):
        try:
            raise ThrottledError(10) from ThrottledError(99)
        except ThrottledError as outer:
            decision = RetryAfterPolicy().evaluate(outer, try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(seconds=10)

    def test_a_cycle_in_the_chain_ends(self):
        first, second = ValueError("first"), ValueError("second")
        first.__context__, second.__context__ = second, first

        decision = RetryAfterPolicy().evaluate(first, try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT

    def test_max_delay_caps_the_wait(self):
        policy = RetryAfterPolicy(max_delay=timedelta(minutes=10))

        decision = policy.evaluate(ThrottledError(86400), try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(minutes=10)
        assert decision.reason == ("ThrottledError asked to retry after 86400s, capped at max_delay=0:10:00")

    @pytest.mark.parametrize("retry_after", [1.7e12, 1e14, 1e300])
    @pytest.mark.parametrize(
        ("policy_kwargs", "expected"),
        [
            pytest.param({}, timedelta(hours=1), id="default cap"),
            pytest.param({"max_delay": timedelta(minutes=30)}, timedelta(minutes=30), id="explicit cap"),
        ],
    )
    def test_max_delay_caps_a_wait_too_large_for_a_date_or_timedelta(
        self, policy_kwargs, expected, retry_after
    ):
        policy = RetryAfterPolicy(**policy_kwargs)

        decision = policy.evaluate(ThrottledError(retry_after), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == expected

    @pytest.mark.parametrize(
        ("retry_after", "reason"),
        [
            pytest.param(600, "ThrottledError asked to retry after 600s", id="at the cap"),
            pytest.param(
                601,
                "ThrottledError asked to retry after 601s, capped at max_delay=0:10:00",
                id="above the cap",
            ),
        ],
    )
    def test_the_reason_names_the_cap_only_when_it_applies(self, retry_after, reason):
        policy = RetryAfterPolicy(max_delay=timedelta(minutes=10))

        decision = policy.evaluate(ThrottledError(retry_after), try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(minutes=10)
        assert decision.reason == reason

    def test_max_delay_does_not_shorten_a_rule_delay(self):
        policy = RetryAfterPolicy(
            rules=[RetryRule(exception=ThrottledError, retry_delay=timedelta(minutes=20))],
            max_delay=timedelta(minutes=10),
        )

        decision = policy.evaluate(ThrottledError(86400), try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(minutes=20)

    @pytest.mark.parametrize("max_delay", [timedelta(0), timedelta(seconds=-1)])
    def test_max_delay_must_be_positive(self, max_delay):
        with pytest.raises(ValueError, match="max_delay must be positive"):
            RetryAfterPolicy(max_delay=max_delay)

    def test_default_cannot_reschedule(self):
        with pytest.raises(ValueError, match="cannot be RESCHEDULE"):
            RetryAfterPolicy(default=RetryAction.RESCHEDULE)

    def test_serialization_roundtrip_preserves_evaluate_behaviour(self):
        policy = RetryAfterPolicy(
            rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL)],
            default=RetryAction.FAIL,
            max_delay=timedelta(minutes=10),
        )

        data = policy.serialize()
        restored = RetryAfterPolicy.deserialize(data)

        assert data["__type"] == "RetryAfterPolicy"
        assert restored.evaluate(ValueError("x"), 1, 3).action == RetryAction.FAIL
        assert restored.evaluate(TypeError("x"), 1, 3).action == RetryAction.FAIL
        assert restored.evaluate(ThrottledError(3600), 1, 3).retry_delay == timedelta(minutes=10)

    def test_runs_through_the_task_runner(self):
        ti = _make_mock_ti(policy=RetryAfterPolicy())

        result = _evaluate_retry_policy(ti, ThrottledError(90), log)

        assert result.action == RetryAction.RETRY
        assert result.retry_delay == timedelta(seconds=90)


# ---------------------------------------------------------------------------
# Custom RetryPolicy subclass
# ---------------------------------------------------------------------------


class TestChainRetryPolicy:
    """Policies in order; the first decision other than DEFAULT wins; any DEFAULT means ask the next one."""

    FAIL_403 = ExceptionRetryPolicy(
        rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL, reason="never retry 403")]
    )
    FLOOR = ExceptionRetryPolicy(
        rules=[
            RetryRule(
                exception=ConnectionError,
                action=RetryAction.RETRY,
                retry_delay=timedelta(seconds=30),
                reason="floor",
            )
        ]
    )

    @staticmethod
    def _policy(decision):
        class Fixed(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                return decision

        return Fixed()

    def test_needs_at_least_one_policy(self):
        with pytest.raises(ValueError, match="at least one policy"):
            ChainRetryPolicy([])

    def test_a_single_policy_must_be_wrapped_in_a_sequence(self):
        with pytest.raises(TypeError, match="wrap the single policy in a list"):
            ChainRetryPolicy(self.FLOOR)  # type: ignore[arg-type]

    def test_members_must_be_retry_policies(self):
        with pytest.raises(TypeError, match=r"policies\[1\] must be a RetryPolicy, got str"):
            ChainRetryPolicy([self.FLOOR, "rules"])  # type: ignore[list-item]

    def test_accepts_any_sequence(self):
        policy = ChainRetryPolicy((self.FAIL_403, self.FLOOR))

        assert policy.policies == [self.FAIL_403, self.FLOOR]

    @pytest.mark.parametrize(
        ("first", "exc", "action", "reason"),
        [
            pytest.param(
                FAIL_403,
                PermissionError("403"),
                RetryAction.FAIL,
                "ExceptionRetryPolicy: never retry 403",
                id="fail",
            ),
            pytest.param(
                FLOOR,
                ConnectionError("refused"),
                RetryAction.RETRY,
                "ExceptionRetryPolicy: floor",
                id="retry",
            ),
        ],
    )
    def test_first_policy_to_decide_wins_and_later_ones_are_not_consulted(self, first, exc, action, reason):
        consulted = []

        class Recording(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                consulted.append(True)
                return RetryDecision.fail(reason="should not run")

        policy = ChainRetryPolicy([first, Recording()])

        decision = policy.evaluate(exc, try_number=1, max_tries=3)

        assert decision.action == action
        assert decision.reason == reason
        assert consulted == []

    def test_default_from_a_policy_moves_to_the_next(self):
        policy = ChainRetryPolicy([self.FAIL_403, self.FLOOR])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == timedelta(seconds=30)
        assert decision.reason == "ExceptionRetryPolicy: floor (after ExceptionRetryPolicy: no decision)"

    def test_matched_default_rule_passes_control_on(self):
        """A rule with action=DEFAULT is not a decision inside a chain, whatever its reason or delay."""
        soft = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ConnectionError,
                    action=RetryAction.DEFAULT,
                    retry_delay=timedelta(seconds=99),
                    reason="task settings, please",
                )
            ]
        )
        policy = ChainRetryPolicy([soft, self.FLOOR])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == timedelta(seconds=30)
        assert (
            decision.reason
            == "ExceptionRetryPolicy: floor (after ExceptionRetryPolicy: task settings, please)"
        )

    def test_fail_default_ends_the_chain(self):
        strict = ExceptionRetryPolicy(rules=[], default=RetryAction.FAIL)
        policy = ChainRetryPolicy([strict, self.FLOOR])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.FAIL
        assert decision.reason == "ExceptionRetryPolicy: fail"

    def test_every_policy_abstaining_returns_default_with_the_trail_and_no_delay(self):
        soft = ExceptionRetryPolicy(
            rules=[
                RetryRule(exception=ValueError, action=RetryAction.DEFAULT, retry_delay=timedelta(seconds=99))
            ]
        )
        policy = ChainRetryPolicy([self.FAIL_403, soft])

        decision = policy.evaluate(ValueError("x"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT
        assert decision.retry_delay is None
        assert decision.reason == (
            "no policy decided (ExceptionRetryPolicy: no decision; ExceptionRetryPolicy: Matched rule for ValueError)"
        )

    def test_a_policy_that_raises_is_logged_and_skipped(self, caplog):
        class Broken(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                raise RuntimeError("policy bug")

        policy = ChainRetryPolicy([Broken(), self.FLOOR])

        with caplog.at_level("ERROR", logger="airflow.sdk.definitions.retry_policy"):
            decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.reason == "ExceptionRetryPolicy: floor (after Broken: raised RuntimeError)"
        assert "Broken raised while evaluating the retry policy" in caplog.text
        assert "policy bug" in caplog.text

    @pytest.mark.parametrize("returned", [None, "retry", {"action": "retry"}])
    def test_a_policy_returning_something_else_is_logged_and_skipped(self, returned, caplog):
        policy = ChainRetryPolicy([self._policy(returned), self.FLOOR])

        with caplog.at_level("ERROR", logger="airflow.sdk.definitions.retry_policy"):
            decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.reason == "ExceptionRetryPolicy: floor (after Fixed: invalid decision)"
        assert "instead of a RetryDecision" in caplog.text

    def test_members_are_called_by_keyword_like_the_worker_does(self):
        class KeywordOnly(RetryPolicy):
            def evaluate(self, *, exception, try_number, max_tries, context=None):
                return RetryDecision.fail(reason="kw-only")

        decision = ChainRetryPolicy([KeywordOnly()]).evaluate(ValueError("x"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.FAIL
        assert decision.reason == "KeywordOnly: kw-only"

    @pytest.mark.parametrize("exc", [KeyboardInterrupt, SystemExit])
    def test_base_exceptions_propagate(self, exc):
        class Cancelled(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                raise exc()

        policy = ChainRetryPolicy([Cancelled(), self.FLOOR])

        with pytest.raises(exc):
            policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

    def test_every_policy_sees_the_original_exception_and_arguments(self):
        seen = []

        class Recording(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                seen.append((exception, try_number, max_tries, context))
                return RetryDecision.default()

        exc = ConnectionError("refused")
        ctx = {"params": {}}
        ChainRetryPolicy([Recording(), Recording()]).evaluate(exc, try_number=2, max_tries=5, context=ctx)

        assert seen == [(exc, 2, 5, ctx), (exc, 2, 5, ctx)]

    def test_decision_without_a_reason_names_the_action(self):
        policy = ChainRetryPolicy([self._policy(RetryDecision.retry(delay=timedelta(seconds=7)))])

        decision = policy.evaluate(ValueError("x"), try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(seconds=7)
        assert decision.reason == "Fixed: retry"

    def test_reschedule_keeps_its_bounds(self):
        decided = RetryDecision.reschedule(timedelta(minutes=10), max_reschedules=6, reason="cluster full")
        policy = ChainRetryPolicy([self.FAIL_403, self._policy(decided)])

        decision = policy.evaluate(ConnectionError("x"), try_number=1, max_tries=0)

        assert decision == RetryDecision.reschedule(
            timedelta(minutes=10),
            max_reschedules=6,
            reason="Fixed: cluster full (after ExceptionRetryPolicy: no decision)",
        )

    def test_nested_chains_compose(self):
        inner = ChainRetryPolicy([self.FAIL_403])
        policy = ChainRetryPolicy([inner, self.FLOOR])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.reason == (
            "ExceptionRetryPolicy: floor (after ChainRetryPolicy: no policy decided (ExceptionRetryPolicy: no decision))"
        )

    def test_runs_through_the_task_runner(self):
        ti = _make_mock_ti(policy=ChainRetryPolicy([self.FAIL_403, self.FLOOR]))

        result = _evaluate_retry_policy(ti, ConnectionError("refused"), log)

        assert result.action == RetryAction.RETRY
        assert result.retry_delay == timedelta(seconds=30)


class TestCustomRetryPolicy:
    def test_context_aware_policy(self):
        """Policy can use context to make decisions."""

        class ContextPolicy(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                if context and context.get("params", {}).get("skip_retries"):
                    return RetryDecision.fail(reason="skip_retries param set")
                return RetryDecision.default()

        policy = ContextPolicy()
        assert policy.evaluate(ValueError("x"), 1, 3).action == RetryAction.DEFAULT
        assert (
            policy.evaluate(ValueError("x"), 1, 3, context={"params": {"skip_retries": True}}).action
            == RetryAction.FAIL
        )


# ---------------------------------------------------------------------------
# MappedOperator carries retry_policy
# ---------------------------------------------------------------------------


class TestMappedOperatorRetryPolicy:
    def test_partial_expand_carries_policy(self):
        from airflow.sdk import DAG, BaseOperator
        from airflow.sdk.definitions.mappedoperator import MappedOperator

        policy = ExceptionRetryPolicy(rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL)])
        with DAG(dag_id="test_mapped", schedule=None):
            op = BaseOperator.partial(task_id="mapped", retry_policy=policy).expand(
                params=[{"a": 1}, {"a": 2}]
            )
        assert isinstance(op, MappedOperator)
        assert op.retry_policy is policy


# ---------------------------------------------------------------------------
# _evaluate_retry_policy (task_runner.py)
# ---------------------------------------------------------------------------


class TestEvaluateRetryPolicy:
    def test_no_policy_returns_none(self):
        ti = _make_mock_ti(policy=None)
        assert _evaluate_retry_policy(ti, ValueError("x"), log) is None

    def test_fail_decision(self):
        policy = ExceptionRetryPolicy(
            rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL, reason="auth")]
        )
        ti = _make_mock_ti(policy=policy)
        result = _evaluate_retry_policy(ti, PermissionError("403"), log)
        assert result.action == RetryAction.FAIL

    def test_retry_decision_with_delay(self):
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ConnectionError, action=RetryAction.RETRY, retry_delay=timedelta(seconds=5)
                ),
            ]
        )
        ti = _make_mock_ti(policy=policy)
        result = _evaluate_retry_policy(ti, ConnectionError("refused"), log)
        assert result.action == RetryAction.RETRY
        assert result.retry_delay == timedelta(seconds=5)

    def test_broken_policy_returns_none(self):
        """If policy.evaluate() raises, fallback to None (standard retry)."""

        class BrokenPolicy(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                raise RuntimeError("policy crashed")

        ti = _make_mock_ti(policy=BrokenPolicy())
        assert _evaluate_retry_policy(ti, ValueError("x"), log) is None

    def test_context_forwarded_to_policy(self):
        received = {}

        class CapturePolicy(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                received["ctx"] = context
                return RetryDecision.default()

        ti = _make_mock_ti(policy=CapturePolicy())
        ctx = {"params": {"key": "val"}}
        _evaluate_retry_policy(ti, ValueError("x"), log, context=ctx)
        assert received["ctx"] is ctx

    def test_ti_context_from_server_none_uses_zero_max_tries(self):
        """When _ti_context_from_server is None, max_tries defaults to 0."""
        received = {}

        class CaptureMaxTries(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                received["max_tries"] = max_tries
                return RetryDecision.default()

        ti = _make_mock_ti(policy=CaptureMaxTries(), ti_context=False)
        _evaluate_retry_policy(ti, ValueError("x"), log)
        assert received["max_tries"] == 0


# ---------------------------------------------------------------------------
# _handle_current_task_failed (task_runner.py)
# ---------------------------------------------------------------------------


class TestHandleCurrentTaskFailed:
    def test_fail_bypasses_retry_count(self):
        """Policy FAIL overrides should_retry=True -- task fails immediately."""
        policy = ExceptionRetryPolicy(rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL)])
        ti = _make_mock_ti(policy=policy, should_retry=True)
        msg, state = _handle_current_task_failed(ti, PermissionError("denied"), log, {})
        assert state == TaskInstanceState.FAILED

    def test_retry_with_delay_and_reason(self):
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception=ConnectionError,
                    action=RetryAction.RETRY,
                    retry_delay=timedelta(seconds=42),
                    reason="net error",
                ),
            ]
        )
        ti = _make_mock_ti(policy=policy)
        msg, state = _handle_current_task_failed(ti, ConnectionError("refused"), log, {})
        assert state == TaskInstanceState.UP_FOR_RETRY
        assert msg.retry_delay_seconds == 42.0
        assert msg.retry_reason == "net error"

    def test_retry_reason_truncated_to_500_chars(self):
        """Long reasons are truncated to fit the DB column."""
        long_reason = "x" * 1000
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(exception=ValueError, action=RetryAction.RETRY, reason=long_reason),
            ]
        )
        ti = _make_mock_ti(policy=policy)
        msg, state = _handle_current_task_failed(ti, ValueError("bad"), log, {})
        assert state == TaskInstanceState.UP_FOR_RETRY
        assert len(msg.retry_reason) == 500

    def test_default_falls_through_to_standard_retry(self):
        policy = ExceptionRetryPolicy(rules=[])  # no match -> DEFAULT
        ti = _make_mock_ti(policy=policy, should_retry=True)
        msg, state = _handle_current_task_failed(ti, ValueError("bad"), log, {})
        assert state == TaskInstanceState.UP_FOR_RETRY
        assert msg.retry_delay_seconds is None  # no override

    def test_retry_when_retries_exhausted_still_fails(self):
        """Policy says RETRY but should_retry=False (retries used up) -> FAILED."""
        policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(exception=ConnectionError, action=RetryAction.RETRY),
            ]
        )
        ti = _make_mock_ti(policy=policy, should_retry=False)
        msg, state = _handle_current_task_failed(ti, ConnectionError("x"), log, {})
        assert state == TaskInstanceState.FAILED

    def test_no_policy_with_should_retry_true(self):
        ti = _make_mock_ti(policy=None, should_retry=True)
        msg, state = _handle_current_task_failed(ti, ValueError("bad"), log, {})
        assert state == TaskInstanceState.UP_FOR_RETRY

    def test_no_policy_with_should_retry_false(self):
        ti = _make_mock_ti(policy=None, should_retry=False)
        msg, state = _handle_current_task_failed(ti, ValueError("bad"), log, {})
        assert state == TaskInstanceState.FAILED

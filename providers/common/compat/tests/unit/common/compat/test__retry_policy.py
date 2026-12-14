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

import inspect
from datetime import timedelta
from unittest.mock import MagicMock

import pytest

from airflow.providers.common.compat import sdk

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS, AIRFLOW_V_3_4_PLUS, AIRFLOW_V_3_5_PLUS

pytestmark = pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Retry policies arrived in Airflow 3.3")

if AIRFLOW_V_3_3_PLUS:
    import structlog

    from airflow.providers.common.compat import _retry_policy as compat_retry_policy
    from airflow.providers.common.compat._retry_policy import ChainRetryPolicy, RetryAfterPolicy
    from airflow.sdk import BaseOperator
    from airflow.sdk.api.datamodels._generated import TIRunContext
    from airflow.sdk.definitions import retry_policy as sdk_retry_policy
    from airflow.sdk.definitions.retry_policy import (
        ExceptionRetryPolicy,
        RetryAction,
        RetryDecision,
        RetryPolicy,
        RetryRule,
    )
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance, _evaluate_retry_policy

RETRY_POLICY_NAMES = (
    "ChainRetryPolicy",
    "ExceptionRetryPolicy",
    "RetryAction",
    "RetryAfterPolicy",
    "RetryDecision",
    "RetryPolicy",
    "RetryRule",
)
BACKPORTED_NAMES = ("ChainRetryPolicy", "RetryAfterPolicy")


@pytest.mark.parametrize("name", RETRY_POLICY_NAMES)
def test_retry_policy_names_are_exported(name):
    assert name in sdk.__all__


@pytest.mark.parametrize("name", [n for n in RETRY_POLICY_NAMES if n not in BACKPORTED_NAMES])
def test_sdk_retry_policy_types_are_the_sdk_ones(name):
    assert getattr(sdk, name) is getattr(sdk_retry_policy, name)


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="ChainRetryPolicy is in the SDK from Airflow 3.4")
def test_chain_is_the_sdk_class_when_the_sdk_has_it():
    assert sdk.ChainRetryPolicy is sdk_retry_policy.ChainRetryPolicy
    assert sdk.ChainRetryPolicy is not ChainRetryPolicy


def test_chain_falls_back_to_the_copy_when_the_sdk_lacks_it(monkeypatch):
    """
    On 3.3 the SDK module has no ``ChainRetryPolicy`` and removing it is a no-op, so this is the
    real path there. On 3.4 and later the attribute is removed to reach the same path.
    """
    monkeypatch.delattr(sdk_retry_policy, "ChainRetryPolicy", raising=False)

    assert sdk.ChainRetryPolicy is ChainRetryPolicy


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="The SDK class to compare against exists from Airflow 3.4")
@pytest.mark.parametrize("method", ["__init__", "evaluate"])
def test_backport_matches_the_sdk_source(method):
    """The copy must not drift from the SDK class; only the docstrings may differ."""
    assert inspect.getsource(getattr(ChainRetryPolicy, method)) == inspect.getsource(
        getattr(sdk_retry_policy.ChainRetryPolicy, method)
    )


class TestChainRetryPolicyBackport:
    """
    The copy in this provider behaves like the SDK class.

    These tests import the copy directly, so they run on 3.4 as well, where the compat module hands
    out the SDK class and the copy is otherwise never imported. They mirror the SDK's behavioural
    cases in ``TestChainRetryPolicy`` so a divergence between the two shows up here.
    """

    @pytest.fixture(autouse=True)
    def _policies(self):
        self.fail_403 = ExceptionRetryPolicy(
            rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL, reason="never retry 403")]
        )
        self.floor = ExceptionRetryPolicy(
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
            ChainRetryPolicy(self.floor)

    def test_members_must_be_retry_policies(self):
        with pytest.raises(TypeError, match=r"policies\[1\] must be a RetryPolicy, got str"):
            ChainRetryPolicy([self.floor, "rules"])

    def test_accepts_any_sequence(self):
        policy = ChainRetryPolicy((self.fail_403, self.floor))

        assert policy.policies == [self.fail_403, self.floor]

    # Action names rather than enum members: the parametrize runs at collection, before the skip applies.
    @pytest.mark.parametrize(
        ("first", "exc", "action", "reason"),
        [
            pytest.param(
                "fail_403", PermissionError("403"), "FAIL", "ExceptionRetryPolicy: never retry 403", id="fail"
            ),
            pytest.param(
                "floor", ConnectionError("refused"), "RETRY", "ExceptionRetryPolicy: floor", id="retry"
            ),
        ],
    )
    def test_first_policy_to_decide_wins_and_later_ones_are_not_consulted(self, first, exc, action, reason):
        consulted = []

        class Recording(RetryPolicy):
            def evaluate(self, exception, try_number, max_tries, context=None):
                consulted.append(True)
                return RetryDecision.fail(reason="should not run")

        policy = ChainRetryPolicy([getattr(self, first), Recording()])

        decision = policy.evaluate(exc, try_number=1, max_tries=3)

        assert decision.action == RetryAction[action]
        assert decision.reason == reason
        assert consulted == []

    def test_default_from_a_policy_moves_to_the_next(self):
        policy = ChainRetryPolicy([self.fail_403, self.floor])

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
        policy = ChainRetryPolicy([soft, self.floor])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == timedelta(seconds=30)
        assert (
            decision.reason
            == "ExceptionRetryPolicy: floor (after ExceptionRetryPolicy: task settings, please)"
        )

    def test_fail_default_ends_the_chain(self):
        strict = ExceptionRetryPolicy(rules=[], default=RetryAction.FAIL)
        policy = ChainRetryPolicy([strict, self.floor])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.FAIL
        assert decision.reason == "ExceptionRetryPolicy: fail"

    def test_every_policy_abstaining_returns_default_with_the_trail_and_no_delay(self):
        soft = ExceptionRetryPolicy(
            rules=[
                RetryRule(exception=ValueError, action=RetryAction.DEFAULT, retry_delay=timedelta(seconds=99))
            ]
        )
        policy = ChainRetryPolicy([self.fail_403, soft])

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

        policy = ChainRetryPolicy([Broken(), self.floor])

        with caplog.at_level("ERROR", logger="airflow.providers.common.compat._retry_policy"):
            decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.reason == "ExceptionRetryPolicy: floor (after Broken: raised RuntimeError)"
        assert "Broken raised while evaluating the retry policy" in caplog.text
        assert "policy bug" in caplog.text

    @pytest.mark.parametrize("returned", [None, "retry", {"action": "retry"}])
    def test_a_policy_returning_something_else_is_logged_and_skipped(self, returned, caplog):
        policy = ChainRetryPolicy([self._policy(returned), self.floor])

        with caplog.at_level("ERROR", logger="airflow.providers.common.compat._retry_policy"):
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

        policy = ChainRetryPolicy([Cancelled(), self.floor])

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

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS or not hasattr(RetryAction, "RESCHEDULE"),
        reason="RESCHEDULE needs Airflow 3.5+",
    )
    def test_reschedule_keeps_its_bounds(self):
        decided = RetryDecision.reschedule(timedelta(minutes=10), max_reschedules=6, reason="quota full")
        policy = ChainRetryPolicy([self.fail_403, self._policy(decided)])

        decision = policy.evaluate(ConnectionError("x"), try_number=1, max_tries=0)

        assert decision == RetryDecision.reschedule(
            timedelta(minutes=10),
            max_reschedules=6,
            reason="Fixed: quota full (after ExceptionRetryPolicy: no decision)",
        )

    def test_nested_chains_compose(self):
        inner = ChainRetryPolicy([self.fail_403])
        policy = ChainRetryPolicy([inner, self.floor])

        decision = policy.evaluate(ConnectionError("refused"), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.reason == (
            "ExceptionRetryPolicy: floor (after ChainRetryPolicy: no policy decided (ExceptionRetryPolicy: no decision))"
        )

    def test_runs_through_the_task_runner(self):
        """The worker's own helper drives the copy the way it drives any policy."""
        ti = MagicMock(spec=RuntimeTaskInstance)
        ti.task = MagicMock(spec=BaseOperator)
        ti.task.retry_policy = ChainRetryPolicy([self.fail_403, self.floor])
        ti.try_number = 1
        ti._ti_context_from_server = MagicMock(spec=TIRunContext)
        ti._ti_context_from_server.max_tries = 3

        result = _evaluate_retry_policy(ti, ConnectionError("refused"), structlog.get_logger("test"))

        assert result.action == RetryAction.RETRY
        assert result.retry_delay == timedelta(seconds=30)
        assert result.reason == "ExceptionRetryPolicy: floor (after ExceptionRetryPolicy: no decision)"


@pytest.mark.skipif(not AIRFLOW_V_3_5_PLUS, reason="RetryAfterPolicy is in the SDK from Airflow 3.5")
def test_retry_after_is_the_sdk_class_when_the_sdk_has_it():
    assert sdk.RetryAfterPolicy is sdk_retry_policy.RetryAfterPolicy
    assert sdk.RetryAfterPolicy is not RetryAfterPolicy


def test_retry_after_falls_back_to_the_copy_when_the_sdk_lacks_it(monkeypatch):
    """Before 3.5 this is the real path; on 3.5 and later the attribute is removed to reach it."""
    monkeypatch.delattr(sdk_retry_policy, "RetryAfterPolicy", raising=False)

    assert sdk.RetryAfterPolicy is RetryAfterPolicy


@pytest.mark.skipif(not AIRFLOW_V_3_5_PLUS, reason="The SDK code to compare against exists from Airflow 3.5")
@pytest.mark.parametrize(
    "name",
    [
        "_walk_exceptions",
        "_find_retry_after",
        "RetryAfterPolicy.__init__",
        "RetryAfterPolicy.evaluate",
        "RetryAfterPolicy.serialize",
        "RetryAfterPolicy.deserialize",
    ],
)
def test_retry_after_backport_matches_the_sdk_source(name):
    """The copy must not drift from the SDK; only the docstrings may differ."""

    def source(module):
        target = module
        for part in name.split("."):
            target = getattr(target, part)
        return inspect.getsource(target)

    assert source(compat_retry_policy) == source(sdk_retry_policy)


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="RetryAction.RESCHEDULE exists from Airflow 3.4")
def test_the_copy_waits_after_the_same_actions_as_the_sdk():
    assert {RetryAction.RETRY, RetryAction.RESCHEDULE} == compat_retry_policy._WAITING_ACTIONS


class ThrottledError(Exception):
    """A failure carrying the wait a service asked for, as a hook would raise it."""

    def __init__(self, retry_after):
        super().__init__("throttled")
        self.retry_after = retry_after


class TestRetryAfterPolicyBackport:
    """
    The copy in this provider behaves like the SDK class.

    These tests import the copy directly, so they run on every version from 3.3, including the
    ones where the compat module hands out the SDK class. They mirror the SDK's behavioural cases
    in ``TestRetryAfterPolicy`` that 3.3 can express.
    """

    def test_without_rules_retries_after_the_wait_the_exception_carries(self):
        decision = RetryAfterPolicy().evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == timedelta(seconds=120)
        assert decision.reason == "ThrottledError asked to retry after 120s"

    def test_without_a_wait_and_a_rule_the_default_applies(self):
        policy = RetryAfterPolicy(default=RetryAction.FAIL)

        assert policy.evaluate(ValueError("x"), try_number=1, max_tries=3).action == RetryAction.FAIL

    @pytest.mark.parametrize("retry_after", [None, "120", True, -1, float("nan"), float("inf")])
    def test_an_unusable_wait_is_ignored(self, retry_after):
        decision = RetryAfterPolicy().evaluate(ThrottledError(retry_after), try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT

    @pytest.mark.parametrize(
        ("rule_delay", "expected"),
        [(None, timedelta(seconds=120)), (timedelta(minutes=5), timedelta(minutes=5))],
    )
    def test_a_retry_rule_waits_the_longer_of_its_delay_and_the_wait(self, rule_delay, expected):
        policy = RetryAfterPolicy(
            rules=[RetryRule(exception=ThrottledError, retry_delay=rule_delay, reason="throttled")]
        )

        decision = policy.evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision.action == RetryAction.RETRY
        assert decision.retry_delay == expected
        assert decision.reason == "throttled; ThrottledError asked to retry after 120s"

    def test_a_fail_rule_applies_as_it_is(self):
        policy = RetryAfterPolicy(rules=[RetryRule(exception=ThrottledError, action=RetryAction.FAIL)])

        decision = policy.evaluate(ThrottledError(120), try_number=1, max_tries=3)

        assert decision.action == RetryAction.FAIL
        assert decision.retry_delay is None

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS or not hasattr(RetryAction, "RESCHEDULE"),
        reason="RetryAction.RESCHEDULE exists from Airflow 3.4",
    )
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

    def test_finds_the_wait_of_the_exception_it_was_raised_from(self):
        try:
            try:
                raise ThrottledError(60)
            except ThrottledError as e:
                raise RuntimeError("wrapped") from e
        except RuntimeError as wrapped:
            decision = RetryAfterPolicy().evaluate(wrapped, try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(seconds=60)

    def test_raise_from_none_hides_the_wait(self):
        try:
            try:
                raise ThrottledError(60)
            except ThrottledError:
                raise ValueError("unrelated") from None
        except ValueError as unrelated:
            decision = RetryAfterPolicy().evaluate(unrelated, try_number=1, max_tries=3)

        assert decision.action == RetryAction.DEFAULT

    def test_finds_the_wait_inside_an_exception_group(self):
        group = ExceptionGroup("several", [ValueError("x"), ThrottledError(45)])

        decision = RetryAfterPolicy().evaluate(group, try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(seconds=45)

    def test_max_delay_caps_the_wait(self):
        policy = RetryAfterPolicy(max_delay=timedelta(minutes=10))

        decision = policy.evaluate(ThrottledError(86400), try_number=1, max_tries=3)

        assert decision.retry_delay == timedelta(minutes=10)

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

    def test_max_delay_must_be_positive(self):
        with pytest.raises(ValueError, match="max_delay must be positive"):
            RetryAfterPolicy(max_delay=timedelta(0))

    def test_serialization_roundtrip_preserves_evaluate_behaviour(self):
        policy = RetryAfterPolicy(default=RetryAction.FAIL, max_delay=timedelta(minutes=10))

        restored = RetryAfterPolicy.deserialize(policy.serialize())

        assert restored.evaluate(TypeError("x"), 1, 3).action == RetryAction.FAIL
        assert restored.evaluate(ThrottledError(3600), 1, 3).retry_delay == timedelta(minutes=10)

    def test_runs_through_the_task_runner(self):
        """The worker's own helper drives the copy the way it drives any policy."""
        ti = MagicMock(spec=RuntimeTaskInstance)
        ti.task = MagicMock(spec=BaseOperator)
        ti.task.retry_policy = RetryAfterPolicy()
        ti.try_number = 1
        ti._ti_context_from_server = MagicMock(spec=TIRunContext)
        ti._ti_context_from_server.max_tries = 3

        result = _evaluate_retry_policy(ti, ThrottledError(90), structlog.get_logger("test"))

        assert result.action == RetryAction.RETRY
        assert result.retry_delay == timedelta(seconds=90)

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
"""
Backports of ``airflow.sdk.definitions.retry_policy`` policies for Airflow versions without them.

Retry policies arrived in Airflow 3.3, ``ChainRetryPolicy`` in 3.4 and ``RetryAfterPolicy`` in
3.5. These copies let a Dag that imports them from :mod:`airflow.providers.common.compat.sdk` run
on an older version with the same behaviour. That module tries the SDK first, so wherever the SDK
has a class it hands out the SDK class and the copy here is never imported.

The worker only calls ``evaluate`` on whatever ``retry_policy`` holds, so a policy built from a
copy behaves the same as one built from the SDK class. Keep the logic here in step with the SDK;
the compat tests compare the source of both and fail on drift. The only intended difference is
``_WAITING_ACTIONS``: Airflow 3.3 has no ``RetryAction.RESCHEDULE``.
"""

from __future__ import annotations

import logging
import math
from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from airflow.sdk.definitions.retry_policy import (
    ExceptionRetryPolicy,
    RetryAction,
    RetryDecision,
    RetryPolicy,
    RetryRule,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from airflow.sdk.definitions.context import Context

log = logging.getLogger(__name__)

__all__ = ["ChainRetryPolicy", "RetryAfterPolicy"]


class ChainRetryPolicy(RetryPolicy):
    """
    Consult policies in order; the first decision other than DEFAULT wins.

    Every policy sees the original task exception. A policy that returns DEFAULT has nothing
    to add, whatever reason it attached, and the next one is asked. When every policy returns
    DEFAULT the chain does too, and the task's own ``retries`` and ``retry_delay`` apply.

    This makes the order of a fallback explicit and lets any policies compose, including ones
    from different packages::

        retry_policy = ChainRetryPolicy(
            [
                # Known failures first, so no model call is spent on them.
                ExceptionRetryPolicy(rules=[RetryRule(exception=PermissionError, action=RetryAction.FAIL)]),
                # A policy that consults a model (airflow.providers.common.ai.policies.retry).
                LLMRetryPolicy(llm_conn_id="pydanticai_default"),
                # The floor when the model is unreachable.
                ExceptionRetryPolicy(
                    rules=[RetryRule(exception=ConnectionError, retry_delay=timedelta(seconds=30))]
                ),
            ]
        )

    A policy that raises an ordinary exception, or returns something other than a
    :class:`~airflow.sdk.definitions.retry_policy.RetryDecision`, is logged and treated as DEFAULT.
    ``BaseException`` propagates.

    The winning decision's reason names the policy that decided, then what every earlier policy
    said: ``HTTPStatusRetryPolicy: HTTP 404 (after ExceptionRetryPolicy: no decision)``. The
    worker stores it as ``retry_reason`` on a RETRY, and on a FAIL from Airflow 3.4; when no
    policy decided it is only logged.

    :param policies: The policies to consult, in order. At least one.
    """

    def __init__(self, policies: Sequence[RetryPolicy]) -> None:
        if isinstance(policies, RetryPolicy):
            raise TypeError(
                "ChainRetryPolicy takes a sequence of policies; wrap the single policy in a list."
            )
        policies = list(policies)
        if not policies:
            raise ValueError("ChainRetryPolicy needs at least one policy.")
        for position, policy in enumerate(policies):
            if not isinstance(policy, RetryPolicy):
                raise TypeError(
                    f"ChainRetryPolicy policies[{position}] must be a RetryPolicy, got {type(policy).__name__}."
                )
        self.policies = policies

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        trail: list[str] = []
        for policy in self.policies:
            name = type(policy).__name__
            try:
                decision = policy.evaluate(
                    exception=exception, try_number=try_number, max_tries=max_tries, context=context
                )
            except Exception as exc:
                log.exception("%s raised while evaluating the retry policy; treated as no decision", name)
                trail.append(f"{name}: raised {type(exc).__name__}")
                continue
            if not isinstance(decision, RetryDecision):
                log.error("%s returned %r instead of a RetryDecision; treated as no decision", name, decision)
                trail.append(f"{name}: invalid decision")
                continue
            if decision.action is RetryAction.DEFAULT:
                trail.append(f"{name}: {decision.reason or 'no decision'}")
                continue
            reason = f"{name}: {decision.reason or decision.action.value}"
            if trail:
                reason = f"{reason} (after {'; '.join(trail)})"
            return replace(decision, reason=reason)
        # The worker logs this reason as the policy decision; it is not stored, since no policy
        # took a position.
        return RetryDecision(action=RetryAction.DEFAULT, reason=f"no policy decided ({'; '.join(trail)})")


# RESCHEDULE arrived in Airflow 3.4; on 3.3 a rule can only retry.
_WAITING_ACTIONS = frozenset(
    action for action in (RetryAction.RETRY, getattr(RetryAction, "RESCHEDULE", None)) if action is not None
)
"""The actions after which the task waits, and so can wait the service's ``retry_after``."""


def _walk_exceptions(exception: BaseException) -> Iterator[BaseException]:
    """
    Yield *exception*, the exceptions it was raised from and those inside exception groups, each once.

    An exception that was being handled is skipped after a ``raise ... from``, as in a traceback.
    """
    seen: set[int] = set()
    pending = [exception]
    while pending:
        current = pending.pop(0)
        if id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        if isinstance(current, BaseExceptionGroup):
            pending.extend(current.exceptions)
        if current.__cause__ is not None:
            pending.append(current.__cause__)
        elif current.__context__ is not None and not current.__suppress_context__:
            pending.append(current.__context__)


def _find_retry_after(exception: BaseException) -> tuple[BaseException, float] | None:
    """Return the first exception in *exception*'s chain with a usable ``retry_after``, and its seconds."""
    for current in _walk_exceptions(exception):
        seconds = getattr(current, "retry_after", None)
        if (
            isinstance(seconds, (int, float))
            and not isinstance(seconds, bool)
            and math.isfinite(seconds)
            and seconds >= 0
        ):
            return current, float(seconds)
    return None


class RetryAfterPolicy(ExceptionRetryPolicy):
    """
    Wait as long as the service asked before the task runs again.

    A service that throttles a caller or is briefly unavailable often says how long to wait, for
    instance in an HTTP ``Retry-After`` header. A hook that raises such a failure keeps that wait on
    its exception as ``retry_after``, a number of seconds. This policy reads it from the exception
    or from any exception in its chain (``__cause__``, ``__context__``, or a member of an
    ``ExceptionGroup``), so a failure wrapped by the code between the hook and the task still
    counts. ``raise ... from None`` ends the chain.

    Rules are evaluated as in :class:`ExceptionRetryPolicy`, first match wins:

    * A rule that retries or reschedules waits the ``retry_after``, or its own ``retry_delay`` when
      that is longer. Without a ``retry_after``, the rule applies as it is. Once a reschedule
      reaches its bound, the task's own ``retry_delay`` applies instead.
    * A rule that fails or returns DEFAULT applies as it is, whatever the exception carries.
    * When no rule matches and the exception carries a ``retry_after``, the task is retried after
      it, still within its ``retries``. Otherwise *default* applies.

    With no rules, any failure that carries a ``retry_after`` is retried after it::

        @task(retries=5, retry_policy=RetryAfterPolicy(max_delay=timedelta(minutes=30)))
        def read_site(): ...

    The wait replaces the task's ``retry_delay``, its backoff and its ``max_retry_delay``, so a
    service could ask for a long one; *max_delay* caps it. A capped retry comes back before the
    service asked and may be refused again.

    :param rules: Rules evaluated in order before the ``retry_after`` of an unmatched failure.
    :param default: The action when no rule matches and the exception carries no ``retry_after``.
    :param max_delay: The longest wait taken from a ``retry_after``, one hour by default.
    """

    def __init__(
        self,
        rules: list[RetryRule] | None = None,
        default: RetryAction = RetryAction.DEFAULT,
        max_delay: timedelta = timedelta(hours=1),
    ) -> None:
        super().__init__(rules=rules or [], default=default)
        if max_delay <= timedelta(0):
            raise ValueError(f"max_delay must be positive, got {max_delay}.")
        self.max_delay = max_delay

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        decision = super().evaluate(exception, try_number, max_tries, context)
        found = _find_retry_after(exception)
        if found is None:
            return decision
        if not any(rule.matches(exception) for rule in self.rules):
            decision = RetryDecision.retry()
        elif decision.action not in _WAITING_ACTIONS:
            return decision

        source, seconds = found
        asked = f"{type(source).__name__} asked to retry after {seconds:g}s"
        max_seconds = self.max_delay.total_seconds()
        # Cap the number, not the timedelta: a large enough number does not fit in one.
        delay = timedelta(seconds=min(seconds, max_seconds))
        if seconds > max_seconds:
            asked = f"{asked}, capped at max_delay={self.max_delay}"
        if decision.retry_delay is not None and decision.retry_delay > delay:
            delay = decision.retry_delay
        reason = f"{decision.reason}; {asked}" if decision.reason else asked
        return replace(decision, retry_delay=delay, reason=reason)

    # -- Serialization -------------------------------------------------------

    def serialize(self) -> dict[str, Any]:
        result = super().serialize()
        result["__type"] = "RetryAfterPolicy"
        result["max_delay"] = self.max_delay.total_seconds()
        return result

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> RetryAfterPolicy:
        return cls(
            rules=[RetryRule.deserialize(r) for r in data["rules"]],
            default=RetryAction(data.get("default", "default")),
            max_delay=timedelta(seconds=data["max_delay"]),
        )

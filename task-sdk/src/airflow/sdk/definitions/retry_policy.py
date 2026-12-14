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
Pluggable retry policies for Airflow tasks.

A ``retry_policy`` parameter on any task or operator evaluates the actual
exception at failure time and returns a :class:`RetryDecision` that can
override the retry/fail decision and the retry delay, or reschedule the task
without using a retry.
"""

from __future__ import annotations

import abc
import logging
import math
from dataclasses import dataclass, field, replace
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from airflow.sdk.definitions.context import Context

log = logging.getLogger(__name__)

__all__ = [
    "ChainRetryPolicy",
    "ExceptionRetryPolicy",
    "RetryAction",
    "RetryAfterPolicy",
    "RetryDecision",
    "RetryPolicy",
    "RetryRule",
]


class RetryAction(Enum):
    """What should happen after a failure."""

    RETRY = "retry"
    """Retry the task.

    The retry is still subject to the task's ``retries`` count -- the policy
    can fail a task earlier but cannot extend past the configured maximum.
    When all retries are exhausted, RETRY fails the task like DEFAULT does,
    but still records the policy's reason; DEFAULT records none.
    """

    FAIL = "fail"
    """Fail immediately, skip remaining retries."""

    DEFAULT = "default"
    """Fall through to standard retry logic."""

    RESCHEDULE = "reschedule"
    """Run the task again later without using a retry.

    For a failure caused by a system outside Airflow that the task drives not being ready
    yet, such as a cluster with no free capacity or a full resource quota. The task goes to
    ``up_for_reschedule``: the try number and ``retries`` are untouched, and
    ``on_retry_callback`` does not fire.

    A reschedule must be bounded by ``max_reschedules``, ``reschedule_timeout``, or both.
    Once a bound is reached, the failure goes through the standard retry logic instead.
    """


def _validate_reschedule_bounds(
    action: RetryAction, max_reschedules: int | None, reschedule_timeout: timedelta | None
) -> None:
    if action is not RetryAction.RESCHEDULE:
        if max_reschedules is not None or reschedule_timeout is not None:
            raise ValueError(
                f"max_reschedules and reschedule_timeout only apply to RetryAction.RESCHEDULE, not {action}."
            )
        return
    if max_reschedules is None and reschedule_timeout is None:
        raise ValueError("RetryAction.RESCHEDULE needs max_reschedules, reschedule_timeout, or both.")
    if max_reschedules is not None and max_reschedules < 1:
        raise ValueError(f"max_reschedules must be at least 1, got {max_reschedules}.")
    if reschedule_timeout is not None and reschedule_timeout <= timedelta(0):
        raise ValueError(f"reschedule_timeout must be positive, got {reschedule_timeout}.")


@dataclass(frozen=True)
class RetryDecision:
    """The result of evaluating a :class:`RetryPolicy`."""

    action: RetryAction = RetryAction.DEFAULT
    retry_delay: timedelta | None = None
    """Override delay for this specific retry or reschedule.  ``None`` uses the task's ``retry_delay``."""
    reason: str | None = None
    """Human-readable reason, logged and stored on the task instance."""
    max_reschedules: int | None = None
    """For RESCHEDULE: how many reschedules of this try, from any cause, before the standard retry logic applies."""
    reschedule_timeout: timedelta | None = None
    """For RESCHEDULE: how long after this try's first reschedule the standard retry logic applies instead."""

    def __post_init__(self) -> None:
        _validate_reschedule_bounds(self.action, self.max_reschedules, self.reschedule_timeout)

    @classmethod
    def fail(cls, reason: str | None = None) -> RetryDecision:
        """Don't retry.  Mark as failed."""
        return cls(action=RetryAction.FAIL, reason=reason)

    @classmethod
    def retry(cls, delay: timedelta | None = None, reason: str | None = None) -> RetryDecision:
        """Retry, optionally with a custom delay."""
        return cls(action=RetryAction.RETRY, retry_delay=delay, reason=reason)

    @classmethod
    def reschedule(
        cls,
        delay: timedelta | None = None,
        *,
        max_reschedules: int | None = None,
        reschedule_timeout: timedelta | None = None,
        reason: str | None = None,
    ) -> RetryDecision:
        """Run the task again after *delay* without using a retry, within the given bounds."""
        return cls(
            action=RetryAction.RESCHEDULE,
            retry_delay=delay,
            reason=reason,
            max_reschedules=max_reschedules,
            reschedule_timeout=reschedule_timeout,
        )

    @classmethod
    def default(cls) -> RetryDecision:
        """Use the task's standard retry behaviour."""
        return cls(action=RetryAction.DEFAULT)


class RetryPolicy(abc.ABC):
    """
    Base class for retry policies.

    Subclass this for custom retry logic.  The :meth:`evaluate` method runs
    in the **task worker process** and has full access to the exception object.
    The scheduler never calls this; it only sees the resulting state and
    optional delay override.
    """

    @abc.abstractmethod
    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        """
        Decide whether and how to retry given the failure.

        .. note::
           ``AirflowFailException`` and ``AirflowSensorTimeout`` always fail
           the task immediately.  The retry policy is never consulted for
           these exceptions.

        :param exception: The exception that caused the task failure.
        :param try_number: Current try number (1-based).
        :param max_tries: Maximum tries configured on the task.
        :param context: Airflow task context (may be ``None``).
        """

    def serialize(self) -> dict[str, Any]:
        """
        Serialize this policy for DAG serialization.

        Must return a JSON-serializable dict.  The default implementation
        raises :class:`NotImplementedError`; policies whose configuration is plain
        data, like :class:`ExceptionRetryPolicy`, provide their own implementation.
        Nothing in Airflow calls this: a Dag's ``retry_policy`` is re-created by
        parsing the Dag file on the worker.
        """
        raise NotImplementedError(f"{type(self).__name__} must implement serialize()")

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> RetryPolicy:
        """Deserialize from a JSON dict produced by :meth:`serialize`."""
        raise NotImplementedError


ExceptionSpec = type[BaseException] | str
"""A single exception class or dotted import path string."""


@dataclass
class RetryRule:
    """
    A single exception-to-behaviour mapping.

    :param exception: Exception class, dotted import path string, or a
        **list** of either.  When a list is provided, the rule matches if
        the exception matches *any* entry in the list.

        .. code-block:: python

            # Single exception
            RetryRule(exception=ConnectionError, action=RetryAction.RETRY)

            # Multiple exceptions sharing the same behaviour
            RetryRule(
                exception=[ConnectionError, TimeoutError, "requests.exceptions.HTTPError"],
                action=RetryAction.RETRY,
                retry_delay=timedelta(seconds=30),
            )

    :param action: What to do when this rule matches.
    :param retry_delay: Override the retry delay for this specific error.
        For RESCHEDULE, the delay before the task runs again.
    :param reason: Human-readable reason logged with the decision.
    :param match_subclasses: When ``True`` (default), uses ``isinstance``
        for matching.  When ``False``, only exact type matches count.
    :param max_reschedules: For RESCHEDULE, how many times a try may be
        rescheduled before the standard retry logic applies.  Every reschedule
        of the try counts, including a sensor's pokes.
    :param reschedule_timeout: For RESCHEDULE, how long after the try's first
        reschedule the standard retry logic applies instead.  A RESCHEDULE
        rule needs ``max_reschedules``, ``reschedule_timeout``, or both.
    """

    exception: ExceptionSpec | list[ExceptionSpec]
    action: RetryAction = RetryAction.RETRY
    retry_delay: timedelta | None = None
    reason: str | None = None
    match_subclasses: bool = True
    max_reschedules: int | None = None
    reschedule_timeout: timedelta | None = None

    def __post_init__(self) -> None:
        _validate_reschedule_bounds(self.action, self.max_reschedules, self.reschedule_timeout)
        # Normalise to a list for uniform handling.
        specs = self.exception if isinstance(self.exception, list) else [self.exception]
        for spec in specs:
            if isinstance(spec, str):
                if not spec or "." not in spec:
                    raise ValueError(
                        f"RetryRule exception string must be a dotted import path "
                        f"(e.g. 'builtins.ValueError'), got {spec!r}"
                    )
                try:
                    from airflow.sdk.module_loading import import_string

                    import_string(spec)
                except (ImportError, AttributeError):
                    log.warning(
                        "RetryRule: exception class %r could not be imported at parse time. "
                        "It may resolve on the worker, but check for typos.",
                        spec,
                    )

    @property
    def _specs(self) -> list[ExceptionSpec]:
        """Normalised list of exception specs."""
        return self.exception if isinstance(self.exception, list) else [self.exception]

    @property
    def exception_path(self) -> str:
        """Dotted import path(s) of the exception class(es)."""
        paths = []
        for spec in self._specs:
            if isinstance(spec, str):
                paths.append(spec)
            else:
                paths.append(f"{spec.__module__}.{spec.__qualname__}")
        return paths[0] if len(paths) == 1 else ",".join(paths)

    def matches(self, exc: BaseException) -> bool:
        """Return ``True`` if *exc* matches any exception in this rule."""
        resolved = self._resolve_exception_classes()
        if not resolved:
            return False
        if self.match_subclasses:
            return isinstance(exc, tuple(resolved))
        return type(exc) in resolved

    _resolved_classes: list[type[BaseException]] | None | object = field(
        default=object, init=False, repr=False, compare=False
    )

    def _resolve_exception_classes(self) -> list[type[BaseException]]:
        """Resolve all exception specs to classes, caching the result."""
        if self._resolved_classes is not object:
            return self._resolved_classes or []  # type: ignore[return-value]

        from airflow.sdk.module_loading import import_string

        resolved: list[type[BaseException]] = []
        for spec in self._specs:
            if isinstance(spec, type):
                resolved.append(spec)
            else:
                try:
                    resolved.append(import_string(spec))
                except (ImportError, AttributeError):
                    log.warning("Could not import exception class %r, it will not match", spec)

        self._resolved_classes = resolved if resolved else None
        return resolved

    # -- Serialization -------------------------------------------------------

    def serialize(self) -> dict[str, Any]:
        specs = self._specs
        exc_paths = []
        for spec in specs:
            if isinstance(spec, str):
                exc_paths.append(spec)
            else:
                exc_paths.append(f"{spec.__module__}.{spec.__qualname__}")

        result: dict[str, Any] = {
            "exception": exc_paths if len(exc_paths) > 1 else exc_paths[0],
            "action": self.action.value,
            "match_subclasses": self.match_subclasses,
        }
        if self.retry_delay is not None:
            result["retry_delay"] = self.retry_delay.total_seconds()
        if self.reason is not None:
            result["reason"] = self.reason
        if self.max_reschedules is not None:
            result["max_reschedules"] = self.max_reschedules
        if self.reschedule_timeout is not None:
            result["reschedule_timeout"] = self.reschedule_timeout.total_seconds()
        return result

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> RetryRule:
        return cls(
            exception=data["exception"],
            action=RetryAction(data["action"]),
            retry_delay=timedelta(seconds=data["retry_delay"]) if "retry_delay" in data else None,
            reason=data.get("reason"),
            match_subclasses=data.get("match_subclasses", True),
            max_reschedules=data.get("max_reschedules"),
            reschedule_timeout=(
                timedelta(seconds=data["reschedule_timeout"]) if "reschedule_timeout" in data else None
            ),
        )


class ExceptionRetryPolicy(RetryPolicy):
    """
    Declarative exception-to-behaviour mapping.

    Rules are evaluated in order; the first matching rule wins.
    If no rule matches, the *default* action applies.

    Example::

        retry_policy = ExceptionRetryPolicy(
            rules=[
                RetryRule(
                    exception="requests.exceptions.HTTPError",
                    action=RetryAction.RETRY,
                    retry_delay=timedelta(minutes=5),
                    reason="Likely rate limit, backing off",
                ),
                RetryRule(
                    exception="google.auth.exceptions.RefreshError",
                    action=RetryAction.FAIL,
                    reason="Auth failure, not retryable",
                ),
            ],
        )
    """

    def __init__(
        self,
        rules: list[RetryRule],
        default: RetryAction = RetryAction.DEFAULT,
    ) -> None:
        if default is RetryAction.RESCHEDULE:
            raise ValueError(
                "ExceptionRetryPolicy default cannot be RESCHEDULE, which needs bounds; "
                "use a RetryRule with max_reschedules or reschedule_timeout instead."
            )
        self.rules = rules
        self.default = default

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        for rule in self.rules:
            if rule.matches(exception):
                return RetryDecision(
                    action=rule.action,
                    retry_delay=rule.retry_delay,
                    reason=rule.reason or f"Matched rule for {type(exception).__name__}",
                    max_reschedules=rule.max_reschedules,
                    reschedule_timeout=rule.reschedule_timeout,
                )
        return RetryDecision(action=self.default)

    # -- Serialization -------------------------------------------------------

    def serialize(self) -> dict[str, Any]:
        return {
            "__type": "ExceptionRetryPolicy",
            "rules": [r.serialize() for r in self.rules],
            "default": self.default.value,
        }

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> ExceptionRetryPolicy:
        rules = [RetryRule.deserialize(r) for r in data["rules"]]
        default = RetryAction(data.get("default", "default"))
        return cls(rules=rules, default=default)


_WAITING_ACTIONS = frozenset({RetryAction.RETRY, RetryAction.RESCHEDULE})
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
    :class:`RetryDecision`, is logged and treated as DEFAULT. ``BaseException`` propagates.

    The winning decision's reason names the policy that decided, then what every earlier policy
    said: ``HTTPStatusRetryPolicy: HTTP 404 (after ExceptionRetryPolicy: no decision)``. The
    worker stores it as ``retry_reason`` on a RETRY or a FAIL, and on a RESCHEDULE past its
    bound; it logs it on a RESCHEDULE that goes ahead or when no policy decided.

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

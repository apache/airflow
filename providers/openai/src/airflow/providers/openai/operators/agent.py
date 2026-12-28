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

import math
import time
from collections.abc import Iterable, Mapping, Sequence
from datetime import timedelta
from functools import cached_property
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseOperator, conf
from airflow.providers.openai.exceptions import OpenAIAgentSessionError, OpenAITriggerEventError
from airflow.providers.openai.hooks.openai import OpenAIHook
from airflow.providers.openai.triggers.agent import OpenAIAgentSessionTrigger

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

_SET_OUTCOME_EVENT_TYPE = "agent.session.input.set_outcome"


class _OutcomeNotSet:
    """Type of the ``outcome`` default, which tells an omitted outcome from one that is ``None``."""

    # Airflow serializes this default as a string, so a repr with a memory address would change the Dag hash.
    def __repr__(self) -> str:
        return "NOTSET"


# Check with isinstance, not ``is``: copying a Dag deepcopies the operator's attributes.
_OUTCOME_NOT_SET = _OutcomeNotSet()


class OpenAIAgentSessionOperator(BaseOperator):
    """
    Run a task in a fresh OpenAI Managed Agents session and return its session ID.

    Without ``outcome``, the task waits for the first turn. With ``outcome``, it waits for the
    verdict of the outcome evaluation, which can include several revision turns.

    The session is retained for downstream retrieval of items and artifacts. A retry
    creates a new session and can repeat external side effects.

    :param input: Initial user message. (templated)
    :param environment: SDK environment configuration or template reference. (templated)
    :param agent_id: Saved agent ID. Alternatively supply agent.model in session_kwargs. (templated)
    :param session_kwargs: Additional SDK session creation arguments, such as agent,
        vault_ids and metadata. Must not contain input, environment, agent_id or stream,
        nor events when ``outcome`` is set. Its events must not contain a ``set_outcome``
        event; use ``outcome`` instead. Its extra_body must not contain events. (templated)
    :param outcome: Outcome that the session's work is evaluated against, with the keys
        ``model``, ``input`` (the evaluation criteria) and ``max_iterations`` (1 to 10).
        When set, the task succeeds only if the evaluation passes. Omit it to run without
        an evaluation; ``None`` is rejected. (templated)
    :param conn_id: OpenAI connection ID. (templated)
    :param deferrable: Release the worker while waiting for completion.
    :param poll_interval: Seconds between polls.
    :param timeout: Maximum seconds to wait for the initial turn, or with ``outcome`` for all
        revisions and evaluations. A shorter ``execution_timeout`` still applies and preempts
        the cancel-on-timeout path.
    """

    template_fields: Sequence[str] = (
        "input",
        "environment",
        "agent_id",
        "session_kwargs",
        "outcome",
        "conn_id",
    )
    template_fields_renderers = {"environment": "json", "session_kwargs": "json", "outcome": "json"}

    def __init__(
        self,
        *,
        input: str,
        environment: dict[str, Any],
        agent_id: str | None = None,
        session_kwargs: dict[str, Any] | None = None,
        outcome: dict[str, Any] | _OutcomeNotSet = _OUTCOME_NOT_SET,
        conn_id: str = OpenAIHook.default_conn_name,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        poll_interval: float = 10,
        timeout: float = 3600,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        for name, value in (("poll_interval", poll_interval), ("timeout", timeout)):
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and positive")
        self.input = input
        self.environment = environment
        self.agent_id = agent_id
        self.session_kwargs = session_kwargs or {}
        self.outcome = outcome
        self.conn_id = conn_id
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.timeout = timeout
        self.session_id: str | None = None

    @cached_property
    def hook(self) -> OpenAIHook:
        """Return the connection's OpenAI hook."""
        return OpenAIHook(conn_id=self.conn_id)

    def execute(self, context: Context) -> str:
        reserved = {"input", "environment", "agent_id", "stream"} & self.session_kwargs.keys()
        if reserved:
            raise ValueError(f"Reserved session_kwargs: {sorted(reserved)}")
        agent = self.session_kwargs.get("agent")
        if agent is not None and not isinstance(agent, dict):
            raise ValueError("session_kwargs['agent'] must be a dict of SDK agent fields")
        if not self.agent_id and not (agent or {}).get("model"):
            raise ValueError("Supply agent_id or session_kwargs['agent']['model']")
        if not self.input:
            raise ValueError("input must not be empty")
        extra_body = self.session_kwargs.get("extra_body")
        # The SDK merges extra_body into the request last, so its events skip the checks on events
        # and replace the ones that carry the outcome.
        if isinstance(extra_body, Mapping) and "events" in extra_body:
            raise ValueError(
                "session_kwargs['extra_body'] must not contain events. Replace a set_outcome event with "
                "the outcome argument. Pass other events in session_kwargs['events'], which cannot be "
                "combined with outcome."
            )
        create_kwargs = dict(self.session_kwargs)
        events = create_kwargs.get("events")
        # The SDK takes any iterable. Copy it so that a one-shot iterator can be both checked and sent.
        if isinstance(events, Iterable) and not isinstance(events, (str, bytes, Mapping)):
            events = create_kwargs["events"] = list(events)
        if isinstance(self.outcome, _OutcomeNotSet):
            self._reject_set_outcome_event(events)
        else:
            self._validate_outcome(self.outcome)
        if self.agent_id:
            create_kwargs["agent_id"] = self.agent_id
        if not isinstance(self.outcome, _OutcomeNotSet):
            create_kwargs["events"] = [{"type": _SET_OUTCOME_EVENT_TYPE, "outcome": self.outcome}]
        session = self.hook.create_agent_session(
            input=self.input, environment=self.environment, **create_kwargs
        )
        self.session_id = session.id
        outcome_kwargs: dict[str, Any] = {}
        if not isinstance(self.outcome, _OutcomeNotSet):
            outcome_kwargs = {
                "outcome_id": session.outcome.id if session.outcome is not None else None,
                "outcome_max_iterations": self.outcome["max_iterations"],
            }
        try:
            if self.do_xcom_push:
                context["ti"].xcom_push(key="session_id", value=session.id)
                if outcome_kwargs.get("outcome_id"):
                    context["ti"].xcom_push(key="outcome_id", value=outcome_kwargs["outcome_id"])
            if self.deferrable:
                self.defer(
                    trigger=OpenAIAgentSessionTrigger(
                        conn_id=self.conn_id,
                        session_id=session.id,
                        poll_interval=self.poll_interval,
                        end_time=time.time() + self.timeout,
                        **outcome_kwargs,
                    ),
                    method_name="execute_complete",
                    kwargs={"session_id": session.id},
                    timeout=self.execution_timeout
                    or timedelta(seconds=self.timeout + self.poll_interval + 60),
                )
            deadline = time.monotonic() + self.timeout
            consecutive_failures = 0
            while time.monotonic() < deadline:
                try:
                    result = self.hook.poll_agent_session(session.id, **outcome_kwargs)
                except Exception as exc:
                    consecutive_failures += 1
                    if consecutive_failures >= OpenAIHook.MAX_CONSECUTIVE_POLL_FAILURES:
                        raise
                    self.log.warning("Polling agent session %s failed (%s); retrying.", session.id, exc)
                else:
                    consecutive_failures = 0
                    if result is not None:
                        break
                time.sleep(min(self.poll_interval, max(0, deadline - time.monotonic())))
            else:
                message = f"Agent session {session.id} timed out"
                if outcome_kwargs.get("outcome_id"):
                    message += f" (outcome {outcome_kwargs['outcome_id']})"
                raise OpenAIAgentSessionError(message)
        except Exception:
            self.on_kill()
            raise
        return self.execute_complete(context, result, session_id=session.id)

    def _reject_set_outcome_event(self, events: Any) -> None:
        if isinstance(events, list) and any(
            isinstance(event, Mapping) and event.get("type") == _SET_OUTCOME_EVENT_TYPE for event in events
        ):
            raise ValueError(
                "session_kwargs['events'] must not contain a set_outcome event, because the task would "
                "not wait for the verdict. Use the outcome argument instead."
            )

    def _validate_outcome(self, outcome: Any) -> None:
        if outcome is None:
            raise ValueError(
                "outcome is None. Omit it to run without an evaluation, or check the template, "
                "upstream task or mapped value that it comes from."
            )
        if not isinstance(outcome, dict):
            raise ValueError("outcome must be a dict")
        missing = [key for key in ("model", "input", "max_iterations") if key not in outcome]
        if missing:
            raise ValueError(f"outcome is missing required keys: {missing}")
        for key in ("model", "input"):
            if not outcome[key]:
                raise ValueError(f"outcome['{key}'] must not be empty")
        max_iterations = outcome["max_iterations"]
        if (
            isinstance(max_iterations, bool)
            or not isinstance(max_iterations, int)
            or not 1 <= max_iterations <= 10
        ):
            raise ValueError(
                "outcome['max_iterations'] must be an int from 1 to 10. To render it from a template, "
                "set render_template_as_native_obj=True on the Dag."
            )
        if "events" in self.session_kwargs:
            raise ValueError("session_kwargs['events'] cannot be combined with outcome")

    def execute_complete(self, context: Context, event: Any = None, session_id: str | None = None) -> str:
        """Validate completion, record usage, and return the owned session ID."""
        self.session_id = session_id or self.session_id
        if (
            not isinstance(event, dict)
            or event.get("status") not in ("success", "error", "timeout")
            or not self.session_id
            or event.get("session_id") != self.session_id
        ):
            self.on_kill()
            raise OpenAITriggerEventError("Invalid Managed Agents trigger event")
        if event["status"] != "success":
            self.on_kill()
        if self.do_xcom_push:
            try:
                if event.get("turn_id"):
                    context["ti"].xcom_push(key="turn_id", value=event["turn_id"])
                usage = event.get("usage")
                if usage is not None:
                    context["ti"].xcom_push(
                        key="usage", value={**usage, "try_number": context["ti"].try_number}
                    )
            except Exception:
                self.log.exception("Could not record agent turn usage for session %s", self.session_id)
        if event["status"] != "success":
            raise OpenAIAgentSessionError(event.get("message", "Agent session failed"))
        return self.session_id

    def on_kill(self) -> None:
        """Request cancellation without deleting session history or artifacts."""
        if self.session_id:
            try:
                if not isinstance(self.outcome, _OutcomeNotSet):
                    self.hook.cancel_agent_session(self.session_id, clear_outcome=True)
                else:
                    self.hook.cancel_agent_session(self.session_id)
            except Exception:
                self.log.exception("Could not cancel agent session %s", self.session_id)

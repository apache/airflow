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
"""LLM-driven branching operator."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from enum import Enum
from typing import TYPE_CHECKING, Any

from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.ai.policies.decision import BranchOption, DecisionPolicy
from airflow.providers.common.ai.utils.decision import (
    BARE_OUTPUT_FIELD,
    Judgement,
    ModelConfidence,
    check_uncertain_action,
    decision_record,
    describe_confidence,
    described_choices,
    failed_record,
    initial_decided_by,
    policy_record,
    threshold_for,
)
from airflow.providers.common.ai.utils.prompt import describe_prompt
from airflow.providers.common.ai.utils.usage import coerce_usage_limits
from airflow.providers.standard.exceptions import HITLRejectException
from airflow.providers.standard.operators.branch import BranchMixIn

if TYPE_CHECKING:
    from pydantic_ai import Agent
    from pydantic_ai.agent import AgentRunResult

    from airflow.sdk import Context

__all__ = ["BranchOption", "DecisionPolicy", "LLMBranchOperator"]


def _branch_choices(
    task_id: str,
    downstream_task_ids: Iterable[str],
    descriptions: Mapping[str, str],
    configured: Iterable[str],
) -> type:
    """
    Build the type the model picks a branch from: one option per downstream task ID.

    Sorted so every worker sends the model the same option order: ``downstream_task_ids``
    is a set, and set order follows string hashing, which differs between processes. The
    option type itself comes from :func:`~airflow.providers.common.ai.utils.decision.described_choices`,
    so the model has to answer with one of the task IDs and reads each one's description
    from the schema.
    """
    task_ids = sorted(downstream_task_ids)
    unknown = sorted(set(configured) - set(task_ids))
    if unknown:
        raise ValueError(
            f"branches for {task_id!r} names {unknown}, which are not downstream tasks. "
            f"Downstream tasks: {task_ids}."
        )
    return described_choices("DownstreamTasks", {name: descriptions.get(name) for name in task_ids})


def _get_task_id(pick: Any) -> str:
    """Return the plain task ID: ``str`` Enum task IDs and custom Enum output types answer with a member."""
    return pick.value if isinstance(pick, Enum) else str(pick)


class LLMBranchOperator(LLMOperator, BranchMixIn):
    """
    Ask an LLM to choose which downstream task(s) to execute.

    Downstream task IDs are discovered automatically from the DAG topology
    and presented to the LLM as a constrained enum via pydantic-ai structured
    output. No text parsing or manual validation is needed.

    :param prompt: The prompt to send to the LLM.
    :param llm_conn_id: Connection ID for the LLM provider.
    :param model_id: Model identifier (e.g. ``"openai:gpt-6.1-sol"``).
        Overrides the model stored in the connection's extra field.
    :param fallback_conn_ids: Connection IDs to fail over to, in order, when
        the primary provider is unavailable. Overrides the ``fallback_conn_ids``
        set in the connection's extra field. ``None`` (default) reads the
        connection's own extra field; an explicit ``[]`` disables a chain
        configured there. See
        :class:`~airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook`
        for how blank entries in the list are dropped.
    :param system_prompt: System-level instructions for the LLM agent.
    :param branches: Optional mapping of downstream task ID to a :class:`BranchOption`, or
        to a string as shorthand for its description. The description travels in the
        output schema next to the option, so the model reads "here is an option, here is
        what it means" rather than guessing from the task ID; ``min_confidence`` on an
        option, which is experimental, is a bar for that branch alone. A downstream task
        without an entry is presented by its ID alone and takes the policy's bar; some
        decision-model servers refuse an option without a description, so describe every
        branch when the connection is a decision model. A key that is not a downstream task
        ID fails the task before the model is called. Descriptions support Jinja templating.
    :param allow_multiple_branches: When ``False`` (default) the LLM returns a
        single task ID. When ``True`` the LLM may return one or more task IDs.
    :param decision_policy: Experimental. A
        :class:`~airflow.providers.common.ai.policies.decision.DecisionPolicy`:
        the confidence a pick needs for the operator to branch on it without a person
        (``min_confidence``) and what happens under it (``on_uncertain``: ``"review"``,
        ``"fail"``, or ``"fallback"`` to ask the next connection in ``fallback_conn_ids``).
        Confidence comes from models that report one, such as a decision model;
        a text model reports none, which counts as uncertain. With ``"review"`` or ``"fail"``,
        swapping the connection therefore does not silently switch off a control the author
        set; with ``"fallback"``, a later connection that reports no confidence is accepted.
        A branch's own ``min_confidence`` overrides the policy's for that pick; with
        ``allow_multiple_branches`` the strictest bar among the picked branches applies.
        ``require_approval=True`` still sends every pick to a person regardless.
        Default ``None``: no gate.
    :param fail_on_reject: If ``True``, a rejected review fails the task
        instead of skipping the downstream tasks. Generally discouraged,
        as for :class:`~airflow.providers.standard.operators.hitl.ApprovalOperator`.
        Only takes effect when a review is opened. Default ``False``, unlike
        :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.
    :param model_settings: Pydantic AI ``ModelSettings`` for the model call, such as
        ``temperature`` or ``max_tokens``. See :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.
    :param output_retries: How many times the model is asked again when its output
        fails validation. See :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.

    ``usage_limits`` is inherited from
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.

    Human-in-the-Loop approval parameters are inherited from
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`
    (``require_approval``, ``approval_timeout``, ``on_approval_timeout``,
    ``allow_modifications``, ``approval_notifiers``, ``approval_assigned_users``,
    ``ignore_downstream_trigger_rules``).
    The task pauses after the LLM chooses the branch(es) and only skips the
    unselected downstream tasks once a reviewer approves. Rejecting the
    review skips the direct downstream tasks except teardowns, matching
    :class:`~airflow.providers.standard.operators.hitl.ApprovalOperator`;
    set ``fail_on_reject=True`` to fail the task instead, or
    ``ignore_downstream_trigger_rules=True`` to skip every downstream task
    rather than only the direct ones. The review form
    lists the valid downstream task IDs; with ``allow_modifications=True``
    the editable choice is rendered as a dropdown of those IDs (single-branch
    mode) or a multi-select of them (``allow_multiple_branches=True``), and
    the reviewed branch(es) are validated against the downstream task IDs
    before branching.
    """

    inherits_from_skipmixin = True

    template_fields: Sequence[str] = (*LLMOperator.template_fields, "branches")

    def __init__(
        self,
        *,
        branches: Mapping[str, BranchOption | str] | None = None,
        allow_multiple_branches: bool = False,
        fail_on_reject: bool = False,
        **kwargs: Any,
    ) -> None:
        if "output_type" in kwargs:
            raise TypeError(
                "LLMBranchOperator does not accept 'output_type'; it builds the output type "
                "itself from the downstream task IDs."
            )
        super().__init__(fail_on_reject=fail_on_reject, **kwargs)
        self.branches = self._normalize_branches(branches)
        self.allow_multiple_branches = allow_multiple_branches

    def _normalize_branches(
        self, branches: Mapping[str, BranchOption | str] | None
    ) -> dict[str, BranchOption] | None:
        if not branches:
            return None
        if not isinstance(branches, Mapping):
            raise TypeError(
                f"branches must be a mapping of task ID to BranchOption or description, got "
                f"{type(branches).__name__}. Template the descriptions inside the mapping, not the mapping itself."
            )
        options = {
            str(name): option if isinstance(option, BranchOption) else BranchOption(description=option)
            for name, option in branches.items()
        }
        raised = sorted(name for name, option in options.items() if option.min_confidence is not None)
        if raised and self.decision_policy.min_confidence is None:
            raise ValueError(
                f"branches {raised} set min_confidence but decision_policy has none to inherit for the "
                "other branches. Set DecisionPolicy(min_confidence=...) to the bar the rest take."
            )
        return options

    @property
    def _branch_bars(self) -> dict[str, float]:
        return {
            name: option.min_confidence
            for name, option in (self.branches or {}).items()
            if option.min_confidence is not None
        }

    @property
    def _descriptions(self) -> dict[str, str]:
        return {
            name: option.description for name, option in (self.branches or {}).items() if option.description
        }

    def _check_has_downstream_tasks(self) -> None:
        if not self.downstream_task_ids:
            raise ValueError(
                f"{self.task_id!r} has no downstream tasks. "
                "LLMBranchOperator requires at least one downstream task to branch into."
            )

    def _build_unanswered_record(self, rejected: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            **super()._build_unanswered_record(rejected),
            "policy": policy_record(self.decision_policy, self._branch_bars),
            "descriptions": self._descriptions or None,
        }

    def build_agent(self) -> Agent[object, Any]:
        """Build the agent this task runs, whose output type is one of the downstream task IDs."""
        self._check_has_downstream_tasks()
        choice_type = _branch_choices(
            self.task_id, self.downstream_task_ids, self._descriptions, configured=self.branches or ()
        )
        output_type: Any = list[choice_type] if self.allow_multiple_branches else choice_type  # type: ignore[valid-type]
        return self._create_agent(output_type=output_type, instructions=self.system_prompt)

    def _judge(self, result: AgentRunResult[Any]) -> Judgement:
        output = result.output
        # The output type validated the pick, so it is a task ID, or a list of them.
        branches: str | list[str] = (
            [_get_task_id(item) for item in output] if isinstance(output, list) else _get_task_id(output)
        )
        picked = [branches] if isinstance(branches, str) else branches
        # The pick is one field, ``response``; its confidence is what the bar is compared against.
        model_confidence = ModelConfidence.from_result(result)
        connection, accept_missing = self._answering_connection(result)
        return Judgement(
            model_confidence=model_confidence,
            proposed=branches,
            confidence=model_confidence.confidence.get(BARE_OUTPUT_FIELD),
            threshold=threshold_for(self.decision_policy.min_confidence, self._branch_bars, picked),
            connection=connection,
            accept_missing=accept_missing,
        )

    def execute(self, context: Context) -> str | Iterable[str] | None:
        if self._may_review:
            self.validate_approval_prompt()  # type: ignore[misc]

        self._check_has_downstream_tasks()
        descriptions = self._descriptions
        if self.branches:
            undescribed = sorted(set(self.downstream_task_ids) - set(descriptions))
            if undescribed:
                self.log.debug("Branches presented by task ID alone (no description): %s", undescribed)

        # Coerced first so a bad rendered value fails before the expensive setup below.
        usage_limits = coerce_usage_limits(self.usage_limits)
        self._check_fallback_chain()

        policy = self.decision_policy
        rejected: list[dict[str, Any]] | None = [] if policy.falls_back else None
        agent = self.build_agent()
        result = self._run_llm(context, agent, self.prompt, usage_limits=usage_limits, rejected=rejected)

        judgement = self._judge(result)
        branches: str | list[str] = judgement.proposed

        model_confidence = judgement.model_confidence
        threshold = judgement.threshold
        confidence = judgement.confidence
        review = judgement.review(require_approval=self.require_approval)
        record = {
            **decision_record(
                model_confidence=model_confidence,
                proposed=branches,
                action=None if review else branches,
                threshold=threshold,
                review=review,
                decided_by=initial_decided_by(review, policy.on_uncertain),
                policy=policy_record(policy, self._branch_bars),
            ),
            # On every record, not only reviewed ones: the record is read after the Dag file may have
            # changed, and a few hundred bytes per run is the price of it explaining itself.
            "descriptions": descriptions or None,
        }
        if rejected is not None:
            record |= {"connection": judgement.connection, "rejected": rejected}
        if not branches:
            if rejected is not None:
                self._push_decision(context, failed_record(record))
            raise ValueError(
                f"LLM selected no branches for {self.task_id!r}, which would skip every downstream task."
            )
        self._push_decision(context, record)
        check_uncertain_action(
            review,
            policy.on_uncertain,
            what=f"branch task {self.task_id!r}",
            confidence=confidence,
            threshold=threshold,
        )

        if review:
            self._log_review(review, confidence, threshold)
            choices = sorted(self.downstream_task_ids)
            chosen = branches if isinstance(branches, str) else json.dumps(branches)
            body = (
                f"Valid branches: {', '.join(f'`{c}`' for c in choices)}\n\n"
                f"```\nPrompt: {describe_prompt(self.prompt)}\n\nChosen branch(es): {chosen}\n```"
            )
            if review != "require_approval" or model_confidence.confidence:
                body += "\n\n" + describe_confidence(model_confidence, BARE_OUTPUT_FIELD, threshold)
            modification_schema = (
                {"type": "array", "items": {"type": "string", "enum": choices}, "examples": choices}
                if self.allow_multiple_branches
                else {"type": "string", "enum": choices}
            )
            self._open_review(
                context, branches, body=body, modification_schema=modification_schema, decision=record
            )

        # do_branch may signal success by raising DownstreamTasksSkipped, so clear before it.
        self._clear_usage_budget(context)
        return self.do_branch(context, branches)

    def execute_complete(
        self,
        context: Context,
        generated_output: str,
        event: dict[str, Any],
        decision: dict[str, Any] | None = None,
    ) -> Any:
        """Resume after human review, validating the reviewed choice before branching."""
        try:
            # Not LLMOperator.execute_complete: the branch finalizes the decision record itself, with
            # the branches that ran, and there is no Pydantic output to rehydrate. The helper still
            # finalizes a rejection or timeout before the exception leaves.
            output = self._resume_after_review(context, generated_output, event, decision)
        except HITLRejectException as e:
            if self.fail_on_reject:
                raise
            self._skip_downstream_on_reject(context, e)
            return None
        branches = self._parse_reviewed_branches(output)
        selected = {branches} if isinstance(branches, str) else set(branches)
        invalid = selected - self.downstream_task_ids
        if invalid:
            raise ValueError(
                f"Reviewed branch(es) {sorted(invalid)} are not downstream tasks of "
                f"{self.task_id!r}. Valid choices: {sorted(self.downstream_task_ids)}."
            )
        self._finalize_decision(context, event, decision, action=branches)
        self._clear_usage_budget(context)
        return self.do_branch(context, branches)

    def _parse_reviewed_branches(self, output: str) -> str | list[str]:
        if not self.allow_multiple_branches:
            return output
        try:
            branches = json.loads(output)
        except json.JSONDecodeError as e:
            raise ValueError(
                f"Reviewed output {output!r} is not valid JSON. With "
                f"allow_multiple_branches=True the reviewed output must be a "
                f'JSON list of task IDs, e.g. ["task_a", "task_b"].'
            ) from e
        if not isinstance(branches, list) or not all(isinstance(b, str) for b in branches):
            raise ValueError(
                f"Reviewed output {output!r} must be a JSON list of task ID strings, "
                f'e.g. ["task_a", "task_b"].'
            )
        if not branches:
            raise ValueError(
                "Reviewed output selects no branches, which would skip every downstream "
                "task. Select at least one task ID, or reject the review instead."
            )
        return branches

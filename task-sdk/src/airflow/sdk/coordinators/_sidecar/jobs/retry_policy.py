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
"""
The retry policy job of the Python sidecar, for the tasks of a language SDK runtime.

A Dag can name a Python retry policy by import path. When a task fails, the runtime sends the error and the
supervisor asks the sidecar to evaluate that policy on it, as ``LangSdkTaskError``. The sidecar builds each
policy once, and keeps it for as long as it runs.

Only a timeout gives a decision: a call that runs past its timeout, or past the cap of the task's
``execution_timeout``, replies ``default``. Any other failure fails the call, so the runtime knows that no
policy decided.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal

from pydantic import AwareDatetime, BaseModel, Field, field_validator

from airflow.sdk.api.datamodels._generated import DagRun, TaskInstance
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import (
    CUT_SHORT_ERROR,
    SidecarCall,
    SidecarCallError,
    is_timeout_failure,
)
from airflow.sdk.definitions.retry_policy import RetryAction, RetryDecision, RetryPolicy
from airflow.sdk.exceptions import LangSdkTaskError
from airflow.sdk.execution_time.comms import LangSdkError, PythonRetryPolicyRef, RetryDecisionResult

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext


class RetryPolicyError(SidecarCallError):
    """A retry policy failed in the Python sidecar, or was never evaluated."""


class SidecarEvaluateRetryPolicy(SidecarCall[RetryDecisionResult]):
    """
    Evaluate the Python retry policy ``ref`` on ``error``, the failure of try ``ti.try_number`` of a task.

    The supervisor masks ``error`` before it sends this. ``timeout_seconds`` is how long the sidecar lets the
    evaluation run. The other fields are what the policy's context is built from.
    """

    type: Literal["SidecarEvaluateRetryPolicy"] = "SidecarEvaluateRetryPolicy"
    error: LangSdkError = Field(repr=False)
    ref: PythonRetryPolicyRef
    max_tries: int
    ti: TaskInstance
    dag_run: DagRun = Field(repr=False)
    multi_team: bool = False
    start_date: AwareDatetime
    timeout_seconds: float
    error_type = RetryPolicyError

    @field_validator("ti", mode="before")
    @classmethod
    def _read_the_workloads_model(cls, value: Any) -> Any:
        """Take the worker's ``TaskInstanceDTO``, which has these fields but is another class."""
        if isinstance(value, BaseModel) and not isinstance(value, TaskInstance):
            return value.model_dump()
        return value

    def get_timeout(self) -> float:
        return self.timeout_seconds

    def get_fallback(self, error: str) -> RetryDecisionResult | None:
        if error == CUT_SHORT_ERROR:
            return RetryDecisionResult(
                action=RetryAction.DEFAULT, reason="retry policy cut short by execution_timeout"
            )
        if is_timeout_failure(error):
            return RetryDecisionResult(action=RetryAction.DEFAULT, reason="retry policy timed out")
        return None


router = SidecarRouter()
"""Evaluates the Python retry policies that a runtime's Dag names."""


@router.handles(SidecarEvaluateRetryPolicy)
def evaluate(call: SidecarEvaluateRetryPolicy, ctx: SidecarContext) -> RetryDecisionResult:
    from airflow.sdk._shared.secrets_masker import redact
    from airflow.sdk.coordinators._sidecar.task_context import build_task_context
    from airflow.sdk.execution_time.context import set_current_team_name

    # Set before the policy is built, since its constructor may read a Connection or Variable of the team.
    set_current_team_name(call.dag_run.team_name)
    policy = _get_policy(ctx, call.ref)
    exception = LangSdkTaskError(
        call.error.message, language=call.error.language, error_types=call.error.error_types
    )
    if call.error.stack:
        exception.add_note(call.error.stack)
    context = build_task_context(
        call.ti,
        call.dag_run,
        max_tries=call.max_tries,
        start_date=call.start_date,
        multi_team=call.multi_team,
    )
    decision = policy.evaluate(
        exception=exception, try_number=call.ti.try_number, max_tries=call.max_tries, context=context
    )
    if not isinstance(decision, RetryDecision):
        raise TypeError(f"{type(policy).__name__} returned {decision!r} instead of a RetryDecision")
    reason = decision.reason
    return RetryDecisionResult(
        action=decision.action,
        retry_delay_seconds=_get_delay_seconds(decision),
        reason=None if reason is None else str(redact(reason)),
        max_reschedules=decision.max_reschedules,
        reschedule_timeout_seconds=(
            None if decision.reschedule_timeout is None else decision.reschedule_timeout.total_seconds()
        ),
    )


def _get_policy(ctx: SidecarContext, ref: PythonRetryPolicyRef) -> RetryPolicy:
    key = (ref.path, json.dumps(ref.kwargs, sort_keys=True))
    if (policy := ctx.retry_policies.get(key)) is None:
        policy = ctx.retry_policies[key] = _build_policy(ref)
    return policy


def _build_policy(ref: PythonRetryPolicyRef) -> RetryPolicy:
    """
    Return the policy that ``ref`` names.

    A path can name a policy instance, which takes no kwargs, or a policy class or a function that returns a
    policy, which are called with the kwargs.
    """
    from airflow.sdk.module_loading import import_string

    target = import_string(ref.path)
    if isinstance(target, RetryPolicy):
        if ref.kwargs:
            raise ValueError(f"{ref.path} is a retry policy instance, which takes no kwargs")
        return target
    if not callable(target):
        raise TypeError(f"{ref.path} is neither a retry policy nor a callable that returns one")
    policy = target(**ref.kwargs)
    if not isinstance(policy, RetryPolicy):
        raise TypeError(f"{ref.path} returned {policy!r} instead of a RetryPolicy")
    return policy


def _get_delay_seconds(decision: RetryDecision) -> float | None:
    """
    Return the delay that applies to ``decision``, in seconds.

    Python ignores a delay on any action but retry and reschedule, and runs a negative delay as 0.
    """
    if decision.retry_delay is None or decision.action not in (RetryAction.RETRY, RetryAction.RESCHEDULE):
        return None
    return max(decision.retry_delay, timedelta(0)).total_seconds()

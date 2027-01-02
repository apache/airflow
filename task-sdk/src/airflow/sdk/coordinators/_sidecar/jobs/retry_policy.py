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
supervisor asks the sidecar to evaluate that policy on it, as ``LangSdkTaskError``. The sidecar builds the
policy for each request.

Of the ways a call can fail, only running out of time still gives a decision: a call that passes its
timeout, that waits too long for the sidecar, or that reaches the cap of the task's ``execution_timeout``,
replies ``default``. Any other failure fails the call, so the runtime knows that no policy decided.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

from pydantic import AwareDatetime, Field

from airflow.sdk._shared.secrets_masker import redact
from airflow.sdk.api.datamodels._generated import DagRun, TaskInstance  # noqa: TC001
from airflow.sdk.coordinators._sidecar.app import SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallError, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.task_context import build_task_context
from airflow.sdk.definitions.retry_policy import RetryAction, RetryDecision, RetryPolicy
from airflow.sdk.exceptions import LangSdkTaskError
from airflow.sdk.execution_time.comms import LangSdkError, PythonRetryPolicyRef, RetryDecisionResult
from airflow.sdk.execution_time.context import set_current_team_name
from airflow.sdk.module_loading import import_string

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.context import SidecarContext


_QUEUE_TIMEOUT = 60.0
"""Seconds that a call may wait for the sidecar, such as behind an XCom upload that hangs."""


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

    def get_timeout(self) -> float:
        return self.timeout_seconds

    def get_queue_timeout(self) -> float:
        return _QUEUE_TIMEOUT

    def get_fallback(self, failure: SidecarCallFailed) -> RetryDecisionResult | None:
        match failure.kind:
            case "cut_short":
                reason = "retry policy cut short by execution_timeout"
            case "timed_out":
                reason = "retry policy timed out"
            case _:
                return None
        return RetryDecisionResult(action=RetryAction.DEFAULT, reason=reason)


router = SidecarRouter()
"""Evaluates the Python retry policies that a runtime's Dag names."""


@router.handles(SidecarEvaluateRetryPolicy)
def evaluate(call: SidecarEvaluateRetryPolicy, ctx: SidecarContext) -> RetryDecisionResult:
    # Set before the policy is built, since its constructor may read a Connection or Variable of the team.
    set_current_team_name(call.dag_run.team_name)
    policy = _build_policy(call.ref)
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
    result = RetryDecisionResult.from_decision(decision)
    if result.reason is not None:
        result.reason = str(redact(result.reason))
    return result


def _build_policy(ref: PythonRetryPolicyRef) -> RetryPolicy:
    """
    Return the policy that ``ref`` names.

    A path can name a policy instance, which takes no kwargs, or a policy class or a function that returns a
    policy, which are called with the kwargs.
    """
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

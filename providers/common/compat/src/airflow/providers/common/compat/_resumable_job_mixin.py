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
``ResumableJobMixin`` for every Airflow version a provider supports.

``ResumableJobMixin`` and the ``task_state_store`` it relies on arrived in Airflow 3.3, but the methods a
deferrable operator needs to reconnect before it calls ``defer()`` only arrived in Task SDK 1.5
(Airflow 3.5). :mod:`airflow.providers.common.compat.sdk` hands out the class built here:

- Airflow 3.5 and later: the SDK class itself.
- Airflow 3.3 and 3.4: the SDK class with ``get_resume_decision``, ``persist_job_id``,
  ``start_or_reconnect_job`` and ``record_deferred_job_outcome`` added.
- Below Airflow 3.3: a stand-in that submits a new job on every try, exactly what the operator did
  before it became durable.
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

if TYPE_CHECKING:
    from pydantic import JsonValue

    from airflow.sdk.definitions.context import Context
    from airflow.sdk.types import Logger


# TODO: Remove when Airflow 3.5.0 is the minimum version
class ResumeDecision(NamedTuple):
    """Stand-in for ``airflow.sdk.ResumeDecision`` on Airflow versions below 3.5."""

    action: Literal["reconnect", "already_succeeded", "resume", "submit"]
    external_id: JsonValue | None = None
    status: str | None = None


# TODO: Remove when Airflow 3.5.0 is the minimum version
class StartedJob(NamedTuple):
    """Stand-in for ``airflow.sdk.bases.resumablejobmixin.StartedJob`` on Airflow versions below 3.5."""

    decision: Literal["submitted", "resubmitted", "reconnected", "already_succeeded"]
    external_id: JsonValue
    previous_external_id: JsonValue | None = None


# TODO: Remove when Airflow 3.5.0 is the minimum version
class _ResumeDecisionBackport:
    """
    The deferrable operator methods of ``ResumableJobMixin`` as Task SDK 1.5 has them.

    The SDK's ``"resume"`` action is never returned, because ``resume_failed_job`` does not exist before
    Task SDK 1.5. The SDK's metrics, spans and logs banner records are left out.
    """

    if TYPE_CHECKING:
        durable: bool
        external_id_key: str
        log: Logger

        def submit_job(self, context: Context) -> JsonValue: ...
        def get_job_status(self, external_id: JsonValue, context: Context) -> str: ...
        def is_job_active(self, status: str) -> bool: ...
        def is_job_succeeded(self, status: str) -> bool: ...
        def poll_until_complete(self, external_id: JsonValue, context: Context) -> None: ...
        def get_job_result(self, external_id: JsonValue, context: Context) -> Any: ...

    def get_resume_decision(self, context: Context) -> ResumeDecision:
        """Decide whether to reconnect to the stored job, take its result, or submit a new one."""
        if not self.durable:
            return ResumeDecision("submit")

        task_state_store = context.get("task_state_store")
        if task_state_store is None:
            self.log.warning(
                "task_state_store not available in context, crash recovery is disabled for this run"
            )
            return ResumeDecision("submit")

        external_id_key = self.external_id_key
        external_id = task_state_store.get(external_id_key)
        if external_id is None:
            return ResumeDecision("submit")

        status = self.get_job_status(external_id, context)
        if self.is_job_active(status):
            self.log.info(
                "Reconnecting to existing job",
                external_id_key=external_id_key,
                external_id=external_id,
                status=status,
            )
            return ResumeDecision("reconnect", external_id)
        if self.is_job_succeeded(status):
            self.log.info(
                "Job already completed successfully, skipping resubmission",
                external_id_key=external_id_key,
                external_id=external_id,
            )
            return ResumeDecision("already_succeeded", external_id)
        self.log.warning(
            "Prior job in terminal state, resubmitting fresh",
            external_id_key=external_id_key,
            external_id=external_id,
            status=status,
        )
        return ResumeDecision("submit", external_id)

    def persist_job_id(self, context: Context, external_id: JsonValue) -> None:
        """Store a newly submitted job's external ID so a retry can reconnect to it."""
        if not self.durable or external_id is None:
            return
        task_state_store = context.get("task_state_store")
        if task_state_store is None:
            return
        task_state_store.set(self.external_id_key, external_id)

    def start_or_reconnect_job(self, context: Context) -> StartedJob:
        """Reconnect to the stored job or submit a new one, and return the job to wait on."""
        if not self.durable:
            return StartedJob("submitted", self.submit_job(context))
        decision = self.get_resume_decision(context)
        if decision.action == "reconnect":
            return StartedJob("reconnected", decision.external_id)
        if decision.action == "already_succeeded":
            return StartedJob("already_succeeded", decision.external_id)
        external_id = self.submit_job(context)
        self.persist_job_id(context, external_id)
        if decision.external_id is None:
            return StartedJob("submitted", external_id)
        return StartedJob("resubmitted", external_id, decision.external_id)

    def record_deferred_job_outcome(self, context: Context, *, succeeded: bool) -> None:
        """Do nothing: the logs banner this feeds arrived in Airflow 3.5."""


class StandInResumableJobMixin(_ResumeDecisionBackport):
    """Airflow < 3.3 stand-in: no ``task_state_store`` to resume from, so every try submits a new job."""

    external_id_key: str = "remote_job_id"

    def __init__(self, *, durable: bool | None = None, **kwargs: Any) -> None:
        # None means "left at its default", so only an explicit durable=True/False warns that it has no
        # effect here. The operators only forward durable when it is not None.
        if durable is not None:
            warnings.warn(
                "`durable` has no effect on Airflow versions below 3.3.",
                UserWarning,
                stacklevel=2,
            )
        super().__init__(**kwargs)
        self.durable = False

    def execute_resumable(self, context: Context) -> Any:
        external_id = self.submit_job(context)
        self.poll_until_complete(external_id, context)
        return self.get_job_result(external_id, context)


def build_resumable_job_mixin(sdk_mixin: type | None) -> type:
    """Return the mixin to hand out, given the SDK's ``ResumableJobMixin`` or ``None`` below 3.3."""
    if sdk_mixin is None:
        return StandInResumableJobMixin
    if hasattr(sdk_mixin, "get_resume_decision"):
        return sdk_mixin

    return type("ResumableJobMixin", (_ResumeDecisionBackport, sdk_mixin), {"__doc__": sdk_mixin.__doc__})


def _import_sdk_resumable_job_mixin() -> type | None:
    try:
        from airflow.sdk import ResumableJobMixin as sdk_mixin
    except ImportError:
        return None
    return sdk_mixin


ResumableJobMixin = build_resumable_job_mixin(_import_sdk_resumable_job_mixin())

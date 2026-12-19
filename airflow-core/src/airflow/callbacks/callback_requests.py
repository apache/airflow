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

from collections.abc import Mapping
from typing import TYPE_CHECKING, Annotated, Any, Literal

import structlog
from pydantic import BaseModel, Field, model_validator
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import NoInspectionAvailable, SQLAlchemyError
from sqlalchemy.orm.attributes import set_committed_value
from sqlalchemy.orm.exc import DetachedInstanceError

from airflow.api_fastapi.execution_api.datamodels import taskinstance as ti_datamodel  # noqa: TC001
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from airflow.typing_compat import Self

log = structlog.get_logger(logger_name=__name__)


class BaseCallbackRequest(BaseModel):
    """
    Base Class with information about the callback to be executed.

    :param msg: Additional Message that can be used for logging
    """

    filepath: str
    """File Path to use to run the callback"""
    bundle_name: str
    bundle_version: str | None
    version_data: dict[str, Any] | None = None
    """Optional structured metadata for the pinned bundle version (e.g. an S3 object manifest)."""
    msg: str | None = None
    """Additional Message that can be used for logging to determine failure/task heartbeat timeout"""

    @classmethod
    def from_json(cls, data: str | bytes | bytearray) -> Self:
        return cls.model_validate_json(data)

    def to_json(self, **kwargs) -> str:
        return self.model_dump_json(**kwargs)


class TaskCallbackRequest(BaseCallbackRequest):
    """
    Task callback status information.

    A Class with information about the success/failure TI callback to be executed. Currently, only failure
    callbacks when tasks are externally killed or experience heartbeat timeouts are run via DagFileProcessorProcess.
    """

    ti: ti_datamodel.TaskInstance
    """Simplified Task Instance representation"""
    task_callback_type: TaskInstanceState | None = None
    """Whether on success, on failure, on retry"""
    context_from_server: ti_datamodel.TIRunContext | None = None
    """Task execution context from the Server"""
    type: Literal["TaskCallbackRequest"] = "TaskCallbackRequest"

    @property
    def is_failure_callback(self) -> bool:
        """Returns True if the callback is a failure callback."""
        if self.task_callback_type is None:
            return True
        return self.task_callback_type in {
            TaskInstanceState.FAILED,
            TaskInstanceState.UP_FOR_RETRY,
            TaskInstanceState.UPSTREAM_FAILED,
        }


class EmailRequest(BaseCallbackRequest):
    """Email notification request for task failures/retries."""

    ti: ti_datamodel.TaskInstance
    """Simplified Task Instance representation"""
    email_type: Literal["failure", "retry"] = "failure"
    """Whether this is for a failure or retry email"""
    context_from_server: ti_datamodel.TIRunContext
    """Task execution context from the Server"""
    type: Literal["EmailRequest"] = "EmailRequest"


class DagRunContext(BaseModel):
    """Class to pass context info from the server to build a Execution context object."""

    dag_run: ti_datamodel.DagRun | None = None
    last_ti: ti_datamodel.TaskInstance | None = None

    @model_validator(mode="before")
    @classmethod
    def _sanitize_consumed_asset_events(cls, values: Mapping[str, Any]) -> Mapping[str, Any]:
        if (dag_run := values.get("dag_run")) is None:
            return values

        # DagRunContext may receive non-ORM dag_run objects (e.g. datamodels).
        # Only apply this validator to ORM-mapped instances.
        try:
            state = sa_inspect(dag_run)
        except NoInspectionAvailable:
            return values

        # Relationship access may raise on a detached instance, or on an instance whose
        # session is in a failed state: after a prior database error SQLAlchemy
        # invalidates the transaction, and every statement -- including this lazy load --
        # raises PendingRollbackError (or InvalidRequestError once the session is closed).
        # Any SQLAlchemyError escaping here drops the Dag-level callback: this validator
        # runs while DagRun.update_state() -> produce_dag_callback() builds the request,
        # and the scheduler's generic error handling around _schedule_dag_run() swallows
        # the exception, so the callback never reaches the Dag processor (#63374).
        # On those paths, reload the DagRun from the DB and let validation continue with
        # the fresh instance.
        try:
            events = dag_run.consumed_asset_events
            set_committed_value(
                dag_run,
                "consumed_asset_events",
                list(events) if events is not None else [],
            )
            return values
        except DetachedInstanceError:
            log.warning(
                "DagRunContext encountered DetachedInstanceError while accessing "
                "consumed_asset_events; reloading DagRun from DB."
            )
        except SQLAlchemyError:
            log.exception("DagRunContext failed to access consumed_asset_events; reloading DagRun from DB.")

        from sqlalchemy import select
        from sqlalchemy.orm import selectinload

        from airflow.models.asset import AssetEvent
        from airflow.models.dagrun import DagRun
        from airflow.utils.session import create_session

        # Read the primary key through the instance identity: attribute access on the
        # broken instance would hit the same failed session and re-raise.
        identity = state.identity
        if identity is None:
            raise

        # Reload with eager-loaded relationships on a fresh session (the broken one is
        # unusable). Sessions do not expire attributes on commit, so the instance stays
        # readable once the session closes. The datamodel conversion below reads every
        # column, so hand it the freshly loaded instance rather than the broken one.
        with create_session() as session:
            dag_run_reloaded = session.scalar(
                select(DagRun)
                .where(DagRun.id == identity[0])
                .options(
                    selectinload(DagRun.consumed_asset_events).selectinload(AssetEvent.asset),
                    selectinload(DagRun.consumed_asset_events).selectinload(AssetEvent.source_aliases),
                )
            )
            if dag_run_reloaded is None:
                # The row is gone (e.g. purged between the failure and the callback
                # production); degrade gracefully and normalize the relationship on the
                # instance we still have.
                log.warning(
                    "DagRun %s no longer exists in the DB; using empty consumed_asset_events.",
                    identity[0],
                )
                set_committed_value(dag_run, "consumed_asset_events", [])
                return values
            return {**values, "dag_run": dag_run_reloaded}


class DagCallbackRequest(BaseCallbackRequest):
    """A Class with information about the success/failure DAG callback to be executed."""

    dag_id: str
    run_id: str
    context_from_server: DagRunContext | None = None
    is_failure_callback: bool | None = True
    """Flag to determine whether it is a Failure Callback or Success Callback"""
    type: Literal["DagCallbackRequest"] = "DagCallbackRequest"


CallbackRequest = Annotated[
    DagCallbackRequest | TaskCallbackRequest | EmailRequest,
    Field(discriminator="type"),
]

# Backwards compatibility alias
EmailNotificationRequest = EmailRequest

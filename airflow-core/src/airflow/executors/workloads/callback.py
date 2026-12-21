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
"""Callback workload schemas for executor communication."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Literal
from uuid import UUID

import structlog
from pydantic import BaseModel, Field, field_validator

from airflow.executors.workloads.base import BaseDagBundleWorkload, BundleInfo, WorkloadType
from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from airflow.api_fastapi.auth.tokens import JWTGenerator
    from airflow.models import DagRun
    from airflow.models.callback import Callback as CallbackModel, CallbackKey

log = structlog.get_logger(__name__)


class CallbackFetchMethod(StrEnum):
    """Methods used to fetch callback at runtime."""

    # For Dag processor callbacks (Dag and task callbacks, and emails) run on executors, which the
    # worker reads from the parsed Dag
    DAG_ATTRIBUTE = "dag_attribute"

    # For deadline callbacks since they import callbacks through the import path
    IMPORT_PATH = "import_path"


# Key in ``CallbackDTO.data`` naming how ``data["kwargs"]`` is encoded. Without it the kwargs are
# passed to the callback as they are, as for callbacks stored before the key was introduced.
CALLBACK_KWARGS_ENCODING_KEY = "kwargs_encoding"
SERDE_KWARGS_ENCODING = "serde"
# Key in ``CallbackDTO.data`` holding what a deadline callback's context is built from where it runs,
# such as the run id and deadline time. They are unique per deadline, so they are left out of metric tags.
DEADLINE_CONTEXT_KEY = "deadline_context"
# Holds the serialized callback request of a Dag processor callback. Workers running a Dag-attribute
# callback read it from the Execution API, not from the workload.
CALLBACK_REQUEST_DATA_KEY = "req_data"
# Identifies the worker allowed to repeat its token exchange after losing the API response.
STARTED_BY_KEY = "started_by"
# Only schedulers that reap lost callback workers set this on the callbacks they enqueue.
HEARTBEAT_SUPPORTED_KEY = "heartbeat_supported"
# Seconds a Dag-attribute callback may run, so the worker and the API server agree on its timeout.
EXECUTION_TIMEOUT_KEY = "execution_timeout"
# Which try at getting a routed callback started this is, from 1; absent on a first try.
TRY_NUMBER_KEY = "try_number"


def get_callback_report_window(execution_timeout: int) -> int:
    """Return the seconds a Dag-attribute callback has from its start to report its outcome: its timeout and a grace."""
    return execution_timeout + max(60, execution_timeout // 2)


class CallbackLaunchUnconfirmed(Exception):
    """
    The executor could not confirm that the worker it launched for a callback never started.

    Passed as the ``info`` of a failed callback event, it fails the callback only if no worker with
    a heartbeat has started it.
    """


class CallbackDTO(BaseModel):
    """Schema for Callback with minimal required fields needed for Executors and Task SDK."""

    id: str  # A uuid.UUID stored as a string
    fetch_method: CallbackFetchMethod
    data: dict

    @field_validator("id", mode="before")
    @classmethod
    def validate_id(cls, v):
        """Convert UUID to str if needed."""
        if isinstance(v, UUID):
            return str(v)
        return v

    @property
    def key(self) -> CallbackKey:
        """Return callback ID as a CallbackKey instance."""
        from airflow.models.callback import CallbackKey  # circular import

        return CallbackKey(id=self.id)


class ExecuteCallback(BaseDagBundleWorkload):
    """Execute the given Callback."""

    callback: CallbackDTO
    # A started task's executor_config, for executors that apply it to its routed callbacks.
    executor_config: dict | None = Field(default=None, exclude=True)

    type: Literal[WorkloadType.EXECUTE_CALLBACK] = Field(init=False, default=WorkloadType.EXECUTE_CALLBACK)

    token_scope: ClassVar[str] = "callback"

    @property
    def key(self) -> CallbackKey:
        """Return the callback key for this workload."""
        return self.callback.key

    @property
    def display_name(self) -> str:
        """Return a human-readable name for logging and process titles."""
        if path := self.callback.data.get("path", ""):
            # Use just the function/class name for brevity in process titles.
            # The full path and UUID are available in log messages if needed.
            return path.rsplit(".", 1)[-1]
        return str(self.callback.id)

    @property
    def success_state(self) -> CallbackState:
        return CallbackState.SUCCESS

    @property
    def failure_state(self) -> CallbackState:
        return CallbackState.FAILED

    @property
    def running_state(self) -> CallbackState:
        return CallbackState.RUNNING

    @classmethod
    def make(
        cls,
        callback: CallbackModel,
        dag_run: DagRun,
        dag_rel_path: Path | None = None,
        generator: JWTGenerator | None = None,
        bundle_info: BundleInfo | None = None,
        executor_config: dict | None = None,
    ) -> ExecuteCallback:
        """Create an ExecuteCallback workload from a Callback ORM model."""
        if not bundle_info:
            from airflow.models.dag_version import _resolve_version_data

            version_data = _resolve_version_data(dag_run.created_dag_version, dag_run.bundle_version)
            bundle_info = BundleInfo(
                name=dag_run.dag_model.bundle_name,
                version=dag_run.bundle_version,
                version_data=version_data,
            )
        fname = f"executor_callbacks/{dag_run.dag_id}/{dag_run.run_id}/{callback.id}"

        data = callback.data
        if callback.fetch_method == CallbackFetchMethod.DAG_ATTRIBUTE:
            # The request carries the run's context, which may hold run conf: the worker reads it
            # from the Execution API rather than from executor transports, which also limit its size.
            data = {key: value for key, value in data.items() if key != CALLBACK_REQUEST_DATA_KEY}

        return cls(
            callback=CallbackDTO(
                id=str(callback.id), fetch_method=CallbackFetchMethod(callback.fetch_method), data=data
            ),
            dag_rel_path=dag_rel_path or Path(dag_run.dag_model.relative_fileloc or ""),
            token=cls.generate_token(str(callback.id), generator),
            log_path=fname,
            bundle_info=bundle_info,
            executor_config=executor_config,
        )

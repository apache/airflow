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

from collections.abc import Iterable
from datetime import datetime
from typing import Any

from pydantic import (
    AliasPath,
    Field,
    ModelWrapValidatorHandler,
    NonNegativeInt,
    PrivateAttr,
    ValidationInfo,
    field_serializer,
    field_validator,
    model_validator,
)

from airflow.api_fastapi.core_api.base import BaseModel, StrictBaseModel
from airflow.api_fastapi.core_api.datamodels.common import check_conf_reserved_keys
from airflow.api_fastapi.core_api.datamodels.dag_run import mask_password_conf, password_conf_keys
from airflow.models.backfill import ReprocessBehavior
from airflow.typing_compat import Self
from airflow.utils.state import DagRunState


class BackfillPostBody(StrictBaseModel):
    """Object used for create backfill request."""

    dag_id: str
    from_date: datetime
    to_date: datetime
    run_backwards: bool = False
    dag_run_conf: dict | None = None
    reprocess_behavior: ReprocessBehavior = ReprocessBehavior.NONE
    max_active_runs: int = Field(default=10, ge=1)
    run_on_latest_version: bool | None = Field(
        default=None,
        description="Run on the latest bundle version of the Dag for each backfilled run. "
        "If not specified, falls back to the DAG-level ``rerun_with_latest_version`` parameter, "
        "then the ``[core] rerun_with_latest_version`` config option, "
        "and finally ``True`` (the historical default for backfills).",
    )
    drain_dag: bool = Field(
        default=False,
        description="Drain the Dag together with the backfill. Draining changes the whole Dag: unfinished "
        "runs can start or resume except those held by paused backfills. No scheduled runs are created, "
        "and the Dag pauses once all unfinished runs finish. Paused backfills must be resumed for draining "
        "to complete. Requires the same permission as pausing the Dag. "
        "Ignored by the dry-run endpoint.",
    )

    @field_validator("dag_run_conf")
    @classmethod
    def _check_reserved_keys(cls, dag_run_conf: dict | None) -> dict | None:
        return check_conf_reserved_keys(dag_run_conf, root="dag_run_conf")


class BackfillResponse(BaseModel):
    """Base serializer for Backfill."""

    id: NonNegativeInt
    dag_id: str
    from_date: datetime
    to_date: datetime
    dag_run_conf: dict | None
    is_paused: bool
    reprocess_behavior: ReprocessBehavior
    max_active_runs: int
    created_at: datetime
    completed_at: datetime | None
    updated_at: datetime
    dag_display_name: str = Field(validation_alias=AliasPath("dag_model", "dag_display_name"))

    _password_keys: frozenset[str] = PrivateAttr(default_factory=frozenset)

    @model_validator(mode="wrap")
    @classmethod
    def _attach_password_keys(
        cls, data: Any, handler: ModelWrapValidatorHandler[Self], info: ValidationInfo
    ) -> Self:
        response = handler(data)
        # no conf means nothing to redact, so the Dag isn't needed
        if isinstance(data, cls) or (info.context or {}).get("unmasked") or not response.dag_run_conf:
            return response
        dag = data.get("dag") if isinstance(data, dict) else getattr(data, "dag", None)
        if dag is None:
            raise ValueError(
                "BackfillResponse needs the Dag to redact password-format conf values; "
                "set backfill.dag before building the response."
            )
        response._password_keys = password_conf_keys(dag)
        return response

    @field_serializer("dag_run_conf")
    def _mask_password_conf(self, conf: dict | None) -> dict | None:
        return mask_password_conf(conf, self._password_keys)


class BackfillCollectionResponse(BaseModel):
    """Backfill Collection serializer for responses."""

    backfills: Iterable[BackfillResponse]
    total_entries: int


class BackfillDagRunResponse(BaseModel):
    """Serializer for a single BackfillDagRun entry with joined DagRun state."""

    id: NonNegativeInt
    backfill_id: NonNegativeInt
    dag_id: str = Field(validation_alias=AliasPath("backfill", "dag_id"))
    dag_run_id: str | None = Field(default=None, validation_alias=AliasPath("dag_run", "run_id"))
    logical_date: datetime | None
    partition_key: str | None
    sort_ordinal: int
    exception_reason: str | None
    dag_run_state: DagRunState | None = Field(default=None, validation_alias=AliasPath("dag_run", "state"))


class BackfillDagRunCollectionResponse(BaseModel):
    """BackfillDagRun Collection serializer for responses."""

    backfill_dag_runs: list[BackfillDagRunResponse]
    total_entries: int


class DryRunBackfillResponse(BaseModel):
    """Backfill serializer for responses in dry-run mode."""

    logical_date: datetime | None
    partition_key: str | None
    partition_date: datetime | None


class DryRunBackfillCollectionResponse(BaseModel):
    """Backfill collection serializer for responses in dry-run mode."""

    backfills: list[DryRunBackfillResponse]
    total_entries: int

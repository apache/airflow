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

from uuid import UUID

from pydantic import Field, field_validator

from airflow.api_fastapi.common.types import UtcDateTime
from airflow.api_fastapi.core_api.base import BaseModel, StrictBaseModel
from airflow.api_fastapi.core_api.datamodels.common import check_conf_reserved_keys
from airflow.utils.state import DagRunState


class TriggerDAGRunPayload(StrictBaseModel):
    """Schema for Trigger DAG Run API request."""

    logical_date: UtcDateTime | None = None
    run_after: UtcDateTime | None = None
    conf: dict = Field(default_factory=dict)
    reset_dag_run: bool = False
    partition_key: str | None = None
    note: str | None = None
    operation_id: UUID | None = Field(
        default=None,
        description=(
            "UUIDv7 identifying a trigger operation. Retries must reuse the same ID. "
            "The ID expires seven days after its timestamp and may be at most five minutes in the future."
        ),
    )

    @field_validator("conf")
    @classmethod
    def _check_reserved_keys(cls, conf: dict) -> dict | None:
        return check_conf_reserved_keys(conf, root="conf")


class DagRunStateResponse(BaseModel):
    """Schema for DAG Run State response."""

    state: DagRunState

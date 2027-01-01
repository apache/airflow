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

from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

from pydantic import (
    AwareDatetime,
    Field,
    ModelWrapValidatorHandler,
    PrivateAttr,
    field_serializer,
    field_validator,
    model_validator,
)

from airflow._shared.secrets_masker import should_hide_value_for_key
from airflow.api_fastapi.core_api.base import BaseModel
from airflow.api_fastapi.core_api.datamodels.common import find_reserved_keys, is_password_param_schema
from airflow.api_fastapi.core_api.datamodels.task_instance_history import TaskInstanceHistoryResponse
from airflow.api_fastapi.core_api.datamodels.task_instances import TaskInstanceResponse
from airflow.typing_compat import Self

MASKED_VALUE = "***"


def _get_param_value(spec: Any) -> Any:
    # Older providers store a param as its plain value, without a schema.
    return spec["value"] if BaseHITLDetail._is_param(spec) else spec


def _is_hidden(key: str, spec: Any, value: Any) -> bool:
    """Whether ``value`` of the param ``key`` is masked in responses: a sensitive name or a password-format Param."""
    if value is None or value == "":
        return False
    schema = spec.get("schema") if isinstance(spec, Mapping) else None
    return should_hide_value_for_key(key) or is_password_param_schema(schema)


def mask_params_input(params: Mapping[str, Any], params_input: Mapping[str, Any]) -> dict[str, Any]:
    """Return ``params_input`` with the values of sensitive and password-format params masked."""
    return {
        key: MASKED_VALUE if _is_hidden(key, params.get(key), value) else value
        for key, value in params_input.items()
    }


def restore_masked_params_input(params: Mapping[str, Any], params_input: Mapping[str, Any]) -> dict[str, Any]:
    """
    Replace a masked default sent back unchanged with the default it stands for.

    Responses mask the default of a password-format param, so a form filled from one submits the mask
    when the respondent keeps the default.
    """
    restored = dict(params_input)
    for key, value in params_input.items():
        default = _get_param_value(params.get(key))
        if value == MASKED_VALUE and _is_hidden(key, params.get(key), default):
            restored[key] = default
    return restored


class UpdateHITLDetailPayload(BaseModel):
    """Schema for updating the content of a Human-in-the-loop detail."""

    chosen_options: list[str] = Field(min_length=1)
    params_input: Mapping = Field(default_factory=dict)
    request_created_at: AwareDatetime | None = Field(
        default=None,
        description=(
            "The ``created_at`` of the request this response answers, exactly as the GET endpoint "
            "returned it. When the task has since replaced its request (it asked again after a "
            "resume, retry or clear), the response is refused with 409 instead of answering a "
            "request the user did not see. Leave it out to answer whatever request is waiting."
        ),
    )

    @field_validator("params_input")
    @classmethod
    def _check_reserved_keys(cls, params_input: Mapping) -> Mapping:
        # params_input is serialized into the resume event and deserialized again on the worker, so
        # it needs the same guard XCom uses. Rejecting it here keeps the failure in front of the
        # user who can still fix the input, rather than stranding the task when it resumes.
        found = find_reserved_keys(params_input, root="params_input")
        if found is not None:
            path, keys = found
            raise ValueError(
                f"{path} contains reserved serialization keys: {', '.join(keys)}. "
                "These keys are reserved for internal use."
            )
        return params_input


class HITLDetailResponse(BaseModel):
    """Response of updating a Human-in-the-loop detail."""

    responded_by: HITLUser
    responded_at: datetime
    chosen_options: list[str] = Field(min_length=1)
    params_input: Mapping = Field(default_factory=dict)

    _params: Mapping = PrivateAttr(default_factory=dict)

    @model_validator(mode="wrap")
    @classmethod
    def _attach_params(cls, data: Any, handler: ModelWrapValidatorHandler[Self]) -> Self:
        response = handler(data)
        if not isinstance(data, cls):
            params = data.get("params") if isinstance(data, dict) else getattr(data, "params", None)
            response._params = params or {}
        return response

    @field_serializer("params_input")
    def _mask_params_input(self, params_input: Mapping) -> Mapping:
        return mask_params_input(self._params, params_input)


class HITLUser(BaseModel):
    """Schema for a Human-in-the-loop users."""

    id: str
    name: str


class BaseHITLDetail(BaseModel):
    """The common part within HITLDetail and HITLDetailHistory."""

    # User Request Detail
    options: list[str] = Field(min_length=1)
    subject: str
    body: str | None = None
    defaults: list[str] | None = None
    multiple: bool = False
    params: Mapping = Field(default_factory=dict)
    assigned_users: list[HITLUser] = Field(default_factory=list)
    created_at: datetime

    # Response Content Detail
    responded_by_user: HITLUser | None = None
    responded_at: datetime | None = None
    chosen_options: list[str] | None = None
    params_input: dict[str, Any] = Field(default_factory=dict)

    response_received: bool = False

    @field_validator("params", mode="before")
    @classmethod
    def get_params(cls, params: dict[str, Any]) -> dict[str, Any]:
        """Convert params attribute to dict representation."""
        return {
            key: value
            if BaseHITLDetail._is_param(value)
            else {
                "value": value,
                "description": None,
                "schema": {},
            }
            for key, value in params.items()
        }

    @staticmethod
    def _is_param(value: Any) -> bool:
        return isinstance(value, dict) and all(key in value for key in ("description", "schema", "value"))

    @field_serializer("params")
    def _mask_params(self, params: Mapping) -> Mapping:
        return {
            key: {**spec, "value": MASKED_VALUE} if _is_hidden(key, spec, spec.get("value")) else spec
            for key, spec in params.items()
        }

    @field_serializer("params_input")
    def _mask_params_input(self, params_input: dict[str, Any]) -> dict[str, Any]:
        return mask_params_input(self.params, params_input)


class HITLDetail(BaseHITLDetail):
    """Schema for Human-in-the-loop detail."""

    task_instance: TaskInstanceResponse


class HITLDetailCollection(BaseModel):
    """Schema for a collection of Human-in-the-loop details."""

    hitl_details: Iterable[HITLDetail]
    total_entries: int


class HITLDetailHistory(BaseHITLDetail):
    """Schema for Human-in-the-loop detail history."""

    task_instance: TaskInstanceHistoryResponse

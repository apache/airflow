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

import json
from datetime import datetime
from typing import Literal

from fastapi.exceptions import RequestValidationError
from pydantic import AwareDatetime, JsonValue, field_validator

from airflow.api_fastapi.core_api.base import BaseModel, StrictBaseModel
from airflow.configuration import conf

#: Top-level key marking a value kept by the configured ``[workers] state_store_backend``.
#: Only the worker writes it, through the Execution API.
STATE_STORE_REFERENCE_KEY = "__airflow_state_ref__"


def has_state_store_reference(value: JsonValue) -> bool:
    """Tell whether a value carries :data:`STATE_STORE_REFERENCE_KEY` at the top level."""
    return isinstance(value, dict) and STATE_STORE_REFERENCE_KEY in value


def check_state_store_reference(value: JsonValue, stored: str | None) -> None:
    """
    Reject a value carrying :data:`STATE_STORE_REFERENCE_KEY` unless it equals the stored value.

    Saving such a value unchanged (for example from the UI edit dialog) is allowed; setting a new or
    different one is not. ``stored`` is the JSON-encoded value currently stored for the key, if any.
    The error has the same shape as a request body validation error.
    """
    if not has_state_store_reference(value):
        return
    if stored is not None and json.loads(stored) == value:
        return
    message = (
        f"value cannot contain the reserved key {STATE_STORE_REFERENCE_KEY!r} "
        "unless it is unchanged from the stored value"
    )
    raise RequestValidationError(
        [
            {
                "type": "value_error",
                "loc": ("body", "value"),
                "msg": f"Value error, {message}",
                "input": value,
                "ctx": {"error": message},
            }
        ]
    )


class TaskStateStoreResponse(BaseModel):
    """A single task state store key/value pair with metadata."""

    key: str
    value: JsonValue
    updated_at: datetime
    expires_at: datetime | None


class TaskStateStoreCollectionResponse(BaseModel):
    """All task state store entries for a task instance."""

    task_state_store: list[TaskStateStoreResponse]
    total_entries: int


class TaskStateStoreBody(StrictBaseModel):
    """
    Request body for setting a task state store value.

    ``expires_at`` controls expiry:

    - ``"default"``: apply the configured ``[state_store] default_retention_days``.
    - ``null``: never expire.
    - aware datetime: expire at that time.
    """

    value: JsonValue
    expires_at: AwareDatetime | None | Literal["default"] = "default"

    @field_validator("value")
    @classmethod
    def value_is_json_representable(cls, v: JsonValue) -> JsonValue:
        if v is None:
            raise ValueError("value cannot be null")
        try:
            serialized = json.dumps(v, allow_nan=False)
        except ValueError:
            raise ValueError("value contains non-finite numbers; NaN and Inf are not JSON representable")
        limit = conf.getint("state_store", "max_value_storage_bytes")
        if limit > 0 and len(serialized) > limit:
            raise ValueError(
                f"value exceeds max_value_storage_bytes ({limit}); "
                "raise [state_store] max_value_storage_bytes or set it to 0 to disable the limit"
            )
        return v


class TaskStateStorePatchBody(StrictBaseModel):
    """Request body for patching only the value of an existing task state store key."""

    value: JsonValue

    @field_validator("value")
    @classmethod
    def value_is_json_representable(cls, v: JsonValue) -> JsonValue:
        if v is None:
            raise ValueError("value cannot be null")
        try:
            serialized = json.dumps(v, allow_nan=False)
        except ValueError:
            raise ValueError("value contains non-finite numbers; NaN and Inf are not JSON representable")
        limit = conf.getint("state_store", "max_value_storage_bytes")
        if limit > 0 and len(serialized) > limit:
            raise ValueError(
                f"value exceeds max_value_storage_bytes ({limit}); "
                "raise [state_store] max_value_storage_bytes or set it to 0 to disable the limit"
            )
        return v

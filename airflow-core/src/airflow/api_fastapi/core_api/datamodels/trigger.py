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

from datetime import datetime

from pydantic import ConfigDict, computed_field

from airflow.api_fastapi.core_api.base import BaseModel


class TriggerResponse(BaseModel):
    """Trigger serializer for responses."""

    model_config = ConfigDict(populate_by_name=True)

    id: int
    classpath: str
    created_date: datetime
    queue: str | None
    triggerer_id: int | None

    # Trigger ``kwargs`` may contain sensitive values (for example credentials a deferred operator
    # hands to its trigger -- an API key, a token), so they are never exposed through the REST API.
    # The field is kept for backwards compatibility but always returned as ``"{}"``. A computed
    # field, so building the response never reads ``Trigger.kwargs``, which decrypts and
    # deserializes them. Deprecated only in the schema: ``computed_field(deprecated=True)`` would
    # warn on every serialization of our own responses.
    @computed_field(json_schema_extra={"deprecated": True})  # type: ignore[prop-decorator]
    @property
    def kwargs(self) -> str:
        """Return empty trigger kwargs, kept for backwards compatibility."""
        return "{}"

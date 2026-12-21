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

from enum import Enum
from uuid import UUID

from airflow.api_fastapi.core_api.base import StrictBaseModel


class CallbackTerminalState(str, Enum):
    """Terminal states a callback can transition to from RUNNING."""

    SUCCESS = "success"
    FAILED = "failed"


class CallbackRunPayload(StrictBaseModel):
    """The attempt exchanging a callback's token, so a retry of its own exchange is recognized."""

    hostname: str
    pid: int
    attempt_id: UUID
    """Generated once per attempt to run the callback, so no other attempt matches it."""


class CallbackTerminalStatePayload(StrictBaseModel):
    """Payload for transitioning a callback from RUNNING to a terminal state."""

    state: CallbackTerminalState
    output: str | None = None

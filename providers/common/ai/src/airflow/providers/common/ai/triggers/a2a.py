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
"""Poll an existing A2A task without holding a worker slot."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any

from airflow.providers.common.ai.hooks.a2a import A2AHook, get_task_state
from airflow.triggers.base import BaseTrigger, TriggerEvent


class A2ATaskTrigger(BaseTrigger):
    """Poll until completion, failure, input required or a serialized deadline."""

    def __init__(
        self, *, a2a_conn_id: str, remote_task_id: str, poll_interval: int,
        deadline: float, request_timeout: float, cancel_on_timeout: bool,
    ) -> None:
        super().__init__()
        self.a2a_conn_id = a2a_conn_id
        self.remote_task_id = remote_task_id
        self.poll_interval = poll_interval
        self.deadline = deadline
        self.request_timeout = request_timeout
        self.cancel_on_timeout = cancel_on_timeout

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.common.ai.triggers.a2a.A2ATaskTrigger",
            {
                "a2a_conn_id": self.a2a_conn_id,
                "remote_task_id": self.remote_task_id,
                "poll_interval": self.poll_interval,
                "deadline": self.deadline,
                "request_timeout": self.request_timeout,
                "cancel_on_timeout": self.cancel_on_timeout,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = A2AHook(self.a2a_conn_id, self.request_timeout)
        while time.time() < self.deadline:
            try:
                result = await asyncio.to_thread(hook.get_task, self.remote_task_id)
                state = get_task_state(result)
            except Exception:
                yield TriggerEvent({"state": "poll_error", "task_id": self.remote_task_id})
                return
            if state not in ("submitted", "working"):
                yield TriggerEvent({"state": state, "task_id": self.remote_task_id})
                return
            remaining = self.deadline - time.time()
            if remaining > 0:
                await asyncio.sleep(min(self.poll_interval, remaining))
        if self.cancel_on_timeout:
            try:
                await asyncio.to_thread(hook.cancel_task, self.remote_task_id)
            except Exception:
                self.log.warning("Could not cancel timed-out A2A task.")
        yield TriggerEvent({"state": "timeout", "task_id": self.remote_task_id})

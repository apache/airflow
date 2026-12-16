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
"""Submit or reattach to an A2A agent task and wait in the triggerer."""

from __future__ import annotations

import time
from datetime import timedelta
from typing import Any
from uuid import uuid4

from airflow.providers.common.ai.hooks.a2a import A2AHook, get_task_state
from airflow.providers.common.ai.triggers.a2a import A2ATaskTrigger
from airflow.providers.common.compat.sdk import BaseOperator


class A2AAgentOperator(BaseOperator):
    """Execute one A2A message or monitor a known remote task ID."""

    template_fields = ("a2a_conn_id", "prompt", "remote_task_id")

    def __init__(
        self, *, a2a_conn_id: str, prompt: str | None = None,
        remote_task_id: str | None = None, poll_interval: int = 30,
        timeout: int = 3600, request_timeout: float = 15,
        cancel_on_timeout: bool = False, **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if poll_interval < 1 or timeout < 1 or request_timeout <= 0:
            raise ValueError("Polling and timeout settings must be positive.")
        self.a2a_conn_id = a2a_conn_id
        self.prompt = prompt
        self.remote_task_id = remote_task_id
        self.poll_interval = poll_interval
        self.timeout = timeout
        self.request_timeout = request_timeout
        self.cancel_on_timeout = cancel_on_timeout

    def execute(self, context: Any) -> dict[str, Any]:
        if bool(self.prompt) == bool(self.remote_task_id):
            raise ValueError("Supply exactly one of prompt or remote_task_id.")
        if self.prompt and self.retries:
            raise ValueError("New A2A submissions require retries=0; reattach using a known task ID.")
        hook = A2AHook(self.a2a_conn_id, self.request_timeout)
        if self.remote_task_id:
            result = hook.get_task(self.remote_task_id)
        else:
            hook.discover()
            result = hook.send(self.prompt or "", str(uuid4()))
        if result.get("kind") == "message":
            return result
        task_id = result.get("id")
        if result.get("kind") != "task" or not isinstance(task_id, str) or not task_id:
            raise ValueError("A2A agent returned neither a message nor an identified task.")
        state = get_task_state(result)
        if state == "completed":
            return result
        if state not in ("submitted", "working"):
            raise ValueError(f"A2A task ended in state {state!r}.")
        self.defer(
            trigger=A2ATaskTrigger(
                a2a_conn_id=self.a2a_conn_id,
                remote_task_id=task_id,
                poll_interval=self.poll_interval,
                deadline=time.time() + self.timeout,
                request_timeout=self.request_timeout,
                cancel_on_timeout=self.cancel_on_timeout,
            ),
            method_name="execute_complete",
            kwargs={"remote_task_id": task_id},
            timeout=timedelta(seconds=self.timeout + self.request_timeout + 5),
        )

    def execute_complete(
        self, context: Any, event: dict[str, Any], remote_task_id: str
    ) -> dict[str, Any]:
        if event.get("task_id") != remote_task_id or event.get("state") != "completed":
            raise ValueError("A2A task did not complete successfully.")
        result = A2AHook(self.a2a_conn_id, self.request_timeout).get_task(remote_task_id)
        if get_task_state(result) != "completed":
            raise ValueError("A2A task no longer reports completion.")
        return result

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
"""Client for an explicitly configured A2A 0.3 JSON-RPC endpoint."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import httpx2

from airflow.providers.common.compat.sdk import BaseHook


class A2AHook(BaseHook):
    """Use the connection host as the exact HTTPS RPC URL and password as bearer token."""

    def __init__(self, a2a_conn_id: str, request_timeout: float = 15) -> None:
        super().__init__()
        if request_timeout <= 0:
            raise ValueError("request_timeout must be positive.")
        self.a2a_conn_id = a2a_conn_id
        self.request_timeout = request_timeout

    def _endpoint(self) -> tuple[str, dict[str, str]]:
        conn = self.get_connection(self.a2a_conn_id)
        url = conn.host or ""
        parsed = urlsplit(url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("A2A connection host must be an HTTPS endpoint without credentials.")
        if parsed.query or parsed.fragment:
            raise ValueError("A2A endpoint must not contain a query or fragment.")
        headers = {"Authorization": f"Bearer {conn.password}"} if conn.password else {}
        return url, headers

    def discover(self) -> dict[str, Any]:
        """Read the public card and verify it matches the configured endpoint."""
        url, headers = self._endpoint()
        parsed = urlsplit(url)
        card_url = f"{parsed.scheme}://{parsed.netloc}/.well-known/agent-card.json"
        with httpx2.Client(timeout=self.request_timeout, follow_redirects=False) as client:
            response = client.get(card_url, headers=headers)
            response.raise_for_status()
            card = response.json()
        if not isinstance(card, dict) or card.get("url") != url:
            raise ValueError("Agent Card URL does not match the configured RPC endpoint.")
        if card.get("protocolVersion") != "0.3.0":
            raise ValueError("Only A2A protocol 0.3.0 is supported by this client.")
        if card.get("preferredTransport", "JSONRPC") != "JSONRPC":
            raise ValueError("The agent must advertise JSON-RPC transport.")
        return card

    def _rpc(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        url, headers = self._endpoint()
        request_id = str(uuid4())
        with httpx2.Client(timeout=self.request_timeout, follow_redirects=False) as client:
            response = client.post(
                url,
                headers=headers,
                json={"jsonrpc": "2.0", "id": request_id, "method": method, "params": params},
            )
            response.raise_for_status()
            body = response.json()
        if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or body.get("id") != request_id:
            raise ValueError("Invalid A2A JSON-RPC response.")
        if "error" in body:
            raise ValueError(f"A2A request {method!r} failed.")
        result = body.get("result")
        if not isinstance(result, dict):
            raise ValueError("A2A result must be an object.")
        return result

    def send(self, prompt: str, message_id: str) -> dict[str, Any]:
        """Send one non-blocking message to the configured agent."""
        return self._rpc(
            "message/send",
            {
                "message": {
                    "kind": "message",
                    "role": "user",
                    "messageId": message_id,
                    "parts": [{"kind": "text", "text": prompt}],
                },
                "configuration": {"blocking": False},
            },
        )

    def get_task(self, task_id: str) -> dict[str, Any]:
        result = self._rpc("tasks/get", {"id": task_id, "historyLength": 0})
        if result.get("kind") != "task" or result.get("id") != task_id:
            raise ValueError("A2A server returned a different task.")
        return result

    def cancel_task(self, task_id: str) -> None:
        self._rpc("tasks/cancel", {"id": task_id})


def get_task_state(result: dict[str, Any]) -> str:
    status = result.get("status")
    if not isinstance(status, dict) or not isinstance(status.get("state"), str):
        raise ValueError("A2A task has no valid status.")
    return status["state"]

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

import time

import httpx2

from airflow.providers.common.ai.utils.readiness_errors import translate_readiness_errors


class LlamaCppBackend:
    """Wait for a llama.cpp server's model-specific ``/health`` endpoint."""

    def __init__(
        self, base_url: str | None, model_name: str, *, transport: httpx2.BaseTransport | None = None
    ) -> None:
        if not base_url:
            raise ValueError("LlamaCppBackend needs a base_url; pass the llama.cpp server URL")
        self.root = base_url.rstrip("/").removesuffix("/v1")
        self.model_name = model_name
        self._transport = transport

    def load(self, *, timeout: float) -> None:
        """Wait until the configured model is ready; router mode may load it on demand."""
        deadline = time.monotonic() + timeout
        with httpx2.Client(transport=self._transport) as client:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"llama.cpp did not become ready for model '{self.model_name}' within {timeout:.1f} seconds."
                    )
                try:
                    with translate_readiness_errors(
                        server="llama.cpp",
                        root=self.root,
                        timeout=remaining,
                        failure=f"could not check readiness for model '{self.model_name}'",
                        timeout_failure=f"did not become ready for model '{self.model_name}'",
                    ):
                        response = client.get(f"{self.root}/v1/models", timeout=remaining)
                        if response.status_code == 200:
                            models = response.json().get("data", [])
                            if any(
                                model.get("id") == self.model_name
                                and model.get("status", {}).get("value") == "loaded"
                                for model in models
                            ):
                                if time.monotonic() < deadline:
                                    return
                        if response.status_code != 503:
                            if response.status_code != 200:
                                response.raise_for_status()
                except httpx2.HTTPStatusError:
                    raise
                time.sleep(min(0.25, max(0, deadline - time.monotonic())))

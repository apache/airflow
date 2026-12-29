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

import httpx2

from airflow.providers.common.ai.hooks.llamacpp import LlamaCppBackend
from airflow.providers.common.ai.hooks.sglang import SGLangBackend


def test_llamacpp_checks_model_specific_health_endpoint():
    requests: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200, json={"status": "ok"})

    LlamaCppBackend("http://llama:8080/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=3)

    (request,) = requests
    assert request.url.path == "/health"
    assert request.url.params["model"] == "model-a"


def test_sglang_checks_ready_endpoint():
    requests: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200)

    SGLangBackend("http://sglang:30000/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=3)

    (request,) = requests
    assert request.url.path == "/ready"

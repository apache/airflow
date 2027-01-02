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
import pytest

from airflow.providers.common.ai.hooks import llamacpp, sglang
from airflow.providers.common.ai.hooks.llamacpp import LlamaCppBackend
from airflow.providers.common.ai.hooks.sglang import SGLangBackend


@pytest.mark.parametrize(
    ("backend_type", "module", "path"),
    [(LlamaCppBackend, llamacpp, "/v1/models"), (SGLangBackend, sglang, "/ready")],
)
def test_backend_retries_503_then_accepts_200(backend_type, module, path, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(module.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    requests = []

    def handler(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx2.Response(503)
        body = {"data": [{"id": "model-a", "status": {"value": "loaded"}}]} if path == "/v1/models" else None
        return httpx2.Response(200, json=body)

    backend_type("http://server/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=2)

    assert len(requests) == 2
    assert all(request.url.path == path for request in requests)


def test_llamacpp_waits_for_matching_model_to_be_loaded(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(llamacpp.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(llamacpp.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    statuses = iter(["loading", "loaded"])
    requests = []

    def handler(request):
        requests.append(request)
        return httpx2.Response(
            200,
            json={
                "data": [
                    {"id": "other-model", "status": {"value": "loaded"}},
                    {"id": "model-a", "status": {"value": next(statuses)}},
                ]
            },
        )

    LlamaCppBackend("http://llama/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=2)

    assert len(requests) == 2
    assert all(request.url.path == "/v1/models" for request in requests)


def test_llamacpp_checks_health_for_single_model_without_status(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(llamacpp.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(llamacpp.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path == "/v1/models":
            return httpx2.Response(200, json={"data": [{"id": "model-a"}]})
        return httpx2.Response(200)

    LlamaCppBackend("http://llama/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=2)

    assert [request.url.path for request in requests] == ["/v1/models", "/health"]


@pytest.mark.parametrize(("backend_type", "module"), [(LlamaCppBackend, llamacpp), (SGLangBackend, sglang)])
def test_backend_does_not_accept_200_after_deadline(backend_type, module, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(module.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))

    def handler(request):
        now[0] += 1.3
        body = (
            {"data": [{"id": "model-a", "status": {"value": "loaded"}}]}
            if backend_type is LlamaCppBackend
            else None
        )
        return httpx2.Response(200, json=body)

    with pytest.raises(TimeoutError):
        backend_type("http://server/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=1)


@pytest.mark.parametrize(("backend_type", "module"), [(LlamaCppBackend, llamacpp), (SGLangBackend, sglang)])
def test_backend_times_out_after_sustained_503(backend_type, module, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(module.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    requests = []

    def handler(request):
        requests.append(request)
        return httpx2.Response(503)

    with pytest.raises(TimeoutError):
        backend_type("http://server/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=0.5)
    assert len(requests) == 2


@pytest.mark.parametrize(("backend_type", "module"), [(LlamaCppBackend, llamacpp), (SGLangBackend, sglang)])
def test_backend_raises_non_retryable_error(backend_type, module, monkeypatch):
    monkeypatch.setattr(module.time, "monotonic", lambda: 0.0)

    def handler(request):
        return httpx2.Response(400, text="bad request")

    with pytest.raises(httpx2.HTTPStatusError, match="400"):
        backend_type("http://server/v1", "model-a", transport=httpx2.MockTransport(handler)).load(timeout=1)

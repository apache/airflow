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

import pytest
from fastapi import FastAPI, Request
from fastapi.templating import Jinja2Templates
from fastapi.testclient import TestClient

from airflow.api_fastapi.common.ui_page import render_ui_page

from tests_common.test_utils.config import conf_vars


class TestRenderUiPage:
    @pytest.fixture
    def client(self, tmp_path):
        (tmp_path / "index.html").write_text("{{ title }} {{ csp_nonce }}")
        templates = Jinja2Templates(directory=tmp_path)
        app = FastAPI()

        @app.get("/")
        def index(request: Request):
            return render_ui_page(templates, request, {"title": "Airflow"})

        return TestClient(app)

    def test_policy_allows_the_nonce_of_the_page(self, client):
        response = client.get("/")

        title, nonce = response.text.split()
        assert title == "Airflow"
        assert response.headers["content-type"].startswith("text/html")
        assert response.headers["content-security-policy"] == (
            f"script-src 'nonce-{nonce}' 'strict-dynamic' 'wasm-unsafe-eval'; object-src 'none'; base-uri 'self'"
        )

    def test_nonce_is_new_for_each_response(self, client):
        assert client.get("/").text != client.get("/").text

    @conf_vars({("api", "content_security_policy"): "script-src 'nonce-{nonce}'; report-uri /csp"})
    def test_custom_policy(self, client):
        response = client.get("/")

        nonce = response.text.split()[1]
        assert response.headers["content-security-policy"] == f"script-src 'nonce-{nonce}'; report-uri /csp"

    @conf_vars({("api", "content_security_policy"): ""})
    def test_empty_policy_sends_no_header(self, client):
        response = client.get("/")

        assert response.status_code == 200
        assert "content-security-policy" not in response.headers

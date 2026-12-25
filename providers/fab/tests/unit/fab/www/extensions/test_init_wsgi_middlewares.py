#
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
from flask import Flask, request, url_for
from flask_wtf.csrf import CSRFProtect, generate_csrf

from airflow.providers.fab.www.extensions.init_wsgi_middlewares import (
    get_auth_mount_path,
    init_wsgi_middleware,
)

from tests_common.test_utils.config import conf_vars


def build_client(enable_proxy_fix: bool, extra_conf: dict[tuple[str, str], str] | None = None):
    """Return a test client whose views report the URL and host built from forwarded headers."""
    app = Flask(__name__)

    @app.route("/roles/add")
    def add_role():
        return url_for("add_role")

    @app.route("/host")
    def host():
        return request.host

    conf = {("fab", "enable_proxy_fix"): str(enable_proxy_fix), **(extra_conf or {})}
    with conf_vars(conf):
        init_wsgi_middleware(app)
    return app.test_client()


def test_get_auth_mount_path():
    assert get_auth_mount_path() == "/auth"


@pytest.mark.parametrize(
    ("script_name", "forwarded_prefix", "expected"),
    [
        pytest.param("/auth", None, "/auth/roles/add", id="mounted-no-proxy"),
        pytest.param(
            "/auth", "/myns/myrelease", "/myns/myrelease/auth/roles/add", id="mounted-subpath-proxy"
        ),
        pytest.param(
            "/myns/myrelease/auth",
            "/myns/myrelease",
            "/myns/myrelease/auth/roles/add",
            id="base-url-path-and-subpath-proxy",
        ),
        pytest.param(
            "/myns/myrelease/auth", None, "/myns/myrelease/auth/roles/add", id="base-url-path-no-proxy"
        ),
        pytest.param("/auth", "/auth", "/auth/auth/roles/add", id="proxy-prefix-equals-mount-path"),
        pytest.param("/auth", "/myns/", "/myns/auth/roles/add", id="proxy-prefix-trailing-slash"),
        pytest.param("", "/myns", "/myns/roles/add", id="not-mounted-subpath-proxy"),
        pytest.param("", None, "/roles/add", id="not-mounted-no-proxy"),
    ],
)
def test_proxy_fix_keeps_auth_mount_path(script_name, forwarded_prefix, expected):
    client = build_client(enable_proxy_fix=True)
    headers = {"X-Forwarded-Prefix": forwarded_prefix} if forwarded_prefix else {}

    # The test client derives SCRIPT_NAME from the path of base_url.
    response = client.get("/roles/add", base_url=f"http://localhost{script_name}", headers=headers)

    assert response.get_data(as_text=True) == expected


def test_proxy_fix_disabled_ignores_forwarded_prefix():
    client = build_client(enable_proxy_fix=False)

    response = client.get(
        "/roles/add",
        base_url="http://localhost/auth",
        headers={"X-Forwarded-Prefix": "/myns/myrelease"},
    )

    assert response.get_data(as_text=True) == "/auth/roles/add"


@pytest.mark.parametrize(
    ("proxy_fix_x_port", "expected_host"),
    [
        pytest.param(None, "airflow.example.com", id="default-does-not-trust-forwarded-port"),
        pytest.param("1", "airflow.example.com:8443", id="explicitly-trusted-forwarded-port"),
    ],
)
def test_proxy_fix_x_port(proxy_fix_x_port, expected_host):
    extra_conf = {("fab", "proxy_fix_x_port"): proxy_fix_x_port} if proxy_fix_x_port is not None else None
    client = build_client(enable_proxy_fix=True, extra_conf=extra_conf)

    response = client.get(
        "/host",
        base_url="https://airflow.example.com",
        headers={
            "X-Forwarded-Proto": "https",
            "X-Forwarded-Host": "airflow.example.com",
            # A gateway sending its internal listener port instead of the public HTTPS port.
            "X-Forwarded-Port": "8443",
        },
    )

    assert response.get_data(as_text=True) == expected_host


def test_proxy_fix_default_does_not_break_csrf_referrer():
    app = Flask(__name__)
    app.config["SECRET_KEY"] = "test"
    CSRFProtect(app)

    @app.route("/login", methods=["GET", "POST"])
    def login():
        if request.method == "GET":
            return generate_csrf()
        return "ok"

    with conf_vars({("fab", "enable_proxy_fix"): "True"}):
        init_wsgi_middleware(app)

    client = app.test_client()
    base_url = "https://airflow.example.com"
    headers = {
        "X-Forwarded-Proto": "https",
        "X-Forwarded-Host": "airflow.example.com",
        "X-Forwarded-Port": "8443",
    }
    token = client.get("/login", base_url=base_url, headers=headers).get_data(as_text=True)

    response = client.post(
        "/login",
        base_url=base_url,
        headers={**headers, "Referer": f"{base_url}/login"},
        data={"csrf_token": token},
    )

    assert response.status_code == 200

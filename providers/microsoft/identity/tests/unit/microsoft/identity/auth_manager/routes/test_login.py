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

import base64
import json

import jwt
import pytest

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX

from tests_common.test_utils.config import conf_vars
from unit.microsoft.identity.auth_manager.adfs_fixtures import ADFS_SECTION, METADATA

ID_TOKEN = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJvcGFxdWUifQ.c2lnbmF0dXJl"
AUTH_REQUEST = {"state": "state", "nonce": "nonce", "code_verifier": "verifier", "next": None}
TOKENS = {"id_token": ID_TOKEN, "access_token": "access.token.value"}


def _encode_cookie(value) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).decode()


def _is_deleted(response, name: str) -> bool:
    return any(
        header.startswith(f'{name}=""') and "Max-Age=0" in header
        for header in response.headers.get_list("set-cookie")
    )


class TestAdfsRoutes:
    """The AD FS auth manager uses the routes of the OpenID Connect auth manager with its own cookie names."""

    @pytest.fixture
    def oidc_client(self, oidc_client):
        oidc_client.exchange_code.return_value = TOKENS
        oidc_client.get_claims.return_value = {"upn": "jdoe@example.com", "role": "Airflow Admins"}
        return oidc_client

    def test_login_callback_cookies(self, adfs_client):
        adfs_client.cookies.set("_adfs_auth_request", _encode_cookie(AUTH_REQUEST))

        response = adfs_client.get(
            f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login_callback",
            params={"code": "code", "state": "state"},
            follow_redirects=False,
        )

        assert response.status_code == 303
        claims = jwt.decode(response.cookies["_token"], options={"verify_signature": False})
        assert (claims["sub"], claims["role"]) == ("jdoe@example.com", "ADMIN")
        assert response.cookies["_adfs_id_token"] == ID_TOKEN
        assert _is_deleted(response, "_adfs_auth_request")

    @pytest.mark.parametrize(
        ("options", "expected_idp_logout"),
        [
            pytest.param({}, True, id="default"),
            pytest.param({"logout_from_idp": "False"}, False, id="logout_from_idp"),
            pytest.param({"logout_from_idp": "True"}, True, id="enabled"),
        ],
    )
    def test_logout_option(self, adfs_client, options, expected_idp_logout):
        with conf_vars({(ADFS_SECTION, key): value for key, value in options.items()}):
            response = adfs_client.get(f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/logout", follow_redirects=False)

        location = response.headers["location"]
        assert location.startswith(METADATA["end_session_endpoint"]) is expected_idp_logout
        assert _is_deleted(response, "_adfs_id_token")

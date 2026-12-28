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

from unittest.mock import patch

import pytest
from fastapi import Request
from fastapi.security import HTTPAuthorizationCredentials
from flask import session
from flask_login import login_user
from sqlalchemy import select

from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN
from airflow.providers.fab.auth_manager.api_fastapi.datamodels.login import LoginResponse
from airflow.providers.fab.auth_manager.api_fastapi.routes.login import collect_request_tokens_compat

from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS
from unit.fab.auth_manager.test_utils import create_user, delete_user

if AIRFLOW_V_3_2_PLUS:
    from airflow.models.revoked_token import RevokedToken

SUBPATH = "/team-a/"


@pytest.mark.db_test
class TestLogin:
    dummy_login_body = {"username": "dummy", "password": "dummy"}
    dummy_token = LoginResponse(access_token="DUMMY_TOKEN")

    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.login._rate_limit_failed_logins", autospec=True
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.login._get_flask_app")
    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.login.FABAuthManagerLogin")
    def test_create_token(
        self, mock_fab_auth_manager_login, mock_get_flask_app, mock_rate_limit_failed_logins, test_client
    ):
        mock_fab_auth_manager_login.create_token.return_value = self.dummy_token
        mock_get_flask_app.return_value.app_context.return_value.__enter__.return_value = None

        response = test_client.post(
            "/token",
            json=self.dummy_login_body,
        )
        assert response.status_code == 201
        assert response.json()["access_token"] == self.dummy_token.access_token

    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.login._rate_limit_failed_logins", autospec=True
    )
    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.login._get_flask_app")
    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.login.FABAuthManagerLogin")
    def test_create_token_cli(
        self, mock_fab_auth_manager_login, mock_get_flask_app, mock_rate_limit_failed_logins, test_client
    ):
        mock_fab_auth_manager_login.create_token.return_value = LoginResponse(access_token="DUMMY_TOKEN")
        mock_get_flask_app.return_value.app_context.return_value.__enter__.return_value = None

        response = test_client.post(
            "/token/cli",
            json=self.dummy_login_body,
        )
        assert response.status_code == 201
        assert response.json()["access_token"] == self.dummy_token.access_token

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.login.get_fab_auth_manager", autospec=True)
    def test_logout(self, mock_get_fab_auth_manager, test_client):
        mock_get_fab_auth_manager.return_value.get_url_logout.return_value = "/auth/logout"
        response = test_client.get("/logout", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["location"] == "/auth/logout/"
        cookies = response.headers.get_list("set-cookie")
        assert not any(c.startswith("session=") for c in cookies)
        assert any(f"{COOKIE_NAME_JWT_TOKEN}=" in c for c in cookies)

    @patch("airflow.providers.fab.auth_manager.api_fastapi.routes.login.get_fab_auth_manager", autospec=True)
    @patch(
        "airflow.providers.fab.auth_manager.api_fastapi.routes.login.get_cookie_path", return_value=SUBPATH
    )
    def test_logout_cookie_uses_subpath(self, mock_cookie_path, mock_get_fab_auth_manager, test_client):
        """Cookies on logout must be scoped to the configured subpath."""
        mock_get_fab_auth_manager.return_value.get_url_logout.return_value = "/auth/logout"
        response = test_client.get("/logout", follow_redirects=False)
        assert response.status_code == 307
        cookies = response.headers.get_list("set-cookie")
        token_cookie = next(c for c in cookies if f"{COOKIE_NAME_JWT_TOKEN}=" in c)
        assert f"Path={SUBPATH}" in token_cookie

    def test_logout_ends_the_flask_session(self, real_app_client):
        """Following the logout redirects deletes the Flask session and lands on the login page."""
        auth_manager, client = real_app_client
        flask_app = auth_manager.flask_app
        with flask_app.app_context():
            user = create_user(flask_app, "test_logout_user", role_name="test_logout_role")
        try:
            with flask_app.test_request_context():
                login_user(user)
                session_id = session.sid
                login_response = flask_app.process_response(flask_app.response_class())
            session_cookie = login_response.headers["Set-Cookie"].split(";")[0]

            def get(path):
                # Send only the session cookie, as the browser does after the token cookie is deleted.
                client.cookies.clear()
                return client.get(path, headers={"Cookie": session_cookie}, follow_redirects=False)

            assert get("/login/").cookies.get(COOKIE_NAME_JWT_TOKEN)

            flask_logout_url = get("/logout").headers["location"]
            response = get(flask_logout_url.removeprefix("/auth"))

            assert response.is_redirect
            assert response.headers["location"].endswith("/login/")
            session_cookies = [c for c in response.headers.get_list("set-cookie") if c.startswith("session=")]
            assert len(session_cookies) == 1
            assert "Max-Age=0" in session_cookies[0]
            with flask_app.app_context():
                interface = flask_app.session_interface
                model = interface.sql_session_model
                stored = interface.client.session.scalar(select(model).where(model.session_id == session_id))
                assert stored is None

            login_page = get("/login/")
            assert login_page.status_code == 200
            assert not login_page.cookies.get(COOKIE_NAME_JWT_TOKEN)
        finally:
            with flask_app.app_context():
                delete_user(flask_app, "test_logout_user")

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Token revocation was added in Airflow 3.2.0")
    @pytest.mark.parametrize(
        "credential_header",
        [
            pytest.param(lambda token: {"Authorization": f"Bearer {token}"}, id="bearer"),
            pytest.param(lambda token: {"Cookie": f"{COOKIE_NAME_JWT_TOKEN}={token}"}, id="cookie"),
        ],
    )
    def test_logout_revokes_the_token(self, real_app_client, credential_header):
        auth_manager, client = real_app_client
        flask_app = auth_manager.flask_app
        with flask_app.app_context():
            user = create_user(flask_app, "test_logout_revoke_user", role_name="test_logout_revoke_role")
            token = auth_manager.generate_jwt(user)
        try:
            jti = auth_manager._get_token_validator().validated_claims(token)["jti"]

            response = client.get("/logout", headers=credential_header(token), follow_redirects=False)

            assert response.status_code == 307
            assert RevokedToken.is_revoked(jti)
        finally:
            with flask_app.app_context():
                delete_user(flask_app, "test_logout_revoke_user")


@pytest.mark.db_test
class TestLoginRateLimit:
    """With the default ``[fab] auth_rate_limit`` of 5 requests per 40 seconds."""

    wrong_login_body = {"username": "test_rate_limit_user", "password": "wrong"}
    right_login_body = {"username": "test_rate_limit_user", "password": "test_rate_limit_user"}

    @pytest.fixture
    def rate_limit_user(self, real_app_client):
        auth_manager, _ = real_app_client
        with auth_manager.flask_app.app_context():
            create_user(auth_manager.flask_app, "test_rate_limit_user")
        yield
        with auth_manager.flask_app.app_context():
            delete_user(auth_manager.flask_app, "test_rate_limit_user")

    def test_token_endpoints_share_the_login_rate_limit(self, real_app_client):
        _, client = real_app_client

        statuses = [
            client.post(path, json=self.wrong_login_body).status_code for path in ["/token", "/token/cli"] * 3
        ]

        assert statuses == [401] * 5 + [429]

    @pytest.mark.usefixtures("rate_limit_user")
    def test_token_endpoints_do_not_count_successful_logins(self, real_app_client):
        _, client = real_app_client

        successes = [
            client.post(path, json=self.right_login_body).status_code for path in ["/token", "/token/cli"] * 3
        ]
        failures = [client.post("/token", json=self.wrong_login_body).status_code for _ in range(6)]

        assert successes == [201] * 6
        assert failures == [401] * 5 + [429]

    def test_token_endpoints_do_not_count_invalid_requests(self, real_app_client):
        _, client = real_app_client

        statuses = [
            client.post("/token", json={"username": "test_rate_limit_user"}).status_code for _ in range(6)
        ]
        statuses.append(client.post("/token", json=self.wrong_login_body).status_code)

        assert statuses == [400] * 6 + [401]

    def test_token_endpoints_count_under_the_key_prefix(self, real_app_client):
        auth_manager, client = real_app_client

        statuses = [client.post("/token", json=self.wrong_login_body).status_code for _ in range(5)]
        with patch.dict(auth_manager.flask_app.config, {"RATELIMIT_KEY_PREFIX": "other_deployment"}):
            statuses.append(client.post("/token", json=self.wrong_login_body).status_code)

        assert statuses == [401] * 6

    def test_token_endpoints_are_not_limited_when_rate_limiting_is_off(self, real_app_client):
        auth_manager, client = real_app_client

        with patch.dict(auth_manager.flask_app.config, {"AUTH_RATE_LIMITED": False}):
            statuses = [client.post("/token", json=self.wrong_login_body).status_code for _ in range(6)]

        assert statuses == [401] * 6

    def test_token_endpoints_are_not_limited_when_the_limiter_is_disabled(self, real_app_client):
        auth_manager, client = real_app_client
        with auth_manager.flask_app.app_context():
            limiter = auth_manager.security_manager.limiter

        with patch.object(limiter, "enabled", False):
            statuses = [client.post("/token", json=self.wrong_login_body).status_code for _ in range(6)]

        assert statuses == [401] * 6

    @pytest.mark.parametrize("failing_call", ["test", "hit"])
    def test_token_endpoints_swallow_storage_errors_when_configured(self, real_app_client, failing_call):
        auth_manager, client = real_app_client
        with auth_manager.flask_app.app_context():
            limiter = auth_manager.security_manager.limiter.limiter

        with (
            patch.dict(auth_manager.flask_app.config, {"RATELIMIT_SWALLOW_ERRORS": True}),
            patch.object(
                limiter, failing_call, autospec=True, side_effect=ConnectionError("storage is down")
            ) as mock_call,
        ):
            response = client.post("/token", json=self.wrong_login_body)

        mock_call.assert_called_once()
        assert response.status_code == 401

    @pytest.mark.parametrize("failing_call", ["test", "hit"])
    def test_token_endpoints_raise_storage_errors_by_default(self, real_app_client, failing_call):
        auth_manager, client = real_app_client
        with auth_manager.flask_app.app_context():
            limiter = auth_manager.security_manager.limiter.limiter

        with (
            patch.object(
                limiter, failing_call, autospec=True, side_effect=ConnectionError("storage is down")
            ),
            pytest.raises(ConnectionError, match="storage is down"),
        ):
            client.post("/token", json=self.wrong_login_body)

    def test_security_api_login_is_rate_limited(self, real_app_client):
        _, client = real_app_client
        body = {**self.wrong_login_body, "provider": "db"}

        statuses = [client.post("/api/v1/security/login", json=body).status_code for _ in range(6)]

        assert statuses == [401] * 5 + [429]

    @pytest.mark.usefixtures("rate_limit_user")
    def test_security_api_login_does_not_count_successful_logins(self, real_app_client):
        _, client = real_app_client
        right_body = {**self.right_login_body, "provider": "db"}
        wrong_body = {**self.wrong_login_body, "provider": "db"}

        successes = [client.post("/api/v1/security/login", json=right_body).status_code for _ in range(6)]
        failures = [client.post("/api/v1/security/login", json=wrong_body).status_code for _ in range(6)]

        assert successes == [200] * 6
        assert failures == [401] * 5 + [429]

    def test_security_api_refresh_is_not_rate_limited(self, real_app_client):
        _, client = real_app_client

        statuses = [client.post("/api/v1/security/refresh").status_code for _ in range(6)]

        assert 429 not in statuses


class TestCollectRequestTokensCompat:
    def test_returns_the_bearer_token_and_every_token_cookie(self):
        # A browser sends one token cookie per path when an older one is left at another path.
        request = Request({"type": "http", "headers": [(b"cookie", b"_token=subpath; other=x; _token=root")]})
        bearer_credentials = HTTPAuthorizationCredentials(scheme="Bearer", credentials="bearer")

        assert collect_request_tokens_compat(request, bearer_credentials) == ["bearer", "subpath", "root"]

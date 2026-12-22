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

import logging
import re
from http.cookies import SimpleCookie
from unittest.mock import ANY, Mock, patch

import pytest
from keycloak import KeycloakConnectionError, KeycloakGetError, KeycloakOpenID, KeycloakPostError

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX
from airflow.providers.keycloak.auth_manager.keycloak_auth_manager import KeycloakAuthManager
from airflow.providers.keycloak.auth_manager.routes.login import _build_code_challenge

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

CLI_LOGIN_PARAMS = {
    "redirect_uri": "http://127.0.0.1:53682/callback",
    "state": "a&b=c",
    "code_challenge": "c" * 43,
    "code_challenge_method": "S256",
}


def test_build_code_challenge_matches_rfc_7636_example():
    # RFC 7636, appendix B.
    assert (
        _build_code_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk")
        == "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    )


class TestLoginRouter:
    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_cli(self, mock_get_keycloak_client, client):
        mock_get_keycloak_client.return_value.auth_url.return_value = "https://keycloak/auth"

        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login/cli", params=CLI_LOGIN_PARAMS, follow_redirects=False
        )

        assert response.status_code == 307
        assert response.headers["location"] == "https://keycloak/auth"
        mock_get_keycloak_client.return_value.auth_url.assert_called_once_with(
            # auth_url does not encode its parameters, so the route has to.
            redirect_uri="http%3A%2F%2F127.0.0.1%3A53682%2Fcallback",
            scope="openid",
            state="a%26b%3Dc",
            code_challenge="c" * 43,
            code_challenge_method="S256",
        )

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(KeycloakConnectionError("Can't connect"), id="unreachable"),
            pytest.param(KeycloakGetError("Unavailable", response_code=503), id="server-error"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_cli_keycloak_down(self, mock_get_keycloak_client, client, error):
        mock_get_keycloak_client.return_value.auth_url.side_effect = error

        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login/cli", params=CLI_LOGIN_PARAMS, follow_redirects=False
        )

        assert response.status_code == 503
        assert response.json() == {"detail": "Keycloak is unavailable"}

    @pytest.mark.parametrize(
        ("enabled", "overrides", "expected_status"),
        [
            pytest.param("False", {}, 400, id="disabled"),
            pytest.param(
                "True", {"redirect_uri": "https://evil.example.com/callback"}, 400, id="not-loopback"
            ),
            pytest.param("True", {"code_challenge_method": "plain"}, 422, id="plain-challenge"),
            pytest.param("True", {"code_challenge": "c" * 42 + "&"}, 422, id="challenge-injection"),
            pytest.param("True", {"code_challenge": None}, 422, id="missing-challenge"),
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_cli_rejected(self, mock_get_keycloak_client, client, enabled, overrides, expected_status):
        params = {k: v for k, v in {**CLI_LOGIN_PARAMS, **overrides}.items() if v is not None}
        with conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): enabled}):
            response = client.get(
                AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login/cli", params=params, follow_redirects=False
            )

        assert response.status_code == expected_status
        mock_get_keycloak_client.assert_not_called()

    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login(self, mock_get_keycloak_client, client):
        redirect_url = "redirect_url"
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.return_value = redirect_url
        mock_get_keycloak_client.return_value = mock_keycloak_client
        response = client.get(AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login", follow_redirects=False)
        assert response.status_code == 307
        assert "location" in response.headers
        assert response.headers["location"] == redirect_url

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(KeycloakConnectionError("Can't connect"), id="unreachable"),
            pytest.param(KeycloakGetError("Unavailable", response_code=503), id="server-error"),
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_keycloak_down(self, mock_get_keycloak_client, client, error):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.side_effect = error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        response = client.get(AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login", follow_redirects=False)

        assert response.status_code == 503
        assert response.text == "Keycloak is unavailable"

    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_sends_pkce_challenge_of_stored_verifier(self, mock_get_keycloak_client, client):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.auth_url.return_value = "redirect_url"

        response = client.get(AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login", follow_redirects=False)

        set_cookies = [
            c for c in response.headers.get_list("set-cookie") if c.startswith("_oauth_code_verifier=")
        ]
        assert len(set_cookies) == 1
        cookie = SimpleCookie(set_cookies[0])["_oauth_code_verifier"]
        assert cookie["httponly"]
        assert cookie["max-age"] == "300"
        verifier = cookie.value
        assert re.fullmatch(r"[A-Za-z0-9_-]{43,128}", verifier)
        auth_url_kwargs = mock_get_keycloak_client.return_value.auth_url.call_args.kwargs
        assert auth_url_kwargs["code_challenge"] == _build_code_challenge(verifier)
        assert auth_url_kwargs["code_challenge_method"] == "S256"

    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_without_code_verifier(self, mock_get_keycloak_client, client):
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback?code=code&state=state",
            follow_redirects=False,
            cookies={"_oauth_state": "state"},
        )

        assert response.status_code == 403
        mock_get_keycloak_client.assert_not_called()

    @pytest.mark.parametrize(
        ("error", "expected_status", "expected_text"),
        [
            pytest.param("invalid_request", 403, "Keycloak refused the login", id="refused"),
            pytest.param("access_denied", 403, "Keycloak refused the login", id="denied"),
            pytest.param("server_error", 503, "Keycloak is unavailable", id="server-error"),
            pytest.param("temporarily_unavailable", 503, "Keycloak is unavailable", id="unavailable"),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.routes.login.log", spec=logging.Logger)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_with_keycloak_error(
        self, mock_get_keycloak_client, mock_log, client, error, expected_status, expected_text
    ):
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback",
            params={
                "error": error,
                "error_description": "line one\nline two" + "x" * 300,
                "state": "state",
            },
            follow_redirects=False,
            cookies={"_oauth_state": "state", "_oauth_code_verifier": "verifier"},
        )

        assert response.status_code == expected_status
        assert response.text == expected_text
        mock_log.warning.assert_called_once_with(
            "Keycloak refused the login: %r (%r)", error, ("line one\nline two" + "x" * 300)[:200]
        )
        mock_get_keycloak_client.assert_not_called()

    @pytest.mark.parametrize(
        ("params", "cookies"),
        [
            pytest.param({"error": "invalid_request"}, {}, id="no-state"),
            pytest.param({"error": "invalid_request", "state": "state"}, {}, id="no-state-cookie"),
            pytest.param(
                {"error": "invalid_request", "state": "other"}, {"_oauth_state": "state"}, id="state-mismatch"
            ),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.routes.login.log", spec=logging.Logger)
    def test_login_callback_with_keycloak_error_requires_state(self, mock_log, client, params, cookies):
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback",
            params=params,
            follow_redirects=False,
            cookies=cookies,
        )

        assert response.status_code == 403
        assert response.text == "Invalid OAuth state parameter"
        mock_log.warning.assert_not_called()

    @pytest.mark.parametrize(
        ("failing_call", "error", "expected_status", "expected_detail"),
        [
            pytest.param(
                "token",
                KeycloakPostError("invalid_grant", response_code=400),
                403,
                "Invalid authorization code",
                id="code-refused",
            ),
            pytest.param(
                "token",
                KeycloakConnectionError("Can't connect"),
                503,
                "Keycloak is unavailable",
                id="token-down",
            ),
            pytest.param(
                "userinfo",
                KeycloakGetError("Unavailable", response_code=503),
                503,
                "Keycloak is unavailable",
                id="userinfo-down",
            ),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.routes.login.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_keycloak_failure(
        self,
        mock_get_keycloak_client,
        mock_get_auth_manager,
        client,
        failing_call,
        error,
        expected_status,
        expected_detail,
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": "access_token", "id_token": "id_token"}
        getattr(mock_keycloak_client, failing_call).side_effect = error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback?code=code&state=state",
            follow_redirects=False,
            cookies={"_oauth_state": "state", "_oauth_code_verifier": "verifier"},
        )

        assert response.status_code == expected_status
        assert response.text == expected_detail
        assert "_token" not in response.cookies
        mock_get_auth_manager.return_value.generate_jwt.assert_not_called()

    @patch("airflow.providers.keycloak.auth_manager.routes.login.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback(self, mock_get_keycloak_client, mock_get_auth_manager, client):
        code = "code"
        token = "token"
        state = "state"
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": "access_token",
            "refresh_token": "refresh_token",
            "id_token": "id_token",
        }
        mock_keycloak_client.userinfo.return_value = {
            "sub": "sub",
            "preferred_username": "preferred_username",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_jwt.return_value = token
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + f"/login_callback?code={code}&state={state}",
            follow_redirects=False,
            cookies={"_oauth_state": state, "_oauth_code_verifier": "verifier"},
        )
        mock_keycloak_client.token.assert_called_once_with(
            grant_type="authorization_code",
            code=code,
            redirect_uri=ANY,
            code_verifier="verifier",
        )
        mock_keycloak_client.userinfo.assert_called_once_with("access_token")
        mock_auth_manager.generate_jwt.assert_called_once()
        user = mock_auth_manager.generate_jwt.call_args[0][0]
        assert user.get_id() == "sub"
        assert user.get_name() == "preferred_username"
        assert user.access_token == "access_token"
        assert user.refresh_token == "refresh_token"
        assert response.status_code == 303
        assert "location" in response.headers
        set_cookies = response.headers.get_list("set-cookie")
        for name in ("_oauth_code_verifier", "_oauth_state"):
            assert any(c.startswith(f'{name}=""') and "Max-Age=0" in c for c in set_cookies)
        assert "_token" in response.cookies
        assert response.cookies["_token"] == token
        assert response.cookies["_id_token"] == "id_token"
        if AIRFLOW_V_3_3_PLUS:
            assert response.cookies["_access_token"] == "access_token"
            assert response.cookies["_refresh_token"] == "refresh_token"

    @patch("airflow.providers.keycloak.auth_manager.routes.login.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_without_refresh_token(
        self, mock_get_keycloak_client, mock_get_auth_manager, client
    ):
        code = "code"
        token = "token"
        state = "state"
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": "access_token",
            "id_token": "id_token",
            # no refresh_token key -- simulates Keycloak with "Use Refresh Tokens" disabled
        }
        mock_keycloak_client.userinfo.return_value = {
            "sub": "sub",
            "preferred_username": "preferred_username",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_jwt.return_value = token
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + f"/login_callback?code={code}&state={state}",
            follow_redirects=False,
            cookies={"_oauth_state": state, "_oauth_code_verifier": "verifier"},
        )
        mock_auth_manager.generate_jwt.assert_called_once()
        user = mock_auth_manager.generate_jwt.call_args[0][0]
        assert user.get_id() == "sub"
        assert user.refresh_token is None
        assert response.status_code == 303
        assert "_refresh_token" not in response.cookies

    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_sets_secure_state_cookie_behind_tls_proxy(self, mock_get_keycloak_client, client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.return_value = "redirect_url"
        mock_get_keycloak_client.return_value = mock_keycloak_client
        response = client.get(
            "https://testserver" + AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login",
            follow_redirects=False,
        )
        set_cookies = response.headers.get_list("set-cookie")
        assert any("_oauth_state" in c and "Secure" in c for c in set_cookies)
        assert any("_oauth_code_verifier" in c and "Secure" in c for c in set_cookies)

    @patch("airflow.providers.keycloak.auth_manager.routes.login.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_sets_secure_cookies_behind_tls_proxy(
        self, mock_get_keycloak_client, mock_get_auth_manager, client
    ):
        state = "state"
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": "access_token",
            "refresh_token": "refresh_token",
            "id_token": "id_token",
        }
        mock_keycloak_client.userinfo.return_value = {
            "sub": "sub",
            "preferred_username": "preferred_username",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_jwt.return_value = "token"
        response = client.get(
            "https://testserver"
            + AUTH_MANAGER_FASTAPI_APP_PREFIX
            + f"/login_callback?code=code&state={state}",
            follow_redirects=False,
            cookies={"_oauth_state": state, "_oauth_code_verifier": "verifier"},
        )
        set_cookies = response.headers.get_list("set-cookie")
        assert any("_token=" in c and "Secure" in c for c in set_cookies)
        assert any("_id_token=" in c and "Secure" in c for c in set_cookies)

    @conf_vars({("api", "base_url"): "https://airflow.example.com"})
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_redirect_uri_uses_configured_base_url(self, mock_get_keycloak_client, client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.return_value = "redirect_url"
        mock_get_keycloak_client.return_value = mock_keycloak_client
        client.get(
            "https://attacker.example.net" + AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login",
            follow_redirects=False,
        )
        redirect_uri = mock_keycloak_client.auth_url.call_args.kwargs["redirect_uri"]
        assert (
            redirect_uri
            == "https://airflow.example.com" + AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback"
        )

    @conf_vars({("api", "base_url"): "https://airflow.example.com"})
    @patch("airflow.providers.keycloak.auth_manager.routes.login.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_redirect_uri_uses_configured_base_url(
        self, mock_get_keycloak_client, mock_get_auth_manager, client
    ):
        state = "state"
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": "access_token",
            "refresh_token": "refresh_token",
            "id_token": "id_token",
        }
        mock_keycloak_client.userinfo.return_value = {
            "sub": "sub",
            "preferred_username": "preferred_username",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_jwt.return_value = "token"
        client.get(
            "https://attacker.example.net"
            + AUTH_MANAGER_FASTAPI_APP_PREFIX
            + f"/login_callback?code=code&state={state}",
            follow_redirects=False,
            cookies={"_oauth_state": state, "_oauth_code_verifier": "verifier"},
        )
        redirect_uri = mock_keycloak_client.token.call_args.kwargs["redirect_uri"]
        assert (
            redirect_uri
            == "https://airflow.example.com" + AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback"
        )

    @pytest.mark.parametrize(
        "next_url",
        [
            "/dags/my_dag",
            "/dags/my_dag/runs/scheduled__2026-11-03T06:30:00+00:00/tasks/my_task?try_number=2",
            "http://testserver/dags/my_dag",
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_stores_safe_next_url(self, mock_get_keycloak_client, next_url, client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.return_value = "redirect_url"
        mock_get_keycloak_client.return_value = mock_keycloak_client
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login",
            params={"next": next_url},
            follow_redirects=False,
        )
        assert response.status_code == 307
        set_cookies = [c for c in response.headers.get_list("set-cookie") if c.startswith("_login_next_url=")]
        assert len(set_cookies) == 1
        cookie = SimpleCookie(set_cookies[0])["_login_next_url"]
        assert cookie.value == next_url
        assert cookie["httponly"]
        assert cookie["max-age"] == "300"

    @pytest.mark.parametrize(
        "next_url",
        [
            "https://attacker.example.net/dags",
            "//attacker.example.net/dags",
            "javascript:alert(1)",
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_does_not_store_unsafe_next_url(self, mock_get_keycloak_client, next_url, client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.return_value = "redirect_url"
        mock_get_keycloak_client.return_value = mock_keycloak_client
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login",
            params={"next": next_url},
            follow_redirects=False,
        )
        assert response.status_code == 307
        assert "_login_next_url" not in response.cookies

    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_without_next_url_clears_previous_next_url(self, mock_get_keycloak_client, client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.auth_url.return_value = "redirect_url"
        mock_get_keycloak_client.return_value = mock_keycloak_client
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login",
            cookies={"_login_next_url": "/dags/stale_dag"},
            follow_redirects=False,
        )
        set_cookies = response.headers.get_list("set-cookie")
        assert any(c.startswith('_login_next_url=""') and "Max-Age=0" in c for c in set_cookies)

    @pytest.mark.parametrize(
        ("next_url_cookie", "expected_location"),
        [
            ("/dags/my_dag/runs/run_id/tasks/my_task", "/dags/my_dag/runs/run_id/tasks/my_task"),
            (None, "/"),
            ("https://attacker.example.net/dags", "/"),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.routes.login.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_login_callback_redirects_to_next_url(
        self, mock_get_keycloak_client, mock_get_auth_manager, next_url_cookie, expected_location, client
    ):
        state = "state"
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": "access_token",
            "refresh_token": "refresh_token",
            "id_token": "id_token",
        }
        mock_keycloak_client.userinfo.return_value = {
            "sub": "sub",
            "preferred_username": "preferred_username",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_jwt.return_value = "token"
        cookies = {"_oauth_state": state, "_oauth_code_verifier": "verifier"}
        if next_url_cookie:
            cookies["_login_next_url"] = next_url_cookie
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + f"/login_callback?code=code&state={state}",
            follow_redirects=False,
            cookies=cookies,
        )
        assert response.status_code == 303
        assert response.headers["location"] == expected_location
        assert response.cookies["_token"] == "token"
        set_cookies = response.headers.get_list("set-cookie")
        assert any(c.startswith('_login_next_url=""') and "Max-Age=0" in c for c in set_cookies)

    def test_login_callback_without_code(self, client):
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/login_callback?state=state",
            cookies={"_oauth_state": "state"},
        )
        assert response.status_code == 400

    @pytest.mark.parametrize(
        ("id_token", "logout_callback_url", "calls_keycloak"),
        [
            (None, "/auth/logout_callback", False),
            ("id_token", "/auth/logout_callback", False),
            (
                "id_token.real.value",
                "logout_url?post_logout_redirect_uri=/auth/logout_callback&id_token_hint=id_token.real.value",
                True,
            ),
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_logout(self, mock_get_keycloak_client, id_token, logout_callback_url, calls_keycloak, client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.well_known.return_value = {"end_session_endpoint": "logout_url"}
        mock_get_keycloak_client.return_value = mock_keycloak_client
        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/logout",
            cookies={"_id_token": id_token},
            follow_redirects=False,
        )
        assert response.status_code == 307
        assert "location" in response.headers
        assert response.headers["location"] == logout_callback_url
        assert mock_keycloak_client.well_known.called is calls_keycloak

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(KeycloakConnectionError("Can't connect"), id="unreachable"),
            pytest.param(KeycloakGetError("Unavailable", response_code=503), id="server-error"),
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.routes.login.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_logout_keycloak_down(self, mock_get_keycloak_client, client, error):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.well_known.side_effect = error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        response = client.get(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/logout",
            cookies={"_id_token": "id_token.real.value"},
            follow_redirects=False,
        )

        assert response.status_code == 503
        assert response.text == "Keycloak is unavailable"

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

from unittest import mock

import pytest
from flask import Flask, Response, g, session
from flask_appbuilder import AppBuilder
from flask_appbuilder.security.views import AuthDBView, AuthLDAPView, AuthOAuthView, AuthView

from airflow.providers.fab.auth_manager.views import auth_login
from airflow.providers.fab.auth_manager.views.auth_login import (
    CustomAuthDBView,
    CustomAuthLDAPView,
    CustomAuthRemoteUserView,
    redirect_if_authenticated,
)
from airflow.providers.fab.auth_manager.views.auth_oauth import CustomAuthOAuthView

MODULE = "airflow.providers.fab.auth_manager.views.auth_login"


@pytest.fixture
def flask_app():
    return Flask(__name__)


@pytest.fixture
def mock_get_safe_url():
    with mock.patch(f"{MODULE}.get_safe_url", side_effect=lambda url: f"safe:{url}") as get_safe_url:
        yield get_safe_url


@pytest.fixture
def mock_redirect():
    with mock.patch(f"{MODULE}.redirect") as redirect:
        yield redirect


def _set_user(authenticated: bool | None) -> None:
    g.user = None if authenticated is None else mock.Mock(is_authenticated=authenticated)


class TestRedirectIfAuthenticated:
    def test_redirects_authenticated_user_to_next(self, flask_app, mock_get_safe_url, mock_redirect):
        with flask_app.test_request_context("/login/?next=/dags/my_dag"):
            _set_user(authenticated=True)
            response = redirect_if_authenticated()

        mock_get_safe_url.assert_called_once_with("/dags/my_dag")
        mock_redirect.assert_called_once_with("safe:/dags/my_dag")
        assert response is mock_redirect.return_value

    def test_falls_back_to_index_without_next(self, flask_app, mock_get_safe_url, mock_redirect):
        with flask_app.test_request_context("/login/"):
            _set_user(authenticated=True)
            redirect_if_authenticated()

        mock_get_safe_url.assert_called_once_with(None)
        mock_redirect.assert_called_once_with("safe:None")

    @pytest.mark.parametrize("authenticated", [None, False])
    def test_does_nothing_for_anonymous_user(
        self, flask_app, authenticated, mock_get_safe_url, mock_redirect
    ):
        with flask_app.test_request_context("/login/?next=/dags/my_dag"):
            _set_user(authenticated=authenticated)
            assert redirect_if_authenticated() is None

        mock_redirect.assert_not_called()


class TestCustomLoginViews:
    @pytest.mark.parametrize(
        ("view_class", "routes"),
        [
            (CustomAuthDBView, {"/login/"}),
            (CustomAuthLDAPView, {"/login/"}),
            (CustomAuthOAuthView, {"/login/", "/login/<provider>"}),
        ],
    )
    def test_login_routes_are_exposed(self, view_class, routes):
        assert {route for route, _methods in view_class.login._urls} == routes

    @pytest.mark.parametrize(
        ("view_class", "parent_class", "args"),
        [
            (CustomAuthDBView, AuthDBView, ()),
            (CustomAuthLDAPView, AuthLDAPView, ()),
            (CustomAuthOAuthView, AuthOAuthView, ("azure",)),
        ],
    )
    def test_authenticated_login_redirects_to_next(self, flask_app, view_class, parent_class, args):
        view = view_class()
        redirect_response = Response(status=302, headers={"Location": "/dags/my_dag"})
        with (
            flask_app.test_request_context("/login/?next=/dags/my_dag"),
            mock.patch(f"{view_class.__module__}.redirect_if_authenticated", return_value=redirect_response),
            mock.patch.object(parent_class, "login") as parent_login,
        ):
            response = view.login(*args)

        assert response.status_code == 302
        assert response.location == "/dags/my_dag"
        parent_login.assert_not_called()

    @pytest.mark.parametrize(
        ("view_class", "parent_class", "args", "expected_args"),
        [
            (CustomAuthDBView, AuthDBView, (), ()),
            (CustomAuthLDAPView, AuthLDAPView, (), ()),
            (CustomAuthOAuthView, AuthOAuthView, ("azure",), ("azure",)),
            (CustomAuthOAuthView, AuthOAuthView, (), (None,)),
        ],
    )
    def test_anonymous_login_uses_parent(self, flask_app, view_class, parent_class, args, expected_args):
        view = view_class()
        with (
            flask_app.test_request_context("/login/"),
            mock.patch(f"{view_class.__module__}.redirect_if_authenticated", return_value=None),
            mock.patch.object(parent_class, "login", return_value=Response("login page")) as parent_login,
        ):
            response = view.login(*args)

        assert response.get_data(as_text=True) == "login page"
        parent_login.assert_called_once_with(*expected_args)


class TestEndSessionOnLogout:
    @pytest.mark.parametrize(
        "view_class",
        [CustomAuthDBView, CustomAuthLDAPView, CustomAuthOAuthView, CustomAuthRemoteUserView],
    )
    @pytest.mark.parametrize(
        ("logout_redirect_url", "expected_location"),
        [
            (None, "/login/"),
            ("https://idp.example.com/logout", "https://idp.example.com/logout"),
        ],
    )
    @mock.patch.object(AuthView, "logout", autospec=True, return_value=Response(status=302))
    def test_logout_clears_session_and_redirects(
        self, parent_logout, flask_app, view_class, logout_redirect_url, expected_location
    ):
        flask_app.secret_key = "test-secret"
        if logout_redirect_url:
            flask_app.config["LOGOUT_REDIRECT_URL"] = logout_redirect_url
        view = view_class()
        view.appbuilder = mock.Mock(spec=AppBuilder, get_url_for_login="/login/")
        with flask_app.test_request_context("/logout/"):
            session["csrf_token"] = "token"
            response = view.logout()

            assert not session

        parent_logout.assert_called_once_with(view)
        assert response.status_code == 302
        assert response.location == expected_location

    @mock.patch.object(AuthView, "logout", autospec=True, return_value=Response(status=302))
    @mock.patch(f"{MODULE}.revoke_api_tokens", autospec=True)
    def test_logout_revokes_and_deletes_the_token_cookies(self, revoke_api_tokens, parent_logout, flask_app):
        flask_app.secret_key = "test-secret"
        view = CustomAuthDBView()
        view.appbuilder = mock.Mock(spec=AppBuilder, get_url_for_login="/login/")
        # A browser sends one token cookie per path when an older one is left at another path.
        with flask_app.test_request_context("/logout/", headers={"Cookie": "_token=subpath; _token=root"}):
            response = view.logout()

        revoke_api_tokens.assert_called_once_with(["subpath", "root"])
        token_cookies = [c for c in response.headers.getlist("Set-Cookie") if c.startswith("_token=")]
        assert len(token_cookies) == 1
        assert "Max-Age=0" in token_cookies[0]
        assert "HttpOnly" in token_cookies[0]

    @pytest.mark.parametrize(
        ("authorization", "expected_tokens"),
        [
            pytest.param("Bearer api", ["api", "cookie"], id="bearer"),
            pytest.param("bearer api", ["api", "cookie"], id="lowercase-scheme"),
            pytest.param("Basic dXNlcjpwYXNz", ["cookie"], id="basic"),
            pytest.param(None, ["cookie"], id="no-header"),
        ],
    )
    @mock.patch.object(AuthView, "logout", autospec=True, return_value=Response(status=302))
    @mock.patch(f"{MODULE}.revoke_api_tokens", autospec=True)
    def test_logout_revokes_the_bearer_token(
        self, revoke_api_tokens, parent_logout, flask_app, authorization, expected_tokens
    ):
        flask_app.secret_key = "test-secret"
        view = CustomAuthDBView()
        view.appbuilder = mock.Mock(spec=AppBuilder, get_url_for_login="/login/")
        headers = {"Cookie": "_token=cookie"}
        if authorization:
            headers["Authorization"] = authorization
        with flask_app.test_request_context("/logout/", headers=headers):
            view.logout()

        revoke_api_tokens.assert_called_once_with(expected_tokens)


def test_module_uses_token_setting_redirect():
    from airflow.providers.fab.www import views

    assert auth_login.redirect is views.redirect

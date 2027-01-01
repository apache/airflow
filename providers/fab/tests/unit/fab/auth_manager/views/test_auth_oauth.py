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
from flask import Flask, Response, session
from flask_appbuilder.security.views import AuthOAuthView

from airflow.providers.fab.auth_manager.views.auth_oauth import CustomAuthOAuthView
from airflow.providers.fab.www import app as application

from tests_common.test_utils.config import conf_vars


class TestCustomAuthOAuthView:
    """Test CustomAuthOAuthView."""

    def test_oauth_authorized_keeps_callback_route_exposed(self):
        """Test oauth callback route is exposed on the custom view."""
        assert hasattr(CustomAuthOAuthView.oauth_authorized, "_urls")
        assert any(
            route == "/oauth-authorized/<provider>"
            for route, _methods in CustomAuthOAuthView.oauth_authorized._urls
        )

    @pytest.mark.parametrize("backend", ["database", "securecookie"])
    @mock.patch("airflow.providers.fab.auth_manager.views.auth_oauth.conf", autospec=True)
    def test_oauth_authorized_marks_session_modified(self, mock_conf, backend):
        """Test that oauth_authorized marks session as modified regardless of backend."""
        mock_conf.get.return_value = backend
        view = CustomAuthOAuthView()
        app = Flask(__name__)
        app.secret_key = "test-secret"

        with (
            app.test_request_context(),
            mock.patch.object(
                AuthOAuthView, "oauth_authorized", autospec=True, return_value=Response()
            ) as mock_parent,
        ):
            view.oauth_authorized("test_provider")

            mock_parent.assert_called_once_with(view, "test_provider")
            assert session.modified is True
            mock_conf.get.assert_called_once_with("fab", "SESSION_BACKEND", fallback="securecookie")

    @mock.patch("airflow.providers.fab.auth_manager.views.auth_oauth.conf", autospec=True)
    def test_oauth_authorized_returns_parent_response(self, mock_conf):
        """Test that oauth_authorized returns the response from parent method."""
        mock_conf.get.return_value = "database"
        view = CustomAuthOAuthView()
        response = Response()
        app = Flask(__name__)
        app.secret_key = "test-secret"

        with (
            app.test_request_context(),
            mock.patch.object(AuthOAuthView, "oauth_authorized", autospec=True, return_value=response),
        ):
            result = view.oauth_authorized("google")
            assert result is response


@pytest.fixture
def oauth_app_factory(tmp_path):
    """Build FAB apps with an OAuth provider and dispose their engines afterwards."""
    config_file = tmp_path / "webserver_config.py"
    config_file.write_text(
        "from flask_appbuilder.const import AUTH_OAUTH\n"
        "AUTH_TYPE = AUTH_OAUTH\n"
        "OAUTH_PROVIDERS = [{'name': 'azure', 'remote_app': {'client_id': 'id', 'client_secret': 's',"
        " 'api_base_url': 'https://idp.example.com/', 'authorize_url': 'https://idp.example.com/auth',"
        " 'access_token_url': 'https://idp.example.com/token'}}]\n"
    )
    apps = []

    def factory(*, enable_proxy_fix: bool):
        with conf_vars(
            {
                (
                    "core",
                    "auth_manager",
                ): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
                ("fab", "config_file"): str(config_file),
                ("fab", "enable_proxy_fix"): str(enable_proxy_fix),
            }
        ):
            apps.append(application.create_app(enable_plugins=False))
        return apps[-1]

    yield factory
    # flask_sqlalchemy creates a per-app engine in init_app(); dispose it so its pool does not leak.
    for flask_app in apps:
        with flask_app.app_context():
            for fab_engine in flask_app.extensions["sqlalchemy"].engines.values():
                fab_engine.dispose()


@pytest.mark.db_test
@pytest.mark.parametrize(
    ("enable_proxy_fix", "expected_scheme"),
    [
        pytest.param(True, "https", id="proxy-fix-honors-forwarded-proto"),
        pytest.param(False, "http", id="no-proxy-fix-ignores-forwarded-proto"),
    ],
)
def test_login_redirect_uri_scheme(oauth_app_factory, enable_proxy_fix, expected_scheme):
    """The ``redirect_uri`` sent to the OAuth provider uses the scheme the user sees."""
    flask_app = oauth_app_factory(enable_proxy_fix=enable_proxy_fix)
    remote = flask_app.appbuilder.sm.oauth_remotes["azure"]

    with mock.patch.object(
        remote, "authorize_redirect", autospec=True, return_value=""
    ) as authorize_redirect:
        flask_app.test_client().get("/login/azure", headers={"X-Forwarded-Proto": "https"})

    redirect_uri = authorize_redirect.call_args.kwargs["redirect_uri"]
    assert redirect_uri == f"{expected_scheme}://localhost/oauth-authorized/azure"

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
"""Authentication views that honor ``next`` on login and end the Flask session on logout."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flask import current_app, g, redirect as flask_redirect, request, session
from flask_appbuilder import expose
from flask_appbuilder.security.decorators import no_cache
from flask_appbuilder.security.views import AuthDBView, AuthLDAPView, AuthRemoteUserView, AuthView

from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN
from airflow.providers.common.compat.sdk import conf
from airflow.providers.fab.version_compat import AIRFLOW_V_3_1_8_PLUS
from airflow.providers.fab.www.utils import revoke_api_tokens
from airflow.providers.fab.www.views import get_safe_url, redirect

if AIRFLOW_V_3_1_8_PLUS:
    from airflow.api_fastapi.app import get_cookie_path
else:
    get_cookie_path = lambda: "/"

if TYPE_CHECKING:
    from werkzeug.wrappers import Response


def redirect_if_authenticated() -> Response | None:
    """
    Redirect an already-authenticated user to the requested ``next`` URL.

    The UI sends the user back to the login page when its API token has expired, even though the
    Flask session is still valid. Flask-AppBuilder's login views then redirect to the index page and
    discard ``next``, so the user loses the page they were opening. ``redirect`` sets a fresh API
    token cookie, so the user lands on the requested page authenticated.
    """
    if g.user is not None and g.user.is_authenticated:
        return redirect(get_safe_url(request.args.get("next")))
    return None


class EndSessionOnLogoutMixin(AuthView):
    """
    End the whole Flask session and the API tokens on logout and redirect to the login page.

    ``LOGOUT_REDIRECT_URL`` takes precedence over the login page when it is set.
    """

    @expose("/logout/")
    def logout(self):
        scheme, _, bearer = request.headers.get("Authorization", "").partition(" ")
        bearer_tokens = [bearer.strip()] if scheme.lower() == "bearer" else []
        revoke_api_tokens([*bearer_tokens, *request.cookies.getlist(COOKIE_NAME_JWT_TOKEN)])
        super().logout()
        session.clear()
        response = flask_redirect(
            current_app.config.get("LOGOUT_REDIRECT_URL", self.appbuilder.get_url_for_login)
        )
        secure = request.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
        response.delete_cookie(COOKIE_NAME_JWT_TOKEN, path=get_cookie_path(), secure=secure, httponly=True)
        return response


class CustomAuthDBView(EndSessionOnLogoutMixin, AuthDBView):
    """Database login view that honors ``next`` for already-authenticated users."""

    @expose("/login/", methods=["GET", "POST"])
    @no_cache
    def login(self):
        if (response := redirect_if_authenticated()) is not None:
            return response
        return super().login()


class CustomAuthLDAPView(EndSessionOnLogoutMixin, AuthLDAPView):
    """LDAP login view that honors ``next`` for already-authenticated users."""

    @expose("/login/", methods=["GET", "POST"])
    @no_cache
    def login(self):
        if (response := redirect_if_authenticated()) is not None:
            return response
        return super().login()


class CustomAuthRemoteUserView(EndSessionOnLogoutMixin, AuthRemoteUserView):
    """Remote user authentication view that ends the Flask session on logout."""

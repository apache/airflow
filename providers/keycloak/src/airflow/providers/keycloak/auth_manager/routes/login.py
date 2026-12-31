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
import hashlib
import logging
import secrets
from collections.abc import Iterable
from typing import Annotated, Literal
from urllib.parse import quote, urljoin

from fastapi import Depends, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.requests import cookie_parser

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX, get_auth_manager
from airflow.api_fastapi.auth.managers.base_auth_manager import COOKIE_NAME_JWT_TOKEN
from airflow.providers.keycloak.version_compat import (
    AIRFLOW_V_3_1_1_PLUS,
    AIRFLOW_V_3_1_8_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_1_PLUS,
)

if AIRFLOW_V_3_1_8_PLUS:
    from airflow.api_fastapi.app import get_cookie_path
else:
    get_cookie_path = lambda: "/"

from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import is_safe_url
from airflow.providers.common.compat.sdk import conf
from airflow.providers.keycloak.auth_manager.constants import (
    COOKIE_NAME_ACCESS_TOKEN,
    COOKIE_NAME_ID_TOKEN,
    COOKIE_NAME_LOGIN_NEXT_URL,
    COOKIE_NAME_OAUTH_CODE_VERIFIER,
    COOKIE_NAME_OAUTH_STATE,
    COOKIE_NAME_REFRESH_TOKEN,
)
from airflow.providers.keycloak.auth_manager.keycloak_auth_manager import (
    KeycloakAuthManager,
    is_cli_authorization_code_enabled,
)
from airflow.providers.keycloak.auth_manager.services.token import (
    build_user_from_userinfo,
    is_cli_loopback_redirect_uri,
    translate_keycloak_outage,
)

log = logging.getLogger(__name__)
login_router = AirflowRouter(tags=["KeycloakAuthManagerLogin"])

KEYCLOAK_SIDE_LOGIN_ERRORS = frozenset({"server_error", "temporarily_unavailable"})
_MAX_LOGGED_ERROR_LENGTH = 200
# Logout needs no authentication, so this caps how many tokens one request makes it validate. Same limit
# as core's ``MAX_TOKENS_REVOKED_PER_LOGOUT``, which Airflow < 3.4.1 lacks.
MAX_TOKENS_REVOKED_PER_LOGOUT = 5

# Core's ``bearer_scheme`` only exists from Airflow 3.2.0.
bearer_scheme = HTTPBearer(auto_error=False)


def collect_request_tokens_compat(
    request: Request, bearer_credentials: HTTPAuthorizationCredentials | None
) -> list[str]:
    """Return the bearer token and every ``_token`` cookie of the request, as core does from Airflow 3.4.1."""
    tokens = []
    if bearer_credentials and bearer_credentials.scheme.lower() == "bearer":
        tokens.append(bearer_credentials.credentials)
    # A browser sends one ``_token`` cookie per path, e.g. one left at ``/`` after a move behind a subpath,
    # and ``request.cookies`` keeps only the last one.
    tokens.extend(
        value
        for header in request.headers.getlist("cookie")
        for chunk in header.split(";")
        for name, value in cookie_parser(chunk).items()
        if name == COOKIE_NAME_JWT_TOKEN
    )
    return tokens


if AIRFLOW_V_3_4_1_PLUS:
    from airflow.api_fastapi.core_api.security import collect_request_tokens
else:
    collect_request_tokens = collect_request_tokens_compat


def revoke_api_tokens(tokens: Iterable[str]) -> None:
    """
    Revoke the API tokens sent with a logout request, so that they can no longer be used.

    At most ``MAX_TOKENS_REVOKED_PER_LOGOUT`` distinct tokens are revoked, since logout needs no
    authentication. Airflow < 3.2 has no token revocation: there the tokens stay valid until they expire.
    """
    tokens = list(dict.fromkeys(token for token in tokens if token))[:MAX_TOKENS_REVOKED_PER_LOGOUT]
    if not tokens or not AIRFLOW_V_3_2_PLUS:
        return
    auth_manager = get_auth_manager()
    for token in tokens:
        auth_manager.revoke_token(token)


def _build_code_challenge(code_verifier: str) -> str:
    """Return the RFC 7636 ``S256`` code challenge of ``code_verifier``."""
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _set_login_cookie(response: Response, name: str, value: str, *, path: str, secure: bool) -> None:
    """Set a cookie that only has to last from ``/login`` to ``/login_callback``."""
    response.set_cookie(name, value, max_age=300, path=path, httponly=True, secure=secure)


def _login_callback_url(request: Request) -> str:
    """
    Build the OAuth ``redirect_uri`` for the login callback.

    Prefer the configured public base URL (as ``logout`` and the post-login redirect
    already do) so the value handed to Keycloak does not depend on the request
    ``Host``/``X-Forwarded-Host`` headers, which are attacker-controlled when the API
    server runs with ``--proxy-headers``. Fall back to the request URL when
    ``base_url`` is not configured.
    """
    base_url = conf.get("api", "base_url", fallback=None)
    if base_url:
        return urljoin(base_url, f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login_callback")
    return str(request.url_for("login_callback"))


@login_router.get("/login")
def login(request: Request) -> Response:
    """Initiate the authentication."""
    client = KeycloakAuthManager.get_keycloak_client()
    redirect_uri = _login_callback_url(request)
    state = secrets.token_urlsafe(32)
    # 86 characters, within the 43 to 128 that RFC 7636 allows.
    code_verifier = secrets.token_urlsafe(64)
    try:
        with translate_keycloak_outage():
            auth_url = client.auth_url(
                redirect_uri=str(redirect_uri),
                scope="openid",
                state=state,
                code_challenge=_build_code_challenge(code_verifier),
                code_challenge_method="S256",
            )
    except HTTPException as e:
        return HTMLResponse(e.detail, status_code=e.status_code)
    response = RedirectResponse(auth_url)
    secure = request.base_url.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
    cookie_path = get_cookie_path()
    _set_login_cookie(response, COOKIE_NAME_OAUTH_STATE, state, path=cookie_path, secure=secure)
    _set_login_cookie(
        response, COOKIE_NAME_OAUTH_CODE_VERIFIER, code_verifier, path=cookie_path, secure=secure
    )
    # Remember where the user was going so the callback can send them back there
    next_url = request.query_params.get("next")
    if next_url and is_safe_url(next_url, request=request):
        _set_login_cookie(response, COOKIE_NAME_LOGIN_NEXT_URL, next_url, path=cookie_path, secure=secure)
    else:
        # Do not let a target left over from an earlier, unfinished login be used
        response.delete_cookie(COOKIE_NAME_LOGIN_NEXT_URL, path=cookie_path, httponly=True, secure=secure)
    return response


@login_router.get(
    "/login/cli",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_307_TEMPORARY_REDIRECT,
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_503_SERVICE_UNAVAILABLE,
        ]
    ),
)
def login_cli(
    redirect_uri: str,
    state: Annotated[str, Query(min_length=1, max_length=512)],
    # An S256 challenge is 43 base64url characters. ``auth_url`` does not encode its parameters,
    # so nothing else may reach it.
    code_challenge: Annotated[str, Query(pattern=r"^[A-Za-z0-9_-]{43}$")],
    code_challenge_method: Literal["S256"],
) -> RedirectResponse:
    """Start the browser login of a command-line client."""
    if not is_cli_authorization_code_enabled():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Browser login is not enabled for command-line clients",
        )
    if not is_cli_loopback_redirect_uri(redirect_uri):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid redirect_uri")

    client = KeycloakAuthManager.get_keycloak_client()
    # auth_url fetches Keycloak's OpenID configuration.
    with translate_keycloak_outage():
        auth_url = client.auth_url(
            redirect_uri=quote(redirect_uri, safe=""),
            scope="openid",
            state=quote(state, safe=""),
            code_challenge=code_challenge,
            code_challenge_method=code_challenge_method,
        )
    return RedirectResponse(auth_url)


@login_router.get("/login_callback")
def login_callback(request: Request):
    """Authenticate the user."""
    # Before the error check, so that a forged ``?error=`` link cannot write to the log.
    state_q = request.query_params.get("state", "")
    state_c = request.cookies.get(COOKIE_NAME_OAUTH_STATE, "")
    if not state_q or not state_c or not secrets.compare_digest(state_q, state_c):
        return HTMLResponse("Invalid OAuth state parameter", status_code=403)
    if error := request.query_params.get("error"):
        # RFC 6749 section 4.1.2.1: Keycloak redirects back with an error instead of a code, for example
        # when the client requires a PKCE method other than S256.
        log.warning(
            "Keycloak refused the login: %r (%r)",
            error[:_MAX_LOGGED_ERROR_LENGTH],
            request.query_params.get("error_description", "")[:_MAX_LOGGED_ERROR_LENGTH],
        )
        if error in KEYCLOAK_SIDE_LOGIN_ERRORS:
            return HTMLResponse("Keycloak is unavailable", status_code=503)
        return HTMLResponse("Keycloak refused the login", status_code=403)
    code = request.query_params.get("code")
    if not code:
        return HTMLResponse("Missing code", status_code=400)
    code_verifier = request.cookies.get(COOKIE_NAME_OAUTH_CODE_VERIFIER)
    if not code_verifier:
        return HTMLResponse("Missing PKCE code verifier", status_code=403)

    client = KeycloakAuthManager.get_keycloak_client()
    redirect_uri = _login_callback_url(request)

    try:
        with translate_keycloak_outage(rejected_detail="Invalid authorization code"):
            tokens = client.token(
                grant_type="authorization_code",
                code=code,
                redirect_uri=str(redirect_uri),
                code_verifier=code_verifier,
            )
        with translate_keycloak_outage():
            user = build_user_from_userinfo(client, tokens)
    except HTTPException as e:
        return HTMLResponse(e.detail, status_code=e.status_code)
    token = get_auth_manager().generate_jwt(user)
    request.state.jwt_token_issued = True

    fallback_url = conf.get("api", "base_url", fallback="/")
    next_url = request.cookies.get(COOKIE_NAME_LOGIN_NEXT_URL)
    redirect_url = next_url if next_url and is_safe_url(next_url, request=request) else fallback_url
    response = RedirectResponse(url=redirect_url, status_code=303)
    secure = request.base_url.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
    # In Airflow 3.1.1 authentication changes, front-end no longer handle the token
    # See https://github.com/apache/airflow/pull/55506
    cookie_path = get_cookie_path()
    if AIRFLOW_V_3_1_1_PLUS:
        response.set_cookie(COOKIE_NAME_JWT_TOKEN, token, path=cookie_path, secure=secure, httponly=True)
    else:
        response.set_cookie(COOKIE_NAME_JWT_TOKEN, token, path=cookie_path, secure=secure)

    # Save id token as separate cookie.
    # Cookies have a size limit (usually 4k), saving all the tokens in a same cookie goes beyond this limit
    response.set_cookie(
        COOKIE_NAME_ID_TOKEN, tokens["id_token"], path=cookie_path, secure=secure, httponly=True
    )

    if AIRFLOW_V_3_3_PLUS:
        response.set_cookie(
            COOKIE_NAME_ACCESS_TOKEN, tokens["access_token"], path=cookie_path, secure=secure, httponly=True
        )

        if tokens.get("refresh_token"):
            response.set_cookie(
                COOKIE_NAME_REFRESH_TOKEN,
                tokens["refresh_token"],
                path=cookie_path,
                secure=secure,
                httponly=True,
            )

    for name in (COOKIE_NAME_LOGIN_NEXT_URL, COOKIE_NAME_OAUTH_CODE_VERIFIER, COOKIE_NAME_OAUTH_STATE):
        response.delete_cookie(name, path=cookie_path, secure=secure, httponly=True)
    return response


@login_router.get("/logout")
def logout(
    request: Request,
    bearer_credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> Response:
    """Revoke the API tokens, clear their cookie and log out the user from Keycloak."""
    revoke_api_tokens(collect_request_tokens(request, bearer_credentials))
    response = _build_logout_response(request)
    # Cleared here as well as in the callback, which the browser does not reach when Keycloak is down.
    secure = request.base_url.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
    response.delete_cookie(key=COOKIE_NAME_JWT_TOKEN, path=get_cookie_path(), secure=secure, httponly=True)
    return response


def _build_logout_response(request: Request) -> Response:
    """Redirect to Keycloak's end session endpoint, or straight to the callback without a valid id token."""
    id_token = request.cookies.get(COOKIE_NAME_ID_TOKEN)
    base_url = conf.get("api", "base_url", fallback="/")
    post_logout_redirect_uri = urljoin(base_url, f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/logout_callback")

    # Validate id_token format before using in redirect (JWT tokens have 3 parts separated by dots)
    if not (id_token and id_token.count(".") == 2 and all(c.isalnum() or c in ".-_" for c in id_token)):
        return RedirectResponse(post_logout_redirect_uri)

    try:
        with translate_keycloak_outage():
            keycloak_config = KeycloakAuthManager.get_keycloak_client().well_known()
    except HTTPException as e:
        return HTMLResponse(e.detail, status_code=e.status_code)

    encoded_id_token = quote(id_token, safe="")
    return RedirectResponse(
        f"{keycloak_config['end_session_endpoint']}?post_logout_redirect_uri={post_logout_redirect_uri}"
        f"&id_token_hint={encoded_id_token}"
    )


@login_router.get("/logout_callback")
def logout_callback(
    request: Request,
    bearer_credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
):
    """
    Complete the log-out.

    This callback is redirected by Keycloak after the user has been logged out from Keycloak.
    """
    revoke_api_tokens(collect_request_tokens(request, bearer_credentials))
    login_url = get_auth_manager().get_url_login()
    secure = request.base_url.scheme == "https" or bool(conf.get("api", "ssl_cert", fallback=""))
    cookie_path = get_cookie_path()
    response = RedirectResponse(login_url)
    response.delete_cookie(
        key=COOKIE_NAME_JWT_TOKEN,
        path=cookie_path,
        secure=secure,
        httponly=True,
    )
    response.delete_cookie(
        key=COOKIE_NAME_ID_TOKEN,
        path=cookie_path,
        secure=secure,
        httponly=True,
    )
    if AIRFLOW_V_3_3_PLUS:
        response.delete_cookie(
            key=COOKIE_NAME_ACCESS_TOKEN,
            path=cookie_path,
            secure=secure,
            httponly=True,
        )
        response.delete_cookie(
            key=COOKIE_NAME_REFRESH_TOKEN,
            path=cookie_path,
            secure=secure,
            httponly=True,
        )
    return response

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
"""
One-time authorization codes for the browser login of command-line clients.

The API server is the authorization server of the ``authorization_code`` grant it advertises to
command-line clients through ``GET /api/v2/auth/cli/metadata`` (see
``BaseAuthManager.get_cli_login_methods``), so the login works with any auth manager. A client such as
``airflowctl auth login --sso`` opens the approval page of the UI, ``/cli/authorize``, with a loopback
``redirect_uri`` and an S256 PKCE challenge (RFC 7636). The page asks ``POST /ui/auth/cli/authorize``
for a code and redirects the browser to the ``redirect_uri``, where the client is listening (RFC 8252).
The client then exchanges the code and the PKCE verifier only it knows at ``POST /api/v2/auth/cli/token``
for the CLI token.

A code is a short-lived JWT signed with the same key as Airflow's own tokens. It carries the identity of
the user who approved the login, as ``serialize_user`` renders it, plus the PKCE challenge and the redirect
URI, so the exchange needs no server-side state and works across API server replicas. The CLI token is
minted only when the code is redeemed, so it never passes through the browser: a code that ends up in the
browser's history is useless without the verifier, and after its single use. The code's dedicated audience
keeps it from being accepted as an API token, and an API token from being accepted as a code.
"""

from __future__ import annotations

import hashlib
import hmac
from base64 import urlsafe_b64encode
from functools import cache
from typing import Any
from urllib.parse import urlsplit

import jwt

from airflow.api_fastapi.auth.tokens import (
    JWTGenerator,
    JWTValidator,
    get_sig_validation_args,
    get_signing_args,
)
from airflow.api_fastapi.common.types import CliLoginMethods

CLI_AUTHORIZATION_CODE_AUDIENCE = "urn:airflow.apache.org:cli-authorization-code"
CLI_AUTHORIZATION_CODE_LIFETIME_SECONDS = 60
# Only S256 (RFC 7636 section 4.2): with ``plain``, whoever sees the code in the browser also holds the verifier.
CODE_CHALLENGE_METHOD = "S256"
# Unpadded base64url of a SHA-256 digest is always 43 characters.
CODE_CHALLENGE_PATTERN = r"^[A-Za-z0-9_-]{43}$"
# Length and alphabet of a verifier, from RFC 7636 section 4.1.
CODE_VERIFIER_PATTERN = r"^[A-Za-z0-9._~-]{43,128}$"
# The only redirect URIs the CLI login contract allows: a loopback callback on any port (RFC 8252 section 7.3).
CLI_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1"})
CLI_CALLBACK_PATH = "/callback"
# Where the flow lives under the API root, as advertised to clients.
CLI_AUTHORIZE_PAGE_PATH = "cli/authorize"
CLI_TOKEN_ENDPOINT_PATH = "api/v2/auth/cli/token"


class InvalidCliAuthorizationCodeError(ValueError):
    """Raised when a code cannot be exchanged for a CLI token."""


def get_core_cli_login_methods() -> CliLoginMethods:
    """
    Return the login methods the API server itself offers to command-line clients.

    ``BaseAuthManager.get_cli_login_methods`` advertises them unless an auth manager overrides it. The
    endpoints are paths under ``[api] base_url``, as the discovery route documents them.
    """
    # Imported here: airflow.api_fastapi.app loads the API server, which imports BaseAuthManager, which
    # imports this module.
    from airflow.api_fastapi.app import API_ROOT_PATH

    return CliLoginMethods(
        grant_types_supported=["authorization_code"],
        code_challenge_methods_supported=[CODE_CHALLENGE_METHOD],
        authorization_endpoint=f"{API_ROOT_PATH}{CLI_AUTHORIZE_PAGE_PATH}",
        token_endpoint=f"{API_ROOT_PATH}{CLI_TOKEN_ENDPOINT_PATH}",
    )


def is_cli_loopback_redirect_uri(redirect_uri: str) -> bool:
    """Return whether ``redirect_uri`` is a loopback callback a command-line client listens on."""
    try:
        parts = urlsplit(redirect_uri)
        port = parts.port
    except ValueError:
        return False
    return (
        parts.scheme == "http"
        and parts.hostname in CLI_LOOPBACK_HOSTS
        and port is not None
        # Reject userinfo: ``:x@127.0.0.1:1`` still has a loopback hostname.
        and "@" not in parts.netloc
        and parts.path == CLI_CALLBACK_PATH
        and not parts.query
        and not parts.fragment
    )


def compute_code_challenge(code_verifier: str) -> str:
    """Derive the S256 code challenge of a PKCE verifier (RFC 7636 section 4.2)."""
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    return urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


@cache
def _get_code_signer() -> JWTGenerator:
    return JWTGenerator(
        **get_signing_args(),
        valid_for=CLI_AUTHORIZATION_CODE_LIFETIME_SECONDS,
        audience=CLI_AUTHORIZATION_CODE_AUDIENCE,
    )


@cache
def _get_code_validator() -> JWTValidator:
    return JWTValidator(**get_sig_validation_args(), audience=CLI_AUTHORIZATION_CODE_AUDIENCE)


def issue_cli_authorization_code(*, user: dict[str, Any], code_challenge: str, redirect_uri: str) -> str:
    """
    Return a signed code naming ``user``, bound to the PKCE challenge and the redirect URI.

    ``user`` is the auth manager's ``serialize_user`` output, from which the exchange restores the user it
    mints the CLI token for.
    """
    return _get_code_signer().generate(
        {"user": user, "code_challenge": code_challenge, "redirect_uri": redirect_uri}
    )


def validate_cli_authorization_code(code: str, *, code_verifier: str, redirect_uri: str) -> dict[str, Any]:
    """
    Return the claims of ``code`` if it was issued for ``redirect_uri`` and ``code_verifier``.

    Single use is not enforced here: the caller records the ``jti`` claim before minting the token.
    """
    try:
        claims = _get_code_validator().validated_claims(code)
    except jwt.ExpiredSignatureError:
        raise InvalidCliAuthorizationCodeError("The authorization code has expired")
    except jwt.InvalidTokenError:
        raise InvalidCliAuthorizationCodeError("The authorization code is not valid")

    if not isinstance(claims.get("user"), dict) or not claims.get("jti"):
        raise InvalidCliAuthorizationCodeError("The authorization code is not valid")
    if claims.get("redirect_uri") != redirect_uri:
        raise InvalidCliAuthorizationCodeError("The authorization code was not issued for this redirect URI")
    if not hmac.compare_digest(compute_code_challenge(code_verifier), str(claims.get("code_challenge", ""))):
        raise InvalidCliAuthorizationCodeError("The code verifier does not match the authorization code")
    return claims

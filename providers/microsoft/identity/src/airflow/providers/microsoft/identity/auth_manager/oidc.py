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

"""OpenID Connect relying party of the OpenID Connect auth manager."""

from __future__ import annotations

import base64
import hashlib
import logging
import os
import secrets
import ssl
from collections.abc import Sequence
from functools import cached_property
from typing import Any
from urllib.parse import urlencode

import jwt
import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

log = logging.getLogger(__name__)

# Token signature algorithms the client accepts. HMAC algorithms are excluded because they would let
# anyone knowing the client secret forge tokens, and ``none`` because it disables the signature.
SAFE_SIGNING_ALGORITHMS = frozenset(
    {"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"}
)
# OpenID Connect Discovery 1.0, section 3: RS256 must be supported, and is the default algorithm.
DEFAULT_SIGNING_ALGORITHMS = ["RS256"]

_REQUIRED_METADATA_KEYS = ("issuer", "authorization_endpoint", "token_endpoint", "jwks_uri")


class OidcAuthenticationError(ValueError):
    """
    The identity provider rejected the request or returned a response that cannot be used to log in.

    :param message: description of the failure, safe to log
    :param error: OAuth 2.0 ``error`` code returned by the identity provider, if any
    """

    def __init__(self, message: str, *, error: str | None = None) -> None:
        super().__init__(message)
        self.error = error


def create_pkce_pair() -> tuple[str, str]:
    """
    Create a PKCE code verifier and its ``S256`` code challenge (RFC 7636).

    :return: a ``(code_verifier, code_challenge)`` tuple
    """
    code_verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    code_challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return code_verifier, code_challenge


class OidcClient:
    """
    Minimal OpenID Connect relying party, using the authorization code flow with PKCE.

    All endpoints are read from the discovery document of the issuer. The user information
    endpoint is not used: the user identity and groups are read from the validated ID token.
    Subclasses adapt the client to an identity provider by overriding the ``get_*`` and
    ``validate_*`` hooks.

    :param issuer: issuer URL, e.g. ``https://idp.example.com/realms/airflow``
    :param client_id: client identifier of the Airflow application in the identity provider
    :param client_secret: client secret, or ``None`` for a public client
    :param scope: space-separated scopes to request
    :param leeway_seconds: clock skew tolerated when validating token timestamps
    :param ca_bundle_path: CA bundle used to verify the TLS certificate of the identity provider, or
        ``None`` for the ``REQUESTS_CA_BUNDLE`` environment variable or the ``certifi`` bundle
    :param request_timeout_seconds: timeout of the HTTP requests made to the identity provider
    :param jwks_cache_ttl_seconds: time during which the signing keys are cached
    """

    def __init__(
        self,
        *,
        issuer: str,
        client_id: str,
        client_secret: str | None,
        scope: str,
        leeway_seconds: int,
        ca_bundle_path: str | None,
        request_timeout_seconds: int,
        jwks_cache_ttl_seconds: int,
    ) -> None:
        self.issuer = issuer.rstrip("/")
        self.client_id = client_id
        self.client_secret = client_secret or None
        self.scope = scope
        self.leeway_seconds = leeway_seconds
        self.ca_bundle_path = ca_bundle_path or None
        self.request_timeout_seconds = request_timeout_seconds
        self.jwks_cache_ttl_seconds = jwks_cache_ttl_seconds
        self._metadata: dict[str, Any] | None = None

    @cached_property
    def http_session(self) -> requests.Session:
        """Return the HTTP session used to call the identity provider."""
        session = requests.Session()
        # Only idempotent requests are retried: an authorization code can be redeemed once, so a
        # retried token request would fail with ``invalid_grant`` even if the first one succeeded.
        retry = Retry(
            total=3,
            backoff_factor=0.1,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET"],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    @property
    def _verify(self) -> str | bool:
        """
        Return the ``verify`` argument of the requests made to the identity provider.

        It is passed on each request because ``REQUESTS_CA_BUNDLE`` takes precedence over
        ``Session.verify``.

        :meta private:
        """
        return self.ca_bundle_path or True

    @property
    def metadata(self) -> dict[str, Any]:
        """
        Return the OpenID Connect discovery document of the issuer.

        The document is fetched on first use and cached only once it has been validated, so that an
        identity provider outage while Airflow starts does not prevent later logins.
        """
        if self._metadata is None:
            response = self.http_session.get(
                f"{self.issuer}/.well-known/openid-configuration",
                timeout=self.request_timeout_seconds,
                verify=self._verify,
            )
            response.raise_for_status()
            metadata = response.json()
            if not isinstance(metadata, dict):
                raise OidcAuthenticationError("The discovery document is not a JSON object")
            missing = [key for key in _REQUIRED_METADATA_KEYS if not metadata.get(key)]
            if missing:
                raise OidcAuthenticationError(f"The discovery document is missing {', '.join(missing)}")
            self.validate_discovery_issuer(str(metadata["issuer"]))
            self._metadata = metadata
        return self._metadata

    def validate_discovery_issuer(self, issuer: str) -> None:
        """
        Check the ``issuer`` value of the discovery document.

        OpenID Connect Discovery 1.0, section 4.3: the issuer in the document must be identical to the
        URL the document was retrieved from.

        :param issuer: ``issuer`` value of the discovery document
        :raises OidcAuthenticationError: if the issuer does not match the configured issuer
        """
        if issuer.rstrip("/") != self.issuer:
            raise OidcAuthenticationError(
                "The issuer of the discovery document does not match the configured issuer"
            )

    @property
    def end_session_endpoint(self) -> str | None:
        """Return the logout endpoint of the identity provider, if it advertises one."""
        return self.metadata.get("end_session_endpoint")

    @cached_property
    def _jwks_client(self) -> jwt.PyJWKClient:
        """
        Return the client fetching the token signing keys of the identity provider.

        ``PyJWKClient`` fetches the key set again when a token is signed with an unknown key, which
        happens when the identity provider rolls its signing keys over. Only the key set is cached, so
        a removed key stops being trusted once the cache expires.

        :meta private:
        """
        return jwt.PyJWKClient(
            self.metadata["jwks_uri"],
            cache_keys=False,
            lifespan=self.jwks_cache_ttl_seconds,
            timeout=self.request_timeout_seconds,
            ssl_context=self._get_ssl_context(),
        )

    def _get_ssl_context(self) -> ssl.SSLContext:
        """
        Return an SSL context trusting the same certificates as :attr:`http_session`.

        :meta private:
        """
        ca_bundle = (
            self.ca_bundle_path
            or os.environ.get("REQUESTS_CA_BUNDLE")
            or os.environ.get("CURL_CA_BUNDLE")
            or requests.utils.DEFAULT_CA_BUNDLE_PATH
        )
        if os.path.isdir(ca_bundle):
            return ssl.create_default_context(capath=ca_bundle)
        return ssl.create_default_context(cafile=ca_bundle)

    def get_signing_algorithms(self) -> list[str]:
        """
        Return the algorithms accepted for token signatures.

        These are the algorithms advertised in ``id_token_signing_alg_values_supported`` that are in
        :data:`SAFE_SIGNING_ALGORITHMS`, or ``RS256`` when the discovery document advertises none.

        :raises OidcAuthenticationError: if none of the advertised algorithms is accepted
        """
        advertised = self.metadata.get("id_token_signing_alg_values_supported")
        if not isinstance(advertised, list) or not advertised:
            return list(DEFAULT_SIGNING_ALGORITHMS)
        algorithms = [alg for alg in advertised if alg in SAFE_SIGNING_ALGORITHMS]
        if not algorithms:
            raise OidcAuthenticationError(
                "The identity provider advertises no supported asymmetric signing algorithm"
            )
        return algorithms

    def get_extra_authorization_params(self) -> dict[str, str]:
        """Return parameters added to the authorization request, beyond the OpenID Connect ones."""
        return {}

    def get_extra_token_params(self) -> dict[str, str]:
        """Return parameters added to the token request, beyond the OpenID Connect ones."""
        return {}

    def build_authorization_url(
        self, *, redirect_uri: str, state: str, nonce: str, code_challenge: str
    ) -> str:
        """
        Build the URL of the authorization endpoint to redirect the user to.

        :param redirect_uri: URL the identity provider redirects the user back to; must be registered
            in the identity provider
        :param state: opaque value bound to the browser session, protecting against CSRF
        :param nonce: value the identity provider copies into the ID token, protecting against token
            replay
        :param code_challenge: PKCE ``S256`` code challenge
        """
        params = {
            **self.get_extra_authorization_params(),
            "response_type": "code",
            "client_id": self.client_id,
            "redirect_uri": redirect_uri,
            "scope": self.scope,
            "state": state,
            "nonce": nonce,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        endpoint = self.metadata["authorization_endpoint"]
        separator = "&" if "?" in endpoint else "?"
        return f"{endpoint}{separator}{urlencode(params)}"

    def exchange_code(self, *, code: str, redirect_uri: str, code_verifier: str) -> dict[str, Any]:
        """
        Redeem an authorization code at the token endpoint.

        :param code: authorization code returned by the identity provider
        :param redirect_uri: redirect URI used in the authorization request
        :param code_verifier: PKCE code verifier matching the code challenge
        :return: the token response, containing at least ``id_token``
        """
        data = {
            **self.get_extra_token_params(),
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
            "client_id": self.client_id,
            "code_verifier": code_verifier,
        }
        if self.client_secret:
            data["client_secret"] = self.client_secret
        response = self.http_session.post(
            self.metadata["token_endpoint"],
            data=data,
            timeout=self.request_timeout_seconds,
            verify=self._verify,
        )
        if not response.ok:
            error, description = self._get_oauth_error(response)
            log.warning("The token endpoint returned HTTP %s, error: %s", response.status_code, error)
            log.debug("Token endpoint error description: %s", description)
            raise OidcAuthenticationError(
                "The identity provider rejected the authorization code", error=error
            )
        tokens = response.json()
        if not isinstance(tokens, dict) or not isinstance(tokens.get("id_token"), str):
            raise OidcAuthenticationError("The token response does not contain an ID token")
        return tokens

    def decode_token(
        self, token: str, *, audience: str, issuer: str | Sequence[str], required_claims: Sequence[str]
    ) -> dict[str, Any]:
        """
        Check the signature, audience, issuer and timestamps of a token and return its claims.

        The key is passed as a ``PyJWK`` so that the signature is verified with the algorithm bound to
        the key, never with another algorithm named in the token header.

        :param token: token issued by the identity provider
        :param audience: expected ``aud`` value
        :param issuer: expected ``iss`` value, or the accepted values
        :param required_claims: claims the token must hold
        """
        return jwt.decode(
            token,
            self._jwks_client.get_signing_key_from_jwt(token),
            algorithms=self.get_signing_algorithms(),
            audience=audience,
            issuer=issuer,
            leeway=self.leeway_seconds,
            options={"require": list(required_claims)},
        )

    def validate_id_token(self, id_token: str, *, nonce: str) -> dict[str, Any]:
        """
        Validate an ID token and return its claims.

        :param id_token: ID token returned by the token endpoint
        :param nonce: nonce sent in the authorization request
        """
        claims = self.decode_token(
            id_token,
            audience=self.client_id,
            issuer=self.metadata["issuer"],
            required_claims=["exp", "iat", "iss", "aud", "sub", "nonce"],
        )
        token_nonce = claims["nonce"]
        if not isinstance(token_nonce, str) or not secrets.compare_digest(
            token_nonce.encode(), nonce.encode()
        ):
            raise jwt.InvalidTokenError("The ID token nonce does not match the authorization request")
        return claims

    def get_claims(self, tokens: dict[str, Any], *, nonce: str) -> dict[str, Any]:
        """
        Validate the tokens of the token response and return the claims the user is built from.

        :param tokens: response of the token endpoint, as returned by :meth:`exchange_code`
        :param nonce: nonce sent in the authorization request
        """
        return self.validate_id_token(tokens["id_token"], nonce=nonce)

    @staticmethod
    def _get_oauth_error(response: requests.Response) -> tuple[str | None, str | None]:
        """
        Extract the OAuth 2.0 ``error`` and ``error_description`` from an error response.

        :meta private:
        """
        try:
            body = response.json()
        except ValueError:
            return None, None
        if not isinstance(body, dict):
            return None, None
        return body.get("error"), body.get("error_description")

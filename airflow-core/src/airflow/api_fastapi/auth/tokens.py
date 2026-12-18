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

import asyncio
import json
import os
import threading
import time
import uuid
from base64 import urlsafe_b64encode
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, overload

import attrs
import httpx2
import jwt
import structlog
from asgiref.sync import async_to_sync
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.serialization import load_pem_private_key

from airflow._shared.timezones import timezone
from airflow.models.revoked_token import RevokedToken

if TYPE_CHECKING:
    from jwt.algorithms import AllowedKeys, AllowedPrivateKeys

log = structlog.get_logger(logger_name=__name__)

__all__ = [
    "InvalidClaimError",
    "JWKS",
    "JWTGenerator",
    "JWTValidator",
    "generate_private_key",
    "get_sig_validation_args",
    "get_signing_args",
    "get_signing_key",
    "key_to_pem",
    "key_to_jwk_dict",
]


class InvalidClaimError(ValueError):
    """Raised when a claim in the JWT is invalid."""

    def __init__(self, claim: str):
        super().__init__(f"Invalid claim: {claim}")


def key_to_jwk_dict(key: AllowedKeys, kid: str | None = None):
    """Convert a public or private key into a valid JWKS dict."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
    from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey, RSAPublicKey
    from jwt.algorithms import OKPAlgorithm, RSAAlgorithm

    if isinstance(key, (RSAPrivateKey, Ed25519PrivateKey)):
        key = key.public_key()

    if isinstance(key, RSAPublicKey):
        jwk_dict = RSAAlgorithm(RSAAlgorithm.SHA256).to_jwk(key, as_dict=True)

    elif isinstance(key, Ed25519PublicKey):
        jwk_dict = OKPAlgorithm().to_jwk(key, as_dict=True)
    else:
        raise ValueError(f"Unknown key object {type(key)}")

    if not kid:
        kid = thumbprint(jwk_dict)

    jwk_dict["kid"] = kid

    return jwk_dict


def _guess_best_algorithm(key: AllowedPrivateKeys):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey

    if isinstance(key, RSAPrivateKey):
        return "RS256"
    if isinstance(key, Ed25519PrivateKey):
        return "EdDSA"
    raise ValueError(f"Unknown key object {type(key)}")


def _validate_known_algorithm(instance: Any, attribute: attrs.Attribute, value: str | None) -> None:
    if value is None:
        return
    if value.lower() == "none":
        raise ValueError("JWKS default algorithm must not be 'none'")
    try:
        jwt.get_algorithm_by_name(value)
    except NotImplementedError:
        raise ValueError(f"Unknown JWKS default algorithm {value!r}") from None


@attrs.define(repr=False)
class JWKS:
    """
    A class to fetch and sync a set of JSON Web Keys.

    The keyset, from a local file or a remote URL, is reloaded every ``refresh_interval_secs``. A token
    signed with a key the keyset does not hold triggers an immediate reload, so a signing-key rotation
    at the issuer is picked up without a restart. Reloads happen at most once per
    ``refresh_retry_interval_secs``, so tokens with made-up key IDs cannot flood the issuer. A reload
    that fails or yields no usable keys keeps the keyset loaded before.

    ``default_algorithm`` is set on keys published without an ``alg``; PyJWT would otherwise assume a
    key-type default (RS256 for RSA keys) and reject tokens signed with another algorithm.
    """

    url: str
    fetched_at: float = 0
    last_fetch_attempt_at: float = 0

    client: httpx2.AsyncClient = attrs.field(factory=httpx2.AsyncClient)

    _jwks: jwt.PyJWKSet | None = None
    refresh_jwks: bool = True
    refresh_interval_secs: int = 3600
    refresh_retry_interval_secs: int = 10
    default_algorithm: str | None = attrs.field(default=None, validator=_validate_known_algorithm)
    _load_guard: threading.Lock = attrs.field(factory=threading.Lock, init=False)
    _load_in_flight: Future[bool] | None = attrs.field(default=None, init=False)
    _load_task: asyncio.Task[None] | None = attrs.field(default=None, init=False)

    def __repr__(self) -> str:
        return f"JWKS(url={self.url}, fetched_at={self.fetched_at})"

    @classmethod
    def from_private_key(cls, *keys: AllowedPrivateKeys | tuple[AllowedPrivateKeys, str]):
        obj = cls(url=os.devnull, refresh_jwks=False)
        keyset = [
            # Each `key` is either the key directly or `(key, "my-kid")`
            key_to_jwk_dict(*key) if isinstance(key, tuple) else key_to_jwk_dict(key)
            for key in keys
        ]
        obj._jwks = jwt.PyJWKSet(keyset)
        return obj

    async def fetch_jwks(self) -> None:
        await self._load_if_needed(self._should_fetch_jwks)

    async def _load_if_needed(self, needs_load: Callable[[], bool]) -> None:
        """
        Join the load in flight, or start one if ``needs_load`` holds.

        A single load is shared by every event loop and thread, since ``validated_claims()`` runs
        ``avalidated_claims()`` through ``async_to_sync`` on loops other than the API server's. The load
        runs as its own task, so cancelling the request that started it does not cut it short. A load
        cut short anyway, because its event loop shut down, is retried by the requests waiting on it.
        """
        load, started_here = self._join_or_start_load(needs_load)

        if load is None:
            return

        if not started_here:
            if not await asyncio.wrap_future(load):
                await self._load_if_needed(needs_load)
            return

        loading = asyncio.create_task(self._load_jwks())
        # The event loop keeps only a weak reference to a task; this keeps the load alive.
        self._load_task = loading
        loading.add_done_callback(lambda _: self._finish_load(load, completed=not loading.cancelled()))
        await asyncio.shield(loading)

    def _join_or_start_load(self, needs_load: Callable[[], bool]) -> tuple[Future[bool] | None, bool]:
        with self._load_guard:
            if self._load_in_flight is not None:
                return self._load_in_flight, False
            if not needs_load():
                return None, False
            load: Future[bool] = Future()
            # A running future cannot be cancelled, so a cancelled waiter cannot cancel the load for others.
            load.set_running_or_notify_cancel()
            self._load_in_flight = load
            return load, True

    def _finish_load(self, load: Future[bool], completed: bool) -> None:
        with self._load_guard:
            self._load_in_flight = None
            self._load_task = None
        load.set_result(completed)

    async def _load_jwks(self) -> None:
        data = await self._read_jwks()

        self.last_fetch_attempt_at = int(time.monotonic())

        if not data:
            return

        keyset = self._parse_jwks(data)

        if keyset is None:
            return

        self._jwks = keyset
        self.fetched_at = int(time.monotonic())
        log.debug("Fetched JWKS", url=self.url, keys=len(keyset.keys))

    async def _read_jwks(self) -> dict[str, Any] | None:
        if self._is_remote():
            return await self._fetch_remote_jwks()
        return self._fetch_local_jwks()

    def _is_remote(self) -> bool:
        return self.url.startswith("http")

    async def _fetch_remote_jwks(self) -> dict[str, Any] | None:
        try:
            log.debug(
                "Fetching JWKS",
                url=self.url,
                last_fetched_secs_ago=int(time.monotonic() - self.fetched_at) if self.fetched_at else None,
            )
            response = await self.client.get(self.url)
            response.raise_for_status()
            await response.aread()
            await response.aclose()
            return response.json()
        except Exception:
            log.exception("Failed to fetch remote JWKS", url=self.url)
            return None

    def _fetch_local_jwks(self) -> dict[str, Any] | None:
        try:
            with open(self.url) as jwks_file:
                return json.load(jwks_file)
        except Exception:
            log.exception("Failed to read local JWKS", url=self.url)
            return None

    def _parse_jwks(self, data: Any) -> jwt.PyJWKSet | None:
        if not isinstance(data, dict):
            log.error("JWKS is not a JSON object, keeping the current keyset", url=self.url)
            return None
        try:
            return jwt.PyJWKSet.from_dict(self._with_default_algorithm(data))
        except jwt.PyJWKSetError:
            log.exception("JWKS holds no usable keys, keeping the current keyset", url=self.url)
            return None

    def _with_default_algorithm(self, data: dict[str, Any]) -> dict[str, Any]:
        if not self.default_algorithm:
            return data
        keys = [self._with_algorithm(key, self.default_algorithm) for key in data.get("keys", [])]
        return {**data, "keys": keys}

    @staticmethod
    def _with_algorithm(key: Any, algorithm: str) -> Any:
        if not isinstance(key, dict) or key.get("alg"):
            return key
        return {**key, "alg": algorithm}

    def _should_fetch_jwks(self) -> bool:
        """
        Check if we need to fetch the JWKS based on the last fetch time and the refresh interval.

        The JWKS, local or remote, is fetched when it is not loaded yet. Once loaded, it is fetched again
        when refreshing is enabled, the last successful fetch was more than ``refresh_interval_secs`` ago
        and the last attempt more than ``refresh_retry_interval_secs`` ago.
        """
        if not self._jwks:
            return True
        if not self.refresh_jwks:
            return False
        return self._refresh_interval_elapsed() and self._retry_interval_elapsed()

    def _refresh_interval_elapsed(self) -> bool:
        return time.monotonic() - self.fetched_at > self.refresh_interval_secs

    def _retry_interval_elapsed(self) -> bool:
        return time.monotonic() - self.last_fetch_attempt_at > self.refresh_retry_interval_secs

    def _find_key(self, kid: str) -> jwt.PyJWK | None:
        if not self._jwks:
            return None
        try:
            return self._jwks[kid]
        except KeyError:
            return None

    async def _reload_for_unknown_kid(self, kid: str) -> None:
        if not self.refresh_jwks:
            return
        log.debug("Key ID not in JWKS, reloading if the retry interval has elapsed", kid=kid, url=self.url)
        await self._load_if_needed(self._retry_interval_elapsed)

    async def get_key(self, kid: str) -> jwt.PyJWK:
        """Fetch the JWKS and find the matching key for the token, reloading it for an unknown key ID."""
        await self.fetch_jwks()

        key = self._find_key(kid)

        if key is None:
            await self._reload_for_unknown_kid(kid)
            key = self._find_key(kid)

        if key is None:
            raise KeyError(f"Key ID {kid} not found in keyset")

        return key

    def status(self):
        # https://svcs.hynek.me/en/stable/core-concepts.html#health-checks
        if not self._should_fetch_jwks():
            # Up-to-date, we are healthy
            return

        if self.fetched_at == 0:
            raise RuntimeError("JWKS never fetched")

        last_successful_fetch = time.monotonic() - self.fetched_at
        if last_successful_fetch > 3 * self.refresh_interval_secs:
            raise RuntimeError(f"JWKS last fetched {last_successful_fetch}s ago")


def _conf_factory(section, key, **kwargs):
    def factory() -> str:
        from airflow.configuration import conf

        return conf.get(section, key, **kwargs, suppress_warnings=True)

    return factory


@overload
def _conf_list_factory(section, key, first_only: Literal[True], **kwargs) -> Callable[[], str]: ...


@overload
def _conf_list_factory(
    section, key, first_only: Literal[False] = False, **kwargs
) -> Callable[[], list[str]]: ...


def _conf_list_factory(section, key, first_only: bool = False, **kwargs):
    def factory() -> list[str] | str | None:
        from airflow.configuration import conf

        val = conf.getlist(section, key, **kwargs, suppress_warnings=True)

        if first_only:
            return val[0] if val else None
        return val or []

    return factory


def _to_list(val: str | list[str]) -> list[str]:
    if isinstance(val, str):
        val = [val]
    return val


@attrs.define(kw_only=True)
class JWTValidator:
    """
    Validate the claims and validitory of a JWT.

    This will either validate the JWT is signed with the symmetric key if ``secret_key`` is passed, or else
    that it is signed by one of the public keys in the keyset in ``jwks`` attribute.
    """

    jwks: JWKS | None = None
    secret_key: str | None = attrs.field(repr=False, default=None, converter=lambda v: None if v == "" else v)
    issuer: str | list[str] | None = attrs.field(
        factory=_conf_list_factory("api_auth", "jwt_issuer", fallback=None),
        # Ensure we have None, instead of an empty list, else pyjwt will fail to validate it
        converter=lambda v: None if v == [] else v,
    )
    # By default, we just validate these
    required_claims: frozenset[str] = frozenset({"exp", "iat", "nbf"})
    # ``None`` is passed straight to ``jwt.decode`` and accepts only tokens without an ``aud`` claim.
    audience: str | Sequence[str] | None
    algorithm: list[str] = attrs.field(
        factory=_conf_list_factory("api_auth", "jwt_algorithm", fallback="GUESS"), converter=_to_list
    )

    leeway: float = attrs.field(factory=_conf_factory("api_auth", "jwt_leeway"), converter=int)

    def __attrs_post_init__(self):
        if not (self.jwks is None) ^ (self.secret_key is None):
            raise ValueError("Exactly one of private_key and secret_key must be specified")

        if self.algorithm == ["GUESS"]:
            if not self.jwks:
                self.algorithm = ["HS512"]

    def _get_kid_from_header(self, unvalidated: str) -> str:
        header = jwt.get_unverified_header(unvalidated)
        if "kid" not in header:
            raise jwt.InvalidTokenError("Missing 'kid' in token header")
        return header["kid"]

    async def _get_validation_key(self, unvalidated: str) -> str | jwt.PyJWK:
        if self.secret_key:
            return self.secret_key

        if TYPE_CHECKING:
            assert self.jwks is not None

        kid = self._get_kid_from_header(unvalidated)
        return await self.jwks.get_key(kid)

    def validated_claims(
        self, unvalidated: str, required_claims: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        return async_to_sync(self.avalidated_claims)(unvalidated, required_claims)

    async def avalidated_claims(
        self, unvalidated: str, required_claims: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Decode the JWT token, returning the validated claims or raising an exception."""
        try:
            key = await self._get_validation_key(unvalidated)
        except KeyError:
            raise jwt.InvalidTokenError("Kid did not match any validation keys")
        algorithms = self.algorithm
        validation_key: str | jwt.PyJWK | Any = key
        if algorithms == ["GUESS"] and isinstance(key, jwt.PyJWK):
            if not key.algorithm_name:
                raise jwt.InvalidTokenError("Missing algorithm in JWK")
            algorithms = [key.algorithm_name]
            validation_key = key.key

        claims = jwt.decode(
            unvalidated,
            validation_key,
            audience=self.audience,
            issuer=self.issuer,
            options={"require": list(self.required_claims)},
            algorithms=algorithms,
            leeway=self.leeway,
        )

        # Validate additional claims if provided
        if required_claims:
            for claim, expected_value in required_claims.items():
                if expected_value["essential"] and (
                    claim not in claims or claims[claim] != expected_value["value"]
                ):
                    raise InvalidClaimError(claim)

        return claims

    def revoke_token(self, token: str) -> None:
        """
        Validate the token, extract jti and exp, and revoke it in the database.

        A token that does not validate is not revoked: it is already unusable, so this is logged as a
        warning. A valid token whose revocation cannot be recorded is still usable until it expires,
        so that failure is logged as an error rather than being reported the same way.
        """
        try:
            claims = self.validated_claims(token)
        except Exception:
            log.warning("Not revoking a token that does not validate", exc_info=True)
            return
        if not ((jti := claims.get("jti")) and (exp := claims.get("exp"))):
            log.warning("Not revoking a token that carries no jti or exp claim")
            return
        try:
            RevokedToken.revoke(jti, datetime.fromtimestamp(exp, tz=timezone.utc))
        except Exception:
            log.exception(
                "Failed to record the revocation of token %s; it remains valid until it expires", jti
            )

    def status(self):
        if self.jwks:
            self.jwks.status()


def _pem_to_key(pem_data: str | bytes | AllowedPrivateKeys) -> AllowedPrivateKeys:
    if isinstance(pem_data, str):
        pem_data = pem_data.encode()
    elif not isinstance(pem_data, bytes):
        # Assume it's already a key object
        return pem_data

    return load_pem_private_key(pem_data, password=None)  # type: ignore[return-value]


def _load_key_from_configured_file() -> AllowedPrivateKeys | None:
    from airflow.configuration import conf

    path = conf.get("api_auth", "jwt_private_key_path", fallback=None)
    if not path:
        return None

    with open(path, mode="rb") as fh:
        return _pem_to_key(fh.read())


def _generate_kid(gen) -> str:
    # Always check config first — both symmetric and asymmetric keys can have a configured kid
    if kid := _conf_factory("api_auth", "jwt_kid", fallback=None)():
        return kid

    if not gen._private_key:
        return "not-used"

    # Generate it from the thumbprint of the private key
    info = key_to_jwk_dict(gen._private_key)
    return info["kid"]


@attrs.define(repr=False, kw_only=True)
class JWTGenerator:
    """Generate JWT tokens."""

    _private_key: AllowedPrivateKeys | None = attrs.field(
        repr=False, alias="private_key", converter=_pem_to_key, factory=_load_key_from_configured_file
    )
    """
    Private key to sign generated tokens.

    Should be either a private key object from the cryptography module, or a PEM-encoded byte string
    """
    _secret_key: str | None = attrs.field(
        repr=False,
        alias="secret_key",
        default=None,
        converter=lambda v: None if v == "" else v,
    )
    """A pre-shared secret key to sign tokens with symmetric encryption"""

    kid: str = attrs.field(default=attrs.Factory(_generate_kid, takes_self=True))
    valid_for: float
    audience: str
    issuer: str | list[str] | None = attrs.field(
        factory=_conf_list_factory("api_auth", "jwt_issuer", first_only=True, fallback=None)
    )
    algorithm: str = attrs.field(
        factory=_conf_list_factory("api_auth", "jwt_algorithm", first_only=True, fallback="GUESS")
    )

    def __attrs_post_init__(self):
        if not (self._private_key is None) ^ (self._secret_key is None):
            raise ValueError("Exactly one of private_key and secret_key must be specified")

        if self.algorithm == "GUESS":
            if self._private_key:
                self.algorithm = _guess_best_algorithm(self._private_key)
            else:
                self.algorithm = "HS512"

    @property
    def signing_arg(self) -> AllowedPrivateKeys | str:
        if callable(self._private_key):
            return self._private_key()
        if self._private_key:
            return self._private_key
        if TYPE_CHECKING:
            # Already handled at in post_init
            assert self._secret_key
        return self._secret_key

    def generate(
        self,
        extras: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        valid_for: float | None = None,
    ) -> str:
        """Generate a signed JWT for the subject."""
        now = int(datetime.now(tz=timezone.utc).timestamp())
        effective_valid_for = valid_for if valid_for is not None else self.valid_for
        claims = {
            "jti": uuid.uuid4().hex,
            "iss": self.issuer,
            "aud": self.audience,
            "nbf": now,
            "exp": int(now + effective_valid_for),
            "iat": now,
        }

        # Remove iss and aud claims if they are falsy (None, [], "", etc.)
        # Per RFC 7519, these are optional claims and should be omitted entirely
        # rather than set to empty/invalid values: https://datatracker.ietf.org/doc/html/rfc7519#section-4.1.1
        if not claims["iss"]:
            del claims["iss"]
        if not claims["aud"]:
            del claims["aud"]

        if extras is not None:
            claims = extras | claims
        headers = {"alg": self.algorithm, **(headers or {})}
        headers["kid"] = self.kid
        return jwt.encode(claims, self.signing_arg, algorithm=self.algorithm, headers=headers)


def generate_private_key(key_type: str = "RSA", key_size: int = 2048):
    """
    Generate a valid private key for testing.

    Args:
        key_type (str): Type of key to generate. Can be "RSA" or "Ed25516". Defaults to "RSA".
        key_size (int): Size of the key in bits. Only applicable for RSA keys. Defaults to 2048.

    Returns:
        tuple: A tuple containing the private key in PEM format and the corresponding public key in PEM format.
    """
    from cryptography.hazmat.primitives.asymmetric import ed25519, rsa

    if key_type == "RSA":
        # Generate an RSA private key

        return rsa.generate_private_key(public_exponent=65537, key_size=key_size, backend=default_backend())
    if key_type == "Ed25519":
        return ed25519.Ed25519PrivateKey.generate()
    raise ValueError(f"unsupported key type: {key_type}")


def key_to_pem(key: AllowedPrivateKeys) -> bytes:
    from cryptography.hazmat.primitives import serialization

    # Serialize the private key in PEM format
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def thumbprint(jwk: dict[str, Any], hashalg=hashes.SHA256()) -> str:
    """
    Return the key thumbprint as specified by RFC 7638.

    :param hashalg: A hash function (defaults to SHA256)

    :return: A base64url encoded digest of the key
    """
    digest = hashes.Hash(hashalg, backend=default_backend())
    jsonstr = json.dumps(jwk, separators=(",", ":"), sort_keys=True)
    digest.update(jsonstr.encode("utf8"))
    return base64url_encode(digest.finalize())


def base64url_encode(payload):
    if not isinstance(payload, bytes):
        payload = payload.encode("utf-8")
    encode = urlsafe_b64encode(payload)
    return encode.decode("utf-8").rstrip("=")


def get_signing_key(section: str, key: str, make_secret_key_if_needed: bool = True) -> str:
    """
    Get a signing shared key from the config.

    If the config option is empty this will generate a random one and warn about the lack of it.
    """
    from airflow.configuration import _generate_secret_key, conf

    sentinel = object()
    secret_key = conf.get(section, key, fallback=sentinel)

    if not secret_key or secret_key is sentinel:
        if make_secret_key_if_needed:
            log.warning(
                "`%s/%s` was empty, using a generated one for now. Please set this in your config",
                section,
                key,
            )
            secret_key = _generate_secret_key()
            # Set it back so any other callers get the same value for the duration of this process
            conf.set(section, key, secret_key)
        else:
            raise ValueError(f"The value {section}/{key} must be set!")

    # Mypy can't grock the `if not secret_key`
    return secret_key


def get_signing_args(make_secret_key_if_needed: bool = True) -> dict[str, Any]:
    """
    Return the args to splat into JWTGenerator for private or secret key.

    Will use ``get_signing_key`` to generate a key if nothing else suitable is found.
    """
    # Try private key first
    priv = _load_key_from_configured_file()

    if priv is not None:
        return {"private_key": priv}

    # Don't call this unless we have to as it might issue a warning
    return {"secret_key": get_signing_key("api_auth", "jwt_secret", make_secret_key_if_needed)}


def get_sig_validation_args(make_secret_key_if_needed: bool = True) -> dict[str, Any]:
    from airflow.configuration import conf

    sentinel = object()

    # Try JWKS url first
    url = conf.get("api_auth", "trusted_jwks_url", fallback=sentinel)

    if url and url is not sentinel:
        jwks = JWKS(
            url=url,
            refresh_interval_secs=conf.getint("api_auth", "trusted_jwks_refresh_interval"),
            refresh_retry_interval_secs=conf.getint("api_auth", "trusted_jwks_refresh_retry_interval"),
            default_algorithm=conf.get("api_auth", "trusted_jwks_default_algorithm", fallback=None) or None,
        )
        return {"jwks": jwks}

    key = _load_key_from_configured_file()

    if key is not None:
        jwks = JWKS.from_private_key(key)
        return {
            "jwks": jwks,
            "algorithm": conf.get("api_auth", "jwt_algorithm", fallback=None) or _guess_best_algorithm(key),
        }

    return {"secret_key": get_signing_key("api_auth", "jwt_secret", make_secret_key_if_needed)}

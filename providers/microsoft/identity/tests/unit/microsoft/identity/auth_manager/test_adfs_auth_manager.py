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

from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import jwt
import pytest
import requests
import time_machine
from jwt import PyJWKClient

from airflow.providers.microsoft.identity.auth_manager.adfs_auth_manager import (
    AdfsAuthManager,
    AdfsOidcClient,
)
from airflow.providers.microsoft.identity.get_provider_info import get_provider_info
from airflow.providers.standard.auth_manager.oidc import constants
from airflow.providers.standard.auth_manager.oidc.constants import (
    CONF_ISSUER_KEY,
    CONF_SCOPE_KEY,
    CONF_USERNAME_CLAIMS_KEY,
)
from airflow.providers.standard.auth_manager.oidc.roles import OidcAuthManagerRole

from tests_common.test_utils.config import conf_vars, env_vars
from unit.microsoft.identity.auth_manager.adfs_fixtures import (
    ACCESS_TOKEN_ISSUER,
    ADFS_AUTH_MANAGER_CONF,
    ADFS_SECTION,
    CLIENT_ID,
    ISSUER,
    METADATA,
    NONCE,
    NOW,
    RESOURCE,
)

CONF_KEYS = sorted(
    value for name, value in vars(constants).items() if name.startswith("CONF_") and name.endswith("_KEY")
)
ADFS_AUTH_MANAGER_PATH = "airflow.providers.microsoft.identity.auth_manager.adfs_auth_manager.AdfsAuthManager"


def _build_client(*, metadata=None, **kwargs) -> AdfsOidcClient:
    params = {
        "issuer": ISSUER,
        "client_id": CLIENT_ID,
        "client_secret": None,
        "scope": "openid profile email allatclaims",
        "resource": None,
        "access_token_issuers": [],
        "leeway_seconds": 30,
        "ca_bundle_path": None,
        "request_timeout_seconds": 10,
        "jwks_cache_ttl_seconds": 300,
        **kwargs,
    }
    client = AdfsOidcClient(**params)
    client.http_session = Mock(spec=requests.Session)
    response = Mock(spec=requests.Response, status_code=200, ok=True)
    response.json.return_value = METADATA if metadata is None else metadata
    client.http_session.get.return_value = response
    return client


@pytest.fixture
def client_with_resource():
    return _build_client(resource=RESOURCE)


@pytest.fixture
def mock_fetch_jwks(jwks):
    with patch.object(PyJWKClient, "fetch_data", autospec=True, return_value=jwks) as mock_fetch:
        yield mock_fetch


@pytest.fixture
def frozen_time():
    with time_machine.travel(NOW, tick=False):
        yield


class TestAdfsOidcClient:
    def test_signing_algorithm_is_pinned_to_rs256(self):
        client = _build_client(metadata={**METADATA, "id_token_signing_alg_values_supported": ["ES256"]})

        assert client.get_signing_algorithms() == ["RS256"]

    @pytest.mark.parametrize(("resource", "expected"), [(None, {}), (RESOURCE, {"resource": RESOURCE})])
    def test_extra_params(self, resource, expected):
        client = _build_client(resource=resource)

        assert client.get_extra_authorization_params() == expected
        assert client.get_extra_token_params() == expected

    def test_authorization_url_carries_resource(self, client_with_resource):
        url = client_with_resource.build_authorization_url(
            redirect_uri="https://redirect", state="state", nonce="nonce", code_challenge="challenge"
        )

        assert parse_qs(urlsplit(url).query)["resource"] == [RESOURCE]

    def test_token_request_carries_resource(self, client_with_resource):
        response = Mock(spec=requests.Response, status_code=200, ok=True)
        response.json.return_value = {"id_token": "id.token.value"}
        client_with_resource.http_session.post.return_value = response

        client_with_resource.exchange_code(code="code", redirect_uri="https://redirect", code_verifier="v")

        assert client_with_resource.http_session.post.call_args.kwargs["data"]["resource"] == RESOURCE


@pytest.mark.usefixtures("mock_fetch_jwks", "frozen_time")
class TestGetClaims:
    def test_id_token_only_without_resource(self, make_token, id_token_claims):
        client = _build_client()
        tokens = {"id_token": make_token(id_token_claims), "access_token": "not.a.token"}

        assert client.get_claims(tokens, nonce=NONCE) == id_token_claims

    def test_access_token_claims_are_added_with_resource(
        self, client_with_resource, make_token, id_token_claims, access_token_claims
    ):
        tokens = {"id_token": make_token(id_token_claims), "access_token": make_token(access_token_claims)}

        claims = client_with_resource.get_claims(tokens, nonce=NONCE)

        assert claims["role"] == "Airflow Operators"
        assert claims["upn"] == "jdoe@example.com"

    def test_id_token_claims_take_precedence(
        self, client_with_resource, make_token, id_token_claims, access_token_claims
    ):
        access_token_claims.update(upn="other@example.com", unique_name="OTHER\\other")
        tokens = {"id_token": make_token(id_token_claims), "access_token": make_token(access_token_claims)}

        claims = client_with_resource.get_claims(tokens, nonce=NONCE)

        assert (claims["upn"], claims["unique_name"]) == ("jdoe@example.com", "EXAMPLE\\jdoe")
        assert (claims["iss"], claims["aud"]) == (ISSUER, CLIENT_ID)

    @pytest.mark.parametrize("access_token", [None, "not.a.token", "wrong-audience"])
    def test_invalid_access_token_is_rejected(
        self, client_with_resource, make_token, id_token_claims, access_token_claims, access_token
    ):
        tokens = {"id_token": make_token(id_token_claims)}
        if access_token == "wrong-audience":
            tokens["access_token"] = make_token({**access_token_claims, "aud": "urn:another-api"})
        elif access_token:
            tokens["access_token"] = access_token

        with pytest.raises(jwt.PyJWTError):
            client_with_resource.get_claims(tokens, nonce=NONCE)


@pytest.mark.usefixtures("mock_fetch_jwks", "frozen_time")
class TestValidateAccessToken:
    def test_token_without_sub_from_services_trust_issuer(
        self, client_with_resource, make_token, access_token_claims
    ):
        claims = client_with_resource.validate_access_token(make_token(access_token_claims))

        assert claims == access_token_claims

    def test_token_with_oidc_issuer(self, client_with_resource, make_token, access_token_claims):
        access_token_claims["iss"] = ISSUER

        assert client_with_resource.validate_access_token(make_token(access_token_claims))["iss"] == ISSUER

    def test_wrong_audience_is_rejected(self, client_with_resource, make_token, access_token_claims):
        access_token_claims["aud"] = "urn:another-api"

        with pytest.raises(jwt.InvalidAudienceError):
            client_with_resource.validate_access_token(make_token(access_token_claims))

    def test_configured_issuers_replace_discovered_issuers(self, make_token, access_token_claims):
        client = _build_client(resource=RESOURCE, access_token_issuers=["https://sts.example.com/trust"])

        with pytest.raises(jwt.InvalidIssuerError):
            client.validate_access_token(make_token(access_token_claims))
        access_token_claims["iss"] = "https://sts.example.com/trust"
        assert (
            client.validate_access_token(make_token(access_token_claims))["iss"] == access_token_claims["iss"]
        )

    def test_discovery_without_access_token_issuer(self, make_token, access_token_claims):
        client = _build_client(
            resource=RESOURCE,
            metadata={key: value for key, value in METADATA.items() if key != "access_token_issuer"},
        )

        with pytest.raises(jwt.InvalidIssuerError):
            client.validate_access_token(make_token(access_token_claims))

    def test_requires_resource(self, make_token, access_token_claims):
        with pytest.raises(ValueError, match="resource"):
            _build_client().validate_access_token(make_token(access_token_claims))

    def test_access_token_issuer(self, client_with_resource):
        assert client_with_resource.get_access_token_issuers() == [ISSUER, ACCESS_TOKEN_ISSUER]


class TestAdfsAuthManager:
    def test_defaults(self, adfs_auth_manager):
        assert adfs_auth_manager.conf_section == ADFS_SECTION
        assert (adfs_auth_manager.auth_request_cookie_name, adfs_auth_manager.id_token_cookie_name) == (
            "_adfs_auth_request",
            "_adfs_id_token",
        )

    def test_get_oidc_client(self, adfs_auth_manager):
        client = adfs_auth_manager.get_oidc_client()

        assert isinstance(client, AdfsOidcClient)
        assert client.issuer == ISSUER
        assert client.scope == "openid profile email allatclaims"
        assert client.resource is None
        assert client.access_token_issuers == []

    @conf_vars(
        {
            (ADFS_SECTION, CONF_SCOPE_KEY): "openid allatclaims",
            (ADFS_SECTION, "resource"): "urn:airflow",
            (ADFS_SECTION, "access_token_issuers"): " https://a/trust , https://b/trust ",
        }
    )
    def test_get_oidc_client_options(self, adfs_auth_manager):
        client = adfs_auth_manager.get_oidc_client()

        assert client.scope == "openid allatclaims"
        assert client.resource == "urn:airflow"
        assert client.access_token_issuers == ["https://a/trust", "https://b/trust"]

    @conf_vars({(ADFS_SECTION, CONF_SCOPE_KEY): ""})
    def test_get_oidc_client_empty_scope(self, adfs_auth_manager):
        assert adfs_auth_manager.get_oidc_client().scope == "openid profile email allatclaims"

    @pytest.mark.parametrize(
        "claims",
        [
            {"upn": "jdoe@example.com", "role": "Airflow Admins"},
            {"unique_name": "jdoe@example.com", "groups": ["Airflow Admins"]},
            {
                "sub": "jdoe@example.com",
                "http://schemas.microsoft.com/ws/2008/06/identity/claims/role": "Airflow Admins",
            },
        ],
    )
    def test_default_claims(self, adfs_auth_manager, claims):
        user = adfs_auth_manager.get_user_from_claims(claims)

        assert (user.get_id(), user.role) == ("jdoe@example.com", OidcAuthManagerRole.ADMIN)

    @pytest.mark.parametrize(
        ("strip", "expected"), [(None, "EXAMPLE\\JDOE"), ("False", "EXAMPLE\\JDOE"), ("True", "JDOE")]
    )
    def test_strip_domain_prefix(self, adfs_auth_manager, strip, expected):
        claims = {"upn": "jdoe@example.com", "unique_name": "EXAMPLE\\JDOE", "role": "Airflow Users"}
        with conf_vars(
            {
                (ADFS_SECTION, CONF_USERNAME_CLAIMS_KEY): "unique_name",
                (ADFS_SECTION, "strip_domain_prefix"): strip,
            }
        ):
            assert adfs_auth_manager.get_user_from_claims(claims).get_id() == expected

    @pytest.mark.parametrize(
        ("options", "expected"),
        [
            pytest.param({}, True, id="default"),
            pytest.param({"logout_from_idp": "False"}, False, id="logout_from_idp"),
            pytest.param({"logout_from_idp": "True"}, True, id="enabled"),
        ],
    )
    def test_is_logout_from_idp_enabled(self, adfs_auth_manager, options, expected):
        with conf_vars({(ADFS_SECTION, key): value for key, value in options.items()}):
            assert adfs_auth_manager.is_logout_from_idp_enabled() is expected

    def test_logout_from_idp_from_environment(self, adfs_auth_manager):
        with env_vars({"AIRFLOW__ADFS_AUTH_MANAGER__LOGOUT_FROM_IDP": "False"}):
            assert adfs_auth_manager.is_logout_from_idp_enabled() is False

    def test_options_from_environment(self):
        env = {
            f"AIRFLOW__{section.upper()}__{key.upper()}": value
            for (section, key), value in ADFS_AUTH_MANAGER_CONF.items()
        }
        with env_vars({**env, "AIRFLOW__ADFS_AUTH_MANAGER__ISSUER": "https://adfs.example.org/adfs"}):
            auth_manager = AdfsAuthManager()
            auth_manager.init()

            assert auth_manager.get_oidc_client().issuer == "https://adfs.example.org/adfs"

    @conf_vars({(ADFS_SECTION, CONF_ISSUER_KEY): None})
    def test_does_not_read_oidc_section(self, adfs_auth_manager):
        with conf_vars({("oidc_auth_manager", CONF_ISSUER_KEY): ISSUER}):
            with pytest.raises(ValueError, match=r"\[adfs_auth_manager\] issuer must be set"):
                adfs_auth_manager.init()

    def test_init_reads_own_section(self):
        with conf_vars({**ADFS_AUTH_MANAGER_CONF, (ADFS_SECTION, CONF_ISSUER_KEY): "http://idp.example.com"}):
            with pytest.raises(ValueError, match=r"\[adfs_auth_manager\] issuer must be an https URL"):
                AdfsAuthManager().init()

    @pytest.mark.parametrize("key", CONF_KEYS)
    def test_generic_option_is_declared(self, key):
        assert key in get_provider_info()["config"][ADFS_SECTION]["options"]

    def test_provider_info(self):
        provider_info = get_provider_info()

        assert provider_info["auth-managers"] == [ADFS_AUTH_MANAGER_PATH]
        assert set(provider_info["config"]) == {"adfs_auth_manager"}
        assert "logout_from_idp" in provider_info["config"]["adfs_auth_manager"]["options"]

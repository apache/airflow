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
import dataclasses
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from unittest.mock import Mock, create_autospec, patch

import pytest
import requests
from jwt import InvalidTokenError
from keycloak import KeycloakOpenID, KeycloakPostError

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX
from airflow.api_fastapi.auth.managers.models.resource_details import (
    AccessView,
    AssetAliasDetails,
    AssetDetails,
    BackfillDetails,
    ConfigurationDetails,
    ConnectionDetails,
    DagAccessEntity,
    DagDetails,
    PoolDetails,
    VariableDetails,
)
from airflow.api_fastapi.auth.tokens import JWTValidator

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_1_7_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)

if AIRFLOW_V_3_1_7_PLUS:
    from airflow.api_fastapi.auth.managers.exceptions import AuthManagerRefreshTokenExpiredException
else:
    AuthManagerRefreshTokenExpiredException = None  # type: ignore[assignment,misc]

if AIRFLOW_V_3_2_PLUS:
    from airflow.api_fastapi.auth.managers.models.resource_details import TeamDetails
else:
    TeamDetails = None  # type: ignore[assignment,misc]
from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.api_fastapi.common.types import MenuItem
from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.keycloak.auth_manager import cache as cache_module
from airflow.providers.keycloak.auth_manager.constants import (
    CONF_CLIENT_ID_KEY,
    CONF_CLIENT_SECRET_KEY,
    CONF_REALM_KEY,
    CONF_REQUESTS_POOL_SIZE_KEY,
    CONF_SECTION_NAME,
    CONF_SERVER_URL_KEY,
    CONF_TEAM_LEVEL_AUTHORIZATION_KEY,
)
from airflow.providers.keycloak.auth_manager.exceptions import (
    KeycloakAuthorizationRequestError,
    KeycloakUnexpectedResponseError,
)
from airflow.providers.keycloak.auth_manager.keycloak_auth_manager import (
    RESOURCE_ID_ATTRIBUTE_NAME,
    CliLoginMethods,
    KeycloakAuthManager,
)
from airflow.providers.keycloak.auth_manager.middleware import KeycloakJWTMiddleware
from airflow.providers.keycloak.auth_manager.user import KeycloakAuthManagerUser

from unit.keycloak.utils import keycloak_token, token_with_payload


@pytest.fixture
def auth_manager():
    with conf_vars(
        {
            (CONF_SECTION_NAME, CONF_CLIENT_ID_KEY): "client_id",
            (CONF_SECTION_NAME, CONF_CLIENT_SECRET_KEY): "client_secret",
            (CONF_SECTION_NAME, CONF_REALM_KEY): "realm",
            (CONF_SECTION_NAME, CONF_SERVER_URL_KEY): "server_url",
        }
    ):
        yield KeycloakAuthManager()


@pytest.fixture
def auth_manager_multi_team():
    with conf_vars(
        {
            ("core", "multi_team"): "True",
            (CONF_SECTION_NAME, CONF_CLIENT_ID_KEY): "client_id",
            (CONF_SECTION_NAME, CONF_CLIENT_SECRET_KEY): "client_secret",
            (CONF_SECTION_NAME, CONF_REALM_KEY): "realm",
            (CONF_SECTION_NAME, CONF_SERVER_URL_KEY): "server_url",
        }
    ):
        yield KeycloakAuthManager()


@pytest.fixture
def user():
    user = Mock(spec=KeycloakAuthManagerUser)
    user.user_id = "user_id"
    user.get_id.return_value = "user_id"
    user.name = "name"
    user.get_name.return_value = "name"
    user.access_token = "access_token"
    user.refresh_token = "refresh_token"
    return user


@pytest.fixture(autouse=True)
def _clear_filter_cache():
    """Clear module-level single-flight cache between tests."""
    cache_module._cache.clear()
    cache_module._pending_requests.clear()
    yield
    cache_module._cache.clear()
    cache_module._pending_requests.clear()


class TestKeycloakAuthManager:
    @pytest.mark.parametrize(
        ("token_data", "exp"),
        [
            pytest.param(
                {
                    "user_id": "user_id",
                    "name": "name",
                },
                {
                    "user_id": "user_id",
                    "name": "name",
                    "access_token": "",
                    "refresh_token": None,
                },
                id="no-Keycloak-tokens",
            ),
            pytest.param(
                {
                    "user_id": "user_id",
                    "name": "name",
                    "access_token": "access_token",
                    "refresh_token": "refresh_token",
                },
                {
                    "user_id": "user_id",
                    "name": "name",
                    "access_token": "access_token",
                    "refresh_token": "refresh_token",
                },
                id="with-Keycloak-tokens",
            ),
        ],
    )
    def test_deserialize_user(self, auth_manager, token_data, exp):
        result = auth_manager.deserialize_user(token_data)
        assert result.user_id == exp["user_id"]
        assert result.name == exp["name"]
        assert result.access_token == exp["access_token"]
        assert result.refresh_token == exp["refresh_token"]

    def test_serialize_user(self, auth_manager):
        result = auth_manager.serialize_user(
            KeycloakAuthManagerUser(
                user_id="user_id", name="name", access_token="access_token", refresh_token="refresh_token"
            )
        )
        if AIRFLOW_V_3_3_PLUS:
            assert result == {"user_id": "user_id", "name": "name"}
        else:
            assert result == {
                "user_id": "user_id",
                "name": "name",
                "access_token": "access_token",
                "refresh_token": "refresh_token",
            }

    @pytest.mark.asyncio
    async def test_get_user_from_token(self, auth_manager):
        mock_token_validator = Mock(spec=JWTValidator)
        access_token = keycloak_token("user_id")
        serialised_user = (
            dict(user_id="user_id", name="name")
            if AIRFLOW_V_3_3_PLUS
            else dict(
                user_id="user_id", name="name", access_token=access_token, refresh_token="refresh_token"
            )
        )

        mock_token_validator.avalidated_claims.return_value = serialised_user
        with patch.object(
            auth_manager,
            "_get_token_validator",
            autospec=True,
            return_value=mock_token_validator,
        ):
            user = await auth_manager.get_user_from_token("token", should_return_user=True)
        mock_token_validator.avalidated_claims.assert_called_with("token")
        assert user.get_id() == "user_id"
        assert user.get_name() == "name"
        if AIRFLOW_V_3_3_PLUS:
            # Keycloak tokens are injected by KeycloakJWTMiddleware.refresh_user()
            assert user.access_token == ""
            assert user.refresh_token is None
        else:
            # Keycloak tokens are passed as arguments or JWT claims.
            assert user.access_token == access_token
            assert user.refresh_token == "refresh_token"

    @pytest.mark.asyncio
    async def test_api_token_authenticates_without_cookies(self, auth_manager):
        """A token from ``POST /auth/token`` must authorize an ``Authorization`` header request.

        Such a client sends no cookies, so ``get_user_from_token`` is called with the
        token alone and the user has to be reconstructible from its claims.
        """
        access_token = keycloak_token("user_id")
        user = KeycloakAuthManagerUser(
            user_id="user_id", name="name", access_token=access_token, refresh_token="refresh_token"
        )

        minted_claims: dict = {}

        class _CapturingSigner:
            def generate(self, claims):
                minted_claims.update(claims)
                return "token"

        with patch.object(auth_manager, "_get_token_signer", autospec=True, return_value=_CapturingSigner()):
            auth_manager.generate_api_jwt(user)

        mock_token_validator = Mock(spec=JWTValidator)
        mock_token_validator.avalidated_claims.return_value = minted_claims
        with patch.object(
            auth_manager, "_get_token_validator", autospec=True, return_value=mock_token_validator
        ):
            resolved = await auth_manager.get_user_from_token("token")

        assert resolved is not None
        assert resolved.get_id() == "user_id"
        assert resolved.access_token == access_token
        assert resolved.refresh_token == "refresh_token"

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Browser tokens omit the Keycloak JWTs")
    @pytest.mark.asyncio
    async def test_browser_token_without_cookies_is_not_authenticated(self, auth_manager, user):
        """A browser token carries no Keycloak JWTs, so it cannot stand in for the cookies."""
        browser_claims = auth_manager.serialize_user(user)
        assert "access_token" not in browser_claims

        mock_token_validator = Mock(spec=JWTValidator)
        mock_token_validator.avalidated_claims.return_value = browser_claims
        with patch.object(
            auth_manager, "_get_token_validator", return_value=mock_token_validator, autospec=True
        ):
            user = await auth_manager.get_user_from_token("token", should_return_user=False)
            assert user is None

    @pytest.mark.asyncio
    async def test_get_user_from_token_on_refresh_middleware(self, auth_manager):
        """When called from JWTRefreshMiddleware, KeycloakAuthManager.get_user_from_token() should return a None."""
        access_token, refresh_token = ("", None) if AIRFLOW_V_3_3_PLUS else ("access_token", "refresh_token")
        mock_user = KeycloakAuthManagerUser(
            user_id="user_id", name="name", access_token=access_token, refresh_token=refresh_token
        )
        mock_get_user_from_token = create_autospec(
            BaseAuthManager.get_user_from_token, return_value=mock_user
        )
        with (
            patch.object(
                BaseAuthManager,
                "get_user_from_token",
                mock_get_user_from_token,
            ),
        ):
            result = await auth_manager.get_user_from_token("token", should_return_user=False)
            if AIRFLOW_V_3_3_PLUS:
                # Should skip refresh in JWTRefreshMiddleware
                assert result is None
            else:
                # Keycloak JWTs should be included in JWT claims
                assert result == mock_user

    @pytest.mark.parametrize(
        "refresh_token",
        [
            pytest.param(keycloak_token("someone_else"), id="another-subject"),
            pytest.param("not-a-jwt", id="unparsable"),
        ],
    )
    def test_attach_keycloak_tokens_rejects_refresh_token_of_another_subject(self, refresh_token):
        """A refresh token that does not name the session's subject must not attach to it."""
        user = KeycloakAuthManagerUser(user_id="user_id", name="name", access_token="", refresh_token=None)

        with pytest.raises(InvalidTokenError, match="refresh token does not belong to this Airflow session"):
            KeycloakAuthManager._attach_keycloak_tokens(user, keycloak_token("user_id"), refresh_token)

        assert user.refresh_token is None

    @pytest.mark.asyncio
    async def test_get_user_from_token_rejects_another_subjects_token(self, auth_manager):
        """A Keycloak token naming a different subject must not attach to this session."""
        mock_get_user_from_token = create_autospec(
            BaseAuthManager.get_user_from_token,
            return_value=KeycloakAuthManagerUser(
                user_id="user_id", name="name", access_token="", refresh_token=None
            ),
        )
        with (
            patch.object(BaseAuthManager, "get_user_from_token", mock_get_user_from_token),
            pytest.raises(InvalidTokenError, match="does not belong to this Airflow session"),
        ):
            auth_manager._attach_keycloak_tokens(
                await auth_manager.get_user_from_token("token", should_return_user=True),
                keycloak_token("someone_else"),
                "refresh_token",
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "access_token",
        [
            pytest.param("not-a-jwt", id="no-payload-segment"),
            pytest.param(token_with_payload("not json"), id="payload-not-json"),
            pytest.param(token_with_payload("1"), id="payload-not-an-object"),
            pytest.param(token_with_payload('{"other": "user_id"}'), id="payload-without-sub"),
            pytest.param(token_with_payload('{"sub": null}'), id="payload-with-null-sub"),
        ],
    )
    async def test_get_user_from_token_rejects_unparsable_token(self, auth_manager, access_token):
        """A token whose subject cannot be read matches no user and is refused."""
        mock_get_user_from_token = create_autospec(
            BaseAuthManager.get_user_from_token,
            return_value=KeycloakAuthManagerUser(
                user_id="user_id", name="name", access_token="", refresh_token=None
            ),
        )
        with (
            patch.object(BaseAuthManager, "get_user_from_token", mock_get_user_from_token),
            pytest.raises(InvalidTokenError, match="does not belong to this Airflow session"),
        ):
            auth_manager._attach_keycloak_tokens(
                await auth_manager.get_user_from_token("token", should_return_user=True),
                access_token,
                "refresh_token",
            )

    def test_get_url_login(self, auth_manager):
        result = auth_manager.get_url_login()
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login"

    def test_get_url_login_with_next_url(self, auth_manager):
        result = auth_manager.get_url_login(next_url="/dags/my_dag?tab=grid")
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login?next=%2Fdags%2Fmy_dag%3Ftab%3Dgrid"

    def test_get_url_logout(self, auth_manager):
        result = auth_manager.get_url_logout()
        assert result == f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/logout"

    @pytest.mark.skipif(
        CliLoginMethods is None, reason="CLI login discovery is not available in this Airflow"
    )
    @pytest.mark.parametrize(
        ("authorization_code_enabled", "device_code_enabled", "expected"),
        [
            (
                "False",
                "False",
                {
                    "grant_types_supported": ["password", "refresh_token"],
                    "code_challenge_methods_supported": [],
                    "authorization_endpoint": None,
                    "device_authorization_endpoint": None,
                    "token_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli",
                },
            ),
            (
                "True",
                "False",
                {
                    "grant_types_supported": ["password", "refresh_token", "authorization_code"],
                    "code_challenge_methods_supported": ["S256"],
                    "authorization_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login/cli",
                    "device_authorization_endpoint": None,
                    "token_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli",
                },
            ),
            (
                "False",
                "True",
                {
                    "grant_types_supported": [
                        "password",
                        "refresh_token",
                        "urn:ietf:params:oauth:grant-type:device_code",
                    ],
                    "code_challenge_methods_supported": [],
                    "authorization_endpoint": None,
                    "device_authorization_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli/device",
                    "token_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli",
                },
            ),
            (
                "True",
                "True",
                {
                    "grant_types_supported": [
                        "password",
                        "refresh_token",
                        "authorization_code",
                        "urn:ietf:params:oauth:grant-type:device_code",
                    ],
                    "code_challenge_methods_supported": ["S256"],
                    "authorization_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/login/cli",
                    "device_authorization_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli/device",
                    "token_endpoint": f"{AUTH_MANAGER_FASTAPI_APP_PREFIX}/token/cli",
                },
            ),
        ],
    )
    def test_get_cli_login_methods(
        self, auth_manager, authorization_code_enabled, device_code_enabled, expected
    ):
        with conf_vars(
            {
                (CONF_SECTION_NAME, "cli_authorization_code_enabled"): authorization_code_enabled,
                (CONF_SECTION_NAME, "cli_device_code_enabled"): device_code_enabled,
            }
        ):
            assert dataclasses.asdict(auth_manager.get_cli_login_methods()) == expected

    @patch.object(KeycloakAuthManager, "_token_expired", autospec=True)
    def test_refresh_user_not_expired(self, mock_token_expired, auth_manager):
        mock_token_expired.return_value = False

        result = auth_manager.refresh_user(
            user=KeycloakAuthManagerUser(
                user_id="user_id", name="name", access_token="access_token", refresh_token="refresh_token"
            )
        )

        assert result is None

    def test_refresh_user_not_user(self, auth_manager):
        """When called from JWTRefreshMiddleware, ensure a None user can be passed through."""
        assert auth_manager.refresh_user(user=None) is None

    def test_refresh_user_no_refresh_token(self, auth_manager):
        """Test that refresh_user returns None when refresh_token is empty (client_credentials case)."""
        user_without_refresh = Mock(spec=KeycloakAuthManagerUser)
        user_without_refresh.refresh_token = None
        user_without_refresh.access_token = "access_token"

        result = auth_manager.refresh_user(user=user_without_refresh)

        assert result is None

    @patch.object(KeycloakAuthManager, "get_keycloak_client", autospec=True)
    @patch.object(KeycloakAuthManager, "_token_expired", autospec=True)
    def test_refresh_user_expired(self, mock_token_expired, mock_get_keycloak_client, auth_manager, user):
        mock_token_expired.return_value = True
        keycloak_client = Mock(spec=KeycloakOpenID)
        keycloak_client.refresh_token.return_value = {
            "access_token": "new_access_token",
            "refresh_token": "new_refresh_token",
        }

        mock_get_keycloak_client.return_value = keycloak_client

        result = auth_manager.refresh_user(user=user)

        keycloak_client.refresh_token.assert_called_with("refresh_token")
        assert result.access_token == "new_access_token"
        assert result.refresh_token == "new_refresh_token"

    @patch.object(KeycloakAuthManager, "get_keycloak_client", autospec=True)
    @patch.object(KeycloakAuthManager, "_token_expired", autospec=True)
    def test_refresh_user_expired_with_invalid_token(
        self, mock_token_expired, mock_get_keycloak_client, auth_manager, user
    ):
        mock_token_expired.return_value = True
        keycloak_client = Mock(spec=KeycloakOpenID)
        keycloak_client.refresh_token.side_effect = KeycloakPostError(
            response_code=400,
            response_body=b'{"error":"invalid_grant","error_description":"Token is not active"}',
        )

        mock_get_keycloak_client.return_value = keycloak_client

        if AIRFLOW_V_3_1_7_PLUS:
            with pytest.raises(AuthManagerRefreshTokenExpiredException):
                auth_manager.refresh_user(user=user)
        else:
            auth_manager.refresh_user(user=user)

        keycloak_client.refresh_token.assert_called_with("refresh_token")

    @pytest.mark.parametrize(
        ("function", "method", "details", "permission", "attributes"),
        [
            [
                "is_authorized_configuration",
                "GET",
                ConfigurationDetails(section="test"),
                "Configuration#GET",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            ["is_authorized_configuration", "GET", None, "Configuration#LIST", None],
            [
                "is_authorized_configuration",
                "PUT",
                ConfigurationDetails(section="test"),
                "Configuration#PUT",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            [
                "is_authorized_connection",
                "DELETE",
                ConnectionDetails(conn_id="test"),
                "Connection#DELETE",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            ["is_authorized_connection", "GET", None, "Connection#LIST", {}],
            [
                "is_authorized_backfill",
                "POST",
                BackfillDetails(id=1),
                "Backfill#POST",
                {RESOURCE_ID_ATTRIBUTE_NAME: "1"},
            ],
            ["is_authorized_backfill", "GET", None, "Backfill#LIST", {}],
            [
                "is_authorized_asset",
                "GET",
                AssetDetails(id="test"),
                "Asset#GET",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            ["is_authorized_asset", "GET", None, "Asset#LIST", {}],
            [
                "is_authorized_asset_alias",
                "GET",
                AssetAliasDetails(id="test"),
                "AssetAlias#GET",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            ["is_authorized_asset_alias", "GET", None, "AssetAlias#LIST", {}],
            [
                "is_authorized_variable",
                "PUT",
                VariableDetails(key="test"),
                "Variable#PUT",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            ["is_authorized_variable", "GET", None, "Variable#LIST", {}],
            [
                "is_authorized_pool",
                "POST",
                PoolDetails(name="test"),
                "Pool#POST",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            ["is_authorized_pool", "GET", None, "Pool#LIST", {}],
            ["is_authorized_team", "GET", None, "Team#LIST", {}],
        ],
    )
    @pytest.mark.parametrize(
        ("status_code", "expected"),
        [
            [200, True],
            [401, False],
            [403, False],
        ],
    )
    def test_is_authorized(
        self,
        function,
        method,
        details,
        permission,
        attributes,
        status_code,
        expected,
        auth_manager,
        user,
    ):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = status_code
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        with ExitStack() as stack:
            if function == "is_authorized_backfill":
                stack.enter_context(
                    pytest.warns(
                        AirflowProviderDeprecationWarning,
                        match="Use ``is_authorized_dag`` on ``DagAccessEntity.RUN`` instead for a dag level access control.",
                    )
                )

            result = getattr(auth_manager, function)(method=method, user=user, details=details)

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_payload("client_id", permission, attributes)
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )
        assert result == expected

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="TeamDetails not available before Airflow 3.2.0")
    @pytest.mark.parametrize(
        ("status_code", "expected"),
        [
            [200, True],
            [401, False],
            [403, False],
        ],
    )
    def test_is_authorized_team_with_details(self, status_code, expected, auth_manager, user):
        details = TeamDetails(name="team-a")
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = status_code
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        result = auth_manager.is_authorized_team(method="GET", user=user, details=details)

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_payload("client_id", "Team#LIST", {})
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )
        assert result == expected

    @pytest.mark.parametrize(
        "function",
        [
            "is_authorized_configuration",
            "is_authorized_connection",
            "is_authorized_dag",
            "is_authorized_backfill",
            "is_authorized_asset",
            "is_authorized_asset_alias",
            "is_authorized_variable",
            "is_authorized_pool",
            "is_authorized_team",
        ],
    )
    def test_is_authorized_failure(self, function, auth_manager, user):
        resp = Mock(spec=requests.Response)
        resp.status_code = 500
        auth_manager.http_session.post = create_autospec(auth_manager.http_session.post, return_value=resp)

        with ExitStack() as stack:
            if function == "is_authorized_backfill":
                stack.enter_context(
                    pytest.warns(
                        AirflowProviderDeprecationWarning,
                        match="Use ``is_authorized_dag`` on ``DagAccessEntity.RUN`` instead for a dag level access control.",
                    )
                )

            with pytest.raises(KeycloakUnexpectedResponseError, match="Unexpected error"):
                getattr(auth_manager, function)(method="GET", user=user)

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @conf_vars({("core", "multi_team"): "True"})
    def test_is_authorized_missing_keycloak_resource(self, auth_manager, user, caplog):
        resp = Mock(spec=requests.Response)
        resp.status_code = 400
        resp.text = '{"error": "invalid_resource", "error_description": "Resource with id [Dag:team-a] does not exist."}'
        auth_manager.http_session.post = create_autospec(auth_manager.http_session.post, return_value=resp)
        caplog.set_level("WARNING", logger="airflow.providers.keycloak.auth_manager.keycloak_auth_manager")

        result = auth_manager.is_authorized_dag(
            method="GET", details=DagDetails(id="dag_0", team_name="team-a"), user=user
        )

        assert result is False
        assert "Keycloak authorization resource is missing; denying access" in caplog.text
        assert "Resource with id [Dag:team-a] does not exist." in caplog.text

    def test_is_authorized_invalid_grant(self, auth_manager, user):
        resp = Mock(spec=requests.Response)
        resp.status_code = 400
        resp.text = '{"error": "invalid_grant", "error_description": "Invalid bearer token"}'
        auth_manager.http_session.post = create_autospec(auth_manager.http_session.post, return_value=resp)

        result = auth_manager.is_authorized_dag(method="GET", details=DagDetails(id="dag_0"), user=user)

        assert result is False

    @pytest.mark.parametrize(
        "function",
        [
            "is_authorized_configuration",
            "is_authorized_connection",
            "is_authorized_dag",
            "is_authorized_backfill",
            "is_authorized_asset",
            "is_authorized_asset_alias",
            "is_authorized_variable",
            "is_authorized_pool",
            "is_authorized_team",
        ],
    )
    def test_is_authorized_invalid_request(self, function, auth_manager, user):
        resp = Mock(spec=requests.Response)
        resp.status_code = 400
        resp.text = json.dumps({"error": "invalid_scope", "error_description": "Invalid scopes: GET"})
        auth_manager.http_session.post = create_autospec(auth_manager.http_session.post, return_value=resp)

        with ExitStack() as stack:
            if function == "is_authorized_backfill":
                stack.enter_context(
                    pytest.warns(
                        AirflowProviderDeprecationWarning,
                        match="Use ``is_authorized_dag`` on ``DagAccessEntity.RUN`` instead for a dag level access control.",
                    )
                )

            with pytest.raises(
                KeycloakAuthorizationRequestError,
                match="Request not recognized by Keycloak. invalid_scope. Invalid scopes: GET",
            ):
                getattr(auth_manager, function)(method="GET", user=user)

    @pytest.mark.parametrize(
        ("method", "access_entity", "details", "permission", "attributes"),
        [
            [
                "GET",
                None,
                None,
                "Dag#LIST",
                {},
            ],
            [
                "GET",
                DagAccessEntity.TASK_INSTANCE,
                DagDetails(id="test"),
                "Dag#GET",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test", "dag_entity": "TASK_INSTANCE"},
            ],
            [
                "GET",
                None,
                DagDetails(id="test"),
                "Dag#GET",
                {RESOURCE_ID_ATTRIBUTE_NAME: "test"},
            ],
            [
                "GET",
                DagAccessEntity.TASK_INSTANCE,
                None,
                "Dag#LIST",
                {"dag_entity": "TASK_INSTANCE"},
            ],
        ],
    )
    @pytest.mark.parametrize(
        ("status_code", "expected"),
        [
            [200, True],
            [403, False],
        ],
    )
    def test_is_authorized_dag(
        self,
        method,
        access_entity,
        details,
        permission,
        attributes,
        status_code,
        expected,
        auth_manager,
        user,
    ):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = status_code
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        result = auth_manager.is_authorized_dag(
            method=method, user=user, access_entity=access_entity, details=details
        )

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_payload("client_id", permission, attributes)
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )
        assert result == expected

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @pytest.mark.parametrize(
        ("function", "method", "details_cls", "details_kwargs", "permission"),
        [
            ("is_authorized_dag", "GET", DagDetails, {"id": "test", "team_name": "team-a"}, "Dag#GET"),
            (
                "is_authorized_connection",
                "DELETE",
                ConnectionDetails,
                {"conn_id": "test", "team_name": "team-a"},
                "Connection#DELETE",
            ),
            (
                "is_authorized_variable",
                "PUT",
                VariableDetails,
                {"key": "test", "team_name": "team-a"},
                "Variable#PUT",
            ),
            ("is_authorized_pool", "POST", PoolDetails, {"name": "test", "team_name": "team-a"}, "Pool#POST"),
            ("is_authorized_team", "GET", TeamDetails, {"name": "team-a"}, "Team#LIST"),
        ],
    )
    def test_team_name_ignored_when_multi_team_disabled(
        self, auth_manager, user, function, method, details_cls, details_kwargs, permission
    ):
        details = details_cls(**details_kwargs)
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 200
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        getattr(auth_manager, function)(method=method, user=user, details=details)

        actual_permission = auth_manager.http_session.post.call_args.kwargs["data"]["permission"]
        assert actual_permission == permission

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @pytest.mark.parametrize(
        ("function", "details_cls", "details_kwargs", "permission"),
        [
            ("is_authorized_dag", DagDetails, {"id": "test", "team_name": "team-a"}, "Dag:team-a#GET"),
            (
                "is_authorized_connection",
                ConnectionDetails,
                {"conn_id": "test", "team_name": "team-a"},
                "Connection:team-a#GET",
            ),
            (
                "is_authorized_variable",
                VariableDetails,
                {"key": "test", "team_name": "team-a"},
                "Variable:team-a#GET",
            ),
            ("is_authorized_pool", PoolDetails, {"name": "test", "team_name": "team-a"}, "Pool:team-a#GET"),
            ("is_authorized_team", TeamDetails, {"name": "team-a"}, "Team:team-a#LIST"),
        ],
    )
    def test_with_team_name_uses_team_scoped_permission(
        self, auth_manager_multi_team, user, function, details_cls, details_kwargs, permission
    ):
        details = details_cls(**details_kwargs)
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 200
        auth_manager_multi_team.http_session.post = create_autospec(
            auth_manager_multi_team.http_session.post, return_value=mock_response
        )

        getattr(auth_manager_multi_team, function)(method="GET", user=user, details=details)

        actual_permission = auth_manager_multi_team.http_session.post.call_args.kwargs["data"]["permission"]
        assert actual_permission == permission

    @pytest.mark.parametrize(
        ("function", "details", "permission"),
        [
            ("is_authorized_dag", DagDetails(id="test"), "Dag#GET"),
            ("is_authorized_connection", ConnectionDetails(conn_id="test"), "Connection#GET"),
            ("is_authorized_variable", VariableDetails(key="test"), "Variable#GET"),
            ("is_authorized_pool", PoolDetails(name="test"), "Pool#GET"),
            ("is_authorized_team", None, "Team#LIST"),
        ],
    )
    def test_without_team_name_uses_global_permission(
        self, auth_manager_multi_team, user, function, details, permission
    ):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 200
        auth_manager_multi_team.http_session.post = create_autospec(
            auth_manager_multi_team.http_session.post, return_value=mock_response
        )

        getattr(auth_manager_multi_team, function)(method="GET", user=user, details=details)

        actual_permission = auth_manager_multi_team.http_session.post.call_args.kwargs["data"]["permission"]
        assert actual_permission == permission

    @pytest.mark.parametrize(
        ("function", "permission"),
        [
            ("is_authorized_dag", "Dag#LIST"),
            ("is_authorized_connection", "Connection#LIST"),
            ("is_authorized_variable", "Variable#LIST"),
            ("is_authorized_pool", "Pool#LIST"),
            ("is_authorized_team", "Team#LIST"),
        ],
    )
    def test_list_without_team_name_uses_global_permission(
        self, auth_manager_multi_team, user, function, permission
    ):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 200
        auth_manager_multi_team.http_session.post = create_autospec(
            auth_manager_multi_team.http_session.post, return_value=mock_response
        )

        getattr(auth_manager_multi_team, function)(method="GET", user=user)

        actual_permission = auth_manager_multi_team.http_session.post.call_args.kwargs["data"]["permission"]
        assert actual_permission == permission

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @pytest.mark.parametrize(
        ("function", "details_cls", "details_kwargs", "permission"),
        [
            ("is_authorized_dag", DagDetails, {"team_name": "team-a"}, "Dag:team-a#LIST"),
            (
                "is_authorized_connection",
                ConnectionDetails,
                {"team_name": "team-a"},
                "Connection:team-a#LIST",
            ),
            ("is_authorized_variable", VariableDetails, {"team_name": "team-a"}, "Variable:team-a#LIST"),
            ("is_authorized_pool", PoolDetails, {"team_name": "team-a"}, "Pool:team-a#LIST"),
            ("is_authorized_team", TeamDetails, {"name": "team-a"}, "Team:team-a#LIST"),
        ],
    )
    def test_list_with_team_name_uses_team_scoped_permission(
        self, auth_manager_multi_team, user, function, details_cls, details_kwargs, permission
    ):
        details = details_cls(**details_kwargs)
        user.access_token = keycloak_token(payload={"groups": ["team-a"]})
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 200
        auth_manager_multi_team.http_session.post = create_autospec(
            auth_manager_multi_team.http_session.post, return_value=mock_response
        )

        getattr(auth_manager_multi_team, function)(method="GET", user=user, details=details)

        actual_permission = auth_manager_multi_team.http_session.post.call_args.kwargs["data"]["permission"]
        assert actual_permission == permission

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @patch.object(KeycloakAuthManager, "is_authorized_dag", return_value=False, autospec=True)
    def test_filter_authorized_dag_ids_team_mismatch(self, mock_is_authorized, auth_manager_multi_team, user):
        result = auth_manager_multi_team.filter_authorized_dag_ids(
            dag_ids={"dag-a"}, user=user, team_name="team-b"
        )

        mock_is_authorized.assert_called_once()
        assert result == set()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @patch.object(KeycloakAuthManager, "is_authorized_dag", return_value=True, autospec=True)
    def test_filter_authorized_dag_ids_team_match(self, mock_is_authorized, auth_manager_multi_team, user):
        result = auth_manager_multi_team.filter_authorized_dag_ids(
            dag_ids={"dag-a"}, user=user, team_name="team-a"
        )

        mock_is_authorized.assert_called_once()
        assert result == {"dag-a"}

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @conf_vars({("core", "multi_team"): "True"})
    def test_filter_authorized_dag_ids_missing_keycloak_resource(self, auth_manager_multi_team, user, caplog):
        def post_response(*_, data, **__):
            claims = json.loads(base64.b64decode(data["claim_token"]).decode())
            dag_id = claims[RESOURCE_ID_ATTRIBUTE_NAME][0]
            response = Mock(spec=requests.Response)
            if dag_id == "dag-missing":
                response.status_code = 400
                response.text = '{"error":"invalid_resource", "error_description": "Resource with id [Dag:team-a] does not exist."}'
            else:
                response.status_code = 200
            return response

        auth_manager_multi_team.http_session.post = create_autospec(
            auth_manager_multi_team.http_session.post, side_effect=post_response
        )
        caplog.set_level("WARNING", logger="airflow.providers.keycloak.auth_manager.keycloak_auth_manager")

        result = auth_manager_multi_team.filter_authorized_dag_ids(
            dag_ids={"dag-allowed", "dag-missing"}, user=user, team_name="team-a"
        )

        assert result == {"dag-allowed"}
        assert auth_manager_multi_team.http_session.post.call_count == 2
        assert "Keycloak authorization resource is missing; denying access" in caplog.text

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @patch.object(KeycloakAuthManager, "is_authorized_pool", return_value=False, autospec=True)
    def test_filter_authorized_pools_no_team_returns_empty(
        self, mock_is_authorized, auth_manager_multi_team, user
    ):
        result = auth_manager_multi_team.filter_authorized_pools(
            pool_names={"pool-a"}, user=user, team_name=None
        )

        mock_is_authorized.assert_called_once()
        assert result == set()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @pytest.mark.parametrize(
        ("function", "details_cls", "details_kwargs"),
        [
            ("is_authorized_dag", DagDetails, {"team_name": "team-b"}),
            ("is_authorized_connection", ConnectionDetails, {"team_name": "team-b"}),
            ("is_authorized_variable", VariableDetails, {"team_name": "team-b"}),
            ("is_authorized_pool", PoolDetails, {"team_name": "team-b"}),
            ("is_authorized_team", TeamDetails, {"name": "team-b"}),
        ],
    )
    def test_list_with_mismatched_team_delegates_to_keycloak(
        self, auth_manager_multi_team, user, function, details_cls, details_kwargs
    ):
        details = details_cls(**details_kwargs)
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 403
        auth_manager_multi_team.http_session.post = create_autospec(
            auth_manager_multi_team.http_session.post, return_value=mock_response
        )

        result = getattr(auth_manager_multi_team, function)(method="GET", user=user, details=details)

        auth_manager_multi_team.http_session.post.assert_called_once()
        assert result is False

    def test_filter_authorized_menu_items_with_batch_authorized(self, auth_manager, user):
        with patch.object(
            KeycloakAuthManager,
            "_is_batch_authorized",
            return_value={("MENU", menu.value) for menu in MenuItem},
            autospec=True,
        ):
            result = auth_manager.filter_authorized_menu_items(list(MenuItem), user=user)

        assert set(result) == set(MenuItem)

    @pytest.mark.parametrize(
        ("status_code", "expected"),
        [
            [200, True],
            [403, False],
        ],
    )
    def test_is_authorized_view(
        self,
        status_code,
        expected,
        auth_manager,
        user,
    ):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = status_code
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        result = auth_manager.is_authorized_view(access_view=AccessView.CLUSTER_ACTIVITY, user=user)

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_payload(
            "client_id", "View#GET", {RESOURCE_ID_ATTRIBUTE_NAME: "CLUSTER_ACTIVITY"}
        )
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )
        assert result == expected

    @pytest.mark.parametrize(
        ("view_name", "multi_team", "expected_permission"),
        [
            ("AUDIT_LOGS_ALL", "True", "AdminView#GET"),
            ("IMPORT_ERRORS_ALL", "True", "AdminView#GET"),
            ("REPARSE_ALL", "True", "AdminView#GET"),
            ("AUDIT_LOGS_ALL", "False", "AdminView#GET"),
            ("IMPORT_ERRORS_ALL", "False", "AdminView#GET"),
            ("REPARSE_ALL", "False", "AdminView#GET"),
            ("IMPORT_ERRORS", "True", "View#GET"),
            ("PLUGINS", "True", "View#GET"),
            ("DAG_BUNDLES", "True", "AdminView#GET"),
            ("DAG_BUNDLES", "False", "OpView#GET"),
        ],
    )
    def test_is_authorized_view_resource(
        self, view_name, multi_team, expected_permission, auth_manager, user
    ):
        access_view = getattr(AccessView, view_name, None)
        if access_view is None:
            pytest.skip(f"AccessView.{view_name} is not available in this Airflow version")
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = 200
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        with conf_vars({("core", "multi_team"): multi_team}):
            assert auth_manager.is_authorized_view(access_view=access_view, user=user) is True

        payload = auth_manager._get_payload(
            "client_id", expected_permission, {RESOURCE_ID_ATTRIBUTE_NAME: view_name}
        )
        auth_manager.http_session.post.assert_called_once_with(
            auth_manager._get_token_url("server_url", "realm"),
            data=payload,
            headers=auth_manager._get_headers(user.access_token),
            timeout=5,
        )

    @conf_vars({("core", "multi_team"): "False"})
    def test_is_authorized_view_falls_back_to_admin_view_without_op_view(self, auth_manager, user, caplog):
        if not hasattr(AccessView, "DAG_BUNDLES"):
            pytest.skip("AccessView.DAG_BUNDLES is not available in this Airflow version")
        missing = Mock(spec=requests.Response, status_code=400)
        missing.text = (
            '{"error": "invalid_resource", "error_description": "Resource with id [OpView] does not exist."}'
        )
        allowed = Mock(spec=requests.Response, status_code=200)
        auth_manager.http_session.post = create_autospec(
            requests.Session().post, side_effect=[missing, allowed]
        )

        assert auth_manager.is_authorized_view(access_view=AccessView.DAG_BUNDLES, user=user) is True

        assert {
            "event": "Keycloak authorization resource OpView is missing; checking AdminView instead. Re-run "
            "`airflow keycloak-auth-manager create-all` to create it.",
            "log_level": "warning",
        } in caplog

        assert [c.kwargs["data"] for c in auth_manager.http_session.post.call_args_list] == [
            auth_manager._get_payload("client_id", permission, {RESOURCE_ID_ATTRIBUTE_NAME: "DAG_BUNDLES"})
            for permission in ["OpView#GET", "AdminView#GET"]
        ]

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.parametrize(
        ("view_name", "expected_permission"),
        [
            ("IMPORT_ERRORS_ALL", "AdminView:team-a#GET"),
            ("REPARSE_ALL", "AdminView:team-a#GET"),
            ("DAG_BUNDLES", "OpView:team-a#GET"),
        ],
    )
    def test_is_authorized_view_with_team(self, view_name, expected_permission, auth_manager, user):
        access_view = getattr(AccessView, view_name, None)
        if access_view is None:
            pytest.skip(f"AccessView.{view_name} is not available in this Airflow version")
        auth_manager.http_session.post = create_autospec(
            requests.Session().post, return_value=Mock(spec=requests.Response, status_code=200)
        )

        assert auth_manager.is_authorized_view(access_view=access_view, user=user, team_name="team-a") is True

        auth_manager.http_session.post.assert_called_once_with(
            auth_manager._get_token_url("server_url", "realm"),
            data=auth_manager._get_payload(
                "client_id", expected_permission, {RESOURCE_ID_ATTRIBUTE_NAME: view_name}
            ),
            headers=auth_manager._get_headers(user.access_token),
            timeout=5,
        )

    @conf_vars({("core", "multi_team"): "True"})
    def test_is_authorized_view_falls_back_to_team_admin_view_without_team_op_view(
        self, auth_manager, user, caplog
    ):
        if not hasattr(AccessView, "DAG_BUNDLES"):
            pytest.skip("AccessView.DAG_BUNDLES is not available in this Airflow version")
        missing = Mock(spec=requests.Response, status_code=400)
        missing.text = (
            '{"error": "invalid_resource", "error_description": '
            '"Resource with id [OpView:team-a] does not exist."}'
        )
        allowed = Mock(spec=requests.Response, status_code=200)
        auth_manager.http_session.post = create_autospec(
            requests.Session().post, side_effect=[missing, allowed]
        )

        assert (
            auth_manager.is_authorized_view(access_view=AccessView.DAG_BUNDLES, user=user, team_name="team-a")
            is True
        )

        assert {
            "event": "Keycloak authorization resource OpView:team-a is missing; checking AdminView:team-a "
            "instead. Re-run `airflow keycloak-auth-manager create-team team-a` to create it.",
            "log_level": "warning",
        } in caplog
        assert [c.kwargs["data"] for c in auth_manager.http_session.post.call_args_list] == [
            auth_manager._get_payload("client_id", permission, {RESOURCE_ID_ATTRIBUTE_NAME: "DAG_BUNDLES"})
            for permission in ["OpView:team-a#GET", "AdminView:team-a#GET"]
        ]

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.parametrize("admin_view_status_code", [200, 403])
    def test_is_authorized_view_falls_back_to_admin_view_without_team_admin_view(
        self, admin_view_status_code, auth_manager, user, caplog
    ):
        if not hasattr(AccessView, "IMPORT_ERRORS_ALL"):
            pytest.skip("AccessView.IMPORT_ERRORS_ALL is not available in this Airflow version")
        missing = Mock(spec=requests.Response, status_code=400)
        missing.text = (
            '{"error": "invalid_resource", "error_description": '
            '"Resource with id [AdminView:team-a] does not exist."}'
        )
        admin_view = Mock(spec=requests.Response, status_code=admin_view_status_code)
        auth_manager.http_session.post = create_autospec(
            requests.Session().post, side_effect=[missing, admin_view]
        )

        result = auth_manager.is_authorized_view(
            access_view=AccessView.IMPORT_ERRORS_ALL, user=user, team_name="team-a"
        )

        assert result is (admin_view_status_code == 200)
        assert {
            "event": "Keycloak authorization resource AdminView:team-a is missing; checking AdminView "
            "instead. Re-run `airflow keycloak-auth-manager create-team team-a` to create it.",
            "log_level": "warning",
        } in caplog
        assert [c.kwargs["data"] for c in auth_manager.http_session.post.call_args_list] == [
            auth_manager._get_payload(
                "client_id", permission, {RESOURCE_ID_ATTRIBUTE_NAME: "IMPORT_ERRORS_ALL"}
            )
            for permission in ["AdminView:team-a#GET", "AdminView#GET"]
        ]

    @conf_vars({("core", "multi_team"): "True"})
    def test_is_authorized_view_missing_team_admin_view_checked_once(self, auth_manager, user, caplog):
        if not hasattr(AccessView, "IMPORT_ERRORS_ALL"):
            pytest.skip("AccessView.IMPORT_ERRORS_ALL is not available in this Airflow version")
        missing = Mock(spec=requests.Response, status_code=400)
        missing.text = (
            '{"error": "invalid_resource", "error_description": '
            '"Resource with id [AdminView:team-a] does not exist."}'
        )
        allowed = Mock(spec=requests.Response, status_code=200)
        auth_manager.http_session.post = create_autospec(
            requests.Session().post, side_effect=[missing, allowed]
        )

        for _ in range(3):
            assert auth_manager.is_authorized_view(
                access_view=AccessView.IMPORT_ERRORS_ALL, user=user, team_name="team-a"
            )

        assert [c.kwargs["data"]["permission"] for c in auth_manager.http_session.post.call_args_list] == [
            "AdminView:team-a#GET",
            "AdminView#GET",
        ]
        assert [entry["event"] for entry in caplog.entries if entry["log_level"] == "warning"] == [
            "Keycloak authorization resource AdminView:team-a is missing; checking AdminView instead. "
            "Re-run `airflow keycloak-auth-manager create-team team-a` to create it."
        ]

    @pytest.mark.parametrize(
        ("view_name", "multi_team", "resource"),
        [
            ("AUDIT_LOGS_ALL", "True", "AdminView"),
            ("AUDIT_LOGS_ALL", "False", "AdminView"),
            ("DAG_BUNDLES", "False", "OpView"),
        ],
    )
    def test_is_authorized_view_missing_view_resource(
        self, view_name, multi_team, resource, auth_manager, user, caplog
    ):
        access_view = getattr(AccessView, view_name, None)
        if access_view is None:
            pytest.skip(f"AccessView.{view_name} is not available in this Airflow version")
        resp = Mock(spec=requests.Response, status_code=400)
        resp.text = f'{{"error": "invalid_resource", "error_description": "Resource with id [{resource}] does not exist."}}'
        auth_manager.http_session.post = create_autospec(requests.Session().post, return_value=resp)
        caplog.set_level("WARNING", logger="airflow.providers.keycloak.auth_manager.keycloak_auth_manager")

        with conf_vars({("core", "multi_team"): multi_team}):
            result = auth_manager.is_authorized_view(access_view=access_view, user=user)

        assert result is False
        assert {
            "event": "Keycloak authorization resource is missing; denying access. Re-run "
            f"`airflow keycloak-auth-manager create-all` to create it. Response: {resp.text}",
            "log_level": "warning",
        } in caplog

    @pytest.mark.parametrize(
        ("status_code", "expected"),
        [
            [200, True],
            [403, False],
        ],
    )
    def test_is_authorized_custom_view(
        self,
        status_code,
        expected,
        auth_manager,
        user,
    ):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = status_code
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )

        result = auth_manager.is_authorized_custom_view(method="GET", resource_name="test", user=user)

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_payload("client_id", "Custom#GET", {RESOURCE_ID_ATTRIBUTE_NAME: "test"})
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )
        assert result == expected

    @pytest.mark.parametrize(
        ("status_code", "response", "expected"),
        [
            [
                200,
                [{"scopes": ["MENU"], "rsname": "Assets"}, {"scopes": ["MENU"], "rsname": "Connections"}],
                {MenuItem.ASSETS, MenuItem.CONNECTIONS},
            ],
            [200, [{"scopes": ["MENU"], "rsname": "Assets"}], {MenuItem.ASSETS}],
            [200, [], set()],
            [401, [{"scopes": ["MENU"], "rsname": "Assets"}], set()],
            [403, [{"scopes": ["MENU"], "rsname": "Assets"}], set()],
        ],
    )
    def test_filter_authorized_menu_items(self, status_code, response, expected, auth_manager, user):
        mock_response = Mock(spec=requests.Response)
        mock_response.status_code = status_code
        mock_response.json.return_value = response
        auth_manager.http_session.post = create_autospec(
            auth_manager.http_session.post, return_value=mock_response
        )
        menu_items = [MenuItem.ASSETS, MenuItem.CONNECTIONS]

        result = auth_manager.filter_authorized_menu_items(menu_items, user=user)

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_batch_payload(
            "client_id", [("MENU", MenuItem.ASSETS.value), ("MENU", MenuItem.CONNECTIONS.value)]
        )
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )
        assert set(result) == expected

    @pytest.mark.parametrize(
        ("status_code", "expected_exception"),
        [(400, KeycloakAuthorizationRequestError), (500, KeycloakUnexpectedResponseError)],
    )
    def test_filter_authorized_menu_items_with_failure(
        self, status_code, expected_exception, auth_manager, user
    ):
        resp = Mock(spec=requests.Response)
        resp.status_code = status_code
        resp.text = json.dumps({})
        auth_manager.http_session.post = create_autospec(auth_manager.http_session.post, return_value=resp)

        menu_items = [MenuItem.ASSETS, MenuItem.CONNECTIONS]

        with pytest.raises(expected_exception):
            auth_manager.filter_authorized_menu_items(menu_items, user=user)

        token_url = auth_manager._get_token_url("server_url", "realm")
        payload = auth_manager._get_batch_payload(
            "client_id", [("MENU", MenuItem.ASSETS.value), ("MENU", MenuItem.CONNECTIONS.value)]
        )
        headers = auth_manager._get_headers(user.access_token)
        auth_manager.http_session.post.assert_called_once_with(
            token_url, data=payload, headers=headers, timeout=5
        )

    def test_filter_authorized_menu_items_invalid_grant(self, auth_manager, user):
        resp = Mock(spec=requests.Response)
        resp.status_code = 400
        resp.text = '{"error": "invalid_grant", "error_description": "Invalid bearer token"}'
        auth_manager.http_session.post = create_autospec(auth_manager.http_session.post, return_value=resp)

        result = auth_manager.filter_authorized_menu_items([MenuItem.ASSETS, MenuItem.CONNECTIONS], user=user)

        assert result == []

    def test_get_cli_commands_return_cli_commands(self, auth_manager):
        assert len(auth_manager.get_cli_commands()) == 1

    @pytest.mark.parametrize(
        ("expiration", "expected"),
        [
            (-30, True),
            (30, False),
        ],
    )
    def test_token_expired(self, auth_manager, expiration, expected):
        token = auth_manager._get_token_signer(expiration_time_in_seconds=expiration).generate({})

        assert KeycloakAuthManager._token_expired(token) is expected

    @pytest.mark.parametrize(
        ("client_id", "client_secret"),
        [
            ("test_client", None),
            (None, "test_secret"),
        ],
    )
    def test_get_keycloak_client_with_partial_credentials_raises_error(
        self, auth_manager, client_id, client_secret
    ):
        """Test that providing only client_id or only client_secret raises ValueError."""
        with pytest.raises(
            ValueError, match="Both `client_id` and `client_secret` must be provided together"
        ):
            auth_manager.get_keycloak_client(client_id=client_id, client_secret=client_secret)

    @patch("airflow.providers.keycloak.auth_manager.keycloak_auth_manager.KeycloakOpenID", autospec=True)
    def test_get_keycloak_client_with_both_credentials(self, mock_keycloak_openid, auth_manager):
        """Test that providing both client_id and client_secret works correctly."""
        client = auth_manager.get_keycloak_client(client_id="test_client", client_secret="test_secret")

        mock_keycloak_openid.assert_called_once_with(
            server_url="server_url",
            realm_name="realm",
            client_id="test_client",
            client_secret_key="test_secret",
        )
        assert client == mock_keycloak_openid.return_value

    @patch("airflow.providers.keycloak.auth_manager.keycloak_auth_manager.KeycloakOpenID", autospec=True)
    def test_get_keycloak_client_with_no_credentials(self, mock_keycloak_openid, auth_manager):
        """Test that providing neither credential uses config defaults."""
        client = auth_manager.get_keycloak_client()

        mock_keycloak_openid.assert_called_once_with(
            server_url="server_url",
            realm_name="realm",
            client_id="client_id",
            client_secret_key="client_secret",
        )
        assert client == mock_keycloak_openid.return_value

    @patch("airflow.providers.keycloak.auth_manager.keycloak_auth_manager.KeycloakOpenID", autospec=True)
    def test_get_keycloak_client_with_connection_settings(self, mock_keycloak_openid, auth_manager):
        auth_manager.get_keycloak_client(timeout=5, max_retries=0)

        mock_keycloak_openid.assert_called_once_with(
            server_url="server_url",
            realm_name="realm",
            client_id="client_id",
            client_secret_key="client_secret",
            timeout=5,
            max_retries=0,
        )

    @pytest.mark.parametrize(
        ("client_id", "permission", "attributes", "expected_claims"),
        [
            # Test without attributes - no claim_token should be added
            ("test_client", "DAG#GET", None, None),
            # Test with single attribute
            ("test_client", "DAG#READ", {"resource_id": "test_dag"}, {"resource_id": ["test_dag"]}),
            # Test with multiple attributes
            (
                "test_client",
                "DAG#GET",
                {"resource_id": "my_dag", "dag_entity": "RUN"},
                {"dag_entity": ["RUN"], "resource_id": ["my_dag"]},  # sorted by key
            ),
            # Test with different attribute types
            (
                "my_client",
                "Connection#POST",
                {"resource_id": "conn123", "extra": "value"},
                {"extra": ["value"], "resource_id": ["conn123"]},  # sorted by key
            ),
        ],
    )
    def test_get_payload(self, client_id, permission, attributes, expected_claims, auth_manager):
        """Test _get_payload with various attribute configurations."""
        import base64

        payload = auth_manager._get_payload(client_id, permission, attributes)

        # Verify basic payload structure
        assert payload["grant_type"] == "urn:ietf:params:oauth:grant-type:uma-ticket"
        assert payload["audience"] == client_id
        assert payload["permission"] == permission
        assert payload["response_mode"] == "decision"

        if attributes is None:
            # When no attributes, claim_token should not be present
            assert "claim_token" not in payload
            assert "claim_token_format" not in payload
        else:
            # When attributes are provided, claim_token should be present
            assert "claim_token" in payload
            assert "claim_token_format" in payload
            assert payload["claim_token_format"] == "urn:ietf:params:oauth:token-type:jwt"

            # Decode and verify the claim_token contains the attributes as arrays
            decoded_claim = base64.b64decode(payload["claim_token"]).decode()
            claims = json.loads(decoded_claim)
            assert claims == expected_claims

    @pytest.mark.parametrize(
        ("server_url", "expected_url"),
        [
            (
                "https://keycloak.example.com/auth",
                "https://keycloak.example.com/auth/realms/myrealm/protocol/openid-connect/token",
            ),
            (
                "https://keycloak.example.com/auth/",
                "https://keycloak.example.com/auth/realms/myrealm/protocol/openid-connect/token",
            ),
            (
                "https://keycloak.example.com/auth///",
                "https://keycloak.example.com/auth/realms/myrealm/protocol/openid-connect/token",
            ),
            (
                "https://keycloak.example.com/",
                "https://keycloak.example.com/realms/myrealm/protocol/openid-connect/token",
            ),
        ],
    )
    def test_get_token_url_normalization(self, auth_manager, server_url, expected_url):
        """Test that _get_token_url normalizes server_url by stripping trailing slashes."""
        token_url = auth_manager._get_token_url(server_url, "myrealm")
        assert token_url == expected_url

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Team not available before Airflow 3.2.0")
    @patch(
        "airflow.providers.keycloak.auth_manager.keycloak_auth_manager.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_get_teams(self, mock_get_keycloak_client, auth_manager_multi_team):
        """_get_teams fetches Team: resources from Keycloak and returns team names."""
        mock_get_keycloak_client.return_value.token.return_value = {"access_token": "pat-token"}

        mock_response = Mock(spec=requests.Response)
        mock_response.json.return_value = [
            {"name": "Team:team-a", "type": "urn:airflow:resource"},
            {"name": "Team:team-b", "type": "urn:airflow:resource"},
            {"name": "Connection", "type": "urn:airflow:resource"},  # should be ignored
        ]
        auth_manager_multi_team.http_session.get = create_autospec(
            auth_manager_multi_team.http_session.get, return_value=mock_response
        )

        result = auth_manager_multi_team._get_teams()

        assert result == {"team-a", "team-b"}
        auth_manager_multi_team.http_session.get.assert_called_once_with(
            "server_url/realms/realm/authz/protection/resource_set",
            params={"name": "Team:", "matchingUri": "false", "max": "-1", "deep": "true"},
            headers={"Authorization": "Bearer pat-token"},
            timeout=5,
        )

    @pytest.mark.parametrize(
        ("status_codes", "expected"),
        [
            ([200, 200, 200], True),
            ([200, 403, 200], False),
            ([401, 200, 200], False),
            ([200, 200, 401], False),
        ],
    )
    def test_batch_is_authorized_dag(self, status_codes, expected, auth_manager, user):
        return_values = [code == 200 for code in status_codes]

        requests = [{"method": "GET", "details": DagDetails(id=f"dag_{i}")} for i in range(len(status_codes))]

        with patch.object(KeycloakAuthManager, "_is_authorized", side_effect=return_values, autospec=True):
            result = auth_manager.batch_is_authorized_dag(requests, user=user)

        assert result == expected

    @pytest.mark.parametrize(
        ("status_codes", "expected"),
        [
            ([200, 200], True),
            ([200, 403], False),
        ],
    )
    def test_batch_is_authorized_connection(self, status_codes, expected, auth_manager, user):
        return_values = [code == 200 for code in status_codes]

        requests = [
            {"method": "GET", "details": ConnectionDetails(conn_id=f"conn_{i}")}
            for i in range(len(status_codes))
        ]

        with patch.object(KeycloakAuthManager, "_is_authorized", side_effect=return_values, autospec=True):
            result = auth_manager.batch_is_authorized_connection(requests, user=user)

        assert result == expected

    @pytest.mark.parametrize(
        ("status_codes", "expected"),
        [
            ([200, 200], True),
            ([403, 200], False),
        ],
    )
    def test_batch_is_authorized_pool(self, status_codes, expected, auth_manager, user):
        return_values = [code == 200 for code in status_codes]

        requests = [
            {"method": "GET", "details": PoolDetails(name=f"pool_{i}")} for i in range(len(status_codes))
        ]

        with patch.object(KeycloakAuthManager, "_is_authorized", side_effect=return_values, autospec=True):
            result = auth_manager.batch_is_authorized_pool(requests, user=user)

        assert result == expected

    @pytest.mark.parametrize(
        ("status_codes", "expected"),
        [
            ([200, 200], True),
            ([200, 401], False),
        ],
    )
    def test_batch_is_authorized_variable(self, status_codes, expected, auth_manager, user):
        return_values = [code == 200 for code in status_codes]

        requests = [
            {"method": "GET", "details": VariableDetails(key=f"var_{i}")} for i in range(len(status_codes))
        ]

        with patch.object(KeycloakAuthManager, "_is_authorized", side_effect=return_values, autospec=True):
            result = auth_manager.batch_is_authorized_variable(requests, user=user)

        assert result == expected

    def test_batch_is_authorized_dag_empty_requests(self, auth_manager, user):
        result = auth_manager.batch_is_authorized_dag([], user=user)
        assert result is True

    @patch.object(KeycloakAuthManager, "_is_authorized", return_value=True, autospec=True)
    def test_batch_is_authorized_dag_with_access_entity(self, mock_is_authorized, auth_manager, user):
        requests = [
            {
                "method": "GET",
                "access_entity": DagAccessEntity.TASK_INSTANCE,
                "details": DagDetails(id="dag_1"),
            }
        ]

        result = auth_manager.batch_is_authorized_dag(requests, user=user)

        assert result is True
        # Verify the call included the dag_entity attribute
        call_kwargs = mock_is_authorized.call_args
        assert call_kwargs.kwargs["attributes"] == {"dag_entity": "TASK_INSTANCE"}

    @patch.object(
        KeycloakAuthManager,
        "is_authorized_dag",
        side_effect=lambda _self, *, details, **kw: {"dag_0": True, "dag_1": False, "dag_2": True}[
            details.id
        ],
        autospec=True,
    )
    def test_filter_authorized_dag_ids(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_dag_ids(
            dag_ids={"dag_0", "dag_1", "dag_2"}, user=user, method="GET"
        )

        assert result == {"dag_0", "dag_2"}
        assert mock_is_authorized.call_count == 3

    def test_filter_authorized_dag_ids_empty(self, auth_manager, user):
        result = auth_manager.filter_authorized_dag_ids(dag_ids=set(), user=user, method="GET")
        assert result == set()

    @patch.object(KeycloakAuthManager, "is_authorized_dag", return_value=False, autospec=True)
    def test_filter_authorized_dag_ids_all_denied(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_dag_ids(dag_ids={"dag_0", "dag_1"}, user=user, method="GET")

        assert result == set()
        assert mock_is_authorized.call_count == 2

    @patch.object(KeycloakAuthManager, "is_authorized_dag", return_value=True, autospec=True)
    def test_filter_authorized_dag_ids_cache_hit(self, mock_is_authorized, auth_manager, user):
        """Second call with same args should return cached result without hitting Keycloak."""
        dag_ids = {"dag_0", "dag_1"}

        result1 = auth_manager.filter_authorized_dag_ids(dag_ids=dag_ids, user=user, method="GET")
        result2 = auth_manager.filter_authorized_dag_ids(dag_ids=dag_ids, user=user, method="GET")

        assert result1 == dag_ids
        assert result2 == dag_ids
        # is_authorized_dag should only be called for the first invocation (2 dag_ids × 1 call)
        assert mock_is_authorized.call_count == 2

    @pytest.mark.skipif(
        not AIRFLOW_V_3_4_PLUS, reason="AssetDetails name and uri not available before Airflow 3.4.0"
    )
    @patch.object(
        KeycloakAuthManager,
        "is_authorized_asset",
        side_effect=lambda _self, *, details, **kw: details.uri.startswith("s3://team-a/"),
        autospec=True,
    )
    def test_filter_authorized_assets(self, mock_is_authorized, auth_manager, user):
        assets = [
            AssetDetails(id="1", name="sales", uri="s3://team-a/sales.csv"),
            AssetDetails(id="2", name="salary", uri="s3://team-b/salary.csv"),
            AssetDetails(id="3", name="logs", uri="s3://team-a/logs.csv"),
        ]

        result = auth_manager.filter_authorized_assets(assets=assets, user=user, method="GET")

        assert result == {"1", "3"}
        assert mock_is_authorized.call_count == 3

    def test_filter_authorized_assets_empty(self, auth_manager, user):
        assert auth_manager.filter_authorized_assets(assets=[], user=user, method="GET") == set()

    @pytest.mark.skipif(
        not AIRFLOW_V_3_4_PLUS, reason="AssetDetails name and uri not available before Airflow 3.4.0"
    )
    @patch.object(KeycloakAuthManager, "is_authorized_asset", return_value=True, autospec=True)
    def test_filter_authorized_assets_cache_hit(self, mock_is_authorized, auth_manager, user):
        """A second identical call is served from the cache without asking Keycloak again."""
        assets = [AssetDetails(id="1", name="sales", uri="s3://team-a/sales.csv")]

        first = auth_manager.filter_authorized_assets(assets=assets, user=user, method="GET")
        second = auth_manager.filter_authorized_assets(assets=assets, user=user, method="GET")

        assert first == second == {"1"}
        assert mock_is_authorized.call_count == 1

    @patch.object(
        KeycloakAuthManager,
        "is_authorized_connection",
        side_effect=lambda _self, *, details, **kw: {"conn_0": True, "conn_1": False, "conn_2": True}[
            details.conn_id
        ],
        autospec=True,
    )
    def test_filter_authorized_connections(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_connections(
            conn_ids={"conn_0", "conn_1", "conn_2"}, user=user, method="GET"
        )

        assert result == {"conn_0", "conn_2"}
        assert mock_is_authorized.call_count == 3

    def test_filter_authorized_connections_empty(self, auth_manager, user):
        result = auth_manager.filter_authorized_connections(conn_ids=set(), user=user, method="GET")
        assert result == set()

    @patch.object(KeycloakAuthManager, "is_authorized_connection", return_value=False, autospec=True)
    def test_filter_authorized_connections_all_denied(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_connections(
            conn_ids={"conn_0", "conn_1"}, user=user, method="GET"
        )

        assert result == set()
        assert mock_is_authorized.call_count == 2

    @patch.object(KeycloakAuthManager, "is_authorized_connection", return_value=True, autospec=True)
    def test_filter_authorized_connections_cache_hit(self, mock_is_authorized, auth_manager, user):
        """Second call with same args should return cached result without hitting Keycloak."""
        conn_ids = {"conn_0", "conn_1"}

        result1 = auth_manager.filter_authorized_connections(conn_ids=conn_ids, user=user, method="GET")
        result2 = auth_manager.filter_authorized_connections(conn_ids=conn_ids, user=user, method="GET")

        assert result1 == conn_ids
        assert result2 == conn_ids
        assert mock_is_authorized.call_count == 2

    @patch.object(
        KeycloakAuthManager,
        "is_authorized_pool",
        side_effect=lambda _self, *, details, **kw: {"pool_0": True, "pool_1": False, "pool_2": True}[
            details.name
        ],
        autospec=True,
    )
    def test_filter_authorized_pools(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_pools(
            pool_names={"pool_0", "pool_1", "pool_2"}, user=user, method="GET"
        )

        assert result == {"pool_0", "pool_2"}
        assert mock_is_authorized.call_count == 3

    def test_filter_authorized_pools_empty(self, auth_manager, user):
        result = auth_manager.filter_authorized_pools(pool_names=set(), user=user, method="GET")
        assert result == set()

    @patch.object(KeycloakAuthManager, "is_authorized_pool", return_value=False, autospec=True)
    def test_filter_authorized_pools_all_denied(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_pools(
            pool_names={"pool_0", "pool_1"}, user=user, method="GET"
        )

        assert result == set()
        assert mock_is_authorized.call_count == 2

    @patch.object(KeycloakAuthManager, "is_authorized_pool", return_value=True, autospec=True)
    def test_filter_authorized_pools_cache_hit(self, mock_is_authorized, auth_manager, user):
        """Second call with same args should return cached result without hitting Keycloak."""
        pool_names = {"pool_0", "pool_1"}

        result1 = auth_manager.filter_authorized_pools(pool_names=pool_names, user=user, method="GET")
        result2 = auth_manager.filter_authorized_pools(pool_names=pool_names, user=user, method="GET")

        assert result1 == pool_names
        assert result2 == pool_names
        assert mock_is_authorized.call_count == 2

    @patch.object(
        KeycloakAuthManager,
        "is_authorized_variable",
        side_effect=lambda _self, *, details, **kw: {"var_0": True, "var_1": False, "var_2": True}[
            details.key
        ],
        autospec=True,
    )
    def test_filter_authorized_variables(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_variables(
            variable_keys={"var_0", "var_1", "var_2"}, user=user, method="GET"
        )

        assert result == {"var_0", "var_2"}
        assert mock_is_authorized.call_count == 3

    def test_filter_authorized_variables_empty(self, auth_manager, user):
        result = auth_manager.filter_authorized_variables(variable_keys=set(), user=user, method="GET")
        assert result == set()

    @patch.object(KeycloakAuthManager, "is_authorized_variable", return_value=False, autospec=True)
    def test_filter_authorized_variables_all_denied(self, mock_is_authorized, auth_manager, user):
        result = auth_manager.filter_authorized_variables(
            variable_keys={"var_0", "var_1"}, user=user, method="GET"
        )

        assert result == set()
        assert mock_is_authorized.call_count == 2

    @patch.object(KeycloakAuthManager, "is_authorized_variable", return_value=True, autospec=True)
    def test_filter_authorized_variables_cache_hit(self, mock_is_authorized, auth_manager, user):
        """Second call with same args should return cached result without hitting Keycloak."""
        variable_keys = {"var_0", "var_1"}

        result1 = auth_manager.filter_authorized_variables(
            variable_keys=variable_keys, user=user, method="GET"
        )
        result2 = auth_manager.filter_authorized_variables(
            variable_keys=variable_keys, user=user, method="GET"
        )

        assert result1 == variable_keys
        assert result2 == variable_keys
        assert mock_is_authorized.call_count == 2

    @pytest.mark.parametrize(
        ("dag_count", "pool_size", "expected_max_workers"),
        [
            pytest.param(5, 10, 5, id="dag-count-smaller-than-pool"),
            pytest.param(50, 10, 10, id="dag-count-larger-than-pool"),
            pytest.param(10, 10, 10, id="dag-count-same-as-pool"),
        ],
    )
    @patch.object(KeycloakAuthManager, "is_authorized_dag", return_value=True, autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.keycloak_auth_manager.ThreadPoolExecutor",
        autospec=True,
        side_effect=ThreadPoolExecutor,
    )
    def test_filter_authorized_dag_ids_caps_max_workers(
        self,
        mock_executor,
        _mock_is_authorized,
        auth_manager,
        user,
        dag_count,
        pool_size,
        expected_max_workers,
    ):
        dag_ids = {f"dag-{index}" for index in range(dag_count)}

        with conf_vars({(CONF_SECTION_NAME, CONF_REQUESTS_POOL_SIZE_KEY): str(pool_size)}):
            auth_manager.filter_authorized_dag_ids(dag_ids=dag_ids, user=user)

        mock_executor.assert_called_once_with(max_workers=expected_max_workers)

    @pytest.mark.parametrize(
        ("filter_name", "check_name", "resources", "expected"),
        [
            pytest.param(
                "filter_authorized_dag_ids",
                "is_authorized_dag",
                {"dag_ids": {"dag_0", "dag_1", "dag_2"}},
                {"dag_0", "dag_1", "dag_2"},
                id="dags",
            ),
            pytest.param(
                "filter_authorized_assets",
                "is_authorized_asset",
                {"assets": [AssetDetails(id="1"), AssetDetails(id="2"), AssetDetails(id=None)]},
                {"1", "2"},
                id="assets",
            ),
            pytest.param(
                "filter_authorized_connections",
                "is_authorized_connection",
                {"conn_ids": {"conn_0", "conn_1", "conn_2"}},
                {"conn_0", "conn_1", "conn_2"},
                id="connections",
            ),
            pytest.param(
                "filter_authorized_pools",
                "is_authorized_pool",
                {"pool_names": {"pool_0", "pool_1", "pool_2"}},
                {"pool_0", "pool_1", "pool_2"},
                id="pools",
            ),
            pytest.param(
                "filter_authorized_variables",
                "is_authorized_variable",
                {"variable_keys": {"var_0", "var_1", "var_2"}},
                {"var_0", "var_1", "var_2"},
                id="variables",
            ),
        ],
    )
    @pytest.mark.parametrize("authorized", [True, False])
    @conf_vars({(CONF_SECTION_NAME, CONF_TEAM_LEVEL_AUTHORIZATION_KEY): "True"})
    def test_filter_with_team_level_authorization_asks_keycloak_once(
        self, auth_manager, user, filter_name, check_name, resources, expected, authorized
    ):
        """One decision of Keycloak applies to every resource of the list, and is cached."""
        with patch.object(
            KeycloakAuthManager, check_name, autospec=True, return_value=authorized
        ) as mock_is_authorized:
            first = getattr(auth_manager, filter_name)(**resources, user=user, method="GET")
            second = getattr(auth_manager, filter_name)(**resources, user=user, method="GET")

        assert first == second == (expected if authorized else set())
        mock_is_authorized.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team_name not supported before Airflow 3.2.0")
    @conf_vars({(CONF_SECTION_NAME, CONF_TEAM_LEVEL_AUTHORIZATION_KEY): "True"})
    @patch.object(KeycloakAuthManager, "is_authorized_dag", autospec=True, return_value=True)
    def test_filter_with_team_level_authorization_asks_for_a_listed_dag_of_the_team(
        self, mock_is_authorized, auth_manager_multi_team, user
    ):
        """The request names a Dag of the list and its team, as a check of that single Dag would."""
        auth_manager_multi_team.filter_authorized_dag_ids(
            dag_ids={"dag_1", "dag_0"}, user=user, method="PUT", team_name="team_a"
        )

        mock_is_authorized.assert_called_once_with(
            auth_manager_multi_team,
            method="PUT",
            user=user,
            details=DagDetails(id="dag_0", team_name="team_a"),
        )

    @patch.object(KeycloakAuthManager, "is_authorized_variable", autospec=True, return_value=False)
    @patch.object(KeycloakAuthManager, "is_authorized_pool", autospec=True, return_value=True)
    def test_filter_authorized_caches_the_decision_per_resource_type(
        self, mock_is_authorized_pool, mock_is_authorized_variable, auth_manager, user
    ):
        """A pool and a variable of the same name do not share a cached decision."""
        pools = auth_manager.filter_authorized_pools(pool_names={"default_pool"}, user=user)
        variables = auth_manager.filter_authorized_variables(variable_keys={"default_pool"}, user=user)

        assert pools == {"default_pool"}
        assert variables == set()
        mock_is_authorized_variable.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="_STATIC_URL_PATH was added in 3.4.0")
    def test_get_jwt_refresh_middleware(self, auth_manager):

        _STATIC_URL_PATH = "/static"
        middlewares = auth_manager.get_jwt_refresh_middleware()
        assert middlewares == [(KeycloakJWTMiddleware, {"skip_path_prefixes": (f"{_STATIC_URL_PATH}/",)})]

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="get_fastapi_middleware was added in 3.3.0")
    def test_get_fastapi_middleware(self, auth_manager):
        middlewares = auth_manager.get_fastapi_middlewares()
        if not hasattr(BaseAuthManager, "get_jwt_refresh_middleware"):
            from airflow.providers.keycloak.auth_manager.middleware import KeycloakJWTMiddleware

            _STATIC_URL_PATH = "/static"
            assert middlewares == [(KeycloakJWTMiddleware, {"skip_path_prefixes": (f"{_STATIC_URL_PATH}/",)})]
        else:
            assert middlewares == []

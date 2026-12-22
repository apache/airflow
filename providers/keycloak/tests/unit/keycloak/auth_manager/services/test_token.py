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
import time
from functools import partial
from unittest.mock import Mock, call, create_autospec, patch

import fastapi
import jwt
import pytest
import time_machine
from keycloak import KeycloakAuthenticationError, KeycloakOpenID
from keycloak.exceptions import KeycloakConnectionError, KeycloakGetError, KeycloakPostError

from airflow.providers.keycloak.auth_manager.exceptions import AuthManagerRefreshTokenExpiredException
from airflow.providers.keycloak.auth_manager.keycloak_auth_manager import KeycloakAuthManager
from airflow.providers.keycloak.auth_manager.services.token import (
    _find_oauth_error,
    create_client_credentials_token,
    create_jwt_federated_token,
    create_token_for,
    create_token_from_authorization_code,
    create_token_from_device_code,
    is_cli_loopback_redirect_uri,
    refresh_cli_token,
    start_device_authorization,
)
from airflow.providers.keycloak.auth_manager.user import KeycloakAuthManagerUser

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_7_PLUS


def _revoke_token(token: str) -> None:
    """Stand-in for ``BaseAuthManager.revoke_token``, which only exists from Airflow 3.2."""


class TestTokenService:
    token = "token"
    test_username = "test_user"
    test_password = "test_pass"
    test_access_token = "access_token"
    test_refresh_token = "refresh_token"

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token(self, mock_get_keycloak_client, mock_get_auth_manager):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": self.test_access_token,
            "refresh_token": self.test_refresh_token,
        }
        mock_keycloak_client.userinfo.return_value = {"sub": "sub", "preferred_username": "username"}
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_api_jwt.return_value = self.token

        assert create_token_for(username=self.test_username, password=self.test_password) == self.token
        # API tokens must be minted with the Keycloak JWTs in their claims, since a
        # header-authenticated client sends no cookies to supply them.
        mock_auth_manager.generate_api_jwt.assert_called_once()
        mock_auth_manager.generate_jwt.assert_not_called()
        mock_keycloak_client.token.assert_called_once_with(self.test_username, self.test_password)
        mock_keycloak_client.userinfo.assert_called_once_with(self.test_access_token)

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_without_refresh_token(self, mock_get_keycloak_client, mock_get_auth_manager):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": self.test_access_token,
            # no refresh_token key, simulates Keycloak with "Use Refresh Tokens" disabled
        }
        mock_keycloak_client.userinfo.return_value = {"sub": "sub", "preferred_username": "username"}
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_api_jwt.return_value = self.token

        assert create_token_for(username=self.test_username, password=self.test_password) == self.token
        mock_auth_manager.generate_api_jwt.assert_called_once()
        user = mock_auth_manager.generate_api_jwt.call_args[0][0]
        assert user.access_token == self.test_access_token
        assert user.refresh_token is None

    @pytest.mark.parametrize(
        ("error", "oauth_error", "description", "log_level"),
        [
            pytest.param(
                KeycloakAuthenticationError(
                    "Unauthorized",
                    response_code=401,
                    response_body=b'{"error":"invalid_grant","error_description":"Invalid user credentials"}',
                ),
                "invalid_grant",
                "Invalid user credentials",
                logging.WARNING,
                id="wrong-password",
            ),
            pytest.param(
                KeycloakPostError(
                    "Bad request",
                    response_code=400,
                    response_body=b'{"error":"invalid_grant","error_description":"Account disabled"}',
                ),
                "invalid_grant",
                "Account disabled",
                logging.WARNING,
                id="account-disabled",
            ),
            pytest.param(
                KeycloakAuthenticationError(
                    "Unauthorized",
                    response_code=401,
                    response_body=(
                        b'{"error":"unauthorized_client",'
                        b'"error_description":"Invalid client or Invalid client credentials"}'
                    ),
                ),
                "unauthorized_client",
                "Invalid client or Invalid client credentials",
                logging.ERROR,
                id="wrong-client-secret",
            ),
            pytest.param(
                KeycloakAuthenticationError(
                    "Unauthorized",
                    response_code=401,
                    response_body=(
                        b'{"error":"invalid_client",'
                        b'"error_description":"Invalid client or Invalid client credentials"}'
                    ),
                ),
                "invalid_client",
                "Invalid client or Invalid client credentials",
                logging.ERROR,
                id="unknown-client-id",
            ),
            pytest.param(
                KeycloakPostError(
                    "Not found", response_code=404, response_body=b'{"error":"Realm does not exist"}'
                ),
                "Realm does not exist",
                None,
                logging.ERROR,
                id="wrong-realm",
            ),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.log", spec=logging.Logger)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_rejected(
        self, mock_get_keycloak_client, mock_log, error, oauth_error, description, log_level
    ):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.token.side_effect = error

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_for(username=self.test_username, password=self.test_password)

        assert exc_info.value.status_code == 403
        assert exc_info.value.detail == "Invalid credentials"
        assert mock_log.mock_calls == [
            call.log(
                log_level,
                "Keycloak rejected the request (%s, response code %s, error %s, description %s)",
                type(error).__name__,
                error.response_code,
                oauth_error,
                description,
            )
        ]

    @pytest.mark.parametrize(
        ("failing_call", "error"),
        [
            pytest.param("token", KeycloakConnectionError("Can't connect"), id="token-unreachable"),
            pytest.param("token", KeycloakPostError("Unavailable", response_code=503), id="token-5xx"),
            pytest.param("userinfo", KeycloakConnectionError("Can't connect"), id="userinfo-unreachable"),
            pytest.param("userinfo", KeycloakGetError("Unavailable", response_code=502), id="userinfo-5xx"),
        ],
    )
    @conf_vars({("api_auth", "jwt_expiration_time"): "10"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.log", spec=logging.Logger)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_keycloak_down(
        self, mock_get_keycloak_client, mock_get_auth_manager, mock_log, failing_call, error
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": self.test_access_token}
        getattr(mock_keycloak_client, failing_call).side_effect = error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_for(username=self.test_username, password=self.test_password)

        assert exc_info.value.status_code == 503
        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()
        mock_log.warning.assert_called_once_with(
            "Keycloak is unavailable (%s, response code %s)", type(error).__name__, error.response_code
        )

    @conf_vars({("api_auth", "jwt_expiration_time"): "10"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_requires_preferred_username(self, mock_get_keycloak_client, mock_get_auth_manager):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": self.test_access_token}
        mock_keycloak_client.userinfo.return_value = {"sub": "sub", "clientId": "client"}
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(KeyError, match="preferred_username"):
            create_token_for(username=self.test_username, password=self.test_password)

        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()

    @pytest.mark.parametrize(
        ("userinfo", "expected_name"),
        [
            pytest.param({"sub": "sub", "clientId": "client"}, "client", id="client_id"),
            pytest.param({"sub": "sub"}, "service-account", id="default"),
        ],
    )
    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "test_client",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_client_credentials_name_fallback(
        self, mock_get_keycloak_client, mock_get_auth_manager, userinfo, expected_name
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": self.test_access_token}
        mock_keycloak_client.userinfo.return_value = userinfo
        mock_get_keycloak_client.return_value = mock_keycloak_client

        create_client_credentials_token(client_id="test_client", client_secret="test_secret")

        user = mock_get_auth_manager.return_value.generate_api_jwt.call_args.args[0]
        assert user.get_name() == expected_name

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "test_client",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_client_credentials(self, mock_get_keycloak_client, mock_get_auth_manager):
        test_client_id = "test_client"
        test_client_secret = "test_secret"
        test_access_token = "access_token"

        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {
            "access_token": test_access_token,
        }
        mock_keycloak_client.userinfo.return_value = {
            "sub": "service-account-sub",
            "preferred_username": "service-account-test_client",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_api_jwt.return_value = self.token

        result = create_client_credentials_token(client_id=test_client_id, client_secret=test_client_secret)

        assert result == self.token
        mock_get_keycloak_client.assert_called_once_with(
            client_id=test_client_id, client_secret=test_client_secret
        )
        mock_keycloak_client.token.assert_called_once_with(grant_type="client_credentials")
        mock_keycloak_client.userinfo.assert_called_once_with(test_access_token)

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "invalid_client",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_client_credentials_with_invalid_credentials(self, mock_get_keycloak_client):
        test_client_id = "invalid_client"
        test_client_secret = "invalid_secret"

        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.side_effect = KeycloakAuthenticationError()
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_client_credentials_token(client_id=test_client_id, client_secret=test_client_secret)

        assert exc_info.value.status_code == 403
        assert "Client credentials authentication failed" in exc_info.value.detail

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_client_credentials_rejects_other_client(self, mock_get_keycloak_client):
        """Only the client Airflow is configured with may exchange credentials for a token."""
        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_client_credentials_token(
                client_id="some_other_realm_client", client_secret="its_own_valid_secret"
            )

        assert exc_info.value.status_code == 403
        # No exchange is attempted: the credentials are never sent to Keycloak, so the
        # endpoint cannot be used to test whether another client's secret is valid.
        mock_get_keycloak_client.assert_not_called()

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_client_credentials_rejection_is_indistinguishable(self, mock_get_keycloak_client):
        """A wrong client id and a wrong secret must not be tellable apart."""
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.side_effect = KeycloakAuthenticationError()
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as wrong_secret:
            create_client_credentials_token(client_id="airflow", client_secret="wrong")
        with pytest.raises(fastapi.exceptions.HTTPException) as wrong_client:
            create_client_credentials_token(client_id="other", client_secret="wrong")

        assert wrong_secret.value.status_code == wrong_client.value.status_code
        assert wrong_secret.value.detail == wrong_client.value.detail

    @pytest.mark.parametrize(
        ("failing_call", "error"),
        [
            pytest.param("token", KeycloakConnectionError("Can't connect"), id="token-unreachable"),
            pytest.param("token", KeycloakPostError("Unavailable", response_code=503), id="token-5xx"),
            pytest.param("userinfo", KeycloakGetError("Unavailable", response_code=502), id="userinfo-5xx"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "client_id"): "airflow"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_client_credentials_keycloak_down(
        self, mock_get_keycloak_client, mock_get_auth_manager, failing_call, error
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": self.test_access_token}
        getattr(mock_keycloak_client, failing_call).side_effect = error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_client_credentials_token(client_id="airflow", client_secret="secret")

        assert exc_info.value.status_code == 503
        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()


class TestCreateJwtFederatedToken:
    token = "token"
    test_assertion = "assertion"
    test_access_token = "assertion"

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
            ("keycloak_auth_manager", "jwt_federated_client_ids"): "team-platform-admin-sa, other-sa",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token(
        self, mock_jwks_client_cls, mock_jwt_decode, mock_get_keycloak_client, mock_get_auth_manager
    ):
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.return_value = {
            "sub": "service-account-sub",
            "azp": "team-platform-admin-sa",
            "aud": ["airflow"],
        }
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.userinfo.return_value = {
            "sub": "service-account-sub",
            "preferred_username": "service-account-team-platform-admin-sa",
        }
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_auth_manager = Mock(spec=KeycloakAuthManager)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.generate_api_jwt.return_value = self.token

        result = create_jwt_federated_token(assertion=self.test_assertion)

        assert result == self.token
        mock_jwt_decode.assert_called_once_with(
            self.test_assertion,
            "fake-key",
            algorithms=["RS256"],
            audience="airflow",
            issuer="https://keycloak.example.com/realms/airflow",
        )
        mock_keycloak_client.userinfo.assert_called_once_with(self.test_assertion)
        mock_auth_manager.generate_api_jwt.assert_called_once()

    @pytest.mark.parametrize(
        ("userinfo", "expected_name"),
        [
            pytest.param({"sub": "sub", "clientId": "client"}, "client", id="client_id"),
            pytest.param({"sub": "sub"}, "service-account", id="default"),
        ],
    )
    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
            ("keycloak_auth_manager", "jwt_federated_client_ids"): "team-platform-admin-sa",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_name_fallback(
        self,
        mock_jwks_client_cls,
        mock_jwt_decode,
        mock_get_keycloak_client,
        mock_get_auth_manager,
        userinfo,
        expected_name,
    ):
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.return_value = {"azp": "team-platform-admin-sa", "aud": ["airflow"]}
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.userinfo.return_value = userinfo
        mock_get_keycloak_client.return_value = mock_keycloak_client

        create_jwt_federated_token(assertion=self.test_assertion)

        user = mock_get_auth_manager.return_value.generate_api_jwt.call_args.args[0]
        assert user.get_name() == expected_name

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
            ("keycloak_auth_manager", "jwt_federated_client_ids"): "team-platform-admin-sa",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_invalid_signature(
        self, mock_jwks_client_cls, mock_jwt_decode, mock_get_keycloak_client
    ):
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.side_effect = jwt.InvalidSignatureError()

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_jwt_federated_token(assertion=self.test_assertion)

        assert exc_info.value.status_code == 403

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
            ("keycloak_auth_manager", "jwt_federated_client_ids"): "other-sa",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_client_not_allowlisted(
        self, mock_jwks_client_cls, mock_jwt_decode, mock_get_keycloak_client
    ):
        """A validly-signed token for an un-allow-listed client must still be rejected."""
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.return_value = {
            "sub": "service-account-sub",
            "azp": "team-platform-admin-sa",
            "aud": ["airflow"],
        }

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_jwt_federated_token(assertion=self.test_assertion)

        assert exc_info.value.status_code == 403
        # No userinfo call is made once the client is rejected.
        mock_get_keycloak_client.assert_not_called()

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_allowlist_unset_fails_closed(
        self, mock_jwks_client_cls, mock_jwt_decode, mock_get_keycloak_client
    ):
        """An unconfigured jwt_federated_client_ids denies every caller, not just none."""
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.return_value = {
            "sub": "service-account-sub",
            "azp": "team-platform-admin-sa",
            "aud": ["airflow"],
        }

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_jwt_federated_token(assertion=self.test_assertion)

        assert exc_info.value.status_code == 403
        mock_get_keycloak_client.assert_not_called()

    @pytest.mark.parametrize(
        "userinfo_error",
        [
            KeycloakAuthenticationError(),
            KeycloakGetError(response_code=403, response_body=b""),
        ],
    )
    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
            ("keycloak_auth_manager", "jwt_federated_client_ids"): "team-platform-admin-sa",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_userinfo_rejected(
        self, mock_jwks_client_cls, mock_jwt_decode, mock_get_keycloak_client, userinfo_error
    ):
        """A Keycloak userinfo rejection returns a generic invalid-assertion response."""
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.return_value = {
            "sub": "service-account-sub",
            "azp": "team-platform-admin-sa",
            "aud": ["airflow"],
        }
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.userinfo.side_effect = userinfo_error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_jwt_federated_token(assertion=self.test_assertion)

        assert exc_info.value.status_code == 403

    @pytest.mark.parametrize(
        "userinfo_error",
        [
            pytest.param(KeycloakConnectionError("Can't connect"), id="unreachable"),
            pytest.param(KeycloakGetError("Unavailable", response_code=503), id="5xx"),
        ],
    )
    @conf_vars(
        {
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
            ("keycloak_auth_manager", "jwt_federated_client_ids"): "team-platform-admin-sa",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.jwt.decode", autospec=True)
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_userinfo_keycloak_down(
        self,
        mock_jwks_client_cls,
        mock_jwt_decode,
        mock_get_keycloak_client,
        mock_get_auth_manager,
        userinfo_error,
    ):
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.return_value = Mock(
            spec=jwt.PyJWK, key="fake-key"
        )
        mock_jwt_decode.return_value = {"sub": "sub", "azp": "team-platform-admin-sa", "aud": ["airflow"]}
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.userinfo.side_effect = userinfo_error

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_jwt_federated_token(assertion=self.test_assertion)

        assert exc_info.value.status_code == 503
        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()

    @conf_vars(
        {
            ("keycloak_auth_manager", "client_id"): "airflow",
            ("keycloak_auth_manager", "realm"): "airflow",
            ("keycloak_auth_manager", "server_url"): "https://keycloak.example.com",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token._get_jwks_client", autospec=True)
    def test_create_jwt_federated_token_jwks_keycloak_down(self, mock_jwks_client_cls):
        mock_jwks_client_cls.return_value.get_signing_key_from_jwt.side_effect = (
            jwt.PyJWKClientConnectionError("Fail to fetch data from the url")
        )

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_jwt_federated_token(assertion=self.test_assertion)

        assert exc_info.value.status_code == 503


class TestCliLoopbackRedirectUri:
    @pytest.mark.parametrize(
        ("redirect_uri", "expected"),
        [
            ("http://127.0.0.1:53682/callback", True),
            ("http://[::1]:53682/callback", True),
            ("http://127.0.0.1/callback", False),
            ("http://localhost:53682/callback", False),
            ("https://127.0.0.1:53682/callback", False),
            ("http://evil.example.com:53682/callback", False),
            ("http://user@127.0.0.1:53682/callback", False),
            # Userinfo whose username is empty still leaves a loopback ``hostname``
            ("http://:x&code_challenge=evil&code_challenge_method=plain@127.0.0.1:5/callback", False),
            ("http://127.0.0.1:53682/other", False),
            ("http://127.0.0.1:53682/callback?next=x", False),
            ("http://127.0.0.1:53682/callback#x", False),
            ("http://127.0.0.1:99999/callback", False),
        ],
    )
    def test_is_cli_loopback_redirect_uri(self, redirect_uri, expected):
        assert is_cli_loopback_redirect_uri(redirect_uri) is expected


CLI_EXPIRATION = 3600


class TestCliTokenService:
    token = "token"
    redirect_uri = "http://127.0.0.1:53682/callback"
    code_verifier = "v" * 43

    @staticmethod
    def cli_token(expires_in: int) -> str:
        """Build a CLI token expiring ``expires_in`` seconds from now; negative values are past."""
        return jwt.encode({"exp": int(time.time()) + expires_in}, "secret", algorithm="HS256")

    @pytest.mark.parametrize(
        ("tokens", "expected_refresh_token"),
        [
            pytest.param(
                {"access_token": "access", "refresh_token": "refresh"}, "refresh", id="with_refresh"
            ),
            # Keycloak clients with "Use Refresh Tokens" disabled return no refresh_token
            pytest.param({"access_token": "access"}, None, id="without_refresh"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_authorization_code(
        self, mock_get_keycloak_client, mock_get_auth_manager, tokens, expected_refresh_token
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = tokens
        mock_keycloak_client.userinfo.return_value = {"sub": "sub", "preferred_username": "username"}
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_get_auth_manager.return_value.generate_api_jwt.return_value = self.token

        token = create_token_from_authorization_code(
            "code", self.code_verifier, self.redirect_uri, expiration_time_in_seconds=10
        )

        assert token == self.token
        mock_keycloak_client.token.assert_called_once_with(
            grant_type="authorization_code",
            code="code",
            redirect_uri=self.redirect_uri,
            code_verifier=self.code_verifier,
            scope="openid",
        )
        user = mock_get_auth_manager.return_value.generate_api_jwt.call_args.args[0]
        assert (user.get_id(), user.access_token, user.refresh_token) == (
            "sub",
            "access",
            expected_refresh_token,
        )
        mock_get_auth_manager.return_value.generate_api_jwt.assert_called_once_with(
            user, expiration_time_in_seconds=10
        )

    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_authorization_code_requires_preferred_username(
        self, mock_get_keycloak_client, mock_get_auth_manager
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": "access"}
        mock_keycloak_client.userinfo.return_value = {"sub": "sub", "clientId": "client"}
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(KeyError, match="preferred_username"):
            create_token_from_authorization_code(
                "code", self.code_verifier, self.redirect_uri, expiration_time_in_seconds=10
            )

        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()

    @pytest.mark.parametrize(
        ("enabled", "redirect_uri", "expected_detail"),
        [
            (
                "False",
                "http://127.0.0.1:53682/callback",
                "The authorization_code grant is not enabled for command-line clients",
            ),
            ("True", "https://evil.example.com/callback", "Invalid redirect_uri"),
        ],
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_authorization_code_rejected(
        self, mock_get_keycloak_client, enabled, redirect_uri, expected_detail
    ):
        with conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): enabled}):
            with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
                create_token_from_authorization_code(
                    "code", self.code_verifier, redirect_uri, expiration_time_in_seconds=10
                )

        assert exc_info.value.status_code == 400
        assert exc_info.value.detail == expected_detail
        mock_get_keycloak_client.assert_not_called()

    @pytest.mark.parametrize(
        ("error", "expected_status"),
        [
            pytest.param(KeycloakPostError("invalid_grant", response_code=400), 403, id="invalid-code"),
            pytest.param(KeycloakConnectionError("Can't connect to server"), 503, id="keycloak-down"),
            pytest.param(KeycloakPostError("Unavailable", response_code=503), 503, id="keycloak-5xx"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_authorization_code_keycloak_error(
        self, mock_get_keycloak_client, error, expected_status
    ):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.token.side_effect = error

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_from_authorization_code(
                "code", self.code_verifier, self.redirect_uri, expiration_time_in_seconds=10
            )

        assert exc_info.value.status_code == expected_status

    @pytest.mark.parametrize(
        ("response_body", "expected_oauth_error", "expected_description", "log_level"),
        [
            pytest.param(
                b'{"error": "unauthorized_client", "error_description": "Invalid client secret"}',
                "unauthorized_client",
                "Invalid client secret",
                logging.ERROR,
                id="oauth-error",
            ),
            pytest.param(b"<html>Bad request</html>", None, None, logging.WARNING, id="not-json"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.log", spec=logging.Logger)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_authorization_code_rejected_logs_keycloak_error(
        self,
        mock_get_keycloak_client,
        mock_log,
        response_body,
        expected_oauth_error,
        expected_description,
        log_level,
    ):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.token.side_effect = KeycloakPostError(
            "Bad request", response_code=401, response_body=response_body
        )

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_from_authorization_code(
                "code", self.code_verifier, self.redirect_uri, expiration_time_in_seconds=10
            )

        assert exc_info.value.status_code == 403
        assert exc_info.value.detail == "Invalid authorization code"
        assert mock_log.mock_calls == [
            call.log(
                log_level,
                "Keycloak rejected the request (%s, response code %s, error %s, description %s)",
                "KeycloakPostError",
                401,
                expected_oauth_error,
                expected_description,
            )
        ]

    @conf_vars({("keycloak_auth_manager", "cli_authorization_code_enabled"): "True"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(KeycloakConnectionError("Can't connect to server"), id="unreachable"),
            pytest.param(KeycloakGetError("Unavailable", response_code=503), id="server-error"),
        ],
    )
    def test_create_token_from_authorization_code_userinfo_keycloak_down(
        self, mock_get_keycloak_client, mock_get_auth_manager, error
    ):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": "access"}
        mock_keycloak_client.userinfo.side_effect = error
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_from_authorization_code(
                "code", self.code_verifier, self.redirect_uri, expiration_time_in_seconds=10
            )

        assert exc_info.value.status_code == 503
        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()

    @staticmethod
    def mock_auth_manager(mock_get_auth_manager, refresh_token: str | None = "old_refresh") -> Mock:
        auth_manager = Mock(spec=KeycloakAuthManager)
        # BaseAuthManager.revoke_token only exists from Airflow 3.2, so the spec lacks it before.
        auth_manager.revoke_token = create_autospec(_revoke_token)
        auth_manager.get_user_from_token.return_value = KeycloakAuthManagerUser(
            user_id="sub", name="username", access_token="old_access", refresh_token=refresh_token
        )
        auth_manager.generate_api_jwt.return_value = TestCliTokenService.token
        mock_get_auth_manager.return_value = auth_manager
        return auth_manager

    @patch("airflow.providers.keycloak.auth_manager.services.token.AIRFLOW_V_3_2_PLUS", False)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_before_airflow_3_2_does_not_revoke(self, mock_get_auth_manager):
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)
        auth_manager.refresh_tokens.return_value = {"access_token": "new_access"}

        assert (
            refresh_cli_token(self.cli_token(expires_in=600), expiration_time_in_seconds=CLI_EXPIRATION)
            == self.token
        )

        auth_manager.revoke_token.assert_not_called()

    @pytest.mark.parametrize(
        ("expires_in", "expected_expiration"),
        [
            pytest.param(600, 600, id="whole-minutes"),
            pytest.param(659, 600, id="rounded-down-to-the-minute"),
            pytest.param(59, 59, id="last-minute"),
            pytest.param(86400, CLI_EXPIRATION, id="capped-at-cli-lifetime"),
        ],
    )
    @time_machine.travel("2026-01-01 00:00:00", tick=False)
    @patch("airflow.providers.keycloak.auth_manager.services.token.AIRFLOW_V_3_2_PLUS", True)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_never_extends_original_expiry(
        self, mock_get_auth_manager, expires_in, expected_expiration
    ):
        old_token = self.cli_token(expires_in=expires_in)
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)
        auth_manager.refresh_tokens.return_value = {
            "access_token": "new_access",
            "refresh_token": "new_refresh",
        }

        assert refresh_cli_token(old_token, expiration_time_in_seconds=CLI_EXPIRATION) == self.token

        user = auth_manager.generate_api_jwt.call_args.args[0]
        auth_manager.refresh_tokens.assert_called_once_with(user=user)
        assert (user.access_token, user.refresh_token) == ("new_access", "new_refresh")
        auth_manager.generate_api_jwt.assert_called_once_with(
            user, expiration_time_in_seconds=expected_expiration
        )
        auth_manager.revoke_token.assert_called_once_with(old_token)

    @time_machine.travel("2026-01-01 00:00:00", tick=False)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_keeps_refresh_token_keycloak_did_not_replace(self, mock_get_auth_manager):
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)
        auth_manager.refresh_tokens.return_value = {"access_token": "new_access"}

        assert (
            refresh_cli_token(self.cli_token(expires_in=600), expiration_time_in_seconds=CLI_EXPIRATION)
            == self.token
        )

        user = auth_manager.generate_api_jwt.call_args.args[0]
        assert (user.access_token, user.refresh_token) == ("new_access", "old_refresh")

    @pytest.mark.parametrize(
        "get_user_from_token",
        [
            pytest.param({"side_effect": jwt.ExpiredSignatureError()}, id="expired"),
            pytest.param({"side_effect": jwt.InvalidTokenError("Token has been revoked")}, id="revoked"),
            pytest.param({"return_value": None}, id="no-keycloak-tokens"),
        ],
    )
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_rejected(self, mock_get_auth_manager, get_user_from_token):
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)
        auth_manager.get_user_from_token.configure_mock(**get_user_from_token)

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            refresh_cli_token(self.token, expiration_time_in_seconds=CLI_EXPIRATION)

        assert exc_info.value.status_code == 403
        auth_manager.refresh_tokens.assert_not_called()
        auth_manager.revoke_token.assert_not_called()

    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_without_refresh_token(self, mock_get_auth_manager):
        auth_manager = self.mock_auth_manager(mock_get_auth_manager, refresh_token=None)

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            refresh_cli_token(self.token, expiration_time_in_seconds=CLI_EXPIRATION)

        assert exc_info.value.status_code == 400
        assert "without a refresh token" in exc_info.value.detail
        auth_manager.refresh_tokens.assert_not_called()

    @time_machine.travel("2026-01-01 00:00:00", tick=False)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_within_leeway_of_expiry(self, mock_get_auth_manager):
        """A token [api_auth] jwt_leeway still accepts must not refresh into a negative lifetime."""
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            refresh_cli_token(self.cli_token(expires_in=-5), expiration_time_in_seconds=CLI_EXPIRATION)

        assert exc_info.value.status_code == 403
        auth_manager.refresh_tokens.assert_not_called()

    @pytest.mark.parametrize(
        ("refresh_tokens", "expected_status"),
        [
            pytest.param(
                {"side_effect": AuthManagerRefreshTokenExpiredException("invalid_grant")},
                403,
                id="session-expired",
            ),
            # Airflow before 3.1.7 has no AuthManagerRefreshTokenExpiredException
            pytest.param({"return_value": {}}, 403, id="session-expired-before-3-1-7"),
        ],
    )
    @time_machine.travel("2026-01-01 00:00:00", tick=False)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_keycloak_refresh_fails(
        self, mock_get_auth_manager, refresh_tokens, expected_status
    ):
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)
        auth_manager.refresh_tokens.configure_mock(**refresh_tokens)

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            refresh_cli_token(self.cli_token(expires_in=600), expiration_time_in_seconds=CLI_EXPIRATION)

        assert exc_info.value.status_code == expected_status
        auth_manager.generate_api_jwt.assert_not_called()
        auth_manager.revoke_token.assert_not_called()

    @pytest.mark.parametrize(
        ("error", "expected_status"),
        [
            pytest.param(KeycloakPostError("invalid_grant", response_code=400), 403, id="session-ended"),
            pytest.param(KeycloakConnectionError("Can't connect"), 503, id="unreachable"),
            # Before Airflow 3.1.7, refresh_tokens returns {} for every Keycloak error it gets back.
            pytest.param(
                KeycloakPostError("Down", response_code=503), 503 if AIRFLOW_V_3_1_7_PLUS else 403, id="5xx"
            ),
        ],
    )
    @time_machine.travel("2026-01-01 00:00:00", tick=False)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    def test_refresh_cli_token_keycloak_error(self, mock_get_auth_manager, error, expected_status):
        auth_manager = self.mock_auth_manager(mock_get_auth_manager)
        auth_manager.get_keycloak_client.return_value.refresh_token.side_effect = error
        auth_manager.refresh_tokens = partial(KeycloakAuthManager.refresh_tokens, auth_manager)

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            refresh_cli_token(self.cli_token(expires_in=600), expiration_time_in_seconds=CLI_EXPIRATION)

        assert exc_info.value.status_code == expected_status
        auth_manager.generate_api_jwt.assert_not_called()


def _keycloak_oauth_error(error: str) -> KeycloakPostError:
    return KeycloakPostError(
        error, response_code=400, response_body=f'{{"error": "{error}", "error_description": "x"}}'.encode()
    )


class TestDeviceCodeService:
    @pytest.mark.parametrize(
        ("error", "expected"),
        [
            pytest.param(_keycloak_oauth_error("slow_down"), "slow_down", id="oauth-error"),
            pytest.param(
                KeycloakPostError("x", response_code=400, response_body=b"not json"), None, id="text"
            ),
            pytest.param(KeycloakPostError("x", response_code=400, response_body=b"[1]"), None, id="list"),
            pytest.param(
                KeycloakPostError("x", response_code=400, response_body=b'{"error": 1}'), None, id="int"
            ),
            pytest.param(KeycloakConnectionError("Can't connect to server"), None, id="no-body"),
        ],
    )
    def test_find_oauth_error(self, error, expected):
        assert _find_oauth_error(error) == expected

    @conf_vars({("keycloak_auth_manager", "cli_device_code_enabled"): "True"})
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_start_device_authorization(self, mock_get_keycloak_client):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.device.return_value = {"device_code": "device"}

        assert start_device_authorization() == {"device_code": "device"}
        mock_get_keycloak_client.return_value.device.assert_called_once_with(scope="openid")

    @pytest.mark.parametrize(
        ("error", "expected_status"),
        [
            pytest.param(_keycloak_oauth_error("unauthorized_client"), 500, id="grant-off-in-keycloak"),
            pytest.param(KeycloakConnectionError("Can't connect to server"), 503, id="keycloak-down"),
            pytest.param(KeycloakPostError("Unavailable", response_code=503), 503, id="keycloak-5xx"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_device_code_enabled"): "True"})
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_start_device_authorization_keycloak_error(
        self, mock_get_keycloak_client, error, expected_status
    ):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.device.side_effect = error

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            start_device_authorization()

        assert exc_info.value.status_code == expected_status

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(start_device_authorization, id="start"),
            pytest.param(partial(create_token_from_device_code, "device", 10), id="token"),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_device_code_enabled"): "False"})
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_device_code_disabled(self, mock_get_keycloak_client, call):
        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            call()

        assert exc_info.value.status_code == 400
        assert exc_info.value.detail == "Device code login is not enabled for command-line clients"
        mock_get_keycloak_client.assert_not_called()

    @conf_vars({("keycloak_auth_manager", "cli_device_code_enabled"): "True"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_device_code(self, mock_get_keycloak_client, mock_get_auth_manager):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": "access", "refresh_token": "refresh"}
        mock_keycloak_client.userinfo.return_value = {"sub": "sub", "preferred_username": "username"}
        mock_get_keycloak_client.return_value = mock_keycloak_client
        mock_get_auth_manager.return_value.generate_api_jwt.return_value = "token"

        assert create_token_from_device_code("device", expiration_time_in_seconds=10) == "token"

        mock_keycloak_client.token.assert_called_once_with(
            grant_type="urn:ietf:params:oauth:grant-type:device_code", device_code="device", scope="openid"
        )
        user = mock_get_auth_manager.return_value.generate_api_jwt.call_args.args[0]
        assert (user.get_id(), user.get_name(), user.access_token, user.refresh_token) == (
            "sub",
            "username",
            "access",
            "refresh",
        )
        mock_get_auth_manager.return_value.generate_api_jwt.assert_called_once_with(
            user, expiration_time_in_seconds=10
        )

    @pytest.mark.parametrize(
        ("error", "expected_status", "expected_detail"),
        [
            pytest.param(
                _keycloak_oauth_error("authorization_pending"), 400, "authorization_pending", id="pending"
            ),
            pytest.param(_keycloak_oauth_error("slow_down"), 400, "slow_down", id="slow-down"),
            pytest.param(_keycloak_oauth_error("access_denied"), 400, "access_denied", id="denied"),
            pytest.param(_keycloak_oauth_error("expired_token"), 400, "expired_token", id="expired"),
            pytest.param(_keycloak_oauth_error("invalid_grant"), 403, "Invalid device code", id="invalid"),
            pytest.param(
                _keycloak_oauth_error("unauthorized_client"),
                500,
                "Keycloak refused the device code token request",
                id="grant-off-in-keycloak",
            ),
            pytest.param(
                KeycloakAuthenticationError("unauthorized", response_code=401),
                500,
                "Keycloak refused the device code token request",
                id="client-auth-failed",
            ),
            pytest.param(
                KeycloakConnectionError("Can't connect to server"), 503, "Keycloak is unavailable", id="down"
            ),
            pytest.param(
                KeycloakPostError("Unavailable", response_code=503), 503, "Keycloak is unavailable", id="5xx"
            ),
        ],
    )
    @conf_vars({("keycloak_auth_manager", "cli_device_code_enabled"): "True"})
    @patch("airflow.providers.keycloak.auth_manager.services.token.log", spec=logging.Logger)
    @patch("airflow.providers.keycloak.auth_manager.services.token.get_auth_manager", autospec=True)
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_device_code_keycloak_error(
        self,
        mock_get_keycloak_client,
        mock_get_auth_manager,
        mock_log,
        error,
        expected_status,
        expected_detail,
    ):
        mock_get_keycloak_client.return_value = Mock(spec=KeycloakOpenID)
        mock_get_keycloak_client.return_value.token.side_effect = error

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_from_device_code("device", expiration_time_in_seconds=10)

        assert (exc_info.value.status_code, exc_info.value.detail) == (expected_status, expected_detail)
        mock_get_auth_manager.return_value.generate_api_jwt.assert_not_called()
        assert mock_log.error.called is (expected_status == 500)

    @conf_vars({("keycloak_auth_manager", "cli_device_code_enabled"): "True"})
    @patch(
        "airflow.providers.keycloak.auth_manager.services.token.KeycloakAuthManager.get_keycloak_client",
        autospec=True,
    )
    def test_create_token_from_device_code_userinfo_keycloak_down(self, mock_get_keycloak_client):
        mock_keycloak_client = Mock(spec=KeycloakOpenID)
        mock_keycloak_client.token.return_value = {"access_token": "access"}
        mock_keycloak_client.userinfo.side_effect = KeycloakConnectionError("Can't connect to server")
        mock_get_keycloak_client.return_value = mock_keycloak_client

        with pytest.raises(fastapi.exceptions.HTTPException) as exc_info:
            create_token_from_device_code("device", expiration_time_in_seconds=10)

        assert exc_info.value.status_code == 503

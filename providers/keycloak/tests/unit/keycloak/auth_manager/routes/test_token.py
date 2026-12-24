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

from unittest.mock import patch

import fastapi
import pytest

from airflow.api_fastapi.app import AUTH_MANAGER_FASTAPI_APP_PREFIX

from tests_common.test_utils.config import conf_vars


class TestTokenRouter:
    token = "token"
    token_body_dict = {"username": "username", "password": "password"}

    @pytest.mark.parametrize(
        "body",
        [
            {"username": "username", "password": "password"},
            {"grant_type": "password", "username": "username", "password": "password"},
        ],
    )
    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.datamodels.token.create_token_for", autospec=True)
    def test_create_token_password_grant(self, mock_create_token_for, client, body):
        mock_create_token_for.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token",
            json=body,
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}

    @conf_vars(
        {
            ("api_auth", "jwt_cli_expiration_time"): "10",
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch("airflow.providers.keycloak.auth_manager.datamodels.token.create_token_for", autospec=True)
    def test_create_token_cli(self, mock_create_token_for, client):
        mock_create_token_for.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli",
            json=self.token_body_dict,
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.datamodels.token.create_client_credentials_token",
        autospec=True,
    )
    def test_create_token_client_credentials(self, mock_create_client_credentials_token, client):
        mock_create_client_credentials_token.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token",
            json={
                "grant_type": "client_credentials",
                "client_id": "client_id",
                "client_secret": "client_secret",
            },
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}
        mock_create_client_credentials_token.assert_called_once_with(
            "client_id", "client_secret", expiration_time_in_seconds=10
        )

    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.datamodels.token.create_jwt_federated_token", autospec=True
    )
    def test_create_token_jwt_bearer_grant(self, mock_create_jwt_federated_token, client):
        mock_create_jwt_federated_token.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token",
            json={
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": "a-keycloak-access-token",
            },
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}
        mock_create_jwt_federated_token.assert_called_once_with(
            "a-keycloak-access-token", expiration_time_in_seconds=10
        )

    @pytest.mark.parametrize(
        "body",
        [
            {"client_id": "client_id", "client_secret": "client_secret"},
            {"grant_type": "password", "client_id": "client_id", "client_secret": "client_secret"},
            {"grant_type": "password", "client_id": "client_id", "password": "password"},
            {"grant_type": "password", "username": "username", "client_secret": "client_secret"},
            {"grant_type": "client_credentials", "username": "username", "password": "password"},
            {"grant_type": "client_credentials", "client_id": "client_id", "password": "password"},
            {"grant_type": "client_credentials", "username": "username", "client_secret": "client_secret"},
            {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer"},
            {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "username": "username"},
            # A body that is valid JSON but not an object reaches the grant_type default
            "username",
            ["username"],
            1,
        ],
    )
    @conf_vars(
        {
            ("api_auth", "jwt_expiration_time"): "10",
        }
    )
    @patch(
        "airflow.providers.keycloak.auth_manager.datamodels.token.create_client_credentials_token",
        autospec=True,
    )
    def test_create_token_invalid_body(self, mock_create_client_credentials_token, client, body):
        mock_create_client_credentials_token.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token",
            json=body,
        )

        assert response.status_code == 422
        mock_create_client_credentials_token.assert_not_called()

    @conf_vars({("api_auth", "jwt_cli_expiration_time"): "10"})
    @patch("airflow.providers.keycloak.auth_manager.datamodels.token.refresh_cli_token", autospec=True)
    def test_create_token_cli_refresh_grant(self, mock_refresh_cli_token, client):
        mock_refresh_cli_token.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli",
            json={"grant_type": "refresh_token", "token": "old"},
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}
        mock_refresh_cli_token.assert_called_once_with("old", expiration_time_in_seconds=10)

    @conf_vars({("api_auth", "jwt_cli_expiration_time"): "10"})
    @patch(
        "airflow.providers.keycloak.auth_manager.datamodels.token.create_token_from_authorization_code",
        autospec=True,
    )
    def test_create_token_cli_authorization_code_grant(self, mock_create_token, client):
        mock_create_token.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli",
            json={
                "grant_type": "authorization_code",
                "code": "code",
                "code_verifier": "v" * 43,
                "redirect_uri": "http://127.0.0.1:53682/callback",
            },
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}
        mock_create_token.assert_called_once_with(
            "code", "v" * 43, "http://127.0.0.1:53682/callback", expiration_time_in_seconds=10
        )

    @pytest.mark.parametrize(
        "body",
        [
            pytest.param(
                {"grant_type": "client_credentials", "client_id": "id", "client_secret": "secret"},
                id="client-credentials",
            ),
            pytest.param(
                {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": "assertion"},
                id="jwt-bearer",
            ),
            pytest.param(
                {
                    "grant_type": "authorization_code",
                    "code": "code",
                    "redirect_uri": "http://127.0.0.1:53682/callback",
                },
                id="missing-code-verifier",
            ),
            pytest.param(
                {
                    "grant_type": "authorization_code",
                    "code": "code",
                    "code_verifier": "short",
                    "redirect_uri": "http://127.0.0.1:53682/callback",
                },
                id="short-code-verifier",
            ),
            # A body that is valid JSON but not an object reaches the grant_type default
            pytest.param("token", id="json-string"),
            pytest.param(["token"], id="json-list"),
            pytest.param(1, id="json-number"),
        ],
    )
    def test_create_token_cli_rejects_body(self, client, body):
        response = client.post(AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli", json=body)

        assert response.status_code == 422

    @conf_vars({("api_auth", "jwt_cli_expiration_time"): "10"})
    @patch(
        "airflow.providers.keycloak.auth_manager.datamodels.token.create_token_from_device_code",
        autospec=True,
    )
    def test_create_token_cli_device_code_grant(self, mock_create_token, client):
        mock_create_token.return_value = self.token
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli",
            json={"grant_type": "urn:ietf:params:oauth:grant-type:device_code", "device_code": "device"},
        )

        assert response.status_code == 201
        assert response.json() == {"access_token": self.token}
        mock_create_token.assert_called_once_with("device", expiration_time_in_seconds=10)

    @patch(
        "airflow.providers.keycloak.auth_manager.datamodels.token.create_token_from_device_code",
        autospec=True,
    )
    def test_create_token_rejects_device_code_grant(self, mock_create_token, client):
        response = client.post(
            AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token",
            json={"grant_type": "urn:ietf:params:oauth:grant-type:device_code", "device_code": "device"},
        )

        assert response.status_code == 422
        mock_create_token.assert_not_called()

    @patch("airflow.providers.keycloak.auth_manager.routes.token.start_device_authorization", autospec=True)
    def test_create_device_authorization_cli(self, mock_start_device_authorization, client):
        mock_start_device_authorization.return_value = {
            "device_code": "device",
            "user_code": "WDJB-MJHT",
            "verification_uri": "https://keycloak/realms/airflow/device",
            "verification_uri_complete": "https://keycloak/realms/airflow/device?user_code=WDJB-MJHT",
            "expires_in": 600,
            "interval": 5,
        }

        response = client.post(AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli/device")

        assert response.status_code == 200
        assert response.json() == mock_start_device_authorization.return_value

    @patch("airflow.providers.keycloak.auth_manager.routes.token.start_device_authorization", autospec=True)
    def test_create_device_authorization_cli_error(self, mock_start_device_authorization, client):
        mock_start_device_authorization.side_effect = fastapi.HTTPException(
            status_code=400, detail="disabled"
        )

        response = client.post(AUTH_MANAGER_FASTAPI_APP_PREFIX + "/token/cli/device")

        assert response.status_code == 400
        assert response.json() == {"detail": "disabled"}

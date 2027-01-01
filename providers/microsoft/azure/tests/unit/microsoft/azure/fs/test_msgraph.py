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

import pytest
from azure.core.credentials import AccessToken
from msgraphfs import MSGDriveFS

from airflow.models.connection import Connection
from airflow.providers.microsoft.azure.fs.msgraph import get_fs


@pytest.fixture
def mock_connection():
    return Connection(
        conn_id="msgraph_default",
        conn_type="msgraph",
        login="test_client_id",
        password="test_client_secret",
        host="test_tenant_id",
        extra={"drive_id": "test_drive_id"},
    )


@pytest.fixture
def mock_connection_minimal():
    return Connection(
        conn_id="msgraph_minimal",
        conn_type="msgraph",
        login="test_client_id",
        password="test_client_secret",
        host="test_tenant_id",
    )


class TestMSGraphFS:
    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_with_drive_id(self, mock_msgdrivefs, mock_get_connection, mock_connection):
        mock_get_connection.return_value = mock_connection
        mock_fs_instance = mock_msgdrivefs.return_value

        result = get_fs("msgraph_default")

        mock_msgdrivefs.assert_called_once_with(
            drive_id="test_drive_id",
            oauth2_client_params={
                "client_id": "test_client_id",
                "client_secret": "test_client_secret",
                "tenant_id": "test_tenant_id",
                "scope": "https://graph.microsoft.com/.default",
                "token_endpoint": "https://login.microsoftonline.com/test_tenant_id/oauth2/v2.0/token",
            },
        )
        assert result == mock_fs_instance

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_constructs_token_endpoint(self, mock_msgdrivefs, mock_get_connection, mock_connection):
        """token_endpoint is auto-constructed from tenant_id when not in extras."""
        mock_get_connection.return_value = mock_connection
        mock_fs_instance = mock_msgdrivefs.return_value

        result = get_fs("msgraph_default")

        actual_params = mock_msgdrivefs.call_args[1]["oauth2_client_params"]
        assert actual_params["token_endpoint"] == (
            "https://login.microsoftonline.com/test_tenant_id/oauth2/v2.0/token"
        )
        assert result == mock_fs_instance

    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_no_connection(self, mock_msgdrivefs):
        mock_fs_instance = mock_msgdrivefs.return_value

        result = get_fs(None)

        mock_msgdrivefs.assert_called_once_with(drive_id=None, oauth2_client_params={})
        assert result == mock_fs_instance

    def test_get_fs_no_connection_with_real_filesystem(self):
        result = get_fs(None)

        assert isinstance(result, MSGDriveFS)
        assert result.drive_id is None

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_with_extra_oauth_params(self, mock_msgdrivefs, mock_get_connection):
        connection = Connection(
            conn_id="msgraph_extra",
            conn_type="msgraph",
            login="test_client_id",
            password="test_client_secret",
            host="test_tenant_id",
            extra={
                "drive_id": "test_drive_id",
                "scope": "https://graph.microsoft.com/.default",
                "token_endpoint": "https://login.microsoftonline.com/test/oauth2/v2.0/token",
                "redirect_uri": "http://localhost:8080/callback",
            },
        )
        mock_get_connection.return_value = connection
        mock_fs_instance = mock_msgdrivefs.return_value

        result = get_fs("msgraph_extra")

        expected_oauth2_params = {
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "tenant_id": "test_tenant_id",
            "scope": "https://graph.microsoft.com/.default",
            "token_endpoint": "https://login.microsoftonline.com/test/oauth2/v2.0/token",
            "redirect_uri": "http://localhost:8080/callback",
        }
        mock_msgdrivefs.assert_called_once_with(
            drive_id="test_drive_id", oauth2_client_params=expected_oauth2_params
        )
        assert result == mock_fs_instance

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_with_storage_options(self, mock_msgdrivefs, mock_get_connection, mock_connection_minimal):
        mock_get_connection.return_value = mock_connection_minimal
        mock_fs_instance = mock_msgdrivefs.return_value

        storage_options = {
            "drive_id": "storage_drive_id",
            "scope": "custom.scope",
            "tenant_id": "storage_tenant_id",
        }
        result = get_fs("msgraph_minimal", storage_options=storage_options)

        expected_oauth2_params = {
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "tenant_id": "storage_tenant_id",
            "token_endpoint": "https://login.microsoftonline.com/storage_tenant_id/oauth2/v2.0/token",
            "scope": "custom.scope",
        }
        mock_msgdrivefs.assert_called_once_with(
            drive_id="storage_drive_id", oauth2_client_params=expected_oauth2_params
        )
        assert result == mock_fs_instance

    @patch("azure.identity.CertificateCredential", autospec=True)
    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_with_certificate_path(
        self, mock_msgdrivefs, mock_get_connection, mock_certificate_credential
    ):
        connection = Connection(
            conn_id="msgraph_certificate",
            conn_type="msgraph",
            login="test_client_id",
            password="certificate_password",
            host="test_tenant_id",
            extra={"drive_id": "test_drive_id", "certificate_path": "/tmp/cert.pem"},
        )
        mock_get_connection.return_value = connection
        mock_fs_instance = mock_msgdrivefs.return_value
        mock_access_token = AccessToken("certificate-token", 1234567890)
        mock_certificate_credential.return_value.get_token.return_value = mock_access_token

        result = get_fs("msgraph_certificate")

        mock_certificate_credential.assert_called_once_with(
            tenant_id="test_tenant_id",
            client_id="test_client_id",
            password="certificate_password",
            certificate_path="/tmp/cert.pem",
            certificate_data=None,
            authority=None,
            disable_instance_discovery=False,
        )
        mock_certificate_credential.return_value.get_token.assert_called_once_with(
            "https://graph.microsoft.com/.default"
        )
        mock_certificate_credential.return_value.close.assert_called_once_with()
        mock_msgdrivefs.assert_called_once_with(
            drive_id="test_drive_id",
            oauth2_client_params={
                "client_id": "test_client_id",
                "token": {
                    "access_token": "certificate-token",
                    "token_type": "Bearer",
                    "expires_at": 1234567890,
                },
                "token_endpoint": "https://login.microsoftonline.com/test_tenant_id/oauth2/v2.0/token",
                "scope": "https://graph.microsoft.com/.default",
            },
        )
        assert result == mock_fs_instance

    @patch("azure.identity.CertificateCredential", autospec=True)
    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_with_certificate_data_from_storage_options(
        self, mock_msgdrivefs, mock_get_connection, mock_certificate_credential, mock_connection_minimal
    ):
        mock_get_connection.return_value = mock_connection_minimal
        mock_fs_instance = mock_msgdrivefs.return_value
        mock_access_token = AccessToken("storage-token", 1234567890)
        mock_certificate_credential.return_value.get_token.return_value = mock_access_token

        result = get_fs(
            "msgraph_minimal",
            storage_options={
                "certificate_data": "certificate-data",
                "scope": "custom.scope",
                "token_endpoint": "https://login.microsoftonline.com/custom/oauth2/v2.0/token",
            },
        )

        mock_certificate_credential.assert_called_once_with(
            tenant_id="test_tenant_id",
            client_id="test_client_id",
            password="test_client_secret",
            certificate_path=None,
            certificate_data=b"certificate-data",
            authority=None,
            disable_instance_discovery=False,
        )
        mock_certificate_credential.return_value.get_token.assert_called_once_with("custom.scope")
        mock_msgdrivefs.assert_called_once_with(
            drive_id=None,
            oauth2_client_params={
                "client_id": "test_client_id",
                "token": {
                    "access_token": "storage-token",
                    "token_type": "Bearer",
                    "expires_at": 1234567890,
                },
                "token_endpoint": "https://login.microsoftonline.com/custom/oauth2/v2.0/token",
                "scope": "custom.scope",
            },
        )
        assert result == mock_fs_instance

    @patch("azure.identity.CertificateCredential", autospec=True)
    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_certificate_rewrites_comma_separated_scopes(
        self, mock_msgdrivefs, mock_get_connection, mock_certificate_credential
    ):
        connection = Connection(
            conn_id="msgraph_certificate",
            conn_type="msgraph",
            login="test_client_id",
            password="certificate_password",
            host="test_tenant_id",
            extra={
                "drive_id": "test_drive_id",
                "certificate_path": "/tmp/cert.pem",
                "scopes": "User.Read,Files.Read",
            },
        )
        mock_get_connection.return_value = connection
        mock_certificate_credential.return_value.get_token.return_value = AccessToken(
            "certificate-token", 1234567890
        )

        get_fs("msgraph_certificate")

        mock_certificate_credential.return_value.get_token.assert_called_once_with("User.Read", "Files.Read")
        assert mock_msgdrivefs.call_args[1]["oauth2_client_params"]["scope"] == "User.Read Files.Read"

    @pytest.mark.parametrize(
        ("extra", "expected_scope"),
        [
            pytest.param({"scope": "explicit.scope"}, "explicit.scope", id="explicit-scope-wins"),
            pytest.param({"scopes": "form.scope"}, "form.scope", id="falls-back-to-scopes-form-field"),
            pytest.param(
                {"scopes": "User.Read,Files.Read"},
                "User.Read Files.Read",
                id="rewrites-comma-separated-scopes-to-space-delimited",
            ),
            pytest.param(
                {"scopes": ["User.Read", "Files.Read"]},
                "User.Read Files.Read",
                id="joins-list-scopes-into-space-delimited",
            ),
            pytest.param({}, "https://graph.microsoft.com/.default", id="defaults-to-graph-scope"),
        ],
    )
    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_resolves_scope(self, mock_msgdrivefs, mock_get_connection, extra, expected_scope):
        mock_get_connection.return_value = Connection(
            conn_id="msgraph_scope",
            conn_type="msgraph",
            login="test_client_id",
            password="test_client_secret",
            host="test_tenant_id",
            extra=extra,
        )

        get_fs("msgraph_scope")

        assert mock_msgdrivefs.call_args[1]["oauth2_client_params"]["scope"] == expected_scope

    @patch("airflow.providers.microsoft.azure.fs.msgraph.BaseHook.get_connection", autospec=True)
    @patch("msgraphfs.MSGDriveFS", autospec=True)
    def test_get_fs_incomplete_credentials(self, mock_msgdrivefs, mock_get_connection):
        # Connection with missing client_secret
        connection = Connection(
            conn_id="msgraph_incomplete",
            conn_type="msgraph",
            login="test_client_id",
            host="test_tenant_id",
        )
        mock_get_connection.return_value = connection
        mock_fs_instance = mock_msgdrivefs.return_value

        result = get_fs("msgraph_incomplete")

        # Should return default filesystem when credentials are incomplete
        mock_msgdrivefs.assert_called_once_with(drive_id=None, oauth2_client_params={})
        assert result == mock_fs_instance

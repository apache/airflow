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

import os
from unittest.mock import Mock, create_autospec, patch

import pytest
from azure.identity import AzureAuthorityHosts

from airflow.models import Connection
from airflow.providers.microsoft.azure.hooks.base_azure import AzureBaseHook
from airflow.providers.microsoft.azure.utils import AzureIdentityCredentialAdapter

pytestmark = pytest.mark.db_test

if os.environ.get("_AIRFLOW_SKIP_DB_TESTS") == "true":
    # Handle collection of the test by non-db case
    Connection = create_autospec(Connection)  # type: ignore[misc]

MODULE = "airflow.providers.microsoft.azure.hooks.base_azure"
UTILS = "airflow.providers.microsoft.azure.utils"


class TestBaseAzureHook:
    @pytest.mark.parametrize(
        "mocked_connection",
        [Connection(conn_id="azure_default", extra={"key_path": "key_file.json"})],
        indirect=True,
    )
    @patch(f"{MODULE}.get_client_from_auth_file", autospec=True)
    def test_get_conn_with_key_path(self, mock_get_client_from_auth_file, mocked_connection):
        mock_get_client_from_auth_file.return_value = "foo-bar"
        mock_sdk_client = Mock(spec=type)

        auth_sdk_client = AzureBaseHook(mock_sdk_client).get_conn()

        mock_get_client_from_auth_file.assert_called_once_with(
            client_class=mock_sdk_client, auth_path=mocked_connection.extra_dejson["key_path"]
        )
        assert auth_sdk_client == "foo-bar"

    @pytest.mark.parametrize(
        "mocked_connection",
        [Connection(conn_id="azure_default", extra={"key_json": {"test": "test"}})],
        indirect=True,
    )
    @patch(f"{MODULE}.get_client_from_json_dict", autospec=True)
    def test_get_conn_with_key_json(self, mock_get_client_from_json_dict, mocked_connection):
        mock_sdk_client = Mock(spec=type)
        mock_get_client_from_json_dict.return_value = "foo-bar"
        auth_sdk_client = AzureBaseHook(mock_sdk_client).get_conn()

        mock_get_client_from_json_dict.assert_called_once_with(
            client_class=mock_sdk_client, config_dict=mocked_connection.extra_dejson["key_json"]
        )
        assert auth_sdk_client == "foo-bar"

    @patch(f"{MODULE}.ServicePrincipalCredentials", autospec=True)
    @pytest.mark.parametrize(
        "mocked_connection",
        [
            Connection(
                conn_id="azure_default",
                login="my_login",
                password="my_password",
                extra={"tenantId": "my_tenant", "subscriptionId": "my_subscription"},
            )
        ],
        indirect=True,
    )
    def test_get_conn_with_credentials(self, mock_spc, mocked_connection):
        mock_sdk_client = Mock(spec=type, return_value="spam-egg")
        mock_spc.return_value = "foo-bar"
        auth_sdk_client = AzureBaseHook(mock_sdk_client).get_conn()

        mock_spc.assert_called_once_with(
            client_id=mocked_connection.login,
            secret=mocked_connection.password,
            tenant=mocked_connection.extra_dejson["tenantId"],
        )
        mock_sdk_client.assert_called_once_with(
            credentials="foo-bar",
            subscription_id=mocked_connection.extra_dejson["subscriptionId"],
        )
        assert auth_sdk_client == "spam-egg"

    @pytest.mark.parametrize(
        "mocked_connection",
        [
            Connection(
                conn_id="azure_default",
                extra={
                    "managed_identity_client_id": "test_client_id",
                    "workload_identity_tenant_id": "test_tenant_id",
                    "subscriptionId": "subscription_id",
                },
            )
        ],
        indirect=True,
    )
    @patch("azure.common.credentials.ServicePrincipalCredentials", autospec=True)
    @patch(f"{MODULE}.AzureIdentityCredentialAdapter", autospec=True)
    def test_get_conn_fallback_to_azure_identity_credential_adapter(
        self,
        mock_credential_adapter,
        mock_service_pricipal_credential,
        mocked_connection,
    ):
        mock_credential = Mock(spec=AzureIdentityCredentialAdapter)
        mock_credential_adapter.return_value = mock_credential

        mock_sdk_client = Mock(spec=type)
        AzureBaseHook(mock_sdk_client).get_conn()

        mock_credential_adapter.assert_called_with(
            managed_identity_client_id="test_client_id",
            workload_identity_tenant_id="test_tenant_id",
        )
        assert not mock_service_pricipal_credential.called
        mock_sdk_client.assert_called_once_with(
            credentials=mock_credential,
            subscription_id="subscription_id",
        )

    @patch(f"{MODULE}.ClientSecretCredential", autospec=True)
    @pytest.mark.parametrize(
        "mocked_connection",
        [
            Connection(
                conn_id="azure_default",
                login="my_login",
                password="my_password",
                extra={"tenantId": "my_tenant", "use_azure_identity_object": True},
            ),
        ],
        indirect=True,
    )
    def test_get_credential_with_client_secret(self, mock_spc, mocked_connection):
        mock_spc.return_value = "foo-bar"
        cred = AzureBaseHook().get_credential()

        mock_spc.assert_called_once_with(
            client_id=mocked_connection.login,
            client_secret=mocked_connection.password,
            tenant_id=mocked_connection.extra_dejson["tenantId"],
            authority=AzureAuthorityHosts.AZURE_PUBLIC_CLOUD,
        )
        assert cred == "foo-bar"

    @patch(f"{UTILS}.DefaultAzureCredential", autospec=True)
    @pytest.mark.parametrize(
        "mocked_connection",
        [
            Connection(
                conn_id="azure_default",
                extra={"use_azure_identity_object": True},
            ),
        ],
        indirect=True,
    )
    def test_get_credential_with_azure_default_credential(self, mock_spc, mocked_connection):
        mock_spc.return_value = "foo-bar"
        cred = AzureBaseHook().get_credential()

        mock_spc.assert_called_once_with()
        assert cred == "foo-bar"

    @patch(f"{UTILS}.DefaultAzureCredential", autospec=True)
    @pytest.mark.parametrize(
        "mocked_connection",
        [
            Connection(
                conn_id="azure_default",
                extra={
                    "managed_identity_client_id": "test_client_id",
                    "workload_identity_tenant_id": "test_tenant_id",
                    "use_azure_identity_object": True,
                },
            ),
        ],
        indirect=True,
    )
    def test_get_credential_with_azure_default_credential_with_extra(self, mock_spc, mocked_connection):
        mock_spc.return_value = "foo-bar"
        cred = AzureBaseHook().get_credential()

        mock_spc.assert_called_once_with(
            managed_identity_client_id=mocked_connection.extra_dejson.get("managed_identity_client_id"),
            workload_identity_tenant_id=mocked_connection.extra_dejson.get("workload_identity_tenant_id"),
            additionally_allowed_tenants=[mocked_connection.extra_dejson.get("workload_identity_tenant_id")],
        )
        assert cred == "foo-bar"

    @patch(f"{UTILS}.DefaultAzureCredential", autospec=True)
    @pytest.mark.parametrize(
        "mocked_connection",
        [
            Connection(
                conn_id="azure_default",
                extra={"use_azure_identity_object": True},
            ),
        ],
        indirect=True,
    )
    def test_get_token_with_azure_default_credential(self, mock_spc, mocked_connection):
        mock_spc.return_value.get_token.return_value = "new-token"
        scope = "custom_scope"
        token = AzureBaseHook().get_token(scope)

        mock_spc.assert_called_once_with()
        assert token == "new-token"

    @patch(f"{MODULE}.ClientSecretCredential", autospec=True)
    @pytest.mark.parametrize(
        ("cloud_env", "expected_authority"),
        [
            pytest.param(None, AzureAuthorityHosts.AZURE_PUBLIC_CLOUD, id="default_public_cloud"),
            pytest.param(
                "AzurePublicCloud", AzureAuthorityHosts.AZURE_PUBLIC_CLOUD, id="explicit_public_cloud"
            ),
            pytest.param("AzureUSGovernment", AzureAuthorityHosts.AZURE_GOVERNMENT, id="us_government"),
            pytest.param("AzureChinaCloud", AzureAuthorityHosts.AZURE_CHINA, id="china_cloud"),
        ],
    )
    def test_get_credential_cloud_environment(
        self, mock_csc, cloud_env, expected_authority, create_mock_connection
    ):
        extras = {"tenantId": "my_tenant", "use_azure_identity_object": True}
        if cloud_env is not None:
            extras["cloud_environment"] = cloud_env

        create_mock_connection(
            Connection(
                conn_id="azure_default",
                login="my_login",
                password="my_password",
                extra=extras,
            )
        )
        mock_csc.return_value = "credential"
        cred = AzureBaseHook().get_credential()

        mock_csc.assert_called_once_with(
            client_id="my_login",
            client_secret="my_password",
            tenant_id="my_tenant",
            authority=expected_authority,
        )
        assert cred == "credential"

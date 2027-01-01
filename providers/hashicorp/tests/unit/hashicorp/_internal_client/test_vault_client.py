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

import json
from operator import attrgetter
from unittest import mock
from unittest.mock import call, mock_open, patch

import hvac
import pytest
from hvac.exceptions import Forbidden, InvalidPath, VaultError
from requests import Response, Session
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from airflow.providers.hashicorp._internal_client.vault_client import _VaultClient

from tests_common.test_utils.markers import xfail_on_python_315


class TestVaultClient:
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_version_wrong(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="The version is not supported: 4"):
            _VaultClient(auth_type="approle", kv_engine_version=4)

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_custom_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(auth_type="userpass", mount_point="custom")
        assert vault_client.mount_point == "custom"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_version_one_init(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(auth_type="userpass", kv_engine_version=1)
        assert vault_client.kv_engine_version == 1

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_default_session_retry(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="approle",
            role_id="role",
            url="http://localhost:8180",
            secret_id="pass",
        )
        _ = vault_client.client

        default_session = vault_client.kwargs["session"]
        assert isinstance(default_session, Session)
        adapter = default_session.get_adapter(url="http://localhost:8180")
        assert isinstance(adapter, HTTPAdapter)
        max_retries = adapter.max_retries
        assert isinstance(max_retries, Retry)
        assert (max_retries.total if max_retries.total else 0) > 1
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=default_session)

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_approle(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="approle", role_id="role", url="http://localhost:8180", secret_id="pass", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.approle.login.assert_called_with(role_id="role", secret_id="pass")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_approle_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="approle",
            role_id="role",
            url="http://localhost:8180",
            secret_id="pass",
            auth_mount_point="other",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.approle.login.assert_called_with(role_id="role", secret_id="pass", mount_point="other")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_approle_missing_role(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'role_id'"):
            _VaultClient(auth_type="approle", url="http://localhost:8180", secret_id="pass")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_aws_iam(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="aws_iam",
            role_id="role",
            url="http://localhost:8180",
            key_id="user",
            secret_id="pass",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.aws.iam_login.assert_called_with(
            access_key="user",
            secret_key="pass",
            role="role",
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_aws_iam_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="aws_iam",
            role_id="role",
            url="http://localhost:8180",
            key_id="user",
            secret_id="pass",
            auth_mount_point="other",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.aws.iam_login.assert_called_with(
            access_key="user", secret_key="pass", role="role", mount_point="other"
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_aws_iam_different_region(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="aws_iam",
            role_id="role",
            url="http://localhost:8180",
            key_id="user",
            secret_id="pass",
            session=None,
            region="us-east-2",
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.aws.iam_login.assert_called_with(
            access_key="user",
            secret_key="pass",
            role="role",
            region="us-east-2",
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_azure(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="azure",
            azure_tenant_id="tenant_id",
            azure_resource="resource",
            url="http://localhost:8180",
            key_id="user",
            secret_id="pass",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.azure.configure.assert_called_with(
            tenant_id="tenant_id",
            resource="resource",
            client_id="user",
            client_secret="pass",
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_azure_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="azure",
            azure_tenant_id="tenant_id",
            azure_resource="resource",
            url="http://localhost:8180",
            key_id="user",
            secret_id="pass",
            auth_mount_point="other",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.azure.configure.assert_called_with(
            tenant_id="tenant_id",
            resource="resource",
            client_id="user",
            client_secret="pass",
            mount_point="other",
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_azure_missing_resource(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'azure_resource'"):
            _VaultClient(
                auth_type="azure",
                azure_tenant_id="tenant_id",
                url="http://localhost:8180",
                key_id="user",
                secret_id="pass",
            )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_azure_missing_tenant_id(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'azure_tenant_id'"):
            _VaultClient(
                auth_type="azure",
                azure_resource="resource",
                url="http://localhost:8180",
                key_id="user",
                secret_id="pass",
            )

    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @mock.patch("googleapiclient.discovery.build", autospec=True)
    @mock.patch("time.time", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_key(
        self, mock_time, mock_google_build, mock_hvac_client, mock_get_credentials, mock_get_scopes
    ):
        mock_get_scopes.return_value = ["scope1", "scope2"]

        mock_credentials = mock.Mock(spec=[])
        mock_credentials.client_email = "service_account_email"
        mock_get_credentials.return_value = (mock_credentials, "project_id")

        # Mock the current time to use for iat and exp
        mock_time.return_value = 1234567890.0
        iat = 1234567890
        exp = iat + 900  # 15 minutes after iat

        # Mock the signJwt API to return the expected payload
        mock_sign_jwt = (
            mock_google_build.return_value.projects.return_value.serviceAccounts.return_value.signJwt
        )
        mock_sign_jwt.return_value.execute.return_value = {"signedJwt": "mocked_jwt"}

        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_key_path="path.json",
            gcp_scopes="scope1,scope2",
            role_id="role",
            url="http://localhost:8180",
            session=None,
        )

        client = vault_client.client  # Trigger the Vault client creation

        # Validate that the HVAC client and other mocks are called correctly
        mock_hvac_client.assert_called_with(url="http://localhost:8180", session=None)
        mock_get_scopes.assert_called_with("scope1,scope2")
        mock_get_credentials.assert_called_with(
            key_path="path.json", keyfile_dict=None, scopes=["scope1", "scope2"]
        )

        # Extract the arguments passed to the mocked signJwt API
        args, kwargs = mock_sign_jwt.call_args
        payload = json.loads(kwargs["body"]["payload"])

        # Assert iat and exp values are as expected
        assert payload["iat"] == iat
        assert payload["exp"] == exp
        assert payload["sub"] == "service_account_email"

        client.auth.gcp.login.assert_called_with(role="role", jwt="mocked_jwt")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @mock.patch("googleapiclient.discovery.build", autospec=True)
    @mock.patch("time.time", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_adc(
        self, mock_time, mock_google_build, mock_hvac_client, mock_get_credentials, mock_get_scopes
    ):
        mock_get_scopes.return_value = ["scope1", "scope2"]

        mock_credentials = mock.Mock(spec=[])
        mock_credentials.service_account_email = "service_account_email"
        mock_get_credentials.return_value = (mock_credentials, "project_id")

        mock_sign_jwt = (
            mock_google_build.return_value.projects.return_value.serviceAccounts.return_value.signJwt
        )
        mock_sign_jwt.return_value.execute.return_value = {"signedJwt": "mocked_jwt"}

        # Mock the current time to use for iat and exp
        mock_time.return_value = 1234567890.0
        iat = 1234567890
        exp = iat + 900  # 15 minutes after iat

        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_scopes="scope1,scope2",
            role_id="role",
            url="http://localhost:8180",
            session=None,
        )

        client = vault_client.client  # Trigger the Vault client creation

        # Validate that the HVAC client and other mocks are called correctly
        mock_hvac_client.assert_called_with(url="http://localhost:8180", session=None)
        mock_get_scopes.assert_called_with("scope1,scope2")
        mock_get_credentials.assert_called_with(key_path=None, keyfile_dict=None, scopes=["scope1", "scope2"])

        # Extract the arguments passed to the mocked signJwt API
        args, kwargs = mock_sign_jwt.call_args
        payload = json.loads(kwargs["body"]["payload"])

        # Assert iat and exp values are as expected
        assert payload["iat"] == iat
        assert payload["exp"] == exp
        assert payload["sub"] == "service_account_email"

        client.auth.gcp.login.assert_called_with(role="role", jwt="mocked_jwt")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @mock.patch("googleapiclient.discovery.build", autospec=True)
    @mock.patch("time.time", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_adc_compute_engine_default_email_refresh(
        self, mock_time, mock_google_build, mock_hvac_client, mock_get_credentials, mock_get_scopes
    ):
        from google.auth import compute_engine

        mock_get_scopes.return_value = ["scope1", "scope2"]

        mock_credentials = mock.MagicMock(spec=compute_engine.Credentials)
        mock_credentials.service_account_email = "default"

        def refresh(_request):
            mock_credentials.service_account_email = "service_account_email"

        mock_credentials.refresh.side_effect = refresh
        mock_get_credentials.return_value = (mock_credentials, "project_id")

        mock_sign_jwt = (
            mock_google_build.return_value.projects.return_value.serviceAccounts.return_value.signJwt
        )
        mock_sign_jwt.return_value.execute.return_value = {"signedJwt": "mocked_jwt"}

        mock_time.return_value = 1234567890.0
        iat = 1234567890
        exp = iat + 900

        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_scopes="scope1,scope2",
            role_id="role",
            url="http://localhost:8180",
            session=None,
        )

        client = vault_client.client

        mock_credentials.refresh.assert_called_once()
        args, kwargs = mock_sign_jwt.call_args
        payload = json.loads(kwargs["body"]["payload"])

        assert kwargs["name"] == "projects/project_id/serviceAccounts/service_account_email"
        assert payload["iat"] == iat
        assert payload["exp"] == exp
        assert payload["sub"] == "service_account_email"

        client.auth.gcp.login.assert_called_with(role="role", jwt="mocked_jwt")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @mock.patch("googleapiclient.discovery.build", autospec=True)
    @mock.patch("time.time", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_different_auth_mount_point(
        self,
        mock_time,
        mock_google_build,
        mock_hvac_client,
        mock_get_credentials,
        mock_get_scopes,
    ):
        mock_get_scopes.return_value = ["scope1", "scope2"]

        mock_credentials = mock.Mock(spec=[])
        mock_credentials.client_email = "service_account_email"
        mock_get_credentials.return_value = (mock_credentials, "project_id")

        mock_sign_jwt = (
            mock_google_build.return_value.projects.return_value.serviceAccounts.return_value.signJwt
        )
        mock_sign_jwt.return_value.execute.return_value = {"signedJwt": "mocked_jwt"}

        # Mock the current time to use for iat and exp
        mock_time.return_value = 1234567890.0
        iat = 1234567890
        exp = iat + 900  # 15 minutes after iat

        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_key_path="path.json",
            gcp_scopes="scope1,scope2",
            role_id="role",
            url="http://localhost:8180",
            auth_mount_point="other",
            session=None,
        )

        client = vault_client.client  # Trigger the Vault client creation

        # Assertions
        mock_hvac_client.assert_called_with(url="http://localhost:8180", session=None)
        mock_get_scopes.assert_called_with("scope1,scope2")
        mock_get_credentials.assert_called_with(
            key_path="path.json", keyfile_dict=None, scopes=["scope1", "scope2"]
        )
        # Extract the arguments passed to the mocked signJwt API
        args, kwargs = mock_sign_jwt.call_args
        payload = json.loads(kwargs["body"]["payload"])

        # Assert iat and exp values are as expected
        assert payload["iat"] == iat
        assert payload["exp"] == exp
        assert payload["sub"] == "service_account_email"

        client.auth.gcp.login.assert_called_with(role="role", jwt="mocked_jwt", mount_point="other")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @mock.patch("googleapiclient.discovery.build", autospec=True)
    @mock.patch("time.time", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_dict(
        self, mock_time, mock_google_build, mock_hvac_client, mock_get_credentials, mock_get_scopes
    ):
        mock_get_scopes.return_value = ["scope1", "scope2"]

        mock_credentials = mock.Mock(spec=[])
        mock_credentials.client_email = "service_account_email"
        mock_get_credentials.return_value = (mock_credentials, "project_id")

        mock_sign_jwt = (
            mock_google_build.return_value.projects.return_value.serviceAccounts.return_value.signJwt
        )
        mock_sign_jwt.return_value.execute.return_value = {"signedJwt": "mocked_jwt"}

        # Mock the current time to use for iat and exp
        mock_time.return_value = 1234567890.0
        iat = 1234567890
        exp = iat + 900  # 15 minutes after iat

        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_keyfile_dict={"client_email": "service_account_email"},
            gcp_scopes="scope1,scope2",
            role_id="role",
            url="http://localhost:8180",
            session=None,
        )

        client = vault_client.client  # Trigger the Vault client creation

        # Assertions
        mock_hvac_client.assert_called_with(url="http://localhost:8180", session=None)
        mock_get_scopes.assert_called_with("scope1,scope2")
        mock_get_credentials.assert_called_with(
            key_path=None, keyfile_dict={"client_email": "service_account_email"}, scopes=["scope1", "scope2"]
        )
        # Extract the arguments passed to the mocked signJwt API
        args, kwargs = mock_sign_jwt.call_args
        payload = json.loads(kwargs["body"]["payload"])

        # Assert iat and exp values are as expected
        assert payload["iat"] == iat
        assert payload["exp"] == exp
        assert payload["sub"] == "service_account_email"

        client.auth.gcp.login.assert_called_with(role="role", jwt="mocked_jwt")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_error_wrong_type(self, mock_hvac_client, mock_get_credentials, mock_get_scopes):
        mock_get_scopes.return_value = ["scope1"]

        # Return something that is not a string for client_email
        mock_credentials = mock.Mock(spec=[])
        mock_credentials.client_email = 12345
        mock_get_credentials.return_value = (mock_credentials, "project_id")

        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_scopes="scope1",
            role_id="role",
            url="http://localhost:8180",
        )

        with pytest.raises(VaultError, match="Expected string, got int"):
            _ = vault_client.client

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_github(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="github", token="s.7AU0I51yv1Q1lxOIg1F3ZRAS", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.github.login.assert_called_with(token="s.7AU0I51yv1Q1lxOIg1F3ZRAS")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_github_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="github",
            token="s.7AU0I51yv1Q1lxOIg1F3ZRAS",
            url="http://localhost:8180",
            auth_mount_point="other",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.github.login.assert_called_with(token="s.7AU0I51yv1Q1lxOIg1F3ZRAS", mount_point="other")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_github_missing_token(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="'github' authentication type requires 'token'"):
            _VaultClient(auth_type="github", url="http://localhost:8180")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.Kubernetes", autospec=True)
    def test_kubernetes_default_path(self, mock_kubernetes, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="kubernetes", kubernetes_role="kube_role", url="http://localhost:8180", session=None
        )
        with patch("builtins.open", mock_open(read_data="data")) as mock_file:
            vault_client.client
        mock_file.assert_called_with("/var/run/secrets/kubernetes.io/serviceaccount/token")
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        mock_kubernetes.assert_called_with(mock_client.adapter)
        mock_kubernetes.return_value.login.assert_called_with(role="kube_role", jwt="data")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.Kubernetes", autospec=True)
    def test_kubernetes(self, mock_kubernetes, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="kubernetes",
            kubernetes_role="kube_role",
            kubernetes_jwt_path="path",
            url="http://localhost:8180",
            session=None,
        )
        with patch("builtins.open", mock_open(read_data="data")) as mock_file:
            vault_client.client
        mock_file.assert_called_with("path")
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        mock_kubernetes.assert_called_with(mock_client.adapter)
        mock_kubernetes.return_value.login.assert_called_with(role="kube_role", jwt="data")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.Kubernetes", autospec=True)
    def test_kubernetes_different_auth_mount_point(self, mock_kubernetes, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="kubernetes",
            kubernetes_role="kube_role",
            kubernetes_jwt_path="path",
            auth_mount_point="other",
            url="http://localhost:8180",
            session=None,
        )
        with patch("builtins.open", mock_open(read_data="data")) as mock_file:
            vault_client.client
        mock_file.assert_called_with("path")
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        mock_kubernetes.assert_called_with(mock_client.adapter)
        mock_kubernetes.return_value.login.assert_called_with(
            role="kube_role", jwt="data", mount_point="other"
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_kubernetes_missing_role(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'kubernetes_role'"):
            _VaultClient(auth_type="kubernetes", kubernetes_jwt_path="path", url="http://localhost:8180")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_kubernetes_kubernetes_jwt_path_none(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'kubernetes_jwt_path'"):
            _VaultClient(
                auth_type="kubernetes",
                kubernetes_role="kube_role",
                kubernetes_jwt_path=None,
                url="http://localhost:8180",
            )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_with_token(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="jwt",
            jwt_role="my-role",
            jwt_token="eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.test",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        assert mock_hvac.Client.call_args_list == [call(url="http://localhost:8180", session=None)]
        assert client.auth.jwt.jwt_login.call_args_list == [
            call(role="my-role", jwt="eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.test")
        ]
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_with_token_path(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="jwt",
            jwt_role="my-role",
            jwt_token_path="path/to/jwt",
            url="http://localhost:8180",
            session=None,
        )
        with patch("builtins.open", mock_open(read_data="eyJhbGciOiJSUzI1NiJ9.jwt-from-file")) as mock_file:
            client = vault_client.client
        assert mock_file.call_args_list == [call("path/to/jwt")]
        assert mock_hvac.Client.call_args_list == [call(url="http://localhost:8180", session=None)]
        assert client.auth.jwt.jwt_login.call_args_list == [
            call(role="my-role", jwt="eyJhbGciOiJSUzI1NiJ9.jwt-from-file")
        ]
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_with_token_strips_whitespace(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="jwt",
            jwt_role="my-role",
            jwt_token="  eyJhbGciOiJSUzI1NiJ9.test  \n",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        client.auth.jwt.jwt_login.assert_called_with(role="my-role", jwt="eyJhbGciOiJSUzI1NiJ9.test")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="jwt",
            jwt_role="my-role",
            jwt_token="eyJhbGciOiJSUzI1NiJ9.test",
            auth_mount_point="custom-jwt",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        assert mock_hvac.Client.call_args_list == [call(url="http://localhost:8180", session=None)]
        assert client.auth.jwt.jwt_login.call_args_list == [
            call(role="my-role", jwt="eyJhbGciOiJSUzI1NiJ9.test", path="custom-jwt")
        ]
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_missing_role(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'jwt_role'"):
            _VaultClient(
                auth_type="jwt",
                jwt_token="eyJhbGciOiJSUzI1NiJ9.test",
                url="http://localhost:8180",
            )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_missing_token_and_path(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="requires 'jwt_token' or 'jwt_token_path'"):
            _VaultClient(
                auth_type="jwt",
                jwt_role="my-role",
                jwt_token_path=None,
                url="http://localhost:8180",
            )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_ldap(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="ldap", username="user", password="pass", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.ldap.login.assert_called_with(username="user", password="pass")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_ldap_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="ldap",
            username="user",
            password="pass",
            auth_mount_point="other",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.ldap.login.assert_called_with(username="user", password="pass", mount_point="other")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_radius_missing_host(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="radius_host"):
            _VaultClient(auth_type="radius", radius_secret="pass", url="http://localhost:8180")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_radius_missing_secret(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="radius_secret"):
            _VaultClient(auth_type="radius", radius_host="radhost", url="http://localhost:8180")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_radius(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_secret="pass",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.radius.configure.assert_called_with(host="radhost", secret="pass", port=None)
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_radius_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_secret="pass",
            auth_mount_point="other",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.radius.configure.assert_called_with(
            host="radhost", secret="pass", port=None, mount_point="other"
        )
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_radius_port(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.radius.configure.assert_called_with(host="radhost", secret="pass", port=8110)
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_token_missing_token(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with pytest.raises(VaultError, match="'token' authentication type requires 'token'"):
            _VaultClient(auth_type="token", url="http://localhost:8180")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_token(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="token", token="s.7AU0I51yv1Q1lxOIg1F3ZRAS", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        assert client.token == "s.7AU0I51yv1Q1lxOIg1F3ZRAS"
        assert vault_client.kv_engine_version == 2
        assert vault_client.mount_point == "secret"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_token_in_env(self, mock_hvac, monkeypatch):
        monkeypatch.setenv("VAULT_TOKEN", "s.7AU0I51yv1Q1lxOIg1F3ZRAS")
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(auth_type="token", url="http://localhost:8180", session=None)
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        assert client.token == "s.7AU0I51yv1Q1lxOIg1F3ZRAS"
        assert vault_client.kv_engine_version == 2
        assert vault_client.mount_point == "secret"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_token_path(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with open("/tmp/test_token.txt", "w+") as the_file:
            the_file.write("s.7AU0I51yv1Q1lxOIg1F3ZRAS")
        vault_client = _VaultClient(
            auth_type="token", token_path="/tmp/test_token.txt", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        assert client.token == "s.7AU0I51yv1Q1lxOIg1F3ZRAS"
        assert vault_client.kv_engine_version == 2
        assert vault_client.mount_point == "secret"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_token_path_strip(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        with open("/tmp/test_token.txt", "w+") as the_file:
            the_file.write("  s.7AU0I51yv1Q1lxOIg1F3ZRAS\n")
        vault_client = _VaultClient(
            auth_type="token", token_path="/tmp/test_token.txt", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        assert client.token == "s.7AU0I51yv1Q1lxOIg1F3ZRAS"
        assert vault_client.kv_engine_version == 2
        assert vault_client.mount_point == "secret"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_default_auth_type(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            token="s.7AU0I51yv1Q1lxOIg1F3ZRAS", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        assert client.token == "s.7AU0I51yv1Q1lxOIg1F3ZRAS"
        assert vault_client.auth_type == "token"
        assert vault_client.kv_engine_version == 2
        assert vault_client.mount_point == "secret"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_userpass(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="userpass", username="user", password="pass", url="http://localhost:8180", session=None
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.userpass.login.assert_called_with(username="user", password="pass")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_userpass_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="userpass",
            username="user",
            password="pass",
            auth_mount_point="other",
            url="http://localhost:8180",
            session=None,
        )
        client = vault_client.client
        mock_hvac.Client.assert_called_with(url="http://localhost:8180", session=None)
        client.auth.userpass.login.assert_called_with(username="user", password="pass", mount_point="other")
        assert vault_client.kv_engine_version == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_non_existing_key_v2(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        # Response does not contain the requested key
        mock_client.secrets.kv.v2.read_secret_version.side_effect = InvalidPath()
        vault_client = _VaultClient(
            auth_type="token", token="s.7AU0I51yv1Q1lxOIg1F3ZRAS", url="http://localhost:8180"
        )
        secret = vault_client.get_secret(secret_path="missing")
        assert secret is None
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="secret", path="missing", version=None, raise_on_deleted_version=True
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_non_existing_key_v2_different_auth(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        # Response does not contain the requested key
        mock_client.secrets.kv.v2.read_secret_version.side_effect = InvalidPath()
        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        secret = vault_client.get_secret(secret_path="missing")
        assert secret is None
        assert vault_client.mount_point == "secret"
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="secret", path="missing", version=None, raise_on_deleted_version=True
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_non_existing_key_v1(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        # Response does not contain the requested key
        mock_client.secrets.kv.v1.read_secret.side_effect = InvalidPath()
        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        secret = vault_client.get_secret(secret_path="missing")
        assert secret is None
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(mount_point="secret", path="missing")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v2(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"secret_key": "secret_value"},
                "metadata": {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        secret = vault_client.get_secret(secret_path="path/to/secret")
        assert secret == {"secret_key": "secret_value"}
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="secret", path="path/to/secret", version=None, raise_on_deleted_version=True
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v2_without_preconfigured_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"secret_key": "secret_value"},
                "metadata": {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
            mount_point=None,
        )
        secret = vault_client.get_secret(secret_path="mount_point/path/to/secret")
        assert secret == {"secret_key": "secret_value"}
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="mount_point", path="path/to/secret", version=None, raise_on_deleted_version=True
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v2_version(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"secret_key": "secret_value"},
                "metadata": {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        secret = vault_client.get_secret(secret_path="missing", secret_version=1)
        assert secret == {"secret_key": "secret_value"}
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="secret", path="missing", version=1, raise_on_deleted_version=True
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        secret = vault_client.get_secret(secret_path="/path/to/secret")
        assert secret == {"value": "world"}
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(
            mount_point="secret", path="/path/to/secret"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_ssl_verify_false(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
            verify=False,
        )
        secret = vault_client.get_secret(secret_path="/path/to/secret")
        assert secret == {"value": "world"}
        assert not vault_client.kwargs["session"].verify
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(
            mount_point="secret", path="/path/to/secret"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_trust_private_ca(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
            verify="/etc/ssl/certificates/ca-bundle.pem",
        )
        secret = vault_client.get_secret(secret_path="/path/to/secret")
        assert secret == {"value": "world"}
        assert vault_client.kwargs["session"].verify == "/etc/ssl/certificates/ca-bundle.pem"
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(
            mount_point="secret", path="/path/to/secret"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_with_proxies_applied(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
            verify=False,
            proxies={
                "http": "http://10.10.1.10:3128",
                "https": "http://10.10.1.10:1080",
            },
        )
        secret = vault_client.get_secret(secret_path="/path/to/secret")
        assert secret == {"value": "world"}
        assert vault_client.kwargs["session"].proxies["http"] == "http://10.10.1.10:3128"
        assert vault_client.kwargs["session"].proxies["https"] == "http://10.10.1.10:1080"
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(
            mount_point="secret", path="/path/to/secret"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_with_client_cert_applied(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
            verify=False,
            cert=("/path/client.cert", "/path/client.key"),
        )
        secret = vault_client.get_secret(secret_path="/path/to/secret")
        assert secret == {"value": "world"}
        assert vault_client.kwargs["session"].cert == ("/path/client.cert", "/path/client.key")
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(
            mount_point="secret", path="/path/to/secret"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_without_preconfigured_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
            mount_point=None,
        )
        secret = vault_client.get_secret(secret_path="mount_point/path/to/secret")
        assert secret == {"value": "world"}
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(
            mount_point="mount_point", path="path/to/secret"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_different_auth_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v1.read_secret.return_value = {
            "request_id": "182d0673-618c-9889-4cba-4e1f4cfe4b4b",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 2764800,
            "data": {"value": "world"},
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            auth_mount_point="other",
            url="http://localhost:8180",
        )
        secret = vault_client.get_secret(secret_path="missing")
        assert secret == {"value": "world"}
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(mount_point="secret", path="missing")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_existing_key_v1_version(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        vault_client = _VaultClient(
            auth_type="token",
            token="s.7AU0I51yv1Q1lxOIg1F3ZRAS",
            url="http://localhost:8180",
            kv_engine_version=1,
        )
        with pytest.raises(VaultError, match="Secret version"):
            vault_client.get_secret(secret_path="missing", secret_version=1)

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_secret_metadata_v2(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_metadata.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "metadata": [
                {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
                {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 2,
                },
            ],
        }
        vault_client = _VaultClient(
            auth_type="token", token="s.7AU0I51yv1Q1lxOIg1F3ZRAS", url="http://localhost:8180"
        )
        metadata = vault_client.get_secret_metadata(secret_path="missing")
        assert metadata == {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "metadata": [
                {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
                {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 2,
                },
            ],
        }
        mock_client.secrets.kv.v2.read_secret_metadata.assert_called_once_with(
            mount_point="secret", path="missing"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_secret_metadata_v1(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        with pytest.raises(VaultError, match="Metadata might only be used with version 2 of the KV engine."):
            vault_client.get_secret_metadata(secret_path="missing")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_secret_including_metadata_v2(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"secret_key": "secret_value"},
                "metadata": {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }
        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        metadata = vault_client.get_secret_including_metadata(secret_path="missing")
        assert metadata == {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"secret_key": "secret_value"},
                "metadata": {
                    "created_time": "2020-03-16T21:01:43.331126Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="secret", path="missing", version=None, raise_on_deleted_version=True
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_secret_including_metadata_v1(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        with pytest.raises(VaultError, match="Metadata might only be used with version 2 of the KV engine."):
            vault_client.get_secret_including_metadata(secret_path="missing")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_v2(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        vault_client.create_or_update_secret(secret_path="path", secret={"key": "value"})
        mock_client.secrets.kv.v2.create_or_update_secret.assert_called_once_with(
            mount_point="secret", path="path", secret={"key": "value"}, cas=None
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_v2_method(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        with pytest.raises(VaultError, match="The method parameter is only valid for version 1"):
            vault_client.create_or_update_secret(secret_path="path", secret={"key": "value"}, method="post")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_v2_cas(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            url="http://localhost:8180",
        )
        vault_client.create_or_update_secret(secret_path="path", secret={"key": "value"}, cas=10)
        mock_client.secrets.kv.v2.create_or_update_secret.assert_called_once_with(
            mount_point="secret", path="path", secret={"key": "value"}, cas=10
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_v1(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        vault_client.create_or_update_secret(secret_path="path", secret={"key": "value"})
        mock_client.secrets.kv.v1.create_or_update_secret.assert_called_once_with(
            mount_point="secret", path="path", secret={"key": "value"}, method=None
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_v1_cas(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        with pytest.raises(VaultError, match="The cas parameter is only valid for version 2"):
            vault_client.create_or_update_secret(secret_path="path", secret={"key": "value"}, cas=10)

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_v1_post(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=1,
            url="http://localhost:8180",
        )
        vault_client.create_or_update_secret(secret_path="path", secret={"key": "value"}, method="post")
        mock_client.secrets.kv.v1.create_or_update_secret.assert_called_once_with(
            mount_point="secret", path="path", secret={"key": "value"}, method="post"
        )

    @staticmethod
    def _radius_client(kv_engine_version=1):
        return _VaultClient(
            auth_type="radius",
            radius_host="radhost",
            radius_port=8110,
            radius_secret="pass",
            kv_engine_version=kv_engine_version,
            url="http://localhost:8180",
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_client_is_cached_and_never_probed(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        vault_client = self._radius_client()
        assert vault_client.client == mock_client

        mock_hvac.Client.return_value = mock.MagicMock(spec=hvac.Client)
        assert vault_client.client == mock_client

        vault_client.get_secret(secret_path="path")
        mock_client.is_authenticated.assert_not_called()

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_secret_reauthenticates_and_retries_once_when_token_rejected(self, mock_hvac):
        rejecting_client = mock.MagicMock(spec=hvac.Client)
        rejecting_client.secrets.kv.v1.read_secret.side_effect = Forbidden("permission denied")
        fresh_client = mock.MagicMock(spec=hvac.Client)
        fresh_client.secrets.kv.v1.read_secret.return_value = {"data": {"secret_key": "secret_value"}}
        mock_hvac.Client.side_effect = [rejecting_client, fresh_client]

        assert self._radius_client().get_secret(secret_path="path") == {"secret_key": "secret_value"}

        assert mock_hvac.Client.call_count == 2
        rejecting_client.secrets.kv.v1.read_secret.assert_called_once_with(path="path", mount_point="secret")
        fresh_client.secrets.kv.v1.read_secret.assert_called_once_with(path="path", mount_point="secret")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_secret_raises_vault_error_when_retry_is_also_rejected(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_client.secrets.kv.v1.read_secret.side_effect = Forbidden("permission denied")
        mock_hvac.Client.return_value = mock_client

        with pytest.raises(VaultError, match="Vault Authentication Error!"):
            self._radius_client().get_secret(secret_path="path")

        assert mock_client.secrets.kv.v1.read_secret.call_count == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_create_or_update_secret_reauthenticates_and_retries_once(self, mock_hvac):
        rejecting_client = mock.MagicMock(spec=hvac.Client)
        rejecting_client.secrets.kv.v1.create_or_update_secret.side_effect = Forbidden("permission denied")
        fresh_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.side_effect = [rejecting_client, fresh_client]

        self._radius_client().create_or_update_secret(secret_path="path", secret={"key": "value"})

        fresh_client.secrets.kv.v1.create_or_update_secret.assert_called_once_with(
            path="path", secret={"key": "value"}, mount_point="secret", method=None
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_auth_method_producing_no_token_raises_error(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_client.token = None
        mock_hvac.Client.return_value = mock_client

        with pytest.raises(VaultError, match="Vault Authentication Error!"):
            _ = self._radius_client().client

    @pytest.mark.parametrize(
        ("lease_duration", "elapsed", "expected_logins"),
        [(3600, 3539, 1), (3600, 3540, 2), (30, 26, 1), (30, 27, 2), (0, 10**9, 1)],
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.time", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_client_logs_in_again_before_token_expires(
        self, mock_hvac, mock_time, lease_duration, elapsed, expected_logins
    ):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        login = mock_client.auth.approle.login

        def take_time_to_log_in(**kwargs):
            mock_time.monotonic.return_value = 1002
            return {"auth": {"lease_duration": lease_duration}}

        login.side_effect = take_time_to_log_in
        vault_client = _VaultClient(auth_type="approle", role_id="role", secret_id="pass", session=None)

        mock_time.monotonic.return_value = 1000
        _ = vault_client.client
        mock_time.monotonic.return_value = 1000 + elapsed
        _ = vault_client.client

        assert login.call_count == expected_logins

    @pytest.mark.parametrize("auth_mount_point", [None, "other"])
    @pytest.mark.parametrize(
        ("auth_type", "auth_kwargs", "login_method"),
        [
            ("approle", {"role_id": "role"}, "auth.approle.login"),
            ("aws_iam", {"key_id": "user", "secret_id": "pass"}, "auth.aws.iam_login"),
            ("github", {"token": "token"}, "auth.github.login"),
            ("jwt", {"jwt_role": "role", "jwt_token": "jwt"}, "auth.jwt.jwt_login"),
            ("ldap", {"username": "user", "password": "pass"}, "auth.ldap.login"),
            ("userpass", {"username": "user", "password": "pass"}, "auth.userpass.login"),
        ],
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.time", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_every_login_method_tracks_token_lease(
        self, mock_hvac, mock_time, auth_type, auth_kwargs, login_method, auth_mount_point
    ):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        login = attrgetter(login_method)(mock_client)
        login.return_value = {"auth": {"lease_duration": 600}}
        vault_client = _VaultClient(
            auth_type=auth_type, auth_mount_point=auth_mount_point, session=None, **auth_kwargs
        )

        mock_time.monotonic.return_value = 1000
        _ = vault_client.client
        mock_time.monotonic.return_value = 1600
        _ = vault_client.client

        assert login.call_count == 2

    @pytest.mark.parametrize("auth_mount_point", [None, "other"])
    @mock.patch("builtins.open", mock_open(read_data="data"))
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.time", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.Kubernetes", autospec=True)
    def test_kubernetes_login_tracks_token_lease(
        self, mock_kubernetes, mock_hvac, mock_time, auth_mount_point
    ):
        mock_hvac.Client.return_value = mock.MagicMock(spec=hvac.Client)
        login = mock_kubernetes.return_value.login
        login.return_value = {"auth": {"lease_duration": 600}}
        vault_client = _VaultClient(
            auth_type="kubernetes",
            kubernetes_role="kube_role",
            kubernetes_jwt_path="path",
            auth_mount_point=auth_mount_point,
            session=None,
        )

        mock_time.monotonic.return_value = 1000
        _ = vault_client.client
        mock_time.monotonic.return_value = 1600
        _ = vault_client.client

        assert login.call_count == 2

    @pytest.mark.parametrize("auth_mount_point", [None, "other"])
    @mock.patch("airflow.providers.google.cloud.utils.credentials_provider._get_scopes", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.utils.credentials_provider.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac.Client", autospec=True)
    @mock.patch("googleapiclient.discovery.build", autospec=True)
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.time", autospec=True)
    @xfail_on_python_315("The google provider is excluded on Python 3.15")
    def test_gcp_login_tracks_token_lease(
        self,
        mock_time,
        mock_google_build,
        mock_hvac_client,
        mock_get_credentials,
        mock_get_scopes,
        auth_mount_point,
    ):
        mock_get_scopes.return_value = ["scope1", "scope2"]
        mock_credentials = mock.Mock(spec=[])
        mock_credentials.client_email = "service_account_email"
        mock_get_credentials.return_value = (mock_credentials, "project_id")
        mock_sign_jwt = (
            mock_google_build.return_value.projects.return_value.serviceAccounts.return_value.signJwt
        )
        mock_sign_jwt.return_value.execute.return_value = {"signedJwt": "mocked_jwt"}
        mock_time.time.return_value = 1234567890.0
        login = mock_hvac_client.return_value.auth.gcp.login
        login.return_value = {"auth": {"lease_duration": 600}}
        vault_client = _VaultClient(
            auth_type="gcp",
            gcp_scopes="scope1,scope2",
            role_id="role",
            auth_mount_point=auth_mount_point,
            session=None,
        )

        mock_time.monotonic.return_value = 1000
        _ = vault_client.client
        mock_time.monotonic.return_value = 1600
        _ = vault_client.client

        assert login.call_count == 2

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_client_accepts_unparsed_login_response(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        login = mock_client.auth.approle.login
        login.return_value = mock.MagicMock(spec=Response)
        vault_client = _VaultClient(auth_type="approle", role_id="role", secret_id="pass", session=None)

        _ = vault_client.client
        _ = vault_client.client

        login.assert_called_once()

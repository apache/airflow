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
import logging
from unittest import mock

import hvac
import pytest
from hvac.exceptions import Forbidden, InvalidPath, VaultError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.hashicorp.secrets.vault import VaultBackend

from tests_common.test_utils.config import conf_vars


class TestVaultSecrets:
    @pytest.fixture
    def secret_not_found(self):
        return {"data": {"data": None}}

    @pytest.fixture
    def connection_result(self):
        return {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {
                    "conn_type": "postgresql",
                    "login": "airflow",
                    "password": "airflow",
                    "host": "host",
                    "port": "5432",
                    "schema": "airflow",
                    "extra": '{"foo":"bar","baz":"taz"}',
                },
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

    @pytest.fixture
    def variable_result(self):
        return {
            "request_id": "2d48a2ad-6bcb-e5b6-429d-da35fdf31f56",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"value": "world"},
                "metadata": {
                    "created_time": "2020-03-28T02:10:54.301784Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_conn_value(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {
                    "conn_type": "postgresql",
                    "login": "airflow",
                    "password": "airflow",
                    "host": "host",
                    "port": "5432",
                    "schema": "airflow",
                    "extra": '{"foo":"bar","baz":"taz"}',
                },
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

        kwargs = {
            "connections_path": "connections",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        value = test_client.get_conn_value(conn_id="test_postgres")
        assert value is not None
        parsed = json.loads(value)
        assert parsed["conn_type"] == "postgresql"
        assert parsed["login"] == "airflow"
        assert parsed["host"] == "host"

    @pytest.mark.parametrize(
        ("side_effects", "extra_kwargs", "exp_paths", "team_name"),
        [
            pytest.param(["connection_result"], {}, ["/foo/test_postgres"], "foo", id="team_conn"),
            pytest.param(["connection_result"], {}, ["/test_postgres"], None, id="conn_no_team"),
            pytest.param(
                ["connection_result"],
                {
                    "use_team_secrets_path": False,
                },
                ["/test_postgres"],
                "foo",
                id="team_conn_no_separation",
            ),
        ],
    )
    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_connection_value_multi_team(
        self, mock_hvac, side_effects, extra_kwargs, exp_paths, team_name, request
    ):
        read_secret_side_effects = []
        for eft in side_effects:
            # Populate side effects from fixtures
            if eft is not None:
                read_secret_side_effects.append(request.getfixturevalue(eft))
            else:
                read_secret_side_effects.append(None)
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = read_secret_side_effects

        kwargs = dict(
            connections_path="connections",
            mount_point="airflow",
            auth_type="token",
            url="http://127.0.0.1:8200",
            token="s.7AU0I51yv1Q1lxOIg1F3ZRAS",
            **extra_kwargs,
        )

        test_client = VaultBackend(**kwargs)
        value = test_client.get_conn_value(conn_id="test_postgres", team_name=team_name)
        mock_client.secrets.kv.v2.read_secret_version.assert_has_calls(
            [
                mock.call(
                    path=test_client.connections_path[0] + path,
                    mount_point="airflow",
                    version=None,
                    raise_on_deleted_version=True,
                )
                for path in exp_paths
            ]
        )
        assert value is not None
        assert json.loads(value)["conn_type"] == "postgresql"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_connection_value_multipath(self, mock_hvac, secret_not_found, connection_result):
        """Test fetching a connection when two paths are supplied and a secret is found in the 2nd path."""
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = [secret_not_found, connection_result]

        kwargs = {
            "connections_path": ["connections/team1", "connections/common"],
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        connection = test_client.get_connection(conn_id="test_postgres")
        mock_client.secrets.kv.v2.read_secret_version.assert_has_calls(
            [
                mock.call(
                    path=path,
                    mount_point="airflow",
                    version=None,
                    raise_on_deleted_version=True,
                )
                for path in ("connections/team1/test_postgres", "connections/common/test_postgres")
            ]
        )
        assert connection.get_uri() == "postgres://airflow:airflow@host:5432/airflow?foo=bar&baz=taz"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_connection_value_with_list_of_paths_not_found(self, mock_hvac, secret_not_found):
        """Test fetching a connection when two paths are supplied and a secret is not found in either path."""
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = [secret_not_found, secret_not_found]

        kwargs = {
            "connections_path": ["connections/team1", "connections/common"],
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        assert test_client.get_connection(conn_id="test_postgres") is None

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_connection_without_predefined_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {
                    "conn_type": "postgresql",
                    "login": "airflow",
                    "password": "airflow",
                    "host": "host",
                    "port": "5432",
                    "schema": "airflow",
                    "extra": '{"foo":"bar","baz":"taz"}',
                },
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

        kwargs = {
            "connections_path": "connections",
            "mount_point": None,
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        value = test_client.get_conn_value(conn_id="airflow/test_postgres")
        assert value is not None
        assert json.loads(value)["conn_type"] == "postgresql"

        # When mount_point=None and conn_id does not contain "/",
        # backend should return None and not call Vault

        mock_client.reset_mock()

        assert test_client.get_conn_value("simple_id") is None
        mock_client.secrets.kv.v2.read_secret_version.assert_not_called()

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_variable_value(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "2d48a2ad-6bcb-e5b6-429d-da35fdf31f56",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"value": "world"},
                "metadata": {
                    "created_time": "2020-03-28T02:10:54.301784Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        kwargs = {
            "variables_path": "variables",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_variable("hello")
        assert returned_uri == "world"

    @pytest.mark.parametrize(
        ("side_effects", "extra_kwargs", "exp_paths", "team_name"),
        [
            pytest.param(["variable_result"], {}, ["/foo/hello"], "foo", id="team_var"),
            pytest.param(["variable_result"], {}, ["/hello"], None, id="no_team_var"),
            pytest.param(
                ["variable_result"],
                {
                    "use_team_secrets_path": False,
                },
                ["/hello"],
                "foo",
                id="team_var_no_separation",
            ),
        ],
    )
    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_variable_value_multi_team(
        self, mock_hvac, side_effects, extra_kwargs, exp_paths, team_name, request
    ):
        read_secret_side_effects = []
        for eft in side_effects:
            # Populate side effects from fixtures
            if eft is not None:
                read_secret_side_effects.append(request.getfixturevalue(eft))
            else:
                read_secret_side_effects.append(None)
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = read_secret_side_effects

        kwargs = dict(
            connections_path="connections",
            mount_point="airflow",
            auth_type="token",
            url="http://127.0.0.1:8200",
            token="s.7AU0I51yv1Q1lxOIg1F3ZRAS",
            **extra_kwargs,
        )

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_variable("hello", team_name)
        mock_client.secrets.kv.v2.read_secret_version.assert_has_calls(
            [
                mock.call(
                    path=test_client.variables_path[0] + path,
                    mount_point="airflow",
                    version=None,
                    raise_on_deleted_version=True,
                )
                for path in exp_paths
            ]
        )
        assert returned_uri == "world"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_variable_value_multipath(self, mock_hvac, secret_not_found, variable_result):
        """Verify fetching a variable and falling back with multiple paths configured."""
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = [secret_not_found, variable_result]

        kwargs = {
            "variables_path": ["variables/team1", "variables/common"],
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_variable("hello")
        mock_client.secrets.kv.v2.read_secret_version.assert_has_calls(
            [
                mock.call(
                    path=path,
                    mount_point="airflow",
                    version=None,
                    raise_on_deleted_version=True,
                )
                for path in ("variables/team1/hello", "variables/common/hello")
            ]
        )
        assert returned_uri == "world"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_variable_value_without_predefined_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "2d48a2ad-6bcb-e5b6-429d-da35fdf31f56",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"value": "world"},
                "metadata": {
                    "created_time": "2020-03-28T02:10:54.301784Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        kwargs = {
            "variables_path": "variables",
            "mount_point": None,
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_variable("airflow/hello")
        assert returned_uri == "world"

    @pytest.mark.parametrize(
        ("mount_point", "variables_path", "variable_key", "expected_args"),
        [
            ("airflow", "variables", "hello", {"mount_point": "airflow", "path": "variables/hello"}),
            (
                "airflow",
                "",
                "path/to/variables/hello",
                {"mount_point": "airflow", "path": "path/to/variables/hello"},
            ),
            (None, "variables", "airflow/hello", {"mount_point": "airflow", "path": "variables/hello"}),
            (
                None,
                "",
                "airflow/path/to/variables/hello",
                {"mount_point": "airflow", "path": "path/to/variables/hello"},
            ),
        ],
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_variable_value_engine_version_1(
        self, mock_hvac, mount_point, variables_path, variable_key, expected_args
    ):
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

        kwargs = {
            "variables_path": variables_path,
            "mount_point": mount_point,
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
            "kv_engine_version": 1,
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_variable(variable_key)
        mock_client.secrets.kv.v1.read_secret.assert_called_once_with(**expected_args)
        assert returned_uri == "world"

    @mock.patch.dict(
        "os.environ",
        {
            "AIRFLOW_VAR_HELLO": "world",
        },
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_variable_value_non_existent_key(self, mock_hvac):
        """
        Test that if the key with connection ID is not present in Vault, _VaultClient.get_connection
        should return None
        """
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        # Response does not contain the requested key
        mock_client.secrets.kv.v2.read_secret_version.side_effect = InvalidPath()

        kwargs = {
            "variables_path": "variables",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        test_client = VaultBackend(**kwargs)
        assert test_client.get_variable("hello") is None
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="airflow", path="variables/hello", version=None, raise_on_deleted_version=True
        )
        assert test_client.get_variable("hello") is None

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    @mock.patch("airflow.utils.log.logging_mixin.logging", autospec=True)
    def test_get_variable_does_not_contain_value_key(self, mock_get_logger, mock_hvac):
        """
        Test that if the 'value' key is not present in Vault, _VaultClient.get_variable
        should log a warning and return None
        """
        mock_hvac.Client.return_value = mock.MagicMock(spec=hvac.Client)
        mock_logger = mock.MagicMock(spec=logging.Logger)
        mock_get_logger.getLogger.return_value = mock_logger

        test_client = VaultBackend(
            **{
                "variables_path": "variables",
                "mount_point": "airflow",
                "auth_type": "token",
                "url": "http://127.0.0.1:8200",
                "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
            }
        )
        test_client._log = mock_logger
        test_client.vault_client.get_secret = mock.create_autospec(
            test_client.vault_client.get_secret, return_value={"test_key": "data"}
        )
        result = test_client.get_variable("hello")
        assert result is None
        mock_logger.warning.assert_called_with(
            'Vault secret %s fetched but does not have required key "value"', "hello"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    @mock.patch("airflow.utils.log.logging_mixin.logging", autospec=True)
    def test_get_config_does_not_contain_value_key(self, mock_get_logger, mock_hvac):
        """
        Test that if the 'value' key is not present in Vault, _VaultClient.get_config
        should log a warning and return None
        """
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_logger = mock.MagicMock(spec=logging.Logger)
        mock_get_logger.getLogger.return_value = mock_logger

        kwargs = {
            "variables_path": "variables",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }
        test_client = VaultBackend(**kwargs)
        test_client._log = mock_logger
        response = {"test_key": "data"}
        test_client.vault_client.get_secret = mock.create_autospec(
            test_client.vault_client.get_secret, return_value=response
        )

        returned_uri = test_client.get_config("sql_alchemy_conn")
        assert returned_uri is None
        mock_logger.warning.assert_called_with(
            'Vault config %s fetched but does not have required key "value"', "sql_alchemy_conn"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_auth_failure_raises_error(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = Forbidden("permission denied")

        kwargs = {
            "connections_path": "connections",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "test_wrong_token",
        }

        with pytest.raises(VaultError, match="Vault Authentication Error!"):
            VaultBackend(**kwargs).get_conn_value(conn_id="test")

    def test_auth_type_kubernetes_with_unreadable_jwt_raises_error(self):
        path = "/var/tmp/this_does_not_exist/334e918ef11987d3ef2f9553458ea09f"
        kwargs = {
            "auth_type": "kubernetes",
            "kubernetes_role": "default",
            "kubernetes_jwt_path": path,
            "url": "http://127.0.0.1:8200",
        }

        with pytest.raises(FileNotFoundError, match=path):
            VaultBackend(**kwargs).get_conn_value(conn_id="test")

    def test_auth_type_jwt_with_unreadable_jwt_raises_error(self):
        path = "/var/tmp/this_does_not_exist/jwt_token_file"
        kwargs = {
            "auth_type": "jwt",
            "jwt_role": "default",
            "jwt_token_path": path,
            "url": "http://127.0.0.1:8200",
        }

        with pytest.raises(FileNotFoundError, match=path):
            VaultBackend(**kwargs).get_conn_value(conn_id="test")

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_auth_type_conn_uri(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"conn_uri": "postgresql://airflow:airflow@host:5432/airflow"},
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

        kwargs = {
            "connections_path": "connections",
            "mount_point": "airflow",
            "auth_type": "jwt",
            "jwt_role": "airflow-role",
            "jwt_token": "eyJhbGciOiJSUzI1NiJ9.test",
            "url": "http://127.0.0.1:8200",
        }

        test_client = VaultBackend(**kwargs)
        value = test_client.get_conn_value(conn_id="test_postgres")
        assert value == "postgresql://airflow:airflow@host:5432/airflow"
        mock_client.auth.jwt.jwt_login.assert_called_with(
            role="airflow-role", jwt="eyJhbGciOiJSUzI1NiJ9.test"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_jwt_auth_type_field_based(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "94011e25-f8dc-ec29-221b-1f9c1d9ad2ae",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {
                    "conn_type": "postgres",
                    "login": "airflow",
                    "password": "airflow",
                    "host": "host",
                    "port": "5432",
                    "schema": "airflow",
                },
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

        kwargs = {
            "connections_path": "connections",
            "mount_point": "airflow",
            "auth_type": "jwt",
            "jwt_role": "airflow-role",
            "jwt_token": "eyJhbGciOiJSUzI1NiJ9.test",
            "url": "http://127.0.0.1:8200",
        }

        test_client = VaultBackend(**kwargs)
        value = test_client.get_conn_value(conn_id="test_postgres")
        assert value is not None
        assert json.loads(value)["conn_type"] == "postgres"
        mock_client.auth.jwt.jwt_login.assert_called_with(
            role="airflow-role", jwt="eyJhbGciOiJSUzI1NiJ9.test"
        )

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_config_value(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "2d48a2ad-6bcb-e5b6-429d-da35fdf31f56",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"value": "sqlite:////Users/airflow/airflow/airflow.db"},
                "metadata": {
                    "created_time": "2020-03-28T02:10:54.301784Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        kwargs = {
            "configs_path": "configurations",
            "mount_point": "secret",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.FnL7qg0YnHZDpf4zKKuFy0UK",
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_config("sql_alchemy_conn")
        assert returned_uri == "sqlite:////Users/airflow/airflow/airflow.db"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_config_value_multipath(self, mock_hvac, secret_not_found):
        """Verify fetching a config value and falling back with multiple paths configured."""
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        found_config = {
            "data": {
                "data": {"value": "sqlite:////Users/airflow/airflow/airflow.db"},
                "metadata": {"version": 1},
            },
        }
        mock_client.secrets.kv.v2.read_secret_version.side_effect = [secret_not_found, found_config]

        kwargs = {
            "config_path": ["config/team1", "config/common"],
            "mount_point": "secret",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.FnL7qg0YnHZDpf4zKKuFy0UK",
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_config("sql_alchemy_conn")
        mock_client.secrets.kv.v2.read_secret_version.assert_has_calls(
            [
                mock.call(
                    path=path,
                    mount_point="secret",
                    version=None,
                    raise_on_deleted_version=True,
                )
                for path in ("config/team1/sql_alchemy_conn", "config/common/sql_alchemy_conn")
            ]
        )
        assert returned_uri == "sqlite:////Users/airflow/airflow/airflow.db"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_config_value_without_predefined_mount_point(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "request_id": "2d48a2ad-6bcb-e5b6-429d-da35fdf31f56",
            "lease_id": "",
            "renewable": False,
            "lease_duration": 0,
            "data": {
                "data": {"value": "sqlite:////Users/airflow/airflow/airflow.db"},
                "metadata": {
                    "created_time": "2020-03-28T02:10:54.301784Z",
                    "deletion_time": "",
                    "destroyed": False,
                    "version": 1,
                },
            },
            "wrap_info": None,
            "warnings": None,
            "auth": None,
        }

        kwargs = {
            "configs_path": "configurations",
            "mount_point": None,
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.FnL7qg0YnHZDpf4zKKuFy0UK",
        }

        test_client = VaultBackend(**kwargs)
        returned_uri = test_client.get_config("airflow/sql_alchemy_conn")
        assert returned_uri == "sqlite:////Users/airflow/airflow/airflow.db"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_connections_path_none_value(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        kwargs = {
            "connections_path": None,
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.FnL7qg0YnHZDpf4zKKuFy0UK",
        }

        test_client = VaultBackend(**kwargs)
        assert test_client.get_conn_value(conn_id="test") is None
        mock_hvac.Client.assert_not_called()

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_get_connection_with_empty_connections_path(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        mock_client.secrets.kv.v2.read_secret_version.return_value = {
            "data": {
                "data": {
                    "conn_type": "postgres",
                    "login": "user",
                    "password": "pass",
                    "host": "host",
                    "port": "5432",
                    "schema": "db",
                },
                "metadata": {"version": 1},
            }
        }

        kwargs = {
            "connections_path": "",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "token",
        }

        backend = VaultBackend(**kwargs)

        value = backend.get_conn_value("my_conn")

        # Assert Vault was called without "connections/" prefix
        mock_client.secrets.kv.v2.read_secret_version.assert_called_once_with(
            mount_point="airflow",
            path="my_conn",
            version=None,
            raise_on_deleted_version=True,
        )

        assert value is not None
        parsed = json.loads(value)
        assert parsed["conn_type"] == "postgres"
        assert parsed["login"] == "user"
        assert parsed["host"] == "host"

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_variables_path_none_value(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        kwargs = {
            "variables_path": None,
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.FnL7qg0YnHZDpf4zKKuFy0UK",
        }

        test_client = VaultBackend(**kwargs)
        assert test_client.get_variable("hello") is None
        mock_hvac.Client.assert_not_called()

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_config_path_none_value(self, mock_hvac):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client

        kwargs = {
            "config_path": None,
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.FnL7qg0YnHZDpf4zKKuFy0UK",
        }

        test_client = VaultBackend(**kwargs)
        assert test_client.get_config("test") is None
        mock_hvac.Client.assert_not_called()

    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_global_secrets_path(self, mock_hvac, secret_not_found, connection_result):
        """
        Verify if the (deprecated) global_secrets_path is appended to connections path.
        """
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.side_effect = [secret_not_found, connection_result]

        kwargs = {
            "connections_path": "connections",
            "global_secrets_path": "connections/common",
            "mount_point": "airflow",
            "auth_type": "token",
            "url": "http://127.0.0.1:8200",
            "token": "s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        }

        # Ensure global_secrets_path raises a deprecation warning
        with pytest.warns(AirflowProviderDeprecationWarning):
            test_client = VaultBackend(**kwargs)
        connection = test_client.get_connection(conn_id="test_postgres")
        mock_client.secrets.kv.v2.read_secret_version.assert_has_calls(
            [
                mock.call(
                    path=path,
                    mount_point="airflow",
                    version=None,
                    raise_on_deleted_version=True,
                )
                for path in ("connections/test_postgres", "connections/common/test_postgres")
            ]
        )
        assert connection.get_uri() == "postgres://airflow:airflow@host:5432/airflow?foo=bar&baz=taz"

    @pytest.mark.parametrize(
        ("mount_point", "key"),
        [
            pytest.param("airflow", "team1/db_password", id="mount-point-set"),
            pytest.param(None, "airflow/team1/db_password", id="mount-point-in-key"),
        ],
    )
    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_caller_with_no_team_cannot_reach_a_teams_namespace(self, mock_hvac, mount_point, key):
        """With no team, ``{base}/{key}`` is where team paths are built, so a nested key is refused."""
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {"data": {"data": {"value": "x"}}}

        test_client = VaultBackend(
            connections_path="connections",
            variables_path="variables",
            mount_point=mount_point,
            auth_type="token",
            url="http://127.0.0.1:8200",
            token="s.7AU0I51yv1Q1lxOIg1F3ZRAS",
        )

        assert test_client.get_variable(key) is None
        assert test_client.get_conn_value(key) is None
        mock_client.secrets.kv.v2.read_secret_version.assert_not_called()

    @pytest.mark.parametrize(
        ("multi_team", "extra_kwargs", "team_name"),
        [
            pytest.param("False", {}, None, id="multi-team-off"),
            pytest.param("True", {"use_team_secrets_path": False}, None, id="team-paths-disabled"),
            pytest.param("True", {}, "team1", id="caller-with-a-team"),
        ],
    )
    @mock.patch("airflow.providers.hashicorp._internal_client.vault_client.hvac", autospec=True)
    def test_nested_keys_still_resolve_where_no_team_namespace_is_reachable(
        self, mock_hvac, multi_team, extra_kwargs, team_name
    ):
        mock_client = mock.MagicMock(spec=hvac.Client)
        mock_hvac.Client.return_value = mock_client
        mock_client.secrets.kv.v2.read_secret_version.return_value = {"data": {"data": {"value": "nested"}}}

        with conf_vars({("core", "multi_team"): multi_team}):
            test_client = VaultBackend(
                variables_path="variables",
                mount_point="airflow",
                auth_type="token",
                url="http://127.0.0.1:8200",
                token="s.7AU0I51yv1Q1lxOIg1F3ZRAS",
                **extra_kwargs,
            )
            assert test_client.get_variable("nested/my_var", team_name) == "nested"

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
from contextlib import contextmanager
from unittest import mock

import httplib2
import paramiko
import pytest
from googleapiclient.errors import HttpError
from paramiko.ssh_exception import SSHException

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.google.cloud.hooks.compute import ComputeEngineHook
from airflow.providers.google.cloud.hooks.compute_ssh import ComputeEngineSSHHook
from airflow.providers.google.cloud.hooks.os_login import OSLoginHook

TEST_PROJECT_ID = "test-project-id"

TEST_INSTANCE_NAME = "test-instance"
TEST_ZONE = "test-zone-42"
INTERNAL_IP = "192.9.9.9"
EXTERNAL_IP = "192.3.3.3"
TEST_PUB_KEY = "root:NAME AYZ root"
TEST_PUB_KEY2 = "root:NAME MNJ root"
IMPERSONATION_CHAIN = "SERVICE_ACCOUNT"


class TestComputeEngineHookWithPassedProjectId:
    def test_os_login_hook(self, mocker):
        mock_os_login_hook = mocker.patch.object(OSLoginHook, "__init__", return_value=None, spec=OSLoginHook)

        # Default values
        assert ComputeEngineSSHHook()._oslogin_hook
        mock_os_login_hook.assert_called_with(gcp_conn_id="google_cloud_default")

        # Custom conn_id
        assert ComputeEngineSSHHook(gcp_conn_id="gcpssh")._oslogin_hook
        mock_os_login_hook.assert_called_with(gcp_conn_id="gcpssh")

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_default_configuration(self, mock_ssh_client, mock_paramiko, mock_compute_hook, mocker):
        mock_paramiko.SSHException = RuntimeError
        mock_paramiko.RSAKey.generate.return_value.get_name.return_value = "NAME"
        mock_paramiko.RSAKey.generate.return_value.get_base64.return_value = "AYZ"

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID
        mock_compute_hook.return_value.get_instance_address.return_value = EXTERNAL_IP

        mock_os_login_hook = mocker.patch.object(
            ComputeEngineSSHHook, "_oslogin_hook", spec=OSLoginHook, name="FakeOsLoginHook"
        )
        type(mock_os_login_hook)._get_credentials_email = mock.PropertyMock(
            return_value="test-example@example.org"
        )
        mock_os_login_hook.import_ssh_public_key.return_value.login_profile.posix_accounts = [
            mock.MagicMock(username="test-username")
        ]

        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE)
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_paramiko.RSAKey.generate.assert_called_once_with(2048)
        mock_compute_hook.assert_has_calls(
            [
                mock.call(gcp_conn_id="google_cloud_default"),
                mock.call().get_instance_address(
                    project_id=TEST_PROJECT_ID,
                    resource_id=TEST_INSTANCE_NAME,
                    use_internal_ip=False,
                    zone=TEST_ZONE,
                ),
            ]
        )
        mock_os_login_hook.import_ssh_public_key.assert_called_once_with(
            ssh_public_key={"key": "NAME AYZ root", "expiration_time_usec": mock.ANY},
            project_id="test-project-id",
            user="test-example@example.org",
        )
        mock_ssh_client.assert_has_calls(
            [
                mock.call(mock_compute_hook.return_value),
                mock.call().set_missing_host_key_policy(mock_paramiko.AutoAddPolicy.return_value),
                mock.call().connect(
                    hostname=EXTERNAL_IP,
                    look_for_keys=False,
                    pkey=mock_paramiko.RSAKey.generate.return_value,
                    sock=None,
                    username="test-username",
                ),
            ]
        )

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("exception_type", "error_message"),
        [(SSHException, r"Error occurred when establishing SSH connection using Paramiko")],
    )
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineSSHHook._connect_to_instance")
    def test_get_conn_default_configuration_test_exceptions(
        self,
        mock_connect,
        mock_ssh_client,
        mock_paramiko,
        mock_compute_hook,
        exception_type,
        error_message,
        caplog,
        mocker,
    ):
        mock_paramiko.SSHException = RuntimeError
        mock_paramiko.RSAKey.generate.return_value.get_name.return_value = "NAME"
        mock_paramiko.RSAKey.generate.return_value.get_base64.return_value = "AYZ"

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID
        mock_compute_hook.return_value.get_instance_address.return_value = EXTERNAL_IP

        mock_os_login_hook = mocker.patch.object(
            ComputeEngineSSHHook, "_oslogin_hook", spec=OSLoginHook, name="FakeOsLoginHook"
        )
        type(mock_os_login_hook)._get_credentials_email = mock.PropertyMock(
            return_value="test-example@example.org"
        )
        mock_os_login_hook.import_ssh_public_key.return_value.login_profile.posix_accounts = [
            mock.MagicMock(username="test-username")
        ]

        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE)
        mock_connect.side_effect = [exception_type, mock_ssh_client]

        with caplog.at_level(logging.INFO):
            hook.get_conn()
        assert error_message in caplog.text
        assert "Failed establish SSH connection" in caplog.text

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_authorize_using_instance_metadata(
        self, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook
    ):
        mock_paramiko.SSHException = Exception
        mock_paramiko.RSAKey.generate.return_value.get_name.return_value = "NAME"
        mock_paramiko.RSAKey.generate.return_value.get_base64.return_value = "AYZ"

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID
        mock_compute_hook.return_value.get_instance_address.return_value = EXTERNAL_IP

        mock_compute_hook.return_value.get_instance_info.return_value = {"metadata": {}}

        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE, use_oslogin=False)
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_paramiko.RSAKey.generate.assert_called_once_with(2048)
        mock_compute_hook.assert_has_calls(
            [
                mock.call(gcp_conn_id="google_cloud_default"),
                mock.call().get_instance_address(
                    project_id=TEST_PROJECT_ID,
                    resource_id=TEST_INSTANCE_NAME,
                    use_internal_ip=False,
                    zone=TEST_ZONE,
                ),
                mock.call().get_instance_info(
                    project_id=TEST_PROJECT_ID, resource_id=TEST_INSTANCE_NAME, zone=TEST_ZONE
                ),
                mock.call().set_instance_metadata(
                    metadata={"items": [{"key": "ssh-keys", "value": f"{TEST_PUB_KEY}\n"}]},
                    project_id=TEST_PROJECT_ID,
                    resource_id=TEST_INSTANCE_NAME,
                    zone=TEST_ZONE,
                ),
            ]
        )

        mock_ssh_client.assert_has_calls(
            [
                mock.call(mock_compute_hook.return_value),
                mock.call().set_missing_host_key_policy(mock_paramiko.AutoAddPolicy.return_value),
                mock.call().connect(
                    hostname=EXTERNAL_IP,
                    look_for_keys=False,
                    pkey=mock_paramiko.RSAKey.generate.return_value,
                    sock=None,
                    username="root",
                ),
            ]
        )

        mock_os_login_hook.return_value.import_ssh_public_key.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("exception_type", "error_message"),
        [
            (
                HttpError(resp=httplib2.Response({"status": 412}), content=b"Error content"),
                r"Error occurred when trying to update instance metadata",
            ),
            (
                AirflowException("412 PRECONDITION FAILED"),
                r"Error occurred when trying to update instance metadata",
            ),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_authorize_using_instance_metadata_test_exception(
        self,
        mock_ssh_client,
        mock_paramiko,
        mock_os_login_hook,
        mock_compute_hook,
        exception_type,
        error_message,
        caplog,
    ):
        mock_paramiko.SSHException = Exception
        mock_paramiko.RSAKey.generate.return_value.get_name.return_value = "NAME"
        mock_paramiko.RSAKey.generate.return_value.get_base64.return_value = "AYZ"

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID
        mock_compute_hook.return_value.get_instance_address.return_value = EXTERNAL_IP

        mock_compute_hook.return_value.get_instance_info.return_value = {"metadata": {}}
        mock_compute_hook.return_value.set_instance_metadata.side_effect = [exception_type, None]

        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE, use_oslogin=False)
        with caplog.at_level(logging.INFO):
            hook.get_conn()
        assert error_message in caplog.text
        assert "Failed establish SSH connection" in caplog.text

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_authorize_using_instance_metadata_append_ssh_keys(
        self, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook
    ):
        del mock_os_login_hook
        mock_paramiko.SSHException = Exception
        mock_paramiko.RSAKey.generate.return_value.get_name.return_value = "NAME"
        mock_paramiko.RSAKey.generate.return_value.get_base64.return_value = "AYZ"

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID
        mock_compute_hook.return_value.get_instance_address.return_value = EXTERNAL_IP

        mock_compute_hook.return_value.get_instance_info.return_value = {
            "metadata": {"items": [{"key": "ssh-keys", "value": f"{TEST_PUB_KEY2}\n"}]}
        }

        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE, use_oslogin=False)
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_compute_hook.return_value.set_instance_metadata.assert_called_once_with(
            metadata={"items": [{"key": "ssh-keys", "value": f"{TEST_PUB_KEY}\n{TEST_PUB_KEY2}\n"}]},
            project_id=TEST_PROJECT_ID,
            resource_id=TEST_INSTANCE_NAME,
            zone=TEST_ZONE,
        )

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_private_ip(self, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook):
        del mock_os_login_hook
        mock_paramiko.SSHException = Exception
        mock_paramiko.RSAKey.generate.return_value.get_name.return_value = "NAME"
        mock_paramiko.RSAKey.generate.return_value.get_base64.return_value = "AYZ"

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID
        mock_compute_hook.return_value.get_instance_address.return_value = INTERNAL_IP

        mock_compute_hook.return_value.get_instance_info.return_value = {"metadata": {}}

        hook = ComputeEngineSSHHook(
            instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE, use_oslogin=False, use_internal_ip=True
        )
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_compute_hook.return_value.get_instance_address.assert_called_once_with(
            project_id=TEST_PROJECT_ID, resource_id=TEST_INSTANCE_NAME, use_internal_ip=True, zone=TEST_ZONE
        )
        mock_ssh_client.return_value.connect.assert_called_once_with(
            hostname=INTERNAL_IP, look_for_keys=mock.ANY, pkey=mock.ANY, sock=mock.ANY, username=mock.ANY
        )

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_custom_hostname(
        self, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook
    ):
        del mock_os_login_hook
        mock_paramiko.SSHException = Exception

        hook = ComputeEngineSSHHook(
            instance_name=TEST_INSTANCE_NAME,
            zone=TEST_ZONE,
            use_oslogin=False,
            hostname="custom-hostname",
        )
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_compute_hook.return_value.get_instance_address.assert_not_called()
        mock_ssh_client.return_value.connect.assert_called_once_with(
            hostname="custom-hostname",
            look_for_keys=mock.ANY,
            pkey=mock.ANY,
            sock=mock.ANY,
            username=mock.ANY,
        )

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_iap_tunnel(self, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook):
        del mock_os_login_hook
        mock_paramiko.SSHException = Exception

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID

        hook = ComputeEngineSSHHook(
            instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE, use_oslogin=False, use_iap_tunnel=True
        )
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_ssh_client.return_value.connect.assert_called_once_with(
            hostname=mock.ANY,
            look_for_keys=mock.ANY,
            pkey=mock.ANY,
            sock=mock_paramiko.ProxyCommand.return_value,
            username=mock.ANY,
        )
        mock_paramiko.ProxyCommand.assert_called_once_with(
            f"gcloud compute start-iap-tunnel {TEST_INSTANCE_NAME} 22 "
            f"--listen-on-stdin --project={TEST_PROJECT_ID} "
            f"--zone={TEST_ZONE} --verbosity=warning"
        )

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    def test_get_conn_iap_tunnel_with_impersonation_chain(
        self, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook
    ):
        del mock_os_login_hook
        mock_paramiko.SSHException = Exception

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID

        hook = ComputeEngineSSHHook(
            instance_name=TEST_INSTANCE_NAME,
            zone=TEST_ZONE,
            use_oslogin=False,
            use_iap_tunnel=True,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        result = hook.get_conn()
        assert mock_ssh_client.return_value == result

        mock_ssh_client.return_value.connect.assert_called_once_with(
            hostname=mock.ANY,
            look_for_keys=mock.ANY,
            pkey=mock.ANY,
            sock=mock_paramiko.ProxyCommand.return_value,
            username=mock.ANY,
        )
        mock_paramiko.ProxyCommand.assert_called_once_with(
            f"gcloud compute start-iap-tunnel {TEST_INSTANCE_NAME} 22 "
            f"--listen-on-stdin --project={TEST_PROJECT_ID} "
            f"--zone={TEST_ZONE} --verbosity=warning --impersonate-service-account={IMPERSONATION_CHAIN}"
        )

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("exception_type", "error_message"),
        [(SSHException, r"Error occurred when establishing SSH connection using Paramiko")],
    )
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineSSHHook._connect_to_instance")
    def test_get_conn_iap_tunnel_test_exception(
        self,
        mock_connect,
        mock_ssh_client,
        mock_paramiko,
        mock_os_login_hook,
        mock_compute_hook,
        exception_type,
        error_message,
        caplog,
    ):
        del mock_os_login_hook
        mock_paramiko.SSHException = Exception

        mock_compute_hook.return_value.project_id = TEST_PROJECT_ID

        hook = ComputeEngineSSHHook(
            instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE, use_oslogin=False, use_iap_tunnel=True
        )
        mock_connect.side_effect = [exception_type, mock_ssh_client]

        with caplog.at_level(logging.INFO):
            hook.get_conn()
        assert error_message in caplog.text
        assert "Failed establish SSH connection" in caplog.text

    @pytest.mark.db_test
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.OSLoginHook")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.paramiko")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh._GCloudAuthorizedSSHClient")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.time.sleep")
    def test_get_conn_retry_on_connection_error(
        self, mock_time, mock_ssh_client, mock_paramiko, mock_os_login_hook, mock_compute_hook
    ):
        del mock_os_login_hook
        del mock_compute_hook

        class CustomException(Exception):
            pass

        mock_paramiko.SSHException = CustomException
        mock_ssh_client.return_value.connect.side_effect = [CustomException, CustomException, True]
        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE)
        hook.get_conn()

        assert mock_ssh_client.return_value.connect.call_count == 3

    def test_read_configuration_from_connection(self):
        conn = Connection(
            conn_type="gcpssh",
            login="conn-user",
            host="conn-host",
            extra=json.dumps(
                {
                    "instance_name": "conn-instance-name",
                    "zone": "zone",
                    "use_internal_ip": True,
                    "use_iap_tunnel": True,
                    "use_oslogin": False,
                    "expire_time": 4242,
                }
            ),
        )
        conn_uri = conn.get_uri()
        with mock.patch.dict("os.environ", AIRFLOW_CONN_GCPSSH=conn_uri):
            hook = ComputeEngineSSHHook(gcp_conn_id="gcpssh")
            hook._load_connection_config()
        assert hook.instance_name == "conn-instance-name"
        assert hook.hostname == "conn-host"
        assert hook.user == "conn-user"
        assert hook.use_internal_ip is True
        assert isinstance(hook.use_internal_ip, bool)
        assert hook.use_iap_tunnel is True
        assert isinstance(hook.use_iap_tunnel, bool)
        assert hook.use_oslogin is False
        assert isinstance(hook.use_oslogin, bool)
        assert hook.expire_time == 4242
        assert isinstance(hook.expire_time, int)

    def test_read_configuration_from_connection_empty_config(self):
        conn = Connection(
            conn_type="gcpssh",
            extra=json.dumps({}),
        )
        conn_uri = conn.get_uri()
        with mock.patch.dict("os.environ", AIRFLOW_CONN_GCPSSH=conn_uri):
            hook = ComputeEngineSSHHook(gcp_conn_id="gcpssh")
            hook._load_connection_config()
        assert hook.instance_name is None
        assert hook.hostname is None
        assert hook.user == "root"
        assert hook.use_internal_ip is False
        assert hook.use_iap_tunnel is False
        assert hook.use_oslogin is False
        assert hook.expire_time == 300
        assert isinstance(hook.expire_time, int)

    @pytest.mark.parametrize(
        ("metadata", "expected_metadata"),
        [
            ({"items": []}, {"items": [{"key": "ssh-keys", "value": "user:pubkey\n"}]}),
            (
                {"items": [{"key": "test", "value": "test"}]},
                {"items": [{"key": "ssh-keys", "value": "user:pubkey\n"}, {"key": "test", "value": "test"}]},
            ),
            (
                {"items": [{"key": "ssh-keys", "value": "test"}, {"key": "test", "value": "test"}]},
                {
                    "items": [
                        {"key": "ssh-keys", "value": "user:pubkey\ntest"},
                        {"key": "test", "value": "test"},
                    ]
                },
            ),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook.set_instance_metadata")
    @mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.ComputeEngineHook.get_instance_info")
    def test__authorize_compute_engine_instance_metadata(
        self, mock_get_instance_info, mock_set_instance_metadata, metadata, expected_metadata
    ):
        """Test to ensure the addition metadata is retained"""
        mock_get_instance_info.return_value = {"metadata": metadata}
        conn = Connection(
            conn_type="gcpssh",
            extra=json.dumps({}),
        )
        conn_uri = conn.get_uri()
        with mock.patch.dict("os.environ", AIRFLOW_CONN_GCPSSH=conn_uri):
            hook = ComputeEngineSSHHook(gcp_conn_id="gcpssh")
            hook.user = "user"
            pubkey = "pubkey"
            hook._authorize_compute_engine_instance_metadata(pubkey=pubkey)
            mock_set_instance_metadata.call_args.kwargs["metadata"]["items"].sort(key=lambda x: x["key"])
            expected_metadata["items"].sort(key=lambda x: x["key"])
            assert mock_set_instance_metadata.call_args.kwargs["metadata"] == expected_metadata


class TestHostKeyPolicyResolution:
    """Tests for the ``host_key_policy`` constructor argument."""

    def test_default_is_auto_add(self):
        hook = ComputeEngineSSHHook()

        assert hook.host_key_policy == "auto_add"
        assert isinstance(hook._resolve_host_key_policy(), paramiko.AutoAddPolicy)

    def test_string_aliases(self):
        assert isinstance(
            ComputeEngineSSHHook(host_key_policy="auto_add")._resolve_host_key_policy(),
            paramiko.AutoAddPolicy,
        )
        assert isinstance(
            ComputeEngineSSHHook(host_key_policy="reject")._resolve_host_key_policy(),
            paramiko.RejectPolicy,
        )
        assert isinstance(
            ComputeEngineSSHHook(host_key_policy="warning")._resolve_host_key_policy(),
            paramiko.WarningPolicy,
        )

    def test_custom_policy_instance_is_returned_unchanged(self):
        custom_policy = paramiko.RejectPolicy()
        hook = ComputeEngineSSHHook(host_key_policy=custom_policy)

        assert hook._resolve_host_key_policy() is custom_policy

    def test_unknown_string_raises_value_error(self):
        hook = ComputeEngineSSHHook(host_key_policy="strict")

        with pytest.raises(ValueError, match=r"Unknown host_key_policy 'strict'"):
            hook._resolve_host_key_policy()


class TestFailedConnectionCleanup:
    """A failed login attempt must not leave its connection, tunnel or gcloud configuration behind."""

    @pytest.fixture
    def events(self):
        return []

    @pytest.fixture
    def hook(self, events):
        @contextmanager
        def provide_authorized_gcloud():
            events.append("authorize")
            try:
                yield
            finally:
                events.append("restore")

        hook = ComputeEngineSSHHook(instance_name=TEST_INSTANCE_NAME, zone=TEST_ZONE)
        hook._compute_hook = mock.MagicMock(spec=ComputeEngineHook)
        hook._compute_hook.provide_authorized_gcloud.side_effect = provide_authorized_gcloud
        with (
            mock.patch("airflow.providers.google.cloud.hooks.compute_ssh.time.sleep", autospec=True),
            mock.patch.object(
                paramiko.SSHClient, "close", autospec=True, side_effect=lambda _: events.append("close")
            ),
        ):
            yield hook

    def test_failed_attempt_is_cleaned_up_before_retry(self, hook, events):
        with mock.patch.object(
            paramiko.SSHClient, "connect", autospec=True, side_effect=[SSHException("refused"), None]
        ):
            client = hook._connect_to_instance("user", "host", mock.sentinel.pkey, None)

        assert events == ["authorize", "restore", "close", "authorize"]
        client.close()
        assert events[-2:] == ["restore", "close"]

    def test_every_attempt_is_cleaned_up_when_retries_are_exhausted(self, hook, events):
        with mock.patch.object(
            paramiko.SSHClient, "connect", autospec=True, side_effect=SSHException("refused")
        ):
            with pytest.raises(SSHException, match="refused"):
                hook._connect_to_instance("user", "host", mock.sentinel.pkey, None)

        assert events == ["authorize", "restore", "close"] * 6

    def test_attempt_is_cleaned_up_on_error_that_is_not_retried(self, hook, events):
        with mock.patch.object(
            paramiko.SSHClient, "connect", autospec=True, side_effect=OSError("unreachable")
        ):
            with pytest.raises(OSError, match="unreachable"):
                hook._connect_to_instance("user", "host", mock.sentinel.pkey, None)

        assert events == ["authorize", "restore", "close"]

    def test_iap_tunnel_is_started_with_authorized_gcloud_on_every_attempt(self, hook, events):
        with (
            mock.patch.object(
                paramiko.SSHClient, "connect", autospec=True, side_effect=[SSHException("refused"), None]
            ),
            mock.patch.object(
                paramiko, "ProxyCommand", autospec=True, side_effect=lambda _: events.append("tunnel")
            ),
        ):
            hook._connect_to_instance("user", "host", mock.sentinel.pkey, "gcloud compute start-iap-tunnel")

        assert events == ["authorize", "tunnel", "restore", "close", "authorize", "tunnel"]

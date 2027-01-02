#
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

from unittest.mock import create_autospec, patch

import pytest
from winrm.protocol import Protocol

from airflow.providers.common.compat.sdk import AirflowException, Connection
from airflow.providers.microsoft.winrm.hooks.winrm import WinRMHook


class TestWinRMHook:
    def test_get_conn_missing_remote_host(self):
        with pytest.raises(AirflowException):
            WinRMHook().get_conn()

    @patch("airflow.providers.microsoft.winrm.hooks.winrm.Protocol", autospec=True)
    def test_get_conn_error(self, mock_protocol):
        mock_protocol.side_effect = Exception("Error")

        with pytest.raises(AirflowException):
            WinRMHook(remote_host="host", password="pwd").get_conn()

    @patch("airflow.providers.microsoft.winrm.hooks.winrm.Protocol", autospec=True)
    @patch(
        "airflow.providers.common.compat.sdk.BaseHook.get_connection",
        autospec=True,
        return_value=Connection(
            conn_id="",
            conn_type="",
            login="username",
            password="password",
            host="remote_host",
            extra="""{
                   "endpoint": "endpoint",
                   "remote_port": 123,
                   "transport": "plaintext",
                   "service": "service",
                   "keytab": "keytab",
                   "ca_trust_path": "ca_trust_path",
                   "cert_pem": "cert_pem",
                   "cert_key_pem": "cert_key_pem",
                   "server_cert_validation": "validate",
                   "kerberos_delegation": "true",
                   "read_timeout_sec": 124,
                   "operation_timeout_sec": 123,
                   "kerberos_hostname_override": "kerberos_hostname_override",
                   "message_encryption": "auto",
                   "credssp_disable_tlsv1_2": "true",
                   "send_cbt": "false"
               }""",
        ),
    )
    def test_get_conn_from_connection(self, mock_get_connection, mock_protocol):
        connection = mock_get_connection.return_value
        winrm_hook = WinRMHook(ssh_conn_id="conn_id")

        winrm_hook.get_conn()

        mock_get_connection.assert_called_once_with(winrm_hook.ssh_conn_id)
        mock_protocol.assert_called_once_with(
            endpoint=str(connection.extra_dejson["endpoint"]),
            transport=str(connection.extra_dejson["transport"]),
            username=connection.login,
            password=connection.password,
            service=str(connection.extra_dejson["service"]),
            keytab=str(connection.extra_dejson["keytab"]),
            ca_trust_path=str(connection.extra_dejson["ca_trust_path"]),
            cert_pem=str(connection.extra_dejson["cert_pem"]),
            cert_key_pem=str(connection.extra_dejson["cert_key_pem"]),
            server_cert_validation=str(connection.extra_dejson["server_cert_validation"]),
            kerberos_delegation=str(connection.extra_dejson["kerberos_delegation"]).lower() == "true",
            read_timeout_sec=int(connection.extra_dejson["read_timeout_sec"]),
            operation_timeout_sec=int(connection.extra_dejson["operation_timeout_sec"]),
            kerberos_hostname_override=str(connection.extra_dejson["kerberos_hostname_override"]),
            message_encryption=str(connection.extra_dejson["message_encryption"]),
            credssp_disable_tlsv1_2=str(connection.extra_dejson["credssp_disable_tlsv1_2"]).lower() == "true",
            send_cbt=str(connection.extra_dejson["send_cbt"]).lower() == "true",
        )

    @patch("airflow.providers.microsoft.winrm.hooks.winrm.getuser", autospec=True, return_value="user")
    @patch("airflow.providers.microsoft.winrm.hooks.winrm.Protocol", autospec=True)
    def test_get_conn_no_username(self, mock_protocol, mock_getuser):
        winrm_hook = WinRMHook(remote_host="host", password="password")

        winrm_hook.get_conn()

        assert mock_getuser.return_value == winrm_hook.username

    @patch("airflow.providers.microsoft.winrm.hooks.winrm.Protocol", autospec=True)
    def test_get_conn_no_endpoint(self, mock_protocol):
        winrm_hook = WinRMHook(remote_host="host", password="password")

        winrm_hook.get_conn()

        assert f"http://{winrm_hook.remote_host}:{winrm_hook.remote_port}/wsman" == winrm_hook.endpoint

    @patch("airflow.providers.microsoft.winrm.hooks.winrm.Protocol", autospec=True)
    @patch(
        "airflow.providers.common.compat.sdk.BaseHook.get_connection",
        autospec=True,
        return_value=Connection(
            conn_id="",
            conn_type="",
            login="username",
            password="password",
            host="remote_host",
            extra="""{
                      "endpoint": "endpoint",
                      "remote_port": 123,
                      "transport": "plaintext",
                      "service": "service",
                      "keytab": "keytab",
                      "ca_trust_path": "ca_trust_path",
                      "cert_pem": "cert_pem",
                      "cert_key_pem": "cert_key_pem",
                      "server_cert_validation": "validate",
                      "kerberos_delegation": "true",
                      "read_timeout_sec": 124,
                      "operation_timeout_sec": 123,
                      "kerberos_hostname_override": "kerberos_hostname_override",
                      "message_encryption": "auto",
                      "credssp_disable_tlsv1_2": "true",
                      "send_cbt": "false"
                  }""",
        ),
    )
    def test_run_with_stdout(self, mock_get_connection, mock_protocol):
        winrm_hook = WinRMHook(ssh_conn_id="conn_id")

        mock_protocol.return_value.run_command.return_value = "command_id"
        mock_protocol.return_value.get_command_output_raw.return_value = (b"stdout", b"stderr", 0, True)

        return_code, stdout_buffer, stderr_buffer = winrm_hook.run("dir")

        assert return_code == 0
        assert stdout_buffer == [b"stdout"]
        assert stderr_buffer == [b"stderr"]

    @patch("airflow.providers.microsoft.winrm.hooks.winrm.Protocol", autospec=True)
    @patch(
        "airflow.providers.common.compat.sdk.BaseHook.get_connection",
        autospec=True,
        return_value=Connection(
            conn_id="",
            conn_type="",
            login="username",
            password="password",
            host="remote_host",
            extra="""{
                      "endpoint": "endpoint",
                      "remote_port": 123,
                      "transport": "plaintext",
                      "service": "service",
                      "keytab": "keytab",
                      "ca_trust_path": "ca_trust_path",
                      "cert_pem": "cert_pem",
                      "cert_key_pem": "cert_key_pem",
                      "server_cert_validation": "validate",
                      "kerberos_delegation": "true",
                      "read_timeout_sec": 124,
                      "operation_timeout_sec": 123,
                      "kerberos_hostname_override": "kerberos_hostname_override",
                      "message_encryption": "auto",
                      "credssp_disable_tlsv1_2": "true",
                      "send_cbt": "false"
                  }""",
        ),
    )
    def test_run_without_stdout_and_working_dir(self, mock_get_connection, mock_protocol):
        winrm_hook = WinRMHook(ssh_conn_id="conn_id")
        working_dir = "c:\\test"
        mock_protocol.return_value.run_command.return_value = "command_id"
        mock_protocol.return_value.get_command_output_raw.return_value = (b"stdout", b"stderr", 0, True)

        return_code, stdout_buffer, stderr_buffer = winrm_hook.run(
            "dir", return_output=False, working_directory=working_dir
        )

        mock_protocol.return_value.open_shell.assert_called_once_with(working_directory=working_dir)
        assert return_code == 0
        assert not stdout_buffer
        assert stderr_buffer == [b"stderr"]

    @pytest.mark.parametrize(
        "chunks",
        [
            pytest.param([b"Espa\xc3", b"\xb1a"], id="character_split_between_chunks"),
            pytest.param(["España".encode("cp437")], id="output_in_another_encoding"),
        ],
    )
    def test_run_returns_output_that_cannot_be_decoded(self, chunks):
        winrm_hook = WinRMHook(remote_host="host")
        winrm_hook.winrm_protocol = create_autospec(Protocol, instance=True)
        winrm_hook.winrm_protocol.get_command_output_raw.side_effect = [
            *((chunk, b"", None, False) for chunk in chunks),
            (b"", b"", 0, True),
        ]

        return_code, stdout_buffer, _ = winrm_hook.run("dir")

        assert return_code == 0
        assert b"".join(stdout_buffer) == b"".join(chunks)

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

import json
import os
import random
import resource
import selectors
import socket
import string
import textwrap
import threading
from contextlib import nullcontext
from io import StringIO
from unittest import mock

import paramiko
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException, AirflowTaskTimeout
from airflow.providers.ssh.hooks.ssh import SSHHook

pytestmark = pytest.mark.db_test


HELLO_SERVER_CMD = """
import socket, sys
listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(('localhost', 2134))
listener.listen(1)
sys.stdout.write('ready')
sys.stdout.flush()
conn = listener.accept()[0]
conn.sendall(b'hello')
"""


def generate_key_string(pkey: paramiko.PKey, passphrase: str | None = None):
    with StringIO() as key_fh:
        pkey.write_private_key(key_fh, password=passphrase)
        key_fh.seek(0)
        key_str = key_fh.read()
    return key_str


def generate_host_key(pkey: paramiko.PKey):
    with StringIO() as key_fh:
        pkey.write_private_key(key_fh)
        key_fh.seek(0)
        key_obj = paramiko.RSAKey(file_obj=key_fh)
    return key_obj.get_base64()


def generate_ed25519_host_key():
    private_key = ed25519.Ed25519PrivateKey.generate()
    private_key_text = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.OpenSSH,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()
    return paramiko.Ed25519Key(file_obj=StringIO(private_key_text)).get_base64()


TEST_PKEY = paramiko.RSAKey.generate(4096)
TEST_PRIVATE_KEY = generate_key_string(pkey=TEST_PKEY)
TEST_HOST_KEY = generate_host_key(pkey=TEST_PKEY)

TEST_PKEY_ECDSA = paramiko.ECDSAKey.generate()
TEST_PRIVATE_KEY_ECDSA = generate_key_string(pkey=TEST_PKEY_ECDSA)
TEST_HOST_KEY_ECDSA = TEST_PKEY_ECDSA.get_base64()
TEST_PKEY_ECDSA_P384 = paramiko.ECDSAKey.generate(curve=ec.SECP384R1())
TEST_HOST_KEY_ECDSA_P384 = TEST_PKEY_ECDSA_P384.get_base64()
TEST_PKEY_ECDSA_P521 = paramiko.ECDSAKey.generate(curve=ec.SECP521R1())
TEST_HOST_KEY_ECDSA_P521 = TEST_PKEY_ECDSA_P521.get_base64()
TEST_HOST_KEY_ED25519 = generate_ed25519_host_key()

TEST_TIMEOUT = 20
TEST_CONN_TIMEOUT = 30

TEST_CMD_TIMEOUT = 5
TEST_CMD_TIMEOUT_NOT_SET = "NOT SET"
TEST_CMD_TIMEOUT_EXTRA = 15

PASSPHRASE = "".join(random.choices(string.ascii_letters, k=10))
TEST_ENCRYPTED_PRIVATE_KEY = generate_key_string(pkey=TEST_PKEY, passphrase=PASSPHRASE)

TEST_DISABLED_ALGORITHMS = {"pubkeys": ["rsa-sha2-256", "rsa-sha2-512"]}

TEST_CIPHERS = ["aes128-ctr", "aes192-ctr", "aes256-ctr"]


class _ExecServer(paramiko.ServerInterface):
    """Answers every exec request with stdout, stderr and exit status 3, then closes the channel."""

    def get_allowed_auths(self, username):
        return "password"

    def check_auth_password(self, username, password):
        return paramiko.AUTH_SUCCESSFUL

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED

    def check_channel_exec_request(self, channel, command):
        def respond():
            # Give the client time to see the exec request succeed before the channel closes.
            threading.Event().wait(0.2)
            channel.sendall(b"out-1\n")
            channel.sendall_stderr(b"err-1\n")
            channel.sendall(b"out-2\n")
            channel.send_exit_status(3)
            channel.close()

        threading.Thread(target=respond, daemon=True).start()
        return True


@pytest.fixture
def in_process_ssh_client():
    """Yield an SSH client connected to an in-process paramiko server over a loopback socket."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    host_key = paramiko.ECDSAKey.generate()
    transports = []

    def serve():
        sock, _ = listener.accept()
        transport = paramiko.Transport(sock)
        transport.add_server_key(host_key)
        transport.start_server(server=_ExecServer())
        transports.append(transport)

    server_thread = threading.Thread(target=serve, daemon=True)
    server_thread.start()
    client = paramiko.SSHClient()
    # Trust exactly the server's key; any other key is rejected by the default policy.
    client.get_host_keys().add(f"[127.0.0.1]:{port}", host_key.get_name(), host_key)
    client.connect(
        "127.0.0.1",
        port=port,
        username="user",
        password="password",
        look_for_keys=False,
        allow_agent=False,
    )
    yield client
    client.close()
    server_thread.join(timeout=10)
    for transport in transports:
        transport.close()
    listener.close()


@pytest.fixture
def over_1024_open_fds():
    """Hold enough descriptors that new ones are numbered above select()'s FD_SETSIZE of 1024."""
    count = 1100
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < count + 256:
        if hard != resource.RLIM_INFINITY and hard < count + 256:
            pytest.skip(f"RLIMIT_NOFILE hard limit {hard} is too low to open {count} descriptors")
        resource.setrlimit(resource.RLIMIT_NOFILE, (count + 256, hard))
    fds = [os.open(os.devnull, os.O_RDONLY) for _ in range(count)]
    assert max(fds) > 1024
    yield
    for fd in fds:
        os.close(fd)
    resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


class TestSSHHook:
    CONN_SSH_WITH_NO_EXTRA = "ssh_with_no_extra"
    CONN_SSH_WITH_PRIVATE_KEY_EXTRA = "ssh_with_private_key_extra"
    CONN_SSH_WITH_PRIVATE_KEY_ECDSA_EXTRA = "ssh_with_private_key_ecdsa_extra"
    CONN_SSH_WITH_PRIVATE_KEY_PASSPHRASE_EXTRA = "ssh_with_private_key_passphrase_extra"
    CONN_SSH_WITH_TIMEOUT_EXTRA = "ssh_with_timeout_extra"
    CONN_SSH_WITH_CONN_TIMEOUT_EXTRA = "ssh_with_conn_timeout_extra"
    CONN_SSH_WITH_CMD_TIMEOUT_EXTRA = "ssh_with_cmd_timeout_extra"
    CONN_SSH_WITH_NULL_CMD_TIMEOUT_EXTRA = "ssh_with_negative_cmd_timeout_extra"
    CONN_SSH_WITH_TIMEOUT_AND_CONN_TIMEOUT_EXTRA = "ssh_with_timeout_and_conn_timeout_extra"
    CONN_SSH_WITH_EXTRA = "ssh_with_extra"
    CONN_SSH_WITH_EXTRA_FALSE_LOOK_FOR_KEYS = "ssh_with_extra_false_look_for_keys"
    CONN_SSH_WITH_HOST_KEY_EXTRA = "ssh_with_host_key_extra"
    CONN_SSH_WITH_HOST_KEY_EXTRA_WITH_TYPE = "ssh_with_host_key_extra_with_type"
    CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_FALSE = "ssh_with_host_key_and_no_host_key_check_false"
    CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE = "ssh_with_host_key_and_no_host_key_check_true"
    CONN_SSH_WITH_NO_HOST_KEY_AND_NO_HOST_KEY_CHECK_FALSE = "ssh_with_no_host_key_and_no_host_key_check_false"
    CONN_SSH_WITH_NO_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE = "ssh_with_no_host_key_and_no_host_key_check_true"
    CONN_SSH_WITH_HOST_KEY_AND_ALLOW_HOST_KEY_CHANGES_TRUE = (
        "ssh_with_host_key_and_allow_host_key_changes_true"
    )
    CONN_SSH_WITH_EXTRA_DISABLED_ALGORITHMS = "ssh_with_extra_disabled_algorithms"
    CONN_SSH_WITH_EXTRA_CIPHERS = "ssh_with_extra_ciphers"
    CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_TRUE = (
        "ssh_with_no_host_key_check_true_and_allow_host_key_changes_true"
    )
    CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_FALSE = (
        "ssh_with_no_host_key_check_true_and_allow_host_key_changes_false"
    )

    # TODO: Potential performance issue, converted setup_class to a setup_connections function level fixture
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_NO_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=None,
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra='{"compress" : true, "no_host_key_check" : "true", "allow_host_key_change": false}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_EXTRA_FALSE_LOOK_FOR_KEYS,
                host="localhost",
                conn_type="ssh",
                extra='{"compress" : true, "no_host_key_check" : "true", '
                '"allow_host_key_change": false, "look_for_keys": false}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"private_key": TEST_PRIVATE_KEY}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_PASSPHRASE_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps(
                    {"private_key": TEST_ENCRYPTED_PRIVATE_KEY, "private_key_passphrase": PASSPHRASE}
                ),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_ECDSA_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"private_key": TEST_PRIVATE_KEY_ECDSA}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_TIMEOUT_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"timeout": TEST_TIMEOUT}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_CONN_TIMEOUT_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"conn_timeout": TEST_CONN_TIMEOUT}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_TIMEOUT_AND_CONN_TIMEOUT_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"conn_timeout": TEST_CONN_TIMEOUT, "timeout": TEST_TIMEOUT}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_CMD_TIMEOUT_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"cmd_timeout": TEST_CMD_TIMEOUT_EXTRA}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_NULL_CMD_TIMEOUT_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"cmd_timeout": None}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_HOST_KEY_EXTRA,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"private_key": TEST_PRIVATE_KEY, "host_key": TEST_HOST_KEY}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_HOST_KEY_EXTRA_WITH_TYPE,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"private_key": TEST_PRIVATE_KEY, "host_key": "ssh-rsa " + TEST_HOST_KEY}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_FALSE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps(
                    {"private_key": TEST_PRIVATE_KEY, "host_key": TEST_HOST_KEY, "no_host_key_check": False}
                ),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps(
                    {"private_key": TEST_PRIVATE_KEY, "host_key": TEST_HOST_KEY, "no_host_key_check": True}
                ),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_AND_NO_HOST_KEY_CHECK_FALSE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps({"private_key": TEST_PRIVATE_KEY, "no_host_key_check": False}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps({"private_key": TEST_PRIVATE_KEY, "no_host_key_check": True}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_ALLOW_HOST_KEY_CHANGES_TRUE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps(
                    {
                        "private_key": TEST_PRIVATE_KEY,
                        "host_key": TEST_HOST_KEY,
                        "allow_host_key_change": True,
                    }
                ),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_EXTRA_DISABLED_ALGORITHMS,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"disabled_algorithms": TEST_DISABLED_ALGORITHMS}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_EXTRA_CIPHERS,
                host="localhost",
                conn_type="ssh",
                extra=json.dumps({"ciphers": TEST_CIPHERS}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_TRUE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps({"no_host_key_check": True, "allow_host_key_change": True}),
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_FALSE,
                host="remote_host",
                conn_type="ssh",
                extra=json.dumps({"no_host_key_check": True, "allow_host_key_change": False}),
            )
        )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_password(self, ssh_mock):
        hook = SSHHook(
            remote_host="remote_host",
            port="port",
            username="username",
            password="password",
            conn_timeout=10,
            key_file="fake.file",
        )

        with hook.get_conn():
            ssh_mock.return_value.connect.assert_called_once_with(
                banner_timeout=30.0,
                hostname="remote_host",
                username="username",
                password="password",
                key_filename="fake.file",
                timeout=10,
                compress=True,
                port="port",
                sock=None,
                look_for_keys=True,
                auth_timeout=None,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_without_password(self, ssh_mock):
        hook = SSHHook(
            remote_host="remote_host", port="port", username="username", conn_timeout=10, key_file="fake.file"
        )

        with hook.get_conn():
            ssh_mock.return_value.connect.assert_called_once_with(
                banner_timeout=30.0,
                hostname="remote_host",
                username="username",
                key_filename="fake.file",
                timeout=10,
                compress=True,
                port="port",
                sock=None,
                look_for_keys=True,
                auth_timeout=None,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_with_password(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            remote_host="remote_host",
            port="port",
            username="username",
            password="password",
            conn_timeout=10,
            key_file="fake.file",
        )

        with hook.get_tunnel(1234):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="localhost",
                remote_port=1234,
                local_port=None,
                logger=hook.log,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_without_password(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            remote_host="remote_host", port="port", username="username", conn_timeout=10, key_file="fake.file"
        )

        with hook.get_tunnel(1234):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="localhost",
                remote_port=1234,
                local_port=None,
                logger=hook.log,
            )

    def test_conn_with_extra_parameters(self):
        ssh_hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_EXTRA)
        assert ssh_hook.compress is True
        assert ssh_hook.no_host_key_check is True
        assert ssh_hook.allow_host_key_change is False
        assert ssh_hook.look_for_keys is True

    def test_conn_with_extra_parameters_false_look_for_keys(self):
        ssh_hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_EXTRA_FALSE_LOOK_FOR_KEYS)
        assert ssh_hook.look_for_keys is False

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_with_private_key(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_EXTRA,
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
        )

        with hook.get_tunnel(1234):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="localhost",
                remote_port=1234,
                local_port=None,
                logger=hook.log,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_with_private_key_passphrase(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_PASSPHRASE_EXTRA,
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
        )

        with hook.get_tunnel(1234):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="localhost",
                remote_port=1234,
                local_port=None,
                logger=hook.log,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_with_private_key_ecdsa(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_ECDSA_EXTRA,
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
        )

        with hook.get_tunnel(1234):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="localhost",
                remote_port=1234,
                local_port=None,
                logger=hook.log,
            )

    def test_ssh_connection(self):
        hook = SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True)
        with hook.get_conn() as client:
            (_, stdout, _) = client.exec_command("ls")
            assert stdout.read() is not None

    def test_ssh_connection_no_connection_id(self):
        hook = SSHHook(remote_host="localhost", no_host_key_check=True)
        assert hook.ssh_conn_id is None
        with hook.get_conn() as client:
            (_, stdout, _) = client.exec_command("ls")
            assert stdout.read() is not None

    def test_ssh_connection_old_cm(self):
        with SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True).get_conn() as client:
            (_, stdout, _) = client.exec_command("ls")
            assert stdout.read() is not None

    def test_tunnel(self):
        hook = SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True)

        import socket
        import subprocess

        subprocess_kwargs = dict(
            args=["python", "-c", HELLO_SERVER_CMD],
            stdout=subprocess.PIPE,
        )
        with (
            subprocess.Popen(**subprocess_kwargs) as server_handle,
            hook.get_tunnel(local_port=2135, remote_port=2134),
        ):
            server_output = server_handle.stdout.read(5)
            assert server_output == b"ready"
            socket = socket.socket()
            socket.connect(("localhost", 2135))
            response = socket.recv(5)
            assert response == b"hello"
            socket.close()
            server_handle.communicate()
            assert server_handle.returncode == 0

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_private_key_extra(self, ssh_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_EXTRA,
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
        )

        with hook.get_conn():
            ssh_mock.return_value.connect.assert_called_once_with(
                banner_timeout=30.0,
                hostname="remote_host",
                username="username",
                pkey=TEST_PKEY,
                timeout=10,
                compress=True,
                port="port",
                sock=None,
                look_for_keys=True,
                auth_timeout=None,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_private_key_passphrase_extra(self, ssh_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_PASSPHRASE_EXTRA,
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
        )

        with hook.get_conn():
            ssh_mock.return_value.connect.assert_called_once_with(
                banner_timeout=30.0,
                hostname="remote_host",
                username="username",
                pkey=TEST_PKEY,
                timeout=10,
                compress=True,
                port="port",
                sock=None,
                look_for_keys=True,
                auth_timeout=None,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_host_key_extra(self, ssh_client):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_HOST_KEY_EXTRA)
        assert hook.host_key is not None
        with hook.get_conn():
            assert ssh_client.return_value.connect.called is True
            assert ssh_client.return_value.get_host_keys.return_value.add.called
            assert ssh_client.return_value.get_host_keys.return_value.add.call_args == mock.call(
                hook.remote_host, "ssh-rsa", hook.host_key
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_host_key_extra_with_type(self, ssh_client):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_HOST_KEY_EXTRA_WITH_TYPE)
        assert hook.host_key is not None
        with hook.get_conn():
            assert ssh_client.return_value.connect.called is True
            assert ssh_client.return_value.get_host_keys.return_value.add.called
            assert ssh_client.return_value.get_host_keys.return_value.add.call_args == mock.call(
                hook.remote_host, "ssh-rsa", hook.host_key
            )

    @pytest.mark.parametrize(
        ("key_type", "host_key", "expected_cls", "expected_name"),
        [
            ("ecdsa-sha2-nistp256", TEST_HOST_KEY_ECDSA, paramiko.ECDSAKey, "ecdsa-sha2-nistp256"),
            ("ssh-ecdsa", TEST_HOST_KEY_ECDSA, paramiko.ECDSAKey, "ecdsa-sha2-nistp256"),
            ("ecdsa-sha2-nistp384", TEST_HOST_KEY_ECDSA_P384, paramiko.ECDSAKey, "ecdsa-sha2-nistp384"),
            ("ecdsa-sha2-nistp521", TEST_HOST_KEY_ECDSA_P521, paramiko.ECDSAKey, "ecdsa-sha2-nistp521"),
            ("ssh-ed25519", TEST_HOST_KEY_ED25519, paramiko.Ed25519Key, "ssh-ed25519"),
            (
                "ssh-ed25519",
                f"{TEST_HOST_KEY_ED25519} user@host",
                paramiko.Ed25519Key,
                "ssh-ed25519",
            ),
        ],
    )
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_typed_host_key_in_connection_extra_is_supported(
        self, mock_get_connection, key_type, host_key, expected_cls, expected_name
    ):
        mock_get_connection.return_value = Connection(
            conn_id="ssh_typed_host_key",
            conn_type="ssh",
            host="remote_host",
            login="user",
            extra=json.dumps(
                {
                    "host_key": f"{key_type} {host_key}",
                    "no_host_key_check": False,
                }
            ),
        )
        hook = SSHHook(ssh_conn_id="ssh_typed_host_key")

        assert isinstance(hook.host_key, expected_cls)
        assert hook.host_key.get_name() == expected_name

    @pytest.mark.parametrize(
        ("host_key", "expected_name"),
        [
            (f"  {TEST_HOST_KEY}  ", "ssh-rsa"),
            (f"ssh-rsa\t{TEST_HOST_KEY}", "ssh-rsa"),
            (f"ssh-ecdsa\t{TEST_HOST_KEY_ECDSA}", "ecdsa-sha2-nistp256"),
        ],
    )
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_host_key_extra_accepts_legacy_and_copy_paste_whitespace(
        self, mock_get_connection, host_key, expected_name
    ):
        mock_get_connection.return_value = Connection(
            conn_id="ssh_host_key_with_whitespace",
            conn_type="ssh",
            host="remote_host",
            login="user",
            extra=json.dumps({"host_key": host_key, "no_host_key_check": False}),
        )
        hook = SSHHook(ssh_conn_id="ssh_host_key_with_whitespace")

        assert hook.host_key is not None
        assert hook.host_key.get_name() == expected_name

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_dss_host_key_in_connection_extra_raises(self, mock_get_connection):
        mock_get_connection.return_value = Connection(
            conn_id="ssh_dss_host_key",
            conn_type="ssh",
            host="remote_host",
            login="user",
            extra=json.dumps({"host_key": "ssh-dss AAAAB3NzaC1kc3MAAA==", "no_host_key_check": False}),
        )
        with pytest.raises(ValueError, match="DSA/DSS host keys"):
            SSHHook(ssh_conn_id="ssh_dss_host_key")

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_dss_host_key_with_tab_in_connection_extra_raises(self, mock_get_connection):
        mock_get_connection.return_value = Connection(
            conn_id="ssh_dss_host_key",
            conn_type="ssh",
            host="remote_host",
            login="user",
            extra=json.dumps({"host_key": "ssh-dss\tAAAAB3NzaC1kc3MAAA==", "no_host_key_check": False}),
        )
        with pytest.raises(ValueError, match="DSA/DSS host keys"):
            SSHHook(ssh_conn_id="ssh_dss_host_key")

    @pytest.mark.parametrize("key_type", ["ssh-fake", "ecdsa-sha2-nistp999"])
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_unsupported_host_key_algorithm_raises(self, mock_get_connection, key_type):
        mock_get_connection.return_value = Connection(
            conn_id="ssh_fake_alg",
            conn_type="ssh",
            host="remote_host",
            login="user",
            extra=json.dumps(
                {"host_key": f"{key_type} AAAAB3NzaC1yc2EAAAADAQABAA==", "no_host_key_check": False}
            ),
        )
        with pytest.raises(ValueError, match=rf"Unsupported SSH host key algorithm '{key_type}'"):
            SSHHook(ssh_conn_id="ssh_fake_alg")

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_no_host_key_where_no_host_key_check_is_false(self, ssh_client):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_AND_NO_HOST_KEY_CHECK_FALSE)
        assert hook.host_key is None
        with hook.get_conn():
            assert ssh_client.return_value.connect.called is True
            assert ssh_client.return_value.get_host_keys.return_value.add.called is False

    def test_ssh_connection_with_host_key_where_no_host_key_check_is_true(self):
        with pytest.raises(ValueError, match="Must check host key when provided"):
            SSHHook(ssh_conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE)

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_no_host_key_where_no_host_key_check_is_true(self, ssh_client):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE)
        assert hook.host_key is None
        with hook.get_conn():
            assert ssh_client.return_value.connect.called is True
            assert ssh_client.return_value.set_missing_host_key_policy.called is True

    def test_constructor_no_host_key_check_overrides_unrelated_extras(self):
        """An explicit constructor value survives a connection whose extras omit host key settings."""
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_PRIVATE_KEY_EXTRA, no_host_key_check=True)
        assert hook.no_host_key_check is True

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_constructor_no_host_key_check_overrides_empty_extras(self, get_connection):
        """An empty ``extra`` must not discard the constructor value."""
        get_connection.return_value = Connection(
            conn_id="ssh_empty_extra", host="localhost", conn_type="ssh", extra="{}"
        )
        hook = SSHHook(ssh_conn_id="ssh_empty_extra", no_host_key_check=True)
        assert hook.no_host_key_check is True

    def test_constructor_no_host_key_check_overrides_connection_extra(self):
        """The constructor wins over a connection extra that sets the opposite value."""
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_EXTRA, no_host_key_check=False)
        assert hook.no_host_key_check is False

    def test_constructor_no_host_key_check_false_resolves_conflicting_extras(self):
        """An explicit ``False`` makes a connection setting both ``host_key`` and the skip flag usable."""
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_TRUE, no_host_key_check=False
        )
        assert hook.no_host_key_check is False
        assert hook.host_key is not None

    def test_constructor_no_host_key_check_true_rejects_connection_host_key(self):
        """Skipping the check is rejected whichever source asks for it while a host key is configured."""
        with pytest.raises(ValueError, match="Must check host key when provided"):
            SSHHook(
                ssh_conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_NO_HOST_KEY_CHECK_FALSE, no_host_key_check=True
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_no_host_key_check_defaults_to_false(self, ssh_client):
        """A connection that does not set ``no_host_key_check`` still verifies the host key."""
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_NO_EXTRA)
        assert hook.no_host_key_check is False
        with hook.get_conn():
            assert ssh_client.return_value.load_system_host_keys.called is True
            installed = [
                call.args[0]
                for call in ssh_client.return_value.set_missing_host_key_policy.call_args_list
                if call.args
            ]
            assert not any(isinstance(policy, paramiko.AutoAddPolicy) for policy in installed)

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_conn_retry_attempts_defaults_to_three(self, ssh_client):
        hook = SSHHook(ssh_conn_id="ssh_default")
        assert hook.conn_retry_attempts == 3

    @mock.patch("time.sleep", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_conn_retry_attempts_retries_until_limit(self, ssh_client, _mock_sleep):
        """get_conn retries the configured number of times before re-raising."""
        ssh_client.return_value.connect.side_effect = paramiko.ssh_exception.SSHException(
            "Error reading SSH protocol banner"
        )
        hook = SSHHook(ssh_conn_id="ssh_default", conn_retry_attempts=4)
        assert hook.conn_retry_attempts == 4

        with pytest.raises(paramiko.ssh_exception.SSHException):
            hook.get_conn()

        assert ssh_client.return_value.connect.call_count == 4

    @pytest.mark.parametrize(
        ("connect_results", "expected_calls", "expectation"),
        [
            pytest.param(
                [paramiko.SSHException("Refused")] * 3,
                ["connect", "close"] * 3,
                pytest.raises(paramiko.SSHException, match="Refused"),
                id="all-attempts-fail",
            ),
            pytest.param(
                [paramiko.SSHException("Refused"), None],
                ["connect", "close", "connect"],
                nullcontext(),
                id="second-attempt-connects",
            ),
            pytest.param(
                [AirflowTaskTimeout("Timeout")],
                ["connect", "close"],
                pytest.raises(AirflowTaskTimeout),
                id="task-timeout-is-not-retried",
            ),
        ],
    )
    @mock.patch("time.sleep", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_get_conn_closes_each_failed_attempt(
        self, ssh_client, _mock_sleep, connect_results, expected_calls, expectation
    ):
        client = ssh_client.return_value
        client.connect.side_effect = connect_results
        hook = SSHHook(ssh_conn_id="ssh_default", conn_retry_attempts=3)

        with expectation:
            hook.get_conn()

        assert [name for name, _, _ in client.method_calls if name in ("connect", "close")] == expected_calls

    @mock.patch("time.sleep", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    @mock.patch("paramiko.ProxyCommand", autospec=True)
    def test_get_conn_starts_new_proxy_command_after_failed_attempt(
        self, mock_proxy_command, ssh_client, _mock_sleep
    ):
        proxies = [mock.sentinel.first_proxy, mock.sentinel.second_proxy]
        mock_proxy_command.side_effect = proxies
        connect = ssh_client.return_value.connect
        connect.side_effect = [paramiko.SSHException("Refused"), None]
        hook = SSHHook(remote_host="remote_host", username="username", host_proxy_cmd="ncat proxy %h %p")

        hook.get_conn()

        assert [call.kwargs["sock"] for call in connect.call_args_list] == proxies

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_host_key_where_allow_host_key_change_is_true(self, ssh_client):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_HOST_KEY_AND_ALLOW_HOST_KEY_CHANGES_TRUE)
        assert hook.host_key is not None
        with hook.get_conn():
            assert ssh_client.return_value.connect.called is True
            assert ssh_client.return_value.load_system_host_keys.called is False
            assert ssh_client.return_value.set_missing_host_key_policy.called is True

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_conn_timeout(self, ssh_mock):
        hook = SSHHook(
            remote_host="remote_host",
            port="port",
            username="username",
            password="password",
            conn_timeout=20,
            key_file="fake.file",
            auth_timeout=10,
        )

        with hook.get_conn():
            ssh_mock.return_value.connect.assert_called_once_with(
                banner_timeout=30.0,
                hostname="remote_host",
                username="username",
                password="password",
                key_filename="fake.file",
                timeout=20,
                compress=True,
                port="port",
                sock=None,
                look_for_keys=True,
                auth_timeout=10,
            )

    @pytest.mark.parametrize(
        ("cmd_timeout", "cmd_timeoutextra", "null_cmd_timeoutextra", "expected_value"),
        [
            (TEST_CMD_TIMEOUT, True, False, TEST_CMD_TIMEOUT),
            (TEST_CMD_TIMEOUT, True, True, TEST_CMD_TIMEOUT),
            (TEST_CMD_TIMEOUT, False, False, TEST_CMD_TIMEOUT),
            (TEST_CMD_TIMEOUT_NOT_SET, True, False, TEST_CMD_TIMEOUT_EXTRA),
            (TEST_CMD_TIMEOUT_NOT_SET, True, True, None),
            (TEST_CMD_TIMEOUT_NOT_SET, False, False, 10),
            (None, True, False, None),
            (None, True, True, None),
            (None, False, False, None),
        ],
    )
    def test_ssh_connection_with_cmd_timeout(
        self, cmd_timeout, cmd_timeoutextra, null_cmd_timeoutextra, expected_value
    ):
        if cmd_timeoutextra:
            if null_cmd_timeoutextra:
                ssh_conn_id = self.CONN_SSH_WITH_NULL_CMD_TIMEOUT_EXTRA
            else:
                ssh_conn_id = self.CONN_SSH_WITH_CMD_TIMEOUT_EXTRA
        else:
            ssh_conn_id = self.CONN_SSH_WITH_NO_EXTRA

        if cmd_timeout == TEST_CMD_TIMEOUT_NOT_SET:
            hook = SSHHook(
                ssh_conn_id=ssh_conn_id,
                remote_host="remote_host",
                port="port",
                username="username",
            )
        else:
            hook = SSHHook(
                ssh_conn_id=ssh_conn_id,
                remote_host="remote_host",
                port="port",
                username="username",
                cmd_timeout=cmd_timeout,
            )
        assert hook.cmd_timeout == expected_value

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_with_extra_disabled_algorithms(self, ssh_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_EXTRA_DISABLED_ALGORITHMS,
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=42,
        )

        with hook.get_conn():
            ssh_mock.return_value.connect.assert_called_once_with(
                banner_timeout=30.0,
                hostname="remote_host",
                username="username",
                compress=True,
                timeout=42,
                port="port",
                sock=None,
                look_for_keys=True,
                disabled_algorithms=TEST_DISABLED_ALGORITHMS,
                auth_timeout=None,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_with_extra_ciphers(self, ssh_mock):
        hook = SSHHook(
            ssh_conn_id=self.CONN_SSH_WITH_EXTRA_CIPHERS,
            remote_host="remote_host",
            port="port",
            username="username",
        )

        with hook.get_conn():
            transport = ssh_mock.return_value.get_transport.return_value
            assert transport.get_security_options.return_value.ciphers == TEST_CIPHERS

    def test_openssh_private_key(self, create_connection_without_db):
        # Paramiko behaves differently with OpenSSH generated keys to paramiko
        # generated keys, so we need a test one.
        # This has been generated specifically to put here, it is not otherwise in use
        TEST_OPENSSH_PRIVATE_KEY = "-----BEGIN OPENSSH " + textwrap.dedent(
            """\
        PRIVATE KEY-----
        b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAlwAAAAdzc2gtcn
        NhAAAAAwEAAQAAAIEAuPKIGPWtIpMDrXwMAvNKQlhQ1gXV/tKyufElw/n6hrr6lvtfGhwX
        DihHMsAF+8+KKWQjWgh0fttbIF3+3C56Ns8hgvgMQJT2nyWd7egwqn+LQa08uCEBEka3MO
        arKzj39P66EZ/KQDD29VErlVOd97dPhaR8pOZvzcHxtLbU6rMAAAIA3uBiZd7gYmUAAAAH
        c3NoLXJzYQAAAIEAuPKIGPWtIpMDrXwMAvNKQlhQ1gXV/tKyufElw/n6hrr6lvtfGhwXDi
        hHMsAF+8+KKWQjWgh0fttbIF3+3C56Ns8hgvgMQJT2nyWd7egwqn+LQa08uCEBEka3MOar
        Kzj39P66EZ/KQDD29VErlVOd97dPhaR8pOZvzcHxtLbU6rMAAAADAQABAAAAgA2QC5b4/T
        dZ3J0uSZs1yC5RV6w6RVUokl68Zm6WuF6E+7dyu6iogrBRF9eK6WVr9M/QPh9uG0zqPSaE
        fhobdm7KeycXmtDtrJnXE2ZSk4oU29++TvYZBrAqAli9aHlSArwiLnOIMzY/kIHoSJLJmd
        jwXykdQ7QAd93KPEnkaMzBAAAAQGTyp6/wWqtqpMmYJ5prCGNtpVOGthW5upeiuQUytE/K
        5pyPoq6dUCUxQpkprtkuNAv/ff9nW6yy1v2DWohKfaEAAABBAO3y+erRXmiMreMOAd1S84
        RK2E/LUHOvClQqf6GnVavmIgkxIYEgjcFiWv4xIkTc1/FN6aX5aT4MB3srvuM7sxEAAABB
        AMb6QAkvxo4hT/xKY0E0nG7zCUMXeBV35MEXQK0/InFC7aZ0tjzFsQJzLe/7q7ljIf+9/O
        rCqNhxgOrv7XrRuYMAAAAKYXNoQHNpbm9wZQE=
        -----END OPENSSH PRIVATE KEY-----
        """
        )

        conn = Connection(
            conn_id="openssh_pkey",
            host="localhost",
            conn_type="ssh",
            extra={"private_key": TEST_OPENSSH_PRIVATE_KEY},
        )
        create_connection_without_db(conn)
        hook = SSHHook(ssh_conn_id=conn.conn_id)
        assert isinstance(hook.pkey, paramiko.RSAKey)

    def test_oneline_key(self, create_connection_without_db, mock_supervisor_comms):
        TEST_ONELINE_KEY = "-----BEGIN OPENSSHPRIVATE KEY-----asdfg-----END OPENSSHPRIVATE KEY-----"
        conn = Connection(
            conn_id="openssh_pkey",
            host="localhost",
            conn_type="ssh",
            extra={"private_key": TEST_ONELINE_KEY},
        )
        create_connection_without_db(conn)
        with pytest.raises(AirflowException, match="Key must have BEGIN and END"):
            SSHHook(ssh_conn_id=conn.conn_id)

    @pytest.mark.flaky(reruns=5)
    def test_exec_ssh_client_command(self):
        hook = SSHHook(
            ssh_conn_id="ssh_default",
            no_host_key_check=True,
            conn_timeout=30,
            banner_timeout=100,
        )
        with hook.get_conn() as client:
            ret = hook.exec_ssh_client_command(
                client,
                "echo airflow",
                False,
                None,
                30,
            )
            assert ret == (0, b"airflow\n", b"")

    def test_command_timeout_success(self):
        hook = SSHHook(
            ssh_conn_id="ssh_default",
            no_host_key_check=True,
            conn_timeout=30,
            cmd_timeout=2,
            banner_timeout=100,
        )

        with hook.get_conn() as client:
            ret = hook.exec_ssh_client_command(
                client,
                "sleep 0.1; echo airflow",
                False,
                None,
            )
            assert ret == (0, b"airflow\n", b"")

    def test_command_timeout_fail(self):
        hook = SSHHook(
            ssh_conn_id="ssh_default",
            conn_timeout=30,
            cmd_timeout=0.001,
            banner_timeout=100,
        )

        mock_channel = mock.MagicMock(spec=paramiko.Channel)
        type(mock_channel).closed = mock.PropertyMock(return_value=False)
        mock_channel.recv_ready.return_value = False
        mock_channel.recv_stderr_ready.return_value = False
        mock_channel.exit_status_ready.return_value = False
        mock_channel.in_buffer = b""
        mock_channel.in_stderr_buffer = b""

        mock_stdout = mock.MagicMock(spec=paramiko.ChannelFile)
        mock_stdout.channel = mock_channel
        mock_stdin = mock.MagicMock(spec=paramiko.ChannelStdinFile)
        mock_stderr = mock.MagicMock(spec=paramiko.ChannelStderrFile)
        mock_stderr.channel = mock_channel

        mock_client = mock.MagicMock(spec=paramiko.SSHClient)
        mock_client.exec_command.return_value = (mock_stdin, mock_stdout, mock_stderr)

        mock_selector = mock.create_autospec(selectors.BaseSelector, instance=True)
        mock_selector.__enter__.return_value = mock_selector
        mock_selector.select.return_value = []

        with mock.patch(
            "airflow.providers.ssh.hooks.ssh.selectors.DefaultSelector",
            return_value=mock_selector,
            autospec=True,
        ):
            with pytest.raises(AirflowException, match="SSH command timed out"):
                hook.exec_ssh_client_command(mock_client, "sleep 1", False, None)

        assert mock_selector.select.call_args_list == [mock.call(pytest.approx(0.001))]

        assert mock_client.exec_command.call_args_list == [
            mock.call(command="sleep 1", get_pty=False, timeout=0.001, environment=None)
        ]
        assert mock.call() in mock_stdin.close.call_args_list
        assert mock.call() in mock_channel.shutdown_write.call_args_list
        assert mock.call() in mock_channel.shutdown_read.call_args_list
        assert mock.call() in mock_channel.close.call_args_list
        assert mock.call() in mock_stdout.close.call_args_list
        assert mock.call() in mock_stderr.close.call_args_list

    @pytest.mark.usefixtures("over_1024_open_fds")
    def test_exec_ssh_client_command_with_descriptors_above_fd_setsize(self, in_process_ssh_client):
        hook = SSHHook(remote_host="localhost", cmd_timeout=10)

        ret = hook.exec_ssh_client_command(in_process_ssh_client, "anything", False, None)

        assert ret == (3, b"out-1\nout-2\n", b"err-1\n")

    def test_command_timeout_not_set(self, monkeypatch):
        hook = SSHHook(
            ssh_conn_id="ssh_default",
            no_host_key_check=True,
            conn_timeout=30,
            cmd_timeout=None,
            banner_timeout=100,
        )

        # Mock the timeout to not wait for that many seconds
        monkeypatch.setattr("airflow.providers.ssh.hooks.ssh.CMD_TIMEOUT", 0.001)

        with hook.get_conn() as client:
            # sleeping for more secs than default timeout
            # to validate that no timeout is applied
            hook.exec_ssh_client_command(
                client,
                "sleep 0.1",
                environment=False,
                get_pty=None,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_no_host_key_check_true_and_allow_host_key_changes_true(self, ssh_mock):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_TRUE)
        with hook.get_conn():
            assert ssh_mock.return_value.set_missing_host_key_policy.called is True
            assert isinstance(
                ssh_mock.return_value.set_missing_host_key_policy.call_args.args[0], paramiko.AutoAddPolicy
            )
            assert ssh_mock.return_value.load_host_keys.called is False

    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_ssh_connection_with_no_host_key_check_true_and_allow_host_key_changes_false(self, ssh_mock):
        hook = SSHHook(ssh_conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_FALSE)

        with mock.patch("os.path.isfile", return_value=True, autospec=True):
            with hook.get_conn():
                assert ssh_mock.return_value.set_missing_host_key_policy.called is True
                assert isinstance(
                    ssh_mock.return_value.set_missing_host_key_policy.call_args.args[0],
                    paramiko.AutoAddPolicy,
                )
                assert ssh_mock.return_value.load_host_keys.called is True

        ssh_mock.reset_mock()
        with mock.patch("os.path.isfile", return_value=False, autospec=True):
            # Reset ssh hook to initial state
            hook = SSHHook(
                ssh_conn_id=self.CONN_SSH_WITH_NO_HOST_KEY_CHECK_TRUE_AND_ALLOW_HOST_KEY_CHANGES_FALSE
            )
            with hook.get_conn():
                assert ssh_mock.return_value.set_missing_host_key_policy.called is True
                assert isinstance(
                    ssh_mock.return_value.set_missing_host_key_policy.call_args.args[0],
                    paramiko.AutoAddPolicy,
                )
                assert ssh_mock.return_value.load_host_keys.called is False

    def test_connection_success(self):
        hook = SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True)
        status, msg = hook.test_connection()
        assert status is True
        assert msg == "Connection successfully tested"

    def test_connection_failure(self):
        hook = SSHHook(ssh_conn_id="ssh_default")
        hook.get_conn = mock.create_autospec(hook.get_conn, side_effect=Exception("Test failure case"))
        status, msg = hook.test_connection()
        assert status is False
        assert msg == "Test failure case"

    def test_ssh_connection_client_is_reused_if_open(self):
        hook = SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True)
        client1 = hook.get_conn()
        client2 = hook.get_conn()
        assert client1 is client2
        assert client2.get_transport().is_active()

    def test_ssh_connection_client_is_recreated_if_closed(self):
        hook = SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True)
        client1 = hook.get_conn()
        client1.close()
        client2 = hook.get_conn()
        assert client1 is not client2
        assert client2.get_transport().is_active()

    def test_ssh_connection_client_is_recreated_if_transport_closed(self):
        hook = SSHHook(ssh_conn_id="ssh_default", no_host_key_check=True)
        client1 = hook.get_conn()
        client1.get_transport().close()
        client2 = hook.get_conn()
        assert client1 is not client2
        assert client2.get_transport().is_active()

    @mock.patch("paramiko.SSHClient", autospec=True)
    @mock.patch("paramiko.ProxyCommand", autospec=True)
    def test_ssh_hook_with_proxy_command(self, mock_proxy_command, mock_ssh_client):
        # Mock transport and proxy command behavior
        mock_transport = mock.MagicMock(spec=paramiko.Transport)
        mock_ssh_client.return_value.get_transport.return_value = mock_transport

        # Create the SSHHook with the proxy command
        host_proxy_cmd = "ncat --proxy-auth proxy_user:**** --proxy proxy_host:port %h %p"
        hook = SSHHook(
            remote_host="example.com",
            username="user",
            host_proxy_cmd=host_proxy_cmd,
        )
        hook.get_conn()

        mock_proxy_command.assert_called_once_with(host_proxy_cmd)
        mock_ssh_client.return_value.connect.assert_called_once_with(
            hostname="example.com",
            username="user",
            timeout=None,
            compress=True,
            port=22,
            sock=mock_proxy_command.return_value,
            look_for_keys=True,
            banner_timeout=30.0,
            auth_timeout=None,
        )

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_with_local_port(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
            key_file="fake.file",
        )

        with hook.get_tunnel(remote_port=5432, local_port=15432):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="localhost",
                remote_port=5432,
                local_port=15432,
                logger=hook.log,
            )

    @mock.patch("airflow.providers.ssh.hooks.ssh.SSHTunnel", autospec=True)
    @mock.patch("airflow.providers.ssh.hooks.ssh.paramiko.SSHClient", autospec=True)
    def test_tunnel_with_remote_host(self, ssh_client_mock, tunnel_mock):
        hook = SSHHook(
            remote_host="remote_host",
            port="port",
            username="username",
            conn_timeout=10,
            key_file="fake.file",
        )

        with hook.get_tunnel(remote_port=5432, remote_host="dbhost"):
            tunnel_mock.assert_called_once_with(
                ssh_client=ssh_client_mock.return_value,
                remote_host="dbhost",
                remote_port=5432,
                local_port=None,
                logger=hook.log,
            )


class TestSSHTunnel:
    """Tests for the SSHTunnel class."""

    def test_deprecation_warning_on_start(self):
        """Calling .start() should emit a DeprecationWarning."""
        import warnings

        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        tunnel = SSHTunnel(ssh_client, "remote", 5432)
        try:
            with warnings.catch_warnings(record=True) as w:
                warnings.simplefilter("always")
                tunnel.start()
                assert len(w) == 1
                assert issubclass(w[0].category, DeprecationWarning)
                assert "deprecated" in str(w[0].message).lower()
        finally:
            tunnel._stop_forwarding()

    def test_deprecation_warning_on_stop(self):
        """Calling .stop() should emit a DeprecationWarning."""
        import warnings

        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        tunnel = SSHTunnel(ssh_client, "remote", 5432)
        try:
            tunnel._start_forwarding()
            with warnings.catch_warnings(record=True) as w:
                warnings.simplefilter("always")
                tunnel.stop()
                assert len(w) == 1
                assert issubclass(w[0].category, DeprecationWarning)
                assert "deprecated" in str(w[0].message).lower()
        finally:
            tunnel._stop_forwarding()

    def test_getattr_migration_hint(self):
        """Accessing SSHTunnelForwarder-specific attrs raises AttributeError with migration hint."""
        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        tunnel = SSHTunnel(ssh_client, "remote", 5432)
        try:
            with pytest.raises(AttributeError, match="SSHTunnelForwarder has been replaced"):
                tunnel.tunnel_is_up
            with pytest.raises(AttributeError, match="SSHTunnelForwarder has been replaced"):
                tunnel.skip_tunnel_checkup
        finally:
            tunnel._stop_forwarding()

    def test_getattr_unknown_attr(self):
        """Accessing a truly unknown attr raises a normal AttributeError."""
        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        tunnel = SSHTunnel(ssh_client, "remote", 5432)
        try:
            with pytest.raises(AttributeError, match="has no attribute 'nonexistent'"):
                tunnel.nonexistent
        finally:
            tunnel._stop_forwarding()

    def test_ephemeral_port(self):
        """When local_port is None, an ephemeral port is assigned."""
        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        tunnel = SSHTunnel(ssh_client, "remote", 5432)
        try:
            assert tunnel.local_bind_port > 0
            assert tunnel.local_bind_address == ("localhost", tunnel.local_bind_port)
        finally:
            tunnel._stop_forwarding()

    def test_explicit_port(self):
        """When local_port is given, it binds to that port."""
        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        tunnel = SSHTunnel(ssh_client, "remote", 5432, local_port=19999)
        try:
            assert tunnel.local_bind_port == 19999
        finally:
            tunnel._stop_forwarding()

    def test_context_manager(self):
        """Context manager enters and exits cleanly."""
        from airflow.providers.ssh.tunnel import SSHTunnel

        ssh_client = mock.MagicMock(spec=paramiko.SSHClient)
        with SSHTunnel(ssh_client, "remote", 5432) as tunnel:
            assert tunnel.local_bind_port > 0

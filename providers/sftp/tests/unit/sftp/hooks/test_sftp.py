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

import datetime
import json
import os
import shutil
import stat
import subprocess
import sys
import textwrap
from contextlib import nullcontext
from io import BytesIO, StringIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, PropertyMock, call, patch

import asyncssh
import paramiko
import pytest
from asyncssh import SFTPAttrs, SFTPNoSuchFile
from asyncssh.sftp import SFTPName
from paramiko.client import SSHClient
from paramiko.sftp_client import SFTPClient

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.sftp.hooks.sftp import CHUNK_SIZE, SFTPHook, SFTPHookAsync, SFTPOperation


async def _iterate_blocks(*blocks):
    """Yield ``(offset, data)`` blocks as ``SFTPClientFile.read_parallel`` does; raise an exception item."""
    for block in blocks:
        if isinstance(block, Exception):
            raise block
        yield block


def generate_host_key(pkey: paramiko.PKey):
    with StringIO() as key_fh:
        pkey.write_private_key(key_fh)
        key_fh.seek(0)
        key_obj = paramiko.RSAKey(file_obj=key_fh)
    return key_obj.get_base64()


TMP_DIR_FOR_TESTS = "tests_sftp_hook_dir"
SUB_DIR = "sub_dir"
TMP_FILE_FOR_TESTS = "test_file.txt"
ANOTHER_FILE_FOR_TESTS = "test_file_1.txt"
LOG_FILE_FOR_TESTS = "test_log.log"
FIFO_FOR_TESTS = "test_fifo"

SFTP_CONNECTION_USER = "root"

TEST_PKEY = paramiko.RSAKey.generate(4096)
TEST_HOST_KEY = generate_host_key(pkey=TEST_PKEY)
TEST_KEY_FILE = "~/.ssh/id_rsa"


class TestSFTPHook:
    def update_connection(self, login):
        import os

        # Get the current connection from environment variable to find the old login
        old_connection = os.environ.get("AIRFLOW_CONN_SFTP_DEFAULT")
        old_login = "airflow"  # default fallback

        if old_connection:
            try:
                old_conn = Connection.from_json(old_connection)
                old_login = old_conn.login
            except Exception:
                pass

        # Set the connection as an environment variable
        new_connection = Connection(
            conn_id="sftp_default",
            conn_type="sftp",
            host="localhost",
            login=login,
            password="airflow",
            extra="",  # clear out extra so it doesn't look for a key file
        )
        os.environ[f"AIRFLOW_CONN_{new_connection.conn_id.upper()}"] = new_connection.as_json()

        return old_login

    def _create_additional_test_file(self, file_name):
        with open(os.path.join(self.temp_dir, file_name), "a") as file:
            file.write("Test file")

    @pytest.fixture(autouse=True)
    def setup_test_cases(self, tmp_path_factory):
        """Define default connection during tests and create directory structure."""
        temp_dir = tmp_path_factory.mktemp("sftp-temp")
        self.old_login = self.update_connection(SFTP_CONNECTION_USER)
        self.hook = SFTPHook(no_host_key_check=True)
        os.makedirs(os.path.join(temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR))

        for file_name in [TMP_FILE_FOR_TESTS, ANOTHER_FILE_FOR_TESTS, LOG_FILE_FOR_TESTS]:
            with open(os.path.join(temp_dir, file_name), "a") as file:
                file.write("Test file")
        with open(os.path.join(temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR, TMP_FILE_FOR_TESTS), "a") as file:
            file.write("Test file")
        try:
            os.mkfifo(os.path.join(temp_dir, TMP_DIR_FOR_TESTS, FIFO_FOR_TESTS))
        except AttributeError:
            os.makedirs(os.path.join(temp_dir, TMP_DIR_FOR_TESTS, FIFO_FOR_TESTS))

        self.temp_dir = str(temp_dir)

        yield

        shutil.rmtree(os.path.join(temp_dir, TMP_DIR_FOR_TESTS))
        for file_name in [TMP_FILE_FOR_TESTS, ANOTHER_FILE_FOR_TESTS, LOG_FILE_FOR_TESTS]:
            os.remove(os.path.join(temp_dir, file_name))
        self.update_connection(self.old_login)

    def test_get_conn(self):
        output = self.hook.get_conn()
        assert isinstance(output, paramiko.SFTPClient)
        assert self.hook.conn is not None

    def test_close_conn(self):
        self.hook.conn = self.hook.get_conn()
        assert self.hook.conn is not None
        self.hook.close_conn()
        assert self.hook.conn is None

    def test_get_managed_conn(self):
        with self.hook.get_managed_conn() as conn1:
            assert isinstance(conn1, paramiko.SFTPClient)
            with self.hook.get_managed_conn() as conn2:
                assert conn1 == conn2
                assert self.hook.get_conn_count() == 2
            assert self.hook.get_conn_count() == 1
        assert self.hook.get_conn_count() == 0
        assert self.hook.conn is None

    @patch("paramiko.SSHClient")
    @patch("paramiko.ProxyCommand")
    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_proxy_command_cache_invalidated_after_connection_closed(
        self, mock_get_connection, mock_proxy_command, mock_ssh_client
    ):
        """
        Assert that the ProxyCommand gets invalidated after the connection is closed
        """

        mock_connection = MagicMock()
        mock_connection.login = "user"
        mock_connection.password = None
        mock_connection.host = "example.com"
        mock_connection.port = 22
        mock_connection.extra = None
        mock_get_connection.return_value = mock_connection

        mock_sftp_client = MagicMock(spec=SFTPClient)
        mock_ssh_client.open_sftp.return_value = mock_sftp_client

        mock_transport = MagicMock()
        mock_ssh_client.return_value.get_transport.return_value = mock_transport
        mock_proxy_command.return_value = MagicMock()

        host_proxy_cmd = "ncat --proxy-auth proxy_user:**** --proxy proxy_host:port %h %p"
        prev_proxy_command = None

        hook = SFTPHook(
            remote_host="example.com",
            username="user",
            host_proxy_cmd=host_proxy_cmd,
        )

        with hook.get_managed_conn() as _:
            assert hasattr(self.hook, "host_proxy")
            prev_proxy_command = hook.host_proxy

        mock_proxy_command.return_value = MagicMock()

        assert prev_proxy_command != hook.host_proxy

    @patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn")
    def test_get_close_conn(self, mock_get_conn):
        mock_sftp_client = MagicMock(spec=SFTPClient)
        mock_ssh_client = MagicMock(spec=SSHClient)
        mock_ssh_client.open_sftp.return_value = mock_sftp_client
        mock_get_conn.return_value = mock_ssh_client

        with SFTPHook().get_managed_conn() as conn:
            assert conn == mock_sftp_client

        mock_sftp_client.close.assert_called_once()
        mock_ssh_client.close.assert_called_once()

    def test_describe_directory(self):
        output = self.hook.describe_directory(self.temp_dir)
        assert TMP_DIR_FOR_TESTS in output

    def test_list_directory(self):
        output = self.hook.list_directory(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert output is not None
        assert output == [SUB_DIR, FIFO_FOR_TESTS]

    def test_list_directory_non_recursive_default(self):
        """Assert that default list_directory returns one-level entry names only."""
        output = self.hook.list_directory(
            path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS), recursive=False
        )
        assert output is not None
        assert output == [SUB_DIR, FIFO_FOR_TESTS]

    def test_list_directory_recursive_returns_relative_file_entries(self):
        """Assert that recursive list_directory returns file-only relative paths."""
        # The temp directory structure is:
        # - TMP_DIR_FOR_TESTS/
        #   - SUB_DIR/
        #     - TMP_FILE_FOR_TESTS (file)
        #   - FIFO_FOR_TESTS (fifo)
        output = self.hook.list_directory(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS), recursive=True)
        assert output is not None
        # Should only return files, not directories or fifos, with relative paths
        expected_files = [os.path.join(SUB_DIR, TMP_FILE_FOR_TESTS)]
        assert sorted(output) == sorted(expected_files)

    def test_list_directory_path_does_not_exist(self):
        """Assert that list_directory returns None when path does not exist."""
        non_existent_path = os.path.join(self.temp_dir, "non_existent_dir")
        output = self.hook.list_directory(path=non_existent_path)
        assert output is None

    def test_list_directory_recursive_path_does_not_exist(self):
        """Assert that recursive list_directory returns None when path does not exist."""
        non_existent_path = os.path.join(self.temp_dir, "non_existent_dir")
        output = self.hook.list_directory(path=non_existent_path, recursive=True)
        assert output is None

    def test_mkdir(self):
        new_dir_name = "mk_dir"
        self.hook.mkdir(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_name))
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert new_dir_name in output
        # test the directory has default permissions to 777 - umask
        umask = 0o022
        with self.hook.get_managed_conn() as conn:
            output = conn.lstat(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_name))
            assert output.st_mode & 0o777 == 0o777 - umask

    def test_create_and_delete_directory(self):
        new_dir_name = "new_dir"
        self.hook.create_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_name))
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert new_dir_name in output
        # test the directory has default permissions to 777
        umask = 0o022
        with self.hook.get_managed_conn() as conn:
            output = conn.lstat(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_name))
            assert output.st_mode & 0o777 == 0o777 - umask
        # test directory already exists for code coverage, should not raise an exception
        self.hook.create_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_name))
        # test path already exists and is a file, should raise an exception
        with pytest.raises(AirflowException, match="already exists and is a file"):
            self.hook.create_directory(
                os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR, TMP_FILE_FOR_TESTS)
            )
        self.hook.delete_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_name))
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert new_dir_name not in output

    def test_create_and_delete_directories(self):
        base_dir = "base_dir"
        sub_dir = "sub_dir"
        new_dir_path = os.path.join(base_dir, sub_dir)
        self.hook.create_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_path))
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert base_dir in output
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, base_dir))
        assert sub_dir in output
        self.hook.delete_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir_path))
        self.hook.delete_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, base_dir))
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert new_dir_path not in output
        assert base_dir not in output

    def test_create_and_delete_directory_with_files(self):
        new_dir = "new_dir"
        sub_dir = "sub_dir"
        additional_file = "additional_file.txt"
        self.hook.create_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir))
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert new_dir in output
        self.hook.create_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir, sub_dir))
        self._create_additional_test_file(file_name=additional_file)
        self.hook.store_file(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir, additional_file),
            local_full_path=os.path.join(self.temp_dir, additional_file),
        )
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir))
        assert sub_dir in output
        assert additional_file in output
        self.hook.delete_directory(
            os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, new_dir), include_files=True
        )
        output = self.hook.describe_directory(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert new_dir not in output

    def test_store_retrieve_and_delete_file(self):
        self.hook.store_file(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS),
            local_full_path=os.path.join(self.temp_dir, TMP_FILE_FOR_TESTS),
        )
        output = self.hook.list_directory(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert output == [SUB_DIR, FIFO_FOR_TESTS, TMP_FILE_FOR_TESTS]
        retrieved_file_name = "retrieved.txt"
        self.hook.retrieve_file(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS),
            local_full_path=os.path.join(self.temp_dir, retrieved_file_name),
        )
        assert retrieved_file_name in os.listdir(self.temp_dir)
        os.remove(os.path.join(self.temp_dir, retrieved_file_name))
        self.hook.delete_file(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS))
        output = self.hook.list_directory(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert output == [SUB_DIR, FIFO_FOR_TESTS]

    def test_store_retrieve_and_delete_file_using_buffer(self):
        file_contents = BytesIO(b"Test file")
        self.hook.store_file(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS),
            local_full_path=file_contents,
        )
        output = self.hook.list_directory(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert output == [SUB_DIR, FIFO_FOR_TESTS, TMP_FILE_FOR_TESTS]
        retrieved_file_contents = BytesIO()
        self.hook.retrieve_file(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS),
            local_full_path=retrieved_file_contents,
        )
        assert retrieved_file_contents.getvalue() == file_contents.getvalue()
        self.hook.delete_file(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS))
        output = self.hook.list_directory(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        assert output == [SUB_DIR, FIFO_FOR_TESTS]

    def test_get_mod_time(self):
        self.hook.store_file(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS),
            local_full_path=os.path.join(self.temp_dir, TMP_FILE_FOR_TESTS),
        )
        output = self.hook.get_mod_time(
            path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, TMP_FILE_FOR_TESTS)
        )
        assert len(output) == 14

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_no_host_key_check_default(self, get_connection):
        connection = Connection(login="login", host="host")
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.no_host_key_check is False

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_no_host_key_check_enabled(self, get_connection):
        connection = Connection(login="login", host="host", extra='{"no_host_key_check": true}')

        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.no_host_key_check is True

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_no_host_key_check_disabled(self, get_connection):
        connection = Connection(login="login", host="host", extra='{"no_host_key_check": false}')

        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.no_host_key_check is False

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_ciphers(self, get_connection):
        connection = Connection(login="login", host="host", extra='{"ciphers": ["A", "B", "C"]}')

        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.ciphers == ["A", "B", "C"]

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_no_host_key_check_disabled_for_all_but_true(self, get_connection):
        connection = Connection(login="login", host="host", extra='{"no_host_key_check": "foo"}')

        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.no_host_key_check is False

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_no_host_key_check_ignore(self, get_connection):
        """``ignore_hostkey_verification`` is a deprecated alias for ``no_host_key_check``."""
        connection = Connection(login="login", host="host", extra='{"ignore_hostkey_verification": true}')

        get_connection.return_value = connection
        with pytest.warns(AirflowProviderDeprecationWarning, match="ignore_hostkey_verification"):
            hook = SFTPHook()
        assert hook.no_host_key_check is True

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_host_key_default(self, get_connection):
        connection = Connection(login="login", host="host")
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.host_key is None

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_host_key(self, get_connection):
        connection = Connection(
            login="login",
            host="host",
            extra=json.dumps({"host_key": TEST_HOST_KEY}),
        )
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.host_key.get_base64() == TEST_HOST_KEY

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_host_key_with_type(self, get_connection):
        connection = Connection(
            login="login",
            host="host",
            extra=json.dumps({"host_key": "ssh-rsa " + TEST_HOST_KEY}),
        )
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.host_key.get_base64() == TEST_HOST_KEY

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_host_key_with_no_host_key_check(self, get_connection):
        connection = Connection(login="login", host="host", extra=json.dumps({"host_key": TEST_HOST_KEY}))
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.host_key is not None

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_key_content_as_str(self, get_connection):
        file_obj = StringIO()
        TEST_PKEY.write_private_key(file_obj)
        file_obj.seek(0)
        key_content_str = file_obj.read()

        connection = Connection(
            login="login",
            host="host",
            extra=json.dumps(
                {
                    "private_key": key_content_str,
                }
            ),
        )
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.pkey == TEST_PKEY
        assert hook.key_file is None

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_key_file(self, get_connection):
        connection = Connection(
            login="login",
            host="host",
            extra=json.dumps(
                {
                    "key_file": TEST_KEY_FILE,
                }
            ),
        )
        get_connection.return_value = connection
        hook = SFTPHook()
        assert hook.key_file == TEST_KEY_FILE

    @pytest.mark.parametrize(
        ("path", "exists"),
        [
            (TMP_DIR_FOR_TESTS, True),
            (TMP_FILE_FOR_TESTS, True),
            (TMP_DIR_FOR_TESTS + "abc", False),
            (TMP_DIR_FOR_TESTS + "/abc", False),
        ],
    )
    def test_path_exists(self, path, exists):
        path = os.path.join(self.temp_dir, path)
        result = self.hook.path_exists(path)
        assert result == exists

    @pytest.mark.parametrize(
        ("path", "prefix", "delimiter", "match"),
        [
            ("test/path/file.bin", None, None, True),
            ("test/path/file.bin", "test", None, True),
            ("test/path/file.bin", "test/", None, True),
            ("test/path/file.bin", None, "bin", True),
            ("test/path/file.bin", "test", "bin", True),
            ("test/path/file.bin", "test/", "file.bin", True),
            ("test/path/file.bin", None, "file.bin", True),
            ("test/path/file.bin", "diff", None, False),
            ("test/path/file.bin", "test//", None, False),
            ("test/path/file.bin", None, ".txt", False),
            ("test/path/file.bin", "diff", ".txt", False),
        ],
    )
    def test_path_match(self, path, prefix, delimiter, match):
        result = self.hook._is_path_match(path=path, prefix=prefix, delimiter=delimiter)
        assert result == match

    def test_get_tree_map(self):
        tree_map = self.hook.get_tree_map(path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))
        files, dirs, unknowns = tree_map

        assert files == [os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR, TMP_FILE_FOR_TESTS)]
        assert dirs == [os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR)]
        assert unknowns == [os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, FIFO_FOR_TESTS)]

    @patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn")
    def test_connection_failure(self, mock_get_conn):
        mock_ssh_client = MagicMock(spec=SSHClient)
        type(mock_ssh_client.open_sftp.return_value).normalize = PropertyMock(
            side_effect=Exception("Connection Error")
        )
        mock_get_conn.return_value = mock_ssh_client

        hook = SFTPHook()
        status, msg = hook.test_connection()

        assert status is False
        assert msg == "Connection Error"

    @pytest.mark.parametrize(
        "test_connection_side_effect",
        [
            (lambda arg: (True, "Connection successfully tested")),
            (lambda arg: RuntimeError("Test connection failed")),
        ],
    )
    @patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn")
    def test_context_manager(self, mock_get_conn, test_connection_side_effect):
        mock_sftp_client = MagicMock(spec=SFTPClient)
        mock_ssh_client = MagicMock(spec=SSHClient)
        mock_ssh_client.open_sftp.return_value = mock_sftp_client
        mock_get_conn.return_value = mock_ssh_client

        type(mock_sftp_client.normalize.return_value).normalize = PropertyMock(
            side_effect=test_connection_side_effect
        )

        hook = SFTPHook()
        if isinstance(test_connection_side_effect, RuntimeError):
            with pytest.raises(RuntimeError, match="Test connection failed"):
                hook.test_connection()
        else:
            status, msg = hook.test_connection()

            assert status is True
            assert msg == "Connection successfully tested"

        mock_ssh_client.open_sftp.assert_called_once()
        mock_sftp_client.close.assert_called()

    def test_get_suffix_pattern_match(self):
        output = self.hook.get_file_by_pattern(self.temp_dir, "*.txt")
        # In CI files might have different name, so we check that file found rather than actual name
        assert output, TMP_FILE_FOR_TESTS

    def test_get_prefix_pattern_match(self):
        output = self.hook.get_file_by_pattern(self.temp_dir, "test*")
        # In CI files might have different name, so we check that file found rather than actual name
        assert output, TMP_FILE_FOR_TESTS

    def test_get_pattern_not_match(self):
        output = self.hook.get_file_by_pattern(self.temp_dir, "*.text")
        assert output == ""

    def test_get_several_pattern_match(self):
        output = self.hook.get_file_by_pattern(self.temp_dir, "*.log")
        assert output == LOG_FILE_FOR_TESTS

    def test_get_first_pattern_match(self):
        output = self.hook.get_file_by_pattern(self.temp_dir, "test_*.txt")
        assert output == TMP_FILE_FOR_TESTS

    def test_get_middle_pattern_match(self):
        output = self.hook.get_file_by_pattern(self.temp_dir, "*_file_*.txt")
        assert output == ANOTHER_FILE_FOR_TESTS

    def test_get_none_matched_files(self):
        output = self.hook.get_files_by_pattern(self.temp_dir, "*.text")
        assert output == []

    def test_get_matched_files_several_pattern(self):
        output = self.hook.get_files_by_pattern(self.temp_dir, "*.log")
        assert output == [LOG_FILE_FOR_TESTS]

    def test_get_all_matched_files(self):
        output = self.hook.get_files_by_pattern(self.temp_dir, "test_*.txt")
        assert sorted(output) == [TMP_FILE_FOR_TESTS, ANOTHER_FILE_FOR_TESTS]

    def test_get_matched_files_with_different_pattern(self):
        output = self.hook.get_files_by_pattern(self.temp_dir, "*_file_*.txt")
        assert output == [ANOTHER_FILE_FOR_TESTS]

    def test_store_and_retrieve_directory(self):
        stored_dir_name = "stored_dir"
        self.hook.store_directory(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name),
            local_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR),
        )
        output = self.hook.list_directory(
            path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name)
        )
        assert output == [TMP_FILE_FOR_TESTS]
        retrieved_dir_name = "retrieved_dir"
        self.hook.retrieve_directory(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name),
            local_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, retrieved_dir_name),
        )
        assert retrieved_dir_name in os.listdir(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))

    def test_store_and_retrieve_directory_concurrently(self):
        stored_dir_name = "stored_dir"
        # The default of os.cpu_count() workers opens one SSH connection per worker, one after
        # another, so on large or throttled hosts the test's runtime can outgrow the per-test timeout.
        self.hook.store_directory_concurrently(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name),
            local_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR),
            workers=4,
        )
        output = self.hook.list_directory(
            path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name)
        )
        assert output == [TMP_FILE_FOR_TESTS]
        retrieved_dir_name = "retrieved_dir"
        self.hook.retrieve_directory_concurrently(
            remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name),
            local_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, retrieved_dir_name),
            workers=4,
        )
        assert retrieved_dir_name in os.listdir(os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS))

    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_build_worker_hook_inherits_parent_overrides(self, mock_get_connection):
        """
        Regression test for #73585.

        SFTPHook._build_worker_hook() must copy the parent hook's *effective*
        connection settings (constructor overrides merged with the connection)
        onto the worker hook it builds for concurrent transfers, not just
        ssh_conn_id / no_host_key_check.
        """
        mock_connection = MagicMock(spec=Connection)
        mock_connection.login = "conn_user"
        mock_connection.password = "conn_pass"
        mock_connection.host = "conn.example.com"
        mock_connection.port = 2222
        mock_connection.extra = None
        mock_get_connection.return_value = mock_connection

        parent_hook = SFTPHook(
            ssh_conn_id="sftp_default",
            remote_host="override.example.com",
            port=2022,
            username="override_user",
            password="override_pass",
            key_file="/tmp/override_key",
            conn_timeout=42,
            host_proxy_cmd="ncat --proxy proxy_host:1234 %h %p",
        )
        # Simulate values that only ever come from the connection's `extra`
        # field (no constructor parameter exists for these on SSHHook).
        parent_hook.no_host_key_check = False
        parent_hook.allow_host_key_change = True
        parent_hook.look_for_keys = False

        worker_hook = parent_hook._build_worker_hook()

        assert worker_hook is not parent_hook
        assert worker_hook.remote_host == "override.example.com"
        assert worker_hook.port == 2022
        assert worker_hook.username == "override_user"
        assert worker_hook.password == "override_pass"
        assert worker_hook.key_file == "/tmp/override_key"
        assert worker_hook.conn_timeout == 42
        assert worker_hook.host_proxy_cmd == "ncat --proxy proxy_host:1234 %h %p"
        assert worker_hook.no_host_key_check is False
        assert worker_hook.allow_host_key_change is True
        assert worker_hook.look_for_keys is False

    def test_store_and_retrieve_directory_concurrently_use_parent_overrides(self):
        """
        Regression test for #73585.

        store_directory_concurrently() and retrieve_directory_concurrently() must build
        every worker hook via self._build_worker_hook(), so each worker inherits the
        parent hook's effective remote_host/port/username instead of falling back to
        the connection's own defaults.
        """
        workers = 2
        built_hooks = []
        original_build = SFTPHook._build_worker_hook

        def spy_build(hook_self):
            worker_hook = original_build(hook_self)
            built_hooks.append(worker_hook)
            return worker_hook

        with (
            patch.object(SFTPHook, "_build_worker_hook", autospec=True, side_effect=spy_build) as mock_build,
        ):
            stored_dir_name = "stored_dir_override"
            self.hook.store_directory_concurrently(
                remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name),
                local_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, SUB_DIR),
                workers=workers,
            )
            # Value-level assertions (remote_host/port/username/etc.) are covered by
            # test_build_worker_hook_inherits_parent_overrides; this test only checks
            # that every worker hook is built via self._build_worker_hook().
            assert mock_build.call_count == workers

            built_hooks.clear()
            mock_build.reset_mock()

            retrieved_dir_name = "retrieved_dir_override"
            self.hook.retrieve_directory_concurrently(
                remote_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, stored_dir_name),
                local_full_path=os.path.join(self.temp_dir, TMP_DIR_FOR_TESTS, retrieved_dir_name),
                workers=workers,
            )
            assert mock_build.call_count == workers

    def test_concurrent_transfer_passes_effective_host_key_policy_to_worker(self, tmp_path):
        connection = Connection(
            conn_id="sftp_default",
            conn_type="sftp",
            host="connection.example.com",
            login="user",
            extra=json.dumps({"host_key": f"ssh-rsa {TEST_HOST_KEY}", "no_host_key_check": True}),
        )
        built_hooks = []
        original_build = SFTPHook._build_worker_hook

        def spy_build(hook_self):
            worker_hook = original_build(hook_self)
            built_hooks.append(worker_hook)
            return worker_hook

        with (
            patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection", return_value=connection),
            patch.object(SFTPHook, "get_managed_conn", return_value=nullcontext()),
            patch.object(SFTPHook, "path_exists", return_value=False),
            patch.object(SFTPHook, "create_directory"),
            patch.object(SFTPHook, "_build_worker_hook", autospec=True, side_effect=spy_build) as mock_build,
        ):
            parent_hook = SFTPHook(ssh_conn_id="sftp_default", no_host_key_check=False)
            parent_hook.store_directory_concurrently(
                remote_full_path="/remote/target",
                local_full_path=str(tmp_path),
                workers=1,
            )

        mock_build.assert_called_once()
        assert parent_hook.no_host_key_check is False
        assert built_hooks[0].no_host_key_check is False

    @patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn", autospec=True)
    def test_get_managed_conn_closes_ssh_connection_when_sftp_fails_to_start(self, mock_get_conn):
        refused_client = MagicMock(spec=SSHClient)
        refused_client.open_sftp.side_effect = paramiko.SSHException("SFTP refused")
        working_client = MagicMock(spec=SSHClient)
        mock_get_conn.side_effect = [refused_client, working_client]
        self.hook.host_proxy = MagicMock(spec=paramiko.ProxyCommand)

        with pytest.raises(paramiko.SSHException, match="SFTP refused"):
            with self.hook.get_managed_conn():
                pass

        refused_client.close.assert_called_once_with()
        assert "host_proxy" not in vars(self.hook)
        with self.hook.get_managed_conn() as conn:
            assert conn is working_client.open_sftp.return_value
        working_client.close.assert_called_once_with()

    @pytest.mark.parametrize(
        ("refused_connection", "opened_connections"),
        [
            pytest.param(None, 4, id="all-workers-connect"),
            pytest.param(4, 3, id="third-worker-refused"),
        ],
    )
    @pytest.mark.parametrize(
        ("method", "local_dir"),
        [("store_directory_concurrently", "upload"), ("retrieve_directory_concurrently", "download")],
    )
    @patch.object(SFTPHook, "create_directory", autospec=True)
    @patch.object(SFTPHook, "path_exists", autospec=True, return_value=False)
    @patch.object(
        SFTPHook, "get_tree_map", autospec=True, return_value=(["/remote/a.csv", "/remote/b.csv"], [], [])
    )
    @patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn", autospec=True)
    def test_concurrent_transfer_closes_worker_connections(
        self,
        mock_get_conn,
        mock_get_tree_map,
        mock_path_exists,
        mock_create_directory,
        method,
        local_dir,
        refused_connection,
        opened_connections,
        tmp_path,
    ):
        ssh_clients = []

        def connect(hook):
            if len(ssh_clients) + 1 == refused_connection:
                raise paramiko.SSHException("Connection refused")
            ssh_client = MagicMock(spec=SSHClient)
            ssh_client.open_sftp.return_value = MagicMock(spec=SFTPClient)
            ssh_clients.append(ssh_client)
            return ssh_client

        mock_get_conn.side_effect = connect
        upload = tmp_path / "upload"
        upload.mkdir()
        (upload / "a.csv").write_text("a")
        (upload / "b.csv").write_text("b")

        with pytest.raises(paramiko.SSHException) if refused_connection else nullcontext():
            getattr(self.hook, method)("/remote", str(tmp_path / local_dir), workers=3)

        assert len(ssh_clients) == opened_connections
        for ssh_client in ssh_clients:
            ssh_client.close.assert_called_once()

    def test_validate_within_directory_rejects_escape(self):
        base = os.path.join(self.temp_dir, "download")
        with pytest.raises(ValueError, match="outside the destination directory"):
            SFTPHook._validate_within_directory(base, os.path.join(base, "..", "victim"))
        # An in-bounds candidate is returned unchanged.
        inside = os.path.join(base, "sub", "file")
        assert SFTPHook._validate_within_directory(base, inside) == inside

    def test_retrieve_directory_rejects_server_path_traversal(self):
        # A remote SFTP server can return a directory-entry name containing ".."
        # so the recursive download would escape the local destination directory.
        remote = "/srv/export"
        local = os.path.join(self.temp_dir, "download_traversal")
        escaping_file = "/srv/export/../victim/payload"
        with (
            patch.object(SFTPHook, "get_tree_map", return_value=([escaping_file], [], [])),
            patch.object(SFTPHook, "retrieve_file") as mock_retrieve,
        ):
            with pytest.raises(ValueError, match="outside the destination directory"):
                self.hook.retrieve_directory(remote_full_path=remote, local_full_path=local)
            mock_retrieve.assert_not_called()
        assert not os.path.exists(os.path.join(self.temp_dir, "victim"))

    @patch("paramiko.SSHClient")
    @patch("paramiko.ProxyCommand")
    @patch("airflow.providers.sftp.hooks.sftp.SFTPHook.get_connection")
    def test_sftp_hook_with_proxy_command(self, mock_get_connection, mock_proxy_command, mock_ssh_client):
        # Mock the connection to not have a password
        mock_connection = MagicMock()
        mock_connection.login = "user"
        mock_connection.password = None
        mock_connection.host = "example.com"
        mock_connection.port = 22
        mock_connection.extra = None
        mock_get_connection.return_value = mock_connection

        mock_sftp_client = MagicMock(spec=SFTPClient)
        mock_ssh_client.open_sftp.return_value = mock_sftp_client

        mock_transport = MagicMock()
        mock_ssh_client.return_value.get_transport.return_value = mock_transport
        mock_proxy_command.return_value = MagicMock()

        host_proxy_cmd = "ncat --proxy-auth proxy_user:**** --proxy proxy_host:port %h %p"

        hook = SFTPHook(
            remote_host="example.com",
            username="user",
            host_proxy_cmd=host_proxy_cmd,
        )

        with hook.get_managed_conn() as _:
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


class MockSFTPClient:
    def __init__(self):
        pass

    async def listdir(self, path: str):
        if path == "/path/does_not/exist/":
            raise SFTPNoSuchFile("File does not exist")
        return ["..", ".", "file"]

    async def readdir(self, path: str):
        if path == "/path/does_not/exist/":
            raise SFTPNoSuchFile("File does not exist")
        return [SFTPName(".."), SFTPName("."), SFTPName("file")]

    async def stat(self, path: str):
        if path == "/path/does_not/exist/":
            raise SFTPNoSuchFile("No files matching")
        sftp_obj = SFTPAttrs()
        sftp_obj.mtime = 1667302566
        return sftp_obj


class MockSSHClient:
    def __init__(self):
        pass

    async def start_sftp_client(self):
        return MockSFTPClient()


DEFAULT_KNOWN_HOSTS_PATH = os.path.expanduser("~/.ssh/known_hosts")


class MockAirflowConnection:
    def __init__(self, known_hosts="~/.ssh/known_hosts"):
        self.host = "localhost"
        self.port = 22
        self.login = "username"
        self.password = "password"
        self.extra = """
        {
            "key_file": "~/keys/my_key",
            "known_hosts": "unused",
            "passphrase": "mypassphrase"
        }
        """
        self.extra_dejson = {
            "key_file": "~/keys/my_key",
            "known_hosts": known_hosts,
            "passphrase": "mypassphrase",
        }


class MockAirflowConnectionWithHostKey:
    def __init__(self, host_key: str | None = None, no_host_key_check: bool = False, port: int = 22):
        self.host = "localhost"
        self.port = port
        self.login = "username"
        self.password = "password"
        self.extra = f'{{ "no_host_key_check": {no_host_key_check}, "host_key": {host_key} }}'
        self.extra_dejson = {
            "no_host_key_check": no_host_key_check,
            "host_key": host_key,
            "key_file": "~/keys/my_key",
            "private_key": "~/keys/my_key",
        }


class MockAirflowConnectionWithPrivate:
    def __init__(self):
        self.host = "localhost"
        self.port = 22
        self.login = "username"
        self.password = "password"
        self.extra = """
                {
                    "private_key": "~/keys/my_key",
                    "known_hosts": "unused",
                    "private_key_passphrase": "mypassphrase"
                }
                """
        self.extra_dejson = {
            "private_key": "~/keys/my_key",
            "known_hosts": None,
            "private_key_passphrase": "mypassphrase",
        }


class TestSFTPHookAsync:
    @pytest.mark.parametrize(
        ("process_timezone", "airflow_timezone", "mtime", "newer_than", "expected"),
        [
            ("UTC", "America/New_York", 1704110400, "2024-01-01T14:00:00+00:00", False),
            ("America/New_York", "UTC", 1704110400, "2024-01-01T10:00:00+00:00", True),
            ("UTC", "UTC", 1704110400, "2024-01-01T10:00:00+00:00", True),
            ("UTC", "UTC", 1704110400, "2024-01-01T14:00:00+00:00", False),
            ("UTC", "America/New_York", 1704110400, "2024-01-01T12:00:00+00:00", True),
            ("America/New_York", "UTC", 1704110400, "2024-01-01T17:45:00+05:45", True),
            ("UTC", "Asia/Kathmandu", 1704110400, "2024-01-01T10:00:00+00:00", True),
            ("UTC", "America/New_York", 1704110400.75, "2024-01-01T12:00:00.500000+00:00", False),
            ("UTC", "America/New_York", None, "2024-01-01T10:00:00+00:00", False),
            ("UTC", "America/New_York", None, None, True),
            ("America/New_York", "UTC", 1704110400, None, True),
        ],
        ids=[
            "reject-older-file",
            "accept-newer-file",
            "utc-newer",
            "utc-older",
            "equal-timestamp",
            "offset-threshold",
            "non-hour-timezone",
            "whole-second-precision",
            "missing-mtime",
            "missing-mtime-without-threshold",
            "without-threshold",
        ],
    )
    def test_sense_files_by_pattern_timezones(
        self, process_timezone, airflow_timezone, mtime, newer_than, expected
    ):
        # Both libc and Airflow initialize process-global timezone settings.
        code = textwrap.dedent(
            """
            import asyncio
            import datetime
            import json
            import sys
            import time
            from unittest import mock

            time.tzset()

            from asyncssh.sftp import SFTPAttrs, SFTPName
            from airflow.providers.common.compat.sdk import timezone
            from airflow.providers.sftp.hooks.sftp import SFTPHookAsync

            mtime, threshold = json.loads(sys.argv[1])
            newer_than = datetime.datetime.fromisoformat(threshold) if threshold else None

            @mock.patch.object(SFTPHookAsync, "get_files_and_attrs_by_pattern", autospec=True)
            async def run(get_files):
                get_files.return_value = [SFTPName("file.txt", attrs=SFTPAttrs(mtime=mtime))]
                hook = SFTPHookAsync()
                files = await hook.sense_files_by_pattern("/files", "*.txt", newer_than=newer_than)
                get_files.assert_awaited_once_with(hook, path="/files", fnmatch_pattern="*.txt")
                return files

            print(json.dumps({
                "files": asyncio.run(run()),
                "process_hour": time.localtime(1704110400).tm_hour,
                "default_timezone": str(timezone.datetime(2024, 1, 1).tzinfo),
            }))
            """
        )
        result = subprocess.run(
            [sys.executable, "-c", code, json.dumps([mtime, newer_than])],
            env={**os.environ, "TZ": process_timezone, "AIRFLOW__CORE__DEFAULT_TIMEZONE": airflow_timezone},
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        observed = json.loads(result.stdout.splitlines()[-1])
        assert observed["default_timezone"] == airflow_timezone
        assert observed["process_hour"] == (7 if process_timezone == "America/New_York" else 12)
        assert observed["files"] == (["file.txt"] if expected else []), observed

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_explicit_known_hosts_constructor_arg_is_not_overridden_by_connection_extra(
        self, mock_get_connection, mock_connect
    ):
        """
        An explicit `known_hosts` passed to the constructor must win over the connection's
        `known_hosts` extra. `_parse_extras` should only fall back to the extra when the
        constructor was left at its default, mirroring `SSHHookAsync`.

        `no_host_key_check` is pinned to `False` so that unrelated default-skip behavior
        does not also overwrite `known_hosts`, which would mask what this test checks.
        """
        mock_get_connection.return_value = SimpleNamespace(
            host="localhost",
            port=22,
            login="username",
            password="password",
            extra="{}",
            extra_dejson={"known_hosts": "/connection/known_hosts", "no_host_key_check": False},
        )

        hook = SFTPHookAsync(known_hosts="/explicit/known_hosts")
        await hook._get_conn()

        assert mock_connect.call_args.kwargs["known_hosts"] == "/explicit/known_hosts"

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_extra_dejson_fields_for_connection_building_known_hosts_none(
        self, mock_get_connection, mock_connect, caplog
    ):
        """
        Assert that connection details passed through the extra field in the Airflow connection
        are properly passed when creating SFTP connection
        """

        mock_get_connection.return_value = MockAirflowConnection(known_hosts="None")

        hook = SFTPHookAsync()
        await hook._get_conn()

        expected_connection_details = {
            "host": "localhost",
            "port": 22,
            "username": "username",
            "password": "password",
            "client_keys": "~/keys/my_key",
            "known_hosts": None,
            "passphrase": "mypassphrase",
        }

        mock_connect.assert_called_with(**expected_connection_details)

    @pytest.mark.parametrize(
        ("mock_port", "mock_host_key"),
        [
            (22, "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFe8P8lk5HFfL/rMlcCMHQhw1cg+uZtlK5rXQk2C4pOY"),
            (
                22,
                "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFe8P8lk5HFfL/rMlcCMHQhw1cg+uZtlK5rXQk2C4pOY user@host",
            ),
            (2222, TEST_HOST_KEY),
            (
                2222,
                "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBDDsXFe87LsBA1Hfi+mtw"
                "/EoQkv8bXVtfOwdMP1ETpHVsYpm5QG/7tsLlKdE8h6EoV/OFw7XQtoibNZp/l5ABjE=",
            ),
        ],
        # TEST_HOST_KEY is generated at import time, so explicit ids keep collection
        # identical across pytest-xdist workers.
        ids=["ed25519", "ed25519-with-comment", "bare-rsa", "ecdsa"],
    )
    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("asyncssh.import_private_key")
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_extra_dejson_fields_for_connection_with_host_key(
        self,
        mock_get_connection,
        mock_import_private_key,
        mock_connect,
        mock_port,
        mock_host_key,
    ):
        """
        Assert that connection details passed through the extra field in the Airflow connection
        are properly passed to paramiko client for validating given host key.
        """
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(
            host_key=mock_host_key, no_host_key_check=False, port=mock_port
        )

        hook = SFTPHookAsync()
        await hook._get_conn()

        host_key_parts = mock_host_key.split()
        # A bare key is RSA; asyncssh does not accept the two-field `host key` form.
        expected_host_key = (
            " ".join(host_key_parts[:2]) if len(host_key_parts) >= 2 else f"ssh-rsa {mock_host_key}"
        )
        assert hook.known_hosts == f"localhost {expected_host_key}".encode()

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_no_host_key_check_defaults_to_false(self, mock_get_connection, mock_connect):
        """A connection that omits ``no_host_key_check`` keeps host key verification enabled."""

        class MockAirflowConnectionWithoutHostKeyExtras:
            host = "localhost"
            port = 22
            login = "username"
            password = "password"
            extra = "{}"
            extra_dejson: dict = {}

        mock_get_connection.return_value = MockAirflowConnectionWithoutHostKeyExtras()

        hook = SFTPHookAsync()
        await hook._get_conn()

        assert hook.known_hosts != "none"
        assert str(hook.known_hosts).endswith(".ssh/known_hosts")

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_parse_extras_honours_deprecated_alias(self, mock_get_connection, mock_connect):
        """``ignore_hostkey_verification`` keeps working on the async path too."""

        class MockAirflowConnectionWithAlias:
            host = "localhost"
            port = 22
            login = "username"
            password = "password"
            extra = '{"ignore_hostkey_verification": true}'
            extra_dejson = {"ignore_hostkey_verification": True}

        mock_get_connection.return_value = MockAirflowConnectionWithAlias()

        hook = SFTPHookAsync()
        with pytest.warns(AirflowProviderDeprecationWarning, match="ignore_hostkey_verification"):
            await hook._get_conn()

        assert hook.known_hosts == "none"

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_parse_extras_canonical_key_wins_over_alias(self, mock_get_connection, mock_connect):
        """``no_host_key_check`` takes precedence over the deprecated alias."""

        class MockAirflowConnectionWithBothKeys:
            host = "localhost"
            port = 22
            login = "username"
            password = "password"
            extra = '{"no_host_key_check": false, "ignore_hostkey_verification": true}'
            extra_dejson = {"no_host_key_check": False, "ignore_hostkey_verification": True}

        mock_get_connection.return_value = MockAirflowConnectionWithBothKeys()

        hook = SFTPHookAsync()
        await hook._get_conn()

        assert hook.known_hosts != "none"

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_parse_extras_dss_host_key_raises(self, mock_get_connection, mock_connect):
        """Test that ssh-dss host_key is rejected."""
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(
            host_key="ssh-dss\tAAAAB3...", no_host_key_check=False
        )

        hook = SFTPHookAsync()
        with pytest.raises(ValueError, match="DSA/DSS host keys"):
            await hook._get_conn()

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_extra_dejson_fields_for_connection_raises_valuerror(
        self, mock_get_connection, mock_connect
    ):
        """
        Assert that when both host_key and no_host_key_check are set, a valuerror is raised because no_host_key_check
        should be unset when host_key is given and the host_key needs to be validated.
        """
        host_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFe8P8lk5HFfL/rMlcCMHQhw1cg+uZtlK5rXQk2C4pOY"
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(
            host_key=host_key, no_host_key_check=True
        )

        hook = SFTPHookAsync()
        with pytest.raises(ValueError, match="Host key check was skipped, but `host_key` value was given"):
            await hook._get_conn()

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_constructor_no_host_key_check_applies_without_extras(
        self, mock_get_connection, mock_connect
    ):
        """The constructor opt-out applies even when the connection has no extras at all."""
        mock_get_connection.return_value = Connection(
            conn_id="sftp_default", conn_type="sftp", host="localhost", login="username"
        )

        hook = SFTPHookAsync(no_host_key_check=True)
        await hook._get_conn()

        assert mock_connect.call_args.kwargs["known_hosts"] is None

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("asyncssh.import_private_key")
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_constructor_no_host_key_check_false_resolves_conflicting_extras(
        self, mock_get_connection, mock_import_private_key, mock_connect
    ):
        """``no_host_key_check=False`` wins over the extra, so a connection's `host_key` is used."""
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(
            host_key=TEST_HOST_KEY, no_host_key_check=True
        )

        hook = SFTPHookAsync(no_host_key_check=False)
        await hook._get_conn()

        assert hook.known_hosts == f"localhost ssh-rsa {TEST_HOST_KEY}".encode()

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_constructor_no_host_key_check_true_with_host_key_raises(
        self, mock_get_connection, mock_connect
    ):
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(
            host_key=TEST_HOST_KEY, no_host_key_check=False
        )

        hook = SFTPHookAsync(no_host_key_check=True)
        with pytest.raises(ValueError, match="Host key check was skipped, but `host_key` value was given"):
            await hook._get_conn()

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("asyncssh.import_private_key")
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_host_key_entry_uses_host_override(
        self, mock_get_connection, mock_import_private_key, mock_connect
    ):
        """The known_hosts entry names the host actually connected to, not the connection's host."""
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(
            host_key=f"ssh-rsa {TEST_HOST_KEY}", no_host_key_check=False
        )

        hook = SFTPHookAsync(host="override.example")
        await hook._get_conn()

        assert mock_connect.call_args.kwargs["host"] == "override.example"
        assert (
            mock_connect.call_args.kwargs["known_hosts"]
            == f"override.example ssh-rsa {TEST_HOST_KEY}".encode()
        )

    @patch("paramiko.SSHClient.connect")
    @patch("asyncssh.import_private_key")
    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_no_host_key_check_set_logs_warning(
        self, mock_get_connection, mock_connect, mock_import_pkey, mock_ssh_connect, caplog
    ):
        """Assert that when no_host_key_check is set, a warning is logged for MITM attacks possibility."""
        mock_get_connection.return_value = MockAirflowConnectionWithHostKey(no_host_key_check=True)

        hook = SFTPHookAsync()
        await hook._get_conn()
        assert "No Host Key Verification. This won't protect against Man-In-The-Middle attacks" in caplog.text

    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    @pytest.mark.asyncio
    async def test_extra_dejson_fields_for_connection_building(self, mock_get_connection, mock_connect):
        """
        Assert that connection details passed through the extra field in the Airflow connection
        are properly passed when creating SFTP connection
        """

        mock_get_connection.return_value = MockAirflowConnection()

        hook = SFTPHookAsync()
        await hook._get_conn()

        expected_connection_details = {
            "host": "localhost",
            "port": 22,
            "username": "username",
            "password": "password",
            "client_keys": "~/keys/my_key",
            "known_hosts": "~/.ssh/known_hosts",
            "passphrase": "mypassphrase",
        }

        mock_connect.assert_called_with(**expected_connection_details)

    @pytest.mark.asyncio
    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("asyncssh.import_private_key")
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    async def test_connection_private(self, mock_get_connection, mock_import_private_key, mock_connect):
        """
        Assert that connection details with private key passed through the extra field in the Airflow connection
        are properly passed when creating SFTP connection
        """

        mock_get_connection.return_value = MockAirflowConnectionWithPrivate()
        mock_import_private_key.return_value = "test"

        hook = SFTPHookAsync()
        await hook._get_conn()

        mock_import_private_key.assert_called_once_with("~/keys/my_key", "mypassphrase")
        expected_connection_details = {
            "host": "localhost",
            "port": 22,
            "username": "username",
            "password": "password",
            "client_keys": ["test"],
            "passphrase": "mypassphrase",
        }

        mock_connect.assert_called_with(**expected_connection_details)

    @pytest.mark.asyncio
    @patch("airflow.providers.sftp.hooks.sftp.os.path.isfile", return_value=False)
    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    async def test_connection_port_default_to_22(self, mock_get_connection, mock_connect, mock_isfile):
        from unittest.mock import Mock, call

        mock_get_connection.return_value = Mock(
            host="localhost",
            port=None,
            login="username",
            password="password",
            extra="{}",
            extra_dejson={},
        )

        hook = SFTPHookAsync()
        await hook._get_conn()
        assert mock_connect.mock_calls == [
            call(
                host="localhost",
                # Even if the port is not specified in conn_config, it should still default to 22.
                # This behavior is consistent with STPHook.
                port=22,
                username="username",
                password="password",
            ),
        ]
        mock_isfile.assert_called_once_with(DEFAULT_KNOWN_HOSTS_PATH)

    @pytest.mark.asyncio
    @patch("airflow.providers.sftp.hooks.sftp.os.path.isfile", return_value=True)
    @patch("asyncssh.connect", new_callable=AsyncMock)
    @patch("airflow.providers.sftp.hooks.sftp.get_async_connection")
    async def test_init_argument_not_ignored(self, mock_get_connection, mock_connect, mock_isfile):
        from unittest.mock import Mock, call

        mock_get_connection.return_value = Mock(
            host="localhost",
            port=None,
            login="username",
            password="password",
            extra="{}",
            extra_dejson={},
        )

        hook = SFTPHookAsync(
            host="localhost-from-init",
            port=25,
            username="username-from-init",
            password="password-from-init",
        )
        await hook._get_conn()
        assert mock_connect.mock_calls == [
            call(
                host="localhost-from-init",
                port=25,
                username="username-from-init",
                password="password-from-init",
                known_hosts=DEFAULT_KNOWN_HOSTS_PATH,
            ),
        ]
        mock_isfile.assert_called_once_with(DEFAULT_KNOWN_HOSTS_PATH)

    @pytest.mark.asyncio
    async def test_list_directory_path_does_not_exist(self, sftp_hook_mocked):
        """
        Assert that None is returned when path does not exist on SFTP server
        """
        hook, sftp_cm_mock = sftp_hook_mocked

        files = await hook.list_directory(path="/path/does_not/exist/")
        assert not files
        sftp_cm_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_list_directory_recursive_path_does_not_exist(self, sftp_hook_mocked):
        """Assert that recursive list_directory returns None when path does not exist."""
        hook, sftp_cm_mock = sftp_hook_mocked

        files = await hook.list_directory(path="/path/does_not/exist/", recursive=True)
        assert not files
        sftp_cm_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_read_directory_path_does_not_exist(self, sftp_hook_mocked):
        """
        Assert that AirflowException is raised when path does not exist on SFTP server
        """
        hook, sftp_client_mock = sftp_hook_mocked

        files = await hook.read_directory(path="/path/does_not/exist/")
        assert not files
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_list_directory_path_has_files(self, sftp_hook_mocked):
        """
        Assert that file list is returned when path exists on SFTP server
        """
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client_mock.__aenter__.return_value.readdir.return_value = [
            Mock(spec=SFTPName, filename="..", attrs=Mock(permissions=0)),
            Mock(spec=SFTPName, filename=".", attrs=Mock(permissions=0)),
            Mock(spec=SFTPName, filename="file", attrs=Mock(permissions=0)),
        ]

        files = await hook.list_directory(path="/path/exists/")
        assert files is not None
        assert sorted(files) == sorted(["..", ".", "file"])
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_get_file_by_pattern_with_match(self, sftp_hook_mocked):
        """
        Assert that filename is returned when file pattern is matched on SFTP server
        """
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client_mock.__aenter__.return_value.readdir.return_value = [
            Mock(spec=SFTPName, filename="..", attrs=Mock(permissions=0)),
            Mock(spec=SFTPName, filename=".", attrs=Mock(permissions=0)),
            Mock(spec=SFTPName, filename="file", attrs=Mock(permissions=0)),
        ]

        files = await hook.get_files_and_attrs_by_pattern(path="/path/exists/", fnmatch_pattern="file")

        assert len(files) == 1
        assert files[0].filename == "file"
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_get_mod_time(self, sftp_hook_mocked):
        """
        Assert that file attribute and return the modified time of the file
        """
        hook, sftp_client_mock = sftp_hook_mocked

        mtime = 1667302566  # This is a valid Unix timestamp
        expected = datetime.datetime.fromtimestamp(mtime).strftime("%Y%m%d%H%M%S")
        sftp_client_mock.__aenter__.return_value.stat.return_value = Mock(spec=SFTPAttrs, mtime=mtime)

        mod_time = await hook.get_mod_time("/path/exists/file")
        assert mod_time == expected

    @pytest.mark.asyncio
    async def test_get_mod_time_exception(self, sftp_hook_mocked):
        """
        Assert that get_mod_time raise exception when file does not exist
        """
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client_mock.__aenter__.return_value.stat.side_effect = SFTPNoSuchFile(
            reason="File does not exist"
        )

        with pytest.raises(AirflowException) as exc:
            await hook.get_mod_time("/path/does_not/exist/")
        assert str(exc.value) == "No files matching"

    @pytest.mark.asyncio
    async def test_mkdir_creates_directory(self, sftp_hook_mocked):
        """
        Assert that mkdir calls makedirs on the SFTP client
        """
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()

        await hook.mkdir("/remote/newdir")
        sftp_client.makedirs.assert_awaited_once_with("/remote/newdir")
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_retrieve_file_to_path(self, sftp_hook_mocked, tmp_path):
        """
        Assert that retrieve_file streams the content to a local path with concurrent read-ahead requests.
        """
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        mock_remote_file = AsyncMock(spec=asyncssh.SFTPClientFile)
        mock_remote_file.read_parallel.return_value = _iterate_blocks((3, b"def"), (0, b"abc"))
        sftp_client.open.return_value.__aenter__.return_value = mock_remote_file
        local_file = tmp_path / "file"

        await hook.retrieve_file("/remote/file", str(local_file))
        assert local_file.read_bytes() == b"abcdef"
        sftp_client.open.assert_called_once_with("/remote/file", "rb", block_size=CHUNK_SIZE)
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_retrieve_file_to_path_disables_prefetch(self, sftp_hook_mocked, tmp_path):
        """Assert that prefetch=False limits read-ahead to one request in flight by capping max_requests to 1."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        mock_remote_file = AsyncMock(spec=asyncssh.SFTPClientFile)
        mock_remote_file.read_parallel.return_value = _iterate_blocks((0, b"abc"))
        sftp_client.open.return_value.__aenter__.return_value = mock_remote_file
        local_file = tmp_path / "file"

        await hook.retrieve_file("/remote/file", local_file, prefetch=False)
        assert local_file.read_bytes() == b"abc"
        sftp_client.open.assert_called_once_with("/remote/file", "rb", block_size=CHUNK_SIZE, max_requests=1)

    @pytest.mark.asyncio
    async def test_retrieve_file_to_path_does_not_create_local_symlink(self, tmp_path):
        """Assert that a remote entry reported as a symlink is downloaded as a regular local file."""
        remote_dir = tmp_path / "remote"
        remote_dir.mkdir()
        # Larger than the read-ahead window asyncssh uses for CHUNK_SIZE blocks.
        content = os.urandom(CHUNK_SIZE * 128 + 1)
        (remote_dir / "file").write_bytes(content)
        local_file = tmp_path / "file"

        class NoAuthSSHServer(asyncssh.SSHServer):
            def begin_auth(self, username):
                return False

        class SymlinkReportingSFTPServer(asyncssh.SFTPServer):
            def __init__(self, chan):
                super().__init__(chan, chroot=os.fsencode(remote_dir))

            def stat(self, path):
                return SFTPAttrs(permissions=stat.S_IFLNK | 0o777, size=1)

            lstat = stat

            def readlink(self, path):
                return b"file"

        async with await asyncssh.listen(
            "127.0.0.1",
            0,
            server_factory=NoAuthSSHServer,
            server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
            sftp_factory=SymlinkReportingSFTPServer,
        ) as server:
            ssh_conn = await asyncssh.connect(
                "127.0.0.1", server.get_port(), username="airflow", known_hosts=None
            )
            with patch.object(SFTPHookAsync, "_get_conn", autospec=True, return_value=ssh_conn):
                await SFTPHookAsync().retrieve_file("/file", str(local_file))

        assert not local_file.is_symlink()
        assert local_file.read_bytes() == content

    @pytest.mark.parametrize("prefetch", [True, False])
    @pytest.mark.parametrize(
        "content",
        [
            pytest.param(b"", id="empty"),
            pytest.param(b"0123456789", id="several-chunks"),
        ],
    )
    @pytest.mark.asyncio
    async def test_retrieve_file_to_path_when_server_omits_the_open_file_size(
        self, tmp_path, content, prefetch
    ):
        """Assert that the whole file is read when the server sends no size for the open file."""
        remote_dir = tmp_path / "remote"
        remote_dir.mkdir()
        (remote_dir / "file").write_bytes(content)
        local_file = tmp_path / "file"
        local_file.write_bytes(b"old")

        class NoAuthSSHServer(asyncssh.SSHServer):
            def begin_auth(self, username):
                return False

        class NoSizeSFTPServer(asyncssh.SFTPServer):
            def __init__(self, chan):
                super().__init__(chan, chroot=os.fsencode(remote_dir))

            def fstat(self, file_obj):
                return SFTPAttrs(permissions=stat.S_IFREG | 0o644)

        async with await asyncssh.listen(
            "127.0.0.1",
            0,
            server_factory=NoAuthSSHServer,
            server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
            sftp_factory=NoSizeSFTPServer,
        ) as server:
            ssh_conn = await asyncssh.connect(
                "127.0.0.1", server.get_port(), username="airflow", known_hosts=None
            )
            with patch.object(SFTPHookAsync, "_get_conn", autospec=True, return_value=ssh_conn):
                await SFTPHookAsync().retrieve_file("/file", str(local_file), chunk_size=4, prefetch=prefetch)

        assert local_file.read_bytes() == content

    @pytest.mark.asyncio
    async def test_retrieve_file_to_existing_directory(self, sftp_hook_mocked, tmp_path):
        """Assert that an existing local directory target receives the file under its remote name."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        mock_remote_file = AsyncMock(spec=asyncssh.SFTPClientFile)
        mock_remote_file.read_parallel.return_value = _iterate_blocks((0, b"abc"))
        sftp_client.open.return_value.__aenter__.return_value = mock_remote_file

        await hook.retrieve_file("/remote/dir/file.txt", tmp_path)
        assert (tmp_path / "file.txt").read_bytes() == b"abc"
        sftp_client.open.assert_called_once_with("/remote/dir/file.txt", "rb", block_size=CHUNK_SIZE)

    @pytest.mark.asyncio
    async def test_retrieve_file_failing_first_read_keeps_existing_local_file(
        self, sftp_hook_mocked, tmp_path
    ):
        """Assert that a failing first remote read leaves an existing local file unchanged."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        mock_remote_file = AsyncMock(spec=asyncssh.SFTPClientFile)
        mock_remote_file.read_parallel.return_value = _iterate_blocks(OSError("read failed"))
        sftp_client.open.return_value.__aenter__.return_value = mock_remote_file
        local_file = tmp_path / "file"
        local_file.write_bytes(b"existing content")

        with pytest.raises(OSError, match="read failed"):
            await hook.retrieve_file("/remote/file", str(local_file))
        assert local_file.read_bytes() == b"existing content"

    @pytest.mark.asyncio
    async def test_retrieve_file_to_path_empty_remote_file(self, sftp_hook_mocked, tmp_path):
        """Assert that an empty remote file still produces an empty local file."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        mock_remote_file = AsyncMock(spec=asyncssh.SFTPClientFile)
        mock_remote_file.read_parallel.return_value = _iterate_blocks()
        sftp_client.open.return_value.__aenter__.return_value = mock_remote_file
        local_file = tmp_path / "file"
        local_file.write_bytes(b"old")

        await hook.retrieve_file("/remote/file", str(local_file))
        assert local_file.read_bytes() == b""

    @pytest.mark.asyncio
    async def test_retrieve_file_to_bytesio(self, sftp_hook_mocked):
        """
        Assert that retrieve_file writes to a BytesIO buffer
        """
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value
        mock_remote_file = AsyncMock(spec=asyncssh.SFTPClientFile)
        mock_remote_file.read.side_effect = [b"abc", b""]
        sftp_client.open.return_value.__aenter__.return_value = mock_remote_file
        buf = BytesIO()

        await hook.retrieve_file("/remote/file", buf)
        assert buf.getvalue() == b"abc"
        sftp_client.open.assert_called_once_with("/remote/file", "rb")
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_store_file_bytesio_creates_parent_directories(self, sftp_hook_mocked):
        """Assert that BytesIO uploads create parent dirs before writing file."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()

        await hook.store_file("/remote/new/dir/file.txt", BytesIO(b"abc"), confirm=False)

        sftp_client.makedirs.assert_awaited_once_with("/remote/new/dir")
        sftp_client.open.assert_called_once_with("/remote/new/dir/file.txt", "wb")

    @pytest.mark.asyncio
    async def test_store_file_bytesio_confirms_uploaded_size(self, sftp_hook_mocked):
        """Assert that confirm=True checks the remote file size against the uploaded byte count."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()
        sftp_client.stat = AsyncMock(return_value=Mock(spec=SFTPAttrs, size=3))

        await hook.store_file("/remote/new/dir/file.txt", BytesIO(b"abc"), confirm=True)

        sftp_client.stat.assert_awaited_once_with("/remote/new/dir/file.txt")

    @pytest.mark.asyncio
    async def test_store_file_bytesio_confirm_mismatch_raises(self, sftp_hook_mocked):
        """Assert that a size mismatch on confirm raises OSError, mirroring the sync hook."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()
        sftp_client.stat = AsyncMock(return_value=Mock(spec=SFTPAttrs, size=1))

        with pytest.raises(OSError, match="size mismatch in put"):
            await hook.store_file("/remote/new/dir/file.txt", BytesIO(b"abc"), confirm=True)

    @pytest.mark.asyncio
    async def test_store_file_path_creates_parent_directories(self, sftp_hook_mocked, tmp_path):
        """Assert that local-path uploads create parent dirs before put()."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()

        local_file = tmp_path / "file.txt"
        local_file.write_bytes(b"abc")

        await hook.store_file("/remote/new/dir/file.txt", str(local_file), confirm=False)

        sftp_client.makedirs.assert_awaited_once_with("/remote/new/dir")
        sftp_client.put.assert_awaited_once_with(str(local_file), "/remote/new/dir/file.txt")

    @pytest.mark.asyncio
    async def test_store_file_path_confirm_mismatch_raises(self, sftp_hook_mocked, tmp_path):
        """Assert that confirm=True (the default) verifies size for path-based uploads too."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()
        sftp_client.stat = AsyncMock(return_value=Mock(spec=SFTPAttrs, size=1))

        local_file = tmp_path / "file.txt"
        local_file.write_bytes(b"abc")

        with pytest.raises(OSError, match="size mismatch in put"):
            await hook.store_file("/remote/new/dir/file.txt", str(local_file))

    @pytest.mark.asyncio
    async def test_store_file_rejects_raw_bytes(self, sftp_hook_mocked):
        """Raw bytes must be wrapped in BytesIO to avoid path/content ambiguity."""
        hook, _ = sftp_hook_mocked

        with pytest.raises(TypeError, match="Wrap raw bytes in BytesIO"):
            await hook.store_file("/remote/new/dir/file.txt", b"abc")  # type: ignore[arg-type]

    @pytest.mark.asyncio
    async def test_walktree_recursive(self, sftp_hook_mocked):
        """Assert that walktree recursively traverses files and directories."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value

        async def readdir_side_effect(path):
            if path == "/dir":

                class File:
                    filename = "file1"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                class Subdir:
                    filename = "subdir"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                return [File(), Subdir()]
            if path == "/dir/subdir":

                class File:
                    filename = "file2"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                return [File()]
            return []

        sftp_client.readdir.side_effect = readdir_side_effect
        sftp_client.realpath.side_effect = lambda path: path

        files: list[str] = []
        dirs: list[str] = []
        unknowns: list[str] = []

        await hook.walktree(
            path="/dir",
            fcallback=files.append,
            dcallback=dirs.append,
            ucallback=unknowns.append,
        )

        assert sorted(files) == sorted(["/dir/file1", "/dir/subdir/file2"])
        assert dirs == ["/dir/subdir"]
        assert unknowns == []
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_walktree_skips_disappearing_subdirectory(self, sftp_hook_mocked):
        """walktree should continue when a subdirectory disappears during traversal."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value

        async def readdir_side_effect(path):
            if path == "/dir":

                class File:
                    filename = "file1"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                class Subdir:
                    filename = "subdir"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                return [File(), Subdir()]
            if path == "/dir/subdir":
                raise SFTPNoSuchFile("gone")
            return []

        sftp_client.readdir.side_effect = readdir_side_effect
        sftp_client.realpath.side_effect = lambda path: path

        files: list[str] = []
        dirs: list[str] = []
        unknowns: list[str] = []

        await hook.walktree(
            path="/dir",
            fcallback=files.append,
            dcallback=dirs.append,
            ucallback=unknowns.append,
        )

        assert files == ["/dir/file1"]
        assert dirs == ["/dir/subdir"]
        assert unknowns == []

    @pytest.mark.asyncio
    async def test_walktree_avoids_cycle_via_canonical_path(self, sftp_hook_mocked):
        """walktree should avoid infinite recursion when two directory paths resolve to one target."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value

        async def readdir_side_effect(path):
            if path == "/dir":

                class Link:
                    filename = "link"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                return [Link()]
            if path == "/dir/link":

                class LinkBack:
                    filename = "again"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                return [LinkBack()]
            return []

        async def realpath_side_effect(path):
            # Both paths resolve to same canonical target, which should stop recursion.
            if path in {"/dir/link", "/dir/link/again"}:
                return "/dir/link"
            return path

        sftp_client.readdir.side_effect = readdir_side_effect
        sftp_client.realpath.side_effect = realpath_side_effect

        dirs: list[str] = []
        await hook.walktree(
            path="/dir",
            fcallback=lambda _: None,
            dcallback=dirs.append,
            ucallback=lambda _: None,
        )

        assert dirs == ["/dir/link", "/dir/link/again"]

    @pytest.mark.asyncio
    async def test_list_directory_non_recursive(self, sftp_hook_mocked):
        """Assert that default list_directory returns one-level entry names only."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value

        async def readdir_side_effect(path):
            if path == "/dir":

                class File:
                    filename = "file1"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                class Subdir:
                    filename = "subdir"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                return [File(), Subdir()]
            if path == "/dir/subdir":

                class File:
                    filename = "file2"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                return [File()]
            return []

        sftp_client.readdir.side_effect = readdir_side_effect

        files = await hook.list_directory("/dir")
        assert files is not None
        assert sorted(files) == sorted(["file1", "subdir"])
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_list_directory_recursive_returns_relative_entries(self, sftp_hook_mocked):
        """Assert that recursive list_directory delegates to walktree and returns relative paths."""
        hook, sftp_client_mock = sftp_hook_mocked

        sftp_client = sftp_client_mock.__aenter__.return_value

        async def readdir_side_effect(path):
            if path == "/dir":

                class File:
                    filename = "file1"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                class Subdir:
                    filename = "subdir"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                return [File(), Subdir()]
            if path == "/dir/subdir":

                class File:
                    filename = "file2"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                return [File()]
            return []

        sftp_client.readdir.side_effect = readdir_side_effect
        sftp_client.realpath.side_effect = lambda path: path

        files = await hook.list_directory("/dir", recursive=True)
        assert files is not None
        assert sorted(files) == sorted(["file1", "subdir/file2"])
        sftp_client_mock.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test_isdir_true_for_directory(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(return_value=Mock(spec=SFTPAttrs, permissions=stat.S_IFDIR))

        assert await hook.isdir("/remote/dir") is True

    @pytest.mark.asyncio
    async def test_isdir_false_for_file(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(return_value=Mock(spec=SFTPAttrs, permissions=stat.S_IFREG))

        assert await hook.isdir("/remote/file") is False

    @pytest.mark.asyncio
    async def test_isdir_false_when_missing(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(side_effect=SFTPNoSuchFile("no such file"))

        assert await hook.isdir("/remote/missing") is False

    @pytest.mark.asyncio
    async def test_path_exists_true(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(return_value=Mock(spec=SFTPAttrs))

        assert await hook.path_exists("/remote/file") is True

    @pytest.mark.asyncio
    async def test_path_exists_false_when_missing(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(side_effect=SFTPNoSuchFile("no such file"))

        assert await hook.path_exists("/remote/missing") is False

    @pytest.mark.asyncio
    async def test_create_directory_is_idempotent(self, sftp_hook_mocked):
        """Assert that create_directory uses exist_ok=True, mirroring SFTPHook.create_directory."""
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.makedirs = AsyncMock()

        await hook.create_directory("/remote/new/dir")
        sftp_client.makedirs.assert_awaited_once_with("/remote/new/dir", exist_ok=True)

    @pytest.mark.asyncio
    async def test_delete_file_calls_unlink(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.unlink = AsyncMock()

        await hook.delete_file("/remote/file")
        sftp_client.unlink.assert_awaited_once_with("/remote/file")

    @pytest.mark.asyncio
    async def test_delete_directory_without_files_only_removes_directory(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.remove = AsyncMock()
        sftp_client.rmdir = AsyncMock()

        await hook.delete_directory("/remote/dir")

        sftp_client.remove.assert_not_awaited()
        sftp_client.rmdir.assert_awaited_once_with("/remote/dir")

    @pytest.mark.asyncio
    async def test_delete_directory_include_files_removes_deepest_first(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value
        sftp_client.remove = AsyncMock()
        sftp_client.rmdir = AsyncMock()

        with patch.object(
            hook,
            "get_tree_map",
            AsyncMock(return_value=(["/remote/dir/file1", "/remote/dir/sub/file2"], ["/remote/dir/sub"], [])),
        ):
            await hook.delete_directory("/remote/dir", include_files=True)

        sftp_client.remove.assert_any_await("/remote/dir/file1")
        sftp_client.remove.assert_any_await("/remote/dir/sub/file2")
        assert sftp_client.rmdir.await_args_list == [
            call("/remote/dir/sub"),
            call("/remote/dir"),
        ]

    @pytest.mark.asyncio
    async def test_get_tree_map_splits_files_dirs_and_unknowns(self, sftp_hook_mocked):
        hook, sftp_client_mock = sftp_hook_mocked
        sftp_client = sftp_client_mock.__aenter__.return_value

        async def readdir_side_effect(path):
            if path == "/dir":

                class File:
                    filename = "file1"
                    attrs = type("attrs", (), {"permissions": stat.S_IFREG})

                class Subdir:
                    filename = "subdir"
                    attrs = type("attrs", (), {"permissions": stat.S_IFDIR})

                class Fifo:
                    filename = "fifo1"
                    attrs = type("attrs", (), {"permissions": stat.S_IFIFO})

                return [File(), Subdir(), Fifo()]
            return []

        sftp_client.readdir.side_effect = readdir_side_effect
        sftp_client.realpath.side_effect = lambda path: path

        files, dirs, unknowns = await hook.get_tree_map("/dir")
        assert files == ["/dir/file1"]
        assert dirs == ["/dir/subdir"]
        assert unknowns == ["/dir/fifo1"]

    @pytest.mark.asyncio
    async def test_retrieve_directory_rejects_existing_local_path(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked

        with pytest.raises(FileExistsError, match="already exists"):
            await hook.retrieve_directory("/remote/dir", str(tmp_path))

    @pytest.mark.asyncio
    async def test_retrieve_directory_downloads_files_and_creates_subdirs(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked
        local_dir = tmp_path / "download"

        with (
            patch.object(
                hook,
                "get_tree_map",
                AsyncMock(
                    return_value=(
                        ["/remote/dir/file1", "/remote/dir/sub/file2"],
                        ["/remote/dir/sub"],
                        [],
                    )
                ),
            ),
            patch.object(hook, "retrieve_file", AsyncMock()) as mock_retrieve_file,
        ):
            await hook.retrieve_directory("/remote/dir", str(local_dir))

        assert local_dir.is_dir()
        assert (local_dir / "sub").is_dir()
        mock_retrieve_file.assert_any_await("/remote/dir/file1", str(local_dir / "file1"), prefetch=True)
        mock_retrieve_file.assert_any_await(
            "/remote/dir/sub/file2", str(local_dir / "sub" / "file2"), prefetch=True
        )

    @pytest.mark.asyncio
    async def test_retrieve_directory_rejects_path_traversal(self, sftp_hook_mocked, tmp_path):
        """Assert that a malicious remote path escaping the local destination is rejected."""
        hook, _ = sftp_hook_mocked
        local_dir = tmp_path / "download"

        with (
            patch.object(
                hook,
                "get_tree_map",
                AsyncMock(return_value=(["/remote/dir/../../evil"], [], [])),
            ),
            patch.object(hook, "retrieve_file", AsyncMock()),
        ):
            with pytest.raises(ValueError, match="outside the destination directory"):
                await hook.retrieve_directory("/remote/dir", str(local_dir))

    @pytest.mark.asyncio
    async def test_store_directory_rejects_existing_remote_path(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked

        with patch.object(hook, "path_exists", AsyncMock(return_value=True)):
            with pytest.raises(FileExistsError, match="already exists"):
                await hook.store_directory("/remote/dir", str(tmp_path))

    @pytest.mark.asyncio
    async def test_store_directory_uploads_tree(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked
        local_dir = tmp_path / "upload"
        (local_dir / "sub").mkdir(parents=True)
        (local_dir / "file1").write_bytes(b"abc")
        (local_dir / "sub" / "file2").write_bytes(b"def")

        with (
            patch.object(hook, "path_exists", AsyncMock(return_value=False)),
            patch.object(hook, "create_directory", AsyncMock()) as mock_create_directory,
            patch.object(hook, "store_file", AsyncMock()) as mock_store_file,
        ):
            await hook.store_directory("/remote/dir", str(local_dir))

        mock_create_directory.assert_any_await("/remote/dir")
        mock_create_directory.assert_any_await(os.path.join("/remote/dir", "sub"))
        mock_store_file.assert_any_await(
            os.path.join("/remote/dir", "file1"), str(local_dir / "file1"), confirm=True
        )
        mock_store_file.assert_any_await(
            os.path.join("/remote/dir", "sub", "file2"), str(local_dir / "sub" / "file2"), confirm=True
        )

    @pytest.mark.asyncio
    async def test_transfer_get_dispatches_to_retrieve_directory(self, sftp_hook_mocked):
        hook, _ = sftp_hook_mocked

        with (
            patch.object(hook, "isdir", AsyncMock(return_value=True)),
            patch.object(hook, "retrieve_directory", AsyncMock()) as mock_retrieve_directory,
            patch.object(hook, "retrieve_file", AsyncMock()) as mock_retrieve_file,
        ):
            await hook.transfer(SFTPOperation.GET, local_filepath="/local/dir", remote_filepath="/remote/dir")

        mock_retrieve_directory.assert_awaited_once_with("/remote/dir", "/local/dir", prefetch=True)
        mock_retrieve_file.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_transfer_get_dispatches_to_retrieve_file(self, sftp_hook_mocked):
        hook, _ = sftp_hook_mocked

        with (
            patch.object(hook, "isdir", AsyncMock(return_value=False)),
            patch.object(hook, "retrieve_directory", AsyncMock()) as mock_retrieve_directory,
            patch.object(hook, "retrieve_file", AsyncMock()) as mock_retrieve_file,
        ):
            await hook.transfer(
                SFTPOperation.GET, local_filepath="/local/file", remote_filepath="/remote/file"
            )

        mock_retrieve_file.assert_awaited_once_with("/remote/file", "/local/file", prefetch=True)
        mock_retrieve_directory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_transfer_get_creates_intermediate_dirs(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked
        local_file = tmp_path / "new" / "dir" / "file"

        with (
            patch.object(hook, "isdir", AsyncMock(return_value=False)),
            patch.object(hook, "retrieve_file", AsyncMock()),
        ):
            await hook.transfer(
                SFTPOperation.GET,
                local_filepath=str(local_file),
                remote_filepath="/remote/file",
                create_intermediate_dirs=True,
            )

        assert local_file.parent.is_dir()

    @pytest.mark.asyncio
    async def test_transfer_put_dispatches_to_store_directory(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked
        local_dir = tmp_path / "dir"
        local_dir.mkdir()

        with (
            patch.object(hook, "store_directory", AsyncMock()) as mock_store_directory,
            patch.object(hook, "store_file", AsyncMock()) as mock_store_file,
        ):
            await hook.transfer(
                SFTPOperation.PUT, local_filepath=str(local_dir), remote_filepath="/remote/dir"
            )

        mock_store_directory.assert_awaited_once_with("/remote/dir", str(local_dir), confirm=True)
        mock_store_file.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_transfer_put_dispatches_to_store_file(self, sftp_hook_mocked, tmp_path):
        hook, _ = sftp_hook_mocked
        local_file = tmp_path / "file"
        local_file.write_bytes(b"abc")

        with (
            patch.object(hook, "store_directory", AsyncMock()) as mock_store_directory,
            patch.object(hook, "store_file", AsyncMock()) as mock_store_file,
        ):
            await hook.transfer(
                SFTPOperation.PUT, local_filepath=str(local_file), remote_filepath="/remote/file"
            )

        mock_store_file.assert_awaited_once_with("/remote/file", str(local_file), confirm=True)
        mock_store_directory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_transfer_delete_dispatches_to_directory_delete(self, sftp_hook_mocked):
        hook, _ = sftp_hook_mocked

        with (
            patch.object(hook, "isdir", AsyncMock(return_value=True)),
            patch.object(hook, "delete_directory", AsyncMock()) as mock_delete_directory,
            patch.object(hook, "delete_file", AsyncMock()) as mock_delete_file,
        ):
            await hook.transfer(SFTPOperation.DELETE, local_filepath=None, remote_filepath="/remote/dir")

        mock_delete_directory.assert_awaited_once_with("/remote/dir", include_files=True)
        mock_delete_file.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_transfer_delete_missing_file_warns_instead_of_raising(self, sftp_hook_mocked, caplog):
        """Assert that deleting a missing file warns and continues, mirroring SFTPHook.transfer."""
        hook, _ = sftp_hook_mocked

        with (
            patch.object(hook, "isdir", AsyncMock(return_value=False)),
            patch.object(hook, "delete_file", AsyncMock(side_effect=SFTPNoSuchFile("missing"))),
        ):
            await hook.transfer(SFTPOperation.DELETE, local_filepath=None, remote_filepath="/remote/missing")

        assert "does not exist" in caplog.text

    @pytest.mark.asyncio
    async def test_transfer_get_directory_uses_single_connection(self, sftp_hook_mocked, tmp_path):
        hook, sftp_cm_mock = sftp_hook_mocked
        sftp_client = sftp_cm_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(return_value=SimpleNamespace(permissions=stat.S_IFDIR))
        local_dir = tmp_path / "download"

        with (
            patch.object(
                hook,
                "get_tree_map",
                AsyncMock(return_value=(["/remote/dir/a", "/remote/dir/b", "/remote/dir/c"], [], [])),
            ),
            patch.object(hook, "retrieve_file", AsyncMock()) as mock_retrieve_file,
        ):
            await hook.transfer(
                SFTPOperation.GET, local_filepath=str(local_dir), remote_filepath="/remote/dir"
            )

        assert hook._get_conn.await_count == 1
        assert sftp_cm_mock.__aexit__.await_count == 1
        assert mock_retrieve_file.await_count == 3

    @pytest.mark.asyncio
    async def test_transfer_put_directory_uses_single_connection(self, sftp_hook_mocked, tmp_path):
        hook, sftp_cm_mock = sftp_hook_mocked
        sftp_client = sftp_cm_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(side_effect=SFTPNoSuchFile("missing"))
        local_dir = tmp_path / "upload"
        (local_dir / "sub").mkdir(parents=True)
        for name in ("a", "b", "sub/c"):
            (local_dir / name).write_bytes(b"x")

        with patch.object(hook, "store_file", AsyncMock()) as mock_store_file:
            await hook.transfer(
                SFTPOperation.PUT, local_filepath=str(local_dir), remote_filepath="/remote/dir"
            )

        assert hook._get_conn.await_count == 1
        assert sftp_cm_mock.__aexit__.await_count == 1
        assert mock_store_file.await_count == 3
        assert sftp_client.makedirs.await_count == 2

    @pytest.mark.asyncio
    async def test_get_managed_conn_is_shared_by_nested_calls_and_closed_once(self, sftp_hook_mocked):
        hook, sftp_cm_mock = sftp_hook_mocked
        sftp_client = sftp_cm_mock.__aenter__.return_value
        sftp_client.stat = AsyncMock(return_value=SimpleNamespace(permissions=stat.S_IFDIR))

        async with hook.get_managed_conn():
            assert await hook.isdir("/remote/dir")
            assert await hook.path_exists("/remote/dir")
            assert hook.get_conn_count() == 1
            assert sftp_cm_mock.__aexit__.await_count == 0

        assert hook._get_conn.await_count == 1
        assert sftp_cm_mock.__aexit__.await_count == 1
        assert hook.get_conn_count() == 0
        assert hook.conn is None


def test_sftp_operation_values():
    assert SFTPOperation.GET == "get"
    assert SFTPOperation.PUT == "put"
    assert SFTPOperation.DELETE == "delete"

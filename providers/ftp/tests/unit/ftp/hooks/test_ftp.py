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

import posixpath
from contextlib import nullcontext
from ftplib import FTP, FTP_TLS, error_perm
from io import StringIO
from unittest import mock

import pytest

from airflow.providers.ftp.hooks import ftp as fh


def _build_ftp_conn(
    directories: set[str], working_directory: str, read_only: frozenset[str] = frozenset()
) -> mock.MagicMock:
    """Return an FTP connection mock whose MKD, CWD and PWD act on ``directories`` as a server would."""
    conn = mock.create_autospec(FTP, instance=True)
    state = {"cwd": working_directory}

    def resolve(path: str) -> str:
        return posixpath.normpath(posixpath.join(state["cwd"], path))

    def make_directory(path: str) -> str:
        target = resolve(path)
        if target in directories:
            raise error_perm("550 File exists")
        if posixpath.dirname(target) in read_only:
            raise error_perm("550 Permission denied")
        if posixpath.dirname(target) not in directories:
            raise error_perm("550 No such file or directory")
        directories.add(target)
        return target

    def change_directory(path: str) -> str:
        target = resolve(path)
        if target not in directories:
            raise error_perm("550 Failed to change directory")
        state["cwd"] = target
        return "250 Directory successfully changed"

    conn.mkd.side_effect = make_directory
    conn.cwd.side_effect = change_directory
    conn.pwd.side_effect = lambda: state["cwd"]
    return conn


class TestFTPHook:
    def setup_method(self):
        self.path = "/some/path"
        self.conn_mock = mock.MagicMock(name="conn")
        self.get_conn_orig = fh.FTPHook.get_conn

        def _get_conn_mock(hook):
            hook.conn = self.conn_mock
            return self.conn_mock

        fh.FTPHook.get_conn = _get_conn_mock

    def teardown_method(self):
        fh.FTPHook.get_conn = self.get_conn_orig

    @pytest.fixture
    def ftp_default(self, create_connection_without_db):
        from airflow.models import Connection

        create_connection_without_db(Connection(conn_id="ftp_default", conn_type="ftp", host="localhost"))

    def test_close_conn(self):
        ftp_hook = fh.FTPHook()
        ftp_hook.get_conn()
        ftp_hook.close_conn()

        self.conn_mock.quit.assert_called_once_with()

    def test_describe_directory(self):
        with fh.FTPHook() as ftp_hook:
            ftp_hook.describe_directory(self.path)

        self.conn_mock.mlsd.assert_called_once_with(self.path)

    def test_list_directory(self):
        with fh.FTPHook() as ftp_hook:
            ftp_hook.list_directory(self.path)

        self.conn_mock.nlst.assert_called_once_with(self.path)

    def test_create_directory(self):
        with fh.FTPHook() as ftp_hook:
            ftp_hook.create_directory(self.path)

        self.conn_mock.mkd.assert_called_once_with(self.path)

    @pytest.mark.parametrize(
        ("existing", "working_directory", "path", "kwargs", "created"),
        [
            pytest.param(
                {"/", "/a"}, "/", "/a/b/c", {"parents": True}, {"/a/b", "/a/b/c"}, id="missing-parents"
            ),
            pytest.param(
                {"/", "/a"}, "/", "/a/b/c/", {"parents": True}, {"/a/b", "/a/b/c"}, id="trailing-slash"
            ),
            pytest.param(
                {"/", "/home", "/home/user"},
                "/home/user",
                "out/day",
                {"parents": True},
                {"/home/user/out", "/home/user/out/day"},
                id="relative-path",
            ),
            pytest.param({"/", "/a"}, "/", "/a", {"exist_ok": True}, set(), id="already-exists"),
            pytest.param(
                {"/", "/a", "/a/b"},
                "/",
                "/a/b",
                {"parents": True, "exist_ok": True},
                set(),
                id="already-exists-with-parents",
            ),
        ],
    )
    def test_create_directory_with_options(self, existing, working_directory, path, kwargs, created):
        directories = set(existing)
        self.conn_mock = _build_ftp_conn(directories, working_directory)

        with fh.FTPHook() as ftp_hook:
            ftp_hook.create_directory(path, **kwargs)

        assert directories == existing | created
        assert self.conn_mock.pwd() == working_directory

    @pytest.mark.parametrize(
        ("existing", "read_only", "path", "kwargs"),
        [
            pytest.param({"/"}, frozenset(), "/a/b", {"exist_ok": True}, id="exist-ok-creates-no-parents"),
            pytest.param({"/", "/a"}, frozenset(), "/a", {"parents": True}, id="exists-without-exist-ok"),
            pytest.param(
                {"/", "/ro"},
                frozenset({"/ro"}),
                "/ro/a/b",
                {"parents": True, "exist_ok": True},
                id="parent-cannot-be-created",
            ),
        ],
    )
    def test_create_directory_with_options_fails(self, existing, read_only, path, kwargs):
        directories = set(existing)
        self.conn_mock = _build_ftp_conn(directories, "/", read_only)

        with fh.FTPHook() as ftp_hook, pytest.raises(error_perm):
            ftp_hook.create_directory(path, **kwargs)

        assert directories == existing
        assert self.conn_mock.pwd() == "/"

    def test_create_directory_by_default_only_sends_mkd(self):
        self.conn_mock = _build_ftp_conn({"/", "/a"}, "/")

        with fh.FTPHook() as ftp_hook, pytest.raises(error_perm, match="File exists"):
            ftp_hook.create_directory("/a")

        self.conn_mock.mkd.assert_called_once_with("/a")
        self.conn_mock.pwd.assert_not_called()
        self.conn_mock.cwd.assert_not_called()

    @pytest.mark.parametrize(
        ("exist_ok", "expectation"),
        [
            pytest.param(True, nullcontext(), id="exist-ok"),
            pytest.param(False, pytest.raises(error_perm, match="File exists"), id="no-exist-ok"),
        ],
    )
    def test_create_directory_when_another_task_creates_it_meanwhile(self, exist_ok, expectation):
        directories = {"/"}
        self.conn_mock = _build_ftp_conn(directories, "/")
        change_directory = self.conn_mock.cwd.side_effect

        def change_directory_then_create_all(path: str) -> str:
            try:
                return change_directory(path)
            finally:
                directories.update({"/a", "/a/b"})

        self.conn_mock.cwd.side_effect = change_directory_then_create_all

        with fh.FTPHook() as ftp_hook, expectation:
            ftp_hook.create_directory("/a/b", parents=True, exist_ok=exist_ok)

        assert self.conn_mock.pwd() == "/"

    def test_create_directory_with_unparsable_pwd_keeps_working_directory(self):
        self.conn_mock = _build_ftp_conn({"/", "/home", "/home/user", "/home/user/reports"}, "/home/user")
        self.conn_mock.pwd.side_effect = lambda: ""

        with fh.FTPHook() as ftp_hook, pytest.raises(error_perm, match="File exists"):
            ftp_hook.create_directory("reports", exist_ok=True)

        self.conn_mock.cwd.assert_not_called()

    def test_delete_directory(self):
        with fh.FTPHook() as ftp_hook:
            ftp_hook.delete_directory(self.path)

        self.conn_mock.rmd.assert_called_once_with(self.path)

    def test_delete_file(self):
        with fh.FTPHook() as ftp_hook:
            ftp_hook.delete_file(self.path)

        self.conn_mock.delete.assert_called_once_with(self.path)

    def test_rename(self):
        from_path = "/path/from"
        to_path = "/path/to"
        with fh.FTPHook() as ftp_hook:
            ftp_hook.rename(from_path, to_path)

        self.conn_mock.rename.assert_called_once_with(from_path, to_path)
        self.conn_mock.quit.assert_called_once_with()

    def test_mod_time(self):
        self.conn_mock.sendcmd.return_value = "213 20170428010138"

        path = "/path/file"
        with fh.FTPHook() as ftp_hook:
            ftp_hook.get_mod_time(path)

        self.conn_mock.sendcmd.assert_called_once_with("MDTM " + path)

    def test_mod_time_micro(self):
        self.conn_mock.sendcmd.return_value = "213 20170428010138.003"

        path = "/path/file"
        with fh.FTPHook() as ftp_hook:
            ftp_hook.get_mod_time(path)

        self.conn_mock.sendcmd.assert_called_once_with("MDTM " + path)

    @pytest.mark.parametrize("size", [1942, 0, None], ids=["file", "empty-file", "no-size-reply"])
    def test_get_size(self, size):
        self.conn_mock.size.return_value = size

        path = "/path/file"
        with fh.FTPHook() as ftp_hook:
            assert ftp_hook.get_size(path) == size

        self.conn_mock.size.assert_called_once_with(path)

    def test_retrieve_file(self):
        _buffer = StringIO("buffer")
        with fh.FTPHook() as ftp_hook:
            ftp_hook.retrieve_file(self.path, _buffer)
        self.conn_mock.retrbinary.assert_called_once_with("RETR /some/path", _buffer.write, 8192)

    def test_retrieve_file_with_callback(self):
        func = mock.Mock()
        _buffer = StringIO("buffer")
        with fh.FTPHook() as ftp_hook:
            ftp_hook.retrieve_file(self.path, _buffer, callback=func)
        self.conn_mock.retrbinary.assert_called_once_with("RETR /some/path", func, 8192)

    def test_retrieve_file_closes_handle_on_error(self):
        self.conn_mock.retrbinary.side_effect = OSError("transfer failed")
        handle = mock.MagicMock(name="output_handle")
        with mock.patch("builtins.open", return_value=handle):
            with fh.FTPHook() as ftp_hook:
                with pytest.raises(OSError, match="transfer failed"):
                    ftp_hook.retrieve_file(self.path, "/local/path")
        handle.close.assert_called_once_with()

    def test_store_file_closes_handle_on_error(self):
        self.conn_mock.storbinary.side_effect = OSError("transfer failed")
        handle = mock.MagicMock(name="input_handle")
        with mock.patch("builtins.open", return_value=handle):
            with fh.FTPHook() as ftp_hook:
                with pytest.raises(OSError, match="transfer failed"):
                    ftp_hook.store_file(self.path, "/local/path")
        handle.close.assert_called_once_with()

    @pytest.mark.usefixtures("ftp_default")
    def test_connection_success(self):
        with fh.FTPHook() as ftp_hook:
            status, msg = ftp_hook.test_connection()
            assert status is True
            assert msg == "Connection successfully tested"
        self.conn_mock.pwd.assert_called_once_with()

    @pytest.mark.usefixtures("ftp_default")
    def test_connection_failure_when_server_rejects_command(self):
        self.conn_mock.pwd.side_effect = error_perm("530 Log in with USER and PASS first.")
        with fh.FTPHook() as ftp_hook:
            status, msg = ftp_hook.test_connection()
            assert status is False
            assert msg == "530 Log in with USER and PASS first."

    def test_connection_failure_without_host(self, create_connection_without_db):
        from airflow.models import Connection

        create_connection_without_db(Connection(conn_id="ftp_no_host", conn_type="ftp"))

        status, msg = fh.FTPHook(ftp_conn_id="ftp_no_host").test_connection()

        assert status is False
        assert msg == "Connection has no host to connect to"
        self.conn_mock.pwd.assert_not_called()

    @pytest.mark.usefixtures("ftp_default")
    def test_connection_failure(self):
        self.conn_mock = mock.MagicMock(name="conn_mock", side_effect=Exception("Test"))
        fh.FTPHook.get_conn = self.conn_mock
        with fh.FTPHook() as ftp_hook:
            status, msg = ftp_hook.test_connection()
            assert status is False
            assert msg == "Test"


class TestIntegrationFTPHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        from airflow.models import Connection

        create_connection_without_db(
            Connection(conn_id="ftp_passive", conn_type="ftp", host="localhost", extra='{"passive": true}')
        )

        create_connection_without_db(
            Connection(conn_id="ftp_active", conn_type="ftp", host="localhost", extra='{"passive": false}')
        )

        create_connection_without_db(
            Connection(
                conn_id="ftp_active_str", conn_type="ftp", host="localhost", extra='{"passive": "false"}'
            )
        )

        create_connection_without_db(
            Connection(
                conn_id="ftp_passive_str", conn_type="ftp", host="localhost", extra='{"passive": "true"}'
            )
        )

        create_connection_without_db(
            Connection(
                conn_id="ftp_custom_port",
                conn_type="ftp",
                host="localhost",
                port=10000,
                extra='{"passive": true}',
            )
        )

        create_connection_without_db(
            Connection(
                conn_id="ftp_custom_port_and_login",
                conn_type="ftp",
                host="localhost",
                port=10000,
                login="user",
                password="pass123",
                extra='{"passive": true}',
            )
        )

        create_connection_without_db(
            Connection(
                conn_id="ftp_encoding",
                conn_type="ftp",
                host="localhost",
                extra='{"encoding": "cp1251"}',
            )
        )

    def _test_mode(self, hook_type, connection_id, expected_mode):
        hook = hook_type(connection_id)
        conn = hook.get_conn()
        conn.set_pasv.assert_called_once_with(expected_mode)

    @mock.patch("ftplib.FTP")
    def test_ftp_passive_mode(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPHook

        self._test_mode(FTPHook, "ftp_passive", True)

    @mock.patch("ftplib.FTP")
    def test_ftp_active_mode(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPHook

        self._test_mode(FTPHook, "ftp_active", False)

    @pytest.mark.parametrize(
        ("connection_id", "expected_mode"),
        [("ftp_active_str", False), ("ftp_passive_str", True)],
    )
    @mock.patch("ftplib.FTP")
    def test_ftp_mode_from_string_extra(self, mock_ftp, connection_id, expected_mode):
        from airflow.providers.ftp.hooks.ftp import FTPHook

        self._test_mode(FTPHook, connection_id, expected_mode)

    @mock.patch("ftplib.FTP")
    def test_ftp_custom_port(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPHook

        hook = FTPHook("ftp_custom_port")
        conn = hook.get_conn()
        conn.connect.assert_called_once_with("localhost", 10000)
        conn.login.assert_not_called()
        conn.set_pasv.assert_called_once_with(True)

    @mock.patch("ftplib.FTP")
    def test_ftp_custom_port_and_login(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPHook

        hook = FTPHook("ftp_custom_port_and_login")
        conn = hook.get_conn()
        conn.connect.assert_called_once_with("localhost", 10000)
        conn.login.assert_called_once_with("user", "pass123")
        conn.set_pasv.assert_called_once_with(True)

    @pytest.mark.parametrize("connection_id", ["ftp_passive", "ftp_encoding"])
    @pytest.mark.parametrize("failed_step", ["set_pasv", "prot_p"])
    @pytest.mark.parametrize("cleanup_fails", [False, True])
    @mock.patch("ftplib.FTP_TLS", autospec=True)
    def test_ftps_discards_failed_setup(self, mock_ftp, connection_id, failed_step, cleanup_fails):
        failed = mock_ftp.return_value
        healthy = mock.create_autospec(FTP_TLS, instance=True)
        mock_ftp.side_effect = [failed, healthy]
        setup_error = OSError("setup failed")
        getattr(failed, failed_step).side_effect = setup_error
        if cleanup_fails:
            failed.close.side_effect = OSError("cleanup failed")
        hook = fh.FTPSHook(connection_id)

        with pytest.raises(OSError, match="setup failed") as error:
            hook.get_conn()

        assert error.value is setup_error
        assert hook.conn is None
        failed.close.assert_called_once_with()
        assert hook.get_conn() is healthy
        healthy.set_pasv.assert_called_once_with(True)
        healthy.prot_p.assert_called_once_with()
        assert hook.get_conn() is healthy
        assert mock_ftp.call_count == 2

    @mock.patch("ftplib.FTP_TLS")
    def test_ftps_passive_mode(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPSHook

        self._test_mode(FTPSHook, "ftp_passive", True)

    @mock.patch("ftplib.FTP_TLS")
    def test_ftps_active_mode(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPSHook

        self._test_mode(FTPSHook, "ftp_active", False)

    @pytest.mark.parametrize(
        ("connection_id", "expected_mode"),
        [("ftp_active_str", False), ("ftp_passive_str", True)],
    )
    @mock.patch("ftplib.FTP_TLS")
    def test_ftps_mode_from_string_extra(self, mock_ftp, connection_id, expected_mode):
        from airflow.providers.ftp.hooks.ftp import FTPSHook

        self._test_mode(FTPSHook, connection_id, expected_mode)

    @mock.patch("ftplib.FTP")
    def test_ftp_encoding_extra(self, mock_ftp):
        from airflow.providers.ftp.hooks.ftp import FTPHook

        hook = FTPHook("ftp_encoding")
        hook.get_conn()
        assert mock_ftp.mock_calls[0] == mock.call(encoding="cp1251")

    @mock.patch("ftplib.FTP_TLS")
    def test_ftps_encoding_extra(self, mock_ftp_tls):
        from airflow.providers.ftp.hooks.ftp import FTPSHook

        hook = FTPSHook("ftp_encoding")
        hook.get_conn()
        assert any(call.kwargs.get("encoding") == "cp1251" for call in mock_ftp_tls.mock_calls)

    @mock.patch("ftplib.FTP_TLS")
    def test_ftps_enables_protected_data_channel(self, mock_ftp_tls):
        from airflow.providers.ftp.hooks.ftp import FTPSHook

        hook = FTPSHook("ftp_passive")
        conn = hook.get_conn()
        conn.prot_p.assert_called_once_with()

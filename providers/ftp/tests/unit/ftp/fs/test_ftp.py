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

import ftplib
from unittest import mock

import pytest
from fsspec.implementations.ftp import FTPFileSystem

from airflow.providers.common.compat.sdk import ObjectStoragePath
from airflow.providers.ftp.fs.ftp import _LongLivedFTPFileSystem, get_fs

TEST_CONN_ID = "ftp_fs_test_conn"
FS_CLASS = "airflow.providers.ftp.fs.ftp._LongLivedFTPFileSystem"


@pytest.fixture
def ftp_connection(monkeypatch):
    def _set(uri: str) -> None:
        monkeypatch.setenv(f"AIRFLOW_CONN_{TEST_CONN_ID}".upper(), uri)

    return _set


@pytest.fixture
def mock_connect():
    """Replace the network connection of ``FTPFileSystem`` with a mocked ``ftplib.FTP``."""

    def connect(fs):
        fs.ftp = mock.create_autospec(ftplib.FTP, instance=True)

    with mock.patch.object(FTPFileSystem, "_connect", autospec=True, side_effect=connect) as patched:
        yield patched


class TestFtpFilesystem:
    def test_object_storage_path_uses_this_filesystem(self, mock_connect, ftp_connection):
        ftp_connection("ftp://testuser:testpass@testhost")

        path = ObjectStoragePath(f"ftp://{TEST_CONN_ID}@/data/file.csv")

        assert isinstance(path.fs, _LongLivedFTPFileSystem)

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_with_connection(self, mock_ftp_fs, ftp_connection):
        ftp_connection("ftp://testuser:testpass@testhost:2121?encoding=cp1251")

        get_fs(conn_id=TEST_CONN_ID)

        mock_ftp_fs.assert_called_once_with(
            passive=True,
            host="testhost",
            port=2121,
            username="testuser",
            password="testpass",
            encoding="cp1251",
        )

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_defaults_to_port_21(self, mock_ftp_fs, ftp_connection):
        ftp_connection("ftp://testuser:testpass@testhost")

        get_fs(conn_id=TEST_CONN_ID)

        mock_ftp_fs.assert_called_once_with(
            passive=True, host="testhost", port=21, username="testuser", password="testpass"
        )

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_without_connection(self, mock_ftp_fs):
        get_fs(conn_id=None, storage_options={"host": "manual-host", "username": "manual-user"})

        mock_ftp_fs.assert_called_once_with(host="manual-host", username="manual-user")

    @pytest.mark.parametrize(
        ("conn_uri", "conn_id", "storage_options", "match"),
        [
            pytest.param(None, None, None, "needs a connection id", id="no-connection"),
            pytest.param(
                "ftp://testuser:testpass@", TEST_CONN_ID, None, "has no host", id="connection-without-host"
            ),
        ],
    )
    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_without_host_raises(
        self, mock_ftp_fs, ftp_connection, conn_uri, conn_id, storage_options, match
    ):
        if conn_uri:
            ftp_connection(conn_uri)

        with pytest.raises(ValueError, match=match):
            get_fs(conn_id=conn_id, storage_options=storage_options)

        mock_ftp_fs.assert_not_called()

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_host_from_storage_options_for_connection_without_host(self, mock_ftp_fs, ftp_connection):
        ftp_connection("ftp://testuser:testpass@")

        get_fs(conn_id=TEST_CONN_ID, storage_options={"host": "manual-host"})

        mock_ftp_fs.assert_called_once_with(
            passive=True, host="manual-host", port=21, username="testuser", password="testpass"
        )

    @mock.patch(FS_CLASS, autospec=True)
    def test_get_fs_storage_options_override_connection(self, mock_ftp_fs, ftp_connection):
        ftp_connection("ftp://testuser:testpass@testhost")

        get_fs(conn_id=TEST_CONN_ID, storage_options={"port": 2121, "timeout": 5})

        mock_ftp_fs.assert_called_once_with(
            passive=True, host="testhost", port=2121, username="testuser", password="testpass", timeout=5
        )

    @pytest.mark.parametrize(
        ("storage_options", "timeout"),
        [
            pytest.param({}, 5, id="connection-extra"),
            pytest.param({"timeout": 60}, 60, id="storage-option"),
        ],
    )
    def test_timeout_extra(self, mock_connect, ftp_connection, storage_options, timeout):
        ftp_connection("ftp://testuser:testpass@testhost?timeout=5")

        fs = get_fs(conn_id=TEST_CONN_ID, storage_options=storage_options)

        assert fs.timeout == timeout

    @pytest.mark.parametrize(
        ("query", "passive"),
        [
            pytest.param("", True, id="passive-by-default"),
            pytest.param("?passive=true", True, id="passive"),
            pytest.param("?passive=false", False, id="active"),
        ],
    )
    def test_passive_extra_is_applied_on_every_connect(self, mock_connect, ftp_connection, query, passive):
        ftp_connection(f"ftp://testuser:testpass@testhost{query}")

        fs = get_fs(conn_id=TEST_CONN_ID)
        fs.ftp.set_pasv.assert_called_once_with(passive)

        # A read that is cut short reconnects through ``_connect``.
        fs._connect()

        fs.ftp.set_pasv.assert_called_once_with(passive)
        assert mock_connect.call_count == 2

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            pytest.param("ls", ("/data",), id="ls"),
            pytest.param("_open", ("/data/file.csv",), id="open"),
            pytest.param("get_file", ("/data/file.csv", "/tmp/file.csv"), id="get_file"),
            pytest.param("cat_file", ("/data/file.csv",), id="cat_file"),
            pytest.param("_rm", ("/data/file.csv",), id="rm"),
            pytest.param("mkdir", ("/data/new",), id="mkdir"),
            pytest.param("rmdir", ("/data/old",), id="rmdir"),
            pytest.param("mv", ("/data/a.csv", "/data/b.csv"), id="mv"),
        ],
    )
    def test_reconnects_when_the_server_dropped_the_connection(self, mock_connect, method, args):
        fs = _LongLivedFTPFileSystem(host="testhost")
        fs.ftp.voidcmd.side_effect = ftplib.error_temp("421 Timeout.")

        with mock.patch.object(FTPFileSystem, method, autospec=True) as parent_method:
            getattr(fs, method)(*args)

        assert mock_connect.call_count == 2
        parent_method.assert_called_once()

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(ftplib.error_temp("421 Timeout."), id="timeout-reply"),
            pytest.param(BrokenPipeError(32, "Broken pipe"), id="broken-pipe"),
            pytest.param(EOFError(), id="eof"),
        ],
    )
    @mock.patch.object(FTPFileSystem, "ls", autospec=True)
    def test_reconnects_on_any_dropped_connection_error(self, _mock_parent_ls, mock_connect, error):
        fs = _LongLivedFTPFileSystem(host="testhost")
        fs.ftp.voidcmd.side_effect = error

        fs.ls("/data")

        assert mock_connect.call_count == 2

    @mock.patch.object(FTPFileSystem, "ls", autospec=True)
    def test_reconnects_after_a_failed_reconnect(self, _mock_parent_ls, mock_connect):
        """A reconnect that failed leaves an unconnected ``ftplib.FTP`` with no socket behind."""
        fs = _LongLivedFTPFileSystem(host="testhost")
        fs.ftp.sock = None

        fs.ls("/data")

        fs.ftp.voidcmd.assert_not_called()
        assert mock_connect.call_count == 2

    @pytest.mark.parametrize("method", ["ls", "_open"])
    def test_keeps_a_live_connection(self, mock_connect, method):
        fs = _LongLivedFTPFileSystem(host="testhost")

        with mock.patch.object(FTPFileSystem, method, autospec=True):
            getattr(fs, method)("/data")

        fs.ftp.voidcmd.assert_called_once_with("NOOP")
        assert mock_connect.call_count == 1

    def test_ls_does_not_check_the_connection_on_a_cache_hit(self, mock_connect):
        fs = _LongLivedFTPFileSystem(host="testhost")
        fs.dircache["/data"] = [("file.csv", {"name": "/data/file.csv", "size": 1, "type": "file"})]

        assert fs.ls("/data", detail=False) == ["file.csv"]

        fs.ftp.voidcmd.assert_not_called()

    @pytest.mark.parametrize(("value", "passive"), [(False, False), ("false", False), (True, True)])
    @pytest.mark.parametrize(
        "conn_id", [pytest.param(TEST_CONN_ID, id="connection"), pytest.param(None, id="no-connection")]
    )
    def test_passive_from_storage_options(self, mock_connect, ftp_connection, conn_id, value, passive):
        ftp_connection("ftp://testuser:testpass@testhost")

        fs = get_fs(conn_id=conn_id, storage_options={"host": "testhost", "passive": value})

        fs.ftp.set_pasv.assert_called_once_with(passive)

    @pytest.mark.parametrize(
        ("storage_options", "expiry"),
        [
            pytest.param({}, 10, id="default"),
            pytest.param({"listings_expiry_time": 60}, 60, id="storage-option"),
        ],
    )
    def test_listings_expire(self, mock_connect, ftp_connection, storage_options, expiry):
        ftp_connection("ftp://testuser:testpass@testhost")

        fs = get_fs(conn_id=TEST_CONN_ID, storage_options=storage_options)

        assert fs.dircache.listings_expiry_time == expiry

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            pytest.param("_open", ("/data/dir/a.csv", "wb"), id="open-wb"),
            pytest.param("_open", ("/data/dir/a.csv", "ab"), id="open-ab"),
            pytest.param("_open", ("/data/dir/a.csv", "xb"), id="open-xb"),
            pytest.param("mv", ("/data/a.csv", "/data/dir/a.csv"), id="mv"),
        ],
    )
    @mock.patch.object(FTPFileSystem, "makedirs", autospec=True)
    @mock.patch.object(FTPFileSystem, "mv", autospec=True)
    @mock.patch.object(FTPFileSystem, "_open", autospec=True)
    def test_writing_or_moving_creates_missing_folders(
        self, _mock_parent_open, _mock_parent_mv, mock_makedirs, mock_connect, method, args
    ):
        fs = _LongLivedFTPFileSystem(host="testhost")

        getattr(fs, method)(*args)

        mock_makedirs.assert_called_once_with(fs, "/data/dir", exist_ok=True)

    @pytest.mark.parametrize(
        ("chunks", "sent"),
        [
            pytest.param([], [b""], id="nothing-written"),
            pytest.param([b"new"], [b"new"], id="one-block"),
            pytest.param([b"1234", b"5678", b"9"], [b"1234", b"5678", b"9"], id="several-blocks"),
        ],
    )
    def test_append_keeps_the_existing_content(self, mock_connect, chunks, sent):
        """Append sends ``APPE`` for every block; ``STOR`` would replace the file."""
        fs = _LongLivedFTPFileSystem(host="testhost", auto_mkdir=False)
        commands = []

        def storbinary(cmd, fp, blocksize=8192, callback=None, rest=None):
            commands.append((cmd, fp.read(), rest))

        fs.ftp.storbinary.side_effect = storbinary

        with fs.open("/data/a.csv", "ab", block_size=4) as f:
            for chunk in chunks:
                f.write(chunk)

        assert commands == [("APPE /data/a.csv", data, None) for data in sent]

    def test_failed_append_is_not_sent_again(self, mock_connect):
        """The server may have added a part of the block already, so sending it again would repeat that part."""
        fs = _LongLivedFTPFileSystem(host="testhost", auto_mkdir=False)
        fs.ftp.storbinary.side_effect = ftplib.error_temp("426 Connection closed")

        with pytest.raises(ftplib.error_temp, match="426"):
            with fs.open("/data/a.csv", "ab", block_size=4) as f:
                f.write(b"1234")

        fs.ftp.storbinary.assert_called_once()

    def test_append_inside_a_transaction_raises(self, mock_connect):
        fs = _LongLivedFTPFileSystem(host="testhost", auto_mkdir=False)

        with pytest.raises(NotImplementedError, match="inside a transaction"):
            fs.open("/data/a.csv", "ab", autocommit=False)

        fs.ftp.storbinary.assert_not_called()

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            pytest.param("_open", ("/data/day/a.csv", "wb"), id="open"),
            pytest.param("mv", ("/data/a.csv", "/data/day/a.csv"), id="mv"),
        ],
    )
    @mock.patch.object(FTPFileSystem, "invalidate_cache", autospec=True)
    @mock.patch.object(FTPFileSystem, "makedirs", autospec=True)
    @mock.patch.object(FTPFileSystem, "mv", autospec=True)
    @mock.patch.object(FTPFileSystem, "_open", autospec=True)
    def test_folder_creation_retries_with_fresh_listings(
        self, _mock_parent_open, _mock_parent_mv, mock_makedirs, mock_invalidate, mock_connect, method, args
    ):
        mock_makedirs.side_effect = [ftplib.error_perm("550 File exists."), None]
        fs = _LongLivedFTPFileSystem(host="testhost")

        getattr(fs, method)(*args)

        assert mock_makedirs.call_count == 2
        mock_invalidate.assert_called_once_with(fs)

    @mock.patch.object(FTPFileSystem, "invalidate_cache", autospec=True)
    @mock.patch.object(FTPFileSystem, "makedirs", autospec=True)
    @mock.patch.object(FTPFileSystem, "_open", autospec=True)
    def test_folder_creation_raises_when_the_retry_fails(
        self, _mock_parent_open, mock_makedirs, _mock_invalidate, mock_connect
    ):
        mock_makedirs.side_effect = ftplib.error_perm("550 Not enough privileges.")
        fs = _LongLivedFTPFileSystem(host="testhost")

        with pytest.raises(ftplib.error_perm, match="Not enough privileges"):
            fs._open("/data/day/a.csv", "wb")
        assert mock_makedirs.call_count == 2

    @pytest.mark.parametrize(
        ("path", "mode", "auto_mkdir"),
        [
            pytest.param("/data/dir/a.csv", "rb", True, id="read"),
            pytest.param("/a.csv", "wb", True, id="file-at-root"),
            pytest.param("/data/dir/a.csv", "wb", False, id="auto-mkdir-off"),
        ],
    )
    @mock.patch.object(FTPFileSystem, "makedirs", autospec=True)
    @mock.patch.object(FTPFileSystem, "_open", autospec=True)
    def test_open_leaves_folders_alone(
        self, _mock_parent_open, mock_makedirs, mock_connect, path, mode, auto_mkdir
    ):
        fs = _LongLivedFTPFileSystem(host="testhost", auto_mkdir=auto_mkdir)

        fs._open(path, mode)

        mock_makedirs.assert_not_called()

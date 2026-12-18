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

import contextlib
import datetime
import gc
import stat
import uuid
from unittest import mock

import pytest
import smbclient
from smbclient._os import SMBStatResult
from smbprotocol.exceptions import SMBOSError
from smbprotocol.header import NtStatus

from airflow.providers.samba.fs._smb_filesystem import _IsolatedSMBFileSystem, _SMBFileOpener

SMBCLIENT_FUNCTIONS = (
    "copyfile",
    "listdir",
    "mkdir",
    "open_file",
    "remove",
    "replace",
    "rmdir",
    "stat",
)


def make_stat(mode: int) -> SMBStatResult:
    return SMBStatResult._make([0] * len(SMBStatResult._fields))._replace(st_mode=mode)


@pytest.fixture
def mock_smbclient():
    """Replace the smbclient calls that fsspec and the filesystem make, with a regular file for ``stat``."""
    with mock.patch.multiple(
        smbclient, autospec=True, **dict.fromkeys(SMBCLIENT_FUNCTIONS, mock.DEFAULT)
    ) as m:
        m["stat"].return_value = make_stat(stat.S_IFREG)
        yield m


def make_fs(**kwargs) -> _IsolatedSMBFileSystem:
    return _IsolatedSMBFileSystem(
        host="testhost",
        username="testuser",
        password="testpass",
        encrypt=True,
        timeout=30,
        skip_instance_cache=True,
        **kwargs,
    )


def assert_sends_session(call: mock._Call, fs: _IsolatedSMBFileSystem) -> None:
    assert call.kwargs["username"] == "testuser"
    assert call.kwargs["password"] == "testpass"
    assert call.kwargs["port"] == 445
    assert call.kwargs["encrypt"] is True
    assert call.kwargs["connection_timeout"] == 30
    assert call.kwargs["auth_protocol"] == "negotiate"
    assert call.kwargs["connection_cache"] is fs._connection_cache


class TestIsolatedSMBFileSystem:
    @mock.patch.object(smbclient, "register_session", autospec=True)
    def test_does_not_connect_on_construction(self, mock_register_session):
        make_fs()

        mock_register_session.assert_not_called()

    @pytest.mark.parametrize(
        ("method", "args", "smbclient_function"),
        [
            pytest.param("ls", ("/share/dir", False), "listdir", id="ls"),
            pytest.param("info", ("/share/a.csv",), "stat", id="info"),
            pytest.param("created", ("/share/a.csv",), "stat", id="created"),
            pytest.param("modified", ("/share/a.csv",), "stat", id="modified"),
            pytest.param("mkdir", ("/share/new",), "mkdir", id="mkdir"),
            pytest.param("makedirs", ("/share/new",), "mkdir", id="makedirs"),
            pytest.param("rmdir", ("/share/old",), "rmdir", id="rmdir"),
            pytest.param("_rm", ("/share/a.csv",), "remove", id="rm"),
            pytest.param("_open", ("/share/a.csv",), "open_file", id="open"),
            pytest.param(
                "_open", ("/share/a.csv", "wb", -1, False), "open_file", id="open-without-autocommit"
            ),
            pytest.param("cp_file", ("/share/a.csv", "/share/b.csv"), "copyfile", id="cp_file"),
            pytest.param("mv", ("/share/a.csv", "/share/b.csv"), "replace", id="mv"),
        ],
    )
    def test_sends_its_session_with_every_call(self, mock_smbclient, method, args, smbclient_function):
        fs = make_fs()

        getattr(fs, method)(*args)

        assert_sends_session(mock_smbclient[smbclient_function].call_args, fs)

    @pytest.mark.parametrize(
        ("fs_kwargs", "mode", "open_kwargs", "expected"),
        [
            pytest.param({}, "rb", {}, "rw", id="read-shares"),
            pytest.param({}, "wb", {}, None, id="write-stays-exclusive"),
            pytest.param({}, "ab", {}, None, id="append-stays-exclusive"),
            pytest.param({}, "rb", {"share_access": "r"}, "r", id="open-argument-kept"),
            pytest.param({"share_access": "r"}, "rb", {}, "r", id="filesystem-option-kept"),
        ],
    )
    def test_open_share_access(self, mock_smbclient, fs_kwargs, mode, open_kwargs, expected):
        make_fs(**fs_kwargs)._open("/share/a.csv", mode, **open_kwargs)

        assert mock_smbclient["open_file"].call_args.kwargs["share_access"] == expected

    # The temporary file of a write without autocommit gets a uuid4 name, so it is fixed for comparing.
    @mock.patch.object(uuid, "uuid4", autospec=True, return_value=uuid.UUID(int=0))
    @pytest.mark.parametrize(
        ("method", "args"),
        [
            pytest.param("mkdir", ("/share/new/sub",), id="mkdir"),
            pytest.param("makedirs", ("/share/new/sub",), id="makedirs"),
            pytest.param("rmdir", ("/share/old",), id="rmdir"),
            pytest.param("_rm", ("/share/a.csv",), id="rm"),
            pytest.param("_open", ("/share/dir/a.csv", "wb", -1, False), id="open-without-autocommit"),
            pytest.param("cp_file", ("/share/a.csv", "/share/dir/b.csv"), id="cp_file-into-a-folder"),
            pytest.param("mv", ("/share/a.csv", "/share/dir/b.csv"), id="mv-into-a-folder"),
        ],
    )
    def test_backslash_paths_make_the_same_smb_calls(self, mock_uuid4, mock_smbclient, method, args):
        def record_calls(call_args):
            for function in mock_smbclient.values():
                function.reset_mock()
            getattr(make_fs(), method)(*call_args)
            return [
                (name, call.args)
                for name, function in mock_smbclient.items()
                for call in function.call_args_list
            ]

        with_backslashes = tuple(
            "/" + arg[1:].replace("/", "\\") if isinstance(arg, str) and arg.startswith("/") else arg
            for arg in args
        )

        assert record_calls(with_backslashes) == record_calls(args)

    def test_listing_names_keep_the_given_base(self, mock_smbclient):
        # universal_pathlib cuts the base it passed off each name, so the names must start with it.
        mock_smbclient["listdir"].return_value = ["a.csv"]

        assert make_fs().ls("/share\\g", detail=False) == ["/share\\g/a.csv"]

    @pytest.mark.parametrize(
        ("finish", "smbclient_function"),
        [pytest.param("commit", "replace", id="commit"), pytest.param("discard", "remove", id="discard")],
    )
    def test_sends_its_session_when_finishing_a_write_without_autocommit(
        self, mock_smbclient, finish, smbclient_function
    ):
        fs = make_fs()
        opener = fs._open("/share/a.csv", "wb", autocommit=False)

        getattr(opener, finish)()

        assert isinstance(opener, _SMBFileOpener)
        assert_sends_session(mock_smbclient[smbclient_function].call_args, fs)

    def test_copy_within_the_connection_copies_on_the_server(self, mock_smbclient):
        fs = make_fs()

        fs.copy("/share/a.csv", "/share/b.csv", recursive=False)

        mock_smbclient["copyfile"].assert_called_once()
        call = mock_smbclient["copyfile"].call_args
        assert call.args == (r"\\testhost\share\a.csv", r"\\testhost\share\b.csv")
        assert "recursive" not in call.kwargs
        assert_sends_session(call, fs)

    def test_copy_creates_folders_instead_of_copying_them(self, mock_smbclient):
        mock_smbclient["stat"].return_value = make_stat(stat.S_IFDIR)
        fs = make_fs()

        fs.cp_file("/share/dir", "/share/dir_copy")

        mock_smbclient["copyfile"].assert_not_called()
        assert mock_smbclient["mkdir"].call_args.args == (r"\\testhost\share\dir_copy",)
        assert_sends_session(mock_smbclient["mkdir"].call_args, fs)

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            pytest.param("_open", ("/share/dir/a.csv", "wb"), id="open"),
            pytest.param("_open", ("/share/dir/a.csv", "wb", -1, False), id="open-without-autocommit"),
            pytest.param("_open", ("/share/dir/a.csv", "ab"), id="open-for-append"),
            pytest.param("_open", ("/share/dir/a.csv", "xb"), id="open-exclusive"),
            pytest.param("_open", ("/share\\dir\\a.csv", "wb"), id="open-with-backslashes"),
            pytest.param("cp_file", ("/share/a.csv", "/share/dir/a.csv"), id="cp_file"),
            pytest.param("mv", ("/share/a.csv", "/share/dir/a.csv"), id="mv"),
        ],
    )
    def test_writing_creates_missing_folders(self, mock_smbclient, method, args):
        fs = make_fs()

        getattr(fs, method)(*args)

        call = mock_smbclient["mkdir"].call_args
        assert call.args == (r"\\testhost\share\dir",)
        assert_sends_session(call, fs)

    @pytest.mark.parametrize(
        ("method", "args"),
        [
            pytest.param("_open", ("/share/dir/a.csv", "wb"), id="open"),
            pytest.param("_open", ("/share/dir/a.csv", "ab"), id="open-for-append"),
            pytest.param("mv", ("/share/a.csv", "/share/dir/a.csv"), id="mv"),
        ],
    )
    def test_writing_leaves_folders_alone_when_auto_mkdir_is_off(self, mock_smbclient, method, args):
        fs = make_fs(auto_mkdir=False)

        getattr(fs, method)(*args)

        mock_smbclient["mkdir"].assert_not_called()

    @pytest.fixture
    def folder_with_a_file_and_a_folder(self, mock_smbclient):
        mock_smbclient["listdir"].side_effect = lambda path, **kwargs: (
            ["a.csv", "sub"] if path.rstrip("\\") == r"\\testhost\share\g" else []
        )
        mock_smbclient["stat"].side_effect = lambda path, **kwargs: make_stat(
            stat.S_IFREG if path.endswith(".csv") else stat.S_IFDIR
        )

    @pytest.mark.usefixtures("folder_with_a_file_and_a_folder")
    @pytest.mark.parametrize(
        ("pattern", "expected"),
        [
            pytest.param("/share/g/*", ["/share/g/a.csv", "/share/g/sub"], id="files-and-folders"),
            pytest.param("/share/g/*/", ["/share/g/sub"], id="folders-only"),
        ],
    )
    def test_glob_matches_folders(self, pattern, expected):
        assert make_fs().glob(pattern) == expected

    def test_makedirs_creates_missing_parents(self, mock_smbclient):
        mock_smbclient["mkdir"].side_effect = [
            SMBOSError(NtStatus.STATUS_OBJECT_PATH_NOT_FOUND, r"\\testhost\share\a\b"),
            None,
            None,
        ]

        make_fs().makedirs("/share/a/b")

        assert [call.args[0] for call in mock_smbclient["mkdir"].call_args_list] == [
            r"\\testhost\share\a\b",
            r"\\testhost\share\a",
            r"\\testhost\share\a\b",
        ]

    @pytest.mark.parametrize(
        ("exist_ok", "expectation"),
        [
            pytest.param(True, contextlib.nullcontext(), id="exist-ok"),
            pytest.param(False, pytest.raises(SMBOSError), id="not-exist-ok"),
        ],
    )
    def test_makedirs_on_an_existing_folder(self, mock_smbclient, exist_ok, expectation):
        mock_smbclient["mkdir"].side_effect = SMBOSError(
            NtStatus.STATUS_OBJECT_NAME_COLLISION, r"\\testhost\share\a"
        )

        with expectation:
            make_fs().makedirs("/share/a", exist_ok=exist_ok)

    @pytest.mark.parametrize("method", ["makedirs", "mkdir"])
    @pytest.mark.parametrize(
        ("path", "errors"),
        [
            pytest.param(
                "/nosuchshare/a/b",
                SMBOSError(NtStatus.STATUS_NOT_FOUND, r"\\testhost\nosuchshare"),
                id="missing-share",
            ),
            pytest.param(
                "/share/a.csv/b",
                [
                    SMBOSError(NtStatus.STATUS_OBJECT_PATH_NOT_FOUND, r"\\testhost\share\a.csv\b"),
                    SMBOSError(NtStatus.STATUS_OBJECT_NAME_COLLISION, r"\\testhost\share\a.csv"),
                    SMBOSError(NtStatus.STATUS_OBJECT_PATH_NOT_FOUND, r"\\testhost\share\a.csv\b"),
                ],
                id="below-a-file",
            ),
        ],
    )
    def test_folder_creation_raises_instead_of_retrying(self, mock_smbclient, method, path, errors):
        mock_smbclient["mkdir"].side_effect = errors

        with pytest.raises(SMBOSError):
            getattr(make_fs(), method)(path)

    @pytest.mark.parametrize(
        ("mode", "expected"),
        [
            pytest.param(stat.S_IFREG, (True, False, True), id="file"),
            pytest.param(stat.S_IFDIR, (True, True, False), id="folder"),
        ],
    )
    def test_exists_isdir_isfile_for_an_existing_path(self, mock_smbclient, mode, expected):
        mock_smbclient["stat"].return_value = make_stat(mode)
        fs = make_fs()

        assert (fs.exists("/share/a"), fs.isdir("/share/a"), fs.isfile("/share/a")) == expected

    @pytest.mark.parametrize("method", ["exists", "isdir", "isfile"])
    @pytest.mark.parametrize(
        "status",
        [
            pytest.param(NtStatus.STATUS_OBJECT_NAME_NOT_FOUND, id="missing-path"),
            pytest.param(NtStatus.STATUS_BAD_NETWORK_NAME, id="missing-share"),
        ],
    )
    def test_missing_path_or_share_is_false(self, mock_smbclient, method, status):
        mock_smbclient["stat"].side_effect = SMBOSError(status, r"\\testhost\share\a")

        assert getattr(make_fs(), method)("/share/a") is False

    @pytest.mark.parametrize("method", ["exists", "isdir", "isfile"])
    @pytest.mark.parametrize(
        "status",
        [
            pytest.param(NtStatus.STATUS_LOGON_FAILURE, id="wrong-password"),
            pytest.param(NtStatus.STATUS_ACCESS_DENIED, id="access-denied"),
        ],
    )
    def test_other_errors_are_raised(self, mock_smbclient, method, status):
        mock_smbclient["stat"].side_effect = SMBOSError(status, r"\\testhost\share\a")

        with pytest.raises(SMBOSError):
            getattr(make_fs(), method)("/share/a")

    def test_rm_removes_a_folder_with_rmdir(self, mock_smbclient):
        mock_smbclient["stat"].return_value = make_stat(stat.S_IFDIR)
        fs = make_fs()

        fs._rm("/share/dir")

        mock_smbclient["remove"].assert_not_called()
        assert mock_smbclient["rmdir"].call_args.args == (r"\\testhost\share\dir",)
        assert_sends_session(mock_smbclient["rmdir"].call_args, fs)

    @mock.patch.object(smbclient, "reset_connection_cache", autospec=True)
    def test_logs_its_sessions_off_when_collected(self, mock_reset):
        fs = make_fs()
        connection_cache = fs._connection_cache

        del fs
        gc.collect()

        mock_reset.assert_called_once_with(fail_on_error=False, connection_cache=connection_cache)

    def test_created_and_modified_read_their_own_timestamps(self, mock_smbclient):
        mock_smbclient["stat"].return_value = make_stat(stat.S_IFREG)._replace(st_ctime=1000, st_mtime=2000)
        fs = make_fs()

        assert fs.created("/share/a.csv") == datetime.datetime.fromtimestamp(1000, tz=datetime.UTC)
        assert fs.modified("/share/a.csv") == datetime.datetime.fromtimestamp(2000, tz=datetime.UTC)

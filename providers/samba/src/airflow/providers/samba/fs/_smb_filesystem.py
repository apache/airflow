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
import errno
import weakref
from stat import S_ISDIR
from typing import Any

import smbclient
from fsspec import AbstractFileSystem
from fsspec.implementations.smb import (
    SMBFileOpener,
    SMBFileSystem,
    _as_temp_path,
    _as_unc_path,
    _share_has_path,
)
from smbprotocol.exceptions import SMBOSError
from smbprotocol.header import NtStatus

from airflow.providers.samba.hooks.samba import SambaHook, _resolve_share_access


def _replace_backslashes(path: str) -> str:
    # SMB never allows a backslash in a name; it is a separator, as "/" is. fsspec's SMB helpers count and
    # split on "/" only, so they get this form. Listings keep the caller's form, since universal_pathlib
    # cuts the base it was given off the names they return.
    return path.replace("\\", "/")


def _is_missing(error: SMBOSError) -> bool:
    # Samba reports a missing share as ENOENT, Azure Files as STATUS_BAD_NETWORK_NAME.
    return error.errno == errno.ENOENT or error.ntstatus == NtStatus.STATUS_BAD_NETWORK_NAME


class _SMBFileOpener(SMBFileOpener):
    """``SMBFileOpener`` that also sends the session arguments when it commits or discards the file."""

    def __init__(self, *args: Any, session_kwargs: dict[str, Any], **kwargs: Any) -> None:
        self.session_kwargs = session_kwargs
        super().__init__(*args, **session_kwargs, **kwargs)

    def commit(self) -> None:
        smbclient.replace(self.temp, self.path, port=self.port, **self.session_kwargs)

    def discard(self) -> None:
        smbclient.remove(self.temp, port=self.port, **self.session_kwargs)


class _IsolatedSMBFileSystem(SMBFileSystem):
    """
    ``SMBFileSystem`` that keeps its own SMB connection and sends its credentials with every call.

    fsspec registers a session once in smbclient's process-wide pool and then calls smbclient without
    credentials, so smbclient uses the first session it finds for the server. Two connections to the same
    server would then both act as whichever user connected first, and once the server drops the
    connection, smbclient reconnects without credentials and every call fails. Like ``SambaHook``, this
    filesystem keeps a pool of its own and passes the credentials on every call, which opens the session
    on first use and again after the server drops it. The shared pool is tracked upstream in
    https://github.com/fsspec/filesystem_spec/issues/2006.

    Writing or moving a file also creates its missing folders unless ``auto_mkdir`` is False. SMB refuses a file
    whose folder does not exist, and ``ObjectStoragePath.copy`` between stores writes each file
    without creating its folders first.
    """

    def __init__(self, *args: Any, auth_protocol: str = "negotiate", **kwargs: Any) -> None:
        self.auth_protocol = SambaHook.resolve_auth_protocol({}, auth_protocol)
        self._connection_cache: dict[str, Any] = {}
        # smbclient logs off only its own global pool at exit, so this pool is logged off here, as
        # SambaHook does in __exit__.
        weakref.finalize(
            self,
            smbclient.reset_connection_cache,
            fail_on_error=False,
            connection_cache=self._connection_cache,
        )
        kwargs.setdefault("auto_mkdir", True)
        super().__init__(*args, **kwargs)

    @property
    def _session_kwargs(self) -> dict[str, Any]:
        return {
            "username": self.username,
            "password": self.password,
            "encrypt": self.encrypt,
            "connection_timeout": self.timeout,
            "connection_cache": self._connection_cache,
            "auth_protocol": self.auth_protocol,
        }

    def _connect(self) -> None:
        """Do not register a session up front; each call opens it in this filesystem's own pool."""

    @classmethod
    def _strip_protocol(cls, path):
        # fsspec's glob relies on the generic _strip_protocol dropping a trailing "/", which the SMB one keeps.
        return super()._strip_protocol(path).rstrip("/") or cls.root_marker

    @classmethod
    def _parent(cls, path):
        return super()._parent(_replace_backslashes(path))

    def ls(self, path, detail=True, **kwargs):
        return super().ls(path, detail=detail, **{**kwargs, **self._session_kwargs})

    def info(self, path, **kwargs):
        info = super().info(path, **{**kwargs, **self._session_kwargs})
        # fsspec names a directory with a trailing "/", so glob patterns skip it
        # (https://github.com/fsspec/filesystem_spec/issues/2585).
        info["name"] = info["name"].rstrip("/") or info["name"]
        return info

    # fsspec answers exists, isdir and isfile with False when SMB reports an error, so a wrong password
    # or a share the user may not open would look like a missing path. Only a missing path or share is
    # False here.
    def _get_info_if_present(self, path, **kwargs):
        try:
            return self.info(path, **kwargs)
        except SMBOSError as e:
            if _is_missing(e):
                return None
            raise

    def exists(self, path, **kwargs):
        return self._get_info_if_present(path, **kwargs) is not None

    def isdir(self, path):
        info = self._get_info_if_present(path)
        return info is not None and info["type"] == "directory"

    def isfile(self, path):
        info = self._get_info_if_present(path)
        return info is not None and info["type"] == "file"

    def created(self, path):
        stats = smbclient.stat(_as_unc_path(self.host, path), port=self._port, **self._session_kwargs)
        return datetime.datetime.fromtimestamp(stats.st_ctime, tz=datetime.UTC)

    def modified(self, path):
        stats = smbclient.stat(_as_unc_path(self.host, path), port=self._port, **self._session_kwargs)
        return datetime.datetime.fromtimestamp(stats.st_mtime, tz=datetime.UTC)

    def mkdir(self, path, create_parents=True, **kwargs):
        if create_parents:
            self.makedirs(path)
        else:
            self._create_folder(path, exist_ok=False)

    def makedirs(self, path, exist_ok=False):
        path = _replace_backslashes(path)
        # smbclient.makedirs retries the share root forever when the share is missing, so the walk up
        # stops at the share here. Tracked upstream in https://github.com/jborean93/smbprotocol/issues/372.
        if not _share_has_path(path):
            return
        try:
            self._create_folder(path, exist_ok)
        except SMBOSError as e:
            parent = self._parent(path)
            if e.errno != errno.ENOENT or not _share_has_path(parent):
                raise
            self.makedirs(parent, exist_ok=True)
            self._create_folder(path, exist_ok)

    def _create_folder(self, path, exist_ok):
        try:
            smbclient.mkdir(_as_unc_path(self.host, path), port=self._port, **self._session_kwargs)
        except SMBOSError as e:
            if not (exist_ok and e.errno == errno.EEXIST):
                raise

    def rmdir(self, path):
        path = _replace_backslashes(path)
        if _share_has_path(path):
            smbclient.rmdir(_as_unc_path(self.host, path), port=self._port, **self._session_kwargs)

    def _rm(self, path):
        path = _replace_backslashes(path)
        if _share_has_path(path):
            wpath = _as_unc_path(self.host, path)
            stats = smbclient.stat(wpath, port=self._port, **self._session_kwargs)
            if S_ISDIR(stats.st_mode):
                smbclient.rmdir(wpath, port=self._port, **self._session_kwargs)
            else:
                smbclient.remove(wpath, port=self._port, **self._session_kwargs)

    def _open(self, path, mode="rb", block_size=-1, autocommit=True, cache_options=None, **kwargs):
        path = _replace_backslashes(path)
        if "w" in mode and autocommit is False:
            if self.auto_mkdir:
                self.makedirs(self._parent(path), exist_ok=True)
            kwargs.pop("share_access", None)
            return _SMBFileOpener(
                _as_unc_path(self.host, path),
                _as_temp_path(self.host, path, self.temppath),
                mode,
                port=self._port,
                block_size=block_size if block_size is not None and block_size >= 0 else -1,
                session_kwargs=self._session_kwargs,
                **kwargs,
            )
        # fsspec creates the folders itself for "w".
        if self.auto_mkdir and ("a" in mode or "x" in mode):
            self.makedirs(self._parent(path), exist_ok=True)
        if self.share_access is None:
            kwargs.setdefault("share_access", _resolve_share_access(mode, None))
        return super()._open(
            path,
            mode=mode,
            block_size=block_size,
            autocommit=autocommit,
            cache_options=cache_options,
            **{**kwargs, **self._session_kwargs},
        )

    # fsspec's SMB ``copy`` passes ``recursive`` on to smbclient, which rejects it, so copies go through
    # the generic ``copy`` and a server-side ``cp_file`` instead. Tracked upstream in
    # https://github.com/fsspec/filesystem_spec/issues/2557.
    copy = AbstractFileSystem.copy

    def cp_file(self, path1, path2, **kwargs):
        if self.isdir(path1):
            self.makedirs(path2, exist_ok=True)
            return
        if self.auto_mkdir:
            self.makedirs(self._parent(path2), exist_ok=True)
        smbclient.copyfile(
            _as_unc_path(self.host, path1),
            _as_unc_path(self.host, path2),
            port=self._port,
            **self._session_kwargs,
        )

    def mv(self, path1, path2, recursive=None, maxdepth=None, **kwargs):
        # fsspec's SMB mv uses smbclient.rename, which refuses an existing target, while a move overwrites
        # a file on other filesystems and ObjectStoragePath.replace promises to.
        if self.auto_mkdir:
            self.makedirs(self._parent(path2), exist_ok=True)
        smbclient.replace(
            _as_unc_path(self.host, path1),
            _as_unc_path(self.host, path2),
            port=self._port,
            **self._session_kwargs,
        )

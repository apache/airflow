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
from typing import TYPE_CHECKING, Any

from fsspec.implementations.ftp import FTPFile, FTPFileSystem

from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.ftp.hooks.ftp import _get_passive_mode

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

schemes = ["ftp"]

_LISTINGS_EXPIRY_SECONDS = 10


class _FTPAppendFile(FTPFile):
    """``FTPFile`` for append mode, where fsspec sends ``STOR`` and so replaces the existing content."""

    def _upload_chunk(self, final=False):
        self.buffer.seek(0)
        # APPE adds to the end of the file, and creates the file when it does not exist.
        try:
            self.fs.ftp.storbinary(f"APPE {self.path}", self.buffer, blocksize=self.blocksize)
        except Exception:
            # close() would send the block again, after the part of it that the server may have added.
            self.closed = True
            raise
        return True


class _LongLivedFTPFileSystem(FTPFileSystem):
    """
    ``FTPFileSystem`` that honors the ``passive`` extra and recovers from a dropped control connection.

    fsspec has no option for passive mode, so it is applied on every ``_connect``. The filesystem
    is cached for the life of the process, while fsspec reconnects only when aborting a cut-short
    read fails, so calls on a connection the server has dropped fail or return wrong results. The
    methods below therefore check the connection before they send a command and reconnect when it
    is gone, including after a reconnect that failed and left an unconnected ``ftplib.FTP`` behind.
    Reads and writes on a file that is already open are not covered. Folder listings expire after a
    few seconds by default for the same reason, as fsspec would otherwise keep them for the life of
    the process and never see files that another client creates.

    Writing or moving a file also creates its missing folders unless ``auto_mkdir`` is False. FTP refuses a
    file whose folder does not exist, and ``ObjectStoragePath.copy`` between stores writes each
    file without creating its folders first.
    """

    def __init__(
        self, *args: Any, passive: bool | str = True, auto_mkdir: bool = True, **kwargs: Any
    ) -> None:
        self.passive = _get_passive_mode({"passive": passive})
        self.auto_mkdir = auto_mkdir
        kwargs.setdefault("listings_expiry_time", _LISTINGS_EXPIRY_SECONDS)
        super().__init__(*args, **kwargs)

    def _connect(self) -> None:
        super()._connect()
        self.ftp.set_pasv(self.passive)

    def _ensure_connected(self) -> None:
        if self.ftp.sock is not None:
            try:
                self.ftp.voidcmd("NOOP")
                return
            except ftplib.all_errors:
                pass
        self._connect()

    def ls(self, path, detail=True, **kwargs):
        if self._strip_protocol(path) not in self.dircache:
            self._ensure_connected()
        return super().ls(path, detail=detail, **kwargs)

    def _create_parent_folders(self, path) -> None:
        parent = self._parent(path)
        # fsspec does not count the root as an existing folder, so makedirs would try to create it.
        if not self.auto_mkdir or parent == self.root_marker:
            return
        try:
            self.makedirs(parent, exist_ok=True)
        except ftplib.error_perm:
            # makedirs trusts the cached listings, so it sends MKD again for a folder that another client
            # created after they were read. Retry once with fresh listings; a real error fails again.
            self.invalidate_cache()
            self.makedirs(parent, exist_ok=True)

    def _open(self, path, mode="rb", block_size=None, cache_options=None, autocommit=True, **kwargs):
        if mode == "ab" and not autocommit:
            # A transaction writes to a temporary file and moves it over the target when it ends.
            raise NotImplementedError("Appending to a file inside a transaction is not supported.")
        self._ensure_connected()
        if mode != "rb":
            self._create_parent_folders(path)
        if mode == "ab":
            return _FTPAppendFile(
                self,
                self._strip_protocol(path),
                mode=mode,
                block_size=block_size or self.blocksize,
                cache_options=cache_options,
            )
        return super()._open(
            path,
            mode=mode,
            block_size=block_size,
            cache_options=cache_options,
            autocommit=autocommit,
            **kwargs,
        )

    def get_file(self, rpath, lpath, **kwargs):
        self._ensure_connected()
        return super().get_file(rpath, lpath, **kwargs)

    def cat_file(self, path, start=None, end=None, **kwargs):
        self._ensure_connected()
        return super().cat_file(path, start=start, end=end, **kwargs)

    def _rm(self, path):
        self._ensure_connected()
        return super()._rm(path)

    def mkdir(self, path, create_parents=True, **kwargs):
        self._ensure_connected()
        return super().mkdir(path, create_parents=create_parents, **kwargs)

    def rmdir(self, path):
        self._ensure_connected()
        return super().rmdir(path)

    def mv(self, path1, path2, **kwargs):
        self._ensure_connected()
        self._create_parent_folders(path2)
        return super().mv(path1, path2, **kwargs)


def get_fs(conn_id: str | None, storage_options: dict[str, Any] | None = None) -> AbstractFileSystem:
    if conn_id is None:
        manual_options = storage_options or {}
        if not manual_options.get("host"):
            raise ValueError("An FTP path needs a connection id, for example ftp://my_conn@/path/to/file.")
        return _LongLivedFTPFileSystem(**manual_options)

    conn = BaseHook.get_connection(conn_id)
    extras = conn.extra_dejson

    options: dict[str, Any] = {
        "host": conn.host,
        "port": conn.port or 21,
        "username": conn.login,
        "password": conn.password,
        "passive": extras.get("passive", True),
    }
    if encoding := extras.get("encoding"):
        options["encoding"] = encoding

    options.update(storage_options or {})
    if not options["host"]:
        raise ValueError(f"FTP connection {conn_id!r} has no host to connect to.")
    return _LongLivedFTPFileSystem(**options)

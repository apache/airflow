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
"""A pydantic-ai workspace backend whose files live under an object-storage path."""

from __future__ import annotations

import posixpath
from typing import TYPE_CHECKING, Literal
from urllib.parse import urlsplit

from fsspec.implementations.local import LocalFileSystem
from pydantic_ai.workspaces import FileEntry, WorkspaceRef

from airflow.providers.common.ai.utils.local_paths import is_inside_local_root
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset
from airflow.providers.common.compat.sdk import ObjectStoragePath

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fsspec import AbstractFileSystem

_WORKING_DIR = "/workspace"
_DIR_MARKER = ".airflow-workspace-dir"
_REF_PROVIDER = "airflow-object-storage"
# fsspec expands these in a path it is asked to delete, which could reach keys outside the root.
_GLOB_CHARS = frozenset("*?[")
# Protocols of adlfs, which, unlike s3fs and gcsfs, lets its own exception through for a missing container.
_ADLFS_PROTOCOLS = frozenset({"abfs", "abfss", "az"})


class ObjectStorageWorkspaceBackend:
    """
    Keep an agent's workspace files under one object-storage path.

    Implements pydantic-ai's ``WorkspaceBackend`` and ``SupportsFilesystem`` protocols on top of
    Airflow's :class:`~airflow.sdk.ObjectStoragePath`, with credentials from ``conn_id``.
    There is no shell: it cannot run commands.

    Tested: local disk (``file://``) and an in-memory store with no directories of its own, which
    stands in for S3. By design it also fits other bucket stores whose fsspec backend infers
    directories from key prefixes, for example ``s3://`` and ``gs://``; those are untested. Azure
    (``abfs://container/path`` with ``conn_id``, the account coming from the connection) is tested
    only against the Azurite emulator. ADLS with a hierarchical namespace has real directories and
    is not expected to work. sftp, ftp and hdfs are not supported: the backend does not create
    their parent directories, and ``remove`` can leave empty directories behind.

    The workspace is a virtual directory, ``/workspace``, that maps to ``path``. Paths outside it
    are refused with ``ValueError``. Under a ``file://`` root, a symlink that leads outside the
    root is refused too, and is not listed. So is a path part containing ``*``, ``?`` or ``[``.

    Object stores have no empty directories, so ``make_dir`` on one stores a hidden
    ``.airflow-workspace-dir`` file in the new directory, and ``remove`` does the same in a
    directory it would otherwise make disappear, so that directories behave as on local disk.
    The backend lists that file in no directory and refuses any path with a part of that name.

    Nothing is looked up when the object is built, so it can be created in a Dag file. The
    connection is used on the first operation, in the task. ``path`` and ``conn_id`` are not
    templated.

    :param path: Root of the workspace, a URL with a scheme such as ``s3://bucket/prefix/``.
        Credentials do not belong in it; use ``conn_id``. A ``file://`` path must name an
        absolute directory below ``/``.
    :param conn_id: Airflow connection for the storage, or ``None`` for the default credentials of
        its protocol.
    """

    def __init__(self, path: str, *, conn_id: str | None = None) -> None:
        parts = urlsplit(path)
        if not parts.scheme:
            raise ValueError(f"path must be a URL with a scheme, such as 's3://bucket/prefix', got {path!r}.")
        if not parts.netloc and parts.scheme not in ("file", "local"):
            raise ValueError(f"path must name a bucket or host after the scheme, got {path!r}.")
        if "@" in parts.netloc:
            raise ValueError("path must not carry credentials or a connection id; pass conn_id= instead.")
        if parts.query or parts.fragment:
            raise ValueError("path must not have a query or a fragment.")
        if parts.scheme in ("file", "local") and (
            parts.netloc
            or not parts.path.startswith("/")
            # Normalized first: "/." and "/x/.." are the filesystem root too.
            or not posixpath.normpath(parts.path).strip("/")
        ):
            raise ValueError(
                f"a {parts.scheme}:// path must name an absolute directory below '/', such as "
                f"'file:///var/agent-memory', got {path!r}. Other forms can open the working directory, "
                "the home directory or the whole filesystem."
            )
        self._path = path.rstrip("/")
        self._conn_id = conn_id or None
        userinfo = f"{self._conn_id}@" if self._conn_id else ""
        self._ref = WorkspaceRef(
            provider=_REF_PROVIDER,
            id=f"{parts.scheme}://{userinfo}{parts.netloc}{parts.path.rstrip('/')}",
        )

    def __repr__(self) -> str:
        conn = f", conn_id={self._conn_id!r}" if self._conn_id else ""
        return f"{type(self).__name__}({self._path!r}{conn})"

    @property
    def ref(self) -> WorkspaceRef:
        return self._ref

    async def working_dir(self) -> str:
        return _WORKING_DIR

    async def read_bytes(self, path: str) -> bytes:
        return await AirflowToolset.run_blocking(self._read_bytes_sync, path)

    async def write_bytes(self, path: str, data: bytes) -> None:
        await AirflowToolset.run_blocking(self._write_bytes_sync, path, data)

    async def stat(self, path: str) -> FileEntry:
        return await AirflowToolset.run_blocking(self._stat_sync, path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        return await AirflowToolset.run_blocking(self._list_dir_sync, path)

    async def make_dir(self, path: str) -> None:
        await AirflowToolset.run_blocking(self._make_dir_sync, path)

    async def remove(self, path: str) -> None:
        await AirflowToolset.run_blocking(self._remove_sync, path)

    async def exists(self, path: str) -> bool:
        return await AirflowToolset.run_blocking(self._exists_sync, path)

    def _open(self) -> tuple[AbstractFileSystem, str]:
        # Built on use, not in __init__: ObjectStoragePath looks the connection up when given a conn_id.
        root = ObjectStoragePath(self._path, conn_id=self._conn_id)
        fs = root.fs
        return fs, fs._strip_protocol(root.path).rstrip("/")

    @staticmethod
    def _to_fs_path(fs: AbstractFileSystem, path: str, base: str) -> str:
        """Map a workspace path to the storage path under ``base``, or refuse it."""
        if not posixpath.isabs(path):
            raise ValueError(f"{path!r} is not an absolute path.")
        normal = posixpath.normpath(path)
        if normal == _WORKING_DIR:
            return base
        if not normal.startswith(f"{_WORKING_DIR}/"):
            raise ValueError(f"{path!r} is outside {_WORKING_DIR}.")
        relative = normal[len(_WORKING_DIR) + 1 :]
        if _DIR_MARKER in relative.split("/"):
            raise ValueError(f"{_DIR_MARKER!r} is reserved by the workspace.")
        if _GLOB_CHARS.intersection(relative):
            raise ValueError(f"{path!r} contains a wildcard character (* ? [), which is not allowed.")
        fs_path = f"{base}/{relative}"
        if not is_inside_local_root(fs, base, fs_path):
            raise ValueError(f"{path!r} resolves outside {_WORKING_DIR}.")
        return fs_path

    @staticmethod
    def _get_kind(fs: AbstractFileSystem, fs_path: str, base: str) -> Literal["file", "directory"] | None:
        if fs_path == base:
            return "directory"
        try:
            kind = fs.info(fs_path)["type"]
        except FileNotFoundError:
            return None
        return "directory" if kind == "directory" else "file"

    def _check_ancestors(self, fs: AbstractFileSystem, fs_path: str, base: str) -> None:
        """Raise ``NotADirectoryError`` if a file sits between the root and ``fs_path``."""
        parents = fs_path[len(base) + 1 :].split("/")[:-1]
        current = base
        for part in parents:
            current = f"{current}/{part}"
            kind = self._get_kind(fs, current, base)
            if kind is None:
                return
            if kind == "file":
                raise NotADirectoryError(f"a parent of {fs_path!r} is a file.")

    @staticmethod
    def _to_workspace_path(fs: AbstractFileSystem, name: str, base: str) -> str:
        relative = posixpath.relpath(fs._strip_protocol(name).rstrip("/"), base)
        return _WORKING_DIR if relative == "." else f"{_WORKING_DIR}/{relative}"

    def _build_file_entry(self, fs: AbstractFileSystem, info: dict, base: str) -> FileEntry:
        workspace_path = self._to_workspace_path(fs, info["name"], base)
        is_dir = info["type"] == "directory"
        return FileEntry(
            name=posixpath.basename(workspace_path),
            path=workspace_path,
            is_dir=is_dir,
            size=None if is_dir else info.get("size"),
        )

    @staticmethod
    def _pipe_file(fs: AbstractFileSystem, fs_path: str, data: bytes, base: str, path: str) -> None:
        """
        Upload ``data``.

        On adlfs (abfs, abfss, az), an error that is not an ``OSError`` becomes ``FileNotFoundError`` when
        the container is confirmed missing. Every other error keeps its type.
        """
        try:
            fs.pipe_file(fs_path, data)
        except OSError:
            # Already the right kind of error: s3fs and gcsfs translate a missing bucket, and a
            # local disk reports its own failures, such as a permission error or a full disk.
            raise
        except Exception as e:
            # adlfs lets its own exception through for a missing container. Only there, and only
            # for a container confirmed missing, does it become FileNotFoundError; any other
            # error stays as it was.
            protocols = {fs.protocol} if isinstance(fs.protocol, str) else set(fs.protocol)
            bucket = base.strip("/").split("/", 1)[0]
            if not protocols & _ADLFS_PROTOCOLS:
                raise
            try:
                missing = not fs.exists(bucket)
            except Exception:
                missing = False
            if missing:
                raise FileNotFoundError(f"{path}: the container {bucket!r} does not exist.") from e
            raise

    def _read_bytes_sync(self, path: str) -> bytes:
        fs, base = self._open()
        fs_path = self._to_fs_path(fs, path, base)
        kind = self._get_kind(fs, fs_path, base)
        if kind is None:
            raise FileNotFoundError(path)
        if kind == "directory":
            raise IsADirectoryError(path)
        return fs.cat_file(fs_path)

    def _write_bytes_sync(self, path: str, data: bytes) -> None:
        fs, base = self._open()
        fs_path = self._to_fs_path(fs, path, base)
        if self._get_kind(fs, fs_path, base) == "directory":
            raise IsADirectoryError(path)
        self._check_ancestors(fs, fs_path, base)
        try:
            if isinstance(fs, LocalFileSystem):
                # Not on an object store: s3fs and gcsfs would create a missing bucket here.
                fs.makedirs(posixpath.dirname(fs_path), exist_ok=True)
            self._pipe_file(fs, fs_path, data, base, path)
        finally:
            # Everything, not one path: adlfs drops only the listing it is given, not those above it.
            # Also after a failure, since the upload may have reached the store.
            fs.invalidate_cache()

    def _stat_sync(self, path: str) -> FileEntry:
        fs, base = self._open()
        fs_path = self._to_fs_path(fs, path, base)
        if fs_path == base:
            return FileEntry(name=posixpath.basename(_WORKING_DIR), path=_WORKING_DIR, is_dir=True, size=None)
        try:
            info = fs.info(fs_path)
        except FileNotFoundError:
            raise FileNotFoundError(path) from None
        return self._build_file_entry(fs, info, base)

    def _list_dir_sync(self, path: str) -> list[FileEntry]:
        fs, base = self._open()
        fs_path = self._to_fs_path(fs, path, base)
        kind = self._get_kind(fs, fs_path, base)
        if kind is None:
            raise FileNotFoundError(path)
        if kind == "file":
            raise NotADirectoryError(path)
        try:
            infos = fs.ls(fs_path, detail=True)
        except FileNotFoundError:
            if fs_path != base:
                raise
            return []
        # Some stores list a directory's own placeholder object; skip it, the hidden marker, and a
        # symlink that leads outside the root.
        entries = [
            self._build_file_entry(fs, info, base)
            for info in infos
            if fs._strip_protocol(info["name"]).rstrip("/") != fs_path
            and posixpath.basename(info["name"].rstrip("/")) != _DIR_MARKER
            and is_inside_local_root(fs, base, info["name"])
        ]
        return sorted(entries, key=lambda entry: entry.name)

    def _make_dir_sync(self, path: str) -> None:
        fs, base = self._open()
        fs_path = self._to_fs_path(fs, path, base)
        if self._get_kind(fs, fs_path, base) == "file":
            raise FileExistsError(path)
        self._check_ancestors(fs, fs_path, base)
        try:
            if isinstance(fs, LocalFileSystem):
                fs.makedirs(fs_path, exist_ok=True)
            if not fs.isdir(fs_path):
                # Object stores have no empty directories: leave a hidden object so this one exists.
                self._pipe_file(fs, f"{fs_path}/{_DIR_MARKER}", b"", base, path)
        finally:
            fs.invalidate_cache()

    def _remove_sync(self, path: str) -> None:
        fs, base = self._open()
        fs_path = self._to_fs_path(fs, path, base)
        if fs_path == base:
            raise ValueError(f"{path!r} is the working directory and cannot be removed.")
        kind = self._get_kind(fs, fs_path, base)
        if kind is None:
            raise FileNotFoundError(path)
        try:
            if kind == "directory" and isinstance(fs, LocalFileSystem):
                # LocalFileSystem.rm takes the path literally.
                fs.rm(fs_path, recursive=True)
            elif kind == "directory":
                # fs.rm(recursive=True) expands wildcards in the path, which could delete keys
                # outside the root, so list the keys under it and delete them one by one.
                for key in fs.find(fs_path):
                    fs.rm_file(key)
            else:
                fs.rm_file(fs_path)
        finally:
            fs.invalidate_cache()
        parent = posixpath.dirname(fs_path)
        # Only after the cache is dropped: a cached listing would still show the parent.
        if parent != base and not isinstance(fs, LocalFileSystem) and not fs.isdir(parent):
            try:
                self._pipe_file(fs, f"{parent}/{_DIR_MARKER}", b"", base, path)
            finally:
                fs.invalidate_cache()

    def _exists_sync(self, path: str) -> bool:
        fs, base = self._open()
        return self._get_kind(fs, self._to_fs_path(fs, path, base), base) is not None

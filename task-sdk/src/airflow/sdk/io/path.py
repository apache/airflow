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

import logging
import os
import shutil
from typing import TYPE_CHECKING, Any, ClassVar
from urllib.parse import urlsplit

from fsspec.utils import stringify_path
from upath import UPath
from upath.extensions import ProxyUPath, classmethod_or_method

from airflow.sdk.io.stat import stat_result
from airflow.sdk.io.store import attach

if TYPE_CHECKING:
    from typing import Self

    from fsspec import AbstractFileSystem
    from upath.types import JoinablePathLike

log = logging.getLogger(__name__)


class _TrackingFileWrapper:
    """Wrapper that tracks file operations to intercept lineage."""

    def __init__(self, path: ObjectStoragePath, obj):
        super().__init__()
        self._path = path
        self._obj = obj

    def __getattr__(self, name):
        from airflow.sdk.lineage import get_hook_lineage_collector

        if not callable(attr := getattr(self._obj, name)):
            return attr

        # If the attribute is a method, wrap it in another method to intercept the call
        def wrapper(*args, **kwargs):
            if name == "read":
                get_hook_lineage_collector().add_input_asset(context=self._path, uri=str(self._path))
            elif name == "write":
                get_hook_lineage_collector().add_output_asset(context=self._path, uri=str(self._path))
            result = attr(*args, **kwargs)
            return result

        return wrapper

    # We need to explicitly implement `__iter__`
    # because otherwise python iteration logic could use `__getitem__`
    def __iter__(self):
        return iter(self._obj)

    def __getitem__(self, key):
        # Intercept item access
        return self._obj[key]

    def __enter__(self):
        self._obj.__enter__()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._obj.__exit__(exc_type, exc_val, exc_tb)


class ObjectStoragePath(ProxyUPath):
    """A path-like object for object storage."""

    __version__: ClassVar[int] = 1

    sep: ClassVar[str] = "/"
    root_marker: ClassVar[str] = "/"

    __slots__ = ("_conn_id", "_hash_cached")

    def __init__(
        self,
        *args: JoinablePathLike,
        protocol: str | None = None,
        conn_id: str | None = None,
        **storage_options: Any,
    ) -> None:
        # ensure conn_id is always set in storage_options
        storage_options.setdefault("conn_id", None)
        # parse conn_id from args if provided
        if args:
            arg0 = args[0]
            if isinstance(arg0, type(self)):
                storage_options["conn_id"] = arg0.conn_id
            else:
                parsed_url = urlsplit(stringify_path(arg0))
                userinfo, have_info, hostinfo = parsed_url.netloc.rpartition("@")
                if have_info:
                    conn_id = storage_options["conn_id"] = userinfo or None
                    parsed_url = parsed_url._replace(netloc=hostinfo)
                args = (parsed_url.geturl(),) + args[1:]
                protocol = protocol or parsed_url.scheme
        # override conn_id if explicitly provided
        if conn_id is not None:
            storage_options["conn_id"] = conn_id

        # pop conn_id before calling super to prevent it from being passed
        # to the underlying fsspec filesystem, which doesn't understand it
        self._conn_id = storage_options.pop("conn_id", None)
        super().__init__(*args, protocol=protocol, **storage_options)
        # ProxyUPath delegates all operations to self.__wrapped__, which was
        # constructed with empty storage_options (conn_id stripped above).
        # Pre-populating __wrapped__._fs_cached with the Airflow-authenticated
        # filesystem fixes every delegated method (exists, mkdir, iterdir, glob,
        # walk, rename, read_bytes, write_bytes, …) in one place rather than
        # requiring individual overrides for each one.
        self._inject_authenticated_fs(self.__wrapped__)

    @classmethod_or_method  # type: ignore[arg-type]
    def _from_upath(cls_or_self, upath, /):
        """Wrap a UPath, propagating conn_id from the calling instance."""
        is_instance = isinstance(cls_or_self, ObjectStoragePath)
        cls = type(cls_or_self) if is_instance else cls_or_self
        if isinstance(upath, cls):
            return upath
        obj = object.__new__(cls)
        obj.__wrapped__ = upath
        obj._conn_id = getattr(cls_or_self, "_conn_id", None) if is_instance else None
        # If the wrapped UPath has not yet had its fs cached (e.g. when _from_upath is
        # called as a classmethod with a fresh UPath), inject the authenticated fs now.
        # Child UPaths produced by __wrapped__ operations (iterdir, glob, etc.) already
        # inherit _fs_cached from the parent UPath, so the hasattr check is a no-op for them.
        if not hasattr(upath, "_fs_cached"):
            obj._inject_authenticated_fs(upath)
        return obj

    def _inject_authenticated_fs(self, wrapped: UPath) -> None:
        """
        Inject the Airflow-authenticated filesystem into wrapped._fs_cached.

        This ensures that all ProxyUPath-delegated operations use the connection-aware
        filesystem rather than an unauthenticated one constructed from empty storage_options.
        Failures are logged at DEBUG level and silently skipped so that construction always
        succeeds — errors will surface naturally at first use of the path.
        """
        if self._conn_id is None:
            return
        try:
            wrapped._fs_cached = attach(wrapped.protocol or "file", self._conn_id).fs
        except Exception:
            log.debug(
                "Could not pre-populate authenticated filesystem for %r (conn_id=%r); "
                "operations will attempt lazy resolution at first use.",
                self,
                self._conn_id,
                exc_info=True,
            )

    @property
    def conn_id(self) -> str | None:
        """Return the connection ID for this path."""
        return getattr(self, "_conn_id", None)

    @property
    def fs(self) -> AbstractFileSystem:
        """Return the filesystem for this path, using airflow's attach mechanism."""
        return attach(self.protocol or "file", self.conn_id).fs

    def __hash__(self) -> int:
        self._hash_cached: int
        try:
            return self._hash_cached
        except AttributeError:
            self._hash_cached = hash(str(self))
            return self._hash_cached

    def __eq__(self, other: Any) -> bool:
        return self.samestore(other) and str(self) == str(other)

    def samestore(self, other: Any) -> bool:
        return (
            isinstance(other, ObjectStoragePath)
            and self.protocol == other.protocol
            and self.conn_id == other.conn_id
        )

    @property
    def container(self) -> str:
        return self.bucket

    @property
    def bucket(self) -> str:
        if self._url:
            return self._url.netloc
        return ""

    @property
    def key(self) -> str:
        if self._url:
            # per convention, we strip the leading slashes to ensure a relative key is returned
            # we keep the trailing slash to allow for directory-like semantics
            return self._url.path.lstrip(self.sep)
        return ""

    @property
    def namespace(self) -> str:
        return f"{self.protocol}://{self.bucket}" if self.bucket else self.protocol

    def open(self, mode="r", **kwargs):
        """Open the file pointed to by this path."""
        kwargs.setdefault("block_size", kwargs.pop("buffering", None))
        return _TrackingFileWrapper(self, self.fs.open(self.path, mode=mode, **kwargs))

    def stat(self) -> stat_result:  # type: ignore[override]
        """Call ``stat`` and return the result."""
        return stat_result(
            self.fs.stat(self.path),
            protocol=self.protocol,
            conn_id=self.conn_id,
        )

    def samefile(self, other_path: Any) -> bool:
        """Return whether other_path is the same or not as this file."""
        if not isinstance(other_path, ObjectStoragePath):
            return False

        st = self.stat()
        other_st = other_path.stat()

        return (
            st["protocol"] == other_st["protocol"]
            and st["conn_id"] == other_st["conn_id"]
            and st["ino"] == other_st["ino"]
        )

    def replace(self, target) -> Self:
        """
        Rename this path to the target path, overwriting if that path exists.

        The target path may be absolute or relative. Relative paths are
        interpreted relative to the current working directory, *not* the
        directory of the Path object.

        Returns the new Path instance pointing to the target path.
        """
        return self.rename(target)

    @classmethod
    def cwd(cls) -> Self:
        return cls._from_upath(UPath.cwd())

    @classmethod
    def home(cls) -> Self:
        return cls._from_upath(UPath.home())

    # EXTENDED OPERATIONS

    def ukey(self) -> str:
        """Hash of file properties, to tell if it has changed."""
        return self.fs.ukey(self.path)

    def checksum(self) -> int:
        """Return the checksum of the file at this path."""
        # we directly access the fs here to avoid changing the abstract interface
        return self.fs.checksum(self.path)

    def read_block(self, offset: int, length: int, delimiter=None):
        r"""
        Read a block of bytes.

        Starting at ``offset`` of the file, read ``length`` bytes. If
        ``delimiter`` is set then we ensure that the read starts and stops at
        delimiter boundaries that follow the locations ``offset`` and ``offset
        + length``. If ``offset`` is zero then we start at zero. The
        bytestring returned WILL include the end delimiter string.

        If offset+length is beyond the eof, reads to eof.

        :param offset: int
                      Byte offset to start read
        :param length: int
                      Number of bytes to read. If None, read to the end.
        :param delimiter: bytes (optional)
                        Ensure reading starts and stops at delimiter bytestring

        Examples
        --------
        .. code-block:: pycon

            # Read the first 13 bytes (no delimiter)
            >>> read_block(0, 13)
            b'Alice, 100\nBo'

            # Read first 13 bytes, but force newline boundaries
            >>> read_block(0, 13, delimiter=b"\n")
            b'Alice, 100\nBob, 200\n'

            # Read until EOF, but only stop at newline
            >>> read_block(0, None, delimiter=b"\n")
            b'Alice, 100\nBob, 200\nCharlie, 300'

        See Also
        --------
        :func:`fsspec.utils.read_block`
        """
        return self.fs.read_block(self.path, offset=offset, length=length, delimiter=delimiter)

    def sign(self, expiration: int = 100, **kwargs):
        """
        Create a signed URL representing the given path.

        Some implementations allow temporary URLs to be generated, as a
        way of delegating credentials.

        :param path: str
                     The path on the filesystem
        :param expiration: int
                          Number of seconds to enable the URL for (if supported)

        :returns URL: str
                     The signed URL

        :raises NotImplementedError: if the method is not implemented for a store
        """
        return self.fs.sign(self.path, expiration=expiration, **kwargs)

    def size(self) -> int:
        """Size in bytes of the file at this path."""
        return self.fs.size(self.path)

    def _join_contained(self, dst_dir: ObjectStoragePath) -> ObjectStoragePath:
        """Return ``dst_dir / self.key``, refusing object keys that resolve outside ``dst_dir``."""
        target = dst_dir / self.key
        # Symlinks that already exist in a local destination must be followed, or a key
        # going through one would pass the check and land wherever the link points.
        resolve = os.path.realpath if dst_dir.protocol in ("", "file", "local") else os.path.abspath
        base = os.path.normcase(resolve(dst_dir.path))
        resolved = os.path.normcase(resolve(target.path))
        if resolved != base and not resolved.startswith(base.rstrip(os.sep) + os.sep):
            raise ValueError(f"Object key {self.key!r} resolves outside the destination directory {dst_dir}")
        return target

    def _raise_if_remote_keys_escape(self, local_dir: str, maxdepth: int | None = None) -> None:
        """
        Refuse a recursive download when a remote object key resolves outside ``local_dir``.

        Object-store keys are arbitrary strings and may contain ``..`` segments written by
        anyone who can put objects in the source prefix; ``fs.get`` follows them verbatim and
        would write outside the destination directory.

        Only ``maxdepth`` reaches the listing, as in ``fs.get`` itself; s3fs rejects
        transfer-only kwargs such as ``callback`` there.
        """
        dst_root = os.path.realpath(local_dir)
        for src_key in self.fs.find(self.path, maxdepth=maxdepth):
            target = os.path.realpath(os.path.join(local_dir, os.path.relpath(src_key, self.path)))
            if target != dst_root and os.path.commonpath([dst_root, target]) != dst_root:
                raise ValueError(
                    f"Refusing to copy remote object {src_key!r}: it resolves outside the "
                    f"destination directory {local_dir!r}"
                )

    def _cp_file(self, dst: ObjectStoragePath, **kwargs):
        """Copy a single file from this path to another location by streaming the data."""
        # create the directory or bucket if required
        if dst.key.endswith(self.sep) or not dst.key:
            target = self._join_contained(dst)
            dst.mkdir(exist_ok=True, parents=True)
            dst = target
        elif dst.is_dir():
            dst = self._join_contained(dst)

        # streaming copy
        with self.open("rb") as f1, dst.open("wb") as f2:
            # make use of system dependent buffer size
            shutil.copyfileobj(f1, f2, **kwargs)

    def copy(self, dst: str | ObjectStoragePath, recursive: bool = False, **kwargs) -> None:  # type: ignore[override]
        """
        Copy file(s) from this path to another location.

        For remote to remote copies, the key used for the destination will be the same as the source.
        So that s3://src_bucket/foo/bar will be copied to gcs://dst_bucket/foo/bar and not
        gcs://dst_bucket/bar.

        :param dst: Destination path
        :param recursive: If True, copy directories recursively.

        kwargs: Additional keyword arguments to be passed to the underlying implementation.
        """
        from airflow.sdk.lineage import get_hook_lineage_collector

        if isinstance(dst, str):
            dst = ObjectStoragePath(dst)

        if self.samestore(dst) or self.protocol == "file" or dst.protocol == "file":
            # only emit this in "optimized" variants - else lineage will be captured by file writes/reads
            get_hook_lineage_collector().add_input_asset(context=self, uri=str(self))
            get_hook_lineage_collector().add_output_asset(context=dst, uri=str(dst))

        # same -> same
        if self.samestore(dst):
            self.fs.copy(self.path, dst.path, recursive=recursive, **kwargs)
            return

        # use optimized path for local -> remote or remote -> local
        if self.protocol == "file":
            dst.fs.put(self.path, dst.path, recursive=recursive, **kwargs)
            return

        if dst.protocol == "file":
            if recursive:
                self._raise_if_remote_keys_escape(dst.path, maxdepth=kwargs.get("maxdepth"))
            self.fs.get(self.path, dst.path, recursive=recursive, **kwargs)
            return

        if not self.exists():
            raise FileNotFoundError(f"{self} does not exist")

        # remote dir -> remote dir
        if self.is_dir():
            if dst.is_file():
                raise ValueError("Cannot copy directory to a file.")

            out = self.fs.expand_path(self.path, recursive=True, **kwargs)

            src_files = []
            for path in out:
                # this check prevents one extra call to is_dir() as
                # glob returns self as well
                if path == self.path:
                    continue

                src_obj = ObjectStoragePath(
                    path,
                    protocol=self.protocol,
                    conn_id=self.conn_id,
                )

                # skip directories, empty directories will not be created
                if src_obj.is_dir():
                    continue

                src_files.append(src_obj)

            # Check every key before writing anything, so a bad key does not leave a partial copy.
            for src_obj in src_files:
                src_obj._join_contained(dst)

            dst.mkdir(exist_ok=True, parents=True)
            for src_obj in src_files:
                src_obj._cp_file(dst)
            return

        # remote file -> remote dir
        self._cp_file(dst, **kwargs)

    def copy_into(self, target_dir: str | ObjectStoragePath, recursive: bool = False, **kwargs) -> None:  # type: ignore[override]
        """
        Copy file(s) from this path into another directory.

        :param target_dir: Destination directory
        :param recursive: If True, copy directories recursively.

        kwargs: Additional keyword arguments to be passed to the underlying implementation.
        """
        if isinstance(target_dir, str):
            target_dir = ObjectStoragePath(target_dir)
        if not target_dir.is_dir():
            raise NotADirectoryError(f"Destination {target_dir} is not a directory.")
        dst_path = target_dir / self.name
        self.copy(dst_path, recursive=recursive, **kwargs)

    def move(self, path: str | ObjectStoragePath, recursive: bool = False, **kwargs) -> None:  # type: ignore[override]
        """
        Move file(s) from this path to another location.

        :param path: Destination path
        :param recursive: bool
                         If True, move directories recursively.

        kwargs: Additional keyword arguments to be passed to the underlying implementation.
        """
        from airflow.sdk.lineage import get_hook_lineage_collector

        if isinstance(path, str):
            path = ObjectStoragePath(path)

        if self.samestore(path):
            get_hook_lineage_collector().add_input_asset(context=self, uri=str(self))
            get_hook_lineage_collector().add_output_asset(context=path, uri=str(path))
            return self.fs.move(self.path, path.path, recursive=recursive, **kwargs)

        # non-local copy
        self.copy(path, recursive=recursive, **kwargs)
        self.unlink()

    def move_into(self, target_dir: str | ObjectStoragePath, recursive: bool = False, **kwargs) -> None:  # type: ignore[override]
        """
        Move file(s) from this path into another directory.

        :param target_dir: Destination directory
        :param recursive: bool
                         If True, move directories recursively.

        kwargs: Additional keyword arguments to be passed to the underlying implementation.
        """
        if isinstance(target_dir, str):
            target_dir = ObjectStoragePath(target_dir)
        if not target_dir.is_dir():
            raise NotADirectoryError(f"Destination {target_dir} is not a directory.")
        dst_path = target_dir / self.name
        self.move(dst_path, recursive=recursive, **kwargs)

    def serialize(self) -> dict[str, Any]:
        return {
            "path": str(self),
            "conn_id": self.conn_id,
            "kwargs": {**self.storage_options},
        }

    @classmethod
    def deserialize(cls, data: dict, version: int) -> ObjectStoragePath:
        if version > cls.__version__:
            raise ValueError(f"Cannot deserialize version {version} with version {cls.__version__}.")

        _kwargs = data.pop("kwargs")
        path = data.pop("path")
        conn_id = data.pop("conn_id", None)

        return ObjectStoragePath(path, conn_id=conn_id, **_kwargs)

    def __str__(self):
        if self.protocol and self.conn_id:
            return f"{self.protocol}://{self.conn_id}@{self.path}"
        return super().__str__()

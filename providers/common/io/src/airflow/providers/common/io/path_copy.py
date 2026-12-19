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
"""
Helpers that copy a prefix between two ``ObjectStoragePath`` locations.

The helpers are plain functions so that ``FileTransferOperator``, ``@task``
code, sensors and triggers can share one implementation. They take an
``ObjectStoragePath`` from either import location (``airflow.sdk`` on Airflow 3,
``airflow.io.path`` on Airflow 2.11) and need no core change.

The source prefix is listed once. Within one store each object is copied by
the filesystem (``fs.copy``); across stores it is streamed in chunks, so memory
use follows the chunk size and not the object size. A copy that fails never
leaves a partial object at the destination key (see :func:`copy_object`).
"""

from __future__ import annotations

import contextlib
import posixpath
import re
import shutil
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, get_args

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

    # Only the public path API is used at run time, so a path from ``airflow.sdk``
    # (Airflow 3) and one from ``airflow.io.path`` (Airflow 2.11) both work and
    # nothing here imports the Task SDK when the module is loaded.
    from airflow.sdk import ObjectStoragePath

__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "CopyItem",
    "EntriesFilter",
    "IfExists",
    "copy_object",
    "compile_glob",
    "copy_prefix",
    "list_prefix",
    "plan_prefix_copy",
    "resolve_filesystems",
    "validate_if_exists",
]

#: Bytes read and written at a time when an object is streamed across stores.
DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024

#: What to do when a destination key already exists: leave it and move on, replace it,
#: or fail before anything is copied.
IfExists = Literal["skip", "overwrite", "fail"]
_IF_EXISTS_VALUES: tuple[str, ...] = get_args(IfExists)

#: Callable that receives the rows of the one source listing and returns the rows to copy.
#: Each row is a mapping with at least ``name``, ``size`` and ``type``.
EntriesFilter = Callable[[Sequence[Mapping[str, Any]]], Iterable[Mapping[str, Any]]]

# Object stores have no directories, so nothing has to be created before a write.
_FLAT_PROTOCOLS = frozenset({"s3", "s3a", "gs", "gcs", "abfs", "abfss", "az", "adl", "memory", "msgraph"})

# Object stores publish an object only when its upload is completed, and a server-side copy
# replaces the key in one step; a rename there would be a second copy plus a delete. Every
# other filesystem (local disk, memory, SFTP, HDFS, ...) writes the target in place, so a
# failed write would leave a truncated object, and a rename is cheap.
_OBJECT_STORE_PROTOCOLS = _FLAT_PROTOCOLS - {"memory"}


@dataclass(frozen=True)
class CopyItem:
    """
    One object to copy: its source, its destination and its key relative to the source prefix.

    ``size`` is the size in bytes the source listing gave, or ``None`` when it gave none.
    """

    source: ObjectStoragePath
    destination: ObjectStoragePath
    relative_key: str
    size: int | None = None


def _prefix_of(path: ObjectStoragePath) -> str:
    return str(path.path).rstrip("/")


# Protocols that name the same storage under another scheme.
_SAME_STORAGE = {"gcs": "gs", "s3a": "s3", "abfss": "abfs", "": "file", "local": "file"}


def _nested_destination(src: ObjectStoragePath, dst: ObjectStoragePath) -> str | None:
    """
    Return the key of ``dst`` relative to ``src`` when ``dst`` lies inside ``src``, else ``None``.

    The connection is not compared: two connections can reach the same bucket, and a
    destination inside the source would then still be listed as source keys on the next run.

    :raises ValueError: if ``src`` and ``dst`` are the same prefix.
    """
    if _SAME_STORAGE.get(src.protocol, src.protocol) != _SAME_STORAGE.get(dst.protocol, dst.protocol):
        return None
    src_prefix = _prefix_of(src).lstrip("/")
    dst_prefix = _prefix_of(dst).lstrip("/")
    if src_prefix == dst_prefix:
        raise ValueError(f"Source and destination are the same prefix: {src}")
    if not src_prefix:
        return dst_prefix
    if dst_prefix.startswith(src_prefix + "/"):
        return dst_prefix[len(src_prefix) + 1 :]
    return None


def _relative(name: str, prefix: str) -> str:
    name = name.lstrip("/")
    prefix = prefix.lstrip("/")
    if prefix and name.startswith(prefix + "/"):
        return name[len(prefix) + 1 :]
    if name == prefix:
        return ""
    return name


def validate_if_exists(if_exists: str) -> None:
    """Raise ``ValueError`` unless ``if_exists`` is one of ``skip``, ``overwrite`` or ``fail``."""
    if if_exists not in _IF_EXISTS_VALUES:
        raise ValueError(f"if_exists must be one of {', '.join(_IF_EXISTS_VALUES)}; got {if_exists!r}")


def compile_glob(pattern: str) -> re.Pattern[str]:
    """
    Compile a glob in the fsspec / GCS ``match_glob`` style.

    ``*`` and ``?`` do not match ``/``; ``**`` as a whole path component matches any
    number of directories (so ``**/*.csv`` also matches ``a.csv`` at the top);
    ``[...]`` is a character class. The translation is fsspec's own
    ``glob_translate``, the one ``fs.glob`` uses.

    :raises ValueError: for an invalid pattern, for example ``**`` that is not a whole component.
    """
    try:
        from fsspec.utils import glob_translate
    except ImportError as err:  # fsspec < 2023.12.0
        raise ValueError("match_glob needs fsspec>=2023.12.0") from err
    return re.compile(glob_translate(pattern))


def _skip_unrepresentable(entries: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    # A directory row is not an object, and a key ending in "/" cannot be written
    # through a path (ObjectStoragePath drops the trailing slash). What to do with
    # such folder markers per destination kind is decided by a dedicated filter.
    return [
        entry
        for entry in entries
        if entry.get("type") != "directory" and not str(entry.get("name", "")).endswith("/")
    ]


def _get_fs(scheme: str, conn_id: str | None, storage_options: Mapping[str, Any]) -> AbstractFileSystem:
    from airflow.providers.common.io.version_compat import AIRFLOW_V_3_0_PLUS

    if AIRFLOW_V_3_0_PLUS:
        from airflow.sdk.io import get_fs
    else:
        from airflow.io import get_fs  # type: ignore[attr-defined,no-redef]
    return get_fs(scheme, conn_id, dict(storage_options))


def _conn_id_of(path: ObjectStoragePath) -> str | None:
    # Airflow 3 paths expose ``conn_id``; on Airflow 2.11 it lives in ``storage_options``.
    conn_id = getattr(path, "conn_id", None)
    if conn_id is None:
        conn_id = (getattr(path, "storage_options", None) or {}).get("conn_id")
    return conn_id


def resolve_filesystems(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    source_storage_options: Mapping[str, Any] | None = None,
    destination_storage_options: Mapping[str, Any] | None = None,
) -> tuple[AbstractFileSystem | None, AbstractFileSystem | None]:
    """
    Build the filesystem of each side that has per-task storage options.

    A path cannot carry storage options: ``ObjectStoragePath.fs`` resolves the
    store shared by every task that uses the same protocol and connection. So for a
    side with options, a filesystem is built for this call only, through the
    provider's ``get_fs(conn_id, storage_options)`` (the same function a registered
    store uses), and is never cached under the shared store. Two tasks with
    different options (for example different KMS keys) therefore never share a
    filesystem. A side without options returns ``None`` and keeps using its path's
    shared store. When both paths are in the same store and have equal options, one
    filesystem serves both sides, so the filesystem's own copy is still used.

    :raises TypeError: if options are not a mapping, or if the filesystem refuses one of
        them; the message names the side, the options and the scheme.
    :raises AttributeError: from ``get_fs`` if the provider's filesystem does not accept
        storage options (an old provider version).
    """
    for name, options in (
        ("source_storage_options", source_storage_options),
        ("destination_storage_options", destination_storage_options),
    ):
        if options is not None and not isinstance(options, Mapping):
            raise TypeError(f"{name} must be a mapping, got {type(options).__name__}")
    source_fs = (
        _build_fs("source_storage_options", src, source_storage_options) if source_storage_options else None
    )
    if (
        destination_storage_options
        and src.samestore(dst)
        and source_storage_options == destination_storage_options
    ):
        return source_fs, source_fs
    destination_fs = (
        _build_fs("destination_storage_options", dst, destination_storage_options)
        if destination_storage_options
        else None
    )
    return source_fs, destination_fs


def _build_fs(name: str, path: ObjectStoragePath, options: Mapping[str, Any]) -> AbstractFileSystem:
    scheme = path.protocol or "file"
    try:
        fs = _get_fs(scheme, _conn_id_of(path), options)
        _start_client(fs)
        return fs
    except TypeError as err:
        # The filesystem's own message names the key but not where it came from.
        raise TypeError(
            f"{name} {sorted(options)} were refused by the {scheme!r} filesystem: {err}. "
            f"Check which options the provider that registers {scheme!r} accepts for storage_options."
        ) from err


def _start_client(fs: AbstractFileSystem) -> None:
    """
    Create the client of a filesystem that would otherwise create it on first use.

    s3fs keeps the options and builds its botocore client only on the first call, so
    an option the client refuses would surface later, from the copy itself, without
    naming the side or the option. s3fs marks this with ``set_session``; its sync
    ``connect`` builds the client now. Other filesystems are left as they are.
    """
    if callable(getattr(fs, "set_session", None)) and callable(getattr(fs, "connect", None)):
        fs.connect()


def list_prefix(src: ObjectStoragePath, *, fs: AbstractFileSystem | None = None) -> list[dict[str, Any]]:
    """
    List every object under ``src`` with a single ``find`` call.

    No per-key ``info`` or ``exists`` call is made. A missing prefix returns an
    empty list. Rows are sorted by name and keep ``name``, ``size`` and ``type``.
    ``fs`` replaces the path's shared filesystem (see :func:`resolve_filesystems`).
    """
    prefix = _prefix_of(src)
    try:
        found = (fs or src.fs).find(prefix, detail=True)
    except FileNotFoundError:
        return []
    rows = []
    for name, raw_info in sorted(found.items()):
        info = raw_info or {}
        full = str(info.get("name") or name)
        rel = _relative(full, prefix)
        if not rel:
            continue
        rows.append({"name": full, "size": info.get("size"), "type": info.get("type") or "file"})
    return rows


def plan_prefix_copy(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    match_glob: str | None = None,
    keep_structure: bool = True,
    entries_filter: EntriesFilter | None = None,
    entries: Sequence[Mapping[str, Any]] | None = None,
    source_fs: AbstractFileSystem | None = None,
) -> list[CopyItem]:
    """
    Return the objects a prefix copy would write, without writing anything.

    :param src: Source prefix.
    :param dst: Destination prefix.
    :param match_glob: Only keep keys whose path relative to ``src`` matches this glob.
        ``*`` stays within one path component and ``**`` crosses ``/`` (see
        :func:`compile_glob`).
    :param keep_structure: Keep the relative key under ``dst``. When false, each
        object is written as ``dst / <basename>``.
    :param entries_filter: Called once with the rows of the source listing; returns
        the rows to copy. The default drops directory rows and keys that end in
        ``/``. Use it to plug in a folder-marker policy.
    :param entries: Rows of a listing already made, to avoid listing twice.
    :param source_fs: Filesystem to list ``src`` with instead of the path's shared one.

    When ``dst`` lies inside ``src`` on the same storage (``data/`` to ``data/backup/``),
    keys under ``dst`` are left out, so each run does not copy the earlier copies again.

    :raises ValueError: if two source keys would be written to the same destination key,
        if a selected key has a ``.`` or ``..`` segment, or if ``src`` and ``dst`` are
        the same prefix.
    :raises FileNotFoundError: if ``src`` is listed here and does not exist. A prefix
        that exists and holds nothing returns an empty plan.
    """
    glob = compile_glob(match_glob) if match_glob is not None else None
    prefix = _prefix_of(src)
    nested = _nested_destination(src, dst)
    rows: Sequence[Mapping[str, Any]]
    if entries is None:
        rows = list_prefix(src, fs=source_fs)
        # One ``exists`` call, only when the listing is empty: a typo in ``src`` must not
        # look like an empty folder and report success.
        if not rows and not (source_fs or src.fs).exists(prefix):
            raise FileNotFoundError(f"Source prefix {src} does not exist")
    else:
        rows = list(entries)
    selected = list((entries_filter or _skip_unrepresentable)(rows))

    plan: list[CopyItem] = []
    owners: dict[str, str] = {}
    for row in selected:
        name = str(row["name"])
        rel = _relative(name, prefix)
        if not rel:
            continue
        if nested is not None and rel.startswith(nested + "/"):
            continue
        if glob is not None and not glob.fullmatch(rel):
            continue
        # Object stores accept such keys, but joined onto a path they resolve outside src and dst.
        if any(part in (".", "..") for part in rel.split("/")):
            raise ValueError(f"Source key {name!r} has a '.' or '..' segment and cannot be copied safely")
        target = rel if keep_structure else rel.rstrip("/").rsplit("/", 1)[-1]
        if target in owners:
            raise ValueError(
                f"Source keys {owners[target]!r} and {rel!r} would both be written to {target!r}; "
                "use keep_structure=True or a narrower match_glob"
            )
        owners[target] = rel
        size = row.get("size")
        plan.append(
            CopyItem(
                source=src / rel,
                destination=dst / target,
                relative_key=target,
                size=size if type(size) is int and size >= 0 else None,
            )
        )
    return plan


def _existing_keys(dst: ObjectStoragePath, fs: AbstractFileSystem | None = None) -> set[str]:
    prefix = _prefix_of(dst)
    return {_relative(str(row["name"]), prefix) for row in list_prefix(dst, fs=fs)}


def _writes_in_place(path: ObjectStoragePath) -> bool:
    return (path.protocol or "file") not in _OBJECT_STORE_PROTOCOLS


def _temp_path(path: str) -> str:
    # A hidden sibling of the destination, so the final rename stays within one directory.
    return posixpath.join(posixpath.dirname(path), f".{posixpath.basename(path)}.{uuid.uuid4().hex}.tmp")


def _discard(writer: Any) -> None:
    # fsspec writers publish what was written when they are closed, also after an error.
    # ``discard`` aborts the upload (an S3 multipart upload, a GCS resumable upload), and
    # marking the file closed stops ``close`` / ``__del__`` from completing it later.
    # Uncommitted Azure blocks are never published either.
    with contextlib.suppress(Exception):
        writer.discard()
    with contextlib.suppress(Exception):
        writer.closed = True


def _stream(
    source_fs: AbstractFileSystem,
    source: str,
    destination_fs: AbstractFileSystem,
    target: str,
    chunk_size: int,
) -> None:
    with source_fs.open(source, "rb") as reader:
        writer = destination_fs.open(target, "wb")
        try:
            shutil.copyfileobj(reader, writer, chunk_size)
            writer.close()
        except BaseException:
            _discard(writer)
            raise


def _copy_with_filesystems(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    source_fs: AbstractFileSystem,
    destination_fs: AbstractFileSystem,
    chunk_size: int,
    *,
    same_store: bool,
) -> None:
    if dst.protocol not in _FLAT_PROTOCOLS:
        destination_fs.makedirs(posixpath.dirname(str(dst.path)), exist_ok=True)
    target = str(dst.path)
    if not _writes_in_place(dst):
        # Object store: the server-side copy is atomic, and a stream is published only
        # by its final ``close``; on failure it is discarded, so ``dst`` is left as it was.
        if same_store:
            source_fs.copy(str(src.path), target)
        else:
            _stream(source_fs, str(src.path), destination_fs, target, chunk_size)
        return
    if destination_fs.isdir(target):
        # A rename onto a directory would move the temporary object inside it.
        raise IsADirectoryError(
            f"Cannot copy {src} to {dst}: the destination is an existing directory; "
            "copy to a key inside it instead"
        )
    # Write next to the destination and rename into place once complete, so a reader or a
    # retry with ``if_exists="skip"`` never sees a truncated object at ``dst``.
    temp = _temp_path(target)
    try:
        if same_store:
            source_fs.copy(str(src.path), temp)
        else:
            _stream(source_fs, str(src.path), destination_fs, temp, chunk_size)
        destination_fs.mv(temp, target)
    except BaseException:
        with contextlib.suppress(Exception):  # best effort, keep the original error
            if destination_fs.exists(temp):
                destination_fs.rm(temp)
        raise


def copy_object(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    source_fs: AbstractFileSystem | None = None,
    destination_fs: AbstractFileSystem | None = None,
) -> None:
    """
    Copy one object to the exact key ``dst``.

    Within one store this is the filesystem's own copy. Across stores the object is
    streamed in chunks of ``chunk_size`` bytes.

    A failed copy leaves ``dst`` as it was: absent, or the object that was there
    before. It never leaves a partial object, so a retry with ``if_exists="skip"``
    copies the object again.

    * On object stores (S3, GCS, Azure, OneDrive/SharePoint) the server-side copy
      replaces the key in one step, and a streamed upload is only published when it
      completes; a failed upload is discarded.
    * On every other filesystem (local disk, memory, SFTP, ...) the object is written
      to a hidden temporary sibling (``.<name>.<random>.tmp``) and renamed onto ``dst``
      once complete. The temporary object is removed if the copy fails. A task that is
      killed before it can clean up may leave one behind; it never shadows ``dst``.

    Temporary-and-rename is not used on object stores because a rename there is a
    second full copy plus a delete.

    On those other filesystems, ``dst`` must not be an existing directory:
    ``IsADirectoryError`` is raised before anything is written. On object stores a
    key may sit next to a prefix of the same name, so no check is made there.

    ``source_fs`` and ``destination_fs`` replace the paths' shared filesystems (see
    :func:`resolve_filesystems`).
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    if source_fs is None and destination_fs is None:
        _copy_with_filesystems(src, dst, src.fs, dst.fs, chunk_size, same_store=src.samestore(dst))
        return
    source_fs = source_fs or src.fs
    destination_fs = destination_fs or dst.fs
    _copy_with_filesystems(
        src, dst, source_fs, destination_fs, chunk_size, same_store=source_fs is destination_fs
    )


def copy_prefix(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    match_glob: str | None = None,
    if_exists: IfExists = "skip",
    keep_structure: bool = True,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    entries_filter: EntriesFilter | None = None,
    source_storage_options: Mapping[str, Any] | None = None,
    destination_storage_options: Mapping[str, Any] | None = None,
) -> list[CopyItem]:
    """
    Copy every object under ``src`` to ``dst`` and return what was copied.

    The source is listed once. Unless ``if_exists`` is ``overwrite``, the destination
    is listed once too, and keys already present there are handled by ``if_exists``:

    * ``skip`` (default): leave them unchanged and copy the rest, so a re-run only
      copies what is missing;
    * ``overwrite``: replace them;
    * ``fail``: raise ``FileExistsError`` naming them, before anything is copied.

    The plan is computed and checked for destination collisions before the first
    object is written. Skipped keys are not in the returned list.

    .. code-block:: python

        from airflow.providers.common.io.path_copy import copy_prefix
        from airflow.sdk import ObjectStoragePath, task


        @task
        def copy_reports() -> list[str]:
            src = ObjectStoragePath("s3://reports/2026/", conn_id="aws_default")
            dst = ObjectStoragePath("gs://archive/reports/2026/", conn_id="google_cloud_default")
            return [str(item.destination) for item in copy_prefix(src, dst, match_glob="**/*.csv")]

    ``source_storage_options`` and ``destination_storage_options`` are per-task
    options for each side's filesystem, such as server-side encryption settings;
    see :func:`resolve_filesystems`.

    See :func:`plan_prefix_copy` for ``match_glob``, ``keep_structure`` and
    ``entries_filter``, and :func:`copy_object` for ``chunk_size``.
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    validate_if_exists(if_exists)
    source_fs, destination_fs = resolve_filesystems(
        src,
        dst,
        source_storage_options=source_storage_options,
        destination_storage_options=destination_storage_options,
    )
    plan = plan_prefix_copy(
        src,
        dst,
        match_glob=match_glob,
        keep_structure=keep_structure,
        entries_filter=entries_filter,
        source_fs=source_fs,
    )
    existing = set() if if_exists == "overwrite" else _existing_keys(dst, destination_fs)
    if if_exists == "fail":
        clashes = sorted(item.relative_key for item in plan if item.relative_key in existing)
        if clashes:
            raise FileExistsError(f"Destination {dst} already has: {', '.join(clashes)}")
    copied = []
    for item in plan:
        if item.relative_key in existing:
            continue
        copy_object(
            item.source,
            item.destination,
            chunk_size=chunk_size,
            source_fs=source_fs,
            destination_fs=destination_fs,
        )
        copied.append(item)
    return copied

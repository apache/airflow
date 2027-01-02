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

import asyncio
import errno
import io
import json
from functools import cache
from typing import TYPE_CHECKING
from urllib.parse import quote, urlsplit

import fsspec.utils
from fsspec.asyn import AsyncFileSystem
from fsspec.compression import compr

from airflow.providers.common.compat.sdk import conf
from airflow.providers.common.io.version_compat import AIRFLOW_V_3_4_PLUS

if TYPE_CHECKING:
    from datetime import datetime

    from pydantic import JsonValue
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session

    from airflow.sdk.state import StoreScope


from airflow.sdk import ObjectStoragePath
from airflow.sdk.lineage import get_hook_lineage_collector
from airflow.sdk.state import AssetScope, BaseStoreBackend, TaskScope

SECTION = "common.io"

_WRITE_CHUNK_CHARS = 1024 * 1024


@cache
def _get_base_path() -> ObjectStoragePath:
    path = conf.get_mandatory_value(SECTION, "state_store_objectstorage_path")
    # _is_storage_ref only recognises URLs, so a schemeless ref would be parsed as JSON on read.
    if not urlsplit(path).scheme:
        raise ValueError(
            f"[{SECTION}] state_store_objectstorage_path must be a URL with a scheme, such as "
            f"s3://conn_id@bucket/task-state or file:///path/to/task-state; got {path!r}."
        )
    return ObjectStoragePath(path)


@cache
def _get_compression() -> str | None:
    value = conf.get(SECTION, "state_store_objectstorage_compression", fallback=None)
    return value or None


@cache
def _get_threshold() -> int:
    value = conf.getint(SECTION, "state_store_objectstorage_threshold", fallback=0)
    if value < 0:
        raise ValueError(
            f"[{SECTION}] state_store_objectstorage_threshold must be non-negative, got {value}."
        )
    return value


def _get_compression_suffix() -> str:
    compression = _get_compression()
    if not compression:
        return ""
    for suffix, c in fsspec.utils.compressions.items():
        if c == compression:
            return f".{suffix}"
    raise ValueError(f"Compression {compression!r} is not supported.")


def _sanitise_segment(value: str) -> str:
    if not value or value in (".", ".."):
        raise ValueError(f"Invalid path segment: {value!r}")
    return quote(value, safe="")


def _build_task_prefix(scope: TaskScope) -> ObjectStoragePath:
    prefix = _get_base_path() / _sanitise_segment(scope.dag_id) / _sanitise_segment(scope.run_id)
    if AIRFLOW_V_3_4_PLUS and scope.region_id.int:
        prefix /= f"region={scope.region_id}"
    return prefix / _sanitise_segment(scope.task_id)


def _build_task_path(scope: TaskScope, key: str) -> ObjectStoragePath:
    suffix = _get_compression_suffix()
    return _build_task_prefix(scope) / str(scope.map_index) / f"{_sanitise_segment(key)}{suffix}"


def _build_asset_path(scope: AssetScope, key: str) -> ObjectStoragePath:
    suffix = _get_compression_suffix()
    asset_identifier = _sanitise_segment(scope.name or scope.uri or str(scope.asset_id))
    return _get_base_path() / "assets" / asset_identifier / f"{_sanitise_segment(key)}{suffix}"


def _write_to_object_storage(path: ObjectStoragePath, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    compression = _get_compression()
    with path.open(mode="wb", compression=compression) as f:
        # Encode slice by slice instead of making a full bytes copy of the string. Buffered
        # filesystems such as s3fs copy each write into an upload buffer that they flush per block.
        for start in range(0, len(value), _WRITE_CHUNK_CHARS):
            f.write(value[start : start + _WRITE_CHUNK_CHARS].encode("utf-8"))


def _read_from_object_storage(path: ObjectStoragePath) -> str | None:
    try:
        with path.open(mode="rb", compression="infer") as f:
            return f.read().decode("utf-8")
    except FileNotFoundError:
        return None


async def _aread_from_object_storage(path: ObjectStoragePath) -> str | None:
    fs = path.fs
    compression = fsspec.utils.infer_compression(path.path)
    if not isinstance(fs, AsyncFileSystem) or fs.asynchronous or compression not in (None, "gzip"):
        return _read_from_object_storage(path)
    try:
        from s3fs import S3FileSystem
        from s3fs.core import FileExpired, _inner_fetch
    except ImportError:
        return _read_from_object_storage(path)
    # Only the standard S3 implementation has been checked against this read contract.
    # Custom filesystems, version-aware reads and other codecs retain fs.open().
    if type(fs) is not S3FileSystem or fs.version_aware or getattr(fs, "local_expiry_check", True):
        return _read_from_object_storage(path)
    if (
        getattr(fs.open, "__func__", None) is not S3FileSystem.open
        or getattr(fs._open, "__func__", None) is not S3FileSystem._open
    ):
        return _read_from_object_storage(path)
    try:
        details = await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(fs._info(path.path), fs.loop))
        if details["type"] != "file":
            return _read_from_object_storage(path)
        get_hook_lineage_collector().add_input_asset(context=path, uri=str(path))
        bucket, key, version = fs.split_path(path.path)
        read_kw = {"RequestPayer": "requester" if fs.requester_pays else None}
        if "ETag" in details:
            read_kw["IfMatch"] = details["ETag"]
        if details["size"]:
            try:
                data = await asyncio.wrap_future(
                    asyncio.run_coroutine_threadsafe(
                        _inner_fetch(fs, bucket, key, version, 0, details["size"], read_kw, details), fs.loop
                    )
                )
            except OSError as error:
                if error.errno == errno.EINVAL and "pre-conditions" in str(error):
                    raise FileExpired(filename=details["name"], e_tag=details.get("ETag")) from error
                raise
        else:
            data = b""
    except FileNotFoundError:
        return None
    with compr[compression](io.BytesIO(data), mode="r") as stream:
        return stream.read().decode("utf-8")


def _is_storage_ref(value: str) -> bool:
    base_path = _get_base_path()
    try:
        if not urlsplit(value).scheme:
            return False
        path = ObjectStoragePath(value)
        # is_relative_to compares the paths as written, so a ".." segment could lead outside the base path.
        return ".." not in path.parts and path.is_relative_to(base_path)
    except Exception:
        return False


def _scope_path(scope: StoreScope, key: str) -> ObjectStoragePath:
    match scope:
        case TaskScope():
            return _build_task_path(scope, key)
        case AssetScope():
            return _build_asset_path(scope, key)
        case _:
            raise TypeError(f"Unknown scope type: {type(scope)}")


class StateStoreObjectStorageBackend(BaseStoreBackend):
    """
    Object-storage backend for task and asset store.

    Config keys (all under ``[common.io]``):

    - ``state_store_objectstorage_path``: base path, e.g. ``s3://conn_id@bucket/task-state/``
    - ``state_store_objectstorage_compression``: optional compression, e.g. ``gzip``
    """

    def get(self, scope: StoreScope, key: str, *, session: Session | None = None) -> str | None:
        return _read_from_object_storage(_scope_path(scope, key))

    def set(
        self,
        scope: StoreScope,
        key: str,
        value: str,
        *,
        expires_at: datetime | None = None,
        session: Session | None = None,
    ) -> None:
        _write_to_object_storage(_scope_path(scope, key), value)

    def delete(self, scope: StoreScope, key: str, *, session: Session | None = None) -> None:
        _scope_path(scope, key).unlink(missing_ok=True)

    def clear(
        self, scope: StoreScope, *, all_map_indices: bool = False, session: Session | None = None
    ) -> None:
        match scope:
            case TaskScope():
                prefix = _build_task_prefix(scope)
                if all_map_indices:
                    for p in prefix.glob("*/*"):
                        p.unlink(missing_ok=True)
                else:
                    prefix /= str(scope.map_index)
                    for p in prefix.glob("*"):
                        p.unlink(missing_ok=True)
            case AssetScope():
                asset_identifier = _sanitise_segment(scope.name or scope.uri or str(scope.asset_id))
                prefix = _get_base_path() / "assets" / asset_identifier
                for p in prefix.glob("*"):
                    p.unlink(missing_ok=True)
            case _:
                raise TypeError(f"Unknown scope type: {type(scope)}")

    # fsspec is synchronous even for filesystems whose transport is async underneath, so the
    # a-prefixed methods offload to a worker thread to keep the caller's event loop free.
    # ``session`` is unused throughout: this backend never touches the metastore.
    async def aget(self, scope: StoreScope, key: str, *, session: AsyncSession | None = None) -> str | None:
        return await asyncio.to_thread(self.get, scope, key)

    async def aset(
        self,
        scope: StoreScope,
        key: str,
        value: str,
        *,
        expires_at: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        await asyncio.to_thread(self.set, scope, key, value, expires_at=expires_at)

    async def adelete(self, scope: StoreScope, key: str, *, session: AsyncSession | None = None) -> None:
        await asyncio.to_thread(self.delete, scope, key)

    async def aclear(
        self, scope: StoreScope, *, all_map_indices: bool = False, session: AsyncSession | None = None
    ) -> None:
        await asyncio.to_thread(self.clear, scope, all_map_indices=all_map_indices)

    def serialize_task_state_store_to_ref(
        self, *, value: JsonValue, key: str, scope: TaskScope
    ) -> str | None:
        serialized = json.dumps(value)
        # json.dumps escapes non-ASCII characters, so the string's length is its size in bytes.
        if len(serialized) < _get_threshold():
            # Not `return None`: older Task SDKs wrap every return value, so use the installed default.
            return super().serialize_task_state_store_to_ref(value=value, key=key, scope=scope)
        path = _build_task_path(scope, key)
        _write_to_object_storage(path, serialized)
        return str(path)

    def deserialize_task_state_store_from_ref(self, stored: str) -> JsonValue:
        if not stored:
            return None
        if _is_storage_ref(stored):
            data = _read_from_object_storage(ObjectStoragePath(stored))
            if data is not None:
                return json.loads(data)
            return None
        return json.loads(stored)

    def serialize_asset_state_store_to_ref(
        self, *, value: JsonValue, key: str, scope: AssetScope
    ) -> str | None:
        serialized = json.dumps(value)
        # json.dumps escapes non-ASCII characters, so the string's length is its size in bytes.
        if len(serialized) < _get_threshold():
            # Not `return None`: older Task SDKs wrap every return value, so use the installed default.
            return super().serialize_asset_state_store_to_ref(value=value, key=key, scope=scope)
        path = _build_asset_path(scope, key)
        _write_to_object_storage(path, serialized)
        return str(path)

    def deserialize_asset_state_store_from_ref(self, stored: str) -> JsonValue:
        if not stored:
            return None
        if _is_storage_ref(stored):
            data = _read_from_object_storage(ObjectStoragePath(stored))
            if data is not None:
                return json.loads(data)
            return None
        return json.loads(stored)

    async def adeserialize_task_state_store_from_ref(self, stored: str) -> JsonValue:
        if (
            getattr(self.deserialize_task_state_store_from_ref, "__func__", None)
            is not StateStoreObjectStorageBackend.deserialize_task_state_store_from_ref
        ):
            return self.deserialize_task_state_store_from_ref(stored)
        return await self._adeserialize_ref(stored)

    async def adeserialize_asset_state_store_from_ref(self, stored: str) -> JsonValue:
        if (
            getattr(self.deserialize_asset_state_store_from_ref, "__func__", None)
            is not StateStoreObjectStorageBackend.deserialize_asset_state_store_from_ref
        ):
            return self.deserialize_asset_state_store_from_ref(stored)
        return await self._adeserialize_ref(stored)

    async def _adeserialize_ref(self, stored: str) -> JsonValue:
        if not stored:
            return None
        if _is_storage_ref(stored):
            data = await _aread_from_object_storage(ObjectStoragePath(stored))
            return json.loads(data) if data is not None else None
        return json.loads(stored)

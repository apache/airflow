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
import json
import uuid
from collections.abc import Callable
from functools import cache
from typing import TYPE_CHECKING, Any, TypeVar
from urllib.parse import urlsplit

import fsspec.compression
import fsspec.utils

from airflow.providers.common.compat.sdk import conf
from airflow.providers.common.io.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.utils.json import XComDecoder, XComEncoder

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.sdk.bases.xcom import XComCoordinate
    from airflow.sdk.execution_time.comms import XComResult

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.bases.xcom import BaseXCom
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.models.xcom import BaseXCom  # type: ignore[no-redef]

T = TypeVar("T")

SECTION = "common.io"

# S3 limits an object key to 1,024 bytes.
_MAX_PATH_LENGTH = 1024


def _get_compression_suffix(compression: str) -> str:
    """
    Return the compression suffix for the given compression.

    :raises ValueError: if the compression is not supported
    """
    for suffix, c in fsspec.utils.compressions.items():
        if c == compression:
            return suffix

    raise ValueError(f"Compression {compression} is not supported. Make sure it is installed.")


@cache
def _get_base_path() -> ObjectStoragePath:
    path = conf.get_mandatory_value(SECTION, "xcom_objectstorage_path")
    # Reads only resolve URLs, so a schemeless path would read back as the path string.
    if not urlsplit(path).scheme:
        raise ValueError(
            f"[{SECTION}] xcom_objectstorage_path must be a URL with a scheme, such as "
            f"s3://conn_id@bucket/path or file:///path/to/xcom; got {path!r}."
        )
    return ObjectStoragePath(path)


@cache
def _get_compression() -> str | None:
    return conf.get(SECTION, "xcom_objectstorage_compression", fallback=None) or None


@cache
def _get_threshold() -> int:
    return conf.getint(SECTION, "xcom_objectstorage_threshold", fallback=-1)


class XComObjectStorageBackend(BaseXCom):
    """
    XCom backend that stores data in an object store or database depending on the size of the data.

    If the value is larger than the configured threshold, it will be stored in an object store.
    Otherwise, it will be stored in the database. If it is stored in an object store, the path
    to the object in the store will be returned and saved in the database (by BaseXCom). Otherwise, the value
    itself will be returned and thus saved in the database.
    """

    @staticmethod
    def _get_full_path(data: str) -> ObjectStoragePath:
        """
        Get the path from stored value.

        :raises ValueError: if the key is not relative to the configured path
        :raises TypeError: if the url is not a valid url or cannot be split
        """
        p = _get_base_path()

        # normalize the path
        try:
            url = urlsplit(data)
        except AttributeError:
            raise TypeError(f"Not a valid url: {data}") from None

        if url.scheme:
            path = ObjectStoragePath(data)
            # is_relative_to compares the paths as written, so a ".." segment could lead outside the base path.
            if ".." in path.parts or not path.is_relative_to(p):
                raise ValueError(f"Invalid key: {data}")
            return p / data.replace(str(p), "", 1).lstrip("/")

        raise ValueError(f"Not a valid url: {data}")

    @classmethod
    def store_value(cls, coordinate: XComCoordinate, key: str, value: Any) -> str:
        def get_path(suffix: str) -> ObjectStoragePath:
            base = _get_base_path()
            return base.joinpath(
                coordinate.build_path(
                    "",
                    key,
                    suffix=f".json{suffix}",
                    max_length=_MAX_PATH_LENGTH - len(str(base).encode()) - 1,
                )
            )

        path = cls._write_large_value(value, get_path)
        return BaseXCom.serialize_value(value if path is None else str(path))

    @staticmethod
    def serialize_value(  # type: ignore[override]
        value: T,
        *,
        key: str | None = None,
        task_id: str | None = None,
        dag_id: str | None = None,
        run_id: str | None = None,
        map_index: int | None = None,
    ) -> bytes | str:
        def get_unused_path(suffix: str) -> ObjectStoragePath:
            base_path = _get_base_path()
            while True:  # Safeguard against collisions.
                p = base_path.joinpath(
                    dag_id or "NO_DAG_ID",
                    run_id or "NO_RUN_ID",
                    task_id or "NO_TASK_ID",
                    f"{uuid.uuid4()}{suffix}",
                )
                if not p.exists():
                    return p

        if (path := XComObjectStorageBackend._write_large_value(value, get_unused_path)) is not None:
            return BaseXCom.serialize_value(str(path))
        if AIRFLOW_V_3_0_PLUS:
            return BaseXCom.serialize_value(value)
        # TODO: Remove this branch once we drop support for Airflow 2
        # This is for Airflow 2.10 where the value is expected to be bytes
        return json.dumps(value, cls=XComEncoder).encode("utf-8")

    @staticmethod
    def _write_large_value(
        value: Any, get_path: Callable[[str], ObjectStoragePath]
    ) -> ObjectStoragePath | None:
        """Write ``value`` to object storage if it reaches the threshold, returning where it was written."""
        s_val_encoded = json.dumps(value, cls=XComEncoder).encode("utf-8")
        threshold = _get_threshold()
        if threshold < 0 or len(s_val_encoded) < threshold:  # Either no threshold or value is small enough.
            return None

        if compression := _get_compression():
            suffix = f".{_get_compression_suffix(compression)}"
        else:
            suffix = ""
        p = get_path(suffix)
        # Reads refuse paths with a ".." segment, so fail here rather than store a value that cannot be read back.
        if ".." in p.parts:
            raise ValueError(
                f"Cannot store XCom value at {p}: the path has a '..' segment. "
                "Make sure the Dag, run, task and key IDs are not '..'."
            )
        p.parent.mkdir(parents=True, exist_ok=True)

        # fsspec's ``compression=`` wrapper doesn't close the file it wraps, so the underlying file is
        # closed here explicitly: otherwise the upload can be finalized later, or never if the process exits.
        with contextlib.ExitStack() as stack:
            f = stack.enter_context(p.open(mode="wb"))
            if compression:
                f = stack.enter_context(fsspec.compression.compr[compression](f, mode="w"))
            f.write(s_val_encoded)
        return p

    @staticmethod
    def deserialize_value(result) -> Any:
        """
        Deserializes the value from the database or object storage.

        Compression is inferred from the file extension.
        """
        base_xcom_deser_result = BaseXCom.deserialize_value(result)
        data = base_xcom_deser_result

        if not AIRFLOW_V_3_0_PLUS:
            with contextlib.suppress(TypeError, ValueError):
                # When XComObjectStorageBackend is used, xcom value will be serialized using json.dumps
                # likely, we need to deserialize it using json.loads
                data = json.loads(base_xcom_deser_result, cls=XComDecoder)
        try:
            path = XComObjectStorageBackend._get_full_path(base_xcom_deser_result)
        except (TypeError, ValueError):  # Likely value stored directly in the database.
            return data
        try:
            with path.open(mode="rb", compression="infer") as f:
                return json.load(f, cls=XComDecoder)
        except (FileNotFoundError, TypeError, ValueError):
            return data

    @classmethod
    def get_path(
        cls,
        *,
        key: str,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None = None,
    ) -> ObjectStoragePath | None:
        """
        Return where an XCom value is stored in object storage, without reading it.

        A value at least ``xcom_objectstorage_threshold`` bytes large is written to object storage and the
        database only keeps its path; this returns that path, so that a tool able to read the file itself
        (a query engine reading JSON from object storage, for example) does not need the value to be loaded
        into the task first.

        :param key: The key of the XCom.
        :param dag_id: The Dag id of the task instance that pushed it.
        :param task_id: The task id of the task instance that pushed it.
        :param run_id: The Dag run id of the task instance that pushed it.
        :param map_index: The map index of the task instance that pushed it; *None* (default) for a
            non-mapped task.
        :return: The path, or *None* when there is no such XCom or its value is stored in the database
            (smaller than ``xcom_objectstorage_threshold``). The path keeps the connection id of
            ``xcom_objectstorage_path`` (``s3://conn_id@bucket/...``), which Airflow needs to open it; a tool
            outside Airflow needs the URL without it, as the ``xcom_path`` macro renders it.
        :raises TypeError: if the configured XCom backend is not this one, so no value has a path.
        :raises ValueError: if the task is mapped, at least one of its values is in object storage and no
            ``map_index`` is given: each instance's value has its own path. Before Airflow 3.5 such a read
            finds no XCom, so it returns *None* instead.
        """
        if not AIRFLOW_V_3_0_PLUS:
            raise NotImplementedError("Looking up where an XCom value is stored requires Airflow 3")

        from airflow.sdk.execution_time.xcom import resolve_xcom_backend

        if not issubclass(backend := resolve_xcom_backend(), XComObjectStorageBackend):
            raise TypeError(
                f"The configured XCom backend {backend.__module__}.{backend.__qualname__} does not store values "
                f"in object storage; set [core] xcom_backend to "
                f"{XComObjectStorageBackend.__module__}.{XComObjectStorageBackend.__qualname__}"
            )
        # BaseXCom's own deserialization stops at the value as kept in the database: the path of a value
        # written to object storage, instead of the file's content.
        stored = BaseXCom.get_one(key=key, dag_id=dag_id, task_id=task_id, run_id=run_id, map_index=map_index)
        # Without a map index, Airflow 3.5+ reads a mapped task's XComs as a list of its instances' values.
        if map_index is None and isinstance(stored, list) and any(map(cls._find_path, stored)):
            raise ValueError(
                f"The XCom {key!r} from task {task_id!r} holds one value per mapped task instance, each with "
                "its own path; pass the map_index of the instance whose path you need"
            )
        return cls._find_path(stored)

    @staticmethod
    def _find_path(stored: Any) -> ObjectStoragePath | None:
        """Return the path a value kept in the database names, or *None* when it is the value itself."""
        if stored is None:  # No such XCom.
            return None
        try:
            return XComObjectStorageBackend._get_full_path(stored)
        except (TypeError, ValueError):  # Stored in the database.
            return None

    @staticmethod
    def purge(xcom: XComResult, session: Session | None = None) -> None:
        if not isinstance(xcom.value, str):
            return
        with contextlib.suppress(TypeError, ValueError):
            XComObjectStorageBackend._get_full_path(xcom.value).unlink(missing_ok=True)

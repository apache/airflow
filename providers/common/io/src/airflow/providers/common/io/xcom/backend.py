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

    @staticmethod
    def purge(xcom: XComResult, session: Session | None = None) -> None:
        if not isinstance(xcom.value, str):
            return
        with contextlib.suppress(TypeError, ValueError):
            XComObjectStorageBackend._get_full_path(xcom.value).unlink(missing_ok=True)

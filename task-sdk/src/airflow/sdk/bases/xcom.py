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
import bisect
import collections
import contextvars
import hashlib
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping, Sequence, Sized
from itertools import accumulate, islice
from typing import TYPE_CHECKING, Any, ClassVar, Protocol
from urllib.parse import quote
from uuid import UUID, uuid4

import attrs
import structlog

from airflow.sdk.bases.skipmixin import XCOM_SKIPMIXIN_KEY
from airflow.sdk.configuration import conf
from airflow.sdk.definitions._internal.expandinput import SharedReads, own_copy
from airflow.sdk.exceptions import XComNotFound
from airflow.sdk.execution_time.comms import (
    DeleteXCom,
    GetXCom,
    GetXComByKeys,
    GetXComSequenceSlice,
    SetXCom,
    XComResult,
    XComSequenceSliceResult,
)

if TYPE_CHECKING:
    from pydantic import JsonValue

    from airflow.sdk.types import TaskInstance

# Lightweight wrapper for XCom values
_XComValueWrapper = collections.namedtuple("_XComValueWrapper", "value")

log = structlog.get_logger(logger_name="task")

#: Default for ``[core] xcom_sequence_chunk_size``: values an :class:`XComIterable` fetches per
#: request when iterated or sliced, and the most it holds at a time while iterated.
XCOM_SEQUENCE_CHUNK_SIZE = 32
#: Most keys the Execution API answers in one request (``MAX_XCOM_KEYS_PER_REQUEST`` there).
MAX_XCOM_KEYS_PER_REQUEST = 1024


def configured_chunk_size() -> int:
    """Return ``[core] xcom_sequence_chunk_size``, within what one request can read."""
    configured = conf.getint("core", "xcom_sequence_chunk_size", fallback=XCOM_SEQUENCE_CHUNK_SIZE)
    return min(max(configured, 1), MAX_XCOM_KEYS_PER_REQUEST)


@attrs.frozen
class XComCoordinate:
    """
    The task instance an XCom is written for.

    This is the type passed to :meth:`BaseXCom.store_value`, used when implementing a custom XCom backend.

    ``dag_id``, ``run_id`` and ``task_id`` do not identify a task instance: every iteration of a task inside a
    loop has the same three, and so does every map index of a mapped task. ``ti_id`` does. It is set when the
    write is made by the task instance itself, or by its trigger while it is deferred, and ``None`` when one
    task instance writes another's XCom through coordinates, since only the server can tell which task
    instance those coordinates resolve to.

    ``region_id`` and ``region_index`` are the stored position of the task instance: ``region_index`` is its
    place within the region ``region_id``, which is the map index of a mapped task and the loop iteration of
    a task directly inside a loop. They are known only together with ``ti_id``, and are ``None`` otherwise and
    for a task instance outside any region.
    """

    dag_id: str
    run_id: str
    task_id: str
    ti_id: UUID | None = None
    region_id: UUID | None = None
    region_index: int | None = None

    def build_path(self, prefix: str, key: str, *, suffix: str = "", max_length: int = 1024) -> str:
        """
        Build ``<prefix>/<dag_id>/<run_id>/<task_id>/<instance>/<key><suffix>`` as the storage path for ``key``.

        ``<instance>`` is ``ti-<ti_id>`` when ``ti_id`` is set, so that a task instance rewriting a key reuses
        its path, and ``write-<uuid>`` otherwise, so that no two writes share a path. A backend that builds
        its paths here needs no case of its own for either.

        ``dag_id``, ``run_id`` and ``task_id`` are shortened, longest first, only when the path would exceed
        ``max_length`` bytes. The key is quoted, or replaced by its SHA-256 digest when it is too long to
        quote, and ``suffix`` follows it directly. The key is chosen by the Dag author and can look like a
        file extension, so pass a ``suffix`` that names the stored format if the backend reads the format
        back from the object name.

        :raises ValueError: if the path cannot be made to fit in ``max_length`` bytes
        """
        instance = f"ti-{self.ti_id}" if self.ti_id is not None else f"write-{uuid4()}"
        name = f"{_build_object_name(key)}{suffix}"
        readable = [self.dag_id, self.run_id, self.task_id]
        head = prefix.removesuffix("/")

        def join() -> str:
            return "/".join(part for part in (head, *readable, instance, name) if part)

        while len(join().encode()) > max_length:
            longest = max(range(len(readable)), key=lambda i: len(readable[i].encode()))
            encoded = readable[longest].encode()
            if len(encoded) <= _MIN_READABLE_BYTES:
                raise ValueError(
                    f"Cannot fit an XCom path for key {key!r} in {max_length} bytes under {prefix!r}"
                )
            readable[longest] = encoded[:-1].decode(errors="ignore")
        return join()


_MAX_QUOTED_KEY_LENGTH = 200
_MIN_READABLE_BYTES = 8


def _build_object_name(key: str) -> str:
    quoted = quote(key, safe="")
    # A name made only of dots would be the directory itself.
    if not quoted.strip("."):
        quoted = quoted.replace(".", "%2E")
    # Keys are up to 512 characters and quoting expands them, while file systems cap a name at 255 bytes.
    if len(quoted) <= _MAX_QUOTED_KEY_LENGTH:
        return quoted
    return hashlib.sha256(key.encode()).hexdigest()


class _OwnTaskInstance(Protocol):
    """The task instance a write can come from: a running task, or the task a trigger is deferred for."""

    id: UUID
    dag_id: str
    run_id: str
    task_id: str
    map_index: int | None
    region_id: UUID | None
    region_index: int | None


# Task instance of the trigger whose code is running, so its XCom writes and SDK requests act as that task
# instance; tasks serving several triggers must not inherit it.
_current_trigger_ti: contextvars.ContextVar[_OwnTaskInstance | None] = contextvars.ContextVar(
    "airflow_current_trigger_ti", default=None
)


class TIKeyProtocol(Protocol):
    dag_id: str
    task_id: str
    run_id: str
    map_index: int


class BaseXCom:
    """BaseXcom is an interface now to interact with XCom backends."""

    XCOM_RETURN_KEY = "return_value"

    @classmethod
    def set(
        cls,
        key: str,
        value: Any,
        *,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int = -1,
        dag_result: bool = False,
    ) -> None:
        """
        Store an XCom value.

        :param key: Key to store the XCom.
        :param value: XCom value to store.
        :param dag_id: Dag ID.
        :param task_id: Task ID.
        :param run_id: Dag run ID for the task.
        :param map_index: Optional map index to assign XCom for a mapped task.
            The default is ``-1`` (set for a non-mapped task).
        """
        coordinate = _find_own_coordinate(dag_id, run_id, task_id, map_index) or XComCoordinate(
            dag_id, run_id, task_id
        )
        msg = cls._build_set_message(
            coordinate, map_index, key, value, dag_result=dag_result, mapped_length=None
        )
        cls._send_set(msg)

    @classmethod
    async def aset(
        cls,
        key: str,
        value: Any,
        *,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int = -1,
        dag_result: bool = False,
    ) -> None:
        """
        Store an XCom value asynchronously.

        :param key: Key to store the XCom.
        :param value: XCom value to store.
        :param dag_id: Dag ID.
        :param task_id: Task ID.
        :param run_id: Dag run ID for the task.
        :param map_index: Optional map index to assign XCom for a mapped task.
            The default is ``-1`` (set for a non-mapped task).
        """
        coordinate = _find_own_coordinate(dag_id, run_id, task_id, map_index) or XComCoordinate(
            dag_id, run_id, task_id
        )
        msg = await cls._abuild_set_message(
            coordinate, map_index, key, value, dag_result=dag_result, mapped_length=None
        )
        await cls._asend_set(msg)

    @classmethod
    def _push(
        cls,
        ti: TaskInstance,
        key: str,
        value: Any,
        *,
        dag_result: bool = False,
        mapped_length: int | None = None,
    ) -> None:
        msg = cls._build_set_message(
            build_own_coordinate(ti),
            _public_map_index(ti),
            key,
            value,
            dag_result=dag_result,
            mapped_length=mapped_length,
        )
        cls._send_set(msg)

    @classmethod
    async def _apush(
        cls,
        ti: TaskInstance,
        key: str,
        value: Any,
        *,
        dag_result: bool = False,
        mapped_length: int | None = None,
    ) -> None:
        msg = await cls._abuild_set_message(
            build_own_coordinate(ti),
            _public_map_index(ti),
            key,
            value,
            dag_result=dag_result,
            mapped_length=mapped_length,
        )
        await cls._asend_set(msg)

    @classmethod
    def _store(cls, coordinate: XComCoordinate, map_index: int, key: str, value: Any) -> JsonValue:
        """Store ``value`` through the backend, returning what the XCom row holds."""
        if _is_preferred_over(cls, "store_value", "serialize_value"):
            return cls.store_value(coordinate, key, value)
        return cls.serialize_value(
            value=value,
            key=key,
            task_id=coordinate.task_id,
            dag_id=coordinate.dag_id,
            run_id=coordinate.run_id,
            map_index=map_index,
        )

    @classmethod
    def _build_set_message(
        cls,
        coordinate: XComCoordinate,
        map_index: int,
        key: str,
        value: Any,
        *,
        dag_result: bool,
        mapped_length: int | None,
    ) -> SetXCom:
        stored = cls._store(coordinate, map_index, key, value)
        return cls._make_set_message(
            coordinate, map_index, key, stored, dag_result=dag_result, mapped_length=mapped_length
        )

    @classmethod
    async def _abuild_set_message(
        cls,
        coordinate: XComCoordinate,
        map_index: int,
        key: str,
        value: Any,
        *,
        dag_result: bool,
        mapped_length: int | None,
    ) -> SetXCom:
        # The backend writes to external storage, and the event loop also serves the triggerer's other triggers.
        stored = await asyncio.to_thread(cls._store, coordinate, map_index, key, value)
        return cls._make_set_message(
            coordinate, map_index, key, stored, dag_result=dag_result, mapped_length=mapped_length
        )

    @staticmethod
    def _make_set_message(
        coordinate: XComCoordinate,
        map_index: int,
        key: str,
        stored: JsonValue,
        *,
        dag_result: bool,
        mapped_length: int | None,
    ) -> SetXCom:
        return SetXCom(
            key=key,
            value=stored,
            dag_id=coordinate.dag_id,
            task_id=coordinate.task_id,
            run_id=coordinate.run_id,
            map_index=map_index,
            dag_result=dag_result,
            mapped_length=mapped_length,
        )

    @classmethod
    def _send_set(cls, msg: SetXCom) -> None:
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        SUPERVISOR_COMMS.send(msg)

    @classmethod
    async def _asend_set(cls, msg: SetXCom) -> None:
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(msg)

    @classmethod
    def _set_xcom_in_db(
        cls,
        key: str,
        value: Any,
        *,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int = -1,
    ) -> None:
        """
        Store an XCom value directly in the metadata database.

        :param key: Key to store the XCom.
        :param value: XCom value to store.
        :param dag_id: Dag ID.
        :param task_id: Task ID.
        :param run_id: Dag run ID for the task.
        :param map_index: Optional map index to assign XCom for a mapped task.
            The default is ``-1`` (set for a non-mapped task).
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        SUPERVISOR_COMMS.send(
            SetXCom(
                key=key,
                value=value,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
            ),
        )

    @classmethod
    def get_value(
        cls,
        *,
        ti_key: TIKeyProtocol,
        key: str,
    ) -> Any:
        """
        Retrieve an XCom value for a task instance.

        This method returns "full" XCom values (i.e. uses ``deserialize_value``
        from the XCom backend).

        If there are no results, *None* is returned. If multiple XCom entries
        match the criteria, an arbitrary one is returned.

        :param ti_key: The TaskInstanceKey to look up the XCom for.
        :param key: A key for the XCom. Only XCom with this key will be returned.
        """
        return cls.get_one(
            key=key,
            task_id=ti_key.task_id,
            dag_id=ti_key.dag_id,
            run_id=ti_key.run_id,
            map_index=ti_key.map_index,
        )

    @classmethod
    async def aget_value(
        cls,
        *,
        ti_key: TIKeyProtocol,
        key: str,
    ) -> Any:
        """
        Retrieve an XCom value for a task instance asynchronously.

        This method returns "full" XCom values (i.e. uses ``deserialize_value``
        from the XCom backend).

        If there are no results, *None* is returned. If multiple XCom entries
        match the criteria, an arbitrary one is returned.

        :param ti_key: The TaskInstanceKey to look up the XCom for.
        :param key: A key for the XCom. Only XCom with this key will be returned.
        """
        return await cls.aget_one(
            key=key,
            task_id=ti_key.task_id,
            dag_id=ti_key.dag_id,
            run_id=ti_key.run_id,
            map_index=ti_key.map_index,
        )

    @classmethod
    def _get_xcom_db_ref(
        cls,
        *,
        key: str,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None = None,
    ) -> XComResult:
        """
        Retrieve an XCom value, optionally meeting certain criteria.

        This method returns "full" XCom values (i.e. uses ``deserialize_value``
        from the XCom backend).

        If there are no results, *None* is returned. If multiple XCom entries
        match the criteria, an arbitrary one is returned.

        .. seealso:: ``get_value()`` is a convenience function if you already
            have a structured TaskInstance or TaskInstanceKey object available.

        :param run_id: Dag run ID for the task.
        :param dag_id: Dag ID to pull the XCom from.
        :param task_id: Task ID to pull the XCom from.
        :param map_index: Map index of the task instance to pull the XCom from.
            *None* (default) pulls the XCom of a non-mapped task, which has
            map index ``-1``.
        :param key: A key for the XCom. Only XCom with this key will be returned.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = SUPERVISOR_COMMS.send(
            GetXCom(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                # Sent explicitly: an omitted map index would read every instance of a mapped task.
                map_index=-1 if map_index is None else map_index,
            ),
        )

        if not isinstance(msg, XComResult):
            raise TypeError(f"Expected XComResult, received: {type(msg)} {msg}")

        return msg

    @classmethod
    def get_by_keys(
        cls,
        *,
        keys: list[str],
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None = None,
        _previous_iteration: bool = False,
        _region_id: UUID | None = None,
        _region_index: int | None = None,
    ) -> list[Any]:
        """
        Retrieve several XCom values of one task instance by key, in one round trip.

        The values come back in the order of ``keys``, ``None`` for a key that has no XCom. This is
        what :class:`XComIterable` iterates and slices with, since its values live under distinct
        keys (``return_value_<index>``) of the same task instance.

        :param keys: The XCom keys to read.
        :param dag_id: Dag ID to pull the XComs from.
        :param task_id: Task ID to pull the XComs from.
        :param run_id: Dag run ID for the task.
        :param map_index: Map index of the task instance. *None* (default) reads the XComs of a
            non-mapped task, which has map index ``-1``.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = SUPERVISOR_COMMS.send(
            cls._by_keys_request(
                keys, dag_id, task_id, run_id, map_index, _previous_iteration, _region_id, _region_index
            )
        )
        return cls._load_many(cls._values_by_keys(msg))

    @classmethod
    async def aget_by_keys(
        cls,
        *,
        keys: list[str],
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None = None,
        _previous_iteration: bool = False,
        _region_id: UUID | None = None,
        _region_index: int | None = None,
    ) -> list[Any]:
        """
        Retrieve several XCom values of one task instance by key asynchronously; see :meth:`get_by_keys`.

        The values are loaded in a worker thread, as :meth:`aget_one` loads its one: an XCom
        backend may read each of them from where it stored it.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = await SUPERVISOR_COMMS.asend(
            cls._by_keys_request(
                keys, dag_id, task_id, run_id, map_index, _previous_iteration, _region_id, _region_index
            )
        )
        return await asyncio.to_thread(cls._load_many, cls._values_by_keys(msg))

    @staticmethod
    def _by_keys_request(
        keys: list[str],
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None,
        previous_iteration: bool,
        region_id: UUID | None,
        region_index: int | None,
    ) -> GetXComByKeys:
        return GetXComByKeys(
            previous_iteration=previous_iteration,
            keys=keys,
            dag_id=dag_id,
            task_id=task_id,
            run_id=run_id,
            map_index=-1 if map_index is None else map_index,
            region_id=region_id,
            region_index=region_index,
        )

    @staticmethod
    def _values_by_keys(msg: Any) -> list[JsonValue]:
        if not isinstance(msg, XComSequenceSliceResult):
            raise TypeError(f"Expected XComSequenceSliceResult, received: {type(msg)} {msg}")
        return msg.root

    @classmethod
    def get_one(
        cls,
        *,
        key: str,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None = None,
        include_prior_dates: bool = False,
        _previous_iteration: bool = False,
        _region_id: UUID | None = None,
        _region_index: int | None = None,
    ) -> Any | None:
        """
        Retrieve an XCom value, optionally meeting certain criteria.

        This method returns "full" XCom values (i.e. uses ``deserialize_value``
        from the XCom backend).

        If there are no results, *None* is returned. If multiple XCom entries
        match the criteria, an arbitrary one is returned.

        .. seealso:: ``get_value()`` is a convenience function if you already
            have a structured TaskInstance or TaskInstanceKey object available.

        :param run_id: Dag run ID for the task.
        :param dag_id: Dag ID to pull the XCom from.
        :param task_id: Task ID to pull the XCom from.
        :param map_index: Map index of the task instance to pull the XCom from.
            *None* (default) pulls the task's result: the XCom of a non-mapped
            task, or for a mapped task the XComs of all its instances as a
            list, the same values ``get_all`` returns. A mapped task with no
            values, or one read with *include_prior_dates*, reads *None*.
        :param key: A key for the XCom. Only XCom with this key will be returned.
        :param include_prior_dates: If *False* (default), only XCom from the
            specified Dag run is returned. If *True*, the latest matching XCom is
            returned regardless of the run it belongs to.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = SUPERVISOR_COMMS.send(
            GetXCom(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
                include_prior_dates=include_prior_dates,
                previous_iteration=_previous_iteration,
                region_id=_region_id,
                region_index=_region_index,
            ),
        )

        if (value := cls._load_result(msg)) is None:
            log.debug(
                "No XCom value found; defaulting to None.",
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
            )
        return value

    @classmethod
    async def aget_one(
        cls,
        *,
        key: str,
        dag_id: str,
        task_id: str,
        run_id: str,
        map_index: int | None = None,
        include_prior_dates: bool = False,
        _previous_iteration: bool = False,
        _region_id: UUID | None = None,
        _region_index: int | None = None,
    ) -> Any | None:
        """
        Retrieve an XCom value asynchronously, optionally meeting certain criteria.

        This method returns "full" XCom values (i.e. uses ``deserialize_value``
        from the XCom backend).

        If there are no results, *None* is returned. If multiple XCom entries
        match the criteria, an arbitrary one is returned.

        .. seealso:: ``aget_value()`` is a convenience function if you already
            have a structured TaskInstance or TaskInstanceKey object available.

        :param run_id: Dag run ID for the task.
        :param dag_id: Dag ID to pull the XCom from.
        :param task_id: Task ID to pull the XCom from.
        :param map_index: Map index of the task instance to pull the XCom from.
            *None* (default) pulls the task's result: the XCom of a non-mapped
            task, or for a mapped task the XComs of all its instances as a
            list, the same values ``get_all`` returns. A mapped task with no
            values, or one read with *include_prior_dates*, reads *None*.
        :param key: A key for the XCom. Only XCom with this key will be returned.
        :param include_prior_dates: If *False* (default), only XCom from the
            specified Dag run is returned. If *True*, the latest matching XCom is
            returned regardless of the run it belongs to.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = await SUPERVISOR_COMMS.asend(
            GetXCom(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
                include_prior_dates=include_prior_dates,
                previous_iteration=_previous_iteration,
                region_id=_region_id,
                region_index=_region_index,
            ),
        )

        if (value := await asyncio.to_thread(cls._load_result, msg)) is None:
            log.debug(
                "No XCom value found; defaulting to None.",
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
            )
        return value

    @classmethod
    def get_all(
        cls,
        *,
        key: str,
        dag_id: str,
        task_id: str,
        run_id: str,
        include_prior_dates: bool = False,
    ) -> Any:
        """
        Retrieve all XCom values for a task, typically from all map indexes.

        XComSequenceSliceResult can never have *None* in it, it returns an empty list
        if no values were found.

        This is particularly useful for getting all XCom values from all map
        indexes of a mapped task at once.

        :param key: A key for the XCom. Only XComs with this key will be returned.
        :param run_id: Dag run ID for the task.
        :param dag_id: Dag ID to pull XComs from.
        :param task_id: Task ID to pull XComs from.
        :param include_prior_dates: If *False* (default), only XComs from the
            specified Dag run are returned. If *True*, the latest matching XComs are
            returned regardless of the run they belong to.
        :return: List of all XCom values if found.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = SUPERVISOR_COMMS.send(
            msg=GetXComSequenceSlice(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                start=None,
                stop=None,
                step=None,
                include_prior_dates=include_prior_dates,
            ),
        )

        if not isinstance(msg, XComSequenceSliceResult):
            raise TypeError(f"Expected XComSequenceSliceResult, received: {type(msg)} {msg}")

        return cls._load_result(msg)

    @classmethod
    async def aget_all(
        cls,
        *,
        key: str,
        dag_id: str,
        task_id: str,
        run_id: str,
        include_prior_dates: bool = False,
    ) -> Any:
        """
        Retrieve all XCom values for a task asynchronously, typically from all map indexes.

        XComSequenceSliceResult can never have *None* in it, it returns an empty list
        if no values were found.

        This is particularly useful for getting all XCom values from all map
        indexes of a mapped task at once.

        :param key: A key for the XCom. Only XComs with this key will be returned.
        :param run_id: Dag run ID for the task.
        :param dag_id: Dag ID to pull XComs from.
        :param task_id: Task ID to pull XComs from.
        :param include_prior_dates: If *False* (default), only XComs from the
            specified Dag run are returned. If *True*, the latest matching XComs are
            returned regardless of the run they belong to.
        :return: List of all XCom values if found.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg = await SUPERVISOR_COMMS.asend(
            msg=GetXComSequenceSlice(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                start=None,
                stop=None,
                step=None,
                include_prior_dates=include_prior_dates,
            ),
        )

        if not isinstance(msg, XComSequenceSliceResult):
            raise TypeError(f"Expected XComSequenceSliceResult, received: {type(msg)} {msg}")

        return await asyncio.to_thread(cls._load_result, msg)

    @classmethod
    def store_value(cls, coordinate: XComCoordinate, key: str, value: Any) -> JsonValue:
        """
        Store an XCom value for ``coordinate`` and return what its XCom row in the metadata database holds.

        Override this to keep values outside the metadata database, in any format. The return value must be
        JSON-serializable and must locate what was stored, since :meth:`load_value` and :meth:`purge` only
        receive the row. Every iteration of a task inside a loop is a separate task instance with the same
        ``dag_id``, ``run_id``, ``task_id``, ``map_index`` and ``key``, so the storage location must tell
        task instances apart.

        :meth:`XComCoordinate.build_path` builds such a location. When a task instance, or its trigger,
        writes its own XCom, ``coordinate.ti_id`` is that task instance's id, and a location unique per
        ``(coordinate.ti_id, key)`` is enough. When one task writes another's XCom, ``coordinate.ti_id`` is
        ``None``, because only the server knows which task instance the coordinates resolve to, so the
        location must be unique to each write. A backend that does not use ``build_path`` has to handle both
        cases itself, or call ``super()``.

        The default stores the value in the metadata database, so an override can call ``super()`` for the
        values it does not keep elsewhere.
        """
        return BaseXCom.serialize_value(value)

    @classmethod
    def load_value(cls, stored: JsonValue) -> Any:
        """
        Return the value for an XCom row, loading it from storage if :meth:`store_value` put it there.

        Rows can also hold values the backend did not store, such as those written through the REST API or
        under an earlier backend, so pass those to ``super()``. The default delegates to
        :meth:`deserialize_value`.
        """
        return cls.deserialize_value(_XComValueWrapper(stored))

    @classmethod
    def _load_result(cls, result: Any) -> Any:
        """Load an XCom read's result, one stored value or a mapped task's values; *None* if empty."""
        match result:
            case XComResult(value=None) | XComSequenceSliceResult(root=[]):
                return None
            case XComResult():
                return cls._load(result)
            case XComSequenceSliceResult(root=values):
                return cls._load_many(values)
        raise TypeError(f"Expected XComResult or XComSequenceSliceResult, received: {type(result)} {result}")

    @classmethod
    def _load_many(cls, values: list[JsonValue]) -> list[Any]:
        return [cls._load(_XComValueWrapper(value)) for value in values]

    @classmethod
    def _load(cls, result: Any) -> Any:
        # Legacy backends keep receiving the result object deserialize_value has always been given.
        if _is_preferred_over(cls, "load_value", "deserialize_value"):
            return cls.load_value(result.value)
        return cls.deserialize_value(result)

    @staticmethod
    def serialize_value(
        value: Any,
        *,
        key: str | None = None,
        task_id: str | None = None,
        dag_id: str | None = None,
        run_id: str | None = None,
        map_index: int | None = None,
    ) -> str:
        """Serialize XCom value to JSON str."""
        from airflow.sdk.serde import serialize

        # return back the value for BaseXCom, custom backends will implement this
        return serialize(value)  # type: ignore[return-value]

    @staticmethod
    def deserialize_value(result) -> Any:
        """Deserialize XCom value from str objects."""
        from airflow.sdk.serde import deserialize

        return deserialize(result.value)

    @classmethod
    def purge(cls, xcom: XComResult, *args) -> None:
        """Purge an XCom entry from underlying storage implementations."""
        pass

    @classmethod
    def delete(
        cls,
        key: str,
        task_id: str,
        dag_id: str,
        run_id: str,
        map_index: int | None = None,
    ) -> None:
        """Delete an Xcom entry, for custom xcom backends, it gets the path associated with the data on the backend and purges it."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        xcom_result = cls._get_xcom_db_ref(
            key=key,
            dag_id=dag_id,
            task_id=task_id,
            run_id=run_id,
            map_index=map_index,
        )
        SUPERVISOR_COMMS.send(
            DeleteXCom(
                key=key,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                map_index=map_index,
            ),
        )
        cls.purge(xcom_result)


class IndexRanges:
    """
    A set of input indices, held as sorted, disjoint ``[start, stop)`` ranges.

    An iterated task's result names the indices it skipped and those that returned ``None``. Listed
    one by one they grow with the input, and a run of 100,000 iterations that return nothing would
    store 100,000 numbers in the result every reader loads. Indices that follow each other share one
    range, so the usual cases (none of them, all of them, a few gaps) cost a pair or two.

    Immutable: build it from the indices with :meth:`of`, or from what :meth:`serialize` stored with
    :meth:`from_pairs`.
    """

    __slots__ = ("_count", "_starts", "_stops")

    def __init__(self, starts: Sequence[int] = (), stops: Sequence[int] = ()) -> None:
        self._starts = list(starts)
        self._stops = list(stops)
        self._count = sum(stop - start for start, stop in zip(self._starts, self._stops, strict=True))

    @classmethod
    def of(cls, indices: Iterable[int] | IndexRanges) -> IndexRanges:
        """Return the ranges that hold ``indices``, in any order and with repeats; ranges as they are."""
        if isinstance(indices, IndexRanges):
            return indices
        starts: list[int] = []
        stops: list[int] = []
        for index in sorted(set(indices)):
            if stops and stops[-1] == index:
                stops[-1] = index + 1
            else:
                starts.append(index)
                stops.append(index + 1)
        return cls(starts, stops)

    @classmethod
    def from_pairs(cls, pairs: Iterable[Sequence[int]]) -> IndexRanges:
        """Restore the ranges from the ``[start, stop]`` pairs :meth:`serialize` returned."""
        starts: list[int] = []
        stops: list[int] = []
        for start, stop in pairs:
            starts.append(start)
            stops.append(stop)
        return cls(starts, stops)

    def serialize(self) -> list[list[int]]:
        return [[start, stop] for start, stop in zip(self._starts, self._stops, strict=True)]

    def __contains__(self, index: int) -> bool:
        position = bisect.bisect_right(self._starts, index) - 1
        return position >= 0 and index < self._stops[position]

    def __len__(self) -> int:
        return self._count

    def __iter__(self) -> Iterator[int]:
        for start, stop in zip(self._starts, self._stops, strict=True):
            yield from range(start, stop)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, IndexRanges):
            return NotImplemented
        return (self._starts, self._stops) == (other._starts, other._stops)

    def __hash__(self) -> int:
        return hash((tuple(self._starts), tuple(self._stops)))

    def __repr__(self) -> str:
        return f"{type(self).__name__}.from_pairs({self.serialize()!r})"

    def index_of(self, position: int) -> int:
        """
        Return the input index at ``position`` among the indices these ranges leave out.

        Each range that starts at or before the index found so far moves it past its end.
        """
        index = position
        for start, stop in zip(self._starts, self._stops, strict=True):
            if start > index:
                break
            index += stop - start
        return index


def _flatten(item: Any) -> Iterator[Any]:
    """
    Yield the items of a page: the elements of a list, anything else as the one item it is.

    One level, never deeper: what a page holds is the task's data, and a row ``["a", 1, None]``
    is an item there, which is what an insert's ``rows`` takes. Expanding as deep as the lists go
    would hand that insert the cells of every row as its rows.

    A mapping is an item, not a container: a dict is iterable over its keys, so without this
    rule a row ``{"id": ..., "value": ...}`` would come out as its key strings. Strings and
    bytes are items for the same reason.
    """
    if isinstance(item, Iterable) and not isinstance(item, (str, bytes, Mapping)):
        yield from item
    else:
        yield item


def flattened_count(value: Any) -> int:
    """How many items ``value`` adds to a :class:`FlattenedXComIterable`; counted when it is pushed."""
    return sum(1 for _ in _flatten(value))


class FlattenedItems(Sequence):
    """
    A flattened sequence read one level further: the elements of each of its items.

    This is what a second ``.flatten()`` gives, and a third over that: every call expands exactly
    one level, by the rule of the first (:func:`_flatten`), so the Dag author states the depth.
    Rows ``["a", 1]``, ``["b", 2]`` come out as ``"a", 1, "b", 2``.

    Iterating reads the items in order and holds one of them at a time. The producer tallied the
    count of the first level only, so ``len()`` and indexing read every item once to learn where
    each one's elements start, and keep those positions, not the items.

    ``items`` is a flattened view (:class:`FlattenedXComIterable`, the chunks of a spread task
    read as one sequence, or this class): a sequence that also has the ``aget()`` the indexed
    tasks of an iterated task read through.
    """

    def __init__(self, items: Sequence[Any]) -> None:
        self._items = items
        #: Position of each item's first element, and after the last one the length; None until read.
        self._starts: list[int] | None = None
        #: One indexed task reads the positions; the others that ask meanwhile wait for them.
        self._locating = asyncio.Lock()

    def __iter__(self) -> Iterator[Any]:
        for item in self._items:
            yield from _flatten(item)

    def __len__(self) -> int:
        return self._located()[-1]

    def __getitem__(self, key: int | slice) -> Any | Sequence[Any]:
        if isinstance(key, slice):
            return [self[index] for index in range(*key.indices(len(self)))]
        item, index = self._item_of(self._located(), key)
        return self._element(self._items[item], index)

    async def alen(self) -> int:
        """Async twin of ``len(self)``: counted in a worker thread, since the count reads the items."""
        return (await self._alocated())[-1]

    async def aget(self, index: int) -> Any:
        """
        Async twin of ``self[index]``, for the indexed tasks of an iterated task reading at once.

        The item is read through the ``aget()`` of the sequence underneath, which shares a page
        read between the indexed tasks that ask for it at the same time.
        """
        item, index = self._item_of(await self._alocated(), index)
        return self._element(await self._items.aget(item), index)  # type: ignore[attr-defined]

    def flatten(self) -> FlattenedItems:
        """Return these elements read one level further still."""
        return FlattenedItems(self)

    def _located(self) -> list[int]:
        if self._starts is None:
            self._starts = list(accumulate(map(flattened_count, self._items), initial=0))
        return self._starts

    async def _alocated(self) -> list[int]:
        if self._starts is None:
            async with self._locating:
                # Read in a worker thread, once: whoever waited for the lock finds the positions.
                await asyncio.to_thread(self._located)
        return self._located()

    @staticmethod
    def _item_of(starts: list[int], index: int) -> tuple[int, int]:
        """Return the item that holds position ``index`` and the element's position in that item."""
        position = range(starts[-1])[index]
        item = bisect.bisect_right(starts, position) - 1
        return item, position - starts[item]

    @staticmethod
    def _element(item: Any, index: int) -> Any:
        return next(islice(_flatten(item), index, None))

    def __repr__(self) -> str:
        return f"{self._items!r}.flatten()"


class FlattenedChunks(Sequence):
    """
    The chunks of a spread task read as one sequence of their items, one chunk at a time.

    A spread task (``.spread(across=...).iterate(...)``) pushes one chunk of results per task
    instance, so pulling its result gives a sequence of chunks. The levels expanded here are the
    ones the tasks made, never the data's own: the chunks, and in a chunk each result. So the
    items are the same however the producing task was spread (results ``[a, b]`` and ``[c]`` come
    out as ``a, b, c`` from one task instance and from four), and an item that is a list, a row
    for an insert, stays whole.

    Iterating reads a chunk when it is reached and keeps nothing of the chunks before it, so the
    consuming task holds one chunk's items at most, not every item of every chunk.

    ``len()`` asks each chunk for its length and remembers the total: a chunk that knows its
    flattened length (the ``XComIterable`` of a spread task instance) has none of its items read.
    Every iteration reads the chunks again, so a task that goes over a small result more than once
    copies it first (``list(...)``).

    Indexing, which is how an iterated task downstream reads its items, keeps each chunk's
    flattened view once it has asked for them (``_locate``): a view remembers where the pages it
    has read start, so reading the items in order reads every page once instead of walking to
    each item from the chunk's first page. The indexed tasks read at the same time, so they go
    through ``aget()``, which leaves the page reads to the view's own ``aget()``.
    """

    def __init__(self, chunks: Iterable[Any]) -> None:
        self._chunks = chunks
        self._length: int | None = None
        self._views: list[Sequence[Any]] | None = None
        #: Flattened position of each view's first item, and after the last one the length.
        self._starts: list[int] = [0]
        #: One indexed task lists the chunks; the others that ask meanwhile wait for its views.
        self._locating = asyncio.Lock()

    @staticmethod
    def _items(chunk: Any) -> Iterable[Any]:
        """
        Return the items a chunk adds to the flattened sequence.

        A chunk that flattens itself (the ``XComIterable`` of an iterated task instance) is asked
        to: it gives the items of each of its results and knows how many there are without reading
        them. Any other chunk is one result and adds its elements, by the same one-level rule
        (:func:`_flatten`). A task instance that returned nothing adds nothing.
        """
        if chunk is None:
            return ()
        if callable(getattr(chunk, "flatten", None)):
            return chunk.flatten()
        return _flatten(chunk)

    def __iter__(self) -> Iterator[Any]:
        for chunk in self._chunks:
            yield from self._items(chunk)

    def __len__(self) -> int:
        if self._length is None:
            self._length = sum(
                len(items) if isinstance(items, Sized) else sum(1 for _ in items)
                for items in map(self._items, self._chunks)
            )
        return self._length

    def __getitem__(self, key: int | slice) -> Any:
        if isinstance(key, slice):
            start, stop, step = key.indices(len(self))
            if step > 0:
                return list(islice(self, start, stop, step))
            return list(self)[key]
        view, index = self._located(key)
        return view[index]

    async def alen(self) -> int:
        """Async twin of ``len(self)``: counted in a worker thread, since a count may read chunks."""
        return await asyncio.to_thread(len, self)

    async def aget(self, index: int) -> Any:
        """
        Async twin of ``self[index]``, for the indexed tasks of an iterated task reading at once.

        The chunks are listed in a worker thread (listing them may call the supervisor), once:
        every read after that finds its view on the loop, where a thread per item cost more than
        the read itself. The item is then read through its view's own ``aget()`` when it has one,
        which shares a page read between the indexed tasks that ask for it at the same time.
        """
        if self._views is None:
            async with self._locating:
                await asyncio.to_thread(self._locate)
        view, index = self._located(index)
        if hasattr(view, "aget"):
            return await view.aget(index)
        return view[index]

    def flatten(self) -> FlattenedItems:
        """Return the items read one level further: the elements of each (see :class:`FlattenedItems`)."""
        return FlattenedItems(self)

    def _located(self, index: int) -> tuple[Sequence[Any], int]:
        """Return the flattened view that holds position ``index`` and the item's position in that view."""
        views = self._locate()
        position = range(self._starts[-1])[index]
        view = bisect.bisect_right(self._starts, position) - 1
        return views[view], position - self._starts[view]

    def _locate(self) -> list[Sequence[Any]]:
        """Keep the flattened view of every chunk and where each starts, listing the chunks once."""
        if self._views is None:
            views = [
                items if isinstance(items, Sequence) else list(items)
                for items in map(self._items, self._chunks)
            ]
            self._starts = list(accumulate(map(len, views), initial=0))
            self._views, self._length = views, self._starts[-1]
        return self._views

    def __repr__(self) -> str:
        return f"FlattenedChunks({self._chunks!r})"


class XComIterable(Sequence):
    """
    An iterable that lazily fetches XCom values one by one instead of loading all at once.

    This is a read-only :class:`collections.abc.Sequence` over the ``return_value_<index>`` XComs an
    iterated task pushed, one per index: the values are written by the producing task's runner as
    each indexed task finishes (see ``IndexedTaskLifecycle._push_result``), and the iterable only ever reads
    them. Nothing on this class mutates the underlying XComs.

    Indexing follows the usual sequence rules, negative indices included: ``result[-1]`` is the last
    value. Iterations that were skipped pushed nothing and are left out, as the XComs of skipped
    mapped task instances are: ``length`` counts every input item, ``skipped`` holds the indices
    that were skipped, and positions in the sequence run over the others only. An iteration that
    returned ``None`` pushed nothing either but keeps its position: ``returned_none`` holds those
    indices, and reading one gives ``None`` without a fetch, where ``.expand()`` would not count
    such a mapped task instance at all. Any other position whose value is not found raises
    :class:`~airflow.sdk.exceptions.XComNotFound`: its iteration succeeded and pushed a value, so a
    missing one was lost, and reading it as ``None`` would hand the reader wrong data.

    A single index is one XCom read. Iterating or slicing fetches the values wanted a chunk at a
    time, ``[core] xcom_sequence_chunk_size`` of them per ``GetXComByKeys`` request, since the values
    live under distinct keys that the slice endpoint for a mapped task's XComs cannot address.
    Iterating holds one chunk: the next one is fetched when the reader reaches it. The async reads
    (:meth:`aget`, ``async for``) fetch the chunk a position is in, once for the readers that ask
    for it at the same time, and keep the last :attr:`MAX_CHUNK_READS` of them.

    Inside a loop, the iterable records the region and pass of the task instance that pushed it
    (``region_id``, ``region_index``), and its element reads name them: a reader outside the loop,
    one in a later pass (``loop.previous``) and one in the same pass all read the items of the pass
    that produced them. Outside any loop both are None and the reads carry no scope.

    ``try_number`` is the attempt of the task instance that pushed the items. Clearing it starts
    another attempt, which pushes other items under the same keys: the handle with its try number
    tells them apart without reading an item, which the input fingerprint of a task taking this
    iterable as a partial kwarg relies on. None for an iterable that does not record it.

    ``skipped`` and ``returned_none`` are taken as indices and kept as :class:`IndexRanges`, so the
    stored handle stays small however many iterations skipped or returned ``None``.

    ``flattened_length`` is the item count of :meth:`flatten`, tallied by the producer as it pushes
    each value (see :func:`flattened_count`) so the flattened view knows its length without reading
    a page; ``None`` when the producer did not tally it.
    """

    #: Version of the serialized form, stored with it. Raised when a field changes what the stored
    #: value means, so that a worker of an older release refuses it instead of misreading it.
    __version__: ClassVar[int] = 1

    _SERIALIZED_FIELDS: ClassVar[tuple[str, ...]] = (
        "task_id",
        "dag_id",
        "run_id",
        "map_index",
        "length",
        "flattened_length",
        "skipped",
        "returned_none",
        "region_id",
        "region_index",
        "try_number",
    )
    #: The fields stored as the ``[start, stop]`` pairs of :class:`IndexRanges`.
    _RANGE_FIELDS: ClassVar[tuple[str, ...]] = ("skipped", "returned_none")

    #: Chunk reads the async readers keep: the chunk they use now and the one they move on to,
    #: since their positions straddle a chunk boundary part of the time.
    MAX_CHUNK_READS: ClassVar[int] = 2

    def __init__(
        self,
        task_id: str,
        dag_id: str,
        run_id: str,
        *,
        map_index: int | None = None,
        length: int | None = None,
        skipped: Iterable[int] | IndexRanges = (),
        region_id: UUID | str | None = None,
        region_index: int | None = None,
        returned_none: Iterable[int] | IndexRanges = (),
        try_number: int | None = None,
        flattened_length: int | None = None,
    ):
        self.task_id = task_id
        self.dag_id = dag_id
        self.run_id = run_id
        self.map_index = map_index
        self.length = length or 0
        self.skipped = IndexRanges.of(skipped)
        self.returned_none = IndexRanges.of(returned_none)
        # A serialized iterable carries the region id as a string.
        self.region_id = UUID(str(region_id)) if region_id is not None else None
        self.region_index = region_index
        self.try_number = try_number
        self.flattened_length = flattened_length
        #: The chunk reads the async readers share, by the position a chunk starts at; made by the
        #: first of them, with the chunk size configured then.
        self._chunk_reads: SharedReads[dict[int, Any]] | None = None
        self._chunk_size = XCOM_SEQUENCE_CHUNK_SIZE

    def __getstate__(self) -> dict[str, Any]:
        # A copy is another reader of the same items: it starts its own reads, as reads in flight
        # belong to an event loop and cannot be copied.
        return {**vars(self), "_chunk_reads": None}

    @property
    def _positions(self) -> range:
        """The positions stored: XComIterable's own length, as a FlattenedXComIterable's len() counts items."""
        return range(XComIterable.__len__(self))

    def _index_of(self, position: int) -> int:
        """Map ``position`` in the sequence to its input index, stepping over the skipped indices."""
        # range() maps a negative position from the end and raises IndexError past either end.
        return self.skipped.index_of(self._positions[position])

    def is_produced_by(self, ti: Any) -> bool:
        """
        Whether ``ti`` is the task instance whose indexed tasks pushed the items this iterable reads.

        The iterable is a reference: stored, it holds where the items are, not the items. That is
        right for its producer, whose own XComs they are. Any other task that pushes it (a task
        that returns the result it was given) must store the values instead, as it would after a
        mapped task: the runner deletes the producer's XComs before its next attempt, and the
        reference would read nothing, or the items of another attempt. That is done for a result
        pushed as it is; one nested in a dict, list or tuple is not looked for, as that would mean
        walking every value any task pushes.
        """
        return (self.task_id, self.dag_id, self.run_id, self.map_index) == (
            ti.task_id,
            ti.dag_id,
            ti.run_id,
            ti.map_index,
        )

    def __iter__(self) -> Iterator[Any]:
        """Fetch the values a chunk at a time, each chunk when the reader reaches it."""
        for chunk in self._chunked(range(len(self))):
            yield from self._get_by_keys(chunk)

    def __len__(self) -> int:
        return self.length - len(self.skipped)

    async def alen(self) -> int:
        """Async twin of ``len(self)``, for a length that may take a read (see :class:`FlattenedXComIterable`)."""
        return len(self)

    def __getitem__(self, key: int | slice) -> Any | Sequence[Any]:
        """Allow direct indexing so this works like a sequence."""
        # Imported here: execution_time.xcom imports BaseXCom from this module.
        from airflow.sdk.execution_time.xcom import XCom

        if isinstance(key, slice):
            positions = range(*key.indices(len(self)))
            return [value for chunk in self._chunked(positions) for value in self._get_by_keys(chunk)]

        index = self._index_of(key)
        if index in self.returned_none:
            return None
        query = self._item_query(index)
        if (value := XCom.get_one(**query)) is None:
            raise self._not_found(query)
        return value

    @staticmethod
    def _chunked(positions: range) -> Iterator[range]:
        """Split ``positions`` into the runs one request reads."""
        size = configured_chunk_size()
        for start in range(0, len(positions), size):
            yield positions[start : start + size]

    def _get_by_keys(self, positions: range) -> list[Any]:
        """
        Read the values at ``positions`` with one ``XCom.get_by_keys`` call; no call when none is to be read.

        As for a single index, a position whose iteration returned ``None`` is not read, and any other
        value that is not found raises :class:`~airflow.sdk.exceptions.XComNotFound`.
        """
        from airflow.sdk.execution_time.xcom import XCom

        indices = [self._index_of(position) for position in positions]
        pushed = self._pushed(indices)
        values = (
            dict(zip(pushed, XCom.get_by_keys(**self._keys_query(pushed)), strict=True)) if pushed else {}
        )
        for index in pushed:
            if values[index] is None:
                raise self._not_found(self._item_query(index))
        return [values.get(index) for index in indices]

    def _pushed(self, indices: Iterable[int]) -> list[int]:
        """Return the input ``indices`` whose iterations pushed a value, which are the ones to read."""
        return [index for index in indices if index not in self.returned_none]

    def _keys_query(self, indices: list[int]) -> dict[str, Any]:
        """
        Build the arguments of the XCom read for the items of the input ``indices``, in one request.

        The producer's region and pass are passed only when set, as :meth:`_item_query` does, so a
        read outside a loop calls the XCom backend's ``get_by_keys``/``aget_by_keys`` with the same
        arguments as before.
        """
        query: dict[str, Any] = {
            "keys": [f"{BaseXCom.XCOM_RETURN_KEY}_{index}" for index in indices],
            "dag_id": self.dag_id,
            "task_id": self.task_id,
            "run_id": self.run_id,
            "map_index": self.map_index,
        }
        if self.region_id is not None:
            query["_region_id"] = self.region_id
            query["_region_index"] = self.region_index
        return query

    async def aget(self, index: int) -> Any:
        """
        Async counterpart of ``self[index]``: fetch the chunk the value is in through ``XCom.aget_by_keys``.

        Use it, or ``async for``, from code running on an event loop that has other SDK calls in
        flight (an iterated task consuming this iterable as its input): a synchronous read there
        would block the loop, and every call in flight on it, for its round trip to the supervisor.

        Chunks start at multiples of the chunk size, so the readers of one chunk ask for the same
        read, and that read is shared (see :class:`~airflow.sdk.definitions._internal.expandinput.SharedReads`):
        the indexed tasks of an iterated task cost one request per chunk, not one each. A list,
        dict or set is handed as the reader's own copy, one level, as a read of its own would give
        it. A value that is missing raises for the reader of its position only.
        """
        position = self._positions[index]
        input_index = self.skipped.index_of(position)
        if input_index in self.returned_none:
            return None
        if self._chunk_reads is None:
            self._chunk_size = self._choose_chunk_size()
            self._chunk_reads = SharedReads(self._aread_chunk, self.MAX_CHUNK_READS)
        values = await self._chunk_reads.read(position - position % self._chunk_size)
        if (value := values[input_index]) is None:
            raise self._not_found(self._item_query(input_index))
        return own_copy(value)

    def _choose_chunk_size(self) -> int:
        """Return how many positions one request of the async reads fetches."""
        return configured_chunk_size()

    async def _aread_chunk(self, start: int) -> dict[int, Any]:
        """Read the pushed values of the chunk of positions that starts at ``start``, by input index."""
        from airflow.sdk.execution_time.xcom import XCom

        positions = self._positions[start : start + self._chunk_size]
        pushed = self._pushed(self.skipped.index_of(position) for position in positions)
        return dict(zip(pushed, await XCom.aget_by_keys(**self._keys_query(pushed)), strict=True))

    def _not_found(self, query: dict[str, Any]) -> XComNotFound:
        """
        Return the error for an item read with ``query`` that came back ``None``.

        Its iteration pushed a value, as it did not return ``None``; reading ``None`` back means the
        XCom is gone, not that the item is ``None``.
        """
        return XComNotFound(dag_id=self.dag_id, task_id=self.task_id, key=query["key"])

    def __aiter__(self) -> AsyncIterator[Any]:
        return _AsyncXComIterator(self)

    def _item_query(self, index: int) -> dict[str, Any]:
        """
        Build the arguments of the XCom read for the item of input ``index``.

        The producer's region and pass are passed only when set, so a read outside a loop calls the
        XCom backend's ``get_one``/``aget_one`` with the same arguments as before.
        """
        query: dict[str, Any] = {
            "key": f"{BaseXCom.XCOM_RETURN_KEY}_{index}",
            "dag_id": self.dag_id,
            "task_id": self.task_id,
            "run_id": self.run_id,
            "map_index": self.map_index,
        }
        if self.region_id is not None:
            query["_region_id"] = self.region_id
            query["_region_index"] = self.region_index
        return query

    def flatten(self) -> Sequence[Any]:
        """
        Return a FlattenedXComIterable: the items of every page, one level (see :func:`_flatten`).

        It reads the same pages, of the same loop pass when the producer ran inside a loop.
        """
        return FlattenedXComIterable(
            task_id=self.task_id,
            dag_id=self.dag_id,
            run_id=self.run_id,
            map_index=self.map_index,
            length=self.length,
            skipped=self.skipped,
            region_id=self.region_id,
            region_index=self.region_index,
            returned_none=self.returned_none,
            try_number=self.try_number,
            flattened_length=self.flattened_length,
        )

    def serialize(self) -> dict:
        """Ensure the object is JSON serializable."""
        data = {
            "task_id": self.task_id,
            "dag_id": self.dag_id,
            "run_id": self.run_id,
            "map_index": self.map_index,
            "length": self.length,
            "skipped": self.skipped.serialize(),
            "returned_none": self.returned_none.serialize(),
            "flattened_length": self.flattened_length,
        }
        if self.region_id is not None:
            data["region_id"] = str(self.region_id)
            data["region_index"] = self.region_index
        if self.try_number is not None:
            data["try_number"] = self.try_number
        return data

    @classmethod
    def deserialize(cls, data: dict, version: int):
        """
        Restore the iterable from what :meth:`serialize` stored.

        A value written by a newer version of this class is refused by name: it may read its items
        another way, and guessing gives wrong items. Within the versions known here, a field this
        class does not have is left out instead of failing the constructor.
        """
        if int(version) > cls.__version__:
            raise TypeError(
                f"serialized version of {cls.__qualname__} is newer than this worker's "
                f"({version} > {cls.__version__}): upgrade the worker that reads the result"
            )
        fields = {name: data[name] for name in cls._SERIALIZED_FIELDS if name in data}
        for name in cls._RANGE_FIELDS:
            if name in fields:
                fields[name] = IndexRanges.from_pairs(fields[name])
        return cls(**fields)


class FlattenedXComIterable(XComIterable):
    """
    An XComIterable read as the items of its pages: the elements of a page that is a list, one level.

    A list inside a page, a mapping, a string and bytes are items (see :func:`_flatten`).

    ``__len__``/``__getitem__`` speak in flattened positions, not the pages ``XComIterable`` stores.
    The length is the ``flattened_length`` the producer tallied while pushing; an iterable pushed
    without one is counted by reading its pages once. Sync reads hold the last page fetched,
    flattened, and nothing more, so a sequential read (iteration, a slice) fetches every page
    exactly once, and a jump backwards restarts from the first page.

    The async reads of an iterated task (:meth:`aget`) run concurrently, one per indexed task in
    flight, so nothing they share changes across an ``await``: the position where each page read
    so far starts is recorded once (``_page_starts``), and the read of a page is shared between
    the indexed tasks that ask for it at the same time, the reads of the last ``MAX_PAGE_READS``
    pages held, in flight or done, the page the indexed tasks use now and the one they move on to
    (see :class:`~airflow.sdk.definitions._internal.expandinput.SharedReads`). The pages themselves
    come from :meth:`XComIterable.aget`, a chunk of pages per request. A page is a whole list, so
    the chunk is sized in items, not pages: as many pages as hold about
    ``[core] xcom_sequence_chunk_size`` items by the producer's tally, which is one page at a time
    for large pages, and one page at a time without a tally. A reader behind the recorded pages
    starts from them without a request.
    """

    #: Page reads held for the async reads: the page the indexed tasks use now and the one they
    #: move on to, since their positions straddle a page boundary part of the time.
    MAX_PAGE_READS: ClassVar[int] = 2

    def __init__(self, *args: Any, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self._page, self._offset = -1, 0
        self._items: list[Any] = []
        #: Flattened position where each page read so far starts; grows in page order.
        self._page_starts: list[int] = [0]
        #: The page reads the async readers share, by page; made by the first of them.
        self._page_reads: SharedReads[list[Any]] | None = None

    def __getstate__(self) -> dict[str, Any]:
        # As for the chunk reads: a copy starts its own page reads.
        return {**super().__getstate__(), "_page_reads": None}

    def __len__(self) -> int:
        if self.flattened_length is None:
            self.flattened_length = sum(
                flattened_count(XComIterable.__getitem__(self, page))
                for page in range(XComIterable.__len__(self))
            )
        return self.flattened_length

    def __iter__(self) -> Iterator[Any]:
        """
        Read the pages in order and yield the items of each, holding one page.

        Its own, not ``XComIterable``'s: that one goes over positions, which are pages there and
        items here, so however it reads them would hand this view pages for items.
        """
        for page in range(XComIterable.__len__(self)):
            yield from _flatten(XComIterable.__getitem__(self, page))

    async def alen(self) -> int:
        if self.flattened_length is None:
            # Counted one page at a time, like __len__, through the shared page reads, so the
            # count records where every page starts and holds no more than MAX_PAGE_READS pages.
            count = 0
            for page in range(XComIterable.__len__(self)):
                _, items = await self._page_items(page)
                count += len(items)
            self.flattened_length = count
        return self.flattened_length

    def _choose_chunk_size(self) -> int:
        """
        Return how many pages one request fetches: those that hold about a chunk of items.

        The configured chunk size counts items, as it does for an iterable that is not flattened,
        so pages of many items are fetched one at a time and small pages several per request. The
        average page is taken from the producer's tally; without one, a page at a time.
        """
        pages = len(self._positions)
        if not self.flattened_length:
            return 1
        size = configured_chunk_size()
        return min(size, max(1, size * pages // self.flattened_length))

    def _page_for(self, index: int) -> int | None:
        """Return the next page to fetch on the way to flattened position ``index``, or None if held."""
        if index < self._offset:
            self._page, self._offset, self._items = -1, 0, []
        if index < self._offset + len(self._items):
            return None
        return self._page + 1

    def _hold(self, page: int, value: Any) -> None:
        self._offset += len(self._items)
        self._page, self._items = page, list(_flatten(value))

    def __getitem__(self, key: int | slice) -> Any | Sequence[Any]:
        if isinstance(key, slice):
            return [self[index] for index in range(*key.indices(len(self)))]
        index = range(len(self))[key]
        while (page := self._page_for(index)) is not None:
            self._hold(page, XComIterable.__getitem__(self, page))
        return self._items[index - self._offset]

    async def aget(self, index: int) -> Any:
        """
        Async counterpart of ``self[index]``: page reads through :meth:`XComIterable.aget`, shared.

        Starts from the last recorded page that begins at or before ``index`` and walks the pages
        from there, so the indexed tasks reading at the same time share the pages they ask for.
        """
        index = range(await self.alen())[index]
        page = bisect.bisect_right(self._page_starts, index) - 1
        while True:
            start, items = await self._page_items(page)
            if index < start + len(items):
                return items[index - start]
            page += 1

    async def _page_items(self, page: int) -> tuple[int, list[Any]]:
        """Return the flattened items of ``page`` and the position of its first one, recording the next page's."""
        start = self._page_starts[page]
        if self._page_reads is None:
            self._page_reads = SharedReads(self._read_page, self.MAX_PAGE_READS)
        items = await self._page_reads.read(page)
        if len(self._page_starts) == page + 1:
            self._page_starts.append(start + len(items))
        return start, items

    async def _read_page(self, page: int) -> list[Any]:
        """Flatten ``page`` once for the readers that share it; its fetch is shared by chunk underneath."""
        return list(_flatten(await XComIterable.aget(self, page)))

    def flatten(self) -> FlattenedItems:
        """Return the items read one level further: the elements of each (see :class:`FlattenedItems`)."""
        return FlattenedItems(self)


class _AsyncXComIterator:
    """Async iterator for XComIterable, one ``aget`` per position in order."""

    def __init__(self, iterable: XComIterable):
        self._iterable = iterable
        self._index = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._index >= await self._iterable.alen():
            raise StopAsyncIteration

        value = await self._iterable.aget(self._index)
        self._index += 1
        return value


def _is_preferred_over(xcom: type[BaseXCom], new_hook: str, old_hook: str) -> bool:
    # The override closest to the class wins, so a subclass that overrides only the old hook (e.g. of a
    # backend that implements store_value) keeps its override.
    mro = xcom.__mro__
    return next(i for i, k in enumerate(mro) if new_hook in vars(k)) <= next(
        i for i, k in enumerate(mro) if old_hook in vars(k)
    )


def is_legacy_xcom_backend(xcom: type[BaseXCom]) -> bool:
    """
    Whether the XCom backend stores task XComs through ``serialize_value`` rather than ``store_value``.

    Such a backend does not receive the task instance id, so it cannot keep values of different task
    instances with the same ``dag_id``, ``run_id``, ``task_id``, ``map_index`` and ``key`` apart.
    """
    return not _is_preferred_over(xcom, "store_value", "serialize_value")


def build_loop_error(xcom: type[BaseXCom], subject: str) -> TypeError:
    """Return the error for ``subject``, a Dag or task that uses a loop, when ``xcom`` cannot tell iterations apart."""
    return TypeError(
        f"{subject} uses a loop, but XCom backend {xcom.__module__}.{xcom.__qualname__} stores values through "
        "serialize_value rather than store_value, so every iteration of a task could store its XCom in the "
        "same place. Implement store_value and include ti.id in the storage location; for "
        "XComObjectStorageBackend, upgrade apache-airflow-providers-common-io."
    )


def _public_map_index(ti: _OwnTaskInstance) -> int:
    return ti.map_index if ti.map_index is not None else -1


def build_own_coordinate(ti: _OwnTaskInstance) -> XComCoordinate:
    # The top-level region and a missing one both mean the task instance is outside any region.
    in_region = ti.region_id not in (None, UUID(int=0))
    return XComCoordinate(
        ti.dag_id,
        ti.run_id,
        ti.task_id,
        ti.id,
        ti.region_id if in_region else None,
        ti.region_index if in_region else None,
    )


def is_own_xcom(owner: _OwnTaskInstance, dag_id: str, run_id: str, task_id: str, map_index: int) -> bool:
    """Whether the XCom at these coordinates belongs to ``owner``."""
    return (owner.dag_id, owner.run_id, owner.task_id, _public_map_index(owner)) == (
        dag_id,
        run_id,
        task_id,
        map_index,
    )


def _find_own_coordinate(dag_id: str, run_id: str, task_id: str, map_index: int) -> XComCoordinate | None:
    """Return the task instance making the write as a coordinate when the coordinates are its own."""
    # The Dag definitions import this module, so importing them at the top level is circular.
    from airflow.sdk.definitions._internal.contextmanager import _CURRENT_CONTEXT

    owner: _OwnTaskInstance
    if (trigger_ti := _current_trigger_ti.get()) is not None:
        owner = trigger_ti
    elif _CURRENT_CONTEXT and (running := _CURRENT_CONTEXT[-1].get("ti")) is not None:
        owner = running
    else:
        return None
    if is_own_xcom(owner, dag_id, run_id, task_id, map_index):
        return build_own_coordinate(owner)
    return None


def is_stored_through_backend(key: str) -> bool:
    """
    Whether an XCom with ``key`` is stored through the XCom backend.

    The branch/skip decision is control-plane data the scheduler reads (via NotPreviouslySkippedDep) to
    skip mapped or cleared downstream tasks. It must bypass any custom XCom backend, which could
    externalize it into a pointer the scheduler cannot interpret, silently leaving those tasks
    unskipped (#50491).
    """
    return key != XCOM_SKIPMIXIN_KEY

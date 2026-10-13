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

import json
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    from datetime import datetime

    from pydantic import JsonValue
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session


_SENTINEL_REGION_ID = UUID(int=0)


@dataclass(frozen=True, init=False)
class TaskScope:
    """
    Identifies the state namespace for a single task instance (or retry thereof).

    Storage matches ``(dag_id, run_id, task_id, region_id, region_index)`` exactly.
    The zero region UUID preserves legacy namespaces. ``map_index`` remains a
    compatibility name for the stored index, not a public mapped position.
    """

    dag_id: str
    run_id: str
    task_id: str
    region_index: int = -1
    region_id: UUID = _SENTINEL_REGION_ID

    def __init__(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        map_index: int | None = None,
        region_id: UUID = _SENTINEL_REGION_ID,
        *,
        region_index: int | None = None,
    ) -> None:
        if map_index is not None and region_index is not None and map_index != region_index:
            raise ValueError("map_index and region_index must identify the same stored index")
        if region_index is None:
            region_index = map_index if map_index is not None else -1
        object.__setattr__(self, "dag_id", dag_id)
        object.__setattr__(self, "run_id", run_id)
        object.__setattr__(self, "task_id", task_id)
        object.__setattr__(self, "region_id", region_id)
        object.__setattr__(self, "region_index", region_index)

    @property
    def map_index(self) -> int:
        """Return the stored index for legacy state backend callers."""
        return self.region_index


@dataclass(frozen=True)
class AssetScope:
    """
    Identifies the state namespace for an asset.

    Server-side backends receive ``asset_id``. Worker-side backends receive ``name`` or ``uri``
    since workers do not have access to the integer ``asset_id``.

    Note: ``name`` and ``uri`` are not guaranteed to be unique over time — if an asset is
    deactivated and a new one created with the same name, both share the same ``name`` value.
    State for inactive assets is cleaned up by the orphan GC pass; until then, stale rows exist
    in the DB but cannot be written to (the Execution API resolver filters to active assets only).
    """

    asset_id: int | None = None
    name: str | None = None
    uri: str | None = None

    def __post_init__(self) -> None:
        if self.asset_id is None and self.name is None and self.uri is None:
            raise ValueError("AssetScope requires at least one of: asset_id, name, or uri")


StoreScope = TaskScope | AssetScope


class AssetStateStoreWriterKind(str, Enum):
    """
    Identifies what kind of writer last updated an asset state store entry.

    ``TASK`` — written by a task via the execution API.
    ``WATCHER`` — written by a ``BaseEventTrigger`` (no task instance).
    ``API`` — written directly through the Core API (e.g. manual admin write).
    """

    TASK = "task"
    WATCHER = "watcher"
    API = "api"

    def validate_writer_fields(
        self,
        dag_id: str | None,
        run_id: str | None,
        task_id: str | None,
        map_index: int | None,
    ) -> None:
        task_fields = (dag_id, run_id, task_id, map_index)
        match self:
            case AssetStateStoreWriterKind.TASK:
                if any(f is None for f in task_fields):
                    raise ValueError(
                        f"kind='task' requires dag_id, run_id, task_id, and map_index to all be set; "
                        f"got dag_id={dag_id!r}, run_id={run_id!r}, task_id={task_id!r}, map_index={map_index!r}"
                    )
            case AssetStateStoreWriterKind.WATCHER | AssetStateStoreWriterKind.API:
                if any(f is not None for f in task_fields):
                    raise ValueError(
                        f"kind={self.value!r} must not carry task fields; "
                        f"got dag_id={dag_id!r}, run_id={run_id!r}, task_id={task_id!r}, map_index={map_index!r}"
                    )
            case _:
                raise AssertionError(f"Unhandled AssetStateStoreWriterKind: {self!r}")


class BaseStoreBackend(ABC):
    """
    Abstract backend for reading and writing task and asset state.

    Each method receives a ``StoreScope`` which is either a ``TaskScope`` or an ``AssetScope``.
    Implementations must handle both types. The standard dispatch pattern is::

        match scope:
            case TaskScope():
                ...  # task-specific storage
            case AssetScope():
                ...  # asset-specific storage

    Custom backends are configured via ``[state_store] backend`` in ``airflow.cfg``.

    **The ``session`` parameter on ``get``, ``set``, ``delete``, and ``clear``:**

    The default ``MetastoreBackend`` passes a SQLAlchemy ``Session`` through
    these methods. Custom backends that do not use SQLAlchemy should accept ``session`` as a
    keyword argument and ignore it.
    """

    @abstractmethod
    def get(self, scope: StoreScope, key: str, *, session: Session | None = None) -> str | None:
        """
        Return the stored JSON encoded value string, or None if the key does not exist.

        Must handle both ``TaskScope`` and ``AssetScope``. :meth:`get_value` decodes the
        returned string with ``json.loads``, so it must be a valid JSON document. It is
        never the JSON ``null``, since :meth:`set` never receives one.
        """

    @abstractmethod
    def set(
        self,
        scope: StoreScope,
        key: str,
        value: str,
        *,
        expires_at: datetime | None = None,
        session: Session | None = None,
    ) -> None:
        """
        Write or overwrite ``value`` for the given key.

        Must handle both ``TaskScope`` and ``AssetScope``. ``value`` is always a
        JSON encoded string (the execution API calls ``json.dumps`` before passing it
        here); store it verbatim so ``get`` can return it unchanged. It is never the
        JSON ``null``; callers reject a null value before it reaches the backend.

        ``expires_at`` is an absolute UTC datetime after which the row may be deleted.
        Pass ``None`` (default) for a key that should never expire — stored as ``NULL``,
        skipped by garbage collection.
        """

    @abstractmethod
    def delete(self, scope: StoreScope, key: str, *, session: Session | None = None) -> None:
        """
        Delete a single key. No-op if the key does not exist.

        Must handle both ``TaskScope`` and ``AssetScope``.
        """

    @abstractmethod
    def clear(
        self, scope: StoreScope, *, all_map_indices: bool = False, session: Session | None = None
    ) -> None:
        """
        Delete all keys under the given scope.

        Must handle both ``TaskScope`` and ``AssetScope``.

        For ``TaskScope``: by default, only keys for the exact ``map_index`` on the
        scope are cleared. When ``all_map_indices=True``, the ``map_index`` filter is
        dropped and state is wiped across every mapped instance in the selected region.
        This flag is for external callers (UI, CLI), not a running task.
        For ``AssetScope`` the flag has no effect.
        """

    @abstractmethod
    async def aget(self, scope: StoreScope, key: str, *, session: AsyncSession | None = None) -> str | None:
        """
        Async variant of ``get`` which returns a JSON encoded value string or None.

        Must handle both ``TaskScope`` and ``AssetScope``. ``session`` is used directly
        when provided; otherwise implementations manage their own session internally.
        """

    @abstractmethod
    async def aset(
        self,
        scope: StoreScope,
        key: str,
        value: str,
        *,
        expires_at: datetime | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        """
        Async variant of ``set``. ``value`` is always a JSON encoded string.

        Must handle both ``TaskScope`` and ``AssetScope``. ``session`` is used directly
        when provided; otherwise implementations manage their own session internally.
        """

    @abstractmethod
    async def adelete(self, scope: StoreScope, key: str, *, session: AsyncSession | None = None) -> None:
        """
        Async variant of delete. Must handle both ``TaskScope`` and ``AssetScope``.

        ``session`` is optional. If provided, implementations should use it directly.
        If ``None``, implementations manage their own async session internally.
        """

    @abstractmethod
    async def aclear(
        self, scope: StoreScope, *, all_map_indices: bool = False, session: AsyncSession | None = None
    ) -> None:
        """
        Async variant of clear. Must handle both ``TaskScope`` and ``AssetScope``.

        For ``TaskScope``: by default, only keys for the exact ``map_index`` on the
        scope are cleared. When ``all_map_indices=True``, the ``map_index`` filter is
        dropped and state is wiped across every mapped instance in the selected region.
        This flag is for external callers (UI, CLI), not a running task.
        For ``AssetScope`` the flag has no effect.

        ``session`` is optional. If provided, implementations should use it directly.
        If ``None``, implementations manage their own async session internally.
        """

    def get_value(self, scope: StoreScope, key: str, *, session: Session | None = None) -> JsonValue:
        """
        Return the decoded value for the given key, or None if the key does not exist.

        The default implementation decodes what :meth:`get` returns. A stored JSON ``null``
        breaks the :meth:`set` contract, so it is treated as a missing key. A backend that
        stores values natively, rather than as JSON strings, can override this to skip
        decoding on reads.
        """
        kwargs = {"session": session} if session is not None else {}
        if (value := self.get(scope, key, **kwargs)) is None:
            return None
        return json.loads(value)

    async def aget_value(
        self, scope: StoreScope, key: str, *, session: AsyncSession | None = None
    ) -> JsonValue:
        """Async variant of :meth:`get_value`."""
        if (value := await self.aget(scope, key, session=session)) is None:
            return None
        return json.loads(value)

    def cleanup(self) -> None:
        """
        Remove expired and orphaned state records.

        This is a no-op by default. Custom backends override this to implement their own
        retention policy. The backend is responsible for reading any relevant config (e.g.
        ``[state_store] default_retention_days``) and deciding what to delete.
        """

    def serialize_task_state_store_to_ref(
        self, *, value: JsonValue, key: str, scope: TaskScope
    ) -> str | None:
        """
        Store a task state store value externally and return a reference, or ``None`` to keep it inline.

        Called on the worker by ``TaskStateStoreAccessor.set()``
        before the value is sent to the Execution API.

        * Return a reference string (e.g. an S3 key) to keep only that reference in the DB. The
          worker framework wraps it in ``{"__airflow_state_ref__": "<ref>"}`` and strips that
          wrapper before passing it to ``deserialize_task_state_store_from_ref()``. Do not wrap
          the reference yourself.
        * Return ``None`` to store ``value`` in the DB as plain JSON, as when no worker backend is
          configured. ``get()`` returns it without calling
          ``deserialize_task_state_store_from_ref()``, and the UI and REST API show the value
          itself. Use this for values too small to be worth offloading.

        The returned reference must be deterministic — given the same ``scope`` and ``key`` it
        must always return the same string. Do not use timestamps or random UUIDs as part of
        the reference, otherwise ``delete()``/``clear()`` cannot reconstruct it and the external
        object will be orphaned. Default: return ``None``.
        """
        return None

    def deserialize_task_state_store_from_ref(self, stored: str) -> JsonValue:
        """
        Resolve a stored task state store reference back to the actual value.

        Called by ``TaskStateStoreAccessor.get()`` with the reference returned by
        ``serialize_task_state_store_to_ref()``. By default, it JSON decodes ``stored``, which
        reads values that earlier Airflow versions kept inline inside the reference wrapper.
        """
        return json.loads(stored)

    def serialize_asset_state_store_to_ref(
        self, *, value: JsonValue, key: str, scope: AssetScope
    ) -> str | None:
        """
        Store an asset state store value externally and return a reference, or ``None`` to keep it inline.

        Called on the worker by ``AssetStateStoreAccessor.set()``
        before the value is sent to the Execution API.

        * Return a reference string (e.g. an S3 key) to keep only that reference in the DB. The
          worker framework wraps it in ``{"__airflow_state_ref__": "<ref>"}`` and strips that
          wrapper before passing it to ``deserialize_asset_state_store_from_ref()``. Do not wrap
          the reference yourself.
        * Return ``None`` to store ``value`` in the DB as plain JSON, as when no worker backend is
          configured. ``get()`` returns it without calling
          ``deserialize_asset_state_store_from_ref()``, and the UI and REST API show the value
          itself. Use this for values too small to be worth offloading.

        The returned reference must be deterministic — given the same ``scope`` and ``key`` it
        must always return the same string. Do not use timestamps or random UUIDs as part of
        the reference, otherwise ``delete()``/``clear()`` cannot reconstruct it and the external
        object will be orphaned. Default: return ``None``.
        """
        return None

    def deserialize_asset_state_store_from_ref(self, stored: str) -> JsonValue:
        """
        Resolve a stored asset state store reference back to the actual value.

        Called by ``AssetStateStoreAccessor.get()`` with the reference returned by
        ``serialize_asset_state_store_to_ref()``. By default, it JSON decodes ``stored``, which
        reads values that earlier Airflow versions kept inline inside the reference wrapper.
        """
        return json.loads(stored)

    async def adeserialize_task_state_store_from_ref(self, stored: str) -> JsonValue:
        """
        Resolve a task state reference from an asynchronous accessor.

        The default preserves the synchronous hook's instance and calling thread and may
        block the event loop. Override this method to opt into non-blocking ref I/O.
        """
        return self.deserialize_task_state_store_from_ref(stored)

    async def adeserialize_asset_state_store_from_ref(self, stored: str) -> JsonValue:
        """
        Resolve an asset state reference from an asynchronous accessor.

        The default preserves the synchronous hook's instance and calling thread and may
        block the event loop. Override this method to opt into non-blocking ref I/O.
        """
        return self.deserialize_asset_state_store_from_ref(stored)

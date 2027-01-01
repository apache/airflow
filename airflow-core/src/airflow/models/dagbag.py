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

import hashlib
import math
import time
from collections.abc import MutableMapping
from contextlib import nullcontext
from threading import RLock
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import UUID

from cachetools import LRUCache, TTLCache
from sqlalchemy import ForeignKey, String, Uuid, select
from sqlalchemy.orm import Mapped, joinedload, mapped_column

from airflow._shared.observability.metrics import stats
from airflow.configuration import conf
from airflow.models.base import Base, StringID
from airflow.models.dag_version import DagVersion

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from sqlalchemy.orm import Session

    from airflow.models import DagRun
    from airflow.models.serialized_dag import SerializedDagModel
    from airflow.serialization.definitions.dag import SerializedDAG


class _CacheEntry(NamedTuple):
    """A cached deserialized DAG plus the metadata needed to detect staleness on lookup."""

    dag: SerializedDAG
    dag_hash: str
    # Monotonic timestamp of the last time this entry's dag_hash was confirmed current against the
    # DB. Entries validated within [core] min_serialized_dag_update_interval are served without a
    # DB round-trip, so a version rewritten in place is served stale for at most that interval.
    last_validated: float


class DBDagBag:
    """
    Internal class for retrieving dags from the database.

    Deserialized Dags are retained in an unbounded dictionary. Use :class:`CachedDBDagBag` when
    the caller needs configurable eviction, thread safety, and cache metrics.

    :meta private:
    """

    def __init__(self, load_op_links: bool = True) -> None:
        """
        Initialize DBDagBag.

        :param load_op_links: Should the extra operator link be loaded when de-serializing the DAG?
        """
        self.load_op_links = load_op_links
        self._dags: MutableMapping[UUID | str, _CacheEntry] = {}
        self._revalidation_interval = conf.getint("core", "min_serialized_dag_update_interval")
        self._lock: RLock | nullcontext = nullcontext()

    def _on_cache_hit(self) -> None:
        """Handle a Dag cache hit."""

    def _on_cache_miss(self) -> None:
        """Handle a Dag cache miss."""

    def _on_cache_clear(self) -> None:
        """Handle the Dag cache being cleared."""

    def _on_cache_size(self, *, rate: float = 1.0) -> None:
        """Handle a change in the Dag cache size."""

    def _read_dag(self, serdag: SerializedDagModel) -> SerializedDAG | None:
        """Read and cache a SerializedDAG (with its ``dag_hash`` for staleness detection)."""
        serdag.load_op_links = self.load_op_links
        dag = serdag.dag
        if not dag:
            return None
        with self._lock:
            self._dags[serdag.dag_version_id] = _CacheEntry(dag, serdag.dag_hash, time.monotonic())
        self._on_cache_size(rate=0.1)
        return dag

    @staticmethod
    def _current_dag_hash(version_id: UUID | str, session: Session) -> str | None:
        """Return the current ``dag_hash`` of the serialized DAG for ``version_id``, or None."""
        from airflow.models.serialized_dag import SerializedDagModel

        return session.scalar(
            select(SerializedDagModel.dag_hash).where(SerializedDagModel.dag_version_id == version_id)
        )

    def _get_dag(self, version_id: UUID | str, session: Session) -> SerializedDAG | None:
        with self._lock:
            cached = self._dags.get(version_id)

        if cached is not None:
            now = time.monotonic()
            if now - cached.last_validated < self._revalidation_interval:
                self._on_cache_hit()
                return cached.dag
            # Past the window: a version may have been updated in place (same dag_version_id, new
            # content + new dag_hash) by SerializedDagModel.write_dag, so confirm the cached copy
            # against the current dag_hash. That validation is a single-row lookup on the
            # uniquely-indexed serialized_dag.dag_version_id column.
            if self._current_dag_hash(version_id, session) == cached.dag_hash:
                # Still current: restart the revalidation window so the next hits skip the query.
                # (For a TTLCache this write-back also refreshes the entry's TTL/LRU recency, which
                # is fine -- the entry was just re-confirmed against the DB.)
                with self._lock:
                    current = self._dags.get(version_id)
                    if current is not None and current.dag_hash == cached.dag_hash:
                        self._dags[version_id] = current._replace(last_validated=now)
                self._on_cache_hit()
                return cached.dag
            # Stale (updated in place) or the version no longer exists: drop and reload below.
            with self._lock:
                self._dags.pop(version_id, None)

        dag_version = session.get(DagVersion, version_id, options=[joinedload(DagVersion.serialized_dag)])
        if not dag_version:
            return None
        if not (serdag := dag_version.serialized_dag):
            return None

        # Double-checked locking: another thread may have cached it while we queried DB. Such an
        # entry was just loaded from the DB, so it is well within its revalidation window and is
        # served without an extra hash check, consistent with the policy above. Only emit the miss
        # metric after confirming no other thread cached it, to avoid counting a single lookup as
        # both a miss and a hit.
        with self._lock:
            if (cached := self._dags.get(version_id)) is not None:
                self._on_cache_hit()
                return cached.dag
        self._on_cache_miss()
        return self._read_dag(serdag)

    def get_dag(self, version_id: UUID | str, session: Session) -> SerializedDAG | None:
        """Get a dag by its version id, using cache if enabled."""
        return self._get_dag(version_id=version_id, session=session)

    def get_serialized_dag_model(self, version_id: UUID | str, session: Session) -> SerializedDagModel | None:
        """
        Return the SerializedDagModel for a given dag version id.

        Always queries the database. The triggerer needs the full model
        for ``serialized_dag_model.data``, which cannot be stored in the
        LRU/TTL cache (it stores deserialized SerializedDAG objects).
        """
        dag_version = session.get(DagVersion, version_id, options=[joinedload(DagVersion.serialized_dag)])
        if not dag_version or not (serdag := dag_version.serialized_dag):
            return None
        serdag.load_op_links = self.load_op_links
        return serdag

    def clear_cache(self) -> int:
        """
        Clear all cached DAGs and serialized DAG models.

        :return: Number of entries cleared from the DAG cache.
        """
        with self._lock:
            count = len(self._dags)
            self._dags.clear()

        self._on_cache_clear()
        self._on_cache_size()
        return count

    @staticmethod
    def _resolve_version_for_run(
        dag_run: DagRun, *, get_latest_version_id: Callable[[str], UUID | None]
    ) -> UUID | None:
        """Take the latest-version lookup as a callable, so callers resolving many runs can memoize it."""
        # A run with no version of its own can only resolve to the latest. Runs carried over from
        # Airflow 2 are like this, as are runs whose version `airflow db clean` has since deleted --
        # the latter keep their bundle version, so they would otherwise resolve to nothing at all.
        if not dag_run.bundle_version or not dag_run.created_dag_version_id:
            if (latest_version_id := get_latest_version_id(dag_run.dag_id)) is not None:
                return latest_version_id

        return dag_run.created_dag_version_id

    @staticmethod
    def _version_from_dag_run(
        dag_run: DagRun, *, session: Session, latest_version_id: UUID | None = None
    ) -> UUID | None:
        def get_latest_version_id(dag_id: str) -> UUID | None:
            if latest_version_id:
                return latest_version_id
            dag_version = DagVersion.get_latest_version(dag_id=dag_id, session=session)
            return dag_version.id if dag_version else None

        return DBDagBag._resolve_version_for_run(dag_run, get_latest_version_id=get_latest_version_id)

    def get_dag_for_run(
        self, dag_run: DagRun, session: Session, *, latest_version_id: UUID | None = None
    ) -> SerializedDAG | None:
        """
        Return the serialized Dag of the version ``dag_run`` resolves to.

        :param latest_version_id: The id of the latest version of the Dag, when the caller already read it.
        """
        if version_id := self._version_from_dag_run(
            dag_run=dag_run, session=session, latest_version_id=latest_version_id
        ):
            return self._get_dag(version_id=version_id, session=session)
        return None

    def get_serialized_dag_model_for_run(
        self, dag_run: DagRun, *, session: Session
    ) -> SerializedDagModel | None:
        """Return the SerializedDagModel for the dag version this dag run resolves to."""
        if version_id := self._version_from_dag_run(dag_run=dag_run, session=session):
            return self.get_serialized_dag_model(version_id=version_id, session=session)
        return None

    def iter_all_latest_version_dags(self, *, session: Session) -> Generator[SerializedDAG, None, None]:
        """
        Walk through all latest version dags available in the database.

        Note: This method does NOT cache the DAGs to avoid cache thrashing when
        iterating over many DAGs. Each DAG is deserialized fresh from the database.
        """
        from airflow.models.serialized_dag import SerializedDagModel

        for sdm in session.scalars(select(SerializedDagModel)):
            sdm.load_op_links = self.load_op_links
            if dag := sdm.dag:
                yield dag

    def get_latest_version_of_dag(self, dag_id: str, *, session: Session) -> SerializedDAG | None:
        """Get the latest version of a dag by its id."""
        from airflow.models.serialized_dag import SerializedDagModel

        if not (serdag := SerializedDagModel.get(dag_id, session=session)):
            return None

        with self._lock:
            cached = self._dags.get(serdag.dag_version_id)
            if cached is not None:
                # The latest-row query already loaded dag_hash, so no revalidation query is needed.
                if cached.dag_hash == serdag.dag_hash:
                    self._dags[serdag.dag_version_id] = cached._replace(last_validated=time.monotonic())
                else:
                    # A serialized Dag can be updated in place without changing its version ID.
                    self._dags.pop(serdag.dag_version_id, None)
                    cached = None

        if cached is not None:
            self._on_cache_hit()
            return cached.dag
        self._on_cache_miss()
        return self._read_dag(serdag)


class CachedDBDagBag(DBDagBag):
    """Retrieve Dags through a configurable, thread-safe cache that emits component metrics."""

    def __init__(
        self,
        load_op_links: bool = True,
        *,
        cache_size: int,
        cache_ttl: int,
        stats_prefix: str,
    ) -> None:
        """
        Initialize CachedDBDagBag.

        :param load_op_links: Should the extra operator link be loaded when de-serializing the DAG?
        :param cache_size: Maximum cached entries. Zero means no size limit.
        :param cache_ttl: Seconds until a cached entry expires. Zero disables TTL.
        :param stats_prefix: Metric namespace for this component's cache.
        :raises ValueError: If the metrics namespace is empty.
        """
        if not stats_prefix:
            raise ValueError("CachedDBDagBag requires a stats_prefix")

        super().__init__(load_op_links=load_op_links)

        if cache_ttl > 0:
            self._dags = TTLCache(maxsize=cache_size or math.inf, ttl=cache_ttl)
        elif cache_size > 0:
            self._dags = LRUCache(maxsize=cache_size)

        # Configured caches are shared across component threads. cachetools caches need this for
        # linked-list mutations, and the unbounded dict needs it for the double-checked load path.
        self._lock = RLock()
        self._stats_prefix = stats_prefix

    def _on_cache_hit(self) -> None:
        stats.incr(f"{self._stats_prefix}.cache_hit")

    def _on_cache_miss(self) -> None:
        stats.incr(f"{self._stats_prefix}.cache_miss")

    def _on_cache_clear(self) -> None:
        stats.incr(f"{self._stats_prefix}.cache_clear")

    def _on_cache_size(self, *, rate: float = 1.0) -> None:
        with self._lock:
            size = len(self._dags)
        stats.gauge(f"{self._stats_prefix}.cache_size", size, rate=rate)


class BatchSerializedDagResolver:
    """
    Memoize Dag version resolution and serialized Dag loading for one batch of lookups.

    Entries are never revalidated: a Dag's latest version is read once, and a version found missing
    or rewritten in place mid-batch is not re-read, so use a new instance per batch.

    :meta private:
    """

    def __init__(self, dag_bag: DBDagBag) -> None:
        self._dag_bag = dag_bag
        self._latest_version_ids: dict[str, UUID | None] = {}
        self._serdags: dict[UUID, tuple[SerializedDagModel, SerializedDAG] | None] = {}

    def _get_latest_version_id(self, dag_id: str, *, session: Session) -> UUID | None:
        if dag_id not in self._latest_version_ids:
            dag_version = DagVersion.get_latest_version(dag_id=dag_id, session=session)
            self._latest_version_ids[dag_id] = dag_version.id if dag_version else None
        return self._latest_version_ids[dag_id]

    def _get_serdag(
        self, version_id: UUID, *, session: Session
    ) -> tuple[SerializedDagModel, SerializedDAG] | None:
        if version_id not in self._serdags:
            model = self._dag_bag.get_serialized_dag_model(version_id=version_id, session=session)
            self._serdags[version_id] = (model, model.dag) if model is not None else None
        return self._serdags[version_id]

    def resolve(
        self, dag_run: DagRun, *, fallback_version_id: UUID, session: Session
    ) -> tuple[SerializedDagModel, SerializedDAG] | None:
        """
        Return the serialized Dag model and its deserialized Dag for ``dag_run``.

        Falls back to ``fallback_version_id`` when the run's version has no serialized Dag.
        """
        version_id = DBDagBag._resolve_version_for_run(
            dag_run,
            get_latest_version_id=lambda dag_id: self._get_latest_version_id(dag_id, session=session),
        )
        resolved = None
        if version_id is not None:
            resolved = self._get_serdag(version_id, session=session)
        if resolved is None:
            resolved = self._get_serdag(fallback_version_id, session=session)
        return resolved


def generate_md5_hash(context):
    bundle_name = context.get_current_parameters()["bundle_name"]
    relative_fileloc = context.get_current_parameters()["relative_fileloc"]
    return DagPriorityParsingRequest.compute_id(bundle_name, relative_fileloc)


class DagPriorityParsingRequest(Base):
    """Model to store the dag parsing requests that will be prioritized when parsing files."""

    __tablename__ = "dag_priority_parsing_request"

    # Adding a unique constraint to fileloc results in the creation of an index and we have a limitation
    # on the size of the string we can use in the index for MySQL DB. We also have to keep the fileloc
    # size consistent with other tables. This is a workaround to enforce the unique constraint.
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=generate_md5_hash)

    bundle_name: Mapped[str] = mapped_column(StringID(), nullable=False)
    # The location of the file containing the DAG object
    # Note: Do not depend on fileloc pointing to a file; in the case of a
    # packaged DAG, it will point to the subpath of the DAG within the
    # associated zip.
    relative_fileloc: Mapped[str] = mapped_column(String(2000), nullable=False)
    processor_job_id: Mapped[int | None] = mapped_column(
        ForeignKey("job.id", ondelete="SET NULL"), nullable=True, index=True
    )
    processor_claim_id: Mapped[UUID | None] = mapped_column(Uuid(), nullable=True)

    @staticmethod
    def compute_id(bundle_name: str, relative_fileloc: str) -> str:
        return hashlib.md5(f"{bundle_name}:{relative_fileloc}".encode()).hexdigest()

    def __init__(self, bundle_name: str, relative_fileloc: str) -> None:
        super().__init__()
        self.bundle_name = bundle_name
        self.relative_fileloc = relative_fileloc

    def __repr__(self) -> str:
        return f"<DagPriorityParsingRequest: bundle_name={self.bundle_name} relative_fileloc={self.relative_fileloc}>"


def __getattr__(name: str) -> Any:
    """
    Backwards-compat shim: importing DagBag from airflow.models.dagbag is deprecated.

    Emits DeprecationWarning and re-exports DagBag from airflow.dag_processing.dagbag
    to preserve compatibility for external callers.
    """
    if name in {"DagBag", "FileLoadStat", "timeout"}:
        import warnings

        from airflow.utils.deprecation_tools import DeprecatedImportWarning

        warnings.warn(
            f"Importing {name} from airflow.models.dagbag is deprecated and will be removed in a future "
            "release. Please import from airflow.dag_processing.dagbag instead.",
            DeprecatedImportWarning,
            stacklevel=2,
        )
        # Import on demand to avoid import-time side effects
        from airflow.dag_processing import dagbag as _dagbag

        return getattr(_dagbag, name)
    raise AttributeError(name)

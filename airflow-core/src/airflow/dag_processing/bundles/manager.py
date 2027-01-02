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

import functools
import importlib
import json
import logging
import os
import time
import warnings
from abc import ABC, abstractmethod
from collections import defaultdict
from contextlib import nullcontext
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, NamedTuple, cast

from itsdangerous import URLSafeSerializer
from pydantic import BaseModel, ValidationError
from sqlalchemy import and_, delete, exists, or_, select, update
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import selectinload

from airflow._shared.configuration.parser import get_dynamic_option_reader
from airflow._shared.module_loading import import_string
from airflow.configuration import conf
from airflow.dag_processing.bundles.base import (
    BaseDagBundle,
    BundleParseContext,
    BundleUsageTrackingManager,
)
from airflow.exceptions import AirflowConfigException
from airflow.models.dagbundle import DagBundleModel
from airflow.models.team import Team, dag_bundle_team_association_table
from airflow.providers_manager import ProvidersManager
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.sqlalchemy import get_dialect_name

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable
    from contextlib import AbstractContextManager

    from sqlalchemy.engine import CursorResult
    from sqlalchemy.orm import Session

    from airflow.dag_processing.manager import DagFileInfo, DagFileProcessorManager

log = logging.getLogger(__name__)

_example_dag_bundle_name = "example_dags"

# Chunk size for the one-time startup repair of unconfigured bundles.
_REASSIGN_BATCH_SIZE = 1000


def _guess_best_bundle_for_fileloc(
    fileloc: str, descending_bundle_paths: dict[str, Path]
) -> tuple[str, str] | None:
    """
    Return ``(bundle_name, relative_fileloc)`` for the first bundle whose path contains ``fileloc``.

    ``descending_bundle_paths`` must be sorted by path length descending so
    the deepest bundle wins when paths overlap.

    Returns ``None`` when ``fileloc`` is not under any bundle's path.

    Uses the same plain ``Path.relative_to`` check as
    ``BaseDagImporter.get_relative_path``, so the ``relative_fileloc`` written
    here matches what the next parse computes for the same file. Filelocs are
    produced by the Dag processor parsing admin-controlled bundle files, so they
    are trusted and need no path-traversal normalization.
    """
    file_path = Path(fileloc)
    for name, path in descending_bundle_paths.items():
        try:
            relative = file_path.relative_to(path)
        except ValueError:
            continue
        return name, str(relative)
    return None


class _ExternalBundleConfig(BaseModel):
    """Schema defining the user-specified configuration for a DAG bundle."""

    name: str
    classpath: str
    kwargs: dict
    team_name: str | None = None
    importers: Any = None


class _InternalBundleConfig(BaseModel):
    """
    Schema used internally (in this file) to define the configuration for a DAG bundle.

    Configuration defined by users when read must match ``_ExternalBundleConfig``.
    This configuration is then parsed and converted to ``_InternalBundleConfig`` to be used across this file.
    """

    bundle_class: type[BaseDagBundle]
    kwargs: dict
    team_name: str | None = None
    importers: Any = None


def _bundle_item_exc(msg):
    return AirflowConfigException(
        "Invalid config for section `dag_processor` key `dag_bundle_config_list`. " + msg
    )


class _BundleConfigSnapshot(NamedTuple):
    """The configured Dag bundles, as names only and as full configs."""

    configs: dict[str, _ExternalBundleConfig]
    names: frozenset[str]
    team_names: dict[str, str | None]


def _find_changed_bundle(adopted: _BundleConfigSnapshot, candidate: _BundleConfigSnapshot) -> str | None:
    if candidate is adopted:
        return None
    return next(
        (
            name
            for name in adopted.configs.keys() & candidate.configs.keys()
            if adopted.configs[name] != candidate.configs[name]
        ),
        None,
    )


def _bundle_definition_changed(name: str) -> AirflowConfigException:
    return _bundle_item_exc(
        f"Configuration for bundle '{name}' has changed. Rejecting the entire "
        "configuration list and keeping the last accepted list. "
        "Revert this entry or use a new bundle name."
    )


def _create_bundle_config_snapshot(bundle_config_list: list[_ExternalBundleConfig]) -> _BundleConfigSnapshot:
    """Validate the configured Dag bundles, without importing their classes."""
    team_names = {cfg.name: cfg.team_name for cfg in bundle_config_list}
    if bundle_config_list and conf.getboolean("core", "LOAD_EXAMPLES"):
        _add_example_dag_bundle(bundle_config_list)
        _add_provider_example_dags_to_bundle(bundle_config_list)
    return _BundleConfigSnapshot(
        configs={cfg.name: cfg for cfg in bundle_config_list},
        names=frozenset(cfg.name for cfg in bundle_config_list),
        team_names=team_names,
    )


def _build_internal_bundle_config(config: _ExternalBundleConfig) -> _InternalBundleConfig:
    if config.team_name and not conf.getboolean("core", "multi_team"):
        raise AirflowConfigException(
            "Section `dag_processor` key `dag_bundle_config_list` "
            "cannot have a team name when multi-team mode is disabled."
            "To enable multi-team, you need to update section `core` key `multi_team` in your config."
        )
    return _InternalBundleConfig(
        bundle_class=import_string(config.classpath),
        kwargs=config.kwargs,
        team_name=config.team_name,
        importers=config.importers,
    )


class _BaseBundleLifecycle:
    """How a Dag processor keeps its bundles in step with the bundle configuration source."""

    def __init__(self, processor: DagFileProcessorManager) -> None:
        self.processor = processor

    @staticmethod
    def check_http_supported() -> None:
        """Raise if an HTTP-backed processor cannot run with this source."""

    def reconcile(self, known_files: dict[str, set[DagFileInfo]]) -> None:
        """Apply bundle additions and removals to the processor and the database."""

    def remove_stale_bundle_versions(self) -> None:
        """Remove stale local versions of the bundles this processor may clean up."""
        manager = BundleUsageTrackingManager()
        for bundle in self.processor._dag_bundles:
            if bundle.supports_versioning:
                manager.remove_stale_bundle_versions_for_bundle(bundle.name)


class _StaticBundleLifecycle(_BaseBundleLifecycle):
    """The bundle list is fixed for the lifetime of the processor."""

    def remove_stale_bundle_versions(self) -> None:
        if self.processor.api_client is None:
            BundleUsageTrackingManager().remove_stale_bundle_versions()
        else:
            super().remove_stale_bundle_versions()


class _ReloadingBundleLifecycle(_BaseBundleLifecycle):
    """The processor adds and removes bundles as the configured command or secret changes."""

    def __init__(self, processor: DagFileProcessorManager) -> None:
        super().__init__(processor)
        self._cleanup_requested = False
        self._before_error_id: int | None = None

    @staticmethod
    def check_http_supported() -> None:
        raise AirflowConfigException(
            "Reloading dag_bundle_config_list through a command or secret is not supported "
            "with an HTTP-backed Dag processor. Use a literal bundle configuration or a "
            "database-backed Dag processor."
        )

    def reconcile(self, known_files: dict[str, set[DagFileInfo]]) -> None:
        if self.processor._reconcile_bundles(known_files):
            self._cleanup_requested = True
        if self._before_error_id is None and not self._cleanup_requested:
            return
        try:
            next_id = self._clear_inactive_import_error_batch(self._before_error_id)
        except Exception:
            log.exception("Could not clear import errors for inactive Dag bundles; will retry")
            return
        if self._before_error_id is None:
            self._cleanup_requested = False
        self._before_error_id = next_id

    @staticmethod
    @provide_session
    def _clear_inactive_import_error_batch(
        before_id: int | None, *, batch_size: int = 500, session: Session = NEW_SESSION
    ) -> int | None:
        # Import here to avoid a circular import through ParseImportError.full_file_path.
        from airflow.models.errors import ParseImportError

        # Walk the primary key backwards: bundle_name has no index, and new errors must not
        # extend this pass. Each poll owns one short transaction, regardless of bundle count.
        query = select(ParseImportError.id, ParseImportError.bundle_name).order_by(ParseImportError.id.desc())
        if before_id is not None:
            query = query.where(ParseImportError.id < before_id)
        rows = session.execute(query.limit(batch_size)).tuples().all()
        if names := {name for _, name in rows if name is not None}:
            inactive = DagBundleModel.lock_for_import_error_update(names, session=session)
            if ids := [error_id for error_id, name in rows if name in inactive]:
                session.execute(
                    delete(ParseImportError).where(
                        ParseImportError.id.in_(ids), ParseImportError.bundle_name.in_(inactive)
                    )
                )
        return rows[-1][0] if len(rows) == batch_size else None


class _BaseBundleConfigSource(ABC):
    """The bundle configuration of this process, chosen once per process."""

    lifecycle_class: ClassVar[type[_BaseBundleLifecycle]]

    @abstractmethod
    def current(self) -> _BundleConfigSnapshot:
        """Return the accepted list, which is checked without importing bundle classes."""

    @abstractmethod
    def loadable(self) -> _BundleConfigSnapshot:
        """Return the newest accepted list whose bundle classes load in this process."""

    @abstractmethod
    def refresh(self, adopted: _BundleConfigSnapshot | None = None) -> None:
        """
        Read the list again if the check interval has passed.

        The new list may not change the definition of a bundle in *adopted*, which defaults to the
        accepted list.
        """

    @abstractmethod
    def find_loadable(self, name: str) -> _ExternalBundleConfig | None:
        """Find a loadable bundle by *name*, reading the list again unless the name missed recently."""

    def parse_context(self, name: str) -> BundleParseContext | None:
        """Look up parse settings for a worker, discovering a newly configured bundle on a miss."""
        return self.build_parse_context(name, lookup=self.find_loadable)

    @abstractmethod
    def build_parse_context(
        self, name: str, *, lookup: Callable[[str], _ExternalBundleConfig | None]
    ) -> BundleParseContext | None:
        """
        Return the parse settings for *name* using the caller's configuration lookup.

        ``None`` means parsing processes and workers read the configuration directly.
        """

    @abstractmethod
    def is_handler_bundle_valid(self, name: str) -> bool:
        """Return whether a coordinator may name bundle *name* as its ``task_handler_bundle_name``."""

    @abstractmethod
    def get_bundle_teams(self) -> dict[str, str | None]:
        """Get the team of each bundle that should be processed, without reading a command or secret."""


class _StaticBundleConfigSource(_BaseBundleConfigSource):
    """``dag_bundle_config_list`` set literally, read on first use."""

    lifecycle_class = _StaticBundleLifecycle

    @functools.cached_property
    def _accepted(self) -> _BundleConfigSnapshot:
        return _create_bundle_config_snapshot(_read_bundle_config_list())

    def current(self) -> _BundleConfigSnapshot:
        return self._accepted

    def loadable(self) -> _BundleConfigSnapshot:
        return self._accepted

    def refresh(self, adopted: _BundleConfigSnapshot | None = None) -> None:
        pass

    def find_loadable(self, name: str) -> _ExternalBundleConfig | None:
        return self._accepted.configs.get(name)

    def build_parse_context(
        self, name: str, *, lookup: Callable[[str], _ExternalBundleConfig | None]
    ) -> BundleParseContext | None:
        return None

    def is_handler_bundle_valid(self, name: str) -> bool:
        return name in self._accepted.names

    def get_bundle_teams(self) -> dict[str, str | None]:
        return dict(self._accepted.team_names)


class _ReloadingBundleConfigSource(_BaseBundleConfigSource):
    """
    The output of ``dag_bundle_config_list_cmd`` or ``dag_bundle_config_list_secret``.

    It is read again at most once per ``bundle_refresh_check_interval``, plus once per interval for
    each missing bundle name. A list that changes the definition of an adopted bundle is rejected
    as a whole.
    """

    lifecycle_class = _ReloadingBundleLifecycle
    _loadable: _BundleConfigSnapshot

    def __init__(self, read_raw: Callable[[], str | None]) -> None:
        self._read_raw = read_raw
        self._last_read = 0.0
        self._unloadable: _BundleConfigSnapshot | None = None
        self._missed_at: dict[str, float] = {}

    @functools.cached_property
    def _accepted(self) -> _BundleConfigSnapshot:
        self._last_read = time.monotonic()
        # The first list is not checked, so a bundle class that cannot be imported fails the
        # managers as it does with a static list.
        self._loadable = _create_bundle_config_snapshot(_read_bundle_config_list(self._read_raw))
        return self._loadable

    def current(self) -> _BundleConfigSnapshot:
        return self._accepted

    def loadable(self) -> _BundleConfigSnapshot:
        accepted = self._accepted
        loadable = self._loadable
        if accepted is loadable or accepted is self._unloadable:
            return loadable
        try:
            for name, config in accepted.configs.items():
                if loadable.configs.get(name) != config:
                    _build_internal_bundle_config(config)
        except Exception:
            log.exception("Could not load the new Dag bundles; keeping the last loadable list")
            self._unloadable = accepted
            return loadable
        self._loadable = accepted
        return accepted

    def refresh(self, adopted: _BundleConfigSnapshot | None = None) -> None:
        accepted = self._accepted
        if time.monotonic() - self._last_read >= conf.getint(
            "dag_processor", "bundle_refresh_check_interval"
        ):
            self._read(accepted if adopted is None else adopted)

    def find_loadable(self, name: str) -> _ExternalBundleConfig | None:
        if (config := self.loadable().configs.get(name)) is not None:
            return config
        now = time.monotonic()
        interval = conf.getint("dag_processor", "bundle_refresh_check_interval")
        self._missed_at = {missed: at for missed, at in self._missed_at.items() if now - at < interval}
        if name in self._missed_at:
            return None
        # A bundle whose class failed to load was never used, so a corrected definition is allowed.
        self._read(self.loadable())
        if (config := self.loadable().configs.get(name)) is None:
            self._missed_at[name] = now
        return config

    def build_parse_context(
        self, name: str, *, lookup: Callable[[str], _ExternalBundleConfig | None]
    ) -> BundleParseContext | None:
        if (config := lookup(name)) is None:
            raise ValueError(f"Requested bundle '{name}' is not configured.")
        return BundleParseContext(importers=deepcopy(config.importers), team_name=config.team_name)

    def is_handler_bundle_valid(self, name: str) -> bool:
        # The list changes at run time, and checking it would read it again in every parsing
        # process; a task routed to a missing bundle fails when the coordinator launches it.
        return True

    def _read(self, adopted: _BundleConfigSnapshot) -> None:
        accepted = self._accepted
        self._last_read = time.monotonic()
        self._unloadable = None
        try:
            snapshot = _create_bundle_config_snapshot(_read_bundle_config_list(self._read_raw))
            if snapshot.configs == accepted.configs:
                return
            if (changed := _find_changed_bundle(adopted, snapshot)) is not None:
                raise _bundle_definition_changed(changed)
            self._accepted = snapshot
        except Exception:
            log.exception("Could not reload Dag bundle configuration; keeping the last accepted list")

    def get_bundle_teams(self) -> dict[str, str | None]:
        # Unfiltered Dag processors reconcile the active bundles with the accepted list.
        with create_session() as session:
            teams: dict[str, str | None] = dict(
                session.execute(
                    select(DagBundleModel.name, Team.name)
                    .outerjoin(DagBundleModel.teams)
                    .where(DagBundleModel.active.is_(True))
                )
                .tuples()
                .all()
            )
        if conf.getboolean("core", "LOAD_EXAMPLES"):
            # Like a static list, count only the bundles the deployment declares.
            providers = ProvidersManager().providers
            for name in (_example_dag_bundle_name, *map(_get_provider_example_bundle_name, providers)):
                teams.pop(name, None)
        return teams


@functools.cache
def _get_bundle_config_source() -> _BaseBundleConfigSource:
    if (read_raw := get_dynamic_option_reader(conf, "dag_processor", "dag_bundle_config_list")) is None:
        return _StaticBundleConfigSource()
    return _ReloadingBundleConfigSource(read_raw)


def _parse_bundle_config(config_list) -> list[_ExternalBundleConfig]:
    bundles = {}
    for index, item in enumerate(config_list, start=1):
        if not isinstance(item, dict):
            raise _bundle_item_exc(f"Expected dict but got {item.__class__}")

        try:
            cfg = _ExternalBundleConfig(**item)
        except ValidationError as e:
            fields = ", ".join(str(error["loc"][0]) for error in e.errors(include_input=False))
            raise _bundle_item_exc(f"Bundle entry {index} failed validation: {fields}") from None

        if cfg.name == _example_dag_bundle_name:
            raise AirflowConfigException(
                f"Bundle name '{_example_dag_bundle_name}' is a reserved name. Please choose another name for your bundle."
                " Example DAGs can be enabled with the '[core] load_examples' config."
            )

        bundles[cfg.name] = cfg
    if len(bundles.keys()) != len(config_list):
        raise _bundle_item_exc("One or more bundle names appeared multiple times")
    return list(bundles.values())


def _read_bundle_config_list(
    read_raw: Callable[[], str | None] | None = None,
) -> list[_ExternalBundleConfig]:
    if read_raw is not None:
        # Normal config lookup can silently fall back to defaults when a secret is missing.
        try:
            raw = read_raw()
        except Exception as e:
            raise _bundle_item_exc("Could not read the configured command or secret") from e
        if not raw or not raw.strip():
            raise _bundle_item_exc("The configured command or secret returned no value")
        try:
            config_list = json.loads(raw)
        except json.JSONDecodeError as e:
            raise _bundle_item_exc("The configured command or secret returned invalid JSON") from e
    else:
        config_list = conf.getjson("dag_processor", "dag_bundle_config_list")
        if not config_list:
            return []
    if not isinstance(config_list, list):
        raise AirflowConfigException(
            "Section `dag_processor` key `dag_bundle_config_list` "
            f"must be list but got {config_list.__class__}"
        )
    return _parse_bundle_config(config_list)


def check_http_bundle_config_supported() -> None:
    """Reject bundle configuration sources unsupported by an HTTP-backed Dag processor without reading them."""
    _get_bundle_config_source().lifecycle_class.check_http_supported()


def get_configured_bundle_names() -> frozenset[str]:
    """Get the names of the configured Dag bundles, without importing their classes."""
    source = _get_bundle_config_source()
    source.refresh()
    return source.current().names


def get_configured_bundle_team_names() -> dict[str, str | None]:
    """
    Get the team owning each explicitly configured Dag bundle.

    This reads the config rather than going through ``DagBundlesManager`` so that callers who only
    need the declared bundle partition neither import every bundle class nor see the example-Dag
    bundles that ``DagBundlesManager.parse_config`` injects when ``[core] load_examples`` is set --
    those are added by Airflow, not declared by the deployment.

    :return: mapping of bundle name to team name, ``None`` for bundles that are not team scoped.
    """
    source = _get_bundle_config_source()
    source.refresh()
    return dict(source.current().team_names)


def _add_example_dag_bundle(bundle_config_list: list[_ExternalBundleConfig]):
    from airflow import example_dags

    example_dag_folder = next(iter(example_dags.__path__))
    bundle_config_list.append(
        _ExternalBundleConfig(
            name=_example_dag_bundle_name,
            classpath="airflow.dag_processing.bundles.local.LocalDagBundle",
            kwargs={
                "path": example_dag_folder,
            },
        )
    )


def _add_provider_example_dags_to_bundle(bundle_config_list: list[_ExternalBundleConfig]):
    """
    Add an ``example_dags`` folder of every installed provider as a bundle.

    Provider locations are resolved through ``ProvidersManager`` instead of
    walking ``airflow.providers.__path__`` so that:

    - nested providers (e.g. ``apache-airflow-providers-common-sql`` whose
      module path is ``airflow.providers.common.sql``) are discovered;
    - providers installed outside the ``airflow.providers`` namespace package
      are discovered via their entry point.
    """
    # Dedup on the resolved on-disk folder rather than the bundle name: distributions
    # under ``airflow.providers.common.*`` use ``pkgutil.extend_path``, so when several
    # ``common-*`` packages are installed ``airflow.providers.common.__path__`` has
    # multiple entries and the inner loop iterates more than once. Path-based dedup
    # only skips when the same folder is seen twice; distinct folders are preserved.
    seen: set[str] = set()

    for package_name in ProvidersManager().providers:
        # Heuristic: derive the import path from the canonical
        # ``apache-airflow-providers-*`` distribution name. Tracked as a follow-up
        # to record the provider module path on ``ProviderInfo`` (see
        # https://github.com/apache/airflow/issues/66305).
        if package_name.startswith("apache-airflow-providers-"):
            suffix = package_name[len("apache-airflow-providers-") :]
            module_name = "airflow.providers." + suffix.replace("-", ".")
        else:
            module_name = package_name.replace("-", "_")
        try:
            module = importlib.import_module(module_name)
            module_paths = list(getattr(module, "__path__", []))
        except Exception:
            log.exception("Could not load provider module %s for example DAG discovery", module_name)
            continue

        for module_path in module_paths:
            example_dag_folder = os.path.join(module_path, "example_dags")
            if not os.path.isdir(example_dag_folder):
                continue
            if example_dag_folder in seen:
                continue
            seen.add(example_dag_folder)
            bundle_config_list.append(
                _ExternalBundleConfig(
                    name=_get_provider_example_bundle_name(package_name),
                    classpath="airflow.dag_processing.bundles.local.LocalDagBundle",
                    kwargs={
                        "path": example_dag_folder,
                    },
                )
            )


def _get_provider_example_bundle_name(package_name: str) -> str:
    return f"{package_name}-example-dags"


def _is_safe_bundle_url(url: str) -> bool:
    """
    Check if a bundle URL is safe to use.

    This function validates that the URL:
    - Uses HTTP or HTTPS schemes (no JavaScript, data, or other schemes)
    - Is properly formatted
    - Doesn't contain malicious content
    """
    import logging
    from urllib.parse import urlparse

    logger = logging.getLogger(__name__)

    if not url:
        return False

    try:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"}:
            logger.error(
                "Bundle URL uses unsafe scheme '%s'. Only 'http' and 'https' are allowed", parsed.scheme
            )
            return False

        if not parsed.netloc:
            logger.error("Bundle URL '%s' has no network location", url)
            return False

        if any(ord(c) < 32 for c in url):
            logger.error("Bundle URL '%s' contains control characters (ASCII < 32)", url)
            return False

        return True
    except Exception as e:
        logger.error("Failed to parse bundle URL '%s': %s", url, str(e))
        return False


def _sign_bundle_url(url: str, bundle_name: str) -> str:
    """
    Sign a bundle URL for integrity verification.

    :param url: The URL to sign
    :param bundle_name: The name of the bundle (used in the payload)
    :return: The signed URL token
    """
    serializer = URLSafeSerializer(conf.get_mandatory_value("core", "fernet_key"))
    payload = {
        "url": url,
        "bundle_name": bundle_name,
    }
    return serializer.dumps(payload)


def _insert_bundles_if_missing(names: list[str], *, session: Session) -> None:
    """
    Insert ``DagBundleModel`` rows for ``names``, skipping names another transaction already inserted.

    Dag processors that start together with the same bundle config all find the same bundles
    missing; a plain INSERT makes all but one fail on the primary key.
    """
    stmt: Any
    if (dialect_name := get_dialect_name(session)) == "postgresql":
        stmt = postgresql_insert(DagBundleModel).on_conflict_do_nothing()
    elif dialect_name == "mysql":
        # MySQL has no "do nothing"; setting the key to itself leaves the row unchanged.
        stmt = mysql_insert(DagBundleModel).on_duplicate_key_update(name=DagBundleModel.name)
    else:
        stmt = sqlite_insert(DagBundleModel).on_conflict_do_nothing()
    session.execute(stmt, [{"name": name} for name in names])


def _set_bundle_team(bundle: DagBundleModel, team_name: str | None, *, session: Session) -> None:
    """
    Make ``team_name`` the team of ``bundle``, or remove its team when ``team_name`` is None.

    Dag processors that start together with the same bundle config make the same change. Through
    ``bundle.teams``, all but one would fail: on the primary key when adding the team, or on
    finding no row to delete when removing it. The insert skips a row on any unique key: an
    upsert on ``dag_bundle_name`` alone still fails on PostgreSQL when the same row is inserted
    concurrently, because the primary key is not its conflict target.

    Pending changes to the bundle are flushed first. On MySQL, inserting the team takes a shared
    lock on the bundle row; updating the bundle only at commit, after another processor took the
    same shared lock while waiting for this team row, deadlocks the two.
    """
    session.flush()
    table = dag_bundle_team_association_table
    delete_stmt = delete(table).where(table.c.dag_bundle_name == bundle.name)
    if team_name:
        delete_stmt = delete_stmt.where(table.c.team_name != team_name)
    session.execute(delete_stmt)
    if team_name:
        insert_stmt: Any
        if (dialect_name := get_dialect_name(session)) == "postgresql":
            insert_stmt = postgresql_insert(table).on_conflict_do_nothing()
        elif dialect_name == "mysql":
            insert_stmt = mysql_insert(table).on_duplicate_key_update(team_name=table.c.team_name)
        else:
            insert_stmt = sqlite_insert(table).on_conflict_do_nothing()
        session.execute(insert_stmt, [{"dag_bundle_name": bundle.name, "team_name": team_name}])
    session.expire(bundle, ["teams"])


class DagBundlesManager(LoggingMixin):
    """Manager for DAG bundles."""

    def __init__(
        self,
        *args,
        bundle_names: Collection[str] | None = None,
        bundle_context: Callable[[str], AbstractContextManager] | None = None,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self._bundle_names = bundle_names
        self._bundle_context = bundle_context or (lambda _: nullcontext())
        self._bundle_config: dict[str, _InternalBundleConfig] = {}
        self._pending_template_updates: dict[str, BaseDagBundle | None] = {}
        self.parse_config()

    def parse_config(self) -> None:
        """
        Load the newest loadable bundle configuration into this manager.

        Reuse the parsed configuration while the selected bundle names remain unchanged.

        :meta private:
        """
        self._set_config(_get_bundle_config_source().loadable())

    def _set_config(self, snapshot: _BundleConfigSnapshot) -> None:
        selected = [
            config
            for name, config in snapshot.configs.items()
            if self._bundle_names is None or name in self._bundle_names
        ]
        if self._bundle_config.keys() != {config.name for config in selected}:
            self._bundle_config = {config.name: _build_internal_bundle_config(config) for config in selected}
            self.log.info("DAG bundles loaded: %s", ", ".join(self._bundle_config))
        self._snapshot = snapshot

    @provide_session
    def sync_bundles_to_db(
        self,
        *,
        deactivate_missing: bool = True,
        bundle_instances: dict[str, BaseDagBundle] | None = None,
        session: Session = NEW_SESSION,
    ) -> bool:
        """
        Persist the configured DAG bundles into ``DagBundleModel`` rows.

        This only reconciles bundle metadata, not the DAGs contained in them.
        Parsing each bundle's DAG files and writing the resulting
        ``DagModel`` / ``SerializedDagModel`` rows is the responsibility of
        ``DagBag`` plus ``sync_bag_to_db`` (or, in production, the DAG
        processor); calling this method does not trigger that work.

        :return: Whether a periodic sync deactivated bundles whose import errors need cleaning.
        :param deactivate_missing: When ``True`` (the default), any bundle stored in
            the database that is not present in this manager's config is marked
            inactive. This is only correct when the calling process sees the
            *complete* bundle configuration. When multiple dag-processors each run
            with a partial config (e.g. one bundle per processor), pass ``False`` so a
            processor does not disable bundles owned by other processors -- otherwise
            the processors repeatedly deactivate each other and never converge.
        """
        self.log.debug("Syncing DAG bundles to the database")

        def _extract_and_sign_template(
            bundle_name: str, bundle_instance: BaseDagBundle
        ) -> tuple[str | None, dict]:
            new_template_ = bundle_instance.view_url_template()
            new_params_ = self._extract_template_params(bundle_instance)
            if new_template_:
                if not _is_safe_bundle_url(new_template_):
                    self.log.warning(
                        "Bundle %s has unsafe URL template '%s', skipping URL update",
                        bundle_name,
                        new_template_,
                    )
                    new_template_ = None
                else:
                    # Sign the URL for integrity verification
                    new_template_ = _sign_bundle_url(new_template_, bundle_name)
                    self.log.debug("Signed URL template for bundle %s", bundle_name)
            return new_template_, new_params_

        # Bundle initialization and template generation can close the shared session,
        # detaching loaded rows. Complete them before loading rows to update.
        template_instances = self._pending_template_updates | (bundle_instances or {})
        pending_templates: dict[str, BaseDagBundle | None] = {}
        templates: dict[str, tuple[str | None, dict | None]] = {}
        for name in self._bundle_config:
            if bundle_instances is not None and name not in template_instances:
                continue
            bundle_instance = template_instances.get(name)
            try:
                with self._bundle_context(name):
                    if bundle_instance is None:
                        bundle_instance = self.get_bundle(name)
                    templates[name] = _extract_and_sign_template(name, bundle_instance)
            except Exception as e:
                self.log.exception("Error creating bundle '%s': %s", name, e)
                pending_templates[name] = bundle_instance

        existing_names = set(session.scalars(select(DagBundleModel.name)))
        # Periodic syncs have templates only for the new bundles this processor parses, but store every one.
        names_to_store = templates.keys() if bundle_instances is None else self._bundle_config.keys()
        # Sorted so that concurrent Dag processors take the key locks in the same order.
        if new_names := sorted(names_to_store - existing_names):
            _insert_bundles_if_missing(new_names, session=session)
            for name in new_names:
                self.log.info(
                    "Dag bundle %s was missing from the database and has been added, possibly by another "
                    "Dag processor",
                    name,
                )

        stored = {
            b.name: b
            for b in session.scalars(select(DagBundleModel).options(selectinload(DagBundleModel.teams)))
        }
        # The database can treat a configured name as equal to a stored bundle spelled differently (MySQL
        # ignores trailing spaces): the insert skips such a name, or its template failed and it has no row.
        # The stored bundle would then be disabled below as no longer configured, and its import errors
        # deleted. Comparing the names in the database finds it under any collation; a name it returns
        # unchanged was inserted by another Dag processor since `stored` was read.
        if missing := sorted(set(self._bundle_config) - stored.keys()):
            if colliding := sorted(
                name
                for name in session.scalars(
                    select(DagBundleModel.name).where(DagBundleModel.name.in_(missing))
                )
                if name not in missing
            ):
                raise _bundle_item_exc(
                    f"Bundle names {missing} include a name the database treats as equal to the stored "
                    f"Dag bundles {colliding}; MySQL, for example, ignores trailing spaces"
                )
        bundle_to_team = {
            bundle.name: bundle.teams[0].name if len(bundle.teams) == 1 else None
            for bundle in stored.values()
        }

        requested_teams = {config.team_name for config in self._bundle_config.values() if config.team_name}
        teams = (
            {team.name: team for team in session.scalars(select(Team).where(Team.name.in_(requested_teams)))}
            if requested_teams
            else {}
        )
        for team_name in requested_teams:
            if team_name not in teams:
                raise _bundle_item_exc(f"Team '{team_name}' does not exist")

        for name, config in self._bundle_config.items():
            team = teams.get(config.team_name) if config.team_name else None

            if (bundle := stored.pop(name, None)) is None:
                # Only a bundle whose template failed and that was never stored has no row.
                continue
            if name in templates:
                new_template, new_params = templates[name]
            else:
                # Template failure does not mean the bundle was removed from configuration.
                new_template, new_params = bundle.signed_url_template, bundle.template_params

            bundle.active = True
            if new_template != bundle.signed_url_template:
                bundle.signed_url_template = new_template
                self.log.debug("Updated URL template for bundle %s", name)
            if new_params != bundle.template_params:
                bundle.template_params = new_params
                self.log.debug("Updated template parameters for bundle %s", name)

            if team and bundle_to_team.get(name) != config.team_name:
                # Change of team. It can be associating a team to a dag bundle that did not have one or
                # swapping a team for another
                _set_bundle_team(bundle, team.name, session=session)
                if bundle_to_team.get(name):
                    self.log.warning(
                        "Changing ownership of team '%s' from Dag bundle '%s' to '%s'",
                        bundle_to_team[name],
                        name,
                        team.name,
                    )
            elif not team and bundle_to_team.get(name) is not None:
                # Only remove ownership if a team was previously associated; stored bundles with
                # no team already map to None in bundle_to_team.
                # Remove team association
                self.log.warning(
                    "Removing ownership of team '%s' from Dag bundle '%s'", bundle_to_team[name], name
                )
                _set_bundle_team(bundle, None, session=session)

        self._pending_template_updates = pending_templates
        if not deactivate_missing:
            # This process only owns a subset of the bundles, so the remaining stored
            # bundles may well be owned by another dag-processor. Leave them alone.
            return False

        deactivated = False
        for name, bundle in stored.items():
            if bundle.active is False and bundle_instances is not None:
                continue
            bundle.active = False
            # Unconditional: another processor may have added a team after ``bundle.teams`` was loaded.
            _set_bundle_team(bundle, None, session=session)
            deactivated = True
            self.log.warning("Dag bundle %s is no longer found in config and has been disabled", name)
        if bundle_instances is None and stored:
            # Startup also repairs errors left by a processor that stopped after deactivation.
            from airflow.models.errors import ParseImportError

            session.flush()
            session.execute(delete(ParseImportError).where(ParseImportError.bundle_name.in_(stored)))
        return bundle_instances is not None and deactivated

    def reassign_dags_with_unconfigured_bundles(self) -> int:
        """
        Reassign Dags pointing at unconfigured bundles to a configured one.

        Side effect of the ``0082_3_1_0_make_bundle_name_not_nullable``
        migration (#63323): legacy rows get ``bundle_name='dags-folder'``
        and NULL ``relative_fileloc``, which raises ``Requested bundle
        '{name}' is not configured.`` at trigger time when the deployment
        uses a custom bundle.

        Each legacy-candidate row (NULL ``relative_fileloc`` and no
        ``DagVersion``) is routed to the most-specific configured bundle
        whose path contains its ``fileloc``, writing ``relative_fileloc``
        atomically. Rows whose ``fileloc`` is under no configured bundle
        are left untouched -- writing ``bundle_name`` without a verified
        ``relative_fileloc`` would produce a row task workers cannot
        execute -- and instead self-heal via the normal staleness
        lifecycle: ``sync_bundles_to_db`` deactivates the old bundle, the
        stale-scan marks the row stale, and the next successful parse
        from any configured bundle resets everything via
        ``update_dag_parsing_results_in_db``. No manual ``airflow dags
        reserialize`` is required.

        Multi-team-safe because a bundle path belongs to at most one team.
        Each chunk runs in its own internally-owned transaction so the
        row-lock window stays bounded and no caller-provided session is
        committed.

        :return: Number of Dags reassigned.
        """
        # Import here to avoid circular import
        # (manager -> dag -> dagrun -> taskinstance -> dag_version -> manager)
        from airflow.models.dag import DagModel
        from airflow.models.dag_version import DagVersion

        # Fast-skip once any 3.x parse cycle has run. DagVersion is written
        # only by the parse path, and that path overwrites both bundle_name
        # and relative_fileloc on every parse (see
        # ``DagModelOperation.update_dags``), so any legacy row whose file
        # is under a configured bundle self-heals at the next parse and any
        # row whose file is under no configured bundle self-heals via the
        # staleness lifecycle -- reassign has no work the parse path will
        # not do itself. The probe is an index hit on dag_version's PK
        # vs. a sequential scan of dag (no index on relative_fileloc).
        with create_session() as session:
            if session.scalar(select(DagVersion.id).limit(1)) is not None:
                return 0

            if not (active_bundle_paths := self._resolve_active_bundle_paths(session=session)):
                self.log.info(
                    "No active Dag bundles with resolvable paths; skipping reassignment of Dags "
                    "with unconfigured bundles."
                )
                return 0

        # Chunked UPDATEs ordered by (bundle_name, dag_id), one transaction per
        # chunk; repaired rows drop out of the predicate because writing
        # relative_fileloc makes the IS NULL clause false. Scanning in
        # bundle_name order groups the movements log by source bundle without
        # a Python-side re-sort.
        #
        # Legacy-candidate predicate (rows never parsed in 3.x): NULL
        # relative_fileloc (the 0082 migration leaves it NULL) AND NOT EXISTS
        # DagVersion (the parse path writes DagModel.bundle_name before the
        # DagVersion). Equivalent under that invariant; both stated as
        # defense in depth and repeated on the UPDATE itself as a CAS guard
        # so a concurrent parser write wins the race.
        movements: dict[tuple[str | None, str], int] = defaultdict(int)
        total_reassigned = 0
        total_backfilled = 0
        total_skipped = 0
        last_seen: tuple[str, str] | None = None

        while True:
            with create_session() as session:
                query = (
                    select(DagModel.dag_id, DagModel.bundle_name, DagModel.fileloc)
                    .where(
                        DagModel.relative_fileloc.is_(None),
                        ~exists().where(DagVersion.dag_id == DagModel.dag_id),
                    )
                    .order_by(DagModel.bundle_name, DagModel.dag_id)
                    .limit(_REASSIGN_BATCH_SIZE)
                )
                if last_seen is not None:
                    last_bundle, last_dag_id = last_seen
                    query = query.where(
                        or_(
                            DagModel.bundle_name > last_bundle,
                            and_(DagModel.bundle_name == last_bundle, DagModel.dag_id > last_dag_id),
                        )
                    )

                if not (chunk := session.execute(query).all()):
                    break
                last_seen = (chunk[-1].bundle_name, chunk[-1].dag_id)

            # Route every legacy row by fileloc, not just those on
            # unconfigured bundles, so a migration-assigned dags-folder
            # row whose file lives under a different configured bundle
            # gets relocated instead of stranded. Classify as skip
            # (no match), backfill (match == current bundle), or
            # reassign (match != current bundle).
            chunk_updates: list[tuple[str, str | None, str, str]] = []
            for row in chunk:
                match = (
                    _guess_best_bundle_for_fileloc(row.fileloc, active_bundle_paths) if row.fileloc else None
                )
                if match is None:
                    total_skipped += 1
                    continue
                target, relative = match
                chunk_updates.append((row.dag_id, row.bundle_name, target, relative))

            if not chunk_updates:
                continue

            with create_session() as session:
                # create_session commits on context exit, bounding the
                # row-lock window to one chunk.
                for dag_id, prev_bundle, target, relative in chunk_updates:
                    result = cast(
                        "CursorResult",
                        session.execute(
                            update(DagModel)
                            .where(
                                DagModel.dag_id == dag_id,
                                DagModel.relative_fileloc.is_(None),
                                ~exists().where(DagVersion.dag_id == DagModel.dag_id),
                            )
                            .values(relative_fileloc=relative, bundle_name=target)
                            .execution_options(synchronize_session=False)
                        ),
                    )

                    if result.rowcount:
                        # Rowcount is the source of truth for whether the CAS actually fired
                        if target == prev_bundle:
                            total_backfilled += 1
                        else:
                            movements[(prev_bundle, target)] += 1
                            total_reassigned += 1
                    else:
                        self.log.debug("Skipping repair for Dag '%s': lost race to parser.", dag_id)

        for (prev, target), n in movements.items():
            self.log.info(
                "Reassigning %d Dag(s) from bundle '%s' to '%s'",
                n,
                prev,
                target,
            )

        if total_backfilled:
            self.log.info("Backfilled relative_fileloc for %d legacy Dag(s).", total_backfilled)

        if total_skipped:
            self.log.warning(
                "Skipped %d legacy Dag(s) whose fileloc is not under any configured bundle; "
                "triggering them will keep raising \"Requested bundle '{name}' is not configured.\" "
                "until a bundle whose path contains the fileloc is added to "
                "dag_bundle_config_list. The next parse will then restore them automatically, "
                "or run `airflow dags reserialize` to force the parse path to rewrite "
                "bundle_name and relative_fileloc immediately.",
                total_skipped,
            )

        return total_reassigned

    def _resolve_active_bundle_paths(self, *, session: Session) -> dict[str, Path]:
        """
        Return paths for configured-and-active bundles.

        A bundle is "configured-and-active" when it is both in the manager's
        config and persisted as ``active=True`` in ``dag_bundle`` -- bundles
        missing from ``dag_bundle`` are excluded so they can't trigger an FK
        violation if used as a reassignment target.

        The returned dict is ``{name: path}`` ordered by path length descending
        so the most specific bundle wins in ``_guess_best_bundle_for_fileloc``.
        """
        active_db_names = set(
            session.scalars(select(DagBundleModel.name).where(DagBundleModel.active.is_(True)))
        )

        active_bundle_paths: dict[str, Path] = {}
        for bundle in self.get_all_dag_bundles():
            if bundle.name not in active_db_names:
                continue
            active_bundle_paths[bundle.name] = bundle.path

        return dict(sorted(active_bundle_paths.items(), key=lambda item: len(str(item[1])), reverse=True))

    @staticmethod
    def _extract_template_params(bundle_instance: BaseDagBundle) -> dict:
        """
        Extract template parameters from a bundle instance's view_url_template method.

        :param bundle_instance: The bundle instance to extract parameters from
        :return: Dictionary of template parameters
        """
        import re

        params: dict[str, str] = {}
        template = bundle_instance.view_url_template()

        if not template:
            return params

        # Extract template placeholders using regex
        # This matches {placeholder} patterns in the template
        PLACEHOLDER_PATTERN = re.compile(r"\{([^}]+)\}")
        placeholders = PLACEHOLDER_PATTERN.findall(template)

        # Extract values for each placeholder found in the template
        for placeholder in placeholders:
            field_value = getattr(bundle_instance, placeholder, None)
            if field_value:
                params[placeholder] = field_value

        return params

    def _get_bundle_config(self, name: str) -> _InternalBundleConfig:
        if (cfg_bundle := self._bundle_config.get(name)) is not None:
            return cfg_bundle
        if self._bundle_names is None or name in self._bundle_names:
            # A bundle added after this manager loaded resolves without being adopted, so that the
            # Dag processor adopts it only after writing it to the database.
            if (config := _get_bundle_config_source().find_loadable(name)) is not None:
                return _build_internal_bundle_config(config)
        raise ValueError(f"Requested bundle '{name}' is not configured.")

    def get_bundle_parse_context(self, name: str) -> BundleParseContext | None:
        """Return parse settings from the adopted list without polling the configuration source."""
        return _get_bundle_config_source().build_parse_context(name, lookup=self._snapshot.configs.get)

    def get_bundle(
        self, name: str, version: str | None = None, version_data: dict[str, Any] | None = None
    ) -> BaseDagBundle:
        """
        Get a DAG bundle by name.

        :param name: The name of the DAG bundle.
        :param version: The version of the DAG bundle you need (optional). If not provided, ``tracking_ref`` will be used instead.
        :param version_data: Optional structured data associated with this version (e.g., S3 manifest).

        :return: The DAG bundle.
        """
        cfg_bundle = self._get_bundle_config(name)
        with self._bundle_context(name):
            return cfg_bundle.bundle_class(
                name=name, version=version, version_data=version_data, **cfg_bundle.kwargs
            )

    @classmethod
    def is_bundle_configured(cls, name: str) -> bool:
        """
        Return whether *name* is a configured Dag bundle.

        Deliberately reads configured names only: a caller validating a bundle name
        must not depend on every *other* configured bundle's class being importable.
        """
        return name in get_configured_bundle_names()

    def get_all_dag_bundles(self) -> Iterable[BaseDagBundle]:
        """
        Get all DAG bundles.

        :return: list of DAG bundles.
        """
        for name, cfg in self._bundle_config.items():
            try:
                with self._bundle_context(name):
                    bundle = cfg.bundle_class(name=name, version=None, **cfg.kwargs)
                yield bundle
            except Exception as e:
                self.log.exception("Error creating bundle '%s': %s", name, e)
                # Skip this bundle and continue with others
                continue

    def refresh(self) -> None:
        """Refresh this manager's bundle configuration from the process source when due."""
        # The Dag processor adopts a list only after writing it to the database, so a bundle the
        # database rejected, such as one with a missing team, can still be corrected.
        source = _get_bundle_config_source()
        source.refresh(self._snapshot)
        snapshot = source.loadable()
        if (changed := _find_changed_bundle(self._snapshot, snapshot)) is not None:
            self.log.warning("%s", _bundle_definition_changed(changed))
            return
        self._set_config(snapshot)

    def get_all_bundle_names(self) -> Iterable[str]:
        """
        Get all bundle names.

        :return: sorted list of bundle names.
        """
        return sorted(self._bundle_config.keys())

    def view_url(self, name: str, version: str | None = None) -> str | None:
        warnings.warn(
            "The 'view_url' method is deprecated and will be removed when providers "
            "have Airflow 3.1 as the minimum supported version. "
            "Use DagBundleModel.render_url() instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        bundle = self.get_bundle(name, version)
        return bundle.view_url(version=version)

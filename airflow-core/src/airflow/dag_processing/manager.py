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
"""Processes DAGs."""

from __future__ import annotations

import functools
import gc
import inspect
import json
import logging
import math
import os
import random
import selectors
import signal
import sys
import time
import traceback
from collections import Counter, OrderedDict, defaultdict, deque
from contextlib import AbstractContextManager, nullcontext
from copy import copy, deepcopy
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from operator import attrgetter, itemgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, cast
from uuid import UUID

import attrs
import httpx2
import structlog
from pydantic import ValidationError
from sqlalchemy import delete, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import load_only
from tabulate import tabulate
from uuid6 import uuid7

from airflow._shared.observability.metrics import stats
from airflow._shared.observability.metrics.stats import normalize_name_for_stats
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    MAX_PUBLICATION_BYTES,
    DagBundleInventoryBody,
    DagParseResultBody,
    ParseSourceCode,
    ParseWarning,
)
from airflow.api_fastapi.execution_api.datamodels.job import FILELOC_MAX_LENGTH, DagParseTokenBody
from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI
from airflow.configuration import conf
from airflow.dag_processing import DagProcessorRegistrationRetired
from airflow.dag_processing.bundles.base import (
    DagBundleRefreshError,
    unpack_bundle_version,
)
from airflow.dag_processing.bundles.manager import (
    DagBundlesManager,
    _get_bundle_config_source,
)
from airflow.dag_processing.claims import get_available_work_filter
from airflow.dag_processing.collection import is_source_discovery_failed, update_dag_parsing_results_in_db
from airflow.dag_processing.importer_routing import get_claiming_importer
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.processor import (
    BaseDagFileProcessorProcess,
    DagFileParsingResult,
    DagFileProcessorProcess,
    DagParseSource,
)
from airflow.dag_processing.requested_work import (
    DatabaseRequestedWorkSource,
    RequestedWorkSource,
    get_callback_target,
)
from airflow.dag_processing.timeouts import API_SEND_BUDGET_SECONDS, get_job_heartbeat_timeout
from airflow.listeners.listener import get_listener_manager
from airflow.models.asset import remove_references_to_deleted_dags
from airflow.models.dag import DagModel
from airflow.models.dagbag import DagPriorityParsingRequest
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagwarning import DagWarning
from airflow.models.db_callback_request import DbCallbackRequest
from airflow.models.errors import ParseImportError
from airflow.observability.metrics import stats_utils
from airflow.sdk import SecretCache
from airflow.sdk.execution_time import task_runner
from airflow.sdk.importers import (
    DagImporterRegistry,
    DagImportError,
    get_importer_registry,
)
from airflow.sdk.log import init_log_file, logging_processors
from airflow.secrets.cache import SecretCache as ServerSecretCache
from airflow.typing_compat import assert_never
from airflow.utils.file import find_enclosing_file
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.net import get_hostname
from airflow.utils.process_utils import (
    kill_child_processes_by_pids,
)
from airflow.utils.retries import retry_db_transaction
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.sqlalchemy import (
    is_lock_not_available_error,
    prohibit_commit,
    with_db_lock_timeout,
    with_row_locks,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Sequence
    from socket import socket

    from sqlalchemy.orm import Session

    from airflow.callbacks.callback_requests import CallbackRequest
    from airflow.dag_processing.api_client import DagProcessorAPIClient
    from airflow.dag_processing.bundles.base import BaseDagBundle
    from airflow.dag_processing.bundles.manager import _BaseBundleLifecycle
    from airflow.sdk.api.client import Client
    from airflow.sdk.coordinators._dag_importer import CoordinatorDagImporter  # noqa: SDK001
    from airflow.utils.sqlalchemy import Select

_MAX_REJECTION_REASON_LENGTH = 1024
_REJECTED_CONTENT_REASONS = frozenset({"dag_owned_by_another_bundle", "plugin_not_granted"})
_SOCKET_HEARTBEAT_INTERVAL_SECONDS = 1.0
_BUSY_QUEUE_RESCAN_INTERVAL_SECONDS = 5.0


class DagBundleLoadError(ValueError):
    """A bundle this processor must parse could not be constructed."""


def _is_rejected_content(status_code: int, reason: str | None) -> bool:
    """Whether the API refused a result for what it contains, so sending it again cannot succeed."""
    return status_code in (413, 422) or (status_code in (403, 409) and reason in _REJECTED_CONTENT_REASONS)


def _compute_retry_delay(attempts: int) -> float:
    """Seconds to wait after the given number of failed sends, using the Execution API retry bounds."""
    return min(
        conf.getfloat("workers", "execution_api_retry_wait_max"),
        max(conf.getfloat("workers", "execution_api_retry_wait_min"), 2 ** (attempts - 1)),
    )


def _get_api_path_error(path: str) -> str | None:
    """Return why the API cannot accept ``path`` as a bundle-relative location, or ``None`` if it can."""
    if len(path) > FILELOC_MAX_LENGTH:
        return f"Definition location exceeds {FILELOC_MAX_LENGTH} characters"
    try:
        DagParseTokenBody.validate_relative_fileloc(path)
    except ValueError as error:
        return str(error)
    return None


class BundleState(NamedTuple):
    """Persisted refresh state for a DAG bundle."""

    last_refreshed: datetime | None
    version: str | None
    revision: UUID | None = None


@attrs.define
class DagFileStat:
    """Information about single processing of one file."""

    num_dags: int = 0
    import_errors: int = 0
    last_finish_time: datetime | None = None
    last_duration: float | None = None
    run_count: int = 0
    last_num_of_db_queries: int = 0
    last_attempt_time: datetime | None = None


@attrs.define
class PendingDagPublication:
    """A completed import retained until publication succeeds or exhausts its retries."""

    body: DagParseResultBody
    stat: DagFileStat
    refresh_generation: int
    attempts: int = 0
    next_attempt_time: float = 0.0
    is_rejection_report: bool = False
    """Whether this replaces a result the API refused, so a further refusal is final."""


@attrs.define
class PendingBundleInventory:
    """A bundle listing retained until the API accepts it; the bundle's files wait for its revision."""

    body: DagBundleInventoryBody
    found_files: set[DagFileInfo]
    source: DagParseSource
    attempts: int = 0
    next_attempt_time: float = 0.0


@dataclass(frozen=True)
class DagFileInfo:
    """Information about a DAG file."""

    rel_path: Path
    bundle_name: str
    bundle_path: Path | None = field(compare=False, default=None)
    bundle_version: str | None = None
    definition_locs: frozenset[str] = field(compare=False, default=frozenset())

    @property
    def absolute_path(self) -> Path:
        if not self.bundle_path:
            raise ValueError("bundle_path not set")
        return self.bundle_path / self.rel_path

    @property
    def presence_key(self) -> tuple[str, Path]:
        """Return the stable file identity used for presence checks."""
        return self.bundle_name, self.rel_path

    @property
    def normalized_file_path_for_stats(self) -> str:
        """Return the relative file path normalized for use in stats tags."""
        return normalize_name_for_stats(str(self.rel_path), log_warning=False)


@dataclass(frozen=True)
class DagBundleDiscoveryResult:
    """Files and failed sources observed in one bundle listing."""

    files: set[DagFileInfo]
    failed_sources: frozenset[str] = frozenset()


def _config_int_factory(section: str, key: str):
    return functools.partial(conf.getint, section, key)


def _config_bool_factory(section: str, key: str):
    return functools.partial(conf.getboolean, section, key)


def _config_get_factory(section: str, key: str):
    return functools.partial(conf.get, section, key)


def utc_epoch() -> datetime:
    # pendulum utcnow() is not used as that sets a TimezoneInfo object
    # instead of a Timezone. This is not picklable and also creates issues
    # when using replace()
    result = datetime(1970, 1, 1)
    result = result.replace(tzinfo=timezone.utc)

    return result


class _StubSelector(selectors.BaseSelector):
    """
    Stub to stand in until the real selector is created.

    This is used in DagFileProcessorManager to keep Mypy happy, and emit a
    slightly better error message than TypeError (if None is used) if a
    contributor accidentally initializes a selector in a wrong place in the
    future.

    Some selectors do not work well in daemon mode after fork (exact reason
    unknown; it's CPython internal). This stub allows us to delay creating a
    selector until after forking and work around the issue.
    """

    def __getattribute__(self, name):
        raise RuntimeError("Selector not initialized")

    def register(self, fileobj, events, data=None): ...
    def unregister(self, fileobj): ...
    def select(self, timeout=None): ...
    def get_map(self): ...


@attrs.define(kw_only=True)
class DagFileProcessorManager(LoggingMixin):
    """
    Manage processes responsible for parsing DAGs.

    Given a list of DAG definition files, this kicks off several processors
    in parallel to process them and put the results to a multiprocessing.Queue
    for DagFileProcessorAgent to harvest. The parallelism is limited and as the
    processors finish, more are launched. The files are processed over and
    over again, but no more often than the specified interval.

    :param max_runs: The number of times to parse each file. -1 for unlimited.
    :param bundle_names_to_parse: List of bundle names to parse. If None, all bundles are parsed.
    :param processor_timeout: How long to wait before timing out a DAG file processor
    """

    max_runs: int
    bundle_names_to_parse: list[str] | None = None
    processor_timeout: float = attrs.field(
        factory=_config_int_factory("dag_processor", "dag_file_processor_timeout")
    )
    selector: selectors.BaseSelector = attrs.field(factory=_StubSelector)

    _parallelism: int = attrs.field(factory=_config_int_factory("dag_processor", "parsing_processes"))

    parsing_cleanup_interval: float = attrs.field(
        factory=_config_int_factory("scheduler", "parsing_cleanup_interval")
    )
    stale_bundle_cleanup_interval: float = attrs.field(
        factory=_config_int_factory("dag_processor", "stale_bundle_cleanup_interval")
    )
    _file_process_interval: float = attrs.field(
        factory=_config_int_factory("dag_processor", "min_file_process_interval")
    )
    stale_dag_threshold: float = attrs.field(
        factory=_config_int_factory("dag_processor", "stale_dag_threshold")
    )

    _last_deactivate_stale_dags_time: float = attrs.field(default=0, init=False)
    _last_stale_bundle_cleanup_time: float = attrs.field(default=0, init=False)
    print_stats_interval: float = attrs.field(
        factory=_config_int_factory("dag_processor", "print_stats_interval")
    )
    last_stat_print_time: float = attrs.field(default=0, init=False)

    heartbeat: Callable[[], None] = attrs.field(default=lambda: None)
    """An overridable heartbeat called once every time around the loop"""

    _file_queue: OrderedDict[DagFileInfo, None] = attrs.field(factory=OrderedDict, init=False)
    _next_busy_queue_scan: float = attrs.field(default=0, init=False)
    _draining: bool = attrs.field(default=False, init=False)
    """Set once a finite run has finished parsing; see :meth:`_is_draining`."""
    _exit_requested: bool = attrs.field(default=False, init=False)
    """Set by :meth:`_exit_gracefully`, whose ``SystemExit`` pydantic can wrap into an ordinary exception."""
    _orphaned_callback_attempts: set[UUID] = attrs.field(factory=set, init=False)
    """Callback attempts left running after their file was removed, whose results must not restore its stats."""
    _priority_files: set[DagFileInfo] = attrs.field(factory=set, init=False)
    _files_awaiting_source: dict[DagFileInfo, None] = attrs.field(factory=dict, init=False)
    """Files deferred while other bundles continue to refill the dispatch queue."""
    _reported_waiting_bundles: set[str] = attrs.field(factory=set, init=False)
    _file_stats: dict[DagFileInfo, DagFileStat] = attrs.field(
        factory=lambda: defaultdict(DagFileStat), init=False
    )
    _present_file_keys: set[tuple[str, Path]] = attrs.field(factory=set, init=False)
    """Presence keys of the files in the latest bundle listings, each of which a finite run must parse."""
    _missing_file_keys: set[tuple[str, Path]] = attrs.field(factory=set, init=False)
    """Listed files found missing since the latest listing; a finite run does not wait for them."""

    _dag_bundles: list[BaseDagBundle] = attrs.field(factory=list, init=False)
    _bundle_versions: dict[str, str | None] = attrs.field(factory=dict, init=False)
    _bundle_importer_registries: dict[str, DagImporterRegistry] = attrs.field(factory=dict, init=False)
    _bundle_parse_sources: dict[str, DagParseSource] = attrs.field(factory=dict, init=False)
    _bundle_refresh_generations: dict[str, int] = attrs.field(factory=lambda: defaultdict(int), init=False)
    _bundles_waiting_for_refresh: set[str] = attrs.field(factory=set, init=False)
    _dispatch_sequence: int = attrs.field(default=0, init=False)
    _bundles_needing_refresh: set[str] = attrs.field(factory=set, init=False)
    _bundles_needing_discovery: set[str] = attrs.field(factory=set, init=False)
    _bundles_with_refresh_errors: set[str] = attrs.field(factory=set, init=False)
    _bundle_refresh_retry_at: dict[str, float] = attrs.field(factory=dict, init=False)
    """Monotonic retry deadlines for bundles whose failed refresh or listing left a usable source."""
    _bundle_failed_sources: dict[str, frozenset[str]] = attrs.field(factory=dict, init=False)
    _multi_team: bool = attrs.field(factory=lambda: conf.getboolean("core", "multi_team"), init=False)
    _bundle_name_to_team_name: dict[str, str | None] = attrs.field(factory=dict, init=False)

    _processors: dict[DagFileInfo, BaseDagFileProcessorProcess] = attrs.field(factory=dict, init=False)
    _pending_publications: dict[DagFileInfo, PendingDagPublication] = attrs.field(factory=dict, init=False)
    _pending_inventories: dict[str, PendingBundleInventory] = attrs.field(factory=dict, init=False)
    _conflicted_inventory_bundles: set[str] = attrs.field(factory=set, init=False)
    """Bundles whose inventory lost a revision race; a finite run waits for the relisting this requests."""
    _bundle_inventory_retry_times: dict[str, float] = attrs.field(factory=dict, init=False)
    _bundle_listing_retry_delays: dict[str, float] = attrs.field(factory=dict, init=False)
    _bundles_missing_from_catalog: set[str] = attrs.field(factory=set, init=False)
    _catalog_retry_at: float = attrs.field(default=0.0, init=False)
    _has_read_catalog: bool = attrs.field(default=False, init=False)

    _parsing_start_time: float | None = attrs.field(default=None, init=False)
    _num_run: int = attrs.field(default=0, init=False)

    _callback_to_execute: dict[DagFileInfo, list[CallbackRequest]] = attrs.field(
        factory=lambda: defaultdict(list), init=False
    )

    max_callbacks_per_loop: int = attrs.field(
        factory=_config_int_factory("dag_processor", "max_callbacks_per_loop")
    )

    base_log_dir: str = attrs.field(
        factory=_config_get_factory("logging", "dag_processor_child_process_log_directory")
    )
    _latest_log_symlink_date: datetime = attrs.field(factory=datetime.today, init=False)

    bundle_refresh_check_interval: int = attrs.field(
        factory=_config_int_factory("dag_processor", "bundle_refresh_check_interval")
    )
    _bundles_last_refreshed: float = attrs.field(default=-math.inf, init=False)
    """Last time we checked if any bundles are ready to be refreshed; the first check is due at once."""
    _force_refresh_bundles: set[str] = attrs.field(factory=set, init=False)
    """List of bundles that need to be force refreshed in the next loop"""

    _file_parsing_sort_mode: str = attrs.field(
        factory=_config_get_factory("dag_processor", "file_parsing_sort_mode")
    )

    dag_discovery_safe_mode: bool = attrs.field(
        factory=_config_bool_factory("core", "dag_discovery_safe_mode")
    )
    """Resolved once per process so file discovery and the deactivation scan use the same value."""

    api_client: DagProcessorAPIClient | None = None
    """
    Registered HTTP client for this manager's API requests, used instead of the in-process API.

    Bundle credentials and parse-time requests then go through it, on behalf of the bundle they are for.
    """

    work_source: RequestedWorkSource = attrs.field(
        default=attrs.Factory(lambda self: self._create_database_work_source(), takes_self=True)
    )

    _api_server: InProcessExecutionAPI | None = attrs.field(init=False, default=None)
    """In-process API server, created only when there is no :attr:`api_client`."""

    def register_exit_signals(self):
        """Register signals that stop child processes."""
        signal.signal(signal.SIGINT, self._exit_gracefully)
        signal.signal(signal.SIGTERM, self._exit_gracefully)
        # So that we ignore the debug dump signal, making it easier to send
        signal.signal(signal.SIGUSR2, signal.SIG_IGN)

    def _get_team_names(self, bundle_names: Collection[str]) -> dict[str, str | None]:
        if not self._multi_team or not bundle_names:
            return {}
        missing = [name for name in bundle_names if name not in self._bundle_name_to_team_name]
        if missing:
            try:
                if self.api_client is not None:
                    queried = {bundle.name: bundle.team_name for bundle in self.api_client.get_bundles()}
                else:
                    queried = DagBundleModel.get_team_names(missing)
            except httpx2.HTTPError:
                # Team names only tag metrics, so parsing continues and the lookup is retried later.
                self.log.warning("Unable to look up the teams of bundles %s; retrying later", missing)
            else:
                for name in missing:
                    self._bundle_name_to_team_name[name] = queried.get(name)
        return {name: self._bundle_name_to_team_name.get(name) for name in bundle_names}

    def _get_team_name(self, bundle_name: str) -> str | None:
        return self._get_team_names({bundle_name}).get(bundle_name)

    def _exit_gracefully(self, signum, frame):
        """Unwind to ``DagProcessorJobRunner._execute``, which stops Dag file processors on exit."""
        self._exit_requested = True
        self.log.info("Exiting gracefully upon receiving signal %s", signum)
        self.log.debug("Current Stacktrace is: %s", "\n".join(map(str, inspect.stack())))
        # The signal can interrupt an API request made with a parse credential. Acknowledgments sent
        # from here would carry that credential, be refused, and the callbacks would be delivered again.
        sys.exit(os.EX_OK)

    def _exit_if_requested(self) -> None:
        """Finish an exit whose ``SystemExit`` an exception handler swallowed, before more work is started."""
        if self._exit_requested:
            sys.exit(os.EX_OK)

    def _create_database_work_source(self) -> RequestedWorkSource:
        if self.api_client is not None:
            raise ValueError("A manager with an api_client needs a work_source that claims work through it")
        return DatabaseRequestedWorkSource(self._claim_priority_files, self._fetch_callbacks_from_db)

    def _create_bundle_manager(self) -> DagBundlesManager:
        if self.api_client is None:
            return DagBundlesManager()
        return DagBundlesManager(
            bundle_names=self.bundle_names_to_parse,
            bundle_context=self.api_client.use_bundle,
        )

    def sync_bundles(self, *, deactivate_missing: bool | None = None) -> None:
        """
        Sync configured DAG bundles to the metadata database.

        :param deactivate_missing: Whether to deactivate catalog entries for bundles missing from this
            configuration. By default, only a processor that parses every configured bundle deactivates them.
        """
        if self.api_client is not None:
            provisioned = {bundle.name for bundle in self.api_client.get_bundles(retry=True)}
            configured = set(self.bundle_names_to_parse or self._dag_bundle_manager.get_all_bundle_names())
            if missing := configured - provisioned:
                raise ValueError(
                    f"Bundles must be provisioned before starting the processor: {sorted(missing)}"
                )
            return
        # When this processor only parses a subset of bundles, it does not see the full
        # bundle configuration and must not deactivate bundles owned by other processors.
        if deactivate_missing is None:
            deactivate_missing = not self.bundle_names_to_parse
        dag_bundle_manager = self._dag_bundle_manager
        dag_bundle_manager.sync_bundles_to_db(deactivate_missing=deactivate_missing)
        # Best-effort legacy repair: a failure here must not crash DFP startup.
        # Affected Dags self-heal on the next successful parse.
        try:
            dag_bundle_manager.reassign_dags_with_unconfigured_bundles()
        except Exception:
            self.log.exception("Failed to reassign Dags with unconfigured bundles during startup")

    @functools.cached_property
    def _dag_bundle_manager(self) -> DagBundlesManager:
        return self._create_bundle_manager()

    @functools.cached_property
    def _bundle_lifecycle(self) -> _BaseBundleLifecycle:
        return _get_bundle_config_source().lifecycle_class(self)

    def get_all_bundles(self) -> list[BaseDagBundle]:
        """Return configured DAG bundles filtered by ``bundle_names_to_parse`` if provided."""
        return list(self._dag_bundle_manager.get_all_dag_bundles())

    def run(self):
        """
        Use multiple processes to parse and generate tasks for the DAGs in parallel.

        By processing them in separate processes, we can get parallelism and isolation
        from potentially harmful user code.
        """
        try:
            self.before_run()
            # Startup may wait for the API to come back; the parsing loop must not sleep between retries.
            with nullcontext() if self.api_client is None else self.api_client.use_immediate_retries():
                return self._run_parsing_loop()
        except Exception:
            if self._exit_requested:
                sys.exit(os.EX_OK)
            raise
        finally:
            self.after_run()

    def before_run(self) -> None:
        """Set up state required before the parsing loop starts. Default implementation; override to customize."""
        if self.api_client is None:
            self.prepare_server_process_context()
        else:
            self._bundle_lifecycle.check_http_supported()
            self.prepare_api_secrets_context(self.api_client)
        self.prepare_process_context()
        self.register_exit_signals()
        self.log.info("Processing files using up to %s processes at a time ", self._parallelism)
        self.log.info("Process each file at most once every %s seconds", self._file_process_interval)
        # An API-mode Job ends after job_heartbeat_timeout, and its health file is first written here.
        self.heartbeat()
        self.prepare_bundles()
        self._symlink_latest_log_directory()
        self.warm_importers()
        # To prevent COW in forked process parsing dag file
        gc.freeze()

    def after_run(self) -> None:
        """Tear down state after the parsing loop exits. Default implementation; override to customize."""
        if self.api_client is None:
            return
        # Runtime API-client imports stay local so managers using the in-process API do not load it.
        from airflow.dag_processing.api_client import DagProcessorSecretsComms

        if isinstance(getattr(task_runner, "SUPERVISOR_COMMS", None), DagProcessorSecretsComms):
            del task_runner.SUPERVISOR_COMMS

    def _get_importer_registry(self, bundle_name: str) -> DagImporterRegistry:
        if bundle_name in self._bundle_importer_registries:
            return self._bundle_importer_registries[bundle_name]
        if (parse_context := self._dag_bundle_manager.get_bundle_parse_context(bundle_name)) is None:
            return get_importer_registry(bundle_name)
        registry = DagImporterRegistry.from_config(
            bundle_name=bundle_name, bundle_importers=parse_context.importers
        )
        self._bundle_importer_registries[bundle_name] = registry
        return registry

    def _get_claiming_importer(
        self, path: str | os.PathLike[str], bundle_name: str
    ) -> CoordinatorDagImporter | None:
        try:
            registry = self._get_importer_registry(bundle_name)
        except Exception:
            self.log.exception("Cannot load the Dag importer for %s in bundle %s", path, bundle_name)
            return None
        return get_claiming_importer(path, bundle_name, registry=registry)

    def warm_importers(self) -> None:
        """Build each bundle's Dag importers, so parse processes forked later share them."""
        for bundle in self._dag_bundles:
            self.heartbeat()
            try:
                with self._use_bundle(bundle.name):
                    self._get_importer_registry(bundle.name).warm_importers()
            except Exception:
                # The importer fails again when the bundle is listed, which reports it per refresh.
                self.log.exception("Error loading Dag importers for bundle %s", bundle.name)

    def prepare_server_process_context(self) -> None:
        """
        Mark this process as running in "server" context so MetastoreBackend is available.

        Called only without an HTTP client; API mode uses ``prepare_api_secrets_context`` instead.
        """
        # TODO: Temporary until AIP-92 removes DB access from DagProcessorManager.
        # The manager needs MetastoreBackend to retrieve connections from the database
        # during bundle initialization (e.g., GitDagBundle.__init__ → GitHook needs git credentials).
        # This marks the manager as "server" context so ensure_secrets_backend_loaded() provides
        # MetastoreBackend instead of falling back to EnvironmentVariablesBackend only.
        # Child parser processes explicitly override this by setting _AIRFLOW_PROCESS_CONTEXT=client
        # in _parse_file_entrypoint() to prevent inheriting server privileges.
        # Related: https://github.com/apache/airflow/pull/57459
        os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "server"

    def prepare_api_secrets_context(self, api_client: DagProcessorAPIClient) -> None:
        """
        Resolve this process's own connection and variable lookups through ``api_client``.

        Bundle code runs in this process, for example a Git bundle reading its connection. Its secret
        lookups use the API. Python parse processes replace
        ``SUPERVISOR_COMMS`` with their own channel before running any Dag code.
        """
        # Runtime API-client imports stay local so managers using the in-process API do not load it.
        from airflow.dag_processing.api_client import DagProcessorSecretsComms

        # Cache keys do not carry the bundle identity used to authorize these requests.
        SecretCache.reset()
        ServerSecretCache.reset()
        os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "client"
        task_runner.SUPERVISOR_COMMS = DagProcessorSecretsComms(api_client)  # type: ignore[assignment]

    def _use_bundle(self, bundle_name: str) -> AbstractContextManager[object]:
        """Make API requests on behalf of the bundle; a no-op with the in-process API."""
        if self.api_client is None:
            return nullcontext()
        return self.api_client.use_bundle(bundle_name)

    def prepare_process_context(self) -> None:
        """Initialize transport-neutral process state (selector, stats) before the parsing loop starts."""
        # Initialization is delayed until here to avoid fork issues in some
        # selector implementations. Also see _StubSelector documentation.
        self.selector = selectors.DefaultSelector()

        stats.initialize(
            factory=stats_utils.get_stats_factory(),
            export_legacy_names=conf.getboolean("metrics", "legacy_names_on"),
        )

    def prepare_bundles(self) -> None:
        """Sync bundle configuration to the DB and load bundles for parsing."""
        self.sync_bundles()
        self.load_dag_bundles()

    def load_dag_bundles(self) -> None:
        """Populate ``self._dag_bundles`` via ``get_all_bundles()`` (may hit the DB), filtered by ``bundle_names_to_parse``."""
        dag_bundles = self.get_all_bundles()
        requested: set[str] = set(self.bundle_names_to_parse or ())
        if self.api_client is not None:
            # The API Job registers every requested or configured bundle, so one that fails to build would go
            # unparsed. Without the API, the processor parses the bundles that loaded and logs the others.
            requested = requested or set(self._create_bundle_manager().get_all_bundle_names())
            if missing := requested.difference(bundle.name for bundle in dag_bundles):
                raise DagBundleLoadError(
                    f"Could not load requested Dag bundles: {', '.join(sorted(missing))}"
                )
        if self.bundle_names_to_parse:
            dag_bundles = [bundle for bundle in dag_bundles if bundle.name in requested]
        self._dag_bundles = dag_bundles

        for bundle in self._dag_bundles:
            self.log.info(
                "Checking for new files in bundle %s every %s seconds", bundle.name, bundle.refresh_interval
            )

    def _scan_stale_dags(self):
        """Scan and deactivate DAGs which are no longer present in files."""
        if self.api_client is not None:
            return
        now = time.monotonic()
        elapsed_time_since_refresh = now - self._last_deactivate_stale_dags_time
        if elapsed_time_since_refresh > self.parsing_cleanup_interval:
            last_parsed = {
                file_info: stat.last_finish_time
                for file_info, stat in self._file_stats.items()
                if stat.last_finish_time
            }
            self.deactivate_stale_dags(last_parsed=last_parsed)
            self._last_deactivate_stale_dags_time = time.monotonic()

    def _cleanup_stale_bundle_versions(self):
        if self.stale_bundle_cleanup_interval <= 0:
            return
        now = time.monotonic()
        elapsed_time_since_cleanup = now - self._last_stale_bundle_cleanup_time
        if elapsed_time_since_cleanup < self.stale_bundle_cleanup_interval:
            return
        try:
            self.cleanup_stale_bundle_versions()
        except Exception:
            self.log.exception("Error removing stale bundle versions")
        finally:
            self._last_stale_bundle_cleanup_time = now

    def cleanup_stale_bundle_versions(self) -> None:
        """Clean up stale DAG bundle version usage records."""
        self._bundle_lifecycle.remove_stale_bundle_versions()

    @provide_session
    def deactivate_stale_dags(
        self,
        last_parsed: dict[DagFileInfo, datetime | None],
        *,
        session: Session = NEW_SESSION,
    ):
        """Detect and deactivate DAGs which are no longer present in files."""
        to_deactivate = set()
        inactive_bundles = set(
            session.scalars(select(DagBundleModel.name).where(DagBundleModel.active.is_(False))).all()
        )
        query = select(
            DagModel.dag_id,
            DagModel.bundle_name,
            DagModel.fileloc,
            DagModel.last_parsed_time,
            DagModel.relative_fileloc,
        ).where(~DagModel.is_stale)
        dags_parsed = session.execute(query)

        stuck_legacy_rows = 0
        for dag in dags_parsed:
            if dag.bundle_name in inactive_bundles:
                continue
            # A Dag upgraded from Airflow 2.x can still have a NULL relative_fileloc:
            # the 0082 migration adds the column as nullable, and the startup repair
            # in DagBundlesManager only backfills it when the Dag's fileloc resolves to
            # a configured bundle. Rows whose fileloc matches no bundle stay NULL, so
            # the time-based stale check below would build Path(None) and crash. Skip
            # them here and count them so the total is surfaced after the loop.
            # See https://github.com/apache/airflow/issues/63323.
            if dag.relative_fileloc is None:
                stuck_legacy_rows += 1
                continue
            # When the Dag's last_parsed_time is more than the stale_dag_threshold older than the
            # Dag file's last_finish_time, the Dag is considered stale as has apparently been removed from the file,
            # This is especially relevant for Dag files that generate Dags in a dynamic manner.
            rel_path = Path(dag.relative_fileloc)
            # A Dag nested in a container (``archive.zip/sub/dag.py``) is parsed under the container.
            last_finish_time = next(
                (
                    last_parsed[file_info]
                    for candidate in (rel_path, *rel_path.parents)
                    if (file_info := DagFileInfo(rel_path=candidate, bundle_name=dag.bundle_name))
                    in last_parsed
                ),
                None,
            )
            if last_finish_time:
                if dag.last_parsed_time + timedelta(seconds=self.stale_dag_threshold) < last_finish_time:
                    self.log.info(
                        "Deactivating stale DAG %s. Not parsed for %s seconds (last parsed: %s).",
                        dag.dag_id,
                        int((last_finish_time - dag.last_parsed_time).total_seconds()),
                        dag.last_parsed_time,
                    )
                    to_deactivate.add(dag.dag_id)

        if to_deactivate:
            try:
                with with_db_lock_timeout(session=session, lock_timeout=30):
                    deactivated_dagmodel = session.execute(
                        update(DagModel)
                        .where(DagModel.dag_id.in_(to_deactivate))
                        .values(is_stale=True)
                        .execution_options(synchronize_session="fetch")
                    )
                    deactivated = getattr(deactivated_dagmodel, "rowcount", 0)
                    if deactivated:
                        self.log.info("Deactivated %i DAGs which are no longer present in file.", deactivated)
            except OperationalError as e:
                if is_lock_not_available_error(e):
                    self.log.warning(
                        "Lock not available when deactivating stale DAGs. "
                        "Skipping this iteration to prevent processor hang."
                    )
                    session.rollback()
                else:
                    raise

        if stuck_legacy_rows:
            # Surface how many legacy rows the startup repair could not route;
            # each one keeps raising "Requested bundle is not configured." until
            # a matching bundle is added to dag_bundle_config_list.
            self.log.info(
                "Skipped stale check for %d legacy Dag(s) with NULL relative_fileloc.",
                stuck_legacy_rows,
            )

    def _run_parsing_loop(self):
        # initialize cache to mutualize calls to Variable.get in DAGs
        # needs to be done before this process is forked to create the DAG parsing processes.
        if self.api_client is None:
            SecretCache.init()
            # SDK lookups and the in-process API must share the cache inherited by parsing forks.
            ServerSecretCache.share(SecretCache)

        poll_time = 0.0

        known_files: dict[str, set[DagFileInfo]] = {}

        while True:
            self._exit_if_requested()
            loop_start_time = time.monotonic()

            self.heartbeat()

            self._kill_timed_out_processors()

            self._queue_requested_files_for_parsing()

            self._service_processor_sockets(timeout=0)
            self._collect_results()
            self._refresh_dag_bundles(known_files=known_files)

            self._refill_file_queue(known_files)

            self._exit_if_requested()
            self._start_new_processes()

            self._service_processor_sockets(timeout=poll_time)

            self._collect_results()

            self._publish_pending_results()
            self.work_source.flush()
            self._exit_if_requested()
            self._add_callbacks_to_queue(self.fetch_callbacks())
            self._scan_stale_dags()
            self._cleanup_stale_bundle_versions()

            # Update number of loop iteration.
            self._num_run += 1

            self.print_stats(known_files=known_files)

            self._release_claims_of_failing_bundles_when_draining()
            if self.max_runs_reached():
                self._emit_parse_cycle_metrics_if_due()
                self.log.info(
                    "Exiting dag parsing loop as all files have been processed %s times", self.max_runs
                )
                break

            loop_duration = time.monotonic() - loop_start_time
            if loop_duration < 1:
                poll_time = 1 - loop_duration
            else:
                poll_time = 0.0

    def _service_processor_sockets(self, timeout: float | None = 1.0):
        """
        Service subprocess events by polling sockets for activity.

        This runs `select` (or a platform equivalent) to look for activity on the sockets connected to the
        parsing subprocesses, and calls the registered handler function for each socket.

        All the parsing processes socket handlers are registered into a single Selector
        """
        events = self.selector.select(timeout=timeout)
        # A request handler can wait up to [workers] execution_api_timeout for the API, so the health file is
        # refreshed between handlers, not only once per loop. Most events are log chunks, so not after each one.
        heartbeat_at = time.monotonic() + _SOCKET_HEARTBEAT_INTERVAL_SECONDS
        for key, _ in events:
            socket_handler, on_close = key.data

            # BrokenPipeError should be caught and treated as if the handler returned false, similar
            # to EOF case
            try:
                need_more = socket_handler(key.fileobj)
            except (BrokenPipeError, ConnectionResetError):
                need_more = False
            if not need_more:
                sock: socket = key.fileobj  # type: ignore[assignment]
                on_close(sock)
                sock.close()
            if time.monotonic() >= heartbeat_at:
                self.heartbeat()
                heartbeat_at = time.monotonic() + _SOCKET_HEARTBEAT_INTERVAL_SECONDS

    def _queue_requested_files_for_parsing(self) -> None:
        """Queue any files requested for parsing as requested by users via UI/API."""
        files = self.claim_priority_files()
        self._add_files_to_queue(files, mode="frontprio")
        self.request_bundle_refresh(file.bundle_name for file in files)
        if self._force_refresh_bundles:
            self.log.info("Bundles being force refreshed: %s", ", ".join(self._force_refresh_bundles))

    def claim_priority_files(self) -> list[DagFileInfo]:
        """Fetch and claim files requested for priority parsing."""
        active_attempts = {process.id for process in self._processors.values()}
        active_attempts.update(pending.body.attempt_id for pending in self._pending_publications.values())
        now = time.monotonic()
        return self.work_source.claim_priority_files(
            self._dag_bundles,
            capacity=0 if self._is_draining() else self._parallelism,
            unavailable_bundles=self._bundles_needing_refresh
            | {bundle.name for bundle in self._dag_bundles if not bundle.is_initialized}
            # A bundle whose inventory was rejected cannot dispatch until its inventory is retried.
            | {name for name, retry_at in self._bundle_inventory_retry_times.items() if now < retry_at}
            # Nor can one whose inventory publication is being retried; its claims wait without using capacity.
            | {name for name, pending in self._pending_inventories.items() if pending.attempts},
            active_attempts=active_attempts,
            inventory_sequence=self._dispatch_sequence + 1,
        )

    def request_bundle_refresh(self, bundle_names: str | Iterable[str]) -> None:
        """
        Request that the given bundles be refreshed on the next refresh tick.

        Use this from event handlers reacting to external signals to mark
        bundles as needing refresh; the next call to :meth:`_refresh_dag_bundles`
        will not skip them via :meth:`should_skip_refresh`.
        """
        if isinstance(bundle_names, str):
            self._force_refresh_bundles.add(bundle_names)
            return
        self._force_refresh_bundles.update(bundle_names)

    def should_skip_refresh(
        self,
        *,
        bundle: BaseDagBundle,
        elapsed_time_since_refresh: float,
        current_version_matches_db: bool,
        previously_seen: bool,
    ) -> bool:
        """Return ``True`` when a Dag bundle refresh should be skipped."""
        return (
            elapsed_time_since_refresh < bundle.refresh_interval
            and current_version_matches_db
            and previously_seen
            and bundle.name not in self._force_refresh_bundles
        )

    @provide_session
    def _claim_priority_files(self, *, session: Session = NEW_SESSION) -> list[DagFileInfo]:
        """Fetch priority parsing requests from the metadata database."""
        files: list[DagFileInfo] = []
        bundles = {b.name: b for b in self._dag_bundles}
        query = select(DagPriorityParsingRequest).where(
            DagPriorityParsingRequest.bundle_name.in_(bundles.keys()),
            get_available_work_filter(DagPriorityParsingRequest.processor_job_id),
        )
        requests = session.scalars(with_row_locks(query, session=session, skip_locked=True))
        for request in requests:
            bundle = bundles[request.bundle_name]
            files.append(
                DagFileInfo(
                    rel_path=Path(request.relative_fileloc), bundle_name=bundle.name, bundle_path=bundle.path
                )
            )
            session.delete(request)
        return files

    def fetch_callbacks(self) -> list[CallbackRequest]:
        """Claim callbacks only for bundles whose live source can run them."""
        limit = 0 if self._is_draining() else self.max_callbacks_per_loop
        bundles = [
            bundle
            for bundle in self._dag_bundles
            if bundle.is_initialized and self._is_live_callback_source_ready(bundle.name)
        ]
        return self.work_source.fetch_callbacks(bundles, limit=limit)

    @provide_session
    @retry_db_transaction
    def _fetch_callbacks_from_db(
        self,
        *,
        session: Session = NEW_SESSION,
    ) -> list[CallbackRequest]:
        """Claim callbacks for ready bundles, leaving the rest pending."""
        self.log.debug("Fetching callbacks from the database.")

        callback_queue: list[CallbackRequest] = []
        with prohibit_commit(session) as guard:
            # Claiming deletes rows, and preparation skips callbacks of uninitialized bundles, so defer
            # those bundles before applying the limit.
            bundle_names = [bundle.name for bundle in self._dag_bundles if bundle.is_initialized]
            if unready_bundles := [bundle.name for bundle in self._dag_bundles if not bundle.is_initialized]:
                self.log.debug("Skipping callback fetch for uninitialized bundles: %s", unready_bundles)
            query: Select[DbCallbackRequest] = with_row_locks(
                select(DbCallbackRequest)
                .where(
                    DbCallbackRequest.bundle_name.in_(bundle_names),
                    get_available_work_filter(DbCallbackRequest.processor_job_id),
                )
                .order_by(DbCallbackRequest.priority_weight.desc())
                .limit(self.max_callbacks_per_loop),
                of=DbCallbackRequest,
                session=session,
                skip_locked=True,
            )
            callbacks: Sequence[DbCallbackRequest] = [
                cb[0] if isinstance(cb, tuple) else cb for cb in session.scalars(query)
            ]
            for callback in callbacks:
                req = callback.get_callback_request()
                try:
                    callback_queue.append(req)
                    session.delete(callback)
                except Exception as e:
                    self.log.warning("Error adding callback for execution: %s, %s", callback, e)
            guard.commit()
        return callback_queue

    def prepare_callback_bundle(self, request: CallbackRequest) -> BaseDagBundle | None:
        """
        Return a usable bundle or ``None`` to skip; override for API-backed bundles.

        Reuse the loaded bundle, once initialized, for unversioned requests.
        """
        if request.bundle_version is None:
            # Reuse the scan path without fetching or checking out per callback.
            loaded = next((b for b in self._dag_bundles if b.name == request.bundle_name), None)
            if loaded is None:
                self.log.error(
                    "Bundle %s is not parsed by this processor, skipping callback", request.bundle_name
                )
                return None
            if not loaded.is_initialized:
                self.log.error("Bundle %s is not initialized, skipping callback", request.bundle_name)
                return None
            return loaded
        try:
            with self._use_bundle(request.bundle_name):
                bundle = self._dag_bundle_manager.get_bundle(
                    name=request.bundle_name,
                    version=request.bundle_version,
                    version_data=request.version_data,
                )
                if bundle.supports_versioning:
                    bundle.initialize()
        except DagProcessorRegistrationRetired:
            raise
        except Exception as error:
            if self.work_source.has_callback_claim(request):
                self.log.warning(
                    "Unable to prepare callback bundle; retrying",
                    bundle_name=request.bundle_name,
                    bundle_version=request.bundle_version,
                    target=get_callback_target(request),
                    error=str(error),
                )
            else:
                self.log.exception(
                    "Error preparing bundle %s version %s for callback, skipping",
                    request.bundle_name,
                    request.bundle_version,
                )
            return None
        return bundle

    def _add_callbacks_to_queue(self, callbacks: Iterable[CallbackRequest]) -> None:
        prepared_bundles: dict[str, BaseDagBundle | None] = {}
        for request in callbacks:
            self._add_callback_to_queue(request, prepared_bundles=prepared_bundles)

    def _add_callback_to_queue(
        self,
        request: CallbackRequest,
        *,
        prepared_bundles: dict[str, BaseDagBundle | None],
    ) -> None:
        if self._get_claiming_importer(request.filepath, request.bundle_name) is not None:
            self._log_dropped_lang_sdk_callback(request)
            self.work_source.callback_discarded(request)
            return
        if not self.work_source.is_callback_preparation_ready(request):
            return
        # The request itself can carry user-supplied run conf, so only its identifiers are logged.
        self.log.debug(
            "Queuing %s for %s (%s)", type(request).__name__, request.filepath, get_callback_target(request)
        )
        self.heartbeat()
        key = json.dumps(
            request.model_dump(mode="json", include={"bundle_name", "bundle_version", "version_data"}),
            sort_keys=True,
        )
        if key in prepared_bundles:
            bundle = prepared_bundles[key]
        else:
            bundle = self.prepare_callback_bundle(request)
            if bundle is not None or self.work_source.has_callback_claim(request):
                prepared_bundles[key] = bundle
        if bundle is None:
            self.work_source.callback_deferred(request)
            return
        file_info = DagFileInfo(
            rel_path=Path(request.filepath),
            bundle_path=bundle.path,
            bundle_name=request.bundle_name,
            bundle_version=request.bundle_version,
        )
        self._callback_to_execute[file_info].append(request)
        self.work_source.callback_queued(request)
        self._add_files_to_queue([file_info], mode="front")
        team_name = self._get_team_name(file_info.bundle_name)
        stats.incr("dag_processing.other_callback_count", tags=prune_dict({"team_name": team_name}))

    def _log_dropped_lang_sdk_callback(self, request: CallbackRequest) -> None:
        self.log.warning(
            "Dropping %s for %s (%s): Lang-SDK runtimes do not run callbacks",
            type(request).__name__,
            request.filepath,
            get_callback_target(request),
        )

    @provide_session
    def get_bundle_state(self, bundle_name: str, *, session: Session = NEW_SESSION) -> BundleState | None:
        """
        Return the persisted refresh state for a bundle.

        Returns ``None`` if the bundle has no database record.
        """
        row = session.execute(
            select(DagBundleModel.last_refreshed, DagBundleModel.version).where(
                DagBundleModel.name == bundle_name
            )
        ).one_or_none()
        if row is None:
            return None
        return BundleState(last_refreshed=row.last_refreshed, version=row.version)

    @provide_session
    def update_bundle_state(
        self,
        bundle_name: str,
        *,
        last_refreshed: datetime,
        version: str | None,
        session: Session = NEW_SESSION,
    ) -> None:
        """
        Persist the post-refresh state for a bundle.

        Always updates ``last_refreshed``. Updates ``version`` only when ``version`` is not
        ``None`` — pass ``None`` to leave the stored version unchanged (e.g. for non-versioned
        bundles or when the version did not change after a refresh).
        """
        values: dict[str, Any] = {"last_refreshed": last_refreshed}
        if version is not None:
            values["version"] = version
        session.execute(update(DagBundleModel).where(DagBundleModel.name == bundle_name).values(**values))

    def _publish_bundle_inventory(self, bundle_name: str, known_files: dict[str, set[DagFileInfo]]) -> None:
        if self.api_client is None:
            raise ValueError("Inventory publication requires an API client")
        pending = self._pending_inventories[bundle_name]
        if len(pending.body.model_dump_json().encode()) > MAX_PUBLICATION_BYTES:
            self.log.error(
                "Bundle %s inventory exceeds the %s-byte publication limit; retaining the previous inventory",
                bundle_name,
                MAX_PUBLICATION_BYTES,
            )
            self._defer_unusable_bundle_inventory(bundle_name)
            return
        # Runtime API-client imports stay local so managers using the in-process API do not load it.
        from airflow.dag_processing.api_client import get_status_code, is_transient_api_error

        try:
            receipt = self.api_client.publish_inventory(bundle_name, pending.body)
        except httpx2.HTTPError as error:
            status_code = get_status_code(error)
            if is_transient_api_error(error):
                pending.attempts += 1
                pending.next_attempt_time = time.monotonic() + _compute_retry_delay(pending.attempts)
                self.log.warning(
                    "Unable to publish inventory for %s; retrying on a later refresh", bundle_name
                )
                return
            if status_code == 409:
                del self._pending_inventories[bundle_name]
                self._conflicted_inventory_bundles.add(bundle_name)
                self.request_bundle_refresh(bundle_name)
            elif status_code == 413:
                self._defer_unusable_bundle_inventory(bundle_name)
            else:
                # The Job, its bundle grants or the API contract no longer match this processor, so a
                # resend cannot succeed; restarting registers again and reads the catalog again.
                raise
            self.log.warning(
                "Inventory publication was rejected for %s", bundle_name, status_code=status_code
            )
            return
        del self._pending_inventories[bundle_name]
        self._bundle_inventory_retry_times.pop(bundle_name, None)
        self._bundle_parse_sources[bundle_name] = attrs.evolve(
            pending.source,
            bundle_revision=receipt.revision,
            inventory_sequence=pending.body.dispatch_sequence,
        )
        self._bundle_versions[bundle_name] = pending.source.bundle_version
        self._bundle_failed_sources[bundle_name] = frozenset(pending.body.failed_sources)
        known_files[bundle_name] = pending.found_files
        priority_files = self.work_source.inventory_published(
            bundle_name,
            sequence=pending.body.dispatch_sequence,
            files=pending.body.files,
            failed_sources=pending.body.failed_sources,
            parse_files=pending.found_files,
        )
        self._add_files_to_queue(
            [
                file
                for file in priority_files
                if file not in self._file_queue and file not in self._files_awaiting_source
            ],
            mode="frontprio",
        )

    def _discard_unusable_bundle_source(self, bundle_name: str) -> None:
        self._pending_inventories.pop(bundle_name, None)
        self._conflicted_inventory_bundles.discard(bundle_name)
        self._bundle_inventory_retry_times.pop(bundle_name, None)
        self._bundle_refresh_retry_at.pop(bundle_name, None)
        self._bundle_parse_sources.pop(bundle_name, None)
        self._force_refresh_bundles.discard(bundle_name)
        self._bundles_waiting_for_refresh.discard(bundle_name)
        self._release_bundle_priority_claims(bundle_name, acknowledge=True)

    def _release_bundle_priority_claims(self, bundle_name: str, *, acknowledge: bool) -> None:
        """Release the bundle's priority claims that no active attempt holds, and dequeue their files."""
        active_attempts = {
            processor.id for file, processor in self._processors.items() if file.bundle_name == bundle_name
        }
        active_attempts.update(
            pending.body.attempt_id
            for file, pending in self._pending_publications.items()
            if file.bundle_name == bundle_name
        )
        claimed = [
            file
            for file in self._priority_files | self._file_queue.keys() | self._files_awaiting_source.keys()
            if file.bundle_name == bundle_name and self.work_source.has_priority_request(file)
        ]
        self.work_source.bundle_unusable(
            bundle_name, active_attempts=active_attempts, acknowledge=acknowledge
        )
        for file in claimed:
            if self.work_source.has_priority_request(file):
                continue
            self._priority_files.discard(file)
            self._dequeue_unneeded_file(file)

    def _release_bundle_live_source_callbacks(self, bundle_name: str) -> None:
        """Release, unacknowledged, the claims of queued callbacks that run against the bundle's live source."""
        released = 0
        for file in [
            f for f in self._callback_to_execute if f.bundle_name == bundle_name and f.bundle_version is None
        ]:
            requests = self._callback_to_execute[file]
            kept = [request for request in requests if not self.work_source.has_callback_claim(request)]
            for request in requests:
                if self.work_source.has_callback_claim(request):
                    self.work_source.callback_released(request)
                    released += 1
            if kept:
                self._callback_to_execute[file] = kept
            else:
                del self._callback_to_execute[file]
                self._dequeue_unneeded_file(file)
        if released:
            self.log.warning(
                "Releasing claimed callbacks of a bundle that has no usable source before this run ends",
                bundle_name=bundle_name,
                callbacks=released,
            )

    def _dequeue_unneeded_file(self, file: DagFileInfo) -> None:
        """Dequeue a file with no requested work left, unless it still needs an ordinary parse."""
        stat = self._file_stats.get(file)
        if not self._is_requested(file) and (
            file.presence_key not in self._present_file_keys
            or (self.max_runs >= 0 and stat is not None and stat.run_count >= self.max_runs)
        ):
            self._file_queue.pop(file, None)
            self._files_awaiting_source.pop(file, None)

    def _defer_unusable_bundle_inventory(self, bundle_name: str) -> None:
        self._discard_unusable_bundle_source(bundle_name)
        self._delay_bundle_inventory_retry(bundle_name)

    def _delay_bundle_inventory_retry(self, bundle_name: str) -> None:
        refresh_interval = next(
            (bundle.refresh_interval for bundle in self._dag_bundles if bundle.name == bundle_name),
            self.bundle_refresh_check_interval,
        )
        self._bundle_inventory_retry_times[bundle_name] = time.monotonic() + max(
            refresh_interval, self.bundle_refresh_check_interval, _compute_retry_delay(1)
        )

    def _delay_bundle_listing_retry(self, bundle_name: str, *, check_started_at: float) -> None:
        """
        Retry a failed listing soon, then double the wait up to the refresh interval while it fails.

        The wait counts from ``check_started_at``, the start of the refresh check that listed the
        bundle, because the next periodic check is timed from there too.
        """
        refresh_interval = next(
            (bundle.refresh_interval for bundle in self._dag_bundles if bundle.name == bundle_name),
            self.bundle_refresh_check_interval,
        )
        first_delay = max(self.bundle_refresh_check_interval, _compute_retry_delay(1))
        previous_delay = self._bundle_listing_retry_delays.get(bundle_name)
        delay = (
            first_delay
            if previous_delay is None
            else min(max(refresh_interval, first_delay), previous_delay * 2)
        )
        self._bundle_listing_retry_delays[bundle_name] = delay
        self._bundle_inventory_retry_times[bundle_name] = check_started_at + delay

    def _publish_pending_inventories(self, known_files: dict[str, set[DagFileInfo]]) -> bool:
        deadline = time.monotonic() + API_SEND_BUDGET_SECONDS
        attempted = False
        for bundle_name in list(self._pending_inventories):
            now = time.monotonic()
            if now >= deadline:
                break
            if now < self._pending_inventories[bundle_name].next_attempt_time:
                continue
            with self._use_bundle(bundle_name):
                self._publish_bundle_inventory(bundle_name, known_files)
            attempted = True
            if bundle_name in self._pending_inventories:
                self._pending_inventories[bundle_name] = self._pending_inventories.pop(bundle_name)
        return attempted

    def _invalidate_bundle_parse_source(self, bundle_name: str) -> None:
        # Initialization or refresh may change files even when the provider raises afterwards.
        self._bundle_refresh_generations[bundle_name] += 1
        self._bundle_parse_sources.pop(bundle_name, None)

    def _delay_draining_refresh_retry(
        self, bundle: BaseDagBundle, listed_files: Collection[DagFileInfo]
    ) -> None:
        # Retrying at every check would drain the bundle's active parses each time. Without listed
        # files nothing is parsed, so a failed first listing is still retried at the next check.
        if bundle.refresh_changes_source and listed_files:
            self._bundle_refresh_retry_at[bundle.name] = time.monotonic() + bundle.refresh_interval

    def _refresh_dag_bundles(self, known_files: dict[str, set[DagFileInfo]]):
        """Refresh DAG bundles, if required."""
        now = timezone.utcnow()

        # we don't need to check if it's time to refresh every loop - that is way too often
        next_check = self._bundles_last_refreshed + self.bundle_refresh_check_interval
        now_seconds = time.monotonic()
        periodic_check_due = now_seconds >= next_check
        due_inventories = {
            name
            for name, pending in self._pending_inventories.items()
            if now_seconds >= pending.next_attempt_time
        }
        requested_bundles = self._force_refresh_bundles | self._bundles_waiting_for_refresh
        if now_seconds < self._catalog_retry_at:
            # A requested refresh needs the catalog; wait for the next periodic read instead of every loop.
            requested_bundles = set()
        unrefreshable_bundles = self._pending_inventories.keys() | {
            name for name, retry_at in self._bundle_inventory_retry_times.items() if now_seconds < retry_at
        }
        urgent_bundles = (requested_bundles - unrefreshable_bundles) | due_inventories
        if not periodic_check_due and not urgent_bundles:
            self.log.debug(
                "Not time to check if DAG Bundles need refreshed yet - skipping. Next check in %.2f seconds",
                next_check - now_seconds,
            )
            return

        if periodic_check_due:
            self._bundles_last_refreshed = now_seconds
            self._bundle_lifecycle.reconcile(known_files=known_files)

        catalog: dict[str, BundleState] | None = None
        if self.api_client is not None and self._dag_bundles:
            try:
                bundles = self.api_client.get_bundles()
                catalog = {
                    bundle.name: BundleState(bundle.last_refreshed, bundle.version, bundle.revision)
                    for bundle in bundles
                }
                self._bundle_name_to_team_name = {bundle.name: bundle.team_name for bundle in bundles}
                missing_bundles = {bundle.name for bundle in self._dag_bundles} - catalog.keys()
                for bundle_name in sorted(missing_bundles - self._bundles_missing_from_catalog):
                    self.log.warning(
                        "Bundle missing from API catalog; parsing paused", bundle_name=bundle_name
                    )
                self._bundles_missing_from_catalog = missing_bundles
                self._catalog_retry_at = 0.0
                self._has_read_catalog = True
            except httpx2.HTTPError:
                self.log.warning("Unable to read the bundle catalog; retrying on a later refresh")
                self._catalog_retry_at = now_seconds + self.bundle_refresh_check_interval

        any_refreshed = False
        active_bundles = {
            file.bundle_name
            for file in self._processors.keys() | self._pending_publications.keys()
            if file.bundle_version is None
        }
        for bundle in self._dag_bundles:
            if not periodic_check_due and bundle.name not in urgent_bundles:
                continue
            # Bundle operations can block for minutes; an API-mode Job ends after job_heartbeat_timeout.
            self.heartbeat()
            with self._use_bundle(bundle.name):
                if catalog is not None and bundle.name not in catalog:
                    self._discard_unusable_bundle_source(bundle.name)
                    continue
                if now_seconds < self._bundle_inventory_retry_times.get(bundle.name, 0):
                    continue
                if bundle.name in self._pending_inventories:
                    # A listing still waiting for the API must be published before the bundle is listed again.
                    continue
                if self.api_client is not None and catalog is None:
                    continue
                if bundle.name not in urgent_bundles and now_seconds < self._bundle_refresh_retry_at.get(
                    bundle.name, 0
                ):
                    continue
                # TODO: AIP-66 handle errors in the case of incomplete cloning? And test this.
                #  What if the cloning/refreshing took too long(longer than the dag processor timeout)
                if not bundle.is_initialized:
                    self._invalidate_bundle_parse_source(bundle.name)
                    try:
                        bundle.initialize()
                        any_refreshed = True
                    except Exception as e:
                        self.log.exception("Error initializing bundle %s: %s", bundle.name, e)
                        if self.api_client is None:
                            self._record_bundle_refresh_error(bundle.name, traceback.format_exc())
                        self._bundles_needing_refresh.add(bundle.name)
                        continue
                    self.heartbeat()
                try:
                    bundle_state = (
                        catalog.get(bundle.name)
                        if catalog is not None
                        else self.get_bundle_state(bundle.name)
                    )
                except Exception:
                    self.log.exception("Error fetching state for bundle %s", bundle.name)
                    continue
                if bundle_state is None:
                    self.log.warning("Bundle model not found for %s", bundle.name)
                    continue
                elapsed_time_since_refresh = (
                    now - (bundle_state.last_refreshed or utc_epoch())
                ).total_seconds()
                if bundle.supports_versioning:
                    # we will also check the version of the bundle to see if another DAG processor has seen
                    # a new version
                    pre_refresh_version = self._bundle_versions.get(bundle.name)
                    # Use `is None` (not falsy) so an empty-string version is treated as a valid cached value.
                    if pre_refresh_version is None:
                        pre_refresh_version, _ = unpack_bundle_version(bundle.get_current_version(), bundle)
                    current_version_matches_db = pre_refresh_version == bundle_state.version
                else:
                    # With no versioning, it always "matches"
                    current_version_matches_db = True

                previously_seen = bundle.name in self._bundle_versions
                if (
                    bundle.name not in self._bundles_waiting_for_refresh
                    and bundle.name not in self._bundles_needing_refresh
                    and bundle.name not in self._bundles_needing_discovery
                    and bundle.name in self._bundle_parse_sources
                    and self.should_skip_refresh(
                        bundle=bundle,
                        elapsed_time_since_refresh=elapsed_time_since_refresh,
                        current_version_matches_db=current_version_matches_db,
                        previously_seen=previously_seen,
                    )
                ):
                    self.log.debug("Not time to refresh bundle %s", bundle.name)
                    continue

                if bundle.refresh_changes_source and bundle.name in active_bundles:
                    # Forced refreshes wait too: refreshing under an import would discard its result.
                    self._bundles_waiting_for_refresh.add(bundle.name)
                    continue

                self._bundles_waiting_for_refresh.discard(bundle.name)
                self._bundle_refresh_retry_at.pop(bundle.name, None)
                # The relisting has started: it either queues a new inventory, which a finite run waits for,
                # or fails, and a run does not wait for a bundle that cannot be listed.
                self._conflicted_inventory_bundles.discard(bundle.name)
                self.log.info("Refreshing bundle %s", bundle.name)

                previous_source = self._bundle_parse_sources.get(bundle.name)
                if bundle.refresh_changes_source:
                    self._invalidate_bundle_parse_source(bundle.name)
                try:
                    bundle.refresh()
                    any_refreshed = True
                except Exception as error:
                    self.log.exception("Error refreshing bundle %s", bundle.name)
                    if self.api_client is None:
                        self._record_bundle_refresh_error(bundle.name, traceback.format_exc())
                    source_unchanged = not bundle.refresh_changes_source or (
                        isinstance(error, DagBundleRefreshError) and error.source_unchanged
                    )
                    if source_unchanged and previous_source is not None:
                        self._bundle_parse_sources[bundle.name] = attrs.evolve(
                            previous_source,
                            refresh_generation=self._bundle_refresh_generations[bundle.name],
                        )
                        self._force_refresh_bundles.discard(bundle.name)
                        self._bundle_refresh_retry_at[bundle.name] = (
                            time.monotonic() + bundle.refresh_interval
                        )
                        if bundle.name not in self._bundles_needing_refresh:
                            self.log.warning(
                                "Refresh failed without changing the source; continuing to parse bundle",
                                bundle_name=bundle.name,
                            )
                    elif previous_source is not None or bundle.name not in self._bundles_needing_refresh:
                        self.log.warning(
                            "Parsing paused until bundle refresh succeeds", bundle_name=bundle.name
                        )
                    self._bundles_needing_refresh.add(bundle.name)
                    continue

                self._bundles_needing_refresh.discard(bundle.name)
                self._force_refresh_bundles.discard(bundle.name)

                if bundle.supports_versioning:
                    version_after_refresh, version_data_after_refresh = unpack_bundle_version(
                        bundle.get_current_version(), bundle
                    )
                else:
                    version_after_refresh = None
                    version_data_after_refresh = None

                self._bundle_parse_sources[bundle.name] = DagParseSource(
                    bundle_version=version_after_refresh,
                    version_data=deepcopy(version_data_after_refresh),
                    refresh_generation=self._bundle_refresh_generations[bundle.name],
                )

                if bundle.supports_versioning:
                    # We can short-circuit the rest of this if (1) bundle was seen before by
                    # this dag processor and (2) the version of the bundle did not change
                    # after refreshing it
                    if (
                        self.api_client is None
                        and previously_seen
                        and pre_refresh_version == version_after_refresh
                        and bundle.name not in self._bundles_needing_discovery
                    ):
                        self.log.debug(
                            "Bundle %s version not changed after refresh: %s",
                            bundle.name,
                            version_after_refresh,
                        )
                        self._clear_bundle_refresh_error(bundle.name)
                        try:
                            self.update_bundle_state(bundle.name, last_refreshed=now, version=None)
                        except Exception:
                            self.log.exception("Error persisting state for bundle %s", bundle.name)
                            self._delay_draining_refresh_retry(bundle, known_files.get(bundle.name, ()))
                        continue

                    self.log.info(
                        "Version changed for %s, new version: %s", bundle.name, version_after_refresh
                    )
                self.heartbeat()
                try:
                    discovery = self._find_files_in_bundle(bundle)
                except Exception:
                    # Keep the bundle's known files and Dags, and leave its version unadvanced so the
                    # next refresh lists it again.
                    self.log.exception("Error listing Dag definitions in bundle %s", bundle.name)
                    if self.api_client is not None:
                        # Unlike an inventory the API refuses, a failed listing can succeed on retry,
                        # so the bundle keeps its claimed work while it waits.
                        self._bundle_parse_sources.pop(bundle.name, None)
                        self._bundles_needing_refresh.add(bundle.name)
                        self._delay_bundle_listing_retry(bundle.name, check_started_at=now_seconds)
                    else:
                        self._record_bundle_refresh_error(bundle.name, traceback.format_exc())
                        self._bundles_needing_discovery.add(bundle.name)
                        self._delay_draining_refresh_retry(bundle, known_files.get(bundle.name, ()))
                    continue
                self._bundles_needing_discovery.discard(bundle.name)
                self._bundle_listing_retry_delays.pop(bundle.name, None)
                if self.api_client is None:
                    self._clear_bundle_refresh_error(bundle.name)

                if self.api_client is not None:
                    discovery = self._filter_api_discovery_result(bundle.name, discovery)
                found_files = discovery.files
                if self.api_client is not None:
                    self._dispatch_sequence += 1
                    try:
                        inventory = DagBundleInventoryBody(
                            attempt_id=uuid7(),
                            dispatch_sequence=self._dispatch_sequence,
                            expected_revision=bundle_state.revision,
                            version=version_after_refresh,
                            files=sorted(self._get_observed_filelocs(found_files)),
                            failed_sources=sorted(discovery.failed_sources),
                        )
                    except ValidationError:
                        # Unlike a failed listing, a retry cannot fix an inventory the API cannot accept, so
                        # the bundle releases its claimed work. Dropping the invalid entries would publish a
                        # partial inventory.
                        self.log.exception("Bundle %s has a listing the API cannot accept", bundle.name)
                        self._defer_unusable_bundle_inventory(bundle.name)
                        continue
                    self._pending_inventories[bundle.name] = PendingBundleInventory(
                        body=inventory,
                        found_files=found_files,
                        source=self._bundle_parse_sources.pop(bundle.name),
                    )
                    continue

                # Persistence failure must not skip file scanning (bundle is already refreshed locally).
                # _bundle_versions is only advanced on success to stay consistent with the DB.
                try:
                    self.update_bundle_state(bundle.name, last_refreshed=now, version=version_after_refresh)
                except Exception:
                    self.log.exception("Error persisting state for bundle %s", bundle.name)
                    self._delay_draining_refresh_retry(bundle, discovery.files)
                else:
                    self._bundle_versions[bundle.name] = version_after_refresh

                self._bundle_failed_sources[bundle.name] = discovery.failed_sources
                known_files[bundle.name] = found_files

                # Subclass overrides may keep the original signatures, so failed sources go through instance state.
                self.deactivate_deleted_dags(bundle_name=bundle.name, present=found_files)
                self.clear_orphaned_import_errors(
                    bundle_name=bundle.name,
                    observed_filelocs=self._get_observed_filelocs(found_files),
                )

        if self.api_client is not None:
            any_refreshed = self._publish_pending_inventories(known_files) or any_refreshed
        if any_refreshed:
            # Bundle-to-team assignments can only change on bundle refresh, so clear the cache.
            if self.api_client is None:
                self._bundle_name_to_team_name = {}
            self.handle_removed_files(known_files=known_files)
            self._resort_file_queue()
            self._add_new_files_to_queue(known_files=known_files)

    def _reconcile_bundles(self, known_files: dict[str, set[DagFileInfo]]) -> bool:
        if self.api_client is not None:
            return False
        try:
            dag_bundle_manager = copy(self._dag_bundle_manager)
            dag_bundle_manager.refresh()
            configured_names = set(dag_bundle_manager.get_all_bundle_names())
        except Exception:
            self.log.exception("Could not load Dag bundles; keeping the current bundles")
            return False

        loaded_bundles = {bundle.name: bundle for bundle in self._dag_bundles}
        bundle_names = (
            configured_names & set(self.bundle_names_to_parse)
            if self.bundle_names_to_parse
            else configured_names
        )
        removed_names = loaded_bundles.keys() - bundle_names
        bundle_instances: dict[str, BaseDagBundle] = {}
        for name in sorted(bundle_names - loaded_bundles.keys()):
            try:
                bundle_instances[name] = dag_bundle_manager.get_bundle(name)
            except Exception:
                self.log.exception("Could not create Dag bundle %s; will retry", name)

        try:
            # Other processors can overwrite active state even when our configuration is unchanged.
            deactivated = dag_bundle_manager.sync_bundles_to_db(
                deactivate_missing=not self.bundle_names_to_parse,
                bundle_instances=bundle_instances,
            )
        except Exception:
            self.log.exception("Could not reconcile Dag bundles; keeping the current bundles")
            return False

        self._dag_bundle_manager = dag_bundle_manager
        purged_callbacks = [
            file
            for file in self._callback_to_execute
            if file.bundle_name in removed_names or file.bundle_name not in configured_names
        ]
        for file in purged_callbacks:
            del self._callback_to_execute[file]
            self._file_queue.pop(file, None)
            self._files_awaiting_source.pop(file, None)
            self._priority_files.discard(file)
        if purged_callbacks and not removed_names:
            stats.gauge("dag_processing.file_path_queue_size", len(self._file_queue))
            self._record_files_awaiting_source()
        if not removed_names and not bundle_instances:
            return deactivated
        loaded_bundles.update(bundle_instances)
        self._dag_bundles = [loaded_bundles[name] for name in sorted(bundle_names & loaded_bundles.keys())]
        self._force_refresh_bundles.update(bundle_instances)
        self._bundle_name_to_team_name.clear()
        for name in removed_names:
            self._bundle_importer_registries.pop(name, None)
            self._bundle_versions.pop(name, None)
            self._invalidate_bundle_parse_source(name)
            self._discard_unusable_bundle_source(name)
            self._bundles_needing_refresh.discard(name)
            self._bundles_needing_discovery.discard(name)
            self._bundles_with_refresh_errors.discard(name)
            self._bundle_failed_sources.pop(name, None)
            known_files.pop(name, None)
        if removed_names:
            self.handle_removed_files(known_files=known_files)
        self.log.info(
            "Reconciled Dag bundles: added=%s, removed=%s", sorted(bundle_instances), sorted(removed_names)
        )
        return deactivated or (not self.bundle_names_to_parse and bool(removed_names))

    def _find_files_in_bundle(self, bundle: BaseDagBundle) -> DagBundleDiscoveryResult:
        """
        List the files to parse in a bundle through its importers.

        A file holding several Dag definitions (a zip archive, for instance) is parsed as one.
        """
        self.log.info("Searching for Dag definitions in %s at %s", bundle.name, bundle.path)
        definition_locs: defaultdict[Path, set[str]] = defaultdict(set)
        registry = self._get_importer_registry(bundle.name)
        failed_sources: set[str] = set()
        for _, item in registry.list_dag_definitions(bundle, safe_mode=self.dag_discovery_safe_mode):
            if isinstance(item, DagImportError):
                # Importers report a source either absolutely or relative to the bundle.
                rel_fileloc = os.path.relpath(bundle.path / item.source_reference, bundle.path)
            else:
                rel_fileloc = item.get_relative_loc(bundle.path)
            loc = Path(os.path.normpath(bundle.path / rel_fileloc))
            if not loc.is_relative_to(bundle.path):
                self.log.warning(
                    "Ignoring %r listed in bundle %s: it resolves outside the bundle", item, bundle.name
                )
                continue
            if (path := find_enclosing_file(loc)) is None:
                self.log.warning(
                    "Ignoring %r listed in bundle %s: no file in the bundle holds it", item, bundle.name
                )
                continue
            definition_locs[path.relative_to(bundle.path)].add(rel_fileloc)
            if isinstance(item, DagImportError):
                failed_sources.add(rel_fileloc)
        self.log.info(
            "Found %s files for bundle %s (dag_discovery_safe_mode=%s)",
            len(definition_locs),
            bundle.name,
            self.dag_discovery_safe_mode,
        )
        files = {
            DagFileInfo(
                rel_path=rel_path,
                bundle_name=bundle.name,
                bundle_path=bundle.path,
                definition_locs=frozenset(locs),
            )
            for rel_path, locs in definition_locs.items()
        }
        return DagBundleDiscoveryResult(files=files, failed_sources=frozenset(failed_sources))

    def _filter_api_discovery_result(
        self, bundle_name: str, discovery: DagBundleDiscoveryResult
    ) -> DagBundleDiscoveryResult:
        invalid_paths = set()
        for path in sorted(self._get_observed_filelocs(discovery.files) | discovery.failed_sources):
            if (error := _get_api_path_error(path)) is not None:
                invalid_paths.add(path)
                self.log.warning(
                    "Skipping source with an unrepresentable API path",
                    bundle_name=bundle_name,
                    relative_fileloc=path,
                    error=error,
                )
        files = {
            replace(file, definition_locs=file.definition_locs - invalid_paths)
            for file in discovery.files
            if str(file.rel_path) not in invalid_paths
        }
        return DagBundleDiscoveryResult(files=files, failed_sources=discovery.failed_sources - invalid_paths)

    @staticmethod
    def _get_observed_filelocs(present: set[DagFileInfo]) -> set[str]:
        """Return the bundle-relative locations of the files and of the definitions found in them."""
        return {loc for file in present for loc in (str(file.rel_path), *file.definition_locs)}

    def deactivate_deleted_dags(self, bundle_name: str, present: set[DagFileInfo]) -> None:
        """
        Deactivate Dags whose files are no longer present in the bundle.

        Failed discovery does not prove deletion; later import failures and stale-Dag checks still apply.
        """
        observed_filelocs = self._get_observed_filelocs(present)
        failed_sources = self._bundle_failed_sources.get(bundle_name, frozenset())
        with create_session() as session:
            try:
                with with_db_lock_timeout(session=session, lock_timeout=30):
                    if failed_sources:
                        observed_filelocs.update(
                            loc
                            for loc in session.scalars(
                                select(DagModel.relative_fileloc).where(
                                    DagModel.bundle_name == bundle_name,
                                )
                            )
                            if loc is not None and is_source_discovery_failed(loc, failed_sources)
                        )
                    any_deactivated = DagModel.deactivate_deleted_dags(
                        bundle_name=bundle_name,
                        rel_filelocs=observed_filelocs,
                        session=session,
                    )
                    # Only run cleanup if we actually deactivated any DAGs
                    # This avoids unnecessary DELETE queries in the common case where no DAGs were deleted
                    if any_deactivated:
                        remove_references_to_deleted_dags(session=session)
                    session.flush()
            except OperationalError as e:
                if is_lock_not_available_error(e):
                    self.log.warning(
                        "Lock not available when deactivating deleted DAGs for bundle %s. "
                        "Skipping this iteration to prevent processor hang.",
                        bundle_name,
                    )
                    session.rollback()
                else:
                    raise

    def print_stats(self, known_files: dict[str, set[DagFileInfo]]):
        """Occasionally print out stats about how fast the files are getting processed."""
        if 0 < self.print_stats_interval < time.monotonic() - self.last_stat_print_time:
            if known_files:
                self._log_file_processing_stats(known_files=known_files)
            self.last_stat_print_time = time.monotonic()

    @provide_session
    def clear_orphaned_import_errors(
        self, bundle_name: str, observed_filelocs: set[str], *, session: Session = NEW_SESSION
    ):
        """
        Clear import errors for files that no longer exist.

        Errors under a source whose discovery failed in the bundle's latest listing are kept.

        :param session: session for ORM operations
        """
        failed_sources = self._bundle_failed_sources.get(bundle_name, frozenset())
        self.log.debug("Removing old import errors")
        try:
            errors = session.scalars(
                select(ParseImportError)
                .where(ParseImportError.bundle_name == bundle_name)
                .options(load_only(ParseImportError.filename))
            )
            for error in errors:
                if error.filename not in observed_filelocs and not is_source_discovery_failed(
                    error.filename, failed_sources
                ):
                    session.delete(error)
        except Exception:
            self.log.exception("Error removing old import errors")

    def _record_bundle_refresh_error(
        self,
        bundle_name: str,
        stacktrace: str,
        *,
        session: Session | None = None,
    ) -> None:
        """Persist a bundle-level ParseImportError and notify import error listeners."""
        if self.api_client is not None:
            return
        if session is None:
            with create_session() as session:
                self._record_bundle_refresh_error(bundle_name, stacktrace, session=session)
            return
        now = timezone.utcnow()
        try:
            if bundle_name in DagBundleModel.lock_for_import_error_update([bundle_name], session=session):
                self._bundles_with_refresh_errors.discard(bundle_name)
                return
            existing = session.scalar(
                select(ParseImportError).where(
                    ParseImportError.bundle_name == bundle_name,
                    ParseImportError.filename == bundle_name,
                )
            )
            if existing is not None:
                existing.stacktrace = stacktrace
                existing.timestamp = now
                target_error = existing
            else:
                target_error = ParseImportError(
                    bundle_name=bundle_name,
                    filename=bundle_name,
                    source_reference=".",
                    timestamp=now,
                    stacktrace=stacktrace,
                )
                session.add(target_error)
            session.flush()
            self._bundles_with_refresh_errors.add(bundle_name)

            try:
                listener_manager = get_listener_manager()
                try:
                    file_path = target_error.full_file_path()
                except Exception:
                    file_path = bundle_name
                error_hook = (
                    listener_manager.hook.on_existing_dag_import_error
                    if existing is not None
                    else listener_manager.hook.on_new_dag_import_error
                )
                error_hook(
                    filename=file_path,
                    stacktrace=stacktrace,
                    bundle_name=bundle_name,
                    relative_fileloc=bundle_name,
                )
            except Exception:
                self.log.exception("Error calling import error listener for bundle %s", bundle_name)
        except Exception:
            self.log.exception("Error recording import error for bundle %s", bundle_name)

    def _clear_bundle_refresh_error(
        self,
        bundle_name: str,
        *,
        session: Session | None = None,
    ) -> None:
        """Delete the bundle-level ParseImportError once refresh and discovery succeed."""
        if self.api_client is not None or bundle_name not in self._bundles_with_refresh_errors:
            return
        if session is None:
            with create_session() as session:
                self._clear_bundle_refresh_error(bundle_name, session=session)
            return
        try:
            session.execute(
                delete(ParseImportError).where(
                    ParseImportError.bundle_name == bundle_name,
                    ParseImportError.filename == bundle_name,
                )
            )
            self._bundles_with_refresh_errors.discard(bundle_name)
        except Exception:
            self.log.exception("Error clearing refresh import error for bundle %s", bundle_name)

    def _log_file_processing_stats(self, known_files: dict[str, set[DagFileInfo]]):
        """
        Print out stats about how files are getting processed.

        :param known_files: a list of file paths that may contain Airflow
            DAG definitions
        :return: None
        """
        # File Path: Path to the file containing the DAG definition
        # PID: PID associated with the process that's processing the file. May
        # be empty.
        # Runtime: If the process is currently running, how long it's been
        # running for in seconds.
        # Last Runtime: If the process ran before, how long did it take to
        # finish in seconds
        # Last Run: When the file finished processing in the previous run.
        # Last # of DB Queries: The number of queries performed to the
        # Airflow database during last parsing of the file.
        headers = [
            "Bundle",
            "File Path",
            "PID",
            "Current Duration",
            "# DAGs",
            "# Errors",
            "Last Duration",
            "Last Run At",
        ]

        rows = []
        utcnow = timezone.utcnow()
        now = time.monotonic()

        bundle_to_team = self._get_team_names({bundle_name for bundle_name in known_files})

        for files in known_files.values():
            for file in files:
                stat = self._file_stats[file]
                proc = self._processors.get(file)
                num_dags = stat.num_dags
                num_errors = stat.import_errors
                file_name = normalize_name_for_stats(Path(file.rel_path).stem)
                processor_pid = proc.pid if proc else None
                processor_start_time = proc.start_time if proc else None
                runtime = (now - processor_start_time) if processor_start_time else None
                last_run = stat.last_finish_time
                if last_run:
                    seconds_ago = (utcnow - last_run).total_seconds()
                    # file_path and bundle_name uniquely identify a file (the same file name can
                    # exist in different folders or bundles). file_name is kept as a tag to ease
                    # migration from the legacy interpolated metric, which is emitted automatically
                    # from the registry (controlled by the export_legacy_names config).
                    stats.gauge(
                        "dag_processing.last_run.seconds_ago",
                        seconds_ago,
                        tags=prune_dict(
                            {
                                "file_path": file.normalized_file_path_for_stats,
                                "bundle_name": normalize_name_for_stats(file.bundle_name),
                                "file_name": file_name,
                                "team_name": bundle_to_team.get(file.bundle_name),
                            }
                        ),
                    )

                rows.append(
                    (
                        file.bundle_name,
                        file.rel_path,
                        processor_pid,
                        runtime,
                        num_dags,
                        num_errors,
                        stat.last_duration,
                        last_run,
                    )
                )

        # Sort by longest last runtime. (Can't sort None values in python3)
        rows.sort(key=lambda x: x[6] or 0.0, reverse=True)

        formatted_rows = []
        for (
            bundle_name,
            relative_path,
            pid,
            runtime,
            num_dags,
            num_errors,
            last_runtime,
            last_run,
        ) in rows:
            formatted_rows.append(
                (
                    bundle_name,
                    relative_path,
                    pid,
                    f"{runtime:.2f}s" if runtime else None,
                    num_dags,
                    num_errors,
                    f"{last_runtime:.2f}s" if last_runtime else None,
                    last_run.strftime("%Y-%m-%dT%H:%M:%S") if last_run else None,
                )
            )
        log_str = (
            "\n"
            + "=" * 80
            + "\n"
            + "DAG File Processing Stats\n\n"
            + tabulate(formatted_rows, headers=headers)
            + "\n"
            + "=" * 80
        )

        self.log.info(log_str)

    def handle_removed_files(self, known_files: dict[str, set[DagFileInfo]]):
        """
        Remove from data structures the files that are missing.

        Also, terminate processes that may be running on those removed files.

        :param known_files: structure containing known files per-bundle
        :return: None
        """
        files_set: set[DagFileInfo] = set()
        """Set containing all observed files.

        We consolidate to one set for performance.
        """

        for v in known_files.values():
            files_set |= v

        self._present_file_keys = {file.presence_key for file in files_set}
        self._missing_file_keys.clear()
        self.purge_removed_files_from_queue(present=files_set)
        self.terminate_orphan_processes(present=files_set)
        self.remove_orphaned_file_stats(present=files_set)

    def purge_removed_files_from_queue(self, present: set[DagFileInfo]):
        """Remove from queue any files no longer observed locally."""
        present_keys = {file.presence_key for file in present}

        def is_retained(file: DagFileInfo) -> bool:
            return file.presence_key in present_keys or any(
                self.work_source.has_callback_claim(request)
                for request in self._callback_to_execute.get(file, ())
            )

        self._file_queue = OrderedDict((x, None) for x in self._file_queue if is_retained(x))
        self._files_awaiting_source = {x: None for x in self._files_awaiting_source if is_retained(x)}
        self._priority_files = {x for x in self._priority_files if x.presence_key in present_keys}
        stats.gauge("dag_processing.file_path_queue_size", len(self._file_queue))
        self._record_files_awaiting_source()

    def remove_orphaned_file_stats(self, present: set[DagFileInfo]):
        """Remove the stats for any dag files that don't exist anymore."""
        present_keys = {file.presence_key for file in present}
        stats_to_remove = {file for file in self._file_stats if file.presence_key not in present_keys}
        for file in stats_to_remove:
            del self._file_stats[file]
        for file in list(self._pending_publications):
            if file.presence_key not in present_keys:
                del self._pending_publications[file]

    def _pop_orphaned_callback_attempt(self, processor: BaseDagFileProcessorProcess) -> bool:
        """Forget a finished attempt; return whether it ran callbacks for a file removed meanwhile."""
        if processor.id not in self._orphaned_callback_attempts:
            return False
        self._orphaned_callback_attempts.discard(processor.id)
        return True

    def terminate_orphan_processes(self, present: set[DagFileInfo]):
        """Stop processors that are working on deleted files."""
        present_keys = {file.presence_key for file in present}

        bundle_to_team = self._get_team_names({file.bundle_name for file in self._processors})

        for file in list(self._processors.keys()):
            if self.work_source.has_callback_attempt(self._processors[file].id):
                if file.presence_key not in present_keys:
                    self._orphaned_callback_attempts.add(self._processors[file].id)
                continue
            if file.presence_key not in present_keys:
                processor = self._processors.pop(file, None)
                if not processor:
                    continue
                file_name = str(file.rel_path)
                self.log.warning("Stopping processor for %s", file_name)
                stats.decr(
                    "dag_processing.processes",
                    tags=prune_dict(
                        {
                            "file_path": file.normalized_file_path_for_stats,
                            "bundle_name": normalize_name_for_stats(file.bundle_name),
                            "action": "stop",
                            "team_name": bundle_to_team.get(file.bundle_name),
                        }
                    ),
                )
                processor.accept_callback_starts = False
                processor.kill(signal.SIGKILL)
                processor.close()
                self._file_stats.pop(file, None)

    def handle_parsing_result(
        self,
        file: DagFileInfo,
        proc: BaseDagFileProcessorProcess,
        *,
        session: Session | None = None,
    ) -> None:
        """
        Post-process a single finished parse result.

        Detects callback-only processing, updates file stats, emits metrics,
        and persists DAGs/import-errors via :meth:`persist_parsing_result`.
        Extracted from ``_collect_results`` to keep result handling and
        persistence separate.

        API mode queues results without opening a database session. DB mode
        creates a session only for persistence unless the caller supplies one.

        If persistence fails, the error is logged and the previous persisted
        DAG/import-error counts are preserved while a minimal timestamp update
        throttles immediate retries, so other files in the same
        ``_collect_results`` cycle still run.
        """
        is_callback_only = proc.had_callbacks and proc.parsing_result is None
        if is_callback_only:
            self.log.debug("Detected callback-only processing for %s", file)

        team_name = self._get_team_name(file.bundle_name)
        if (
            not is_callback_only
            and proc.parse_source.refresh_generation
            != self._bundle_refresh_generations.get(file.bundle_name, 0)
        ):
            self.log.info("Discarding parse of %s after its bundle refreshed; requeuing", file.rel_path)
            stats.incr(
                "dag_processing.results_discarded_on_refresh",
                tags=prune_dict(
                    {"bundle_name": normalize_name_for_stats(file.bundle_name), "team_name": team_name}
                ),
            )
            self._add_files_to_queue([file], mode="front")
            return

        run_duration = time.monotonic() - proc.start_time
        finish_time = timezone.utcnow()
        next_stat = process_parse_results(
            run_duration=run_duration,
            finish_time=finish_time,
            run_count=self._file_stats.get(file, DagFileStat()).run_count,
            bundle_name=file.bundle_name,
            parsing_result=proc.parsing_result,
            is_callback_only=is_callback_only,
            relative_fileloc=str(file.rel_path),
            team_name=team_name,
        )

        try:
            if self.api_client is not None and not is_callback_only:
                if proc.parsing_result is not None and proc.api_request_error is None:
                    self._pending_publications[file] = self._build_pending_publication(
                        file, proc, run_duration, next_stat
                    )
                else:
                    self._queue_failed_parse_result(
                        file,
                        proc,
                        run_duration,
                        next_stat,
                        reason="the parsing process exited without a result",
                    )
                return
            if proc.parsing_result is not None:
                with create_session() if session is None else nullcontext(session) as session:
                    self.persist_parsing_result(
                        bundle_name=file.bundle_name,
                        bundle_version=proc.parse_source.bundle_version,
                        version_data=(
                            dict(proc.parse_source.version_data)
                            if proc.parse_source.version_data is not None
                            else None
                        ),
                        parsing_result=proc.parsing_result,
                        run_duration=run_duration,
                        relative_fileloc=str(file.rel_path),
                        session=session,
                    )
        except Exception:
            self.log.exception(
                "Failed to persist parsing result for %s in bundle %s; "
                "keeping previous persisted stats while throttling retries. "
                "Other files in this cycle are still processed.",
                str(file.rel_path),
                file.bundle_name,
            )
            self._record_failed_publication(file, next_stat)
            self.work_source.attempt_finished(proc.id)
            return

        if proc.parsing_result is None and not is_callback_only:
            self.work_source.attempt_finished(proc.id)
        if self._pop_orphaned_callback_attempt(proc):
            return
        if is_callback_only:
            self._record_callback_attempt(file, next_stat)
        else:
            self._file_stats[file] = next_stat

    def _record_callback_attempt(self, file: DagFileInfo, stat: DagFileStat) -> None:
        # A callback parses nothing, but an unversioned one shares the stat entry of the file's last parse;
        # replacing that entry would count the callback as a parse or erase the parse's finish time and Dag count.
        self._file_stats.setdefault(file, stat)

    def _queue_failed_parse_result(
        self,
        file: DagFileInfo,
        proc: BaseDagFileProcessorProcess,
        run_duration: float,
        stat: DagFileStat,
        *,
        reason: str,
    ) -> None:
        source = proc.parse_source
        if source.refresh_generation != self._bundle_refresh_generations.get(file.bundle_name, 0):
            self._add_files_to_queue([file], mode="front")
            return
        if proc.api_request_error is not None:
            # The Task SDK answers a failed request as a missing value, so the Dags may hold a fallback.
            reason = f"an Execution API request failed while parsing: {proc.api_request_error}"
        try:
            self._pending_publications[file] = self._build_rejection_report(
                file,
                bundle_version=source.bundle_version,
                bundle_revision=source.bundle_revision,
                parse_duration=run_duration,
                stat=stat,
                refresh_generation=source.refresh_generation,
                reason=reason,
                attempt_id=proc.id,
                dispatch_sequence=proc.dispatch_sequence,
            )
        except ValidationError:
            self.log.exception("Unable to report failed parse for %s; preserving previous result", file)
            self._record_failed_publication(file, stat)
            self.work_source.attempt_finished(proc.id)

    def _record_failed_publication(self, file: DagFileInfo, stat: DagFileStat) -> None:
        self._file_stats[file] = attrs.evolve(
            self._file_stats[file],
            last_attempt_time=timezone.utcnow(),
            last_duration=stat.last_duration,
            run_count=stat.run_count,
        )

    def _publish_pending_results(self, *, deadline: float | None = None) -> None:
        """Publish queued results until the deadline, stopping early while the API is unavailable."""
        if self.api_client is None:
            return
        # Runtime API-client imports stay local so managers using the in-process API do not load it.
        from airflow.dag_processing.api_client import (
            get_error_reason,
            is_transient_api_error,
        )

        if deadline is None:
            deadline = time.monotonic() + API_SEND_BUDGET_SECONDS
        files = deque(self._pending_publications)
        while files and time.monotonic() < deadline:
            file = files.popleft()
            pending = self._pending_publications[file]
            if pending.refresh_generation != self._bundle_refresh_generations.get(file.bundle_name, 0):
                del self._pending_publications[file]
                self._add_files_to_queue([file], mode="front")
                continue
            if time.monotonic() < pending.next_attempt_time:
                continue
            pending.attempts += 1
            try:
                self.api_client.publish_parse_result(pending.body)
            except DagProcessorRegistrationRetired:
                # Every later send would be refused too; the results stay pending until the manager stops.
                raise
            except Exception as error:
                if self._exit_requested:
                    # Recording a failure would acknowledge the claim of a result that was never sent.
                    raise
                status_error = error if isinstance(error, httpx2.HTTPStatusError) else None
                reason = get_error_reason(status_error) if status_error is not None else None
                if reason == "source_changed":
                    # Another processor's inventory moved the revision; refreshing fetches it.
                    self.log.info(
                        "Bundle %s changed before %s was published; reparsing", file.bundle_name, file
                    )
                    del self._pending_publications[file]
                    self.request_bundle_refresh(file.bundle_name)
                    self._add_files_to_queue([file], mode="front")
                    return
                retries = conf.getint("workers", "execution_api_retries")
                if is_transient_api_error(error) and pending.attempts < retries:
                    pending.next_attempt_time = time.monotonic() + _compute_retry_delay(pending.attempts)
                    self.log.warning("Unable to publish %s; retrying on a later loop", file)
                    del self._pending_publications[file]
                    self._pending_publications[file] = pending
                    return
                if (
                    status_error is not None
                    and not pending.is_rejection_report
                    and _is_rejected_content(status_error.response.status_code, reason)
                ):
                    self.log.warning("The API server rejected the parsing result for %s", file)
                    status_code = status_error.response.status_code
                    detail = f"HTTP {status_code}: {reason}" if reason else f"HTTP {status_code}"
                    if reason == "invalid_dag":
                        message = status_error.response.json()["detail"].get("message")
                        if isinstance(message, str):
                            detail += f": {message}"
                    self.work_source.attempt_finished(pending.body.attempt_id)
                    self._dispatch_sequence += 1
                    try:
                        self._pending_publications[file] = self._build_rejection_report(
                            file,
                            attempt_id=uuid7(),
                            dispatch_sequence=self._dispatch_sequence,
                            bundle_version=pending.body.bundle_version,
                            bundle_revision=pending.body.bundle_revision,
                            parse_duration=pending.body.parse_duration,
                            stat=pending.stat,
                            refresh_generation=pending.refresh_generation,
                            reason=f"the API server rejected it ({detail})",
                        )
                    except ValidationError:
                        self.log.exception("Unable to report rejected parsing result for %s", file)
                        self._record_failed_publication(file, pending.stat)
                        del self._pending_publications[file]
                        continue
                    files.append(file)
                    continue
                self.log.exception("Failed to publish parsing result for %s", file)
                self._record_failed_publication(file, pending.stat)
            else:
                self._file_stats[file] = pending.stat
            self.work_source.attempt_finished(pending.body.attempt_id)
            del self._pending_publications[file]

    def _build_pending_publication(
        self, file: DagFileInfo, proc: BaseDagFileProcessorProcess, run_duration: float, stat: DagFileStat
    ) -> PendingDagPublication:
        source = proc.parse_source
        try:
            body = self._build_parse_result(file, proc, run_duration)
        except ValidationError as error:
            # The API validates with the same model, so sending the result could only be refused.
            details = "; ".join(
                f"{'.'.join(map(str, item['loc']))}: {item['msg']}" if item["loc"] else item["msg"]
                for item in error.errors(include_url=False, include_input=False)
            )
            reason = f"it is not a valid Dag publication ({details})"
        else:
            if len(body.model_dump_json().encode()) <= MAX_PUBLICATION_BYTES:
                return PendingDagPublication(
                    body=body, stat=stat, refresh_generation=source.refresh_generation
                )
            reason = f"it exceeds the {MAX_PUBLICATION_BYTES // (1024 * 1024)} MiB publication limit"
        self.work_source.attempt_finished(proc.id)
        self._dispatch_sequence += 1
        return self._build_rejection_report(
            file,
            attempt_id=uuid7(),
            dispatch_sequence=self._dispatch_sequence,
            bundle_version=source.bundle_version,
            bundle_revision=source.bundle_revision,
            parse_duration=run_duration,
            stat=stat,
            refresh_generation=source.refresh_generation,
            reason=reason,
        )

    @staticmethod
    def _build_rejection_report(
        file: DagFileInfo,
        *,
        bundle_version: str | None,
        bundle_revision: UUID | None,
        parse_duration: float,
        stat: DagFileStat,
        refresh_generation: int,
        reason: str,
        attempt_id: UUID,
        dispatch_sequence: int,
    ) -> PendingDagPublication:
        """Report a failed parse or an unpublishable result as an import error users can see."""
        if len(reason) > _MAX_REJECTION_REASON_LENGTH:
            reason = reason[:_MAX_REJECTION_REASON_LENGTH] + "..."
        relative_fileloc = str(file.rel_path)
        import_errors = {relative_fileloc: f"The parsing result was not published: {reason}."}
        return PendingDagPublication(
            body=DagParseResultBody(
                attempt_id=attempt_id,
                dispatch_sequence=dispatch_sequence,
                bundle_name=file.bundle_name,
                relative_fileloc=relative_fileloc,
                bundle_version=bundle_version,
                bundle_revision=bundle_revision,
                parse_duration=parse_duration,
                serialized_dags=[],
                source_codes=[],
                dag_source_indexes={},
                import_errors=import_errors,
                result_unavailable=True,
            ),
            stat=attrs.evolve(stat, num_dags=0, import_errors=len(import_errors)),
            refresh_generation=refresh_generation,
            is_rejection_report=True,
        )

    def _build_parse_result(
        self, file: DagFileInfo, proc: BaseDagFileProcessorProcess, run_duration: float
    ) -> DagParseResultBody:
        result = proc.parsing_result
        if result is None or self.api_client is None:
            raise ValueError("API publication requires a client and completed parse result")
        import_errors = result.import_errors or {}
        # The inventory skipped these container members, and the API refuses a result that names them.
        dropped_paths = {
            path
            for path in (
                *import_errors,
                *result.parsed_definitions,
                *(dag.relative_fileloc for dag in result.serialized_dags),
            )
            if isinstance(path, str) and _get_api_path_error(path) is not None
        }
        if dropped_paths:
            self.log.warning(
                "Not publishing definitions with an unrepresentable API path",
                relative_fileloc=str(file.rel_path),
                locations=sorted(dropped_paths),
            )
        serialized_dags = [dag for dag in result.serialized_dags if dag.relative_fileloc not in dropped_paths]
        published_dag_ids = {dag.dag_id for dag in serialized_dags}
        warnings = [
            ParseWarning(
                **{
                    key: warning[key] if isinstance(warning, dict) else getattr(warning, key)
                    for key in ("dag_id", "warning_type", "message")
                }
            )
            for warning in result.warnings or []
        ]
        # The API accepts warnings only for published Dags; a Dag that failed to serialize has an import error.
        warnings = [warning for warning in warnings if warning.dag_id in published_dag_ids]
        source_codes: list[ParseSourceCode] = []
        source_indexes: dict[tuple[str | None, str], int] = {}
        dag_source_indexes = {}
        for dag in serialized_dags:
            source = result.dag_source_codes.get(dag.dag_id)
            source_key = (source.source_code, source.language) if source else (None, "python")
            if source_key not in source_indexes:
                source_indexes[source_key] = len(source_codes)
                source_codes.append(ParseSourceCode(source_code=source_key[0], language=source_key[1]))
            dag_source_indexes[dag.dag_id] = source_indexes[source_key]
        return DagParseResultBody(
            attempt_id=proc.id,
            dispatch_sequence=proc.dispatch_sequence,
            bundle_name=file.bundle_name,
            relative_fileloc=str(file.rel_path),
            bundle_version=proc.parse_source.bundle_version,
            bundle_revision=proc.parse_source.bundle_revision,
            version_data=(
                dict(proc.parse_source.version_data) if proc.parse_source.version_data is not None else None
            ),
            parse_duration=run_duration,
            serialized_dags=[dag.data for dag in serialized_dags],
            import_errors={path: error for path, error in import_errors.items() if path not in dropped_paths},
            parsed_definitions=[path for path in result.parsed_definitions if path not in dropped_paths],
            warnings=warnings,
            source_codes=source_codes,
            dag_source_indexes=dag_source_indexes,
        )

    def persist_parsing_result(
        self,
        *,
        bundle_name: str,
        bundle_version: str | None,
        version_data: dict | None,
        parsing_result: DagFileParsingResult,
        run_duration: float,
        relative_fileloc: str | None,
        session: Session,
    ) -> None:
        """Persist parsed DAG data to the metadata database."""
        import_errors: dict[tuple[str, str], str] = {}
        if parsing_result.import_errors:
            import_errors = {
                (bundle_name, rel_path): error for rel_path, error in parsing_result.import_errors.items()
            }

        # Build the set of files that were parsed. This includes the file that was parsed,
        # even if it no longer contains DAGs, so we can clear old import errors.
        files_parsed: set[tuple[str, str]] | None = None
        if relative_fileloc is not None:
            files_parsed = {(bundle_name, relative_fileloc)}
            files_parsed.update((bundle_name, rel_path) for rel_path in parsing_result.parsed_definitions)
            files_parsed.update(import_errors.keys())

        warnings = parsing_result.warnings or []
        if warnings and isinstance(warnings[0], dict):
            warnings = [DagWarning(**warn) for warn in warnings]

        update_dag_parsing_results_in_db(
            bundle_name=bundle_name,
            bundle_version=bundle_version,
            version_data=version_data,
            dags=parsing_result.serialized_dags,
            import_errors=import_errors,
            parse_duration=run_duration,
            warnings=set(warnings),
            session=session,
            files_parsed=files_parsed,
            dag_source_codes=parsing_result.dag_source_codes,
        )

    def _collect_results(self):
        finished = []
        for file, proc in self._processors.items():
            if not proc.is_ready:
                # This processor hasn't finished yet, or we haven't read all the output from it yet
                continue
            finished.append(file)
            self.handle_parsing_result(file, proc)

        bundle_to_team = self._get_team_names({file.bundle_name for file in finished})

        for file in finished:
            processor = self._processors.pop(file)
            stats.decr(
                "dag_processing.processes",
                tags=prune_dict(
                    {
                        "file_path": file.normalized_file_path_for_stats,
                        "bundle_name": normalize_name_for_stats(file.bundle_name),
                        "action": "finish",
                        "team_name": bundle_to_team.get(file.bundle_name),
                    }
                ),
            )
            if processor.had_callbacks:
                self._finish_callback_attempt(processor)
            processor.close()

    def _finish_callback_attempt(
        self, processor: BaseDagFileProcessorProcess, *, started_before_kill: set[int] | None = None
    ) -> None:
        # Running a callback again repeats its side effects, so retry only the requests the child was not
        # allowed to start. A request whose target the child confirmed missing has nothing to run.
        started = processor.started_callbacks if started_before_kill is None else started_before_kill
        self.work_source.callbacks_settled(processor.id, started | processor.missing_callbacks)
        if not self.work_source.callbacks_interrupted(processor.id):
            return
        if started_before_kill is not None:
            self.log.warning(
                "Retrying callbacks killed before execution",
                file=processor.dag_file_rel_path,
                bundle_name=processor.bundle_name,
                timeout=self.processor_timeout,
            )
        elif processor.callback_retry_requested:
            self.log.warning(
                "Retrying callbacks after an Execution API request failed",
                file=processor.dag_file_rel_path,
                bundle_name=processor.bundle_name,
                error=processor.api_request_error or "Request interrupted before its response was received",
            )
        else:
            self.log.warning(
                "Retrying callbacks whose process exited before running them",
                file=processor.dag_file_rel_path,
                bundle_name=processor.bundle_name,
            )

    def _get_log_dir(self) -> str:
        return os.path.join(self.base_log_dir, timezone.utcnow().strftime("%Y-%m-%d"))

    def _symlink_latest_log_directory(self):
        """
        Create symbolic link to the current day's log directory.

        Allows easy access to the latest parsing log files.
        """
        log_directory = self._get_log_dir()
        latest_log_directory_path = os.path.join(self.base_log_dir, "latest")
        if os.path.isdir(log_directory):
            rel_link_target = Path(log_directory).relative_to(Path(latest_log_directory_path).parent)
            try:
                # if symlink exists but is stale, update it
                if os.path.islink(latest_log_directory_path):
                    if os.path.realpath(latest_log_directory_path) != log_directory:
                        os.unlink(latest_log_directory_path)
                        os.symlink(rel_link_target, latest_log_directory_path)
                elif os.path.isdir(latest_log_directory_path) or os.path.isfile(latest_log_directory_path):
                    self.log.warning(
                        "%s already exists as a dir/file. Skip creating symlink.", latest_log_directory_path
                    )
                else:
                    os.symlink(rel_link_target, latest_log_directory_path)
            except OSError:
                self.log.warning("OSError while attempting to symlink the latest log directory")

    def _render_log_filename(self, dag_file: DagFileInfo) -> str:
        """Return an absolute path of where to log for a given dagfile."""
        if self._latest_log_symlink_date < datetime.today():
            self._symlink_latest_log_directory()
            self._latest_log_symlink_date = datetime.today()

        relative_path = Path(dag_file.rel_path)
        return os.path.join(self._get_log_dir(), dag_file.bundle_name, f"{relative_path}.log")

    def _get_logger_for_dag_file(self, dag_file: DagFileInfo):
        if conf.get("logging", "dag_processor_log_target") == "stdout":
            # Use stdout through the supervisor logger so filtering applies to supervisor, with Dag and bundle
            # context attached
            logger = structlog.get_logger(logger_name="supervisor").bind(
                dag_file=str(dag_file.rel_path), bundle_name=dag_file.bundle_name
            )
            return logger, None
        log_filename = self._render_log_filename(dag_file)
        log_file = init_log_file(log_filename)
        logger_filehandle = log_file.open("ab")
        underlying_logger = structlog.BytesLogger(logger_filehandle)
        processors = logging_processors(json_output=True)
        return structlog.wrap_logger(
            underlying_logger, processors=processors, logger_name="processor"
        ).bind(), logger_filehandle

    @functools.cached_property
    def client(self) -> Client:
        if self.api_client is not None:
            return self.api_client

        from airflow.sdk.api.client import Client

        self._api_server = InProcessExecutionAPI()
        client = Client(base_url=None, token="", dry_run=True, transport=self._api_server.transport)
        # Mypy is wrong -- the setter accepts a string on the property setter! `URLType = URL | str`
        client.base_url = "http://in-process.invalid./"
        return client

    def _create_process(
        self, dag_file: DagFileInfo, *, source: DagParseSource, team_name: str | None
    ) -> BaseDagFileProcessorProcess | None:
        process_id = uuid7()

        callback_to_execute_for_file = self._callback_to_execute.pop(dag_file, [])
        try:
            bundle_config = self._dag_bundle_manager.get_bundle_parse_context(dag_file.bundle_name)
        except ValueError:
            self.log.warning(
                "Skipping %s because bundle %s is no longer configured",
                dag_file.rel_path,
                dag_file.bundle_name,
            )
            return None
        self.work_source.callbacks_started(process_id, callback_to_execute_for_file)
        logger, logger_filehandle = self._get_logger_for_dag_file(dag_file)

        is_claimed = self._get_claiming_importer(dag_file.absolute_path, dag_file.bundle_name) is not None
        importer_registry = self._bundle_importer_registries.get(dag_file.bundle_name)

        if is_claimed:
            return LangSDKDagFileProcessorProcess.start(
                id=process_id,
                path=dag_file.absolute_path,
                bundle_path=cast("Path", dag_file.bundle_path),
                bundle_name=dag_file.bundle_name,
                dag_file_rel_path=str(dag_file.rel_path),
                selector=self.selector,
                logger=logger,
                logger_filehandle=logger_filehandle,
                client=self.client,
                bundle_config=bundle_config,
                importer_registry=importer_registry,
                parse_source=source,
            )

        return DagFileProcessorProcess.start(
            id=process_id,
            path=dag_file.absolute_path,
            bundle_path=cast("Path", dag_file.bundle_path),
            bundle_name=dag_file.bundle_name,
            dag_file_rel_path=str(dag_file.rel_path),
            callbacks=callback_to_execute_for_file,
            callbacks_require_ack=self.work_source.has_callback_attempt(process_id),
            team_name=team_name,
            selector=self.selector,
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=self.client,
            bundle_config=bundle_config,
            importer_registry=importer_registry,
            parse_source=source,
        )

    def _get_dispatch_source(self, file: DagFileInfo) -> DagParseSource | None:
        if file in self._callback_to_execute and (
            file.bundle_version is not None or self._can_run_on_live_callback_source(file)
        ):
            return DagParseSource.for_callback(file.bundle_version)
        if (
            file.bundle_name in self._bundles_waiting_for_refresh
            or file.bundle_name in self._force_refresh_bundles
            or (file in self._priority_files and file.bundle_name in self._bundles_needing_refresh)
        ):
            return None
        source = self._bundle_parse_sources.get(file.bundle_name)
        if source is not None and not self.work_source.is_priority_ready(file, source.inventory_sequence):
            return None
        return source

    def _is_live_callback_source_ready(self, bundle_name: str) -> bool:
        """
        Whether unversioned callbacks can run against the bundle's live source.

        A pending refresh must drain first, and a failed refresh that may have changed the source must
        succeed, or the child could find no Dag.
        """
        if bundle_name in self._bundles_waiting_for_refresh:
            return False
        return bundle_name not in self._bundles_needing_refresh or bundle_name in self._bundle_parse_sources

    def _can_run_on_live_callback_source(self, file: DagFileInfo) -> bool:
        if self._is_live_callback_source_ready(file.bundle_name):
            return True
        if file.bundle_name in self._bundles_waiting_for_refresh:
            return False
        # Only a claim keeps a callback while it waits for a failed refresh to succeed. Callbacks the source
        # no longer holds run against the existing checkout, as a restart would lose them while they wait.
        return not any(
            self.work_source.has_callback_claim(request) for request in self._callback_to_execute[file]
        )

    def _has_priority_request(self, file: DagFileInfo) -> bool:
        # A claim outlives the queue marker when its file is requeued behind a running or stale import.
        return file in self._priority_files or self.work_source.has_priority_request(file)

    def _is_requested(self, file: DagFileInfo) -> bool:
        return file in self._callback_to_execute or self._has_priority_request(file)

    def _readmit_files_with_source(self) -> None:
        ready = [file for file in self._files_awaiting_source if self._get_dispatch_source(file) is not None]
        if not ready:
            return
        for file in ready:
            del self._files_awaiting_source[file]

        queued_first = dict.fromkeys([*self._file_queue, *ready])
        restored_first = dict.fromkeys([*ready, *self._file_queue])
        callbacks = [file for file in queued_first if file in self._callback_to_execute]
        priority = [
            file
            for file in queued_first
            if self._has_priority_request(file) and file not in self._callback_to_execute
        ]
        regular = [
            file
            for file in restored_first
            if not self._has_priority_request(file) and file not in self._callback_to_execute
        ]
        self._file_queue.clear()
        self._add_files_to_queue(callbacks + priority + regular, mode="back")

    def _start_new_processes(self):
        """Start more processors if we have enough slots and files to process."""
        self._readmit_files_with_source()
        bundle_to_team = self._get_team_names({file.bundle_name for file in self._file_queue})

        # Requested work skipped in this pass goes back to the front once the pass is over.
        requested_later: dict[DagFileInfo, None] = {}
        for _ in range(len(self._file_queue)):
            if len(self._processors) + len(self._pending_publications) >= self._parallelism:
                break
            file, _ = self._file_queue.popitem(last=False)
            has_priority_request = self._has_priority_request(file)
            # Stop creating duplicate processor i.e. processor with the same filepath
            if file in self._processors or file in self._pending_publications:
                if has_priority_request or file in self._callback_to_execute:
                    requested_later[file] = None
                else:
                    self._priority_files.discard(file)
                continue

            source = self._get_dispatch_source(file)
            if source is None:
                self._files_awaiting_source[file] = None
                continue
            team_name = bundle_to_team.get(file.bundle_name)
            processor = self._create_process(file, source=source, team_name=team_name)
            if processor is None:
                self._priority_files.discard(file)
                continue
            self._dispatch_sequence += 1
            processor.dispatch_sequence = self._dispatch_sequence
            if processor.had_callbacks:
                # Callback execution cannot satisfy a request for a fresh ordinary parse.
                if has_priority_request or file in self._callback_to_execute:
                    requested_later[file] = None
            else:
                self._priority_files.discard(file)
                self.work_source.parse_started(file, processor.id)
            stats.incr(
                "dag_processing.processes",
                tags=prune_dict(
                    {
                        "file_path": file.normalized_file_path_for_stats,
                        "bundle_name": normalize_name_for_stats(file.bundle_name),
                        "action": "start",
                        "team_name": team_name,
                    }
                ),
            )

            self._processors[file] = processor
        if requested_later:
            self._add_files_to_queue(list(reversed(requested_later)), mode="front")
        stats.gauge("dag_processing.file_path_queue_size", len(self._file_queue))
        self._record_files_awaiting_source()

    def _record_files_awaiting_source(self) -> None:
        stats.gauge("dag_processing.files_awaiting_source", len(self._files_awaiting_source))
        counts = Counter(file.bundle_name for file in self._files_awaiting_source)
        bundle_names = counts.keys() | self._reported_waiting_bundles
        bundle_to_team = self._get_team_names(bundle_names)
        for bundle_name in bundle_names:
            stats.gauge(
                "dag_processing.files_awaiting_source_by_bundle",
                counts[bundle_name],
                tags=prune_dict(
                    {
                        "bundle_name": normalize_name_for_stats(bundle_name),
                        "team_name": bundle_to_team.get(bundle_name),
                    }
                ),
            )
        self._reported_waiting_bundles = set(counts)

    def _add_new_files_to_queue(self, known_files: dict[str, set[DagFileInfo]]):
        """
        Queue new files ahead of other files, but behind callbacks and requested reparses.

        A "new" file is a file that has not been processed yet and is not currently being processed.
        """
        new_files = []
        tracked_presence_keys = {file.presence_key for file in self._file_queue}
        tracked_presence_keys.update(file.presence_key for file in self._file_stats)
        tracked_presence_keys.update(file.presence_key for file in self._processors)
        tracked_presence_keys.update(file.presence_key for file in self._pending_publications)
        tracked_presence_keys.update(file.presence_key for file in self._files_awaiting_source)
        for files in known_files.values():
            for file in files:
                if file.presence_key not in tracked_presence_keys:
                    new_files.append(file)
                    tracked_presence_keys.add(file.presence_key)

        if new_files:
            self.log.info("Adding %d new files to the queue", len(new_files))
            self._add_files_to_queue(new_files, mode="afterprio")

    def _resort_file_queue(self):
        if self._file_parsing_sort_mode == "modified_time" and self._file_queue:
            # Callbacks, then requested reparses, keep their queue order ahead of the files sorted by mtime.
            callback_files = []
            priority_files = []
            regular_files = []
            for file in self._file_queue:
                if file in self._callback_to_execute:
                    callback_files.append(file)
                elif self._has_priority_request(file):
                    priority_files.append(file)
                else:
                    regular_files.append(file)

            sorted_regular_files, _ = self._sort_by_mtime(regular_files)
            self._file_queue = OrderedDict.fromkeys(callback_files + priority_files + sorted_regular_files)

    def _resolve_stats_by_presence_key(self) -> dict[tuple[str, Path], DagFileStat]:
        """
        Resolve one stat per physical file from the bundle scan's entries.

        A callback that pins ``bundle_version`` has its own entry, which never records a parse of
        the current file. A file with no scan entry has no stat, so it is queued.
        """
        return {
            file.presence_key: stat for file, stat in self._file_stats.items() if file.bundle_version is None
        }

    def _sort_by_mtime(self, files: Iterable[DagFileInfo]):
        file_stats_by_presence_key = self._resolve_stats_by_presence_key()
        files_with_mtime: dict[DagFileInfo, float] = {}
        changed_recently = set()
        for file in files:
            try:
                modified_timestamp = os.path.getmtime(file.absolute_path)
                self._missing_file_keys.discard(file.presence_key)
                modified_datetime = datetime.fromtimestamp(modified_timestamp, tz=timezone.utc)
                files_with_mtime[file] = modified_timestamp
                stat = file_stats_by_presence_key.get(file.presence_key)
                last_time = (stat.last_attempt_time or stat.last_finish_time) if stat else None
                if not last_time:
                    continue
                if modified_datetime > last_time:
                    changed_recently.add(file)
            except FileNotFoundError:
                self.log.warning("Skipping processing of missing file: %s", file)
                self._priority_files.discard(file)
                # A finite run must not wait for the next listing to drop a file that is already gone.
                self._missing_file_keys.add(file.presence_key)
                stats_to_remove = [
                    tracked_file
                    for tracked_file in self._file_stats
                    if tracked_file.presence_key == file.presence_key
                ]
                for tracked_file in stats_to_remove:
                    self._file_stats.pop(tracked_file, None)
                continue
        file_infos = [info for info, ts in sorted(files_with_mtime.items(), key=itemgetter(1), reverse=True)]
        return file_infos, changed_recently

    def processed_recently(self, now, file):
        stat = next(
            (
                stat
                for tracked_file, stat in self._file_stats.items()
                if tracked_file.presence_key == file.presence_key
            ),
            None,
        )
        last_time = (stat.last_attempt_time or stat.last_finish_time) if stat else None
        if not last_time:
            return False
        elapsed_ss = (now - last_time).total_seconds()
        if elapsed_ss < self._file_process_interval:
            return True
        return False

    def _refill_file_queue(self, known_files: dict[str, set[DagFileInfo]]) -> None:
        self._emit_parse_cycle_metrics_if_due()
        if len(self._processors) + len(self._pending_publications) >= self._parallelism:
            return
        if not self._file_queue:
            self._next_busy_queue_scan = 0
            self.prepare_file_queue(known_files=known_files)
            return
        if time.monotonic() < self._next_busy_queue_scan or any(
            file not in self._processors and file not in self._pending_publications
            for file in self._file_queue
        ):
            return

        # Busy requests stay queued. Look for work in other bundles, but avoid stat-ing the
        # entire inventory every loop when none of it can run.
        queued_before = len(self._file_queue)
        self.prepare_file_queue(known_files=known_files)
        if len(self._file_queue) == queued_before:
            self._next_busy_queue_scan = time.monotonic() + _BUSY_QUEUE_RESCAN_INTERVAL_SECONDS

    def _emit_parse_cycle_metrics_if_due(self) -> None:
        if self._parsing_start_time is None or self._file_queue:
            return
        # A refresh drain belongs to this cycle; an outage must not suppress other bundles' metrics.
        pending_refresh_bundles = self._bundles_waiting_for_refresh | (
            self._force_refresh_bundles - self._bundles_needing_refresh
        )
        if any(
            file.bundle_name in pending_refresh_bundles or self._get_dispatch_source(file) is not None
            for file in self._files_awaiting_source
        ):
            return
        emit_metrics(
            parse_time=time.perf_counter() - self._parsing_start_time,
            dag_file_stats=list(self._resolve_stats_by_presence_key().values()),
        )
        self._parsing_start_time = None

    def prepare_file_queue(self, known_files: dict[str, set[DagFileInfo]]):
        """Queue eligible ordinary parses while preserving pending requests."""
        file_stats_by_presence_key = self._resolve_stats_by_presence_key()

        # If the file path is already being processed, or if a file was
        # processed recently, wait until the next batch
        in_progress_keys = {file.presence_key for file in self._processors}
        in_progress_keys.update(file.presence_key for file in self._pending_publications)
        in_progress_keys.update(file.presence_key for file in self._files_awaiting_source)
        now = timezone.utcnow()

        # Sort the file paths by the parsing order mode
        recently_processed = set()
        files = []

        for bundle_files in known_files.values():
            for file in bundle_files:
                files.append(file)
                stat = file_stats_by_presence_key.get(file.presence_key)
                last_time = (stat.last_attempt_time or stat.last_finish_time) if stat else None
                if last_time and (now - last_time).total_seconds() < self._file_process_interval:
                    recently_processed.add(file)

        changed_recently: set[DagFileInfo] = set()
        if self._file_parsing_sort_mode == "modified_time":
            files, changed_recently = self._sort_by_mtime(files=files)
        elif self._file_parsing_sort_mode == "alphabetical":
            files.sort(key=attrgetter("rel_path"))
        elif self._file_parsing_sort_mode == "random_seeded_by_host":
            # Shuffle the list seeded by hostname so multiple DAG processors can work on different
            # set of files. Since we set the seed, the sort order will remain same per host
            random.Random(get_hostname()).shuffle(files)

        at_run_limit_keys = {
            presence_key
            for presence_key, stat in file_stats_by_presence_key.items()
            if self.max_runs != -1 and stat.run_count >= self.max_runs
        }
        to_exclude = in_progress_keys.union(at_run_limit_keys)

        # exclude recently processed unless changed recently
        to_exclude |= {file.presence_key for file in recently_processed - changed_recently}

        # Do not convert the following list to set as set does not preserve the order
        # and we need to maintain the order of files for `[dag_processor] file_parsing_sort_mode`
        to_queue = [x for x in files if x.presence_key not in to_exclude]

        if self.log.isEnabledFor(logging.DEBUG):
            for path, processor in self._processors.items():
                now_monotonic = time.monotonic()
                self.log.debug(
                    "File path %s is still being processed (duration: %.2fs)",
                    path,
                    now_monotonic - processor.start_time,
                )

            self.log.debug(
                "Queuing the following files for processing:\n\t%s",
                "\n\t".join(str(f.rel_path) for f in to_queue),
            )
        self._add_files_to_queue(to_queue, mode="back")
        stats.incr("dag_processing.file_path_queue_update_count")

    def _kill_timed_out_processors(self):
        """Kill any file processors that timeout to defend against process hangs."""
        now = time.monotonic()
        processors_to_remove = []

        bundle_to_team = self._get_team_names({file.bundle_name for file in self._processors})

        for file, processor in self._processors.items():
            duration = now - processor.start_time
            if duration > self.processor_timeout:
                self.log.error(
                    "Processor for %s with PID %s has been running for %.2f seconds, exceeding the timeout of %.2f seconds. Killing it!",
                    file,
                    processor.pid,
                    duration,
                    self.processor_timeout,
                )
                file_path_tag = file.normalized_file_path_for_stats
                bundle_name_tag = normalize_name_for_stats(file.bundle_name)
                team_name = bundle_to_team.get(file.bundle_name)
                stats.decr(
                    "dag_processing.processes",
                    tags=prune_dict(
                        {
                            "file_path": file_path_tag,
                            "bundle_name": bundle_name_tag,
                            "action": "timeout",
                            "team_name": team_name,
                        }
                    ),
                )
                stats.incr(
                    "dag_processing.processor_timeouts",
                    tags=prune_dict(
                        {
                            "file_path": file_path_tag,
                            "bundle_name": bundle_name_tag,
                            "team_name": team_name,
                        }
                    ),
                )
                # kill() can drain a queued start request; snapshot permission before stopping the child.
                started_before_kill = set(processor.started_callbacks)
                processor.accept_callback_starts = False
                processor.kill(signal.SIGKILL)

                processors_to_remove.append((file, started_before_kill))

                if processor.had_callbacks:
                    if not self._pop_orphaned_callback_attempt(processor):
                        self._record_callback_attempt(file, DagFileStat(last_duration=duration))
                    continue
                stat = DagFileStat(
                    num_dags=0,
                    import_errors=1,
                    last_finish_time=timezone.utcnow(),
                    last_duration=duration,
                    run_count=self._file_stats.get(file, DagFileStat()).run_count + 1,
                    last_num_of_db_queries=0,
                )
                if self.api_client is not None:
                    self._queue_failed_parse_result(
                        file,
                        processor,
                        duration,
                        stat,
                        reason=f"the parsing process exceeded its timeout of {self.processor_timeout} seconds",
                    )
                else:
                    self._file_stats[file] = stat
                    self.work_source.attempt_finished(processor.id)

        # Clean up `self._processors` after iterating over it
        for proc, started_before_kill in processors_to_remove:
            processor = self._processors.pop(proc)
            if processor.had_callbacks:
                self._finish_callback_attempt(processor, started_before_kill=started_before_kill)
            processor.close()

    def _add_files_to_queue(
        self,
        files: list[DagFileInfo],
        *,
        mode: Literal["front", "back", "frontprio", "afterprio"],
    ):
        """
        Add stuff to the file queue, unless it's already present.

        ``afterprio`` adds the files behind the callbacks and requested reparses at the front of the queue;
        added files that are themselves requested join those.
        """
        if mode == "frontprio":
            for file in files:
                self._priority_files.add(file)
                self._file_queue.pop(file, None)
                self._file_queue[file] = None
                self._file_queue.move_to_end(file, last=False)
        elif mode == "front":
            for file in files:
                if file not in self._file_queue:
                    self._file_queue[file] = None
                    self._file_queue.move_to_end(file, last=False)
        elif mode == "back":
            for file in files:
                if file not in self._file_queue:
                    self._file_queue[file] = None
        elif mode == "afterprio":
            queued = list(self._file_queue)
            split = next(
                (index for index, file in enumerate(queued) if not self._is_requested(file)), len(queued)
            )
            added = [file for file in dict.fromkeys(files) if file not in self._file_queue]
            requested = [file for file in added if self._is_requested(file)]
            regular = [file for file in added if not self._is_requested(file)]
            self._file_queue = OrderedDict.fromkeys([*queued[:split], *requested, *regular, *queued[split:]])
        else:
            assert_never(mode)

        # If we've just added files to the queue for the first time since metrics were last emitted, reset the
        # parse time counter.
        if self._parsing_start_time is None and self._file_queue:
            self._parsing_start_time = time.perf_counter()

        stats.gauge("dag_processing.file_path_queue_size", len(self._file_queue))

    def _is_draining(self) -> bool:
        """
        Whether a finite run has finished parsing and only finishes requested work it already claimed.

        It then claims no new callbacks or priority parses, so requests that keep arriving cannot hold
        it open. Once set it stays set: a request claimed earlier and parsed afterwards must not reopen
        claiming. The database source ignores these claim limits, so only API mode stops claiming.
        """
        if not self._draining and self._has_met_parse_quotas():
            self._draining = True
            self.work_source.drain_started()
        return self._draining

    def _release_claims_of_failing_bundles_when_draining(self) -> None:
        """
        Give up claims that a draining run cannot finish because their bundle failed to refresh.

        A priority parse, and an unversioned callback once the failure has invalidated the bundle's source,
        wait for a successful refresh, which may never come, so a finite run would never finish. The claims
        are not acknowledged: the API server offers them again once this Job ends.
        """
        if self._is_draining():
            for bundle_name in self._bundles_needing_refresh:
                self._release_bundle_priority_claims(bundle_name, acknowledge=False)
                if bundle_name not in self._bundle_parse_sources:
                    self._release_bundle_live_source_callbacks(bundle_name)

    def _has_met_parse_quotas(self) -> bool:
        """Close admission once the initial listings and ordinary parse quotas are complete."""
        if self.max_runs == -1 or self._num_run < self.max_runs:
            return False
        if (
            self._pending_inventories.keys() | self._conflicted_inventory_bundles
        ) - self._bundle_versions.keys() or (self._catalog_retry_at and not self._has_read_catalog):
            return False
        # A callback's version-pinned stats never count parses, so only the scan's stats can finish a run.
        scan_stats = self._resolve_stats_by_presence_key()
        return all(
            key in scan_stats and scan_stats[key].run_count >= self.max_runs
            for key in self._present_file_keys - self._missing_file_keys
        )

    def max_runs_reached(self):
        """
        Whether every file has been parsed *max_runs* times and no requested work is outstanding.

        Callbacks do not count as parses, but API mode waits for claimed callback
        work and its pending acknowledgments before exiting.
        """
        return (
            self._has_met_parse_quotas()
            and not self._pending_inventories
            and not self._conflicted_inventory_bundles
            and not self._pending_publications
            and not any(
                file not in self._callback_to_execute
                for file in (*self._file_queue, *self._files_awaiting_source)
            )
            and not any(not proc.had_callbacks for proc in self._processors.values())
            and not self._priority_files
            and not self.work_source.has_outstanding_work()
        )

    def terminate(self):
        """Stop all running processors."""
        for processor in self._processors.values():
            processor.accept_callback_starts = False
        self._acknowledge_observed_callbacks_on_shutdown()
        bundle_to_team = self._get_team_names({file.bundle_name for file in self._processors})

        for file, processor in self._processors.items():
            stats.decr(
                "dag_processing.processes",
                tags=prune_dict(
                    {
                        "file_path": file.normalized_file_path_for_stats,
                        "bundle_name": normalize_name_for_stats(file.bundle_name),
                        "action": "terminate",
                        "team_name": bundle_to_team.get(file.bundle_name),
                    }
                ),
            )
            # SIGTERM, wait 5s, SIGKILL if still alive
            processor.kill(signal.SIGTERM, escalation_delay=5.0)

    def _acknowledge_observed_callbacks_on_shutdown(self) -> None:
        # Stopping a started callback must not make it run again, as with any other exit after the start.
        for processor in self._processors.values():
            self.work_source.callbacks_settled(
                processor.id, processor.started_callbacks | processor.missing_callbacks
            )

    def end(self):
        """Kill child processes so none are orphaned, then acknowledge callbacks already observed."""
        for processor in self._processors.values():
            processor.accept_callback_starts = False
        pids_to_kill = [p.pid for p in self._processors.values()]
        if pids_to_kill:
            kill_child_processes_by_pids(pids_to_kill)
        # Stopping one process can drain another's socket after the initial shutdown check.
        self._acknowledge_observed_callbacks_on_shutdown()
        # Claims the server releases after this Job ends are delivered again, repeating their callbacks.
        try:
            deadline = time.monotonic() + get_job_heartbeat_timeout() if self.api_client is not None else None
            self.work_source.flush(deadline=deadline)
        except DagProcessorRegistrationRetired as error:
            cause = error.__cause__ or error
            self.log.warning(
                "Unable to acknowledge requested work for the retired Dag processor Job",
                error_type=type(cause).__name__,
                error=str(cause),
            )
        except Exception:
            self.log.exception("Unable to acknowledge requested work before exiting")


def emit_metrics(*, parse_time: float, dag_file_stats: Sequence[DagFileStat]):
    """
    Emit metrics about dag parsing summary.

    This is called once every time around the parsing "loop" - i.e. after
    all files have been parsed.
    """
    stats.gauge("dag_processing.total_parse_time", parse_time)
    stats.gauge("dagbag_size", sum(stat.num_dags for stat in dag_file_stats))
    stats.gauge("dag_processing.import_errors", sum(stat.import_errors for stat in dag_file_stats))


def process_parse_results(
    run_duration: float,
    finish_time: datetime,
    run_count: int,
    bundle_name: str,
    parsing_result: DagFileParsingResult | None,
    *,
    is_callback_only: bool = False,
    relative_fileloc: str | None = None,
    team_name: str | None = None,
) -> DagFileStat:
    """
    Create a DagFileStat from parsing results and emit metrics.

    This function handles stat creation and metrics only — database persistence
    is handled separately by ``DagFileProcessorManager.persist_parsing_result``.
    """
    if is_callback_only:
        # Callback-only processing - don't update timestamps to avoid stale DAG detection issues
        stat = DagFileStat(
            last_duration=run_duration,
            run_count=run_count,  # Don't increment for callback-only processing
        )
        stats.incr("dag_processing.callback_only_count", tags=prune_dict({"team_name": team_name}))
    else:
        # Actual DAG parsing or import error
        stat = DagFileStat(
            last_finish_time=finish_time,
            last_duration=run_duration,
            run_count=run_count + 1,
        )

    # Note: relative_fileloc has a None default. In practice it is always provided but code defensively here in case
    if relative_fileloc is not None and stat.last_duration is not None:
        # Normalize names to ensure they only contain valid characters for stats (alphanumeric, underscore, dot, dash)
        file_name = normalize_name_for_stats(Path(relative_fileloc).stem)
        # bundle_name is included to distinguish files with the same name across different bundles
        normalized_bundle = normalize_name_for_stats(bundle_name)
        stats.timing(
            "dag_processing.last_duration",
            timedelta(seconds=stat.last_duration),
            tags=prune_dict(
                {"bundle_name": normalized_bundle, "file_name": file_name, "team_name": team_name}
            ),
        )

    if parsing_result is None:
        # No DAGs were parsed - this happens for callback-only processing
        # Don't treat this as an import error when it's callback-only
        if not is_callback_only:
            stat.import_errors = 1
    else:
        stat.num_dags = len(parsing_result.serialized_dags)
        if parsing_result.import_errors:
            stat.import_errors = len(parsing_result.import_errors)
    return stat

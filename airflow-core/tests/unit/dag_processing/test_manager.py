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

import copy
import json
import logging
import os
import random
import re
import runpy
import selectors
import shutil
import signal
import sys
import textwrap
import time
import zipfile
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext, suppress
from datetime import datetime, timedelta
from pathlib import Path
from socket import socket, socketpair
from unittest import mock
from unittest.mock import MagicMock
from uuid import UUID

import httpx2
import msgspec
import pytest
import structlog
import time_machine
from pydantic import BaseModel, field_serializer
from pydantic_core import PydanticSerializationError
from sqlalchemy import event, func, select
from sqlalchemy.exc import OperationalError
from statsd import StatsClient
from uuid6 import uuid7

from airflow._shared.observability.metrics.statsd_logger import SafeStatsdLogger
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    MAX_PUBLICATION_BYTES,
    DagBundleInventoryBody,
    DagBundleInventoryResponse,
    DagBundleStateResponse,
    DagParseResultBody,
    ParseSourceCode,
    ProcessorWorkItem,
)
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskInstance as TIDataModel
from airflow.callbacks.callback_requests import DagCallbackRequest, TaskCallbackRequest
from airflow.dag_processing.api_client import (
    DagProcessorAPIClient,
    DagProcessorRegistrationRetired,
    DagProcessorSecretsComms,
)
from airflow.dag_processing.api_requested_work import DeferredCallback, PriorityParseClaim
from airflow.dag_processing.bundles.base import (
    BaseDagBundle,
    BundleParseContext,
    BundleVersion,
    DagBundleRefreshError,
)
from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.dag_processing.bundles.manager import (
    DagBundlesManager,
    _get_bundle_config_source,
    _ReloadingBundleConfigSource,
    _ReloadingBundleLifecycle,
    _StaticBundleConfigSource,
    _StaticBundleLifecycle,
)
from airflow.dag_processing.collection import update_dag_parsing_results_in_db
from airflow.dag_processing.dagbag import DagBag
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.maintenance import cleanup_processor_metadata
from airflow.dag_processing.manager import (
    _BUSY_QUEUE_RESCAN_INTERVAL_SECONDS,
    BundleState,
    DagBundleDiscoveryResult,
    DagBundleLoadError,
    DagFileInfo,
    DagFileProcessorManager,
    DagFileStat,
    PendingBundleInventory,
    PendingDagPublication,
    _compute_retry_delay,
)
from airflow.dag_processing.processor import (
    DagFileParseRequest,
    DagFileParsingResult,
    DagFileProcessorProcess,
    DagParseSource,
    _parse_file,
)
from airflow.dag_processing.requested_work import RequestedWorkSource
from airflow.exceptions import AirflowConfigException
from airflow.jobs.job import Job, JobState
from airflow.models import DagModel, DbCallbackRequest
from airflow.models.asset import TaskOutletAssetReference
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DagPriorityParsingRequest
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagcode import DagCode
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG as SdkDAG, BaseOperator, Connection, SecretCache
from airflow.sdk.execution_time import task_runner
from airflow.sdk.importers import DagDefinition, DagImporterRegistry, DagImportError, DagSourceCode
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.net import get_hostname
from airflow.utils.session import create_session

from tests_common.test_utils.compat import ParseImportError
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_callbacks,
    clear_db_dag_bundles,
    clear_db_dag_parsing_requests,
    clear_db_dags,
    clear_db_import_errors,
    clear_db_jobs,
    clear_db_runs,
    clear_db_serialized_dags,
    clear_db_teams,
)
from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)
from unit.dag_processing.requested_work_helpers import (
    create_manager,
    get_api_work_source,
    make_status_error,
    make_work,
)
from unit.models import TEST_DAGS_FOLDER

pytestmark = pytest.mark.db_test

logger = logging.getLogger(__name__)
TEST_DAG_FOLDER = Path(__file__).parents[1].resolve() / "dags"
DEFAULT_DATE = timezone.datetime(2016, 1, 1)


def _get_file_infos(files: list[str | Path]) -> list[DagFileInfo]:
    return [DagFileInfo(bundle_name="testing", bundle_path=TEST_DAGS_FOLDER, rel_path=Path(f)) for f in files]


def _serialize_while_exiting(manager: DagFileProcessorManager) -> str:
    """Deliver the exit signal during pydantic serialization, as a real SIGTERM can."""

    class Body(BaseModel):
        value: int = 0

        @field_serializer("value")
        def deliver_exit_signal(self, value: int) -> int:
            manager._exit_gracefully(signal.SIGTERM, None)
            return value

    return Body().model_dump_json()


def _get_versioned_file_info(file: str | Path, bundle_version: str = "v1") -> DagFileInfo:
    return DagFileInfo(
        bundle_name="testing",
        bundle_path=TEST_DAGS_FOLDER,
        rel_path=Path(file),
        bundle_version=bundle_version,
    )


def mock_get_mtime(file: Path):
    f = str(file)
    m = re.match(pattern=r".*ss=(.+?)\.\w+", string=f)
    if not m:
        raise ValueError(f"unexpected: {file}")
    match = m.group(1)
    if match == "<class 'FileNotFoundError'>":
        raise FileNotFoundError()
    try:
        return int(match)
    except Exception:
        raise ValueError(f"could not convert value {match} to int")


def encode_mtime_in_filename(val):
    from pathlib import PurePath

    out = []
    for fname, mtime in val:
        f = PurePath(PurePath(fname).name)
        addition = f"ss={str(mtime)}"
        out.append(f"{f.stem}-{addition}{f.suffix}")
    return out


def _make_bundle(path: Path) -> MagicMock:
    bundle = MagicMock(spec=BaseDagBundle)
    bundle.name = "testing"
    bundle.path = path
    return bundle


def _create_zip_bundle_with_valid_and_broken_dags(zip_path: Path) -> None:
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(
            "valid_dag.py",
            textwrap.dedent(
                """
                from datetime import datetime

                from airflow.providers.standard.operators.empty import EmptyOperator
                from airflow.sdk import DAG

                with DAG(
                    dag_id="zip_valid_dag",
                    start_date=datetime(2024, 1, 1),
                    schedule=None,
                    catchup=False,
                ):
                    EmptyOperator(task_id="task")
                """
            ),
        )
        zf.writestr(
            "broken_dag.py",
            textwrap.dedent(
                """
                from airflow.sdk import DAG

                raise RuntimeError("broken zip dag")
                """
            ),
        )


def _create_zip_bundle_with_keywordless_dag(zip_path: Path) -> None:
    """Build a zip with one keyword-bearing member and one keyword-less ("wrapped") member.

    ``with_keywords.py`` contains the ``airflow``/``dag`` strings the safe-mode heuristic looks
    for. ``no_keywords.py`` mimics a custom wrapper whose source contains neither ``airflow`` nor
    ``dag``/``asset`` -- exactly the case ``dag_discovery_safe_mode=False`` exists to support.
    """
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(
            "with_keywords.py",
            textwrap.dedent(
                """
                from airflow.sdk import DAG

                with DAG(dag_id="zip_with_keywords"):
                    pass
                """
            ),
        )
        zf.writestr(
            "no_keywords.py",
            textwrap.dedent(
                """
                from mycompany.pipelines import flow


                @flow(name="nightly")
                def nightly():
                    run_step("extract")
                """
            ),
        )


def _make_serialized_dags(
    dag_file: Path, dag_ids: list[str], rel_path: str, *, n_tasks: int = 1
) -> list[LazyDeserializedDAG]:
    """
    Serialized Dags filed under ``rel_path``, backed by a real file.

    DagCode reads the source off disk; without a real file the Dags fail to serialize and the
    measured statements stop resembling a real parse.
    """
    dag_file.parent.mkdir(parents=True, exist_ok=True)
    dag_file.write_text("# statement budget fixture\n")

    dags = []
    for dag_id in dag_ids:
        dag = SdkDAG(dag_id=dag_id, schedule="@daily")
        for task in range(n_tasks):
            EmptyOperator(task_id=f"task{task}", dag=dag)
        dag.fileloc = str(dag_file)
        dag.relative_fileloc = rel_path
        dags.append(LazyDeserializedDAG.from_dag(dag))
    return dags


def _classify_statement(statement: str) -> tuple[str, str]:
    """Reduce a statement to (operation, table) so a budget failure says what changed, not just how much."""
    collapsed = " ".join(statement.split()).lower()
    operation = collapsed.split(" ", 1)[0]
    patterns = {
        "select": r"\bfrom\s+([a-z_][a-z0-9_]*)",
        "delete": r"\bfrom\s+([a-z_][a-z0-9_]*)",
        "insert": r"\binto\s+([a-z_][a-z0-9_]*)",
        "update": r"\bupdate\s+([a-z_][a-z0-9_]*)",
    }
    match = re.search(patterns[operation], collapsed) if operation in patterns else None
    return operation, (match.group(1) if match else "?")


@contextmanager
def _count_statements(session):
    """
    Count emitted statements, grouped by operation and table.

    ``CountQueries`` groups by call site instead; a budget that moves needs to name the table that
    gained a round trip. Counting on the bind rather than the session catches the sessions the
    manager opens for itself.
    """
    counts: Counter[tuple[str, str]] = Counter()

    def _capture(conn, cursor, statement, parameters, context, executemany):
        counts[_classify_statement(statement)] += 1

    bind = session.get_bind()
    event.listen(bind, "before_cursor_execute", _capture)
    try:
        yield counts
    finally:
        event.remove(bind, "before_cursor_execute", _capture)


def _statement_breakdown(counts: Counter[tuple[str, str]]) -> str:
    return "\n".join(f"  {n:>3}  {op.upper():<6} {table}" for (op, table), n in sorted(counts.items()))


# Per persistence call, and per Dag in the file. A call leaves the serialized Dag alone while the
# content is unchanged; once the hash has moved and [core] min_serialized_dag_update_interval has
# lapsed it rewrites it, which costs two more statements per Dag and nothing extra per call. The
# per-call price is a file that parsed cleanly: one reporting import errors also looks up whichever
# of them are already recorded. One of the eleven is the pool lookup behind the non-existent pool
# warning, which a file with no Dags skips. Another is the lookup of stored inlet references, which
# has to run without assets in the file too: a Dag that stopped using them leaves stale ones behind.
FIXED_PER_CALL = 11
UNCHANGED_PER_DAG = 3
REWRITE_PER_DAG = 5
# A file that failed to parse and so defines no Dags. Two of the six are import_error SELECTs: the
# bounded lookup, and the listener re-reading the row the update beside it already had.
# Only a file reporting an error locks the bundle against deactivation.
IMPORT_ERROR_PER_CALL = 6

SWEEP_FILES = 4
# Calls the manager takes for that sweep: one per file today, 1 if a sweep is ever batched.
SWEEP_CALLS = 4


def _get_initialized_bundles() -> list[BaseDagBundle]:
    """Return the configured bundles as the processor holds them after its first refresh."""
    bundles = list(DagBundlesManager().get_all_dag_bundles())
    for bundle in bundles:
        bundle.is_initialized = True
    return bundles


class LateResolvingBundle(BaseDagBundle):
    supports_versioning = True

    def __init__(self, *, resolved_path: Path, **kwargs):
        super().__init__(**kwargs)
        self._resolved_path = resolved_path

    @property
    def path(self) -> Path:
        return self._resolved_path if self.is_initialized else Path("/dev/null")

    def get_current_version(self) -> BundleVersion:
        return BundleVersion(version="some_commit_hash")

    def refresh(self) -> None:
        pass


class TrackingRefBundle(BaseDagBundle):
    supports_versioning = True

    def __init__(self, *, root: str, tracking_ref: str, **kwargs):
        super().__init__(**kwargs)
        self._root = Path(root)
        self.tracking_ref = tracking_ref

    @property
    def path(self) -> Path:
        return self._root / self.tracking_ref

    def initialize(self) -> None:
        if not self.path.is_dir():
            raise RuntimeError(f"Ref {self.tracking_ref!r} not found")
        super().initialize()

    def get_current_version(self) -> BundleVersion:
        return BundleVersion(version=self.tracking_ref)

    def refresh(self) -> None:
        pass


def _found_files(*rel_paths: str):
    """Stand in for ``_find_files_in_bundle``, listing *rel_paths* in the bundle."""

    def find(manager, bundle):
        return DagBundleDiscoveryResult(
            files={
                DagFileInfo(rel_path=Path(rel_path), bundle_name=bundle.name, bundle_path=bundle.path)
                for rel_path in rel_paths
            },
            failed_sources=frozenset(),
        )

    return find


class TestDagFileProcessorManager:
    @pytest.fixture(autouse=True)
    def _disable_examples(self):
        with conf_vars({("core", "load_examples"): "False"}):
            yield

    def setup_method(self):
        clear_db_teams()
        clear_db_assets()
        clear_db_runs()
        clear_db_serialized_dags()
        clear_db_dags()
        clear_db_callbacks()
        clear_db_import_errors()
        clear_db_dag_bundles()

    def teardown_class(self):
        clear_db_teams()
        clear_db_assets()
        clear_db_runs()
        clear_db_serialized_dags()
        clear_db_dags()
        clear_db_callbacks()
        clear_db_import_errors()
        clear_db_dag_bundles()

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_StaticBundleConfigSource, lifecycle_class=_StaticBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_static_config_does_not_poll(self, mock_manager, mock_source):
        DagFileProcessorManager(max_runs=1)._bundle_lifecycle.reconcile(known_files={})
        mock_manager.assert_not_called()

    @pytest.mark.parametrize("filtered", [False, True])
    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
    def test_reconcile_reuses_retained_bundles_and_cleans_removed_files(
        self, mock_removed, mock_manager, mock_source, tmp_path, filtered
    ):
        removed, retained, added = [
            _make_bundle(tmp_path / name) for name in ("removed", "retained", "added")
        ]
        removed.name, retained.name, added.name = "removed", "retained", "added"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["retained", "added", "other"]
        bundles.get_bundle.return_value = added
        processor = DagFileProcessorManager(
            max_runs=1, bundle_names_to_parse=["removed", "retained", "added"] if filtered else None
        )
        if not filtered:
            bundles.get_all_bundle_names.return_value = ["retained", "added"]
        processor._dag_bundles = [removed, retained]
        processor._bundle_versions["removed"] = "v1"
        processor._bundle_parse_sources["removed"] = DagParseSource(bundle_version="v1")
        processor._force_refresh_bundles.add("removed")
        registries = {name: mock.Mock(spec=DagImporterRegistry) for name in ("removed", "retained")}
        processor._bundle_importer_registries = registries.copy()
        known_files = {"removed": set(), "retained": set()}

        processor._reconcile_bundles(known_files=known_files)

        bundles.refresh.assert_called_once_with()
        bundles.get_all_bundle_names.assert_called_once_with()
        assert processor._dag_bundles == [added, retained]
        assert known_files == {"retained": set()}
        assert processor._bundle_importer_registries == {"retained": registries["retained"]}
        assert "removed" not in processor._bundle_versions
        assert "removed" not in processor._bundle_parse_sources
        assert processor._bundle_refresh_generations["removed"] == 1
        assert processor._force_refresh_bundles == {"added"}
        bundles.get_bundle.assert_called_once_with("added")
        bundles.sync_bundles_to_db.assert_called_once_with(
            deactivate_missing=not filtered, bundle_instances={"added": added}
        )
        mock_removed.assert_called_once_with(processor, known_files=known_files)

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_removal_clears_pending_parses_before_readding_bundle(
        self, mock_manager, mock_reload, tmp_path
    ):
        bundle = _make_bundle(tmp_path)
        bundle.name = "removed"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.side_effect = [[], [bundle.name]]
        bundles.get_bundle.return_value = bundle
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = [bundle]
        file = DagFileInfo(bundle_name=bundle.name, bundle_path=tmp_path, rel_path=Path("dag.py"))
        source = DagParseSource(refresh_generation=3)
        manager._bundle_parse_sources[bundle.name] = source
        manager._bundle_refresh_generations[bundle.name] = source.refresh_generation
        manager._bundles_waiting_for_refresh.add(bundle.name)
        manager._bundles_needing_refresh.add(bundle.name)
        manager._bundle_refresh_retry_at[bundle.name] = float("inf")
        manager._bundle_failed_sources[bundle.name] = frozenset({"dag.py"})
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        manager._processors[file] = process
        manager._pending_publications[file] = mock.create_autospec(PendingDagPublication, instance=True)
        manager._file_queue[file] = None
        manager._files_awaiting_source[file] = None
        manager._callback_to_execute[file] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        known_files = {bundle.name: {file}}

        manager._reconcile_bundles(known_files)

        process.kill.assert_called_once_with(signal.SIGKILL)
        process.close.assert_called_once_with()
        assert not manager._processors
        assert not manager._pending_publications
        assert not manager._file_queue
        assert not manager._files_awaiting_source
        assert not manager._callback_to_execute
        assert not manager._bundle_parse_sources
        assert not manager._bundles_waiting_for_refresh
        assert not manager._bundles_needing_refresh
        assert not manager._bundle_refresh_retry_at
        assert not manager._bundle_failed_sources

        manager._reconcile_bundles(known_files)

        assert manager._dag_bundles == [bundle]
        assert manager._bundle_refresh_generations[bundle.name] > source.refresh_generation
        assert manager._get_dispatch_source(file) is None

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_retries_failed_construction(self, mock_manager, mock_source, tmp_path):
        added = _make_bundle(tmp_path)
        added.name = "added"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["added"]
        bundles.get_bundle.side_effect = [RuntimeError("temporarily unavailable"), added]
        processor = DagFileProcessorManager(max_runs=1)
        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == []
        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == [added]
        assert bundles.sync_bundles_to_db.call_args_list == [
            mock.call(deactivate_missing=True, bundle_instances={}),
            mock.call(deactivate_missing=True, bundle_instances={"added": added}),
        ]

    @pytest.mark.parametrize("path_changed", [False, True], ids=["same-path", "changed-path"])
    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_replaces_updated_bundle_and_moves_queued_files(
        self, mock_manager, mock_source, tmp_path, path_changed
    ):
        old_path = tmp_path / "v1"
        new_path = tmp_path / ("v2" if path_changed else "v1")
        version_path = tmp_path / "versions" / "abc"
        previous = _make_bundle(old_path)
        updated = _make_bundle(new_path)
        previous.name = updated.name = "updated"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["updated"]
        bundles.get_updated_bundle_names.return_value = frozenset({"updated"})
        bundles.get_bundle.return_value = updated

        processor = DagFileProcessorManager(max_runs=1)
        processor._dag_bundles = [previous]
        processor._bundle_versions["updated"] = "v1"
        processor._bundle_parse_sources["updated"] = DagParseSource(bundle_version="v1")
        processor._bundles_needing_refresh.add("updated")
        processor._bundle_failed_sources["updated"] = frozenset({"broken.py"})
        processor._bundle_refresh_retry_at["updated"] = float("inf")
        live_file = DagFileInfo(bundle_name="updated", bundle_path=old_path, rel_path=Path("dag.py"))
        versioned_file = DagFileInfo(
            bundle_name="updated", bundle_path=version_path, rel_path=Path("dag.py"), bundle_version="abc"
        )
        live_callback = mock.create_autospec(DagCallbackRequest, instance=True)
        versioned_callback = mock.create_autospec(DagCallbackRequest, instance=True)
        processor._callback_to_execute[live_file] = [live_callback]
        processor._callback_to_execute[versioned_file] = [versioned_callback]
        for file in (live_file, versioned_file):
            processor._file_queue[file] = None
            processor._files_awaiting_source[file] = None
            processor._priority_files.add(file)
        known_files = {"updated": {live_file}}

        processor._reconcile_bundles(known_files=known_files)

        assert processor._dag_bundles == [updated]
        assert processor._force_refresh_bundles == {"updated"}
        assert "updated" not in processor._bundle_versions
        assert "updated" not in processor._bundle_parse_sources
        assert "updated" not in processor._bundles_needing_refresh
        assert "updated" not in processor._bundle_failed_sources
        assert "updated" not in processor._bundle_refresh_retry_at
        assert known_files == {"updated": {live_file}}
        bundles.sync_bundles_to_db.assert_called_once_with(
            deactivate_missing=True, bundle_instances={"updated": updated}
        )
        expected_paths = {live_file: new_path, versioned_file: version_path}
        assert {file: file.bundle_path for file in processor._file_queue} == expected_paths
        assert list(processor._file_queue) == [live_file, versioned_file]
        assert {file: file.bundle_path for file in processor._files_awaiting_source} == expected_paths
        assert {file: file.bundle_path for file in processor._priority_files} == expected_paths
        assert {file: file.bundle_path for file in processor._callback_to_execute} == expected_paths
        assert processor._callback_to_execute == {
            live_file: [live_callback],
            versioned_file: [versioned_callback],
        }

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_retries_failed_update_construction_while_keeping_previous_bundle(
        self, mock_manager, mock_source, tmp_path
    ):
        previous = _make_bundle(tmp_path)
        updated = _make_bundle(tmp_path)
        previous.name = updated.name = "updated"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["updated"]
        bundles.get_updated_bundle_names.side_effect = [frozenset({"updated"}), frozenset()]
        bundles.get_bundle.side_effect = [RuntimeError("temporarily unavailable"), updated]

        processor = DagFileProcessorManager(max_runs=1)
        processor._dag_bundles = [previous]

        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == [previous]
        assert processor._bundles_pending_update == {"updated"}

        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == [updated]
        assert processor._bundles_pending_update == set()
        assert bundles.sync_bundles_to_db.call_args_list == [
            mock.call(deactivate_missing=True, bundle_instances={}),
            mock.call(deactivate_missing=True, bundle_instances={"updated": updated}),
        ]

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_applies_update_and_addition_together(self, mock_manager, mock_source, tmp_path):
        previous = _make_bundle(tmp_path)
        updated = _make_bundle(tmp_path)
        added = _make_bundle(tmp_path)
        previous.name = updated.name = "updated"
        added.name = "added"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["added", "updated"]
        bundles.get_updated_bundle_names.return_value = frozenset({"updated"})
        bundles.get_bundle.side_effect = {"added": added, "updated": updated}.__getitem__

        processor = DagFileProcessorManager(max_runs=1)
        processor._dag_bundles = [previous]
        processor._bundle_versions["updated"] = "v1"

        processor._reconcile_bundles(known_files={})

        assert processor._dag_bundles == [added, updated]
        assert processor._force_refresh_bundles == {"added", "updated"}
        assert "updated" not in processor._bundle_versions
        bundles.sync_bundles_to_db.assert_called_once_with(
            deactivate_missing=True, bundle_instances={"added": added, "updated": updated}
        )

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_retries_update_after_database_sync_fails(self, mock_manager, mock_source, tmp_path):
        previous = _make_bundle(tmp_path)
        updated = _make_bundle(tmp_path)
        previous.name = updated.name = "updated"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["updated"]
        bundles.get_updated_bundle_names.return_value = frozenset({"updated"})
        bundles.get_bundle.return_value = updated
        bundles.sync_bundles_to_db.side_effect = [RuntimeError("database unavailable"), False]

        processor = DagFileProcessorManager(max_runs=1)
        processor._dag_bundles = [previous]
        processor._bundle_versions["updated"] = "v1"

        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == [previous]
        assert processor._bundle_versions == {"updated": "v1"}
        assert processor._force_refresh_bundles == set()

        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == [updated]
        assert "updated" not in processor._bundle_versions
        assert processor._force_refresh_bundles == {"updated"}
        assert bundles.sync_bundles_to_db.call_args_list == [
            mock.call(deactivate_missing=True, bundle_instances={"updated": updated}),
            mock.call(deactivate_missing=True, bundle_instances={"updated": updated}),
        ]

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_reconcile_retries_template_persistence_after_sync_failure(
        self, mock_manager, mock_source, tmp_path
    ):
        added = _make_bundle(tmp_path)
        added.name = "added"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.return_value = ["added"]
        bundles.get_bundle.return_value = added
        bundles.sync_bundles_to_db.side_effect = [RuntimeError("database unavailable"), None]
        processor = DagFileProcessorManager(max_runs=1)
        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == []
        assert processor._force_refresh_bundles == set()
        processor._reconcile_bundles(known_files={})
        assert processor._dag_bundles == [added]
        assert bundles.sync_bundles_to_db.call_args_list == [
            mock.call(deactivate_missing=True, bundle_instances={"added": added}),
            mock.call(deactivate_missing=True, bundle_instances={"added": added}),
        ]

    @mock.patch(
        "airflow.dag_processing.manager._get_bundle_config_source",
        autospec=True,
        return_value=mock.Mock(spec=_ReloadingBundleConfigSource, lifecycle_class=_ReloadingBundleLifecycle),
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
    def test_reconcile_keeps_bundles_when_configuration_lookup_fails(
        self, mock_removed, mock_manager, mock_reload_enabled, tmp_path
    ):
        retained = _make_bundle(tmp_path)
        retained.name = "retained"
        bundles = mock_manager.return_value
        bundles.get_all_bundle_names.side_effect = RuntimeError("configuration unavailable")
        processor = DagFileProcessorManager(max_runs=1)
        processor._dag_bundles = [retained]
        processor._bundle_versions["retained"] = "v1"
        processor._force_refresh_bundles.add("retained")
        known_files = {"retained": set()}

        processor._reconcile_bundles(known_files=known_files)

        assert processor._dag_bundles == [retained]
        assert processor._bundle_versions == {"retained": "v1"}
        assert processor._force_refresh_bundles == {"retained"}
        assert known_files == {"retained": set()}
        bundles.get_bundle.assert_not_called()
        bundles.sync_bundles_to_db.assert_not_called()
        mock_removed.assert_not_called()

    @pytest.mark.parametrize("native", [False, True])
    @mock.patch.object(DagBundlesManager, "sync_bundles_to_db", autospec=True)
    @mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(LangSDKDagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    @mock.patch("airflow.dag_processing.manager.get_claiming_importer", autospec=True)
    def test_failed_reconciliation_preserves_configuration_for_active_work(
        self, mock_claim, mock_logger, mock_native, mock_python, mock_sync, tmp_path, native
    ):
        bundle_path = tmp_path / "$HOME"
        bundle_path.mkdir()
        config = [
            {
                "name": "bundle-a",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(bundle_path)},
                "team_name": "team-a",
            }
        ]
        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps(config))
        mock_logger.return_value = (structlog.get_logger(), mock.Mock(spec=["close"]))
        mock_claim.return_value = mock.sentinel.importer if native else None
        with conf_vars(
            {
                ("core", "multi_team"): "True",
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "0",
            }
        ):
            processor = DagFileProcessorManager(max_runs=1)
            processor.load_dag_bundles()
            processor.warm_importers()
            processor._bundle_name_to_team_name["bundle-a"] = None
            config_file.write_text("[]")
            mock_sync.side_effect = RuntimeError("database unavailable")
            processor._reconcile_bundles(known_files={})

            mock_start = mock_native if native else mock_python
            processor._create_process(
                DagFileInfo(bundle_name="bundle-a", bundle_path=bundle_path, rel_path=Path("dag.py")),
                source=DagParseSource(),
                team_name=None,
            )
            mock_start.assert_called_once()
            kwargs = mock_start.call_args.kwargs
            assert kwargs["bundle_config"] == BundleParseContext(team_name="team-a")
            assert kwargs["importer_registry"] is processor._get_importer_registry("bundle-a")
            assert processor._dag_bundle_manager.get_bundle("bundle-a").path == bundle_path
            assert "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST" not in os.environ

    @mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_parser_keeps_accepted_team_when_another_processor_clears_database_ownership(
        self, mock_logger, mock_start, tmp_path
    ):
        config = [
            {
                "name": "bundle-a",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(tmp_path)},
                "team_name": "team-a",
            }
        ]
        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps(config))
        mock_logger.return_value = (structlog.get_logger(), mock.Mock(spec=["close"]))
        with conf_vars(
            {
                ("core", "multi_team"): "True",
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
            }
        ):
            with create_session() as session:
                session.add(Team(name="team-a"))
            processor = DagFileProcessorManager(max_runs=1)
            processor.prepare_bundles()
            with create_session() as session:
                bundle = session.get(DagBundleModel, "bundle-a")
                bundle.active = False
                bundle.teams = []
            assert processor._get_team_name("bundle-a") is None
            file = DagFileInfo(bundle_name="bundle-a", bundle_path=tmp_path, rel_path=Path("dag.py"))
            for _ in range(2):
                processor._create_process(file, source=DagParseSource(), team_name=None)
                assert mock_start.call_args.kwargs["bundle_config"].team_name == "team-a"
                processor._reconcile_bundles(known_files={})
            with create_session() as session:
                assert session.get(DagBundleModel, "bundle-a").teams[0].name == "team-a"

    @pytest.mark.parametrize(("bundle_version", "expected_reads"), [(None, 1), ("v1", 2)])
    def test_callbacks_for_unconfigured_bundle_limit_configuration_reads(
        self, tmp_path, bundle_version, expected_reads
    ):
        config_file = tmp_path / "bundles.json"
        config_file.write_text("[]")
        runs = tmp_path / "runs"
        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"sh -c 'echo >> {runs}; cat {config_file}'",
                ("dag_processor", "bundle_refresh_check_interval"): "60",
            }
        ):
            processor = DagFileProcessorManager(max_runs=1)
            processor.load_dag_bundles()
            config_file.unlink()
            request = DagCallbackRequest(
                filepath="dag.py",
                dag_id="dag",
                run_id="run",
                bundle_name="removed-bundle",
                bundle_version=bundle_version,
            )
            for _ in range(3):
                processor._add_callbacks_to_queue([request])
        assert len(runs.read_text().splitlines()) == expected_reads

    @mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_parse_uses_accepted_importers_before_bundle_is_scanned(self, mock_logger, mock_start, tmp_path):
        config_file = tmp_path / "bundles.json"
        config_file.write_text(
            json.dumps(
                [
                    {
                        "name": "bundle-a",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": str(tmp_path)},
                    }
                ]
            )
        )
        runs = tmp_path / "runs"
        mock_logger.return_value = (structlog.get_logger(), mock.Mock(spec=["close"]))
        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"sh -c 'echo >> {runs}; cat {config_file}'",
                ("dag_processor", "bundle_refresh_check_interval"): "60",
            }
        ):
            processor = DagFileProcessorManager(max_runs=1)
            processor._create_process(
                DagFileInfo(bundle_name="bundle-a", bundle_path=tmp_path, rel_path=Path("dag.py")),
                source=DagParseSource(),
                team_name=None,
            )
            assert mock_start.call_args.kwargs["importer_registry"] is processor._get_importer_registry(
                "bundle-a"
            )
        assert len(runs.read_text().splitlines()) == 1

    @pytest.mark.parametrize("filtered_out", [False, True], ids=["in-scope", "out-of-scope-callback"])
    @mock.patch.object(DagBundlesManager, "sync_bundles_to_db", autospec=True)
    @mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_reconcile_removal_purges_queued_callbacks_without_crashing(
        self, mock_logger, mock_start, mock_sync, tmp_path, filtered_out
    ):
        retained_path = tmp_path / "retained"
        removed_path = tmp_path / "removed"
        retained_path.mkdir()
        removed_path.mkdir()
        retained_config = {
            "name": "retained",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(retained_path)},
        }
        removed_config = {
            "name": "removed",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(removed_path)},
        }
        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps([retained_config, removed_config]))
        mock_logger.return_value = (structlog.get_logger(), mock.Mock(spec=["close"]))
        mock_start.side_effect = lambda *args, **kwargs: self.mock_processor()[0]

        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "0",
            }
        ):
            processor = DagFileProcessorManager(
                max_runs=1, bundle_names_to_parse=["retained"] if filtered_out else None
            )
            processor.load_dag_bundles()
            removed_file = DagFileInfo(
                bundle_name="removed",
                bundle_path=removed_path,
                rel_path=Path("dag.py"),
                bundle_version="v1" if filtered_out else None,
            )
            retained_file = DagFileInfo(
                bundle_name="retained",
                bundle_path=retained_path,
                rel_path=Path("dag.py"),
            )
            removed_cb = mock.create_autospec(DagCallbackRequest, instance=True)
            retained_cb = mock.create_autospec(DagCallbackRequest, instance=True)
            processor._callback_to_execute[removed_file] = [removed_cb]
            processor._callback_to_execute[retained_file] = [retained_cb]
            processor._file_queue = OrderedDict.fromkeys([removed_file, retained_file])
            known_files = {"retained": {retained_file}}
            if not filtered_out:
                known_files["removed"] = {removed_file}

            config_file.write_text(json.dumps([retained_config]))
            processor._reconcile_bundles(known_files=known_files)

            assert removed_file not in processor._callback_to_execute
            assert removed_file not in processor._file_queue

            processor._start_new_processes()

            assert list(processor._processors) == [retained_file]
            mock_start.assert_called_once()
            assert mock_start.call_args.kwargs["bundle_name"] == "retained"
            assert mock_start.call_args.kwargs["callbacks"] == [retained_cb]

    @mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_start_new_processes_skips_queued_callback_for_unconfigured_bundle(
        self, mock_logger, mock_start, tmp_path, caplog
    ):
        retained_path = tmp_path / "retained"
        retained_path.mkdir()
        retained_config = {
            "name": "retained",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(retained_path)},
        }
        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps([retained_config]))
        mock_logger.return_value = (structlog.get_logger(), mock.Mock(spec=["close"]))
        mock_start.side_effect = lambda *args, **kwargs: self.mock_processor()[0]

        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "60",
            }
        ):
            processor = DagFileProcessorManager(max_runs=1)
            processor.load_dag_bundles()
            removed_file = DagFileInfo(
                bundle_name="removed",
                bundle_path=tmp_path / "removed",
                rel_path=Path("dag.py"),
                bundle_version="v1",
            )
            retained_file = DagFileInfo(
                bundle_name="retained",
                bundle_path=retained_path,
                rel_path=Path("dag.py"),
            )
            retained_cb = mock.create_autospec(DagCallbackRequest, instance=True)
            processor._callback_to_execute[removed_file] = [
                mock.create_autospec(DagCallbackRequest, instance=True)
            ]
            processor._callback_to_execute[retained_file] = [retained_cb]
            processor._priority_files.add(removed_file)
            processor._file_queue = OrderedDict.fromkeys([removed_file, retained_file])

            processor._start_new_processes()

        assert list(processor._processors) == [retained_file]
        assert removed_file not in processor._callback_to_execute
        assert removed_file not in processor._priority_files
        mock_logger.assert_called_once_with(processor, retained_file)
        mock_start.assert_called_once()
        assert mock_start.call_args.kwargs["bundle_name"] == "retained"
        assert {
            "event": "Skipping dag.py because bundle removed is no longer configured",
            "log_level": "warning",
        } in caplog

    @pytest.mark.parametrize("bundle_names_to_parse", [None, ["bundle-a", "bundle-b"]])
    @pytest.mark.parametrize("remove_all", [False, True])
    def test_reconcile_repairs_stale_writer_only_when_unfiltered(
        self, tmp_path, bundle_names_to_parse, remove_all
    ):
        configs = [
            {
                "name": f"bundle-{name}",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(tmp_path / name)},
            }
            for name in ("a", "b")
        ]
        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps(configs))
        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "0",
            }
        ):
            processor = DagFileProcessorManager(max_runs=1, bundle_names_to_parse=bundle_names_to_parse)
            processor.sync_bundles()
            processor._dag_bundles = processor.get_all_bundles()
            config_file.write_text(json.dumps([] if remove_all else configs[1:]))
            processor._reconcile_bundles(known_files={})
            with create_session() as session:
                bundle_a = session.get(DagBundleModel, "bundle-a")
                assert bundle_a.active is bool(bundle_names_to_parse)
                bundle_a.active = True
                session.add(
                    DagModel(
                        dag_id="removed_bundle_dag",
                        bundle_name="bundle-a",
                        fileloc=str(tmp_path / "a" / "dag.py"),
                        relative_fileloc="dag.py",
                        is_stale=False,
                    )
                )
            processor._reconcile_bundles(known_files={})
            cleanup_processor_metadata()
            with create_session() as session:
                assert session.get(DagBundleModel, "bundle-a").active is bool(bundle_names_to_parse)
                assert session.get(DagModel, "removed_bundle_dag").is_stale is (not bundle_names_to_parse)
                if remove_all:
                    assert session.get(DagBundleModel, "bundle-b").active is bool(bundle_names_to_parse)
            assert [bundle.name for bundle in processor._dag_bundles] == ([] if remove_all else ["bundle-b"])

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_reconcile_update_failed_initialize_keeps_existing_dags_active(
        self, mock_create_process, tmp_path
    ):
        v1_path = tmp_path / "v1"
        v1_path.mkdir()
        (v1_path / "dag.py").write_text("from airflow.sdk import DAG\nDAG('existing_dag')\n")

        def bundle_config(tracking_ref: str) -> list[dict[str, object]]:
            return [
                {
                    "name": "bundle-a",
                    "classpath": f"{TrackingRefBundle.__module__}.{TrackingRefBundle.__qualname__}",
                    "kwargs": {"root": str(tmp_path), "tracking_ref": tracking_ref},
                }
            ]

        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps(bundle_config("v1")))

        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "0",
                ("dag_processor", "min_file_process_interval"): "0",
            }
        ):
            processor = DagFileProcessorManager(max_runs=-1, bundle_refresh_check_interval=0)
            processor.prepare_bundles()
            known_files: dict[str, set[DagFileInfo]] = {}
            processor._refresh_dag_bundles(known_files)

            dag_file = DagFileInfo(bundle_name="bundle-a", bundle_path=v1_path, rel_path=Path("dag.py"))
            assert known_files == {"bundle-a": {dag_file}}
            processor._file_queue.clear()
            with create_session() as session:
                session.add(
                    DagModel(
                        dag_id="existing_dag",
                        bundle_name="bundle-a",
                        fileloc=str(v1_path / "dag.py"),
                        relative_fileloc="dag.py",
                        last_parsed_time=DEFAULT_DATE,
                        is_stale=False,
                    )
                )
            processor._file_stats[dag_file] = DagFileStat(run_count=1, last_finish_time=DEFAULT_DATE)

            config_file.write_text(json.dumps(bundle_config("missing-tag")))
            for _ in range(2):
                processor._refresh_dag_bundles(known_files)
                processor._refill_file_queue(known_files)
                processor._start_new_processes()
                processor._last_deactivate_stale_dags_time = float("-inf")
                processor._scan_stale_dags()
                cleanup_processor_metadata()

            assert len(processor._dag_bundles) == 1
            assert isinstance(processor._dag_bundles[0], TrackingRefBundle)
            assert processor._dag_bundles[0].tracking_ref == "missing-tag"
            assert not processor._dag_bundles[0].is_initialized
            assert "bundle-a" in processor._bundles_needing_refresh
            assert "bundle-a" not in processor._bundle_parse_sources
            assert known_files == {"bundle-a": {dag_file}}
            assert list(processor._files_awaiting_source) == [dag_file]
            mock_create_process.assert_not_called()
            with create_session() as session:
                bundle = session.get(DagBundleModel, "bundle-a")
                assert bundle.active is True
                assert bundle.version == "v1"
                assert session.get(DagModel, "existing_dag").is_stale is False

            config_file.write_text(json.dumps(bundle_config("v1")))
            self._configure_mock_processes(mock_create_process)
            processor._refresh_dag_bundles(known_files)
            processor._refill_file_queue(known_files)
            processor._start_new_processes()

            assert processor._dag_bundles[0].is_initialized
            assert "bundle-a" not in processor._bundles_needing_refresh
            assert processor._bundle_versions["bundle-a"] == "v1"
            assert not processor._files_awaiting_source
            mock_create_process.assert_called_once()
            assert mock_create_process.call_args.args[1].bundle_path == v1_path
            with create_session() as session:
                assert session.get(DagBundleModel, "bundle-a").active is True
                assert session.get(DagModel, "existing_dag").is_stale is False

    def test_startup_parses_only_synced_bundles(self, tmp_path):
        configs = [
            {
                "name": f"bundle-{name}",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(tmp_path / name)},
            }
            for name in ("a", "b")
        ]
        config_file = tmp_path / "bundles.json"
        config_file.write_text(json.dumps(configs[:1]))
        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "0",
            }
        ):
            processor = DagFileProcessorManager(max_runs=1)
            processor.sync_bundles()
            config_file.write_text(json.dumps(configs))
            processor.load_dag_bundles()
            assert [bundle.name for bundle in processor._dag_bundles] == ["bundle-a"]
            with create_session() as session:
                assert session.get(DagBundleModel, "bundle-b") is None

    def mock_processor(self, start_time: float | None = None) -> tuple[DagFileProcessorProcess, socket]:
        proc = MagicMock()
        logger_filehandle = MagicMock()
        proc.create_time.return_value = time.time()
        proc.wait.return_value = 0
        read_end, write_end = socketpair()
        ret = DagFileProcessorProcess(
            process_log=MagicMock(),
            id=uuid7(),
            pid=1234,
            process=proc,
            stdin=write_end,
            logger_filehandle=logger_filehandle,
            client=MagicMock(),
            bundle_name="testing",
            dag_file_rel_path="test_dag.py",
        )
        if start_time:
            ret.start_time = start_time
        ret._open_sockets.clear()
        return ret, read_end

    def _configure_mock_processes(self, create, *processors):
        if not processors:
            processors = (create.return_value,)
        elif len(processors) == 1:
            create.return_value = processors[0]
        remaining = iter(processors)

        def start(manager, dag_file, *, source, team_name):
            processor = next(remaining)
            processor.parse_source = source
            return processor

        create.side_effect = start

    @pytest.fixture
    def clear_parse_import_errors(self):
        clear_db_import_errors()

    @pytest.mark.usefixtures("clear_parse_import_errors")
    @conf_vars({("core", "load_examples"): "False"})
    def test_remove_file_clears_import_error(self, tmp_path, configure_testing_dag_bundle):
        path_to_parse = tmp_path / "temp_dag.py"

        # Generate original import error
        path_to_parse.write_text("an invalid airflow DAG")

        with configure_testing_dag_bundle(path_to_parse):
            manager = DagFileProcessorManager(
                max_runs=1,
                processor_timeout=365 * 86_400,
            )

            manager.run()

            with create_session() as session:
                import_errors = session.scalars(select(ParseImportError)).all()
                assert len(import_errors) == 1

                path_to_parse.unlink()

            # Rerun the parser once the dag file has been removed
            manager.run()

            with create_session() as session:
                import_errors = session.scalars(select(ParseImportError)).all()

                assert len(import_errors) == 0
                session.rollback()

    @pytest.mark.usefixtures("clear_parse_import_errors")
    def test_clear_orphaned_import_errors_keeps_zip_inner_file_errors(self, session, tmp_path):
        zip_path = tmp_path / "test_zip.zip"
        _create_zip_bundle_with_valid_and_broken_dags(zip_path)

        session.add(
            ParseImportError(
                filename="test_zip.zip/broken_dag.py",
                bundle_name="testing",
                timestamp=timezone.utcnow(),
                stacktrace="zip import error",
            )
        )
        session.flush()

        bundle = _make_bundle(tmp_path)
        manager = DagFileProcessorManager(max_runs=1)
        manager.clear_orphaned_import_errors(
            bundle_name="testing",
            observed_filelocs=manager._get_observed_filelocs(manager._find_files_in_bundle(bundle).files),
            session=session,
        )
        session.flush()

        import_errors = session.scalars(select(ParseImportError)).all()
        assert len(import_errors) == 1
        assert import_errors[0].filename == "test_zip.zip/broken_dag.py"

    def test_find_files_in_bundle_parses_zip_once_and_observes_its_members(self, tmp_path):
        zip_path = tmp_path / "test_zip.zip"
        _create_zip_bundle_with_valid_and_broken_dags(zip_path)
        bundle = _make_bundle(tmp_path)

        manager = DagFileProcessorManager(max_runs=1)
        found_files = manager._find_files_in_bundle(bundle)

        assert found_files.files == {
            DagFileInfo(bundle_name="testing", rel_path=Path("test_zip.zip"), bundle_path=tmp_path)
        }
        assert manager._get_observed_filelocs(found_files.files) == {
            "test_zip.zip",
            "test_zip.zip/valid_dag.py",
            "test_zip.zip/broken_dag.py",
        }

    @pytest.mark.parametrize("absolute", [False, True], ids=["relative", "absolute"])
    @mock.patch("airflow.dag_processing.manager.get_importer_registry", autospec=True)
    def test_find_files_in_bundle_makes_discovery_errors_bundle_relative(
        self, mock_get_registry, tmp_path, absolute
    ):
        (tmp_path / "broken.dag").write_text("")
        source_reference = os.fspath(tmp_path / "broken.dag") if absolute else "broken.dag"
        mock_get_registry.return_value.list_dag_definitions.return_value = [
            (mock.sentinel.importer, DagImportError(source_reference=source_reference, message="boom"))
        ]
        bundle = _make_bundle(tmp_path)
        found_files = DagFileProcessorManager(max_runs=1)._find_files_in_bundle(bundle)

        assert [file.definition_locs for file in found_files.files] == [frozenset({"broken.dag"})]
        assert found_files.failed_sources == frozenset({"broken.dag"})
        assert found_files.files == {
            DagFileInfo(bundle_name="testing", rel_path=Path("broken.dag"), bundle_path=tmp_path)
        }

    @pytest.mark.parametrize(
        "item",
        [
            DagImportError(source_reference="missing.dag", message="boom"),
            MagicMock(spec=DagDefinition, **{"get_relative_loc.return_value": "virtual/dag"}),
        ],
        ids=["error", "definition"],
    )
    @mock.patch("airflow.dag_processing.manager.get_importer_registry", autospec=True)
    def test_find_files_in_bundle_warns_about_items_no_file_holds(
        self, mock_get_registry, tmp_path, item, caplog
    ):
        mock_get_registry.return_value.list_dag_definitions.return_value = [(mock.sentinel.importer, item)]

        found_files = DagFileProcessorManager(max_runs=1)._find_files_in_bundle(_make_bundle(tmp_path))

        assert found_files.files == set()
        assert {
            "event": f"Ignoring {item!r} listed in bundle testing: no file in the bundle holds it",
            "log_level": "warning",
        } in caplog

    @pytest.mark.parametrize("absolute", [False, True], ids=["relative", "absolute"])
    @mock.patch("airflow.dag_processing.manager.get_importer_registry", autospec=True)
    def test_find_files_in_bundle_warns_about_items_outside_the_bundle(
        self, mock_get_registry, tmp_path, absolute, caplog
    ):
        (tmp_path / "outside.dag").write_text("")
        bundle_path = tmp_path / "bundle"
        bundle_path.mkdir()
        loc = os.fspath(tmp_path / "outside.dag") if absolute else "../outside.dag"
        item = MagicMock(spec=DagDefinition, **{"get_relative_loc.return_value": loc})
        mock_get_registry.return_value.list_dag_definitions.return_value = [(mock.sentinel.importer, item)]

        found_files = DagFileProcessorManager(max_runs=1)._find_files_in_bundle(_make_bundle(bundle_path))

        assert found_files.files == set()
        assert {
            "event": f"Ignoring {item!r} listed in bundle testing: it resolves outside the bundle",
            "log_level": "warning",
        } in caplog

    @conf_vars(
        {
            (
                "dag_processor",
                "dag_importer_configs",
            ): '[{"classpath": "airflow.sdk.importers.PythonDagImporter", "extensions": [".dag"]}]'
        }
    )
    def test_find_files_in_bundle_uses_configured_importers(self, tmp_path):
        (tmp_path / "custom.dag").write_text("from airflow.sdk import DAG\n")
        bundle = _make_bundle(tmp_path)

        manager = DagFileProcessorManager(max_runs=1)
        found_files = manager._find_files_in_bundle(bundle)

        assert [file.definition_locs for file in found_files.files] == [frozenset({"custom.dag"})]
        assert found_files.files == {
            DagFileInfo(bundle_name="testing", rel_path=Path("custom.dag"), bundle_path=tmp_path)
        }

    def test_find_files_in_bundle_honours_airflowignore(self, tmp_path):
        dag_source = "from airflow.sdk import DAG\n"
        (tmp_path / ".airflowignore").write_text("ignored.py\nignored.zip\n")
        (tmp_path / "kept.py").write_text(dag_source)
        (tmp_path / "ignored.py").write_text(dag_source)
        with zipfile.ZipFile(tmp_path / "ignored.zip", "w") as zf:
            zf.writestr("dag.py", dag_source)

        found_files = DagFileProcessorManager(max_runs=1)._find_files_in_bundle(_make_bundle(tmp_path))

        assert {file.rel_path for file in found_files.files} == {Path("kept.py")}

    def test_sync_bundles_deactivates_missing_when_owning_all_bundles(self):
        """A processor with no bundle filter owns the full config and may deactivate missing bundles."""
        manager = DagFileProcessorManager(max_runs=1)
        with mock.patch("airflow.dag_processing.manager.DagBundlesManager") as mock_bundles_manager:
            manager.sync_bundles()
        mock_bundles_manager.return_value.sync_bundles_to_db.assert_called_once_with(deactivate_missing=True)

    def test_sync_bundles_does_not_deactivate_missing_when_filtered(self):
        """A processor started with ``--bundle-name`` owns a subset and must not deactivate others."""
        manager = DagFileProcessorManager(max_runs=1, bundle_names_to_parse=["only-mine"])
        with mock.patch("airflow.dag_processing.manager.DagBundlesManager") as mock_bundles_manager:
            manager.sync_bundles()
        mock_bundles_manager.return_value.sync_bundles_to_db.assert_called_once_with(deactivate_missing=False)

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_sync_bundles_keeps_missing_bundles_when_asked_without_a_filter(self, mock_bundles_manager):
        """Catalog provisioning from a host that configures only some bundles keeps the others active."""
        DagFileProcessorManager(max_runs=0).sync_bundles(deactivate_missing=False)
        mock_bundles_manager.return_value.sync_bundles_to_db.assert_called_once_with(deactivate_missing=False)

    @pytest.mark.parametrize(
        "safe_mode",
        [
            pytest.param(False, id="safe-mode-off-includes-keywordless"),
            pytest.param(True, id="safe-mode-on-filters-keywordless"),
        ],
    )
    def test_find_files_in_bundle_respects_dag_discovery_safe_mode(self, tmp_path, safe_mode):
        (tmp_path / "with_keywords.py").write_text("from airflow.sdk import DAG\n")
        (tmp_path / "no_keywords.py").write_text("from mycompany.pipelines import flow\n")
        bundle = _make_bundle(tmp_path)

        with conf_vars({("core", "dag_discovery_safe_mode"): str(safe_mode)}):
            manager = DagFileProcessorManager(max_runs=1)

        expected = {Path("with_keywords.py")}
        if not safe_mode:
            expected.add(Path("no_keywords.py"))
        found_files = manager._find_files_in_bundle(bundle)
        assert {file.rel_path for file in found_files.files} == expected

    @pytest.mark.parametrize(
        "safe_mode",
        [
            pytest.param(False, id="safe-mode-off-includes-keywordless"),
            pytest.param(True, id="safe-mode-on-filters-keywordless"),
        ],
    )
    def test_find_files_in_bundle_observed_zip_members_respect_safe_mode(self, tmp_path, safe_mode):
        """ZIP-member discovery used for deactivation must honor the configured safe_mode.

        With ``dag_discovery_safe_mode=False`` a keyword-less (wrapped) zip member is parsed and
        activated, so it must also be reported as observed -- otherwise it is deactivated right
        after being parsed. This path previously hardcoded safe_mode=True.
        """
        zip_path = tmp_path / "test_zip.zip"
        _create_zip_bundle_with_keywordless_dag(zip_path)

        bundle = _make_bundle(tmp_path)

        with conf_vars({("core", "dag_discovery_safe_mode"): str(safe_mode)}):
            manager = DagFileProcessorManager(max_runs=1)
        observed_filelocs = manager._get_observed_filelocs(manager._find_files_in_bundle(bundle).files)

        expected = {"test_zip.zip", "test_zip.zip/with_keywords.py"}
        if not safe_mode:
            expected.add("test_zip.zip/no_keywords.py")
        assert observed_filelocs == expected

    @pytest.mark.usefixtures("clear_parse_import_errors")
    def test_refresh_dag_bundles_keeps_zip_inner_file_errors(self, session, tmp_path, configure_dag_bundles):
        bundle_path = tmp_path / "bundleone"
        bundle_path.mkdir()
        zip_path = bundle_path / "test_zip.zip"
        _create_zip_bundle_with_valid_and_broken_dags(zip_path)

        session.add(
            ParseImportError(
                filename="test_zip.zip/broken_dag.py",
                bundle_name="bundleone",
                timestamp=timezone.utcnow(),
                stacktrace="zip import error",
            )
        )
        session.flush()

        with configure_dag_bundles({"bundleone": bundle_path}):
            DagBundlesManager().sync_bundles_to_db()
            manager = DagFileProcessorManager(max_runs=1)
            manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())
            manager._refresh_dag_bundles({})

        import_errors = session.scalars(select(ParseImportError)).all()
        assert len(import_errors) == 1
        assert import_errors[0].filename == "test_zip.zip/broken_dag.py"

    def test_refresh_dag_bundles_calls_legacy_deactivate_deleted_dags_override(
        self, tmp_path, configure_dag_bundles
    ):
        bundle_path = tmp_path / "bundleone"
        bundle_path.mkdir()
        dag_path = bundle_path / "test_dag.py"
        dag_path.write_text("from airflow.sdk import DAG\n")

        class BackwardCompatibleManager(DagFileProcessorManager):
            seen_bundle_name: str | None = None
            seen_present: set[DagFileInfo] | None = None

            def deactivate_deleted_dags(self, bundle_name: str, present: set[DagFileInfo]) -> None:
                self.seen_bundle_name = bundle_name
                self.seen_present = present

        with configure_dag_bundles({"bundleone": bundle_path}):
            DagBundlesManager().sync_bundles_to_db()
            manager = BackwardCompatibleManager(max_runs=1)
            manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())
            manager._refresh_dag_bundles({})

        assert manager.seen_bundle_name == "bundleone"
        assert manager.seen_present == {
            DagFileInfo(
                bundle_name="bundleone",
                rel_path=Path("test_dag.py"),
                bundle_path=bundle_path,
            )
        }

    def test_refresh_dag_bundles_calls_legacy_clear_orphaned_import_errors_override(
        self, tmp_path, configure_dag_bundles
    ):
        bundle_path = tmp_path / "bundleone"
        bundle_path.mkdir()
        (bundle_path / "test_dag.py").write_text("from airflow.sdk import DAG\n")

        class BackwardCompatibleManager(DagFileProcessorManager):
            seen_bundle_name: str | None = None
            seen_observed_filelocs: set[str] | None = None

            def clear_orphaned_import_errors(
                self, bundle_name: str, observed_filelocs: set[str], *, session=None
            ) -> None:
                self.seen_bundle_name = bundle_name
                self.seen_observed_filelocs = observed_filelocs

        with configure_dag_bundles({"bundleone": bundle_path}):
            DagBundlesManager().sync_bundles_to_db()
            manager = BackwardCompatibleManager(max_runs=1)
            manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())
            manager._refresh_dag_bundles({})

        assert manager.seen_bundle_name == "bundleone"
        assert manager.seen_observed_filelocs == {"test_dag.py"}

    @conf_vars({("core", "load_examples"): "False"})
    def test_max_runs_when_no_files(self, tmp_path):
        with conf_vars({("core", "dags_folder"): str(tmp_path)}):
            manager = DagFileProcessorManager(max_runs=1)
            manager.run()

        # TODO: AIP-66 no asserts?

    def test_start_new_processes_with_same_filepath(self, configure_testing_dag_bundle):
        """
        A priority request waits while an existing processor uses its file, without blocking other files.
        """
        with configure_testing_dag_bundle("/tmp"):
            manager = DagFileProcessorManager(max_runs=1)
            manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())

        file_1 = DagFileInfo(bundle_name="testing", rel_path=Path("file_1.py"), bundle_path=TEST_DAGS_FOLDER)
        file_2 = DagFileInfo(
            bundle_name="testing", rel_path=Path("folder/file 2.py"), bundle_path=TEST_DAGS_FOLDER
        )
        file_3 = DagFileInfo(bundle_name="testing", rel_path=Path("file_3.py"), bundle_path=TEST_DAGS_FOLDER)
        manager._file_queue = OrderedDict.fromkeys([file_1, file_2, file_3])
        manager._add_files_to_queue([file_1], mode="frontprio")
        manager._bundle_parse_sources["testing"] = DagParseSource()

        # Mock that only one processor exists. This processor runs with 'file_1'
        manager._processors[file_1] = MagicMock()
        # Start New Processes
        with (
            mock.patch.object(DagFileProcessorManager, "_create_process"),
            mock.patch("airflow.dag_processing.manager.stats.incr") as stats_incr_mock,
        ):
            manager._start_new_processes()

        stats_incr_mock.assert_called_once_with(
            "dag_processing.processes",
            tags={"file_path": "folder_file_2.py", "bundle_name": "testing", "action": "start"},
        )

        # Because of the config: '[dag_processor] parsing_processes = 2'
        # verify that only one extra process is created
        # and since a processor with 'file_1' already exists,
        # even though it is first in '_file_path_queue'
        # a new processor is created with 'file_2' and not 'file_1'.

        assert file_1 in manager._processors.keys()
        assert file_2 in manager._processors.keys()
        assert OrderedDict.fromkeys([file_1, file_3]) == manager._file_queue
        assert manager._priority_files == {file_1}
        assert not manager._files_awaiting_source

    def test_handle_removed_files_when_processor_file_path_not_in_new_file_paths(self):
        """Ensure processors and file stats are removed when the file path is not in the new file paths"""
        manager = DagFileProcessorManager(max_runs=1)
        bundle_name = "testing"
        file = DagFileInfo(
            bundle_name=bundle_name, rel_path=Path("missing_file.txt"), bundle_path=TEST_DAGS_FOLDER
        )

        manager._processors[file] = MagicMock()
        manager._file_stats[file] = DagFileStat()

        manager.handle_removed_files({bundle_name: set()})
        assert manager._processors == {}
        assert file not in manager._file_stats

    def test_handle_removed_files_when_processor_file_path_is_present(self):
        """handle_removed_files should not purge files that are still present."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle_name = "testing"
        file = DagFileInfo(bundle_name=bundle_name, rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER)
        mock_processor = MagicMock()

        manager._processors[file] = mock_processor

        manager.handle_removed_files(known_files={bundle_name: {file}})
        assert manager._processors == {file: mock_processor}

    def test_handle_removed_files_uses_public_extension_points(self):
        manager = DagFileProcessorManager(max_runs=1)
        bundle_name = "testing"
        file = DagFileInfo(bundle_name=bundle_name, rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER)

        with (
            mock.patch.object(manager, "purge_removed_files_from_queue") as purge_queue,
            mock.patch.object(manager, "terminate_orphan_processes") as terminate_processors,
            mock.patch.object(manager, "remove_orphaned_file_stats") as remove_stats,
        ):
            manager.handle_removed_files(known_files={bundle_name: {file}})

        purge_queue.assert_called_once_with(present={file})
        terminate_processors.assert_called_once_with(present={file})
        remove_stats.assert_called_once_with(present={file})

    def test_purge_removed_files_keeps_versioned_callback_file_when_unversioned_file_is_present(self):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks.py")
        present_file = _get_file_infos(["callbacks.py"])[0]

        manager._file_queue = OrderedDict.fromkeys([versioned_file])

        manager.purge_removed_files_from_queue(present={present_file})

        assert manager._file_queue == OrderedDict.fromkeys([versioned_file])

    def test_purge_removed_files_drops_versioned_callback_file_when_truly_absent(self):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks.py")

        manager._file_queue = OrderedDict.fromkeys([versioned_file])

        manager.purge_removed_files_from_queue(present=set())

        assert manager._file_queue == OrderedDict()

    def test_terminate_orphan_processes_keeps_versioned_callback_processor_when_unversioned_file_is_present(
        self,
    ):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks.py")
        present_file = _get_file_infos(["callbacks.py"])[0]
        processor = MagicMock()

        manager._processors[versioned_file] = processor

        manager.terminate_orphan_processes(present={present_file})

        assert manager._processors == {versioned_file: processor}
        processor.kill.assert_not_called()

    def test_terminate_orphan_processes_kills_processor_when_file_is_truly_absent(self):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks with spaces.py")
        processor = MagicMock()

        manager._processors[versioned_file] = processor

        with mock.patch("airflow.dag_processing.manager.stats.decr") as stats_decr_mock:
            manager.terminate_orphan_processes(present=set())

        assert manager._processors == {}
        stats_decr_mock.assert_called_once_with(
            "dag_processing.processes",
            tags={"file_path": "callbacks_with_spaces.py", "bundle_name": "testing", "action": "stop"},
        )
        processor.kill.assert_called_once_with(signal.SIGKILL)

    def test_terminate_orphan_processes_tolerates_stale_file_handle_on_close(self):
        """A stale NFS file handle on close (e.g. OpenShift) must not crash the manager."""
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks.py")
        processor, _ = self.mock_processor()
        processor.logger_filehandle.close.side_effect = OSError(116, "Stale file handle")

        manager._processors[versioned_file] = processor

        with (
            mock.patch.object(type(processor), "kill"),
            mock.patch("airflow.dag_processing.manager.stats.decr"),
        ):
            manager.terminate_orphan_processes(present=set())

        assert manager._processors == {}

    def test_remove_orphaned_file_stats_keeps_versioned_callback_stats_when_unversioned_file_is_present(self):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks.py")
        present_file = _get_file_infos(["callbacks.py"])[0]

        manager._file_stats[versioned_file] = DagFileStat()

        manager.remove_orphaned_file_stats(present={present_file})

        assert manager._file_stats == {versioned_file: DagFileStat()}

    def test_remove_orphaned_file_stats_drops_versioned_callback_stats_when_truly_absent(self):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("callbacks.py")

        manager._file_stats[versioned_file] = DagFileStat()

        manager.remove_orphaned_file_stats(present=set())

        assert manager._file_stats == {}

    @pytest.mark.parametrize("timed_out", [False, True], ids=["finished", "timed-out"])
    @mock.patch.object(DagFileProcessorProcess, "kill", autospec=True)
    def test_callback_attempt_for_a_removed_file_does_not_restore_its_stats(self, mock_kill, timed_out):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        client.get_bundles.return_value = []
        manager = create_manager(max_runs=1, api_client=client, processor_timeout=1)
        file = _get_file_infos(["removed.py"])[0]
        processor, _ = self.mock_processor(start_time=time.monotonic() - (5 if timed_out else 0))
        processor.had_callbacks = True
        processor.parsing_result = None
        manager._processors[file] = processor
        manager._file_stats[file] = DagFileStat(run_count=1)
        callback = DagCallbackRequest(
            filepath="removed.py", bundle_name=file.bundle_name, bundle_version=None, dag_id="d", run_id="r"
        )
        get_api_work_source(manager)._callback_attempts[processor.id] = {
            0: make_work(file.bundle_name, callback=callback)
        }

        manager.terminate_orphan_processes(present=set())
        manager.remove_orphaned_file_stats(present=set())
        assert manager._processors == {file: processor}
        if timed_out:
            manager._kill_timed_out_processors()
        else:
            manager.handle_parsing_result(file, processor)

        assert file not in manager._file_stats

    @pytest.mark.parametrize(
        ("parsed_before", "timed_out"),
        [
            pytest.param(True, False, id="parsed-finished"),
            pytest.param(True, True, id="parsed-timed-out"),
            pytest.param(False, True, id="unparsed-timed-out"),
        ],
    )
    @mock.patch.object(DagFileProcessorProcess, "kill", autospec=True)
    def test_callback_attempt_never_records_a_parse(self, mock_kill, parsed_before, timed_out):
        manager = DagFileProcessorManager(max_runs=1, processor_timeout=1)
        file = _get_file_infos(["file_1.py"])[0]
        scan_stat = DagFileStat(
            num_dags=2, last_finish_time=timezone.datetime(2026, 1, 1), last_duration=1.0, run_count=1
        )
        if parsed_before:
            manager._file_stats[file] = scan_stat
        processor, _ = self.mock_processor(start_time=time.monotonic() - (5 if timed_out else 0))
        processor.had_callbacks = True
        processor.started_callbacks = {0}
        processor.parsing_result = None
        manager._processors[file] = processor

        if timed_out:
            manager._kill_timed_out_processors()
        else:
            manager.handle_parsing_result(file, processor)

        stat = manager._file_stats[file]
        if parsed_before:
            assert stat == scan_stat
        else:
            assert (stat.run_count, stat.last_finish_time, stat.import_errors) == (0, None, 0)

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_files_in_queue_sorted_alphabetically(self):
        """Test dag files are sorted alphabetically"""
        file_names = ["file_3.py", "file_2.py", "file_4.py", "file_1.py"]
        dag_files = _get_file_infos(file_names)
        ordered_dag_files = _get_file_infos(sorted(file_names))

        manager = DagFileProcessorManager(max_runs=1)
        known_files = {"some-bundle": set(dag_files)}
        assert manager._file_queue == OrderedDict()
        manager.prepare_file_queue(known_files=known_files)
        assert manager._file_queue == OrderedDict.fromkeys(ordered_dag_files)

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "random_seeded_by_host"})
    def test_files_sorted_random_seeded_by_host(self):
        """Test files are randomly sorted and seeded by host name"""
        f_infos = _get_file_infos(["file_3.py", "file_2.py", "file_4.py", "file_1.py"])
        known_files = {"anything": f_infos}
        manager = DagFileProcessorManager(max_runs=1)

        assert manager._file_queue == OrderedDict()
        manager.prepare_file_queue(known_files=known_files)  # using list over test for reproducibility
        random.Random(get_hostname()).shuffle(f_infos)
        expected = OrderedDict.fromkeys(f_infos)
        assert manager._file_queue == expected

        # Verify running it again produces same order
        manager.prepare_file_queue(known_files=known_files)
        assert manager._file_queue == expected

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime", new=mock_get_mtime)
    def test_files_sorted_by_modified_time(self):
        """Test files are sorted by modified time"""
        paths_with_mtime = [
            ("file_3.py", 3.0),
            ("file_2.py", 2.0),
            ("file_4.py", 5.0),
            ("file_1.py", 4.0),
        ]
        filenames = encode_mtime_in_filename(paths_with_mtime)
        dag_files = _get_file_infos(filenames)

        manager = DagFileProcessorManager(max_runs=1)

        assert manager._file_queue == OrderedDict()
        manager.prepare_file_queue(known_files={"any": set(dag_files)})
        ordered_files = _get_file_infos(
            [
                "file_4-ss=5.0.py",
                "file_1-ss=4.0.py",
                "file_3-ss=3.0.py",
                "file_2-ss=2.0.py",
            ]
        )
        assert manager._file_queue == OrderedDict.fromkeys(ordered_files)

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime", new=mock_get_mtime)
    def test_queued_files_exclude_missing_file(self):
        """Check that a file is not enqueued for processing if it has been deleted"""
        file_and_mtime = [("file_3.py", 2.0), ("file_2.py", 3.0), ("file_4.py", FileNotFoundError)]
        filenames = encode_mtime_in_filename(file_and_mtime)
        file_infos = _get_file_infos(filenames)
        manager = DagFileProcessorManager(max_runs=1)
        manager._priority_files = set(file_infos)
        manager.prepare_file_queue(known_files={"any": set(file_infos)})
        ordered_files = _get_file_infos(["file_2-ss=3.0.py", "file_3-ss=2.0.py"])
        assert manager._file_queue == OrderedDict.fromkeys(ordered_files)
        assert manager._priority_files == set(ordered_files)

    @pytest.mark.parametrize(("found_by", "finished"), [(None, True), ("refill", False), ("listing", False)])
    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    def test_a_missing_file_leaves_the_finite_run_quota_until_it_is_found(self, found_by, finished, tmp_path):
        busy, missing = (
            DagFileInfo(bundle_name="testing", bundle_path=tmp_path, rel_path=Path(name))
            for name in ("busy.py", "missing.py")
        )
        busy.absolute_path.touch()
        known_files = {"testing": {busy, missing}}
        manager = DagFileProcessorManager(max_runs=2)
        manager.handle_removed_files(known_files)
        manager._num_run = 2
        # The other file's last parse stays in flight while the missing file is found absent and returns.
        manager._file_stats[busy] = DagFileStat(run_count=1)
        processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
        processor.had_callbacks = False
        manager._processors[busy] = processor

        manager._refill_file_queue(known_files)
        assert not manager._file_queue

        if found_by is not None:
            missing.absolute_path.touch()
        if found_by == "refill":
            manager._refill_file_queue(known_files)
            assert list(manager._file_queue) == [missing]
            manager._file_queue.clear()
            manager._file_stats[missing] = DagFileStat(run_count=1)
        elif found_by == "listing":
            manager.handle_removed_files(known_files)
            manager._file_stats[missing] = DagFileStat(run_count=1)
        del manager._processors[busy]
        manager._file_stats[busy] = DagFileStat(run_count=2)

        assert manager.max_runs_reached() is finished

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime", new=mock_get_mtime)
    def test_add_new_file_to_parsing_queue(self):
        """Check that new file is added to parsing queue"""
        dag_files = _get_file_infos(["file_1-ss=2.0.py", "file_2-ss=3.0.py", "file_3-ss=4.0.py"])
        from random import Random

        Random("file_2.py").random()
        manager = DagFileProcessorManager(max_runs=1)

        manager.prepare_file_queue(known_files={"any": set(dag_files)})
        assert set(manager._file_queue) == set(dag_files)

        manager.prepare_file_queue(
            known_files={"any": set((*dag_files, *_get_file_infos(["file_4-ss=1.0.py"])))}
        )
        # manager._add_new_files_to_queue()
        ordered_files = _get_file_infos(
            [
                "file_3-ss=4.0.py",
                "file_2-ss=3.0.py",
                "file_1-ss=2.0.py",
                "file_4-ss=1.0.py",
            ]
        )
        assert manager._file_queue == OrderedDict.fromkeys(ordered_files)

    def test_add_new_files_to_queue_behavior(self):
        """
        Check that _add_new_files_to_queue:
        1. Adds new files to the front of the queue.
        2. Skips files that are currently being processed.
        3. Skips files that have already been processed (in _file_stats).
        4. Does not re-add files already in the queue.
        """
        manager = DagFileProcessorManager(max_runs=1)
        file_1 = DagFileInfo(bundle_name="testing", rel_path=Path("file_1.py"), bundle_path=TEST_DAGS_FOLDER)
        file_2 = DagFileInfo(bundle_name="testing", rel_path=Path("file_2.py"), bundle_path=TEST_DAGS_FOLDER)
        file_3 = DagFileInfo(bundle_name="testing", rel_path=Path("file_3.py"), bundle_path=TEST_DAGS_FOLDER)
        file_4 = DagFileInfo(bundle_name="testing", rel_path=Path("file_4.py"), bundle_path=TEST_DAGS_FOLDER)

        # Setup:
        # file_1 is already in the queue
        manager._file_queue = OrderedDict.fromkeys([file_1])

        # file_3 is currently being processed
        manager._processors[file_3] = MagicMock()

        # file_4 has already been processed
        manager._file_stats[file_4] = DagFileStat(num_dags=1)

        # known_files contains all four
        known_files = {"testing": {file_1, file_2, file_3, file_4}}

        manager._add_new_files_to_queue(known_files)

        # file_4 should be ignored (in file_stats)
        # file_3 should be ignored (processing)
        # file_2 should be at the front (new)
        # file_1 should remain (already in queue)
        assert list(manager._file_queue) == [file_2, file_1]

    def test_add_new_files_to_queue_keeps_requested_work_first(self):
        manager = DagFileProcessorManager(max_runs=1)
        callback, requested, queued, new, new_requested = _get_file_infos(
            ["callback.py", "requested.py", "queued.py", "new.py", "new_requested.py"]
        )
        manager._callback_to_execute[callback] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        # A claimed reparse whose file is not queued yet is also new to the queue.
        manager._priority_files.update({requested, new_requested})
        manager._file_queue = OrderedDict.fromkeys([callback, requested, queued])

        manager._add_new_files_to_queue({"testing": {callback, requested, queued, new, new_requested}})

        assert list(manager._file_queue) == [callback, requested, new_requested, new, queued]

    def test_add_new_files_to_queue_skips_versioned_files_already_represented(self):
        manager = DagFileProcessorManager(max_runs=1)
        queued_versioned_file = _get_versioned_file_info("file_1.py")
        processed_versioned_file = _get_versioned_file_info("file_3.py")
        parsed_versioned_file = _get_versioned_file_info("file_4.py")
        new_file = _get_file_infos(["file_2.py"])[0]

        manager._file_queue = OrderedDict.fromkeys([queued_versioned_file])
        manager._processors[processed_versioned_file] = MagicMock()
        manager._file_stats[parsed_versioned_file] = DagFileStat(num_dags=1)

        known_files = {
            "testing": {
                _get_file_infos(["file_1.py"])[0],
                new_file,
                _get_file_infos(["file_3.py"])[0],
                _get_file_infos(["file_4.py"])[0],
            }
        }

        manager._add_new_files_to_queue(known_files)

        assert list(manager._file_queue) == [new_file, queued_versioned_file]

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime", new=mock_get_mtime)
    def test_resort_file_queue_by_mtime(self):
        """
        Check that existing files in the queue are re-sorted by mtime when calling _resort_file_queue,
        if sort mode is modified_time.
        """
        # Prepare some files with mtimes
        files_with_mtime = [
            ("file_1.py", 100.0),
            ("file_2.py", 200.0),
        ]
        filenames = encode_mtime_in_filename(files_with_mtime)
        dag_files = _get_file_infos(filenames)
        # dag_files[0] -> file_1 (mtime 100)
        # dag_files[1] -> file_2 (mtime 200)

        manager = DagFileProcessorManager(max_runs=1)

        # Populate queue with unsorted files
        # Queue: [file_1 (100), file_2 (200)]
        manager._file_queue = OrderedDict.fromkeys([dag_files[0], dag_files[1]])

        manager._resort_file_queue()

        # Verify resort happened: [file_2 (200), file_1 (100)]
        assert list(manager._file_queue) == [dag_files[1], dag_files[0]]

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_resort_file_queue_does_nothing_when_alphabetical(self):
        """
        Check that _resort_file_queue does NOT change the order if sort mode is alphabetical.
        """
        file_a = DagFileInfo(bundle_name="testing", rel_path=Path("a.py"), bundle_path=TEST_DAGS_FOLDER)
        file_b = DagFileInfo(bundle_name="testing", rel_path=Path("b.py"), bundle_path=TEST_DAGS_FOLDER)

        manager = DagFileProcessorManager(max_runs=1)

        # Populate queue in non-alphabetical order
        manager._file_queue = OrderedDict.fromkeys([file_b, file_a])

        manager._resort_file_queue()

        # Order should remain unchanged
        assert list(manager._file_queue) == [file_b, file_a]

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime", new=mock_get_mtime)
    def test_resort_file_queue_keeps_callbacks_at_front(self):
        """
        Check that files with pending callbacks stay at the front of the queue
        regardless of their modification time, and preserve their relative order.
        """
        files_with_mtime = [
            ("callback_1.py", 50.0),  # has callback, oldest mtime
            ("callback_2.py", 300.0),  # has callback, newest mtime
            ("regular_1.py", 100.0),  # no callback
            ("regular_2.py", 200.0),  # no callback
        ]
        filenames = encode_mtime_in_filename(files_with_mtime)
        dag_files = _get_file_infos(filenames)
        # dag_files[0] -> callback_1 (mtime 50)
        # dag_files[1] -> callback_2 (mtime 300)
        # dag_files[2] -> regular_1 (mtime 100)
        # dag_files[3] -> regular_2 (mtime 200)

        manager = DagFileProcessorManager(max_runs=1)

        # Queue order: callback_1, callback_2, regular_1, regular_2
        manager._file_queue = OrderedDict.fromkeys([dag_files[0], dag_files[1], dag_files[2], dag_files[3]])

        # Both callback files have pending callbacks
        manager._callback_to_execute[dag_files[0]] = [MagicMock()]
        manager._callback_to_execute[dag_files[1]] = [MagicMock()]

        manager._resort_file_queue()

        # Callback files should stay at front in original order (callback_1, callback_2)
        # despite callback_1 having the oldest mtime and callback_2 having the newest
        # Regular files should be sorted by mtime (newest first): regular_2 (200), regular_1 (100)
        assert list(manager._file_queue) == [dag_files[0], dag_files[1], dag_files[3], dag_files[2]]

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime", new=mock_get_mtime)
    def test_resort_file_queue_keeps_requested_reparses_behind_callbacks(self):
        callback, requested, regular = _get_file_infos(
            encode_mtime_in_filename([("callback.py", 50.0), ("requested.py", 100.0), ("regular.py", 200.0)])
        )
        manager = DagFileProcessorManager(max_runs=1)
        manager._file_queue = OrderedDict.fromkeys([callback, requested, regular])
        manager._callback_to_execute[callback] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        manager._priority_files.add(requested)

        manager._resort_file_queue()

        assert list(manager._file_queue) == [callback, requested, regular]

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime")
    def test_recently_modified_file_is_parsed_with_mtime_mode(self, mock_getmtime):
        """
        Test recently updated files are processed even if min_file_process_interval is not reached
        """
        freezed_base_time = timezone.datetime(2020, 1, 5, 0, 0, 0)
        initial_file_1_mtime = (freezed_base_time - timedelta(minutes=5)).timestamp()
        dag_file = DagFileInfo(
            bundle_name="testing", rel_path=Path("file_1.py"), bundle_path=TEST_DAGS_FOLDER
        )
        known_files = {"does-not-matter": {dag_file}}
        mock_getmtime.side_effect = [initial_file_1_mtime]

        manager = DagFileProcessorManager(max_runs=3)

        # let's say the DAG was just parsed 10 seconds before the Freezed time
        last_finish_time = freezed_base_time - timedelta(seconds=10)
        manager._file_stats = {
            dag_file: DagFileStat(1, 0, last_finish_time, 1.0, 1, 1),
        }
        with time_machine.travel(freezed_base_time):
            assert manager._file_queue == OrderedDict()
            # File Path Queue will be empty as the "modified time" < "last finish time"
            manager.prepare_file_queue(known_files=known_files)
            assert manager._file_queue == OrderedDict()

        # Simulate the DAG modification by using modified_time which is greater
        # than the last_parse_time but still less than now - min_file_process_interval
        file_1_new_mtime = freezed_base_time - timedelta(seconds=5)
        file_1_new_mtime_ts = file_1_new_mtime.timestamp()
        with time_machine.travel(freezed_base_time):
            assert manager._file_queue == OrderedDict()
            # File Path Queue will be empty as the "modified time" < "last finish time"
            mock_getmtime.side_effect = [file_1_new_mtime_ts]
            manager.prepare_file_queue(known_files=known_files)
            # Check that file is added to the queue even though file was just recently passed
            assert manager._file_queue == OrderedDict.fromkeys([dag_file])
            assert last_finish_time < file_1_new_mtime
            assert (
                manager._file_process_interval
                > (freezed_base_time - manager._file_stats[dag_file].last_finish_time).total_seconds()
            )

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_prepare_file_queue_skips_file_when_versioned_processor_is_in_progress(self):
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("file_1.py")
        known_file = _get_file_infos(["file_1.py"])[0]

        manager._processors[versioned_file] = MagicMock()

        manager.prepare_file_queue(known_files={"testing": {known_file}})

        assert manager._file_queue == OrderedDict()

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_prepare_file_queue_ignores_versioned_stat_at_run_limit(self):
        """A callback's versioned stat doesn't stand for a parse, so it doesn't count towards the run limit."""
        manager = DagFileProcessorManager(max_runs=1)
        versioned_file = _get_versioned_file_info("file_1.py")
        known_file = _get_file_infos(["file_1.py"])[0]

        manager._file_stats[versioned_file] = DagFileStat(run_count=1)

        manager.prepare_file_queue(known_files={"testing": {known_file}})

        assert manager._file_queue == OrderedDict.fromkeys([known_file])

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_prepare_file_queue_ignores_recent_versioned_stat(self):
        """A callback's versioned stat doesn't stand for a parse, so a recent one doesn't hold the file back."""
        manager = DagFileProcessorManager(max_runs=3)
        versioned_file = _get_versioned_file_info("file_1.py")
        known_file = _get_file_infos(["file_1.py"])[0]

        manager._file_stats[versioned_file] = DagFileStat(
            last_finish_time=timezone.utcnow() - timedelta(seconds=10),
            run_count=1,
        )

        manager.prepare_file_queue(known_files={"testing": {known_file}})

        assert manager._file_queue == OrderedDict.fromkeys([known_file])

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch("airflow.utils.file.os.path.getmtime")
    def test_recently_modified_file_with_versioned_stat_does_not_create_duplicate_entries(
        self, mock_getmtime
    ):
        freezed_base_time = timezone.datetime(2020, 1, 5, 0, 0, 0)
        versioned_file = _get_versioned_file_info("file_1.py")
        known_file = _get_file_infos(["file_1.py"])[0]
        known_files = {"testing": {known_file}}
        last_finish_time = freezed_base_time - timedelta(seconds=10)

        manager = DagFileProcessorManager(max_runs=3)
        manager._file_stats = {
            versioned_file: DagFileStat(1, 0, last_finish_time, 1.0, 1, 1),
        }

        with time_machine.travel(freezed_base_time):
            mock_getmtime.side_effect = [(freezed_base_time - timedelta(seconds=5)).timestamp()]
            manager.prepare_file_queue(known_files=known_files)

        assert manager._file_queue == OrderedDict.fromkeys([known_file])
        assert known_file not in manager._file_stats
        assert versioned_file in manager._file_stats

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    @pytest.mark.parametrize(
        "callback_first",
        [
            pytest.param(False, id="scan-recorded-first"),
            pytest.param(True, id="callback-recorded-first"),
        ],
    )
    def test_callback_only_parse_does_not_requeue_recently_parsed_file(self, callback_first):
        """A callback-only parse records no ``last_finish_time``, which must not requeue the file."""
        freezed_base_time = timezone.datetime(2020, 1, 5, 0, 0, 0)
        known_file = _get_file_infos(["file_1.py"])[0]
        versioned_file = _get_versioned_file_info("file_1.py")
        scan_stat = DagFileStat(1, 0, freezed_base_time - timedelta(seconds=5), 1.0, 1, 1)

        manager = DagFileProcessorManager(max_runs=3)
        processor, _ = self.mock_processor(start_time=time.monotonic() - 1)
        processor.had_callbacks = True
        processor.parsing_result = None

        with time_machine.travel(freezed_base_time):
            if not callback_first:
                manager._file_stats[known_file] = scan_stat
            manager.handle_parsing_result(versioned_file, processor)
            assert manager._file_stats[versioned_file].last_finish_time is None
            if callback_first:
                manager._file_stats[known_file] = scan_stat
            manager.prepare_file_queue(known_files={"testing": {known_file}})

        assert manager._file_queue == OrderedDict()

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    @mock.patch.object(DagFileProcessorProcess, "kill", autospec=True)
    def test_timed_out_callback_does_not_delay_due_parse(self, mock_kill):
        """A callback processor that times out must not make a due file look recently parsed."""
        freezed_base_time = timezone.datetime(2020, 1, 5, 0, 0, 0)
        known_file = _get_file_infos(["file_1.py"])[0]
        versioned_file = _get_versioned_file_info("file_1.py")

        manager = DagFileProcessorManager(max_runs=3, processor_timeout=5)
        manager._file_stats[known_file] = DagFileStat(
            1, 0, freezed_base_time - timedelta(seconds=60), 1.0, 1, 1
        )
        processor, _ = self.mock_processor(start_time=time.monotonic() - manager.processor_timeout - 1)
        manager._processors = {versioned_file: processor}

        with time_machine.travel(freezed_base_time):
            manager._kill_timed_out_processors()
            mock_kill.assert_called_once_with(processor, signal.SIGKILL)
            assert manager._file_stats[versioned_file].last_finish_time is not None
            manager.prepare_file_queue(known_files={"testing": {known_file}})

        assert known_file in manager._file_queue

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "modified_time"})
    @mock.patch.object(DagFileProcessorProcess, "kill", autospec=True)
    @mock.patch("airflow.utils.file.os.path.getmtime")
    def test_timed_out_callback_does_not_hide_an_edit(self, mock_getmtime, mock_kill):
        """An edit after the last parse is picked up even if a callback processor times out later."""
        freezed_base_time = timezone.datetime(2020, 1, 5, 0, 0, 0)
        known_file = _get_file_infos(["file_1.py"])[0]
        versioned_file = _get_versioned_file_info("file_1.py")

        manager = DagFileProcessorManager(max_runs=3, processor_timeout=5)
        manager._file_stats[known_file] = DagFileStat(
            1, 0, freezed_base_time - timedelta(seconds=10), 1.0, 1, 1
        )
        processor, _ = self.mock_processor(start_time=time.monotonic() - manager.processor_timeout - 1)
        manager._processors = {versioned_file: processor}
        mock_getmtime.return_value = (freezed_base_time - timedelta(seconds=7)).timestamp()

        with time_machine.travel(freezed_base_time - timedelta(seconds=5)):
            manager._kill_timed_out_processors()
        mock_kill.assert_called_once_with(processor, signal.SIGKILL)
        assert manager._file_stats[versioned_file].last_finish_time is not None
        with time_machine.travel(freezed_base_time):
            manager.prepare_file_queue(known_files={"testing": {known_file}})

        assert known_file in manager._file_queue

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    @mock.patch.object(DagFileProcessorProcess, "kill", autospec=True)
    @mock.patch("airflow.dag_processing.manager.stats.gauge")
    def test_timed_out_callback_is_not_reported_as_an_import_error(self, mock_gauge, mock_kill):
        """The ``import_errors=1`` a timeout leaves on a callback's entry must not reach the gauge."""
        known_file = _get_file_infos(["file_1.py"])[0]
        versioned_file = _get_versioned_file_info("file_1.py")

        manager = DagFileProcessorManager(max_runs=3, processor_timeout=5)
        manager._file_stats[known_file] = DagFileStat(1, 2, timezone.datetime(2020, 1, 5), 1.0, 1, 1)
        processor, _ = self.mock_processor(start_time=time.monotonic() - manager.processor_timeout - 1)
        manager._processors = {versioned_file: processor}

        manager._kill_timed_out_processors()
        assert manager._file_stats[versioned_file].import_errors == 1
        manager._parsing_start_time = time.perf_counter()
        manager._refill_file_queue(known_files={"testing": {known_file}})

        mock_gauge.assert_any_call("dag_processing.import_errors", 2)

    def test_file_paths_in_queue_sorted_by_priority(self):
        from airflow.models.dagbag import DagPriorityParsingRequest

        parsing_request = DagPriorityParsingRequest(relative_fileloc="file_1.py", bundle_name="dags-folder")
        with create_session() as session:
            session.add(parsing_request)
            session.commit()

        file1 = DagFileInfo(
            bundle_name="dags-folder", rel_path=Path("file_1.py"), bundle_path=TEST_DAGS_FOLDER
        )
        file2 = DagFileInfo(
            bundle_name="dags-folder", rel_path=Path("file_2.py"), bundle_path=TEST_DAGS_FOLDER
        )

        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())
        manager._file_queue = OrderedDict.fromkeys([file2, file1])
        manager._queue_requested_files_for_parsing()
        assert manager._file_queue == OrderedDict.fromkeys([file1, file2])
        assert manager._force_refresh_bundles == {"dags-folder"}
        with create_session() as session2:
            parsing_request_after = session2.get(DagPriorityParsingRequest, parsing_request.id)
        assert parsing_request_after is None

    def test_parsing_requests_only_bundles_being_parsed(self, testing_dag_bundle):
        """Ensure the manager only handles parsing requests for bundles being parsed in this manager"""
        from airflow.models.dagbag import DagPriorityParsingRequest

        with create_session() as session:
            session.add(DagPriorityParsingRequest(relative_fileloc="file_1.py", bundle_name="dags-folder"))
            session.add(DagPriorityParsingRequest(relative_fileloc="file_x.py", bundle_name="testing"))
            session.commit()

        file1 = DagFileInfo(
            bundle_name="dags-folder", rel_path=Path("file_1.py"), bundle_path=TEST_DAGS_FOLDER
        )

        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())
        manager._queue_requested_files_for_parsing()
        assert manager._file_queue == OrderedDict.fromkeys([file1])
        with create_session() as session2:
            parsing_request_after = session2.scalars(select(DagPriorityParsingRequest)).all()
        assert len(parsing_request_after) == 1
        assert parsing_request_after[0].relative_fileloc == "file_x.py"

    def test_queue_requested_files_for_parsing_uses_public_claim_hook(self):
        file1 = DagFileInfo(
            bundle_name="dags-folder", rel_path=Path("file_1.py"), bundle_path=TEST_DAGS_FOLDER
        )
        file2 = DagFileInfo(
            bundle_name="dags-folder", rel_path=Path("file_2.py"), bundle_path=TEST_DAGS_FOLDER
        )

        class ApiBackedManager(DagFileProcessorManager):
            def claim_priority_files(self) -> list[DagFileInfo]:
                return [file1]

        manager = ApiBackedManager(max_runs=1)
        manager._file_queue = OrderedDict.fromkeys([file2])

        manager._queue_requested_files_for_parsing()

        assert manager._file_queue == OrderedDict.fromkeys([file1, file2])
        assert manager._force_refresh_bundles == {"dags-folder"}

    def test_request_bundle_refresh_marks_bundles_for_refresh(self):
        """`request_bundle_refresh` adds the bundles to the force-refresh set."""
        manager = DagFileProcessorManager(max_runs=1)
        assert manager._force_refresh_bundles == set()

        manager.request_bundle_refresh(["bundleone", "bundletwo"])
        manager.request_bundle_refresh(["bundleone"])  # idempotent

        assert manager._force_refresh_bundles == {"bundleone", "bundletwo"}

    def test_request_bundle_refresh_accepts_single_bundle_name(self):
        """`request_bundle_refresh` treats a string as one bundle name, not an iterable."""
        manager = DagFileProcessorManager(max_runs=1)

        manager.request_bundle_refresh("bundleone")

        assert manager._force_refresh_bundles == {"bundleone"}

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_scan_stale_dags(self, session):
        """
        Ensure that DAGs are marked inactive when the file is parsed but the
        DagModel.last_parsed_time is not updated.
        """
        manager = DagFileProcessorManager(
            max_runs=1,
            processor_timeout=10 * 60,
        )
        bundle = MagicMock()
        bundle.name = "testing"
        manager._dag_bundles = [bundle]

        test_dag_path = DagFileInfo(
            bundle_name="testing",
            rel_path=Path("test_example_bash_operator.py"),
            bundle_path=TEST_DAGS_FOLDER,
        )
        dagbag = DagBag(
            test_dag_path.absolute_path,
            bundle_path=test_dag_path.bundle_path,
        )

        # Add stale DAG to the DB
        dag = dagbag.get_dag("test_example_bash_operator")
        sync_dag_to_db(dag, session=session)

        # Add DAG to the file_parsing_stats
        stat = DagFileStat(
            num_dags=1,
            import_errors=0,
            last_finish_time=timezone.utcnow() + timedelta(hours=1),
            last_duration=1,
            run_count=1,
            last_num_of_db_queries=1,
        )
        manager._file_stats[test_dag_path] = stat

        active_dag_count = session.scalar(
            select(func.count(DagModel.dag_id)).where(
                ~DagModel.is_stale,
                DagModel.relative_fileloc == str(test_dag_path.rel_path),
                DagModel.bundle_name == test_dag_path.bundle_name,
            )
        )
        assert active_dag_count == 1

        manager._scan_stale_dags()

        active_dag_count = session.scalar(
            select(func.count(DagModel.dag_id)).where(
                ~DagModel.is_stale,
                DagModel.relative_fileloc == str(test_dag_path.rel_path),
                DagModel.bundle_name == test_dag_path.bundle_name,
            )
        )
        assert active_dag_count == 0

        serialized_dag_count = session.scalar(
            select(func.count(SerializedDagModel.dag_id)).where(SerializedDagModel.dag_id == dag.dag_id)
        )
        # Deactivating the DagModel should not delete the SerializedDagModel
        # SerializedDagModel gives history about Dags
        assert serialized_dag_count == 1

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_scan_stale_dags_deactivates_zip_packaged_dags(self, session, test_zip_path):
        """
        Ensure that zip-packaged DAGs are marked inactive when the file is parsed but the
        DagModel.last_parsed_time is not updated, testing fallback to the parent path when
        comparing DAG.relative_fileloc to last_parsed entries.
        """
        manager = DagFileProcessorManager(
            max_runs=1,
            processor_timeout=10 * 60,
        )
        bundle = MagicMock()
        bundle.name = "testing"
        manager._dag_bundles = [bundle]

        test_dag_path = DagFileInfo(
            rel_path=Path("test_zip.zip"),
            bundle_path=Path(test_zip_path).parent,
            bundle_name="testing",
        )
        dagbag = DagBag(
            test_dag_path.absolute_path,
            bundle_path=test_dag_path.bundle_path,
        )

        # Add stale DAG to the DB
        dag = dagbag.get_dag("test_zip_dag")
        sync_dag_to_db(dag, session=session)

        # Add DAG to the file_parsing_stats
        stat = DagFileStat(
            num_dags=1,
            import_errors=0,
            last_finish_time=timezone.utcnow() + timedelta(hours=1),
            last_duration=1,
            run_count=1,
            last_num_of_db_queries=1,
        )
        manager._file_stats[test_dag_path] = stat

        active_dag_count = session.scalar(
            select(func.count(DagModel.dag_id)).where(
                DagModel.dag_id == "test_zip_dag",
                ~DagModel.is_stale,
                DagModel.relative_fileloc == str(test_dag_path.rel_path / "test_zip.py"),
            )
        )
        assert active_dag_count == 1

        manager._scan_stale_dags()

        active_dag_count = session.scalar(
            select(func.count(DagModel.dag_id)).where(
                DagModel.dag_id == "test_zip_dag",
                ~DagModel.is_stale,
                DagModel.relative_fileloc == str(test_dag_path.rel_path / "test_zip.py"),
            )
        )
        assert active_dag_count == 0

        serialized_dag_count = session.scalar(
            select(func.count(SerializedDagModel.dag_id)).where(SerializedDagModel.dag_id == dag.dag_id)
        )
        # Deactivating the DagModel should not delete the SerializedDagModel
        # SerializedDagModel gives history about Dags
        assert serialized_dag_count == 1

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_deactivate_stale_dags_leaves_inactive_bundles_to_scheduler(self, session):
        """Only scheduler maintenance deactivates Dags whose bundle is no longer active."""
        session.add(DagBundleModel(name="gone-bundle"))
        session.flush()
        session.execute(
            DagBundleModel.__table__.update().where(DagBundleModel.name == "gone-bundle").values(active=False)
        )
        session.add(
            DagModel(
                dag_id="dag_in_inactive_bundle",
                bundle_name="gone-bundle",
                relative_fileloc="some_file.py",
                last_parsed_time=timezone.utcnow(),
                is_stale=False,
            )
        )
        session.add(
            DagModel(
                dag_id="dag_in_active_bundle",
                bundle_name="testing",
                relative_fileloc="other_file.py",
                last_parsed_time=timezone.utcnow(),
                is_stale=False,
            )
        )
        session.flush()

        manager = DagFileProcessorManager(max_runs=1, processor_timeout=10 * 60)
        manager.deactivate_stale_dags(last_parsed={})

        is_stale_by_dag = dict(
            session.execute(
                select(DagModel.dag_id, DagModel.is_stale).where(
                    DagModel.dag_id.in_(["dag_in_inactive_bundle", "dag_in_active_bundle"])
                )
            ).all()
        )
        assert is_stale_by_dag == {"dag_in_inactive_bundle": False, "dag_in_active_bundle": False}

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_deactivate_stale_dags_matches_dags_nested_in_a_container(self, session):
        session.add(
            DagModel(
                dag_id="nested_dag",
                bundle_name="testing",
                relative_fileloc="dags.zip/sub/nested_dag.py",
                last_parsed_time=timezone.utcnow(),
                is_stale=False,
            )
        )
        session.flush()

        manager = DagFileProcessorManager(max_runs=1, processor_timeout=10 * 60)
        manager.deactivate_stale_dags(
            last_parsed={
                DagFileInfo(rel_path=Path("dags.zip"), bundle_name="testing"): timezone.utcnow()
                + timedelta(hours=1)
            }
        )

        assert session.scalar(select(DagModel.is_stale).where(DagModel.dag_id == "nested_dag"))

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_deactivate_stale_dags_tolerates_null_relative_fileloc(self, session):
        """An active Dag with ``relative_fileloc=None`` must not crash the stale scan.

        Upgrade leftover: the 0082 migration writes ``bundle_name`` without
        ``relative_fileloc``, and the startup repair leaves a row untouched when its
        ``fileloc`` is not under any configured bundle's path. The scanner must skip the
        file-based check for such rows rather than calling ``Path(None)``.
        """
        session.add(
            DagModel(
                dag_id="dag_null_relfileloc",
                bundle_name="testing",
                fileloc="/not/under/any/bundle.py",
                relative_fileloc=None,
                last_parsed_time=timezone.utcnow(),
                is_stale=False,
            )
        )
        session.flush()

        manager = DagFileProcessorManager(max_runs=1, processor_timeout=10 * 60)
        manager.deactivate_stale_dags(last_parsed={})

        is_stale = session.scalar(select(DagModel.is_stale).where(DagModel.dag_id == "dag_null_relfileloc"))
        assert is_stale is False

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_deactivate_stale_dags_logs_stuck_legacy_row_count(self, session):
        """Skipped NULL-``relative_fileloc`` rows are counted and surfaced via a single INFO log.

        Operators need visibility into how many legacy migration rows the
        startup repair could not route, because every such row keeps raising
        ``Requested bundle is not configured.`` at trigger time until the
        operator restores a matching bundle. The log line is the only
        operator-facing signal, so this test asserts it is emitted with the
        expected count. (Allowed exception to the "don't assert on log
        output" convention: the log line *is* the behaviour under test.)
        """
        for dag_id in ("legacy_a", "legacy_b", "legacy_c"):
            session.add(
                DagModel(
                    dag_id=dag_id,
                    bundle_name="testing",
                    fileloc=f"/not/under/any/{dag_id}.py",
                    relative_fileloc=None,
                    last_parsed_time=timezone.utcnow(),
                    is_stale=False,
                )
            )
        session.flush()

        manager = DagFileProcessorManager(max_runs=1, processor_timeout=10 * 60)
        with mock.patch.object(manager.log, "info") as mock_info:
            manager.deactivate_stale_dags(last_parsed={})

        legacy_log_calls = [
            call for call in mock_info.call_args_list if "legacy Dag" in (call.args[0] if call.args else "")
        ]
        assert len(legacy_log_calls) == 1
        assert legacy_log_calls[0].args[1] == 3

    @mock.patch("airflow.dag_processing.manager.is_lock_not_available_error")
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_deactivate_stale_dags_handles_lock_timeout(self, mock_is_lock_not_available, session, caplog):
        """Dags deactivation should gracefully handle database lock timeouts."""
        from sqlalchemy.exc import OperationalError

        session.add(DagBundleModel(name="dag-bundle"))
        session.flush()
        session.add(
            DagModel(
                dag_id="stale_dag",
                bundle_name="dag-bundle",
                relative_fileloc="some_file.py",
                last_parsed_time=timezone.utcnow(),
                is_stale=False,
            )
        )
        session.flush()

        manager = DagFileProcessorManager(max_runs=1, processor_timeout=10 * 60)

        # Mock session.execute to raise OperationalError only when updating DagModel
        original_execute = session.execute

        def mock_execute(*args, **kwargs):
            if hasattr(args[0], "table") and getattr(args[0].table, "name", "") == "dag":
                raise OperationalError("Lock wait timeout exceeded", params={}, orig=Exception())
            return original_execute(*args, **kwargs)

        mock_is_lock_not_available.return_value = True

        with mock.patch.object(session, "execute", side_effect=mock_execute):
            manager.deactivate_stale_dags(
                last_parsed={
                    DagFileInfo(rel_path=Path("some_file.py"), bundle_name="dag-bundle"): timezone.utcnow()
                    + timedelta(hours=1)
                }
            )

        assert {
            "event": (
                "Lock not available when deactivating stale DAGs. "
                "Skipping this iteration to prevent processor hang."
            ),
            "log_level": "warning",
        } in caplog

    @mock.patch("airflow.dag_processing.manager.is_lock_not_available_error")
    @mock.patch("airflow.models.dag.DagModel.deactivate_deleted_dags")
    def test_deactivate_deleted_dags_handles_lock_timeout(
        self, mock_deactivate_deleted_dags, mock_is_lock_not_available, caplog
    ):
        """Dags deactivation of deleted dags should gracefully handle database lock timeouts."""
        mock_deactivate_deleted_dags.side_effect = OperationalError(
            "Lock wait timeout exceeded", params={}, orig=Exception()
        )
        mock_is_lock_not_available.return_value = True

        manager = DagFileProcessorManager(max_runs=1)
        manager.deactivate_deleted_dags(bundle_name="testing_bundle", present=set())

        assert "Lock not available when deactivating deleted DAGs for bundle testing_bundle" in caplog.text

    @mock.patch("airflow.dag_processing.bundles.manager.BundleUsageTrackingManager")
    def test_cleanup_stale_bundle_versions_interval(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        manager.stale_bundle_cleanup_interval = 10

        manager._last_stale_bundle_cleanup_time = time.monotonic() - 20
        manager._cleanup_stale_bundle_versions()
        mock_bundle_manager.return_value.remove_stale_bundle_versions.assert_called_once()

        mock_bundle_manager.return_value.remove_stale_bundle_versions.reset_mock()
        manager._last_stale_bundle_cleanup_time = time.monotonic()
        manager._cleanup_stale_bundle_versions()
        mock_bundle_manager.return_value.remove_stale_bundle_versions.assert_not_called()

    @mock.patch("airflow.dag_processing.bundles.manager.BundleUsageTrackingManager")
    def test_cleanup_stale_bundle_versions(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        manager.cleanup_stale_bundle_versions()
        mock_bundle_manager.return_value.remove_stale_bundle_versions.assert_called_once_with()

    def test_create_process_stdout_target_binds_dag_file_context(self, tmp_path):
        with conf_vars({("logging", "dag_processor_log_target"): "stdout"}):
            manager = DagFileProcessorManager(max_runs=1, processor_timeout=60, base_log_dir=str(tmp_path))
            dag_file = DagFileInfo(
                bundle_name="testing", rel_path=Path("my_dag.py"), bundle_path=Path("/tmp")
            )
            with mock.patch.object(DagFileProcessorProcess, "start", autospec=True) as mock_start:
                manager._create_process(dag_file, source=DagParseSource(), team_name=None)

        kwargs = mock_start.call_args.kwargs
        # The process logger already writes to stdout, so nothing should copy its output there again.
        assert not kwargs.get("subprocess_logs_to_stdout")
        with structlog.testing.capture_logs() as cap:
            kwargs["logger"].info("parsing")
        assert cap[0]["dag_file"] == "my_dag.py"
        assert cap[0]["bundle_name"] == "testing"

    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_create_process_parses_a_coordinator_file_with_its_runtime(self, mock_get_logger, tmp_path):
        mock_get_logger.return_value = (MagicMock(), MagicMock())
        dag_file = DagFileInfo(bundle_name="testing", rel_path=Path("dags.native"), bundle_path=tmp_path)

        with (
            fake_coordinator(),
            mock.patch.object(LangSDKDagFileProcessorProcess, "start", autospec=True) as mock_start,
        ):
            manager = DagFileProcessorManager(max_runs=1)
            source = DagParseSource(bundle_version="v1", refresh_generation=2)
            manager._create_process(dag_file, source=source, team_name=None)

        kwargs = mock_start.call_args.kwargs
        assert (kwargs["path"], kwargs["dag_file_rel_path"]) == (tmp_path / "dags.native", "dags.native")
        assert kwargs["client"] is manager.client
        assert kwargs["parse_source"] is source

    @pytest.mark.parametrize("rel_path", ["my_dag.py", "dags.fake"])
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_create_process_keeps_the_python_parse_for_other_files(self, mock_get_logger, rel_path, tmp_path):
        mock_get_logger.return_value = (MagicMock(), MagicMock())
        dag_file = DagFileInfo(bundle_name="testing", rel_path=Path(rel_path), bundle_path=tmp_path)

        with (
            fake_coordinator(),
            mock.patch.object(DagFileProcessorProcess, "start", autospec=True) as mock_start,
            mock.patch.object(LangSDKDagFileProcessorProcess, "start", autospec=True) as mock_lang_sdk_start,
        ):
            manager = DagFileProcessorManager(max_runs=1)
            source = DagParseSource(bundle_version="v1", refresh_generation=2)
            manager._create_process(dag_file, source=source, team_name=None)

        mock_start.assert_called_once()
        assert mock_start.call_args.kwargs["parse_source"] is source
        mock_lang_sdk_start.assert_not_called()

    @mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
    def test_start_new_processes_captures_callback_source_before_removing_its_requests(
        self, get_logger, start, tmp_path
    ):
        get_logger.return_value = (mock.sentinel.logger, mock.sentinel.logger_filehandle)
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(
            bundle_name="testing", rel_path=Path("dag.py"), bundle_path=tmp_path, bundle_version="v1"
        )
        callback = mock.create_autospec(DagCallbackRequest, instance=True)
        manager._callback_to_execute[file] = [callback]
        manager._bundle_parse_sources[file.bundle_name] = DagParseSource(bundle_version="v2")
        manager._file_queue[file] = None

        manager._start_new_processes()

        assert start.call_args.kwargs["parse_source"] == DagParseSource.for_callback("v1")
        assert start.call_args.kwargs["callbacks"] == [callback]
        assert not manager._callback_to_execute

    @pytest.mark.parametrize(
        ("request_", "expected"),
        [
            pytest.param(
                DagCallbackRequest(
                    filepath="dags.native",
                    dag_id="native_dag",
                    run_id="run",
                    bundle_name="testing",
                    bundle_version="v1",
                ),
                "Dropping DagCallbackRequest for dags.native (dag_id=native_dag run_id=run): "
                "Lang-SDK runtimes do not run callbacks",
                id="dag",
            ),
            pytest.param(
                TaskCallbackRequest(
                    filepath="dags.native",
                    ti=TIDataModel(
                        id=uuid7(),
                        dag_id="native_dag",
                        task_id="extract",
                        run_id="run",
                        try_number=1,
                        dag_version_id=uuid7(),
                    ),
                    bundle_name="testing",
                    bundle_version="v1",
                ),
                "Dropping TaskCallbackRequest for dags.native (dag_id=native_dag run_id=run "
                "task_id=extract): Lang-SDK runtimes do not run callbacks",
                id="task",
            ),
        ],
    )
    @mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
    def test_a_callback_for_a_coordinator_file_is_dropped(
        self, mock_prepare_callback_bundle, request_, expected, caplog
    ):
        with (
            fake_coordinator(),
            caplog.at_level(logging.WARNING, logger="airflow.dag_processing.manager"),
        ):
            manager = DagFileProcessorManager(max_runs=1)
            manager._add_callbacks_to_queue([request_])

        mock_prepare_callback_bundle.assert_not_called()
        assert not manager._callback_to_execute
        assert not manager._file_queue
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING] == [expected]

    @mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True, return_value=None)
    def test_a_queued_callback_is_logged_by_its_identifiers(self, mock_prepare_callback_bundle, caplog):
        request = DagCallbackRequest(
            filepath="dag.py", dag_id="dag", run_id="run", bundle_name="testing", bundle_version=None
        )
        with caplog.at_level(logging.DEBUG, logger="airflow.dag_processing.manager"):
            DagFileProcessorManager(max_runs=1)._add_callbacks_to_queue([request])

        assert [r.getMessage() for r in caplog.records if r.getMessage().startswith("Queuing")] == [
            "Queuing DagCallbackRequest for dag.py (dag_id=dag run_id=run)"
        ]

    @mock.patch.object(FakeCoordinator, "parse_dag", autospec=True)
    @mock.patch.object(
        DagFileProcessorManager,
        "_find_files_in_bundle",
        autospec=True,
        side_effect=_found_files("good.native"),
    )
    def test_coordinator_files_are_persisted(
        self, mock_find_files, mock_parse_dag, tmp_path, configure_testing_dag_bundle
    ):
        def reply(request, comms):
            with SdkDAG("native_dag", schedule=None) as dag:
                BaseOperator(task_id="extract")
            data = DagSerialization.to_dict(dag)
            data["dag"].update(fileloc=request.file, relative_fileloc="good.native")
            return DagFileParsingResult(
                fileloc=request.file, serialized_dags=[LazyDeserializedDAG(data=data)]
            )

        mock_parse_dag.side_effect = play_runtime(reply)
        write_native_file(tmp_path / "good.native")

        with fake_coordinator(), configure_testing_dag_bundle(tmp_path):
            DagFileProcessorManager(max_runs=1, processor_timeout=60).run()

        with create_session() as session:
            serialized_dag = session.scalar(
                select(SerializedDagModel).where(SerializedDagModel.dag_id == "native_dag")
            )
            dag_code = session.scalar(select(DagCode).where(DagCode.dag_id == "native_dag"))

        assert serialized_dag.data["dag"]["tasks"][0]["__var"]["task_id"] == "extract"
        assert dag_code.source_code == (tmp_path / "good.native").read_text()

    @mock.patch.object(FakeCoordinator, "parse_dag", autospec=True)
    @mock.patch.object(
        DagFileProcessorManager,
        "_find_files_in_bundle",
        autospec=True,
        side_effect=_found_files("garbage.native", "python_dag.py"),
    )
    def test_an_invalid_frame_does_not_stop_other_files_parsing(
        self, mock_find_files, mock_parse_dag, tmp_path, configure_testing_dag_bundle
    ):
        def reply(request, comms):
            comms.socket.sendall(bytes.fromhex("00000003c1c1c1"))
            time.sleep(60)

        mock_parse_dag.side_effect = play_runtime(reply)
        write_native_file(tmp_path / "garbage.native")
        (tmp_path / "python_dag.py").write_text(
            "from airflow.sdk import DAG\nfrom airflow.sdk.bases.operator import BaseOperator\n\n"
            'with DAG("python_dag", schedule=None):\n    BaseOperator(task_id="task")\n'
        )

        with fake_coordinator(), configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1, processor_timeout=60)
            manager.run()

        with create_session() as session:
            dag_ids = session.scalars(select(SerializedDagModel.dag_id)).all()
            import_errors = session.scalars(select(ParseImportError)).all()

        assert dag_ids == ["python_dag"]
        [import_error] = import_errors
        assert import_error.filename == "garbage.native"
        assert import_error.stacktrace.startswith("The Lang-SDK runtime sent an invalid frame: ")
        assert manager.selector.get_map() == {}

    @mock.patch("airflow.settings.get_dagbag_import_timeout", autospec=True, return_value=1)
    @mock.patch.object(FakeCoordinator, "parse_dag", autospec=True)
    @mock.patch.object(
        DagFileProcessorManager,
        "_find_files_in_bundle",
        autospec=True,
        side_effect=_found_files("slow.native"),
    )
    def test_a_coordinator_file_past_the_import_timeout_is_an_import_error(
        self, mock_find_files, mock_parse_dag, mock_timeout, tmp_path, configure_testing_dag_bundle
    ):
        mock_parse_dag.side_effect = play_runtime(lambda request, comms: time.sleep(60))
        slow = write_native_file(tmp_path / "slow.native")

        with fake_coordinator(), configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1, processor_timeout=60)
            manager.run()

        with create_session() as session:
            [import_error] = session.scalars(select(ParseImportError)).all()

        assert import_error.filename == "slow.native"
        assert import_error.stacktrace == (
            f"The Lang-SDK runtime did not parse {slow} within 1.0s, "
            "the limit set by [core] dagbag_import_timeout or the get_dagbag_import_timeout policy"
        )
        assert manager.selector.get_map() == {}

    @mock.patch("airflow.settings.get_dagbag_import_timeout", autospec=True)
    @mock.patch.object(
        DagFileProcessorManager,
        "_find_files_in_bundle",
        autospec=True,
        side_effect=_found_files("broken.native", "python_dag.py"),
    )
    def test_a_failing_import_timeout_policy_fails_only_its_file(
        self, mock_find_files, mock_timeout, tmp_path, configure_testing_dag_bundle
    ):
        def get_dagbag_import_timeout(dag_file_path):
            if dag_file_path.endswith(".native"):
                raise RuntimeError("policy bug")
            return 30

        mock_timeout.side_effect = get_dagbag_import_timeout
        write_native_file(tmp_path / "broken.native")
        (tmp_path / "python_dag.py").write_text(
            "from airflow.sdk import DAG\nfrom airflow.sdk.bases.operator import BaseOperator\n\n"
            'with DAG("python_dag", schedule=None):\n    BaseOperator(task_id="task")\n'
        )

        with fake_coordinator(), configure_testing_dag_bundle(tmp_path):
            DagFileProcessorManager(max_runs=1, processor_timeout=60).run()

        with create_session() as session:
            dag_ids = session.scalars(select(SerializedDagModel.dag_id)).all()
            [import_error] = session.scalars(select(ParseImportError)).all()

        assert dag_ids == ["python_dag"]
        assert (import_error.filename, import_error.stacktrace) == (
            "broken.native",
            "Cannot start the Lang-SDK runtime: RuntimeError: policy bug",
        )

    @pytest.mark.parametrize(
        ("log_target", "expected_log_files"),
        [
            ("file", 1),
            ("stdout", 0),
        ],
    )
    def test_create_process_writes_parse_log_file_only_for_file_target(
        self, tmp_path, log_target, expected_log_files
    ):
        with conf_vars({("logging", "dag_processor_log_target"): log_target}):
            manager = DagFileProcessorManager(max_runs=1, processor_timeout=60, base_log_dir=str(tmp_path))
            dag_file = DagFileInfo(
                bundle_name="testing", rel_path=Path("my_dag.py"), bundle_path=Path("/tmp")
            )
            with mock.patch.object(DagFileProcessorProcess, "start", autospec=True) as mock_start:
                manager._create_process(dag_file, source=DagParseSource(), team_name=None)

        if (filehandle := mock_start.call_args.kwargs["logger_filehandle"]) is not None:
            filehandle.close()
        assert len(list(tmp_path.rglob("*.log"))) == expected_log_files

    @pytest.mark.execution_timeout(60)
    def test_create_process_stdout_target_logs_once_to_stdout(self, tmp_path, capsys):
        (tmp_path / "my_dag.py").write_text(
            textwrap.dedent(
                """
                import logging

                from airflow.sdk import DAG

                logging.getLogger(__name__).warning("parse-marker")

                DAG(dag_id="my_dag", schedule=None)
                """
            )
        )
        with (
            conf_vars({("logging", "dag_processor_log_target"): "stdout"}),
            selectors.DefaultSelector() as selector,
        ):
            manager = DagFileProcessorManager(max_runs=1, processor_timeout=60, base_log_dir=str(tmp_path))
            manager.selector = selector
            dag_file = DagFileInfo(bundle_name="testing", rel_path=Path("my_dag.py"), bundle_path=tmp_path)
            proc = manager._create_process(dag_file, source=DagParseSource(), team_name=None)
            while not proc.is_ready:
                proc._service_subprocess(0.1)

        # The process logger is stdout itself, so a second copy would print every line twice.
        lines = [line for line in capsys.readouterr().out.splitlines() if "parse-marker" in line]
        assert len(lines) == 1
        assert "dag_file=my_dag.py" in lines[0]
        assert "bundle_name=testing" in lines[0]

    @pytest.mark.execution_timeout(60)
    def test_create_process_stdout_target_keeps_prints_with_processor_level_warning(self, tmp_path, caplog):
        (tmp_path / "my_dag.py").write_text(
            textwrap.dedent(
                """
                from airflow.sdk import DAG

                print("print-marker")

                DAG(dag_id="my_dag", schedule=None)
                """
            )
        )
        with (
            conf_vars({("logging", "dag_processor_log_target"): "stdout"}),
            # The same as ``[logging] namespace_levels = processor=WARNING``.
            caplog.at_level(logging.WARNING, logger="processor"),
            selectors.DefaultSelector() as selector,
        ):
            manager = DagFileProcessorManager(max_runs=1, processor_timeout=60, base_log_dir=str(tmp_path))
            manager.selector = selector
            dag_file = DagFileInfo(bundle_name="testing", rel_path=Path("my_dag.py"), bundle_path=tmp_path)
            proc = manager._create_process(dag_file, source=DagParseSource(), team_name=None)
            while not proc.is_ready:
                proc._service_subprocess(0.1)

        assert {"event": "print-marker", "logger": "dag_processor.stdout", "log_level": "info"} in caplog

    def test_terminate_orphan_processes_kills_then_closes_processor(self):
        manager = DagFileProcessorManager(max_runs=1)
        processor, _ = self.mock_processor()
        file_info = DagFileInfo(
            bundle_name="testing", rel_path=Path("removed.py"), bundle_path=TEST_DAGS_FOLDER
        )
        manager._processors = {file_info: processor}

        call_order: list[str] = []
        processor.close = mock.Mock(side_effect=lambda: call_order.append("close"))

        with mock.patch.object(
            type(processor), "kill", side_effect=lambda *_args, **_kwargs: call_order.append("kill")
        ):
            manager.terminate_orphan_processes(present=set())

        assert call_order == ["kill", "close"]

    def test_terminate_orphan_processes_does_not_dispatch_request_frames_after_kill(self):
        manager = DagFileProcessorManager(max_runs=1)
        processor, _ = self.mock_processor()
        request_sock, request_peer = socketpair()
        real_selector = selectors.DefaultSelector()
        try:
            processor.selector = real_selector
            processor._open_sockets[request_sock] = "requests"

            file_info = DagFileInfo(
                bundle_name="testing", rel_path=Path("removed.py"), bundle_path=TEST_DAGS_FOLDER
            )
            manager._processors = {file_info: processor}

            request_handler = mock.Mock(return_value=False)

            def on_close(sock):
                real_selector.unregister(sock)

            real_selector.register(request_sock, selectors.EVENT_READ, (request_handler, on_close))

            with mock.patch.object(type(processor), "kill"):
                manager.terminate_orphan_processes(present=set())

            request_handler.assert_not_called()
            with pytest.raises((KeyError, ValueError)):
                real_selector.get_key(request_sock)
        finally:
            real_selector.close()
            request_peer.close()

    def test_kill_timed_out_processors_kills_then_closes_processor(self):
        manager = DagFileProcessorManager(max_runs=1, processor_timeout=5)
        start_time = time.monotonic() - manager.processor_timeout - 1
        processor, _ = self.mock_processor(start_time=start_time)
        file_info = DagFileInfo(bundle_name="testing", rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER)
        manager._processors = {file_info: processor}

        call_order: list[str] = []
        processor.close = mock.Mock(side_effect=lambda: call_order.append("close"))

        with mock.patch.object(
            type(processor), "kill", side_effect=lambda *_args, **_kwargs: call_order.append("kill")
        ):
            manager._kill_timed_out_processors()

        assert call_order == ["kill", "close"]

    def test_kill_timed_out_processors_tags_same_file_in_different_bundles(self):
        manager = DagFileProcessorManager(max_runs=1, processor_timeout=5)
        # Set start_time to ensure timeout occurs: start_time = current_time - (timeout + 1) = always (timeout + 1) seconds
        start_time = time.monotonic() - manager.processor_timeout - 1
        processor_a, _ = self.mock_processor(start_time=start_time)
        processor_b, _ = self.mock_processor(start_time=start_time)
        rel_path = Path("folder/abc txt.py")
        manager._processors = {
            DagFileInfo(bundle_name="bundle_a", rel_path=rel_path, bundle_path=TEST_DAGS_FOLDER): processor_a,
            DagFileInfo(bundle_name="bundle b", rel_path=rel_path, bundle_path=TEST_DAGS_FOLDER): processor_b,
        }
        with (
            mock.patch.object(type(processor_a), "kill") as mock_kill,
            mock.patch("airflow.dag_processing.manager.stats.decr") as stats_decr_mock,
            mock.patch("airflow.dag_processing.manager.stats.incr") as stats_incr_mock,
        ):
            manager._kill_timed_out_processors()
        assert mock_kill.call_args_list == [mock.call(signal.SIGKILL)] * 2
        assert stats_decr_mock.call_count == 2
        stats_decr_mock.assert_has_calls(
            [
                mock.call(
                    "dag_processing.processes",
                    tags={"file_path": "folder_abc_txt.py", "bundle_name": "bundle_a", "action": "timeout"},
                ),
                mock.call(
                    "dag_processing.processes",
                    tags={"file_path": "folder_abc_txt.py", "bundle_name": "bundle_b", "action": "timeout"},
                ),
            ],
            any_order=True,
        )
        assert stats_incr_mock.call_count == 2
        stats_incr_mock.assert_has_calls(
            [
                mock.call(
                    "dag_processing.processor_timeouts",
                    tags={"file_path": "folder_abc_txt.py", "bundle_name": "bundle_a"},
                ),
                mock.call(
                    "dag_processing.processor_timeouts",
                    tags={"file_path": "folder_abc_txt.py", "bundle_name": "bundle_b"},
                ),
            ],
            any_order=True,
        )
        assert not manager._processors
        processor_a.logger_filehandle.close.assert_called_once_with()
        processor_b.logger_filehandle.close.assert_called_once_with()

    def test_kill_timed_out_processors_tolerates_stale_file_handle_on_close(self):
        """A stale NFS file handle on close (e.g. OpenShift) must not crash the manager."""
        manager = DagFileProcessorManager(max_runs=1, processor_timeout=5)
        start_time = time.monotonic() - manager.processor_timeout - 1
        processor, _ = self.mock_processor(start_time=start_time)
        processor.logger_filehandle.close.side_effect = OSError(116, "Stale file handle")
        manager._processors = {
            DagFileInfo(
                bundle_name="testing", rel_path=Path("abc.py"), bundle_path=TEST_DAGS_FOLDER
            ): processor
        }
        with (
            mock.patch.object(type(processor), "kill"),
            mock.patch("airflow.dag_processing.manager.stats.decr"),
            mock.patch("airflow.dag_processing.manager.stats.incr"),
        ):
            manager._kill_timed_out_processors()

        assert len(manager._processors) == 0

    def test_kill_timed_out_processors_no_kill(self):
        manager = DagFileProcessorManager(
            max_runs=1,
            processor_timeout=5,
        )

        processor, _ = self.mock_processor()
        processor._process.create_time.return_value = timezone.make_aware(datetime.max).timestamp()
        manager._processors = {
            DagFileInfo(
                bundle_name="testing", rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER
            ): processor
        }
        with mock.patch.object(type(processor), "kill") as mock_kill:
            manager._kill_timed_out_processors()
        mock_kill.assert_not_called()

    def test_terminate_normalizes_file_path_stats_tag(self):
        manager = DagFileProcessorManager(max_runs=1)
        dag_file = DagFileInfo(
            bundle_name="testing", rel_path=Path("folder/abc txt.py"), bundle_path=TEST_DAGS_FOLDER
        )
        processor = MagicMock()
        manager._processors[dag_file] = processor

        with mock.patch("airflow.dag_processing.manager.stats.decr") as stats_decr_mock:
            manager.terminate()

        stats_decr_mock.assert_called_once_with(
            "dag_processing.processes",
            tags={"file_path": "folder_abc_txt.py", "bundle_name": "testing", "action": "terminate"},
        )
        processor.kill.assert_called_once_with(signal.SIGTERM, escalation_delay=5.0)

    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_persistence_uses_the_source_captured_at_dispatch(self, create, persist, session):
        manager = DagFileProcessorManager(max_runs=1)
        source = DagParseSource(bundle_version="v1", version_data={"files": {"dag.py": "original"}})
        manager._bundle_parse_sources["testing"] = source
        file = DagFileInfo(bundle_name="testing", rel_path=Path("dag.py"), bundle_path=TEST_DAGS_FOLDER)
        manager._file_queue[file] = None
        processor, _ = self.mock_processor()
        processor.had_callbacks = False
        processor.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        self._configure_mock_processes(create, processor)

        manager._start_new_processes()
        dispatched = next(iter(manager._processors))
        assert processor.parse_source is source
        manager._bundle_parse_sources["testing"] = DagParseSource(
            bundle_version="v2", version_data={"files": {"dag.py": "changed"}}
        )
        manager._bundle_versions["testing"] = "v2"
        manager.handle_parsing_result(dispatched, processor, session=session)

        assert dispatched == file
        persist.assert_called_once_with(
            manager,
            bundle_name="testing",
            bundle_version="v1",
            version_data={"files": {"dag.py": "original"}},
            parsing_result=processor.parsing_result,
            run_duration=mock.ANY,
            relative_fileloc="dag.py",
            session=session,
        )

    @pytest.mark.parametrize("current_version", [None, "v1", "v2"])
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_forced_refresh_waits_for_in_flight_imports(self, create, persist, current_version):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(
            supports_versioning=current_version is not None, current_version=current_version
        )
        manager._bundle_versions[bundle.name] = "v1"
        file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("dag.py"), bundle_path=bundle.path)
        manager._file_stats[file] = DagFileStat()
        manager._file_queue = OrderedDict.fromkeys([file])
        manager._bundle_parse_sources = {bundle.name: DagParseSource()}
        processor = self.mock_processor()[0]
        processor.had_callbacks = False
        processor.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        self._configure_mock_processes(create, processor)
        manager._start_new_processes()

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1"), force=True
        )
        bundle.refresh.assert_not_called()
        assert manager._bundles_waiting_for_refresh == {bundle.name}

        manager._collect_results()
        persist.assert_called_once()
        assert not manager._file_queue

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1"), force=True
        )
        bundle.refresh.assert_called_once_with()

    @pytest.mark.parametrize("has_result", [False, True], ids=["crashed", "result"])
    @mock.patch("airflow.dag_processing.manager.stats.incr", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_reinitialized_bundle_discards_only_affected_results_without_advancing_freshness(
        self, create, persist, incr, has_result
    ):
        manager = DagFileProcessorManager(max_runs=1)
        manager._num_run = 1
        manager._parallelism = 2
        bundle = self._make_refresh_bundle()
        manager._bundle_versions[bundle.name] = "v1"
        file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("dag.py"), bundle_path=bundle.path)
        other = DagFileInfo(bundle_name="other", rel_path=Path("other.py"), bundle_path=bundle.path)
        original_stat = DagFileStat(num_dags=1, run_count=1, last_finish_time=DEFAULT_DATE)
        manager._file_stats[file] = original_stat
        manager._file_queue = OrderedDict.fromkeys([file, other])
        manager._bundle_parse_sources = {name: DagParseSource() for name in (bundle.name, "other")}
        processors = [self.mock_processor()[0] for _ in range(2)]
        for processor in processors:
            processor.had_callbacks = False
            processor.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        if not has_result:
            processors[0].parsing_result = None
        self._configure_mock_processes(create, *processors)
        manager._start_new_processes()
        bundle.initialize.side_effect = OSError("Source may have changed")
        bundle.is_initialized = False

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1"), force=True
        )
        manager._collect_results()

        assert manager._file_stats[file] is original_stat
        assert list(manager._file_queue) == [file]
        assert manager._processors == {}
        assert not manager.max_runs_reached()
        persist.assert_called_once()
        assert persist.call_args.kwargs["bundle_name"] == "other"
        incr.assert_any_call("dag_processing.results_discarded_on_refresh", tags={"bundle_name": bundle.name})
        assert bundle.name not in manager._bundle_parse_sources

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_unavailable_bundle_does_not_block_ready_bundles_or_pinned_callbacks(self, create):
        manager = DagFileProcessorManager(max_runs=1)
        manager._parallelism = 2
        blocked = DagFileInfo(bundle_name="blocked", rel_path=Path("dag.py"))
        healthy = DagFileInfo(bundle_name="healthy", rel_path=Path("dag.py"))
        pinned = DagFileInfo(bundle_name="blocked", rel_path=Path("dag.py"), bundle_version="v1")
        manager._file_queue = OrderedDict.fromkeys([blocked, healthy, pinned])
        manager._bundle_parse_sources["healthy"] = DagParseSource()
        manager._callback_to_execute[pinned] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        self._configure_mock_processes(create, *(self.mock_processor()[0] for _ in range(2)))

        manager._start_new_processes()

        assert list(manager._processors) == [healthy, pinned]
        assert not manager._file_queue
        assert list(manager._files_awaiting_source) == [blocked]
        assert manager._processors[pinned].parse_source.bundle_version == "v1"

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_callbacks_run_while_their_bundle_has_no_parse_source(self, create):
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="unrefreshable", rel_path=Path("dag.py"))
        manager._callback_to_execute[file] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        manager._file_queue[file] = None
        self._configure_mock_processes(create, self.mock_processor()[0])

        manager._start_new_processes()

        assert manager._processors[file].parse_source == DagParseSource()
        assert not manager._files_awaiting_source

    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_files_awaiting_a_bundle_source_do_not_stop_other_bundles_refilling(self):
        manager = DagFileProcessorManager(max_runs=1)
        blocked = DagFileInfo(bundle_name="blocked", rel_path=Path("dag.py"))
        removed = DagFileInfo(bundle_name="blocked", rel_path=Path("removed.py"))
        healthy = DagFileInfo(bundle_name="healthy", rel_path=Path("dag.py"))
        manager._files_awaiting_source = dict.fromkeys([blocked, removed])
        manager._num_run = 1

        assert not manager.max_runs_reached()

        manager.prepare_file_queue(known_files={"blocked": {blocked}, "healthy": {healthy}})
        assert list(manager._file_queue) == [healthy]

        manager._add_new_files_to_queue({"blocked": {blocked}})
        assert list(manager._file_queue) == [healthy]

        manager.purge_removed_files_from_queue(present={blocked, healthy})
        assert list(manager._files_awaiting_source) == [blocked]

    @pytest.mark.parametrize(("max_runs", "finished"), [(1, True), (-1, False)])
    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_prepare_file_queue_respects_finite_and_unlimited_max_runs(self, max_runs, finished):
        manager = DagFileProcessorManager(max_runs=max_runs)
        manager._num_run = 1
        file = _get_file_infos(["dag.py"])[0]
        # A reparse request or a timed-out callback run can push run_count past max_runs.
        manager._file_stats[file] = DagFileStat(
            run_count=2, last_finish_time=DEFAULT_DATE - timedelta(hours=1)
        )

        manager.prepare_file_queue(known_files={"testing": {file}})

        assert list(manager._file_queue) == ([] if finished else [file])
        assert manager.max_runs_reached() is finished

    def test_max_runs_waits_for_a_regular_parse_of_every_listed_file(self):
        manager = DagFileProcessorManager(max_runs=1)
        manager._num_run = 1
        listed, unlisted = _get_file_infos(["listed.py", "unlisted.py"])
        manager.handle_removed_files({listed.bundle_name: {listed}})
        # Callbacks record stats without parsing: a versioned one for the listed file, and one for a
        # file the latest listing missed.
        manager._file_stats[_get_versioned_file_info("listed.py")] = DagFileStat(run_count=0)
        manager._file_stats[unlisted] = DagFileStat(run_count=0)

        assert not manager.max_runs_reached()

        manager._file_stats[listed] = DagFileStat(run_count=1)
        assert manager.max_runs_reached()

    def test_max_runs_waits_for_an_active_regular_parse_after_counts_reach_the_limit(self):
        manager = DagFileProcessorManager(max_runs=1)
        manager._num_run = 1
        file = _get_file_infos(["dag.py"])[0]
        manager._file_stats[file] = DagFileStat(run_count=1)
        processor, _ = self.mock_processor()
        processor.had_callbacks = False
        manager._processors[file] = processor

        assert not manager.max_runs_reached()

        manager._processors.clear()
        assert manager.max_runs_reached()

    @pytest.mark.parametrize("pending", ["publication", "inventory"])
    def test_max_runs_waits_for_pending_api_work_after_counts_reach_the_limit(self, pending):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        manager._num_run = 1
        file = _get_file_infos(["dag.py"])[0]
        manager._file_stats[file] = DagFileStat(run_count=1)
        if pending == "publication":
            manager._pending_publications[file] = mock.create_autospec(PendingDagPublication, instance=True)
        else:
            manager._pending_inventories[file.bundle_name] = mock.create_autospec(
                PendingBundleInventory, instance=True
            )

        assert not manager.max_runs_reached()

        manager._pending_publications.clear()
        manager._pending_inventories.clear()
        assert manager.max_runs_reached()

    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @conf_vars(
        {
            ("dag_processor", "file_parsing_sort_mode"): "alphabetical",
            ("dag_processor", "min_file_process_interval"): "0",
        }
    )
    def test_max_runs_finishes_after_an_extra_priority_parse(self, create, persist):
        manager = DagFileProcessorManager(max_runs=1)
        manager._num_run = 1
        file = _get_file_infos(["dag.py"])[0]
        manager._file_stats[file] = DagFileStat(run_count=1)
        source = DagParseSource()
        manager._bundle_parse_sources[file.bundle_name] = source
        processor, _ = self.mock_processor()
        processor.had_callbacks = False
        processor.parse_source = source
        processor.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        self._configure_mock_processes(create, processor)
        manager._add_files_to_queue([file], mode="frontprio")

        manager._start_new_processes()
        assert not manager.max_runs_reached()
        manager._collect_results()
        assert manager._file_stats[file].run_count == 2

        manager.prepare_file_queue(known_files={file.bundle_name: {file}})
        manager._start_new_processes()

        assert create.call_count == 1
        assert not manager._processors
        assert manager.max_runs_reached()

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_forced_refresh_blocks_dispatch_with_a_valid_source(self, create):
        manager = DagFileProcessorManager(max_runs=1)
        file = _get_file_infos(["dag.py"])[0]
        manager._bundle_parse_sources[file.bundle_name] = DagParseSource()
        manager._force_refresh_bundles.add(file.bundle_name)
        manager._file_queue[file] = None

        manager._start_new_processes()

        create.assert_not_called()
        assert not manager._bundles_waiting_for_refresh
        assert list(manager._files_awaiting_source) == [file]

    @pytest.mark.parametrize("force", [False, True], ids=["periodic", "forced"])
    @mock.patch("airflow.dag_processing.manager.emit_metrics", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.perf_counter", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @conf_vars({("dag_processor", "file_parsing_sort_mode"): "alphabetical"})
    def test_parse_time_spans_refresh_drain_until_dispatch(self, create, persist, perf_counter, emit, force):
        manager = DagFileProcessorManager(max_runs=1)
        manager._parallelism = 2
        blocked = DagFileInfo(bundle_name="blocked", rel_path=Path("blocked.py"))
        healthy = DagFileInfo(bundle_name="healthy", rel_path=Path("healthy.py"))
        manager._bundle_parse_sources[blocked.bundle_name] = DagParseSource()
        manager._bundle_parse_sources[healthy.bundle_name] = DagParseSource()
        if force:
            manager._force_refresh_bundles.add(blocked.bundle_name)
        else:
            manager._bundles_waiting_for_refresh.add(blocked.bundle_name)
        processors = [self.mock_processor()[0] for _ in range(2)]
        for file, processor in zip((healthy, blocked), processors):
            processor.had_callbacks = False
            processor.parsing_result = DagFileParsingResult(fileloc=str(file.rel_path), serialized_dags=[])
        self._configure_mock_processes(create, *processors)
        perf_counter.return_value = 10
        manager._refill_file_queue(known_files={"blocked": {blocked}})
        manager._start_new_processes()
        assert list(manager._files_awaiting_source) == [blocked]

        perf_counter.return_value = 20
        known_files = {"blocked": {blocked}, "healthy": {healthy}}
        manager._refill_file_queue(known_files=known_files)
        assert list(manager._file_queue) == [healthy]
        assert manager._parsing_start_time == 10
        emit.assert_not_called()
        manager._start_new_processes()

        manager._force_refresh_bundles.clear()
        manager._bundles_waiting_for_refresh.clear()
        perf_counter.return_value = 30
        manager._refill_file_queue(known_files=known_files)
        emit.assert_not_called()
        assert manager._parsing_start_time == 10
        manager._start_new_processes()
        assert not manager._files_awaiting_source
        assert set(manager._processors) == {blocked, healthy}
        manager._refill_file_queue(known_files=known_files)
        emit.assert_called_once_with(parse_time=20, dag_file_stats=list(manager._file_stats.values()))
        assert manager._parsing_start_time is None

        perf_counter.return_value = 50
        manager._collect_results()
        manager._refill_file_queue(known_files=known_files)

        assert emit.call_count == 1
        assert manager._parsing_start_time is None
        assert not manager._file_queue
        manager._refill_file_queue(known_files=known_files)
        assert emit.call_count == 1

    @pytest.mark.parametrize(
        ("failure_method", "source_unchanged", "force"),
        [
            ("refresh", False, False),
            ("refresh", False, True),
            ("refresh", True, True),
            ("initialize", False, True),
        ],
        ids=["unsafe-periodic", "unsafe-forced", "unchanged-priority", "initialization-priority"],
    )
    @mock.patch("airflow.dag_processing.manager.emit_metrics", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.perf_counter", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @conf_vars(
        {
            ("dag_processor", "file_parsing_sort_mode"): "alphabetical",
            ("dag_processor", "min_file_process_interval"): "0",
        }
    )
    def test_paused_bundle_does_not_suppress_healthy_bundle_metrics(
        self, create, persist, perf_counter, emit, failure_method, source_unchanged, force
    ):
        manager = DagFileProcessorManager(max_runs=-1, bundle_refresh_check_interval=0)
        manager._parallelism = 2
        bundle = self._make_refresh_bundle()
        if failure_method == "initialize":
            bundle.is_initialized = False
            bundle.initialize.side_effect = OSError("Bundle unavailable")
        else:
            bundle.refresh.side_effect = DagBundleRefreshError(
                "Refresh failed", source_unchanged=source_unchanged
            )
        blocked = DagFileInfo(bundle_name=bundle.name, rel_path=Path("blocked.py"))
        healthy = DagFileInfo(bundle_name="healthy", rel_path=Path("healthy.py"))
        if bundle.is_initialized:
            manager._bundle_parse_sources[bundle.name] = DagParseSource()
        manager._bundle_parse_sources[healthy.bundle_name] = DagParseSource()
        if source_unchanged:
            manager._priority_files.add(blocked)
        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version=None), force=force
        )
        assert manager._force_refresh_bundles == ({bundle.name} if force and not source_unchanged else set())
        processors = [self.mock_processor()[0] for _ in range(2)]
        for processor in processors:
            processor.had_callbacks = False
            processor.parsing_result = DagFileParsingResult(fileloc=str(healthy.rel_path), serialized_dags=[])
        self._configure_mock_processes(create, *processors)
        known_files = {healthy.bundle_name: {healthy}}
        perf_counter.return_value = 10
        if failure_method == "initialize":
            manager._add_files_to_queue([blocked], mode="frontprio")
            manager._start_new_processes()
        else:
            known_files[bundle.name] = {blocked}
        manager._refill_file_queue(known_files)
        manager._start_new_processes()
        manager._collect_results()
        assert list(manager._files_awaiting_source) == [blocked]
        emit.reset_mock()

        for current_time in (20, 30):
            perf_counter.return_value = current_time
            manager._refill_file_queue(known_files)
            emit.assert_called_with(parse_time=10, dag_file_stats=[manager._file_stats[healthy]])
            assert list(manager._files_awaiting_source) == [blocked]
            assert list(manager._file_queue) == [healthy]
            if current_time == 20:
                manager._start_new_processes()
                manager._collect_results()
        assert emit.call_count == 2

    @mock.patch("airflow.dag_processing.manager.emit_metrics", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.perf_counter", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @conf_vars(
        {
            ("dag_processor", "file_parsing_sort_mode"): "alphabetical",
            ("dag_processor", "min_file_process_interval"): "0",
        }
    )
    def test_parse_time_emits_when_processors_finish_in_alternating_cycles(
        self, create, persist, perf_counter, emit
    ):
        manager = DagFileProcessorManager(max_runs=-1)
        manager._parallelism = 2
        first, second = _get_file_infos(["first.py", "second.py"])
        manager._bundle_parse_sources[first.bundle_name] = DagParseSource()
        known_files = {first.bundle_name: {first, second}}
        processors = [mock.create_autospec(DagFileProcessorProcess, instance=True) for _ in range(5)]
        for processor in processors:
            processor.api_request_error = None
            processor.start_time = 0
            processor.had_callbacks = False
            processor.is_ready = False
            processor.parsing_result = DagFileParsingResult(fileloc="file.py", serialized_dags=[])
        self._configure_mock_processes(create, *processors)
        perf_counter.return_value = 10
        manager._refill_file_queue(known_files=known_files)
        manager._start_new_processes()

        for count, completed in enumerate((first, second, first), start=1):
            manager._processors[completed].is_ready = True
            manager._collect_results()
            assert len(manager._processors) == 1
            perf_counter.return_value = 10 * (count + 1)

            manager._refill_file_queue(known_files=known_files)

            assert emit.call_count == count
            assert emit.call_args.kwargs["parse_time"] == 10
            assert list(manager._file_queue) == [completed]
            manager._start_new_processes()
            assert len(manager._processors) == 2

    def test_callbacks_awaiting_source_are_readmitted_before_regular_files(self):
        manager = DagFileProcessorManager(max_runs=1)
        callback, parked, queued = _get_file_infos(["callback.py", "parked.py", "queued.py"])
        manager._callback_to_execute[callback] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        manager._files_awaiting_source = dict.fromkeys([parked, callback])
        manager._file_queue[queued] = None
        manager._bundle_parse_sources["testing"] = DagParseSource()

        manager._readmit_files_with_source()

        assert list(manager._file_queue) == [callback, parked, queued]
        assert not manager._files_awaiting_source

    @pytest.mark.parametrize("repeat_request", [False, True])
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_readmission_preserves_callbacks_and_priority_requests(self, create, repeat_request):
        manager = DagFileProcessorManager(max_runs=1)
        manager._parallelism = 5
        parked_priority, parked_regular, callback, new_priority, queued_regular = _get_file_infos(
            ["old_request.py", "parked.py", "callback.py", "new_request.py", "queued.py"]
        )
        manager._add_files_to_queue([parked_regular], mode="back")
        manager._add_files_to_queue([parked_priority], mode="frontprio")

        manager._start_new_processes()

        create.assert_not_called()
        assert list(manager._files_awaiting_source) == [parked_priority, parked_regular]
        assert manager._priority_files == {parked_priority}

        manager._add_files_to_queue([queued_regular], mode="back")
        manager._add_files_to_queue([new_priority], mode="frontprio")
        manager._callback_to_execute[callback] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        manager._add_files_to_queue([callback], mode="front")
        if repeat_request:
            manager._add_files_to_queue([parked_priority], mode="frontprio")
        manager._bundle_parse_sources["testing"] = DagParseSource()

        manager._readmit_files_with_source()

        priority_order = (
            [parked_priority, new_priority] if repeat_request else [new_priority, parked_priority]
        )
        expected = [callback, *priority_order, parked_regular, queued_regular]
        assert list(manager._file_queue) == expected
        assert not manager._files_awaiting_source
        assert manager._priority_files == {parked_priority, new_priority}

        self._configure_mock_processes(create, *(self.mock_processor()[0] for _ in expected))
        manager._start_new_processes()

        assert create.call_args_list == [
            mock.call(manager, file, source=manager._get_dispatch_source(file), team_name=None)
            for file in expected
        ]
        assert not manager._priority_files

    @pytest.mark.parametrize("recover", [False, True], ids=["removed", "readmitted"])
    @mock.patch("airflow.dag_processing.manager.stats.gauge", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_files_awaiting_source_gauge_tracks_parking_and_removal(self, create, gauge, recover):
        manager = DagFileProcessorManager(max_runs=1)
        file = _get_file_infos(["dag.py"])[0]
        manager._add_files_to_queue([file], mode="frontprio")

        manager._start_new_processes()

        gauge.assert_any_call("dag_processing.files_awaiting_source", 1)
        gauge.assert_any_call(
            "dag_processing.files_awaiting_source_by_bundle", 1, tags={"bundle_name": "testing"}
        )
        assert manager._priority_files == {file}
        create.assert_not_called()
        gauge.reset_mock()

        if recover:
            manager._bundle_parse_sources["testing"] = DagParseSource()
            self._configure_mock_processes(create, self.mock_processor()[0])
            manager._start_new_processes()
            create.assert_called_once_with(
                manager, file, source=manager._bundle_parse_sources[file.bundle_name], team_name=None
            )
        else:
            manager.purge_removed_files_from_queue(present=set())
            create.assert_not_called()

        gauge.assert_any_call("dag_processing.files_awaiting_source", 0)
        gauge.assert_any_call(
            "dag_processing.files_awaiting_source_by_bundle", 0, tags={"bundle_name": "testing"}
        )
        assert not manager._files_awaiting_source
        assert not manager._priority_files

    @pytest.mark.parametrize("tags_enabled", [False, True], ids=["plain-statsd", "influxdb"])
    @mock.patch("airflow.dag_processing.manager.stats.gauge", autospec=True)
    def test_files_awaiting_source_gauge_preserves_aggregate_with_statsd(self, gauge, tags_enabled):
        client = mock.create_autospec(StatsClient, instance=True)
        gauge.side_effect = SafeStatsdLogger(
            client, influxdb_tags_enabled=tags_enabled, statsd_influxdb_enabled=tags_enabled
        ).gauge
        manager = DagFileProcessorManager(max_runs=1)
        files = [
            DagFileInfo(bundle_name=name, rel_path=Path(f"dag{index}.py"))
            for name, count in (("first", 3), ("second", 2))
            for index in range(count)
        ]
        manager._files_awaiting_source = dict.fromkeys(files)

        manager._record_files_awaiting_source()
        manager._files_awaiting_source = dict.fromkeys(file for file in files if file.bundle_name == "second")
        manager._record_files_awaiting_source()

        aggregate_values = [
            call.args[1]
            for call in client.gauge.call_args_list
            if call.args[0] == "dag_processing.files_awaiting_source"
        ]
        assert aggregate_values == [5, 2]
        recovered_metric = "dag_processing.files_awaiting_source_by_bundle"
        if tags_enabled:
            recovered_metric += ",bundle_name=first"
        client.gauge.assert_any_call(recovered_metric, 0, 1, False)

    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names",
        autospec=True,
        return_value={"testing": "team_alpha"},
    )
    @mock.patch("airflow.dag_processing.manager.stats.gauge", autospec=True)
    def test_files_awaiting_source_gauge_tags_team_name_in_multi_team_mode(self, gauge, get_team_names):
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = True
        manager._files_awaiting_source = {DagFileInfo(bundle_name="testing", rel_path=Path("dag.py")): None}

        manager._record_files_awaiting_source()
        manager._files_awaiting_source = {}
        manager._record_files_awaiting_source()

        tags = {"bundle_name": "testing", "team_name": "team_alpha"}
        assert [
            call
            for call in gauge.call_args_list
            if call.args[0] == "dag_processing.files_awaiting_source_by_bundle"
        ] == [
            mock.call("dag_processing.files_awaiting_source_by_bundle", 1, tags=tags),
            mock.call("dag_processing.files_awaiting_source_by_bundle", 0, tags=tags),
        ]

    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    def test_refresh_does_not_requeue_completed_callbacks(self, persist):
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("dag.py"))
        processor, _ = self.mock_processor()
        processor.had_callbacks = True
        processor.parsing_result = None
        manager._bundle_refresh_generations["testing"] = 1

        manager.handle_parsing_result(file, processor)

        persist.assert_not_called()
        assert not manager._file_queue
        assert manager._file_stats[file].last_finish_time is None

    @pytest.mark.parametrize("failure", ["state", "discovery"])
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "clear_orphaned_import_errors", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "deactivate_deleted_dags", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "update_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    def test_dispatch_uses_refreshed_source_even_when_metadata_update_fails(
        self, get_state, update_state, find_files, deactivate, clear, removed, create, failure, tmp_path
    ):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(
            supports_versioning=True,
            current_version=BundleVersion(version="v2", data={"files": {"dag.py": "new"}}),
        )
        bundle.path = tmp_path
        (tmp_path / "dag.py").touch()
        manager._dag_bundles = [bundle]
        manager._bundle_versions[bundle.name] = "v1"
        file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("dag.py"), bundle_path=bundle.path)
        manager._file_queue[file] = None
        get_state.return_value = BundleState(last_refreshed=None, version="v1")
        find_files.return_value = DagBundleDiscoveryResult(files={file}, failed_sources=frozenset())
        if failure == "state":
            update_state.side_effect = OSError("Database unavailable")
        else:
            find_files.side_effect = OSError("Listing failed")
        self._configure_mock_processes(create)

        manager._refresh_dag_bundles({bundle.name: {file}})
        manager._start_new_processes()

        assert manager._bundle_versions[bundle.name] == "v1"
        assert create.return_value.parse_source == DagParseSource(
            bundle_version="v2", version_data={"files": {"dag.py": "new"}}, refresh_generation=1
        )

    @mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "clear_orphaned_import_errors", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "deactivate_deleted_dags", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "update_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    def test_refresh_preserves_import_errors_under_failed_discovery_sources(
        self, get_state, update_state, find_files, deactivate, clear, removed
    ):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle()
        manager._dag_bundles = [bundle]
        archive = DagFileInfo(
            bundle_name=bundle.name,
            rel_path=Path("archive.zip"),
            bundle_path=bundle.path,
            definition_locs=frozenset({"archive.zip"}),
        )
        get_state.return_value = BundleState(last_refreshed=None, version=None)
        find_files.return_value = DagBundleDiscoveryResult(
            files={archive}, failed_sources=frozenset({"archive.zip"})
        )
        failed_sources_seen = {}
        deactivate.side_effect = lambda self, bundle_name, present: failed_sources_seen.setdefault(
            "deactivate", self._bundle_failed_sources.get(bundle_name)
        )
        clear.side_effect = lambda self, bundle_name, observed_filelocs: failed_sources_seen.setdefault(
            "clear", self._bundle_failed_sources.get(bundle_name)
        )

        manager._refresh_dag_bundles({})

        assert failed_sources_seen == {
            "deactivate": frozenset({"archive.zip"}),
            "clear": frozenset({"archive.zip"}),
        }
        clear.assert_called_once_with(manager, bundle_name=bundle.name, observed_filelocs={"archive.zip"})

    @pytest.mark.parametrize(
        "failure",
        [OSError("Partial refresh"), DagBundleRefreshError("Partial refresh", source_unchanged=False)],
        ids=["unspecified-source-state", "changed-source"],
    )
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_failed_refresh_blocks_dispatch_until_the_source_recovers(self, create, failure, caplog):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=0)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        bundle.refresh_interval = 300
        manager._bundle_versions[bundle.name] = "v1"
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version="v1")
        file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("dag.py"))
        manager._file_queue[file] = None
        bundle.refresh.side_effect = [failure, failure, None]
        self._configure_mock_processes(create)
        state = BundleState(last_refreshed=timezone.utcnow(), version="v1")

        self._refresh_with_mocked_state(manager, [bundle], state, force=True)
        manager._start_new_processes()
        create.assert_not_called()
        assert not manager._file_queue
        assert list(manager._files_awaiting_source) == [file]

        self._refresh_with_mocked_state(manager, [bundle], state)
        manager._start_new_processes()
        create.assert_not_called()
        paused = [
            event
            for event in caplog.entries
            if event["event"] == "Parsing paused until bundle refresh succeeds"
        ]
        assert len(paused) == 1
        assert paused[0]["bundle_name"] == bundle.name
        assert paused[0]["log_level"] == "warning"

        self._refresh_with_mocked_state(manager, [bundle], state)
        manager._start_new_processes()
        create.assert_called_once()
        assert create.return_value.parse_source.refresh_generation == 3
        assert not manager._file_queue
        assert not manager._files_awaiting_source

    @pytest.mark.parametrize("force", [False, True], ids=["periodic", "forced"])
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "clear_orphaned_import_errors", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "deactivate_deleted_dags", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "update_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    @mock.patch.object(LocalDagBundle, "refresh", autospec=True)
    def test_local_refresh_discovers_files_without_draining_active_imports(
        self, refresh, get_state, update_state, deactivate, clear, create, force, tmp_path
    ):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=0)
        manager._parallelism = 2
        bundle = LocalDagBundle(name="testing", path=str(tmp_path), refresh_interval=0)
        bundle.is_initialized = True
        manager._dag_bundles = [bundle]
        source = DagParseSource(refresh_generation=7)
        manager._bundle_parse_sources[bundle.name] = source
        manager._bundle_refresh_generations[bundle.name] = 7
        manager._bundle_versions[bundle.name] = None
        active, new = [
            DagFileInfo(bundle_name=bundle.name, rel_path=Path(name), bundle_path=tmp_path)
            for name in ("active.py", "new.py")
        ]
        for file in (active, new):
            file.absolute_path.write_text("from airflow.sdk import DAG\n")
        processor, _ = self.mock_processor()
        processor.had_callbacks = False
        processor.parse_source = source
        manager._processors[active] = processor
        known_files = {bundle.name: {active}}
        get_state.return_value = BundleState(last_refreshed=None, version=None)
        if force:
            manager._force_refresh_bundles.add(bundle.name)
        self._configure_mock_processes(create, self.mock_processor()[0])

        manager._refresh_dag_bundles(known_files)
        manager._start_new_processes()

        refresh.assert_called_once_with(bundle)
        assert known_files == {bundle.name: {active, new}}
        assert manager._bundle_refresh_generations[bundle.name] == 7
        assert manager._bundle_parse_sources[bundle.name] == source
        assert processor.parse_source is source
        assert not manager._bundles_waiting_for_refresh
        assert not manager._force_refresh_bundles
        assert set(manager._processors) == {active, new}
        create.assert_called_once_with(manager, new, source=source, team_name=None)

    @pytest.mark.parametrize("force", [False, True], ids=["periodic", "forced"])
    @pytest.mark.parametrize("has_source", [False, True], ids=["no-checkout", "usable-checkout"])
    @pytest.mark.parametrize("refresh_changes_source", [False, True], ids=["read-only", "mutable"])
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_refresh_failure_preserves_dispatch_only_with_a_guaranteed_unchanged_source(
        self, create, force, has_source, refresh_changes_source
    ):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=0)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        bundle.refresh_changes_source = refresh_changes_source
        source = DagParseSource(bundle_version="v1", version_data={"revision": "original"})
        if has_source:
            manager._bundle_parse_sources[bundle.name] = source
        manager._bundle_versions[bundle.name] = "v1"
        file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("dag.py"))
        manager._file_queue[file] = None
        bundle.refresh.side_effect = (
            DagBundleRefreshError("Fetch failed", source_unchanged=True)
            if refresh_changes_source
            else OSError("Refresh failed")
        )
        self._configure_mock_processes(create)

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1"), force=force
        )
        manager._start_new_processes()

        if has_source:
            assert not manager._force_refresh_bundles
            assert not manager._files_awaiting_source
            create.assert_called_once_with(
                manager,
                file,
                team_name=None,
                source=DagParseSource(
                    bundle_version="v1",
                    version_data={"revision": "original"},
                    refresh_generation=int(refresh_changes_source),
                ),
            )
        else:
            create.assert_not_called()
            assert list(manager._files_awaiting_source) == [file]

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_unchanged_source_failure_waits_for_refresh_interval_without_draining(
        self, monotonic, create, caplog
    ):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=30)
        manager._parallelism = 3
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        bundle.refresh_interval = 300
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version="v1")
        manager._bundle_versions[bundle.name] = "v1"
        state = BundleState(last_refreshed=DEFAULT_DATE, version="v1")
        failure = DagBundleRefreshError("Fetch failed", source_unchanged=True)
        bundle.refresh.side_effect = [failure, failure, None]
        monotonic.return_value = 30

        _, update = self._refresh_with_mocked_state(manager, [bundle], state, force=True)
        update.assert_not_called()
        assert manager._bundles_needing_refresh == {bundle.name}
        assert not manager._force_refresh_bundles

        monotonic.return_value = 31
        self._refresh_with_mocked_state(manager, [bundle], state)
        assert bundle.refresh.call_count == 1

        active, queued, requested = [
            DagFileInfo(bundle_name=bundle.name, rel_path=Path(name))
            for name in ("active.py", "queued.py", "requested.py")
        ]
        manager._processors[active] = mock.create_autospec(DagFileProcessorProcess, instance=True)
        manager._add_files_to_queue([queued], mode="back")
        manager._add_files_to_queue([requested], mode="frontprio")
        self._configure_mock_processes(create)
        monotonic.return_value = 60
        self._refresh_with_mocked_state(manager, [bundle], state)
        manager._start_new_processes()

        assert bundle.refresh.call_count == 1
        assert not manager._bundles_waiting_for_refresh
        create.assert_called_once_with(
            manager, queued, source=manager._bundle_parse_sources[bundle.name], team_name=None
        )
        assert list(manager._files_awaiting_source) == [requested]
        assert manager._priority_files == {requested}

        monotonic.return_value = 300
        self._refresh_with_mocked_state(manager, [bundle], state)
        assert bundle.refresh.call_count == 1
        assert not manager._bundles_waiting_for_refresh

        manager._processors.clear()
        monotonic.return_value = 330
        _, update = self._refresh_with_mocked_state(manager, [bundle], state)
        update.assert_not_called()
        assert bundle.refresh.call_count == 2
        warnings = [
            event
            for event in caplog.entries
            if event["event"] == "Refresh failed without changing the source; continuing to parse bundle"
        ]
        assert len(warnings) == 1
        assert warnings[0]["bundle_name"] == bundle.name
        assert warnings[0]["log_level"] == "warning"

        monotonic.return_value = 360
        self._refresh_with_mocked_state(manager, [bundle], state)
        assert bundle.refresh.call_count == 2

        monotonic.return_value = 630
        self._refresh_with_mocked_state(manager, [bundle], state)
        assert bundle.refresh.call_count == 3
        assert not manager._bundles_needing_refresh
        assert not manager._bundle_refresh_retry_at

    @pytest.mark.parametrize("failure", ["listing", "state", "unchanged-version-state"])
    @mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "clear_orphaned_import_errors", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "deactivate_deleted_dags", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "update_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_failure_after_refresh_waits_for_refresh_interval_without_draining(
        self, monotonic, get_state, update_state, find_files, deactivate, clear, removed, failure
    ):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=5)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v2")
        bundle.refresh_interval = 300
        manager._dag_bundles = [bundle]
        cached_version = "v2" if failure == "unchanged-version-state" else "v1"
        manager._bundle_versions[bundle.name] = cached_version
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version=cached_version)
        get_state.return_value = BundleState(last_refreshed=None, version=cached_version)
        active = DagFileInfo(bundle_name=bundle.name, rel_path=Path("active.py"))
        known_files = {bundle.name: {active}}
        find_files.return_value = DagBundleDiscoveryResult(files={active}, failed_sources=frozenset())
        if failure == "listing":
            find_files.side_effect = RuntimeError("Detected recursive loop")
        else:
            update_state.side_effect = OSError("Database unavailable")
        monotonic.return_value = 30

        manager._refresh_dag_bundles(known_files)
        assert bundle.refresh.call_count == 1

        manager._processors[active] = mock.create_autospec(DagFileProcessorProcess, instance=True)
        monotonic.return_value = 40
        manager._refresh_dag_bundles(known_files)

        assert bundle.refresh.call_count == 1
        assert not manager._bundles_waiting_for_refresh

        monotonic.return_value = 330
        manager._refresh_dag_bundles(known_files)

        assert bundle.refresh.call_count == 1
        assert manager._bundles_waiting_for_refresh == {bundle.name}

    @pytest.mark.parametrize(
        ("refresh_changes_source", "listed_before"),
        [(True, False), (False, True)],
        ids=["nothing-listed-yet", "read-only-bundle"],
    )
    @mock.patch.object(DagFileProcessorManager, "handle_removed_files", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "clear_orphaned_import_errors", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "deactivate_deleted_dags", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "update_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_failed_listing_without_a_drain_retries_at_the_next_check(
        self,
        monotonic,
        get_state,
        update_state,
        find_files,
        deactivate,
        clear,
        removed,
        refresh_changes_source,
        listed_before,
        tmp_path,
    ):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=5)
        bundle = self._make_refresh_bundle()
        bundle.refresh_changes_source = refresh_changes_source
        bundle.refresh_interval = 300
        bundle.path = tmp_path
        (tmp_path / "dag.py").touch()
        manager._dag_bundles = [bundle]
        file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("dag.py"), bundle_path=tmp_path)
        known_files = {bundle.name: {file}} if listed_before else {}
        get_state.return_value = BundleState(last_refreshed=None, version=None)
        find_files.side_effect = [
            OSError("Listing failed"),
            DagBundleDiscoveryResult(files={file}, failed_sources=frozenset()),
        ]
        monotonic.return_value = 30

        manager._refresh_dag_bundles(known_files)
        monotonic.return_value = 35
        manager._refresh_dag_bundles(known_files)

        assert find_files.call_count == 2
        assert known_files == {bundle.name: {file}}
        assert not manager._bundle_refresh_retry_at

    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_refresh_ignores_skip_override_until_the_bundle_has_a_parse_source(self):
        class AlwaysSkipRefreshManager(DagFileProcessorManager):
            def should_skip_refresh(
                self,
                *,
                bundle: BaseDagBundle,
                elapsed_time_since_refresh: float,
                current_version_matches_db: bool,
                previously_seen: bool,
            ) -> bool:
                return True

        manager = AlwaysSkipRefreshManager(max_runs=1)
        bundle = self._make_refresh_bundle()

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=DEFAULT_DATE, version=None)
        )

        bundle.refresh.assert_called_once()
        assert manager._bundle_parse_sources[bundle.name] == DagParseSource(refresh_generation=1)

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_start_new_processes_drops_a_regular_duplicate_of_a_running_file(self, create):
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("dag.py"))
        manager._bundle_parse_sources["testing"] = DagParseSource()
        manager._processors[file] = mock.create_autospec(DagFileProcessorProcess, instance=True)
        manager._file_queue[file] = None

        manager._start_new_processes()

        create.assert_not_called()
        assert not manager._file_queue
        assert not manager._files_awaiting_source

    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_forced_refresh_bypasses_unchanged_source_retry_cooldown(self, monotonic):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=30)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        bundle.refresh_interval = 300
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version="v1")
        manager._bundle_versions[bundle.name] = "v1"
        state = BundleState(last_refreshed=DEFAULT_DATE, version="v1")
        bundle.refresh.side_effect = [DagBundleRefreshError("Fetch failed", source_unchanged=True), None]
        monotonic.return_value = 30
        self._refresh_with_mocked_state(manager, [bundle], state, force=True)

        monotonic.return_value = 31
        self._refresh_with_mocked_state(manager, [bundle], state, force=True)

        assert bundle.refresh.call_count == 2
        assert not manager._bundles_needing_refresh
        assert not manager._bundle_refresh_retry_at

    @pytest.mark.parametrize("max_runs", [-1, 1], ids=["unlimited", "finite"])
    @pytest.mark.parametrize("callback_during_outage", [False, True], ids=["parse-only", "callback-first"])
    @mock.patch.object(DagFileProcessorManager, "claim_priority_files", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "update_bundle_state", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "deactivate_deleted_dags", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "clear_orphaned_import_errors", autospec=True)
    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @conf_vars(
        {
            ("dag_processor", "min_file_process_interval"): "600",
            ("dag_processor", "file_parsing_sort_mode"): "alphabetical",
        }
    )
    @time_machine.travel(DEFAULT_DATE, tick=False)
    def test_unchanged_source_failure_preserves_priority_until_refresh_recovers(
        self,
        monotonic,
        clear,
        deactivate,
        find_files,
        update,
        get_state,
        persist,
        create,
        claim,
        max_runs,
        callback_during_outage,
        tmp_path,
    ):
        manager = DagFileProcessorManager(max_runs=max_runs, bundle_refresh_check_interval=30)
        manager._num_run = 1
        manager._parallelism = 1
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v2")
        bundle.path = tmp_path
        bundle.refresh_interval = 300
        bundle.refresh.side_effect = [DagBundleRefreshError("Fetch failed", source_unchanged=True), None]
        manager._dag_bundles = [bundle]
        manager._bundle_versions[bundle.name] = "v1"
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version="v1")
        requested, regular = [
            DagFileInfo(bundle_name=bundle.name, rel_path=Path(name), bundle_path=tmp_path)
            for name in ("requested.py", "regular.py")
        ]
        for file in (requested, regular):
            file.absolute_path.touch()
        known_files = {bundle.name: {requested, regular}}
        claim.return_value = [requested]
        find_files.return_value = DagBundleDiscoveryResult(files=known_files[bundle.name])
        get_state.return_value = BundleState(last_refreshed=DEFAULT_DATE, version="v1")
        processors = [mock.create_autospec(DagFileProcessorProcess, instance=True) for _ in range(2)]
        for processor, file in zip(processors, (regular, requested)):
            processor.had_callbacks = False
            processor.start_time = 90
            processor.parsing_result = DagFileParsingResult(fileloc=str(file.rel_path), serialized_dags=[])
        self._configure_mock_processes(create, *processors)
        monotonic.return_value = 100
        manager._add_files_to_queue([regular], mode="back")
        manager._queue_requested_files_for_parsing()

        manager._refresh_dag_bundles(known_files)
        manager._start_new_processes()

        assert list(manager._processors) == [regular]
        assert list(manager._files_awaiting_source) == [requested]
        assert manager._priority_files == {requested}
        assert processors[0].parse_source.bundle_version == "v1"
        manager.handle_parsing_result(regular, processors[0])
        manager._processors.clear()
        monotonic.return_value = 110
        manager._refresh_dag_bundles(known_files)
        manager.prepare_file_queue(known_files)
        manager._start_new_processes()
        assert create.call_count == 1
        assert bundle.refresh.call_count == 1
        assert manager._priority_files == {requested}
        assert not manager.max_runs_reached()

        if callback_during_outage:
            callback = mock.create_autospec(DagCallbackRequest, instance=True)
            manager._callback_to_execute[requested] = [callback]
            manager._add_files_to_queue([requested], mode="front")
            callback_processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
            callback_processor.had_callbacks = True
            callback_processor.start_time = 100
            callback_processor.parsing_result = None

            def start_callback(manager, dag_file, *, source, team_name):
                manager._callback_to_execute.pop(dag_file)
                callback_processor.parse_source = source
                return callback_processor

            create.side_effect = start_callback
            assert not manager.max_runs_reached()
            manager._start_new_processes()
            assert manager._processors == {requested: callback_processor}
            assert manager._priority_files == {requested}
            assert list(manager._file_queue) == [requested]
            assert not manager.max_runs_reached()
            manager.handle_parsing_result(requested, callback_processor)
            manager._processors.clear()
            self._configure_mock_processes(create, processors[1])

        monotonic.return_value = 400
        manager._refresh_dag_bundles(known_files)
        manager._start_new_processes()

        assert list(manager._processors) == [requested]
        assert processors[1].parse_source.bundle_version == "v2"
        assert not manager._files_awaiting_source
        assert not manager._priority_files
        manager.handle_parsing_result(requested, processors[1])
        manager._processors.clear()
        assert persist.call_args.kwargs["bundle_version"] == "v2"
        assert manager.max_runs_reached() == (max_runs == 1)

    @pytest.mark.parametrize("api_mode", [False, True])
    @pytest.mark.parametrize("busy", ["processor", "publication"])
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_priority_request_waits_for_an_active_processor_of_the_same_file(self, create, api_mode, busy):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True) if api_mode else None
        manager = create_manager(max_runs=1, api_client=client)
        manager._num_run = 1
        manager._parallelism = 2
        file = _get_file_infos(["requested.py"])[0]
        manager._file_stats[file] = DagFileStat(run_count=1)
        manager._bundle_parse_sources[file.bundle_name] = DagParseSource()
        if busy == "processor":
            manager._processors[file] = mock.create_autospec(DagFileProcessorProcess, instance=True)
        else:
            manager._pending_publications[file] = mock.create_autospec(PendingDagPublication, instance=True)
        manager._add_files_to_queue([file], mode="frontprio")
        if api_mode:
            work = make_work(bundle_name=file.bundle_name, relative_fileloc=str(file.rel_path))
            get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
                work=work, inventory_sequence=0
            )

        manager._start_new_processes()

        create.assert_not_called()
        assert manager._priority_files == {file}
        assert list(manager._file_queue) == [file]
        assert not manager._files_awaiting_source
        assert not manager.max_runs_reached()

        manager._processors.clear()
        manager._pending_publications.clear()
        processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
        processor.id = uuid7()
        processor.had_callbacks = False
        self._configure_mock_processes(create, processor)
        manager._start_new_processes()

        create.assert_called_once_with(
            manager, file, source=manager._bundle_parse_sources[file.bundle_name], team_name=None
        )
        assert not manager._files_awaiting_source
        assert not manager._priority_files
        assert not manager._file_queue
        if api_mode:
            assert (
                get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
                == processor.id
            )

    @pytest.mark.parametrize("api_mode", [False, True])
    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    def test_periodic_refresh_drains_imports_before_admitting_more(
        self, persist, create, monotonic, api_mode
    ):
        monotonic.return_value = 300
        client = mock.create_autospec(DagProcessorAPIClient, instance=True) if api_mode else None
        if client is not None:
            client.publish_inventory.return_value.revision = uuid7()
        manager = create_manager(max_runs=1, bundle_refresh_check_interval=300, api_client=client)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v2")
        bundle.refresh_interval = 300
        manager._bundle_versions[bundle.name] = "v1"
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version="v1")
        active = DagFileInfo(bundle_name=bundle.name, rel_path=Path("active.py"))
        queued = DagFileInfo(bundle_name=bundle.name, rel_path=Path("queued.py"))
        processor, _ = self.mock_processor(start_time=monotonic.return_value - 1)
        processor.had_callbacks = False
        processor.dispatch_sequence = 1
        processor.parse_source = DagParseSource(bundle_version="v1")
        processor.parsing_result = DagFileParsingResult(fileloc="active.py", serialized_dags=[])
        manager._processors[active] = processor
        manager._file_queue[queued] = None
        self._configure_mock_processes(create)

        self._refresh_with_mocked_state(manager, [bundle], BundleState(last_refreshed=None, version="v1"))
        manager._start_new_processes()
        bundle.refresh.assert_not_called()
        create.assert_not_called()
        assert manager._bundles_last_refreshed == 300
        assert manager._bundles_waiting_for_refresh == {bundle.name}

        manager._collect_results()
        if api_mode:
            persist.assert_not_called()
            self._refresh_with_mocked_state(manager, [bundle], BundleState(last_refreshed=None, version="v1"))
            bundle.refresh.assert_not_called()
            manager._publish_pending_results()
            assert client.publish_parse_result.call_args.args[0].bundle_version == "v1"
        else:
            persist.assert_called_once()
            assert persist.call_args.kwargs["bundle_version"] == "v1"
        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=timezone.utcnow(), version="v1")
        )
        manager._start_new_processes()

        bundle.refresh.assert_called_once_with()
        create.assert_called_once_with(
            manager, queued, source=manager._bundle_parse_sources[bundle.name], team_name=None
        )
        assert create.return_value.parse_source.bundle_version == "v2"
        assert not manager._bundles_waiting_for_refresh

    @pytest.mark.parametrize("force", [False, True], ids=["periodic", "forced"])
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_refresh_drains_unversioned_callbacks_before_admitting_more(self, create, force):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=0)
        manager._parallelism = 4
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v2")
        bundle.refresh_interval = 300
        manager._bundle_versions[bundle.name] = "v1"
        manager._bundle_parse_sources[bundle.name] = DagParseSource(bundle_version="v1")
        finished, active, callback, regular = [
            DagFileInfo(bundle_name=bundle.name, rel_path=Path(name))
            for name in ("finished.py", "active.py", "callback.py", "regular.py")
        ]
        pinned = DagFileInfo(bundle_name=bundle.name, rel_path=Path("pinned.py"), bundle_version="v1")
        finished_processor, _ = self.mock_processor()
        active_processor, active_socket = self.mock_processor()
        pinned_processor, pinned_socket = self.mock_processor()
        callback_processor, _ = self.mock_processor()
        regular_processor, _ = self.mock_processor()
        for processor in (finished_processor, active_processor, pinned_processor, callback_processor):
            processor.had_callbacks = True
        active_processor._open_sockets[active_socket] = "requests"
        pinned_processor._open_sockets[pinned_socket] = "requests"
        manager._processors = {finished: finished_processor, active: active_processor}
        state = BundleState(last_refreshed=timezone.utcnow() if force else None, version="v1")

        self._refresh_with_mocked_state(manager, [bundle], state, force=force)
        manager._collect_results()
        assert list(manager._processors) == [active]

        for file in (callback, pinned):
            manager._callback_to_execute[file] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        manager._file_queue = OrderedDict.fromkeys([regular, callback, pinned])
        self._configure_mock_processes(create, pinned_processor, callback_processor, regular_processor)

        self._refresh_with_mocked_state(manager, [bundle], state, force=force)
        manager._start_new_processes()

        bundle.refresh.assert_not_called()
        create.assert_called_once_with(
            manager, pinned, source=DagParseSource.for_callback("v1"), team_name=None
        )
        assert manager._bundles_waiting_for_refresh == {bundle.name}
        assert list(manager._processors) == [active, pinned]
        assert list(manager._files_awaiting_source) == [regular, callback]

        active_processor._open_sockets.clear()
        manager._collect_results()
        assert list(manager._processors) == [pinned]
        self._refresh_with_mocked_state(manager, [bundle], state, force=force)
        manager._start_new_processes()

        bundle.refresh.assert_called_once_with()
        assert create.call_args_list == [
            mock.call(manager, pinned, source=DagParseSource.for_callback("v1"), team_name=None),
            mock.call(manager, callback, source=DagParseSource.for_callback(None), team_name=None),
            mock.call(manager, regular, source=manager._bundle_parse_sources[bundle.name], team_name=None),
        ]
        assert list(manager._processors) == [pinned, callback, regular]
        assert regular_processor.parse_source.bundle_version == "v2"
        assert not manager._files_awaiting_source
        assert not manager._bundles_waiting_for_refresh

    @pytest.mark.parametrize(
        ("claimed", "dispatched"), [(False, True), (True, False)], ids=["unclaimed", "claimed"]
    )
    def test_unversioned_callback_waits_for_a_failed_refresh_only_when_claimed(self, claimed, dispatched):
        work_source = mock.create_autospec(RequestedWorkSource, instance=True)
        work_source.has_callback_claim.return_value = claimed
        manager = DagFileProcessorManager(max_runs=1, work_source=work_source)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("callback.py"))
        manager._callback_to_execute[file] = [mock.create_autospec(DagCallbackRequest, instance=True)]
        # A failed refresh that may have changed the source leaves the bundle without a parse source.
        manager._bundles_needing_refresh.add("testing")

        source = manager._get_dispatch_source(file)

        assert source == (DagParseSource.for_callback(None) if dispatched else None)

    def test_handle_parsing_result_provides_its_own_session_when_caller_omits(self):
        """DB-mode persistence gets a session when the caller does not supply one."""
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER)
        manager._file_stats[file] = DagFileStat()
        manager._bundle_versions["testing"] = "v1"

        processor, _ = self.mock_processor(start_time=time.monotonic() - 1)
        processor.had_callbacks = False
        processor.parsing_result = DagFileParsingResult(fileloc="abc.txt", serialized_dags=[])

        with mock.patch.object(manager, "persist_parsing_result") as mock_persist:
            manager.handle_parsing_result(file, processor)

        mock_persist.assert_called_once()
        assert mock_persist.call_args.kwargs["session"] is not None

    def test_handle_parsing_result_throttles_retry_when_first_persist_fails(self, session):
        """Persist errors should throttle retries without claiming persistence succeeded."""
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER)
        original_stat = DagFileStat()
        manager._file_stats[file] = original_stat
        manager._bundle_versions["testing"] = "v1"
        manager._file_process_interval = 60

        processor, _ = self.mock_processor(start_time=time.monotonic() - 1)
        processor.had_callbacks = False
        processor.parsing_result = DagFileParsingResult(fileloc="abc.txt", serialized_dags=[])

        with mock.patch.object(manager, "persist_parsing_result", side_effect=RuntimeError("boom")):
            manager.handle_parsing_result(file, processor, session=session)

        assert manager._file_stats[file] is not original_stat
        assert manager._file_stats[file].num_dags == 0
        assert manager._file_stats[file].import_errors == 0
        assert manager._file_stats[file].run_count == 1
        assert manager._file_stats[file].last_finish_time is None
        assert manager._file_stats[file].last_attempt_time is not None
        assert manager._file_stats[file].last_duration is not None
        assert manager.processed_recently(timezone.utcnow(), file) is True

    def test_handle_parsing_result_updates_stats_after_successful_persist(self, session):
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("abc.txt"), bundle_path=TEST_DAGS_FOLDER)
        original_stat = DagFileStat(
            num_dags=1,
            import_errors=0,
            last_finish_time=timezone.utcnow() - timedelta(hours=2),
            last_duration=1.0,
            run_count=3,
            last_num_of_db_queries=0,
        )
        manager._file_stats[file] = original_stat
        manager._bundle_versions["testing"] = "v1"

        processor, _ = self.mock_processor(start_time=time.monotonic() - 1)
        processor.parse_source = DagParseSource(bundle_version="v1")
        processor.had_callbacks = False
        processor.parsing_result = DagFileParsingResult(fileloc="abc.txt", serialized_dags=[])

        with mock.patch.object(manager, "persist_parsing_result") as mock_persist:
            manager.handle_parsing_result(file, processor, session=session)

        mock_persist.assert_called_once_with(
            bundle_name="testing",
            bundle_version="v1",
            version_data=None,
            parsing_result=processor.parsing_result,
            run_duration=mock.ANY,
            relative_fileloc="abc.txt",
            session=session,
        )
        assert manager._file_stats[file] is not original_stat
        assert manager._file_stats[file].run_count == 4
        assert manager._file_stats[file].last_finish_time is not None
        assert manager._file_stats[file].last_finish_time > original_stat.last_finish_time
        assert manager._file_stats[file].num_dags == 0

    @pytest.mark.parametrize("failure", ["persist", "commit"])
    @mock.patch("sqlalchemy.orm.Session.commit", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    def test_collect_results_processes_remaining_files_when_one_persist_fails(
        self, mock_persist, mock_commit, session, failure
    ):
        manager = DagFileProcessorManager(max_runs=1)
        file_a = DagFileInfo(bundle_name="testing", rel_path=Path("a.py"), bundle_path=TEST_DAGS_FOLDER)
        file_b = DagFileInfo(bundle_name="testing", rel_path=Path("b.py"), bundle_path=TEST_DAGS_FOLDER)
        base_stat = DagFileStat(
            num_dags=0,
            import_errors=0,
            last_finish_time=timezone.utcnow() - timedelta(hours=1),
            last_duration=1.0,
            run_count=1,
            last_num_of_db_queries=0,
        )
        manager._file_stats[file_a] = base_stat
        manager._file_stats[file_b] = copy.copy(base_stat)
        manager._bundle_versions["testing"] = "v1"

        proc_a, _ = self.mock_processor(start_time=time.monotonic() - 1)
        proc_a.had_callbacks = False
        proc_a.parsing_result = DagFileParsingResult(fileloc="a.py", serialized_dags=[])
        proc_b, _ = self.mock_processor(start_time=time.monotonic() - 1)
        proc_b.had_callbacks = False
        proc_b.parsing_result = DagFileParsingResult(fileloc="b.py", serialized_dags=[])

        manager._processors = {file_a: proc_a, file_b: proc_b}
        stat_a_before = manager._file_stats[file_a]
        stat_b_before = manager._file_stats[file_b]

        if failure == "persist":
            mock_persist.side_effect = [RuntimeError("persist failed"), None]
        else:
            mock_commit.side_effect = [RuntimeError("commit failed"), None]

        manager._collect_results()

        assert mock_persist.call_count == 2
        assert mock_commit.call_count == (1 if failure == "persist" else 2)
        assert manager._file_stats[file_a] is not stat_a_before
        assert manager._file_stats[file_a].num_dags == stat_a_before.num_dags
        assert manager._file_stats[file_a].import_errors == stat_a_before.import_errors
        assert manager._file_stats[file_a].run_count == stat_a_before.run_count + 1
        assert manager._file_stats[file_a].last_finish_time == stat_a_before.last_finish_time
        assert manager._file_stats[file_a].last_attempt_time is not None
        assert manager._file_stats[file_b] is not stat_b_before
        assert manager._file_stats[file_b].run_count == 2
        assert len(manager._processors) == 0

    def test_collect_results_tolerates_stale_file_handle_on_close(self):
        """A stale NFS file handle on close (e.g. OpenShift) must not crash the manager."""
        manager = DagFileProcessorManager(max_runs=1)
        file = DagFileInfo(bundle_name="testing", rel_path=Path("a.py"), bundle_path=TEST_DAGS_FOLDER)
        manager._file_stats[file] = DagFileStat()
        manager._bundle_versions["testing"] = "v1"

        proc, _ = self.mock_processor(start_time=time.monotonic() - 1)
        proc.had_callbacks = False
        proc.parsing_result = DagFileParsingResult(fileloc="a.py", serialized_dags=[])
        proc.logger_filehandle.close.side_effect = OSError(116, "Stale file handle")
        manager._processors = {file: proc}

        with mock.patch.object(manager, "persist_parsing_result"):
            manager._collect_results()

        assert len(manager._processors) == 0

    @pytest.mark.usefixtures("testing_dag_bundle")
    @pytest.mark.parametrize(
        ("callbacks", "path", "expected_body"),
        [
            pytest.param(
                [],
                "/opt/airflow/dags/test_dag.py",
                {
                    "file": "/opt/airflow/dags/test_dag.py",
                    "bundle_path": "/opt/airflow/dags",
                    "bundle_name": "testing",
                    "bundle_config": None,
                    "callback_requests": [],
                    "type": "DagFileParseRequest",
                },
            ),
            pytest.param(
                [
                    DagCallbackRequest(
                        filepath="dag_callback_dag.py",
                        dag_id="dag_id",
                        run_id="run_id",
                        bundle_name="testing",
                        bundle_version=None,
                        context_from_server=None,
                        is_failure_callback=False,
                    )
                ],
                "/opt/airflow/dags/dag_callback_dag.py",
                {
                    "file": "/opt/airflow/dags/dag_callback_dag.py",
                    "bundle_path": "/opt/airflow/dags",
                    "bundle_name": "testing",
                    "bundle_config": None,
                    "callback_requests": [
                        {
                            "filepath": "dag_callback_dag.py",
                            "bundle_name": "testing",
                            "bundle_version": None,
                            "version_data": None,
                            "msg": None,
                            "dag_id": "dag_id",
                            "run_id": "run_id",
                            "context_from_server": None,
                            "is_failure_callback": False,
                            "type": "DagCallbackRequest",
                        }
                    ],
                    "type": "DagFileParseRequest",
                },
            ),
        ],
    )
    @pytest.mark.parametrize(("api_mode", "has_claim"), [(False, False), (True, False), (True, True)])
    @conf_vars({("dag_processor", "parsing_pre_import_modules"): "False", ("core", "multi_team"): "True"})
    def test_serialize_callback_requests(self, mocker, callbacks, path, expected_body, api_mode, has_claim):
        from airflow.sdk.execution_time.comms import _ResponseFrame

        processor, read_socket = self.mock_processor()
        client = mock.create_autospec(DagProcessorAPIClient, instance=True) if api_mode else None
        manager = create_manager(max_runs=1, api_client=client)
        if client is None:
            lookup = mocker.patch.object(
                DagBundleModel, "get_team_names", autospec=True, return_value={"testing": "team_alpha"}
            )
        else:
            lookup = client.get_bundles
            lookup.return_value = [
                DagBundleStateResponse(
                    name="testing", version=None, last_refreshed=None, revision=None, team_name="team_alpha"
                )
            ]
        bundle_path = Path("/opt/airflow/dags")
        file = DagFileInfo(
            bundle_name="testing", rel_path=Path(path).relative_to(bundle_path), bundle_path=bundle_path
        )
        manager._bundle_parse_sources["testing"] = DagParseSource()
        manager._add_files_to_queue([file], mode="back")
        if callbacks:
            if has_claim:
                bundle = _make_bundle(bundle_path)
                bundle.is_initialized = True
                client.claim_work.return_value = [
                    make_work("testing", callback=callback) for callback in callbacks
                ]
                callbacks = manager.work_source.fetch_callbacks([bundle], limit=len(callbacks))
            manager._callback_to_execute[file] = callbacks
        mocker.patch.object(
            DagFileProcessorManager,
            "_get_logger_for_dag_file",
            autospec=True,
            return_value=(processor.process_log, processor.logger_filehandle),
        )
        mocker.patch(
            "airflow.dag_processing.processor.BaseDagFileProcessorProcess.start",
            autospec=True,
            return_value=processor,
        )
        with processor.stdin, read_socket:
            manager._start_new_processes()
            read_socket.settimeout(0.1)
            frame_len = int.from_bytes(read_socket.recv(4), "big")
            frame = msgspec.msgpack.Decoder(_ResponseFrame).decode(read_socket.recv(frame_len))

        lookup.assert_called_once()
        assert frame.body == {
            **expected_body,
            "callbacks_require_ack": has_claim and bool(callbacks),
            "team_name": "team_alpha",
        }

    @conf_vars({("core", "load_examples"): "False"})
    @pytest.mark.execution_timeout(10)
    def test_dag_with_system_exit(self, configure_testing_dag_bundle):
        """
        Test to check that a DAG with a system.exit() doesn't break the scheduler.
        """
        dag_id = "exit_test_dag"
        dag_directory = TEST_DAG_FOLDER.parent / "dags_with_system_exit"

        # Delete the one valid DAG/SerializedDAG, and check that it gets re-created
        clear_db_dags()
        clear_db_serialized_dags()

        with configure_testing_dag_bundle(dag_directory):
            manager = DagFileProcessorManager(max_runs=1)
            manager.run()

        # Three files in folder should be processed
        assert sum(stat.run_count for stat in manager._file_stats.values()) == 3

        with create_session() as session:
            assert session.get(DagModel, dag_id) is not None

    @conf_vars({("core", "load_examples"): "False"})
    @mock.patch("airflow.dag_processing.manager.stats.timing")
    def test_send_file_processing_statsd_timing(
        self, statsd_timing_mock, tmp_path, configure_testing_dag_bundle
    ):
        dag_filename = "temp_dag.py"
        path_to_parse = tmp_path / dag_filename
        dag_code = textwrap.dedent(
            """
            from airflow import DAG
            dag = DAG(dag_id='temp_dag')
            """
        )
        path_to_parse.write_text(dag_code)

        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            manager.run()

        bundle_name = "testing"
        file_info = DagFileInfo(
            bundle_name=bundle_name,
            rel_path=Path(dag_filename),
            bundle_path=tmp_path,
        )
        last_runtime = manager._file_stats[file_info].last_duration
        statsd_timing_mock.assert_any_call(
            "dag_processing.last_duration",
            timedelta(seconds=last_runtime),
            tags={"bundle_name": bundle_name, "file_name": dag_filename[:-3]},
        )

    @mock.patch("airflow.dag_processing.manager.stats._get_backend")
    def test_log_file_processing_stats_normalizes_metric_name(self, mock_get_backend):
        backend = mock.MagicMock()
        mock_get_backend.return_value = backend
        manager = DagFileProcessorManager(max_runs=1)
        dag_file = DagFileInfo(
            bundle_name="testing",
            rel_path=Path("test_of sprak_opertaor.py"),
            bundle_path=TEST_DAGS_FOLDER,
        )
        manager._file_stats[dag_file] = DagFileStat(
            last_finish_time=timezone.utcnow() - timedelta(seconds=5),
        )

        manager._log_file_processing_stats({"testing": {dag_file}})

        # Legacy interpolated metric, kept for backward compatibility.
        backend.gauge.assert_any_call(
            "dag_processing.last_run.seconds_ago.test_of_sprak_opertaor",
            mock.ANY,
            tags={"file_path": "test_of_sprak_opertaor.py", "bundle_name": "testing"},
        )
        # New metric with file_path, bundle_name and file_name tagging.
        backend.gauge.assert_any_call(
            "dag_processing.last_run.seconds_ago",
            mock.ANY,
            tags={
                "file_path": "test_of_sprak_opertaor.py",
                "bundle_name": "testing",
                "file_name": "test_of_sprak_opertaor",
            },
        )

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_refresh_dags_dir_doesnt_delete_zipped_dags(
        self, tmp_path, session, configure_testing_dag_bundle, test_zip_path
    ):
        """Test DagFileProcessorManager._refresh_dag_dir method"""
        dagbag = DagBag(dag_folder=tmp_path)
        dagbag.process_file(test_zip_path)
        dag = dagbag.get_dag("test_zip_dag")
        sync_dag_to_db(dag)

        with configure_testing_dag_bundle(test_zip_path):
            manager = DagFileProcessorManager(max_runs=1)
            manager.run()

        # Assert dag not deleted in SDM
        assert SerializedDagModel.has_dag("test_zip_dag")
        # assert code not deleted
        assert DagCode.has_dag(dag.dag_id)
        # assert dag still active
        assert session.get(DagModel, dag.dag_id).is_stale is False

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_refresh_dags_dir_deactivates_deleted_zipped_dags(
        self, session, tmp_path, configure_testing_dag_bundle, test_zip_path
    ):
        """Test DagFileProcessorManager._refresh_dag_dir method"""
        dag_id = "test_zip_dag"
        filename = "test_zip.zip"
        source_location = test_zip_path
        bundle_path = Path(tmp_path, "test_refresh_dags_dir_deactivates_deleted_zipped_dags")
        bundle_path.mkdir(exist_ok=True)
        zip_dag_path = bundle_path / filename
        shutil.copy(source_location, zip_dag_path)

        with configure_testing_dag_bundle(bundle_path):
            session.commit()
            manager = DagFileProcessorManager(max_runs=1)
            manager.run()

            assert SerializedDagModel.has_dag(dag_id)
            assert DagCode.has_dag(dag_id)
            assert DagVersion.get_latest_version(dag_id)
            dag = session.scalar(select(DagModel).where(DagModel.dag_id == dag_id))
            assert dag.is_stale is False

            os.remove(zip_dag_path)

            manager.run()

            assert SerializedDagModel.has_dag(dag_id)
            assert DagCode.has_dag(dag_id)
            assert DagVersion.get_latest_version(dag_id)
            dag = session.scalar(select(DagModel).where(DagModel.dag_id == dag_id))
            assert dag.is_stale is True

    def test_deactivate_deleted_dags(self, dag_maker, session):
        with dag_maker("test_dag1") as dag1:
            dag1.relative_fileloc = "test_dag1.py"
        with dag_maker("test_dag2") as dag2:
            dag2.relative_fileloc = "test_dag2.py"
        dag_maker.sync_dagbag_to_db()

        active_files = [
            DagFileInfo(
                bundle_name="dag_maker",
                rel_path=Path("test_dag1.py"),
                bundle_path=TEST_DAGS_FOLDER,
            ),
            # Mimic that the test_dag2.py file is deleted
        ]

        manager = DagFileProcessorManager(max_runs=1)
        manager.deactivate_deleted_dags("dag_maker", set(active_files))

        # The DAG from test_dag1.py is still active
        assert session.get(DagModel, "test_dag1").is_stale is False
        # and the DAG from test_dag2.py is deactivated
        assert session.get(DagModel, "test_dag2").is_stale is True

    @pytest.mark.parametrize("failed_source", ["archive.zip", "archive.zip/nested"])
    def test_failed_discovery_preserves_dags_and_import_errors(
        self, session, testing_dag_bundle, failed_source
    ):
        locations = (
            f"{failed_source}/dag.py",
            f"{failed_source}/nested/dag.py",
            f"{failed_source}2/dag.py",
            "gone.py",
        )
        for index, location in enumerate(locations):
            session.add(
                DagModel(
                    dag_id=f"discovered_{index}",
                    bundle_name="testing",
                    relative_fileloc=location,
                    is_stale=False,
                )
            )
            session.add(
                ParseImportError(
                    filename=location,
                    bundle_name="testing",
                    timestamp=DEFAULT_DATE,
                    stacktrace="discovery failed",
                )
            )
        session.commit()
        file = DagFileInfo(bundle_name="testing", rel_path=Path("archive.zip"))
        manager = DagFileProcessorManager(max_runs=1)
        manager._bundle_failed_sources["testing"] = frozenset({failed_source})

        manager.deactivate_deleted_dags("testing", {file})
        manager.clear_orphaned_import_errors("testing", {"archive.zip"}, session=session)
        session.flush()
        session.expire_all()

        assert dict(session.execute(select(DagModel.dag_id, DagModel.is_stale)).all()) == {
            "discovered_0": False,
            "discovered_1": False,
            "discovered_2": True,
            "discovered_3": True,
        }
        assert set(session.scalars(select(ParseImportError.filename))) == set(locations[:2])

    def test_deactivate_deleted_dags_keeps_dags_of_observed_definitions(self, dag_maker, session):
        with dag_maker("zipped_dag") as dag:
            dag.relative_fileloc = "dags.zip/zipped_dag.py"
        dag_maker.sync_dagbag_to_db()

        DagFileProcessorManager(max_runs=1).deactivate_deleted_dags(
            "dag_maker",
            {
                DagFileInfo(
                    bundle_name="dag_maker",
                    rel_path=Path("dags.zip"),
                    bundle_path=TEST_DAGS_FOLDER,
                    definition_locs=frozenset({"dags.zip/zipped_dag.py"}),
                )
            },
        )

        assert session.get(DagModel, "zipped_dag").is_stale is False

    @mock.patch("airflow.dag_processing.manager.update_dag_parsing_results_in_db", autospec=True)
    def test_persist_parsing_result_passes_parsed_definitions_and_source_codes(self, mock_update):
        source_codes = {"a": DagSourceCode(source_code="src", language="python")}
        parsing_result = DagFileParsingResult(
            fileloc="/bundle/dags.zip",
            serialized_dags=[],
            parsed_definitions=["dags.zip/a.py"],
            dag_source_codes=source_codes,
        )

        DagFileProcessorManager(max_runs=1).persist_parsing_result(
            bundle_name="testing",
            bundle_version=None,
            version_data=None,
            parsing_result=parsing_result,
            run_duration=1.0,
            relative_fileloc="dags.zip",
            session=mock.sentinel.session,
        )

        kwargs = mock_update.call_args.kwargs
        assert kwargs["files_parsed"] == {("testing", "dags.zip"), ("testing", "dags.zip/a.py")}
        assert kwargs["dag_source_codes"] == source_codes

    @pytest.mark.parametrize(
        ("rel_filelocs", "expected_return", "expected_dag1_stale", "expected_dag2_stale"),
        [
            pytest.param(
                {"test_dag1.py"},  # Only dag1 present, dag2 deleted
                True,  # Should return True
                False,  # dag1 should not be stale
                True,  # dag2 should be stale
                id="dags_deactivated",
            ),
            pytest.param(
                {"test_dag1.py", "test_dag2.py"},  # Both files present
                False,  # Should return False
                False,  # dag1 should not be stale
                False,  # dag2 should not be stale
                id="no_dags_deactivated",
            ),
        ],
    )
    def test_deactivate_deleted_dags_return_value(
        self, dag_maker, session, rel_filelocs, expected_return, expected_dag1_stale, expected_dag2_stale
    ):
        """Test that DagModel.deactivate_deleted_dags returns correct boolean value."""
        with dag_maker("test_dag1") as dag1:
            dag1.relative_fileloc = "test_dag1.py"
        with dag_maker("test_dag2") as dag2:
            dag2.relative_fileloc = "test_dag2.py"
        dag_maker.sync_dagbag_to_db()

        any_deactivated = DagModel.deactivate_deleted_dags(
            bundle_name="dag_maker",
            rel_filelocs=rel_filelocs,
            session=session,
        )

        assert any_deactivated is expected_return
        assert session.get(DagModel, "test_dag1").is_stale is expected_dag1_stale
        assert session.get(DagModel, "test_dag2").is_stale is expected_dag2_stale

    def test_deactivate_deleted_dags_marks_null_relative_fileloc_stale(self, dag_maker, session):
        """DAGs with NULL ``relative_fileloc`` are also stale-marked when not in the observed file set.

        Legacy 2.x rows that the bundle backfill couldn't recover (``fileloc`` not under any active
        bundle path) get treated as deleted on the first parse cycle. Alive rows self-heal when the
        parser next succeeds and resets ``is_stale`` via ``update_dags``.
        """
        with dag_maker("parsed_dag") as dag1:
            dag1.relative_fileloc = "parsed_dag.py"
        with dag_maker("legacy_dag") as dag2:
            dag2.relative_fileloc = None
        dag_maker.sync_dagbag_to_db()

        any_deactivated = DagModel.deactivate_deleted_dags(
            bundle_name="dag_maker",
            rel_filelocs=set(),
            session=session,
        )

        assert any_deactivated is True
        assert session.get(DagModel, "parsed_dag").is_stale is True
        assert session.get(DagModel, "legacy_dag").is_stale is True

    @pytest.mark.parametrize(
        ("active_files", "should_call_cleanup"),
        [
            pytest.param(
                [
                    DagFileInfo(
                        bundle_name="dag_maker",
                        rel_path=Path("test_dag1.py"),
                        bundle_path=TEST_DAGS_FOLDER,
                    ),
                    # test_dag2.py is deleted
                ],
                True,  # Should call cleanup
                id="dags_deactivated",
            ),
            pytest.param(
                [
                    DagFileInfo(
                        bundle_name="dag_maker",
                        rel_path=Path("test_dag1.py"),
                        bundle_path=TEST_DAGS_FOLDER,
                    ),
                    DagFileInfo(
                        bundle_name="dag_maker",
                        rel_path=Path("test_dag2.py"),
                        bundle_path=TEST_DAGS_FOLDER,
                    ),
                ],
                False,  # Should NOT call cleanup
                id="no_dags_deactivated",
            ),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.remove_references_to_deleted_dags")
    def test_manager_deactivate_deleted_dags_cleanup_behavior(
        self, mock_remove_references, dag_maker, session, active_files, should_call_cleanup
    ):
        """Test that manager conditionally calls remove_references_to_deleted_dags based on whether DAGs were deactivated."""
        with dag_maker("test_dag1") as dag1:
            dag1.relative_fileloc = "test_dag1.py"
        with dag_maker("test_dag2") as dag2:
            dag2.relative_fileloc = "test_dag2.py"
        dag_maker.sync_dagbag_to_db()

        manager = DagFileProcessorManager(max_runs=1)
        manager.deactivate_deleted_dags("dag_maker", set(active_files))

        if should_call_cleanup:
            mock_remove_references.assert_called_once()
        else:
            mock_remove_references.assert_not_called()

    @conf_vars({("core", "load_examples"): "False"})
    def test_fetch_callbacks_from_database(self, configure_testing_dag_bundle):
        """Test _fetch_callbacks_from_db returns callbacks ordered by priority_weight desc."""

        dag_filepath = TEST_DAG_FOLDER / "test_on_failure_callback_dag.py"

        callback1 = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="testing",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="123",
        )
        callback2 = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="testing",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="456",
        )

        with create_session() as session:
            session.add(DbCallbackRequest(callback=callback1, priority_weight=11))
            session.add(DbCallbackRequest(callback=callback2, priority_weight=10))

        with configure_testing_dag_bundle(dag_filepath):
            manager = DagFileProcessorManager(max_runs=1)
            manager._dag_bundles = _get_initialized_bundles()

            with create_session() as session:
                callbacks = manager._fetch_callbacks_from_db(session=session)

                # Should return callbacks ordered by priority_weight desc (highest first)
                assert callbacks[0].run_id == "123"
                assert callbacks[1].run_id == "456"

                assert len(session.scalars(select(DbCallbackRequest)).all()) == 0

    @mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
    def test_database_callback_checkout_failure_does_not_discard_its_sibling(
        self, prepare, tmp_path, session
    ):
        bundle = _make_bundle(tmp_path)
        bundle.is_initialized = True
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = [bundle]
        requests = [
            DagCallbackRequest(
                filepath="a.py", dag_id="target", bundle_name=bundle.name, bundle_version="v1", run_id=str(i)
            )
            for i in range(2)
        ]
        session.add_all(
            [DbCallbackRequest(callback=request, priority_weight=2 - i) for i, request in enumerate(requests)]
        )
        session.commit()
        prepare.side_effect = [None, bundle]
        manager._add_callbacks_to_queue(manager._fetch_callbacks_from_db(session=session))
        assert prepare.call_count == 2
        assert list(manager._callback_to_execute.values()) == [[requests[1]]]

    @conf_vars(
        {
            ("dag_processor", "max_callbacks_per_loop"): "2",
            ("core", "load_examples"): "False",
        }
    )
    def test_fetch_callbacks_from_database_max_per_loop(self, tmp_path, configure_testing_dag_bundle):
        """Test DagFileProcessorManager.fetch_callbacks method."""
        dag_filepath = TEST_DAG_FOLDER / "test_on_failure_callback_dag.py"

        with create_session() as session:
            for i in range(5):
                callback = DagCallbackRequest(
                    dag_id="test_start_date_scheduling",
                    bundle_name="testing",
                    bundle_version=None,
                    filepath="test_on_failure_callback_dag.py",
                    is_failure_callback=True,
                    run_id=str(i),
                )
                session.add(DbCallbackRequest(callback=callback, priority_weight=i))

        with configure_testing_dag_bundle(dag_filepath):
            manager = DagFileProcessorManager(max_runs=1)

            with create_session() as session:
                manager.run()
                assert len(session.scalars(select(DbCallbackRequest)).all()) == 3

            with create_session() as session:
                manager.run()
                assert len(session.scalars(select(DbCallbackRequest)).all()) == 1

    @conf_vars({("core", "load_examples"): "False"})
    def test_fetch_callbacks_ignores_other_bundles(self, configure_testing_dag_bundle):
        """Ensure callbacks for bundles not owned by current dag processor manager are ignored and not deleted."""

        dag_filepath = TEST_DAG_FOLDER / "test_on_failure_callback_dag.py"

        # Create two callbacks: one for the active 'testing' bundle and one for a different bundle
        matching = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="testing",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="match",
        )
        non_matching = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="other-bundle",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="no-match",
        )

        with create_session() as session:
            session.add(DbCallbackRequest(callback=matching, priority_weight=100))
            session.add(DbCallbackRequest(callback=non_matching, priority_weight=200))

        with configure_testing_dag_bundle(dag_filepath):
            manager = DagFileProcessorManager(max_runs=1)
            manager._dag_bundles = _get_initialized_bundles()

            with create_session() as session:
                callbacks = manager._fetch_callbacks_from_db(session=session)

                # Only the matching callback should be returned
                assert [c.run_id for c in callbacks] == ["match"]

                # The non-matching callback should remain in the DB
                remaining = session.scalars(select(DbCallbackRequest)).all()
                assert len(remaining) == 1
                # Decode remaining request and verify it's for the other bundle
                remaining_req = remaining[0].get_callback_request()
                assert remaining_req.bundle_name == "other-bundle"

    @conf_vars(
        {
            ("dag_processor", "max_callbacks_per_loop"): "2",
            ("core", "load_examples"): "False",
        }
    )
    def test_fetch_callbacks_filters_by_bundle_before_limit(self, configure_testing_dag_bundle):
        dag_filepath = TEST_DAG_FOLDER / "test_on_failure_callback_dag.py"

        matching = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="testing",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="match",
        )
        non_matching_1 = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="other-bundle-a",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="no-match-1",
        )
        non_matching_2 = DagCallbackRequest(
            dag_id="test_start_date_scheduling",
            bundle_name="other-bundle-b",
            bundle_version=None,
            filepath="test_on_failure_callback_dag.py",
            is_failure_callback=True,
            run_id="no-match-2",
        )

        with create_session() as session:
            session.add(DbCallbackRequest(callback=non_matching_1, priority_weight=300))
            session.add(DbCallbackRequest(callback=non_matching_2, priority_weight=200))
            session.add(DbCallbackRequest(callback=matching, priority_weight=100))

        with configure_testing_dag_bundle(dag_filepath):
            manager = DagFileProcessorManager(max_runs=1)
            manager._dag_bundles = _get_initialized_bundles()

            with create_session() as session:
                callbacks = manager._fetch_callbacks_from_db(session=session)

                assert [c.run_id for c in callbacks] == ["match"]

                remaining = session.scalars(select(DbCallbackRequest)).all()
                assert len(remaining) == 2
                assert {callback.bundle_name for callback in remaining} == {
                    "other-bundle-a",
                    "other-bundle-b",
                }

    @mock.patch.object(LateResolvingBundle, "initialize", autospec=True)
    def test_callback_executes_after_bundle_initialization_recovers(self, mock_initialize, tmp_path):
        dag_file = tmp_path / "callback_recovery.py"
        dag_file.write_text(
            textwrap.dedent(
                """
                from pathlib import Path
                from airflow.sdk import DAG

                def on_success(context):
                    Path(__file__).with_suffix(".callback").write_text(context["run_id"])

                dag = DAG("callback_recovery", schedule=None, on_success_callback=on_success)
                """
            )
        )
        bundle = LateResolvingBundle(name="testing", resolved_path=tmp_path)
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = [bundle]
        request = DagCallbackRequest(
            dag_id="callback_recovery",
            run_id="run1",
            filepath=dag_file.name,
            bundle_name=bundle.name,
            bundle_version=None,
            is_failure_callback=False,
        )
        with create_session() as session:
            session.add(DagBundleModel(name=bundle.name))
            session.add(DbCallbackRequest(callback=request, priority_weight=1))

        mock_initialize.side_effect = RuntimeError("Bundle unavailable")
        known_files: dict[str, set[DagFileInfo]] = {}
        manager._refresh_dag_bundles(known_files)
        for _ in range(3):
            assert manager.fetch_callbacks() == []
        mock_initialize.assert_called_once_with(bundle)
        assert not manager._force_refresh_bundles
        with create_session() as session:
            [pending] = session.scalars(select(DbCallbackRequest)).all()
            assert pending.get_callback_request() == request

        mock_initialize.side_effect = BaseDagBundle.initialize
        manager._bundles_last_refreshed = 0
        manager._refresh_dag_bundles(known_files)
        assert bundle.is_initialized
        claimed = manager.fetch_callbacks()
        assert claimed == [request]
        manager._add_callbacks_to_queue(claimed)

        [(file_info, callbacks)] = manager._callback_to_execute.items()
        _parse_file(
            DagFileParseRequest(
                file=str(file_info.absolute_path),
                bundle_path=file_info.bundle_path,
                bundle_name=file_info.bundle_name,
                callback_requests=callbacks,
            ),
            log=structlog.get_logger(),
        )
        assert dag_file.with_suffix(".callback").read_text() == request.run_id
        assert manager.fetch_callbacks() == []
        with create_session() as session:
            assert session.scalars(select(DbCallbackRequest)).all() == []

    @pytest.mark.parametrize("bundle_version", ["", "v1"])
    def test_fetch_pinned_callbacks_waits_for_bundle_initialization(self, tmp_path, bundle_version):
        bundle = LateResolvingBundle(name="testing", resolved_path=tmp_path)
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = [bundle]
        request = DagCallbackRequest(
            dag_id="dag1",
            run_id="run1",
            filepath="dag.py",
            bundle_name=bundle.name,
            bundle_version=bundle_version,
        )
        with create_session() as session:
            session.add(DbCallbackRequest(callback=request, priority_weight=1))

        assert manager.fetch_callbacks() == []
        with create_session() as session:
            [pending] = session.scalars(select(DbCallbackRequest)).all()
            assert pending.get_callback_request() == request

        bundle.initialize()
        assert manager.fetch_callbacks() == [request]
        with create_session() as session:
            assert session.scalars(select(DbCallbackRequest)).all() == []

    @pytest.mark.parametrize("supports_versioning", [False, True])
    @conf_vars({("dag_processor", "max_callbacks_per_loop"): "1"})
    def test_fetch_callbacks_filters_uninitialized_bundles_before_limit(
        self, tmp_path, supports_versioning, caplog
    ):
        unavailable = LateResolvingBundle(name="unavailable", resolved_path=tmp_path)
        unavailable.supports_versioning = supports_versioning
        ready = MagicMock(spec=BaseDagBundle)
        ready.name = "ready"
        ready.supports_versioning = supports_versioning
        ready.is_initialized = True
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = [unavailable, ready]
        requests = [
            DagCallbackRequest(
                dag_id="dag1",
                run_id="run1",
                filepath="dag.py",
                bundle_name=bundle.name,
                bundle_version=None,
            )
            for bundle in (unavailable, ready)
        ]
        with create_session() as session:
            session.add(DbCallbackRequest(callback=requests[0], priority_weight=100))
            session.add(DbCallbackRequest(callback=requests[1], priority_weight=1))

        with caplog.at_level(logging.DEBUG):
            assert manager.fetch_callbacks() == [requests[1]]
        diagnostic = "Skipping callback fetch for uninitialized bundles: ['unavailable']"
        assert {"event": diagnostic, "log_level": "debug"} in caplog
        with create_session() as session:
            [pending] = session.scalars(select(DbCallbackRequest)).all()
            assert pending.get_callback_request() == requests[0]

        unavailable.initialize()
        caplog.clear()
        with caplog.at_level(logging.DEBUG):
            assert manager.fetch_callbacks() == [requests[0]]
        assert not any(
            entry["event"].startswith("Skipping callback fetch for uninitialized bundles:")
            for entry in caplog.entries
        )

    @pytest.fixture
    def api_job(self, session):
        job = Job(job_type="DagProcessorJob", state=JobState.RUNNING, session_id=uuid7())
        session.add_all([job, DagBundleModel(name="bundle")])
        session.commit()
        yield job
        clear_db_dag_parsing_requests()
        clear_db_jobs()

    @pytest.mark.parametrize("kind", ["callbacks", "priority"])
    @pytest.mark.parametrize("retired", [False, True])
    def test_direct_mode_recovers_retired_api_claims_only(self, session, api_job, tmp_path, kind, retired):
        if kind == "callbacks":
            work = DbCallbackRequest(
                priority_weight=1,
                callback=DagCallbackRequest(
                    filepath="a.py", bundle_name="bundle", bundle_version=None, dag_id="dag", run_id="run"
                ),
            )
        else:
            work = DagPriorityParsingRequest(bundle_name="bundle", relative_fileloc="a.py")
        work.processor_job_id = api_job.id
        work.processor_claim_id = uuid7()
        if retired:
            api_job.end_date = timezone.utcnow()
        session.add(work)
        session.commit()
        manager = DagFileProcessorManager(max_runs=1)
        bundle = LocalDagBundle(name="bundle", path=tmp_path)
        bundle.is_initialized = True
        manager._dag_bundles = [bundle]
        result = manager.fetch_callbacks() if kind == "callbacks" else manager.claim_priority_files()
        assert len(result) == int(retired)

    @pytest.mark.backend("postgres", "mysql")
    def test_direct_priority_claim_skips_request_locked_by_api(self, session, api_job, tmp_path):
        work = DagPriorityParsingRequest(bundle_name="bundle", relative_fileloc="a.py")
        session.add(work)
        session.commit()
        key, job_id = work.id, api_job.id
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = [LocalDagBundle(name="bundle", path=tmp_path)]

        with create_session() as claim_session, ThreadPoolExecutor(max_workers=1) as pool:
            claimed = claim_session.scalar(
                select(DagPriorityParsingRequest).where(DagPriorityParsingRequest.id == key).with_for_update()
            )
            claimed.processor_job_id = job_id
            claimed.processor_claim_id = uuid7()
            claim_session.flush()
            direct_claim = pool.submit(manager.claim_priority_files)
            try:
                assert direct_claim.result(timeout=10) == []
            finally:
                claim_session.commit()

        session.expire_all()
        assert session.get(DagPriorityParsingRequest, key).processor_job_id == job_id

    @mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file")
    def test_callback_queue(self, mock_get_logger, configure_testing_dag_bundle):
        mock_logger = MagicMock()
        mock_filehandle = MagicMock()
        mock_get_logger.return_value = [mock_logger, mock_filehandle]

        tmp_path = "/green_eggs/ham"
        with configure_testing_dag_bundle(tmp_path):
            # given
            manager = DagFileProcessorManager(
                max_runs=1,
                processor_timeout=365 * 86_400,
            )
            manager._dag_bundles = _get_initialized_bundles()

            dag1_path = DagFileInfo(
                bundle_name="testing", rel_path=Path("file1.py"), bundle_path=Path(tmp_path)
            )
            dag1_req1 = DagCallbackRequest(
                filepath="file1.py",
                dag_id="dag1",
                run_id="run1",
                is_failure_callback=False,
                bundle_name="testing",
                bundle_version=None,
                msg=None,
            )
            dag1_req2 = DagCallbackRequest(
                filepath="file1.py",
                dag_id="dag1",
                run_id="run1",
                is_failure_callback=False,
                bundle_name="testing",
                bundle_version=None,
                msg=None,
            )

            dag2_path = DagFileInfo(
                bundle_name="testing", rel_path=Path("file2.py"), bundle_path=Path(tmp_path)
            )
            dag2_req1 = DagCallbackRequest(
                filepath="file2.py",
                dag_id="dag2",
                run_id="run1",
                bundle_name=dag2_path.bundle_name,
                bundle_version=None,
                is_failure_callback=False,
                msg=None,
            )

            # when
            manager._add_callbacks_to_queue([dag1_req1, dag2_req1])

            # then - requests should be in manager's queue, with dag2 ahead of dag1 (because it was added last)
            assert manager._file_queue == OrderedDict.fromkeys([dag2_path, dag1_path])
            assert set(manager._callback_to_execute.keys()) == {
                dag1_path,
                dag2_path,
            }
            assert manager._callback_to_execute[dag2_path] == [dag2_req1]

            # update the queue, although the callback is registered
            assert manager._file_queue == OrderedDict.fromkeys([dag2_path, dag1_path])

            # when
            manager._add_callbacks_to_queue([dag1_req2])
            # Since dag1_req2 is same as dag1_req1, we now have 2 items in file_path_queue
            assert manager._file_queue == OrderedDict.fromkeys([dag2_path, dag1_path])
            assert manager._callback_to_execute[dag1_path] == [
                dag1_req1,
                dag1_req2,
            ]

            with mock.patch.object(
                DagFileProcessorProcess, "start", side_effect=lambda *args, **kwargs: self.mock_processor()[0]
            ) as start:
                manager._bundle_parse_sources["testing"] = DagParseSource()
                manager._start_new_processes()
            # Callbacks passed to processor
            assert start.call_args_list == [
                mock.call(
                    id=mock.ANY,
                    path=Path(dag2_path.bundle_path, dag2_path.rel_path),
                    bundle_path=dag2_path.bundle_path,
                    bundle_name="testing",
                    dag_file_rel_path=str(dag2_path.rel_path),
                    callbacks=[dag2_req1],
                    callbacks_require_ack=False,
                    team_name=None,
                    parse_source=DagParseSource.for_callback(None),
                    selector=mock.ANY,
                    logger=mock_logger,
                    logger_filehandle=mock_filehandle,
                    client=mock.ANY,
                    bundle_config=None,
                    importer_registry=None,
                ),
                mock.call(
                    id=mock.ANY,
                    path=Path(dag1_path.bundle_path, dag1_path.rel_path),
                    bundle_path=dag1_path.bundle_path,
                    bundle_name="testing",
                    dag_file_rel_path=str(dag1_path.rel_path),
                    callbacks=[dag1_req1, dag1_req2],
                    callbacks_require_ack=False,
                    team_name=None,
                    parse_source=DagParseSource.for_callback(None),
                    selector=mock.ANY,
                    logger=mock_logger,
                    logger_filehandle=mock_filehandle,
                    client=mock.ANY,
                    bundle_config=None,
                    importer_registry=None,
                ),
            ]
            # And removed from the queue
            assert dag1_path not in manager._callback_to_execute
            assert dag2_path not in manager._callback_to_execute

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_prepare_callback_bundle_initializes_versioned_bundle(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = True
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is bundle
        bundle.initialize.assert_called_once()

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_prepare_callback_bundle_forwards_version_data(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = True
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        version_data = {"schema_version": 1, "files": {"dags/my_dag.py": "ver123"}}
        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            version_data=version_data,
            msg=None,
        )

        manager.prepare_callback_bundle(request)
        mock_bundle_manager.return_value.get_bundle.assert_called_once_with(
            name="testing", version="some_commit_hash", version_data=version_data
        )

    @pytest.mark.parametrize(
        ("supports_versioning", "is_initialized"),
        [
            pytest.param(True, True, id="versioned-and-initialized"),
            pytest.param(False, True, id="non-versioning"),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_prepare_callback_bundle_reuses_loaded_bundle_for_unversioned_request(
        self, mock_bundle_manager, supports_versioning, is_initialized
    ):
        manager = DagFileProcessorManager(max_runs=1)
        loaded = MagicMock(spec=BaseDagBundle)
        loaded.name = "testing"
        loaded.supports_versioning = supports_versioning
        loaded.is_initialized = is_initialized
        manager._dag_bundles = [loaded]

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version=None,
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is loaded
        loaded.initialize.assert_not_called()
        mock_bundle_manager.return_value.get_bundle.assert_not_called()

    @pytest.mark.parametrize("supports_versioning", [True, False])
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_prepare_callback_bundle_does_not_retry_uninitialized_bundle(
        self, mock_bundle_manager, supports_versioning
    ):
        manager = DagFileProcessorManager(max_runs=1)
        loaded = MagicMock(spec=BaseDagBundle)
        loaded.name = "testing"
        loaded.supports_versioning = supports_versioning
        loaded.is_initialized = False
        manager._dag_bundles = [loaded]

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version=None,
            msg=None,
        )

        for _ in range(3):
            assert manager.prepare_callback_bundle(request) is None
        loaded.initialize.assert_not_called()
        mock_bundle_manager.return_value.get_bundle.assert_not_called()
        assert not manager._force_refresh_bundles

    @pytest.mark.parametrize(
        "loaded_bundle_names",
        [
            pytest.param([], id="no-bundle-loaded"),
            pytest.param(["other"], id="other-bundle-loaded"),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_prepare_callback_bundle_skips_unversioned_request_for_unparsed_bundle(
        self, mock_bundle_manager, loaded_bundle_names
    ):
        manager = DagFileProcessorManager(max_runs=1)
        for name in loaded_bundle_names:
            loaded = MagicMock(spec=BaseDagBundle)
            loaded.name = name
            loaded.supports_versioning = True
            loaded.is_initialized = True
            manager._dag_bundles.append(loaded)

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version=None,
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is None
        mock_bundle_manager.return_value.get_bundle.assert_not_called()

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_prepare_callback_bundle_keeps_empty_string_version_pinned(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        loaded = MagicMock(spec=BaseDagBundle)
        loaded.name = "testing"
        loaded.supports_versioning = True
        loaded.is_initialized = True
        manager._dag_bundles = [loaded]

        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = True
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="",
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is bundle
        mock_bundle_manager.return_value.get_bundle.assert_called_once_with(
            name="testing", version="", version_data=None
        )
        bundle.initialize.assert_called_once()

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_prepare_callback_bundle_skips_initialize_for_non_versioning_bundle(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = False
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is bundle
        bundle.initialize.assert_not_called()

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_prepare_callback_bundle_returns_none_when_unconfigured(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        mock_bundle_manager.return_value.get_bundle.side_effect = ValueError("missing bundle")

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is None

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_prepare_callback_bundle_returns_none_when_initialize_fails(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = True
        bundle.initialize.side_effect = RuntimeError("clone failed")
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        assert manager.prepare_callback_bundle(request) is None
        bundle.initialize.assert_called_once()

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_add_callback_queues_file_info_on_success(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = True
        bundle.path = Path("/tmp/bundle")
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        manager._add_callbacks_to_queue([request])

        bundle.initialize.assert_called_once()
        assert manager._callback_to_execute
        [(file_info, requests)] = manager._callback_to_execute.items()
        assert file_info.rel_path == Path("file1.py")
        assert file_info.bundle_name == "testing"
        assert requests == [request]

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_add_callback_skips_when_bundle_init_fails(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.supports_versioning = True
        bundle.initialize.side_effect = Exception("clone failed")
        mock_bundle_manager.return_value.get_bundle.return_value = bundle

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        manager._add_callbacks_to_queue([request])

        bundle.initialize.assert_called_once()
        assert not manager._callback_to_execute

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager", autospec=True)
    def test_add_callback_reuses_loaded_bundle_path_for_unversioned_request(
        self, mock_bundle_manager, tmp_path
    ):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = LateResolvingBundle(name="testing", resolved_path=tmp_path)
        bundle.initialize()
        manager._dag_bundles = [bundle]

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version=None,
            msg=None,
        )

        manager._add_callbacks_to_queue([request])

        mock_bundle_manager.return_value.get_bundle.assert_not_called()
        [(file_info, _)] = manager._callback_to_execute.items()
        assert file_info.bundle_path == tmp_path
        assert file_info in manager._file_queue

    def test_render_log_filename_for_file_whose_bundle_is_not_loaded(self, tmp_path):
        manager = DagFileProcessorManager(max_runs=1, base_log_dir=str(tmp_path))
        dag_file = DagFileInfo(rel_path=Path("file1.py"), bundle_name="testing", bundle_path=tmp_path)

        assert manager._render_log_filename(dag_file).endswith("/testing/file1.py.log")

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_add_callback_skips_when_bundle_unconfigured(self, mock_bundle_manager):
        manager = DagFileProcessorManager(max_runs=1)
        mock_bundle_manager.return_value.get_bundle.side_effect = ValueError("missing bundle")

        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        manager._add_callbacks_to_queue([request])

        assert not manager._callback_to_execute

    @mock.patch.object(DagFileProcessorManager, "_fetch_callbacks_from_db", autospec=True)
    def test_fetch_callbacks_delegates_to_private_method(self, private):
        manager = DagFileProcessorManager(max_runs=1)
        expected: list = [mock.sentinel.callback]
        private.return_value = expected

        assert manager.fetch_callbacks() is expected

        private.assert_called_once_with(manager)

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_reassign_called_once_at_startup_not_on_refresh(self, mock_bundle_manager):
        """
        reassign_dags_with_unconfigured_bundles is called exactly once by
        sync_bundles, not by _refresh_dag_bundles.
        """
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = []

        manager.sync_bundles()
        mock_bundle_manager.return_value.reassign_dags_with_unconfigured_bundles.assert_called_once()

        manager._refresh_dag_bundles(known_files={})
        mock_bundle_manager.return_value.reassign_dags_with_unconfigured_bundles.assert_called_once()

    @mock.patch("airflow.dag_processing.manager.DagBundlesManager")
    def test_reassign_failure_during_startup_is_logged_and_swallowed(self, mock_bundle_manager):
        """A reassignment failure must not crash DFP startup; it is logged and execution continues."""
        manager = DagFileProcessorManager(max_runs=1)
        manager._dag_bundles = []
        manager._log = mock.MagicMock()
        mock_bundle_manager.return_value.reassign_dags_with_unconfigured_bundles.side_effect = RuntimeError(
            "boom"
        )

        manager.sync_bundles()

        manager._log.exception.assert_called_once_with(
            "Failed to reassign Dags with unconfigured bundles during startup"
        )

    @conf_vars({("dag_processor", "bundle_refresh_check_interval"): "0"})
    @pytest.mark.parametrize("bundle_name", ["dags-folder", "custom"])
    @pytest.mark.parametrize("relocate_bundle", [False, True], ids=["same-directory", "moved-directory"])
    def test_removed_legacy_dags_are_deactivated_after_bundle_name_backfill(
        self, session, tmp_path, configure_dag_bundles, bundle_name, relocate_bundle
    ):
        """Removed 2.x files become stale after 0082 assigns a non-null bundle name."""
        old_folder = tmp_path / "old_dags"
        old_folder.mkdir()
        bundle_folder = tmp_path / "new_dags" if relocate_bundle else old_folder
        bundle_folder.mkdir(exist_ok=True)
        removed_file = old_folder / "removed.py"
        removed_file.write_text("from airflow.sdk import DAG\n")
        present_file = bundle_folder / "present.py"
        present_file.write_text("from airflow.sdk import DAG\n")
        removed_file.unlink()

        session.add(DagBundleModel(name="dags-folder"))
        session.flush()
        # 0082 backfills bundle_name; these rows have never been parsed in 3.x.
        session.add_all(
            [
                DagModel(
                    dag_id=dag_id,
                    bundle_name="dags-folder",
                    fileloc=str(file),
                    relative_fileloc=None,
                    last_parsed_time=DEFAULT_DATE,
                    is_stale=False,
                )
                for dag_id, file in [("removed_legacy", removed_file), ("present_legacy", present_file)]
            ]
        )
        session.commit()
        assert session.scalar(select(DagVersion.id).limit(1)) is None

        with configure_dag_bundles({bundle_name: bundle_folder}):
            manager = DagFileProcessorManager(max_runs=1)
            manager.prepare_bundles()
            session.expire_all()
            removed = session.get(DagModel, "removed_legacy")
            assert removed.bundle_name == ("dags-folder" if relocate_bundle else bundle_name)
            assert removed.relative_fileloc == (None if relocate_bundle else "removed.py")
            assert not removed.is_stale

            known_files = {}
            manager._refresh_dag_bundles(known_files)
            cleanup_processor_metadata()

        session.expire_all()
        assert {file.rel_path for file in known_files[bundle_name]} == {Path("present.py")}
        assert session.get(DagModel, "removed_legacy").is_stale
        present = session.get(DagModel, "present_legacy")
        assert not present.is_stale
        assert present.bundle_name == bundle_name
        assert present.relative_fileloc == "present.py"
        assert session.get(DagBundleModel, bundle_name).active
        assert session.scalar(select(DagVersion.id).limit(1)) is None

    @pytest.mark.parametrize(
        "apply_patch",
        [False, True],
        ids=["without_patch", "with_patch"],
    )
    def test_sync_bundles_repairs_legacy_bundle_before_parsing_loop(
        self, apply_patch, session, tmp_path, configure_dag_bundles
    ):
        """DFP initial setup alone re-homes a 2.x->3.x legacy Dag to its configured bundle.

        Window right after ``airflow db migrate`` but before the parsing loop: the ``0082``
        migration left the row with ``bundle_name='dags-folder'`` and NULL ``relative_fileloc``,
        and ``0047`` emptied ``serialized_dag``/``dag_version`` (so the Dag is unserialized and
        ``get_bundle`` -- what the worker calls at run time -- is the probe, not the REST trigger).
        ``sync_bundles()`` runs ``sync_bundles_to_db`` and, on the patched build,
        ``reassign_dags_with_unconfigured_bundles``; without it (reassign mocked off) the row stays
        on the unconfigured ``dags-folder`` and ``get_bundle`` raises. See
        https://github.com/apache/airflow/issues/63323.
        """
        dags_folder = tmp_path / "dags"
        dags_folder.mkdir()
        legacy_file = dags_folder / "af2_upgrade_af3_dag.py"
        legacy_file.write_text("# 2.x dag")

        # State right after the 0082 migration: the ``dags-folder`` row exists in dag_bundle but the
        # operator's bundle is not registered yet (sync_bundles_to_db does that below), and
        # serialized_dag/dag_version are empty (0047 wiped them; setup_method clears them too).
        legacy_default_bundle = DagBundleModel(name="dags-folder")
        legacy_default_bundle.active = True
        session.add(legacy_default_bundle)
        session.flush()
        legacy_dag = DagModel(
            dag_id="legacy_dag",
            bundle_name="dags-folder",
            fileloc=str(legacy_file),
        )
        legacy_dag.relative_fileloc = None
        session.add(legacy_dag)
        session.commit()

        bundle_name = "upgrade_test_dag_bundle"
        with configure_dag_bundles({bundle_name: dags_folder}):
            manager = DagFileProcessorManager(max_runs=1)
            if apply_patch:
                manager.sync_bundles()
            else:
                # Pre-patch sync_bundles ran sync_bundles_to_db only; mocking reassign to a no-op
                # reproduces that build without forking the source under test.
                with mock.patch.object(
                    DagBundlesManager,
                    "reassign_dags_with_unconfigured_bundles",
                    return_value=0,
                ):
                    manager.sync_bundles()

            session.expire_all()
            refreshed = session.get(DagModel, "legacy_dag")

            if apply_patch:
                assert refreshed.bundle_name == bundle_name
                assert refreshed.relative_fileloc == "af2_upgrade_af3_dag.py"
                # The worker can now resolve the bundle: the symptom is gone.
                assert DagBundlesManager().get_bundle(bundle_name).name == bundle_name
            else:
                assert refreshed.bundle_name == "dags-folder"
                assert refreshed.relative_fileloc is None
                # The worker would hit the original incident at run time.
                with pytest.raises(
                    ValueError,
                    match=re.escape("Requested bundle 'dags-folder' is not configured."),
                ):
                    DagBundlesManager().get_bundle(refreshed.bundle_name)

    def test_dag_with_assets(self, session, configure_testing_dag_bundle):
        """'Integration' test to ensure that the assets get parsed and stored correctly for parsed dags."""
        test_dag_path = str(TEST_DAG_FOLDER / "test_assets.py")

        with configure_testing_dag_bundle(test_dag_path):
            manager = DagFileProcessorManager(
                max_runs=1,
                processor_timeout=365 * 86_400,
            )
            manager.run()

        dag_model = session.get(DagModel, ("dag_with_skip_task"))
        assert dag_model.task_outlet_asset_references == [
            TaskOutletAssetReference(asset_id=mock.ANY, dag_id="dag_with_skip_task", task_id="skip_task")
        ]

    def test_bundles_are_refreshed(self):
        """
        Ensure bundles are refreshed by the manager, when necessary.

        - always refresh all bundles when starting the manager
        - refresh if the bundle hasn't been refreshed in the refresh_interval
        - when the latest_version in the db doesn't match the version this manager knows about
        """
        config = [
            {
                "name": "bundleone",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 0},
            },
            {
                "name": "bundletwo",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 300},
            },
        ]

        bundleone = MagicMock()
        bundleone.name = "bundleone"
        bundleone.path = Path("/dev/null")
        bundleone.refresh_interval = 0
        bundleone.get_current_version.return_value = None
        bundletwo = MagicMock()
        bundletwo.name = "bundletwo"
        bundletwo.path = Path("/dev/null")
        bundletwo.refresh_interval = 300
        bundletwo.get_current_version.return_value = None

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()
            with mock.patch("airflow.dag_processing.manager.DagBundlesManager") as mock_bundle_manager:
                mock_bundle_manager.return_value._bundle_config = {"bundleone": None, "bundletwo": None}
                mock_bundle_manager.return_value.get_all_dag_bundles.return_value = [bundleone, bundletwo]
                mock_bundle_manager.return_value.get_bundle_parse_context.return_value = None

                # We should refresh bundleone twice, but bundletwo only once - it has a long refresh_interval
                manager = DagFileProcessorManager(max_runs=2)
                manager.run()
                assert bundleone.refresh.call_count == 2
                bundletwo.refresh.assert_called_once()

                # Now, we should refresh both bundles, regardless of the refresh_interval
                # as we are starting up a fresh manager
                bundleone.reset_mock()
                bundletwo.reset_mock()
                manager = DagFileProcessorManager(max_runs=2)
                manager.run()
                assert bundleone.refresh.call_count == 2
                bundletwo.refresh.assert_called_once()

                # however, if the version doesn't match, we should still refresh
                bundletwo.reset_mock()

                def _update_bundletwo_version():
                    # We will update the bundle version in the db, so the next manager loop
                    # will believe another processor had seen a new version
                    with create_session() as session:
                        bundletwo_model = session.get(DagBundleModel, "bundletwo")
                        bundletwo_model.version = "123"

                bundletwo.refresh.side_effect = _update_bundletwo_version
                manager = DagFileProcessorManager(max_runs=2)
                manager.run()
                assert bundletwo.refresh.call_count == 2

    def test_bundle_refresh_check_interval(self):
        """Ensure dag processor doesn't refresh bundles every loop."""
        config = [
            {
                "name": "bundleone",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 0},
            },
        ]

        bundleone = MagicMock()
        bundleone.name = "bundleone"
        bundleone.path = Path("/dev/null")
        bundleone.refresh_interval = 0
        bundleone.get_current_version.return_value = None

        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): json.dumps(config),
                ("dag_processor", "bundle_refresh_check_interval"): "10",
            }
        ):
            DagBundlesManager().sync_bundles_to_db()
            manager = DagFileProcessorManager(max_runs=2)
            manager._dag_bundles = [bundleone]
            manager._refresh_dag_bundles({})
            assert bundleone.refresh.call_count == 1
            manager._refresh_dag_bundles({})
            assert bundleone.refresh.call_count == 1  # didn't fresh the second time

    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True, return_value=10)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True, return_value=None)
    def test_first_bundle_check_is_due_before_one_interval_has_passed_since_boot(self, get_state, monotonic):
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=60)
        manager._dag_bundles = [self._make_refresh_bundle()]

        manager._refresh_dag_bundles({})

        get_state.assert_called_once_with(manager, "mock_bundle")
        assert manager._bundles_last_refreshed == 10

    @pytest.mark.parametrize("urgent_reason", ["waiting", "forced"])
    @time_machine.travel(DEFAULT_DATE, tick=False)
    @mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "get_bundle_state", autospec=True)
    @mock.patch.object(_StaticBundleLifecycle, "reconcile", autospec=True)
    def test_urgent_bundle_checks_preserve_the_periodic_check_schedule(
        self, reconcile, get_state, monotonic, urgent_reason
    ):
        monotonic.return_value = 100
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=10)
        urgent = self._make_refresh_bundle()
        urgent.name = "urgent"
        regular = self._make_refresh_bundle()
        regular.name = "regular"
        manager._dag_bundles = [urgent, regular]
        for bundle in manager._dag_bundles:
            bundle.refresh_interval = 300
            manager._bundle_versions[bundle.name] = None
            manager._bundle_parse_sources[bundle.name] = DagParseSource()
        active = DagFileInfo(bundle_name=urgent.name, rel_path=Path("active.py"))
        manager._processors[active] = self.mock_processor()[0]
        get_state.return_value = BundleState(last_refreshed=DEFAULT_DATE, version=None)

        manager._refresh_dag_bundles({})

        assert get_state.call_args_list == [mock.call(manager, "urgent"), mock.call(manager, "regular")]
        assert manager._bundles_last_refreshed == 100
        reconcile.assert_called_once_with(manager._bundle_lifecycle, known_files={})
        if urgent_reason == "waiting":
            manager._bundles_waiting_for_refresh.add(urgent.name)
        else:
            manager.request_bundle_refresh(urgent.name)

        for now in (101, 102):
            monotonic.return_value = now
            get_state.reset_mock()
            manager._refresh_dag_bundles({})
            get_state.assert_called_once_with(manager, "urgent")
            assert manager._bundles_last_refreshed == 100
            reconcile.assert_called_once_with(manager._bundle_lifecycle, known_files={})

        monotonic.return_value = 110
        get_state.reset_mock()
        manager._refresh_dag_bundles({})

        assert get_state.call_args_list == [mock.call(manager, "urgent"), mock.call(manager, "regular")]
        assert manager._bundles_last_refreshed == 110
        assert reconcile.call_args_list == [mock.call(manager._bundle_lifecycle, known_files={})] * 2
        urgent.refresh.assert_not_called()
        regular.refresh.assert_not_called()

    @pytest.mark.parametrize(
        (
            "elapsed_time_since_refresh",
            "current_version_matches_db",
            "previously_seen",
            "force_refresh",
            "expected",
        ),
        [
            (10, True, True, False, True),
            (400, True, True, False, False),
            (10, False, True, False, False),
            (10, True, False, False, False),
            (10, True, True, True, False),
        ],
    )
    def test_should_skip_bundle_refresh(
        self,
        elapsed_time_since_refresh,
        current_version_matches_db,
        previously_seen,
        force_refresh,
        expected,
    ):
        manager = DagFileProcessorManager(max_runs=1)
        bundle = MagicMock()
        bundle.name = "bundleone"
        bundle.refresh_interval = 300

        if force_refresh:
            manager._force_refresh_bundles = {"bundleone"}

        should_skip_refresh = manager.should_skip_refresh(
            bundle=bundle,
            elapsed_time_since_refresh=elapsed_time_since_refresh,
            current_version_matches_db=current_version_matches_db,
            previously_seen=previously_seen,
        )

        assert should_skip_refresh is expected

    def test_bundle_force_refresh(self):
        """Ensure the dag processor honors force refreshing a bundle."""
        config = [
            {
                "name": "bundleone",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 0},
            },
        ]

        bundleone = MagicMock()
        bundleone.name = "bundleone"
        bundleone.path = Path("/dev/null")
        bundleone.refresh_interval = 0
        bundleone.get_current_version.return_value = None

        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): json.dumps(config),
                ("dag_processor", "bundle_refresh_check_interval"): "10",
            }
        ):
            DagBundlesManager().sync_bundles_to_db()
            manager = DagFileProcessorManager(max_runs=2)
            manager._dag_bundles = [bundleone]
            manager._refresh_dag_bundles({})
            assert bundleone.refresh.call_count == 1
            manager._force_refresh_bundles = {"bundleone"}
            manager._refresh_dag_bundles({})
            assert bundleone.refresh.call_count == 2  # forced refresh

    def test_bundles_versions_are_stored(self, session):
        config = [
            {
                "name": "bundleone",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 0},
            },
        ]

        mybundle = MagicMock()
        mybundle.name = "bundleone"
        mybundle.path = Path("/dev/null")
        mybundle.refresh_interval = 0
        mybundle.supports_versioning = True
        mybundle.get_current_version.return_value = "123"

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()
            with mock.patch("airflow.dag_processing.manager.DagBundlesManager") as mock_bundle_manager:
                mock_bundle_manager.return_value._bundle_config = {"bundleone": None}
                mock_bundle_manager.return_value.get_all_dag_bundles.return_value = [mybundle]
                mock_bundle_manager.return_value.get_bundle_parse_context.return_value = None
                manager = DagFileProcessorManager(max_runs=1)
                manager.run()

        with create_session() as session:
            model = session.get(DagBundleModel, "bundleone")
            assert model.version == "123"

    def test_non_versioned_bundle_get_version_not_called(self):
        config = [
            {
                "name": "bundleone",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 0},
            },
        ]

        bundleone = MagicMock()
        bundleone.name = "bundleone"
        bundleone.refresh_interval = 0
        bundleone.supports_versioning = False
        bundleone.path = Path("/dev/null")

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()
            with mock.patch("airflow.dag_processing.manager.DagBundlesManager") as mock_bundle_manager:
                mock_bundle_manager.return_value._bundle_config = {"bundleone": None}
                mock_bundle_manager.return_value.get_all_dag_bundles.return_value = [bundleone]
                manager = DagFileProcessorManager(max_runs=1)
                manager.run()

        bundleone.refresh.assert_called_once()
        bundleone.get_current_version.assert_not_called()

    def test_versioned_bundle_get_version_called_once(self):
        """Make sure in a normal "warm" loop, get_current_version is called just once after refresha"""
        config = [
            {
                "name": "bundleone",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": "/dev/null", "refresh_interval": 0},
            },
        ]

        bundleone = MagicMock()
        bundleone.name = "bundleone"
        bundleone.refresh_interval = 0
        bundleone.supports_versioning = True
        bundleone.get_current_version.return_value = "123"
        bundleone.path = Path("/dev/null")

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()
            with mock.patch("airflow.dag_processing.manager.DagBundlesManager") as mock_bundle_manager:
                mock_bundle_manager.return_value._bundle_config = {"bundleone": None}
                mock_bundle_manager.return_value.get_all_dag_bundles.return_value = [bundleone]
                mock_bundle_manager.return_value.get_bundle_parse_context.return_value = None
                manager = DagFileProcessorManager(max_runs=1)
                manager.run()  # run it once to warm up

                # now run it again so we can check we only call get_current_version once
                bundleone.refresh.reset_mock()
                bundleone.get_current_version.reset_mock()
                manager.run()
                bundleone.refresh.assert_called_once()
                bundleone.get_current_version.assert_called_once()

    @pytest.mark.parametrize(
        ("bundle_names", "expected"),
        [
            (None, {"bundle1", "bundle2", "bundle3"}),
            (["bundle1"], {"bundle1"}),
            (["bundle1", "bundle2"], {"bundle1", "bundle2"}),
        ],
    )
    def test_bundle_names_to_parse(self, bundle_names, expected, configure_dag_bundles):
        config = {f"bundle{i}": os.devnull for i in range(1, 4)}
        with configure_dag_bundles(config):
            manager = DagFileProcessorManager(max_runs=1, bundle_names_to_parse=bundle_names)
            manager._run_parsing_loop = MagicMock()
            manager.run()

        bundle_names_being_parsed = {b.name for b in manager._dag_bundles}
        assert bundle_names_being_parsed == expected

    @pytest.mark.parametrize(
        ("api_mode", "bundle_names_to_parse"),
        [
            pytest.param(False, ["ready", "broken"], id="database-explicit"),
            pytest.param(True, ["ready", "broken"], id="api-explicit"),
            pytest.param(True, None, id="api-all-configured"),
        ],
    )
    @conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(
                [
                    {
                        "name": "ready",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {},
                    },
                    {
                        "name": "broken",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": []},
                    },
                ]
            ),
        }
    )
    def test_api_mode_requires_requested_bundles_to_load(self, api_mode, bundle_names_to_parse):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True) if api_mode else None
        manager = create_manager(max_runs=1, bundle_names_to_parse=bundle_names_to_parse, api_client=client)

        if api_mode:
            with pytest.raises(DagBundleLoadError, match="^Could not load requested Dag bundles: broken$"):
                manager.load_dag_bundles()
        else:
            manager.load_dag_bundles()
            assert [bundle.name for bundle in manager._dag_bundles] == ["ready"]

    @conf_vars({("core", "multi_team"): "true"})
    def test_bundles_with_team(self, session):
        team1_name = "test_team1"
        team2_name = "test_team2"

        # Create two teams
        session.add(Team(name=team1_name))
        session.add(Team(name=team2_name))
        session.commit()

        # Associate a dag bundle to a team
        config = [
            {
                "name": "bundle_team",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {},
                "team_name": team1_name,
            },
        ]

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()

        team = session.scalars(select(Team).where(Team.name == team1_name)).one()
        assert len(team.dag_bundles) == 1
        assert team.dag_bundles[0].name == "bundle_team"

        # Change the team ownership
        config = [
            {
                "name": "bundle_team",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {},
                "team_name": team2_name,
            },
        ]

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()

        team1 = session.scalars(select(Team).where(Team.name == team1_name)).one()
        assert len(team1.dag_bundles) == 0
        team2 = session.scalars(select(Team).where(Team.name == team2_name)).one()
        assert len(team2.dag_bundles) == 1
        assert team2.dag_bundles[0].name == "bundle_team"

        # Delete the team ownership
        config = [
            {
                "name": "bundle_team",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {},
            },
        ]

        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps(config)}):
            DagBundlesManager().sync_bundles_to_db()

        team1 = session.scalars(select(Team).where(Team.name == team1_name)).one()
        assert len(team1.dag_bundles) == 0
        team2 = session.scalars(select(Team).where(Team.name == team2_name)).one()
        assert len(team2.dag_bundles) == 0

    @mock.patch.object(DagFileProcessorProcess, "start")
    def test_create_process_passes_bundle_and_team_to_process_start(
        self, mock_process_start, configure_testing_dag_bundle
    ):
        with configure_testing_dag_bundle("/tmp"):
            manager = DagFileProcessorManager(max_runs=1)
            manager._dag_bundles = list(DagBundlesManager().get_all_dag_bundles())

        # Setup test data
        file_info = DagFileInfo(
            bundle_name="testing", rel_path=Path("test_dag.py"), bundle_path=TEST_DAGS_FOLDER
        )

        # Mock the process creation
        mock_process_start.return_value = self.mock_processor()[0]

        manager._create_process(file_info, source=DagParseSource(), team_name="team_alpha")

        mock_process_start.assert_called_once()
        call_kwargs = mock_process_start.call_args.kwargs
        assert call_kwargs["bundle_name"] == "testing"
        assert call_kwargs["team_name"] == "team_alpha"

    @mock.patch("airflow.dag_processing.manager.stats.initialize")
    def test_stats_initialize_called_on_run(self, stats_init_mock, tmp_path, configure_testing_dag_bundle):
        """Test that stats.initialize() is called when DagFileProcessorManager.run() is executed."""
        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            manager.run()

        # Verify stats.initialize was called with the expected configuration parameters
        stats_init_mock.assert_called_once()
        call_kwargs = stats_init_mock.call_args.kwargs
        assert "factory" in call_kwargs

    def test_run_invokes_before_and_after_hooks(self, tmp_path, configure_testing_dag_bundle):
        """`run()` should call `before_run` then `after_run`, even if the loop raises."""
        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            calls: list[str] = []
            with (
                mock.patch.object(manager, "before_run", side_effect=lambda: calls.append("before")),
                mock.patch.object(manager, "after_run", side_effect=lambda: calls.append("after")),
                mock.patch.object(
                    manager,
                    "_run_parsing_loop",
                    side_effect=lambda: calls.append("loop"),
                ),
            ):
                manager.run()
            assert calls == ["before", "loop", "after"]

    def test_after_run_runs_when_parsing_loop_raises(self, tmp_path, configure_testing_dag_bundle):
        """`after_run` must execute even when the parsing loop raises."""
        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            with (
                mock.patch.object(manager, "before_run"),
                mock.patch.object(manager, "after_run") as after_run_mock,
                mock.patch.object(manager, "_run_parsing_loop", side_effect=RuntimeError("boom")),
                pytest.raises(RuntimeError, match="boom"),
            ):
                manager.run()
            after_run_mock.assert_called_once_with()

    def test_exit_signal_wrapped_by_pydantic_still_exits_cleanly(
        self, tmp_path, configure_testing_dag_bundle
    ):
        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            with (
                mock.patch.object(manager, "before_run", autospec=True),
                mock.patch.object(manager, "after_run", autospec=True) as after_run_mock,
                mock.patch.object(
                    manager,
                    "_run_parsing_loop",
                    autospec=True,
                    side_effect=lambda: _serialize_while_exiting(manager),
                ),
                pytest.raises(SystemExit) as exc_info,
            ):
                manager.run()
            assert exc_info.value.code == os.EX_OK
            after_run_mock.assert_called_once_with()

    @mock.patch.object(DagFileProcessorManager, "fetch_callbacks", autospec=True, return_value=[])
    @mock.patch.object(DagFileProcessorManager, "_start_new_processes", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_queue_requested_files_for_parsing", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_refresh_dag_bundles", autospec=True)
    def test_exit_signal_caught_inside_the_loop_starts_no_new_work(
        self, _refresh, _queue, start_new_processes_mock, fetch_callbacks_mock
    ):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        with selectors.DefaultSelector() as selector:
            manager = create_manager(max_runs=2, api_client=client, selector=selector)

            def heartbeat_that_swallows_the_exit():
                with suppress(PydanticSerializationError):
                    _serialize_while_exiting(manager)

            manager.heartbeat = heartbeat_that_swallows_the_exit
            with pytest.raises(SystemExit) as exc_info:
                manager._run_parsing_loop()
        assert exc_info.value.code == os.EX_OK
        start_new_processes_mock.assert_not_called()
        fetch_callbacks_mock.assert_not_called()
        assert manager._num_run == 0

    def test_prepare_server_process_context_can_be_skipped(self, tmp_path, configure_testing_dag_bundle):
        """API-backed subclasses can skip server-context setup without losing selector/stats init."""
        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            with mock.patch.object(manager, "prepare_server_process_context") as server_ctx_mock:
                manager.run()
            server_ctx_mock.assert_called_once_with()
            assert manager.selector is not None

    def test_prepare_bundles_can_be_overridden_without_sync(self, tmp_path, configure_testing_dag_bundle):
        """Subclasses can override `prepare_bundles` to skip `sync_bundles` (AIP-92 seam)."""
        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=1)
            with (
                mock.patch.object(manager, "sync_bundles") as sync_mock,
                mock.patch.object(manager, "prepare_bundles", side_effect=manager.load_dag_bundles),
            ):
                manager.run()
            sync_mock.assert_not_called()
            assert [b.name for b in manager._dag_bundles] == ["testing"]

    @mock.patch("airflow.dag_processing.manager.stats.gauge")
    def test_stats_total_parse_time(self, statsd_gauge_mock, tmp_path, configure_testing_dag_bundle):
        key = "dag_processing.total_parse_time"
        gauge_values = defaultdict(list)
        statsd_gauge_mock.side_effect = lambda name, value: gauge_values[name].append(value)

        dag_path = tmp_path / "temp_dag.py"
        dag_code = textwrap.dedent(
            """
            from airflow import DAG
            dag = DAG(dag_id='temp_dag')
            """
        )
        dag_path.write_text(dag_code)

        with configure_testing_dag_bundle(tmp_path):
            manager = DagFileProcessorManager(max_runs=0)

            for _ in range(3):
                manager.max_runs += 1
                manager.run()

                assert key in gauge_values
                assert len(gauge_values[key]) == 1
                assert gauge_values[key][0] >= 1e-4

                dag_path.touch()  # make the loop run faster
                gauge_values.clear()

    # --- get_bundle_state / update_bundle_state ---

    def test_get_bundle_state_returns_none_for_missing_bundle(self):
        manager = DagFileProcessorManager(max_runs=1)
        assert manager.get_bundle_state("nonexistent_bundle") is None

    def test_get_bundle_state_returns_correct_state(self, session):
        bundle_name = "test_state_bundle"
        refreshed_at = timezone.datetime(2024, 1, 15, 12, 0, 0)
        model = DagBundleModel(name=bundle_name, version="v1")
        model.last_refreshed = refreshed_at
        session.add(model)
        session.commit()

        manager = DagFileProcessorManager(max_runs=1)
        state = manager.get_bundle_state(bundle_name)

        assert state == BundleState(last_refreshed=refreshed_at, version="v1")

    def test_get_bundle_state_reads_latest_database_values(self, session):
        bundle_name = "test_fresh_state_bundle"
        initial_refreshed_at = timezone.datetime(2024, 1, 15, 12, 0, 0)
        refreshed_at = timezone.datetime(2024, 1, 16, 12, 0, 0)
        model = DagBundleModel(name=bundle_name, version="old")
        model.last_refreshed = initial_refreshed_at
        session.add(model)
        session.commit()

        manager = DagFileProcessorManager(max_runs=1)
        state = manager.get_bundle_state(bundle_name, session=session)

        assert state == BundleState(last_refreshed=initial_refreshed_at, version="old")

        with create_session(scoped=False) as update_session:
            update_model = update_session.get(DagBundleModel, bundle_name)
            assert update_model is not None
            update_model.last_refreshed = refreshed_at
            update_model.version = "fresh"

        # End the read transaction started by the first get_bundle_state() call so we don't keep
        # reading a stale snapshot on backends like SQLite.
        session.commit()

        state = manager.get_bundle_state(bundle_name, session=session)

        assert state == BundleState(last_refreshed=refreshed_at, version="fresh")

    def test_get_bundle_state_null_fields(self, session):
        bundle_name = "test_null_state_bundle"
        session.add(DagBundleModel(name=bundle_name))
        session.commit()

        manager = DagFileProcessorManager(max_runs=1)
        state = manager.get_bundle_state(bundle_name)

        assert state == BundleState(last_refreshed=None, version=None)

    def test_update_bundle_state_sets_last_refreshed(self, session):
        bundle_name = "test_update_bundle"
        session.add(DagBundleModel(name=bundle_name))
        session.commit()

        refreshed_at = timezone.datetime(2024, 6, 1, 8, 0, 0)
        manager = DagFileProcessorManager(max_runs=1)
        manager.update_bundle_state(bundle_name, last_refreshed=refreshed_at, version=None)

        session.expire_all()
        model = session.get(DagBundleModel, bundle_name)
        assert model.last_refreshed == refreshed_at
        assert model.version is None

    def test_update_bundle_state_sets_version(self, session):
        bundle_name = "test_update_version_bundle"
        session.add(DagBundleModel(name=bundle_name))
        session.commit()

        refreshed_at = timezone.datetime(2024, 6, 1, 8, 0, 0)
        manager = DagFileProcessorManager(max_runs=1)
        manager.update_bundle_state(bundle_name, last_refreshed=refreshed_at, version="abc123")

        session.expire_all()
        model = session.get(DagBundleModel, bundle_name)
        assert model.last_refreshed == refreshed_at
        assert model.version == "abc123"

    def test_update_bundle_state_does_not_overwrite_version_when_none(self, session):
        bundle_name = "test_preserve_version_bundle"
        session.add(DagBundleModel(name=bundle_name, version="keep_me"))
        session.commit()

        refreshed_at = timezone.datetime(2024, 6, 1, 8, 0, 0)
        manager = DagFileProcessorManager(max_runs=1)
        manager.update_bundle_state(bundle_name, last_refreshed=refreshed_at, version=None)

        session.expire_all()
        model = session.get(DagBundleModel, bundle_name)
        assert model.last_refreshed == refreshed_at
        assert model.version == "keep_me"

    def _make_refresh_bundle(self, *, supports_versioning=False, current_version=None):
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.name = "mock_bundle"
        bundle.refresh_interval = 0
        bundle.supports_versioning = supports_versioning
        bundle.refresh_changes_source = True
        bundle.is_initialized = True
        bundle.path = Path("/dev/null")
        bundle.get_current_version.return_value = current_version
        return bundle

    def _refresh_with_mocked_state(self, manager, bundles, initial_state, *, force=False, find_files=None):
        """Refresh bundles with mocked state and return the get/update mocks for assertions."""
        manager._dag_bundles = bundles
        manager._force_refresh_bundles = {bundle.name for bundle in bundles} if force else set()
        mock_get = mock.patch.object(manager, "get_bundle_state", autospec=True, return_value=initial_state)
        mock_update = mock.patch.object(manager, "update_bundle_state", autospec=True)
        get_catalog = mock.create_autospec(DagProcessorAPIClient, instance=True).get_bundles
        get_catalog.return_value = [
            DagBundleStateResponse(
                name=bundle.name,
                last_refreshed=initial_state.last_refreshed,
                version=initial_state.version,
                revision=initial_state.revision,
                team_name=None,
            )
            for bundle in bundles
        ]
        mock_catalog = (
            mock.patch.object(manager.api_client, "get_bundles", new=get_catalog)
            if manager.api_client is not None
            else nullcontext()
        )
        with (
            mock_catalog,
            mock_get as patched_get,
            mock_update as patched_update,
            mock.patch.object(
                manager,
                "_find_files_in_bundle",
                autospec=True,
                return_value=DagBundleDiscoveryResult(files=set(), failed_sources=frozenset()),
                side_effect=find_files,
            ),
            mock.patch.object(manager, "deactivate_deleted_dags", autospec=True),
            mock.patch.object(manager, "clear_orphaned_import_errors", autospec=True),
            mock.patch.object(manager, "handle_removed_files", autospec=True),
            mock.patch.object(manager, "_resort_file_queue", autospec=True),
            mock.patch.object(manager, "_add_new_files_to_queue", autospec=True),
        ):
            manager._refresh_dag_bundles({})
        return patched_get, patched_update

    def test_refresh_dag_bundles_non_versioned_calls_update_bundle_state(self):
        """Non-versioned bundle: update_bundle_state called with version=None."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(supports_versioning=False)

        mock_get, mock_update = self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version=None)
        )

        mock_get.assert_called_once_with("mock_bundle")
        mock_update.assert_called_once_with("mock_bundle", last_refreshed=mock.ANY, version=None)
        assert manager._bundle_versions["mock_bundle"] is None

    def test_refresh_dag_bundles_clears_team_name_cache(self):
        manager = DagFileProcessorManager(max_runs=1)
        manager._bundle_name_to_team_name = {"stale_bundle": "old_team"}
        bundle = self._make_refresh_bundle(supports_versioning=False)

        self._refresh_with_mocked_state(manager, [bundle], BundleState(last_refreshed=None, version=None))

        assert manager._bundle_name_to_team_name == {}

    def test_refresh_dag_bundles_versioned_version_changed_calls_update_bundle_state(self):
        """Versioned bundle with new version: update_bundle_state called with the new version."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v2")
        # Pre-populate _bundle_versions so previously_seen=True and current DB version differs
        manager._bundle_versions["mock_bundle"] = "v1"

        mock_get, mock_update = self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1")
        )

        mock_get.assert_called_once_with("mock_bundle")
        mock_update.assert_called_once_with("mock_bundle", last_refreshed=mock.ANY, version="v2")
        assert manager._bundle_versions["mock_bundle"] == "v2"

    def test_refresh_dag_bundles_versioned_version_unchanged_calls_update_bundle_state(self):
        """Versioned bundle with unchanged version: update_bundle_state called with version=None."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        # Pre-populate _bundle_versions so previously_seen=True and version matches
        manager._bundle_versions["mock_bundle"] = "v1"

        mock_get, mock_update = self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1")
        )

        mock_get.assert_called_once_with("mock_bundle")
        # version=None because version did not change — last_refreshed still updated
        mock_update.assert_called_once_with("mock_bundle", last_refreshed=mock.ANY, version=None)
        # _bundle_versions NOT updated for unchanged-version early-continue path
        assert manager._bundle_versions["mock_bundle"] == "v1"

    def test_refresh_dag_bundles_versioned_version_unchanged_persist_failure(self):
        """Short-circuit path: if update_bundle_state raises, the bundle is skipped without
        populating known_files (version didn't change, so no file scanning needed)."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        manager._bundle_versions["mock_bundle"] = "v1"
        manager._dag_bundles = [bundle]
        manager._force_refresh_bundles = set()

        known_files: dict[str, set[DagFileInfo]] = {}
        with (
            mock.patch.object(
                manager, "get_bundle_state", return_value=BundleState(last_refreshed=None, version="v1")
            ),
            mock.patch.object(manager, "update_bundle_state", side_effect=Exception("DB error")),
            mock.patch.object(
                manager,
                "_find_files_in_bundle",
                return_value=DagBundleDiscoveryResult(files=set(), failed_sources=frozenset()),
            ) as mock_find,
            mock.patch.object(manager, "deactivate_deleted_dags"),
            mock.patch.object(manager, "clear_orphaned_import_errors"),
            mock.patch.object(manager, "handle_removed_files"),
            mock.patch.object(manager, "_resort_file_queue"),
            mock.patch.object(manager, "_add_new_files_to_queue"),
        ):
            manager._refresh_dag_bundles(known_files)

        bundle.refresh.assert_called_once()
        # Short-circuit continues to next bundle — no file scanning
        mock_find.assert_not_called()
        assert "mock_bundle" not in known_files
        # _bundle_versions unchanged
        assert manager._bundle_versions["mock_bundle"] == "v1"

    def test_refresh_dag_bundles_versioned_first_seen_skips_short_circuit(self):
        """Versioned bundle seen for the first time: short-circuit is skipped even if versions match.

        previously_seen=False means ``previously_seen and ...`` is False, so the bundle always
        goes through the full update path on first encounter regardless of version equality.
        """
        manager = DagFileProcessorManager(max_runs=1)
        # current_version matches what's already in the DB state
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        # _bundle_versions is empty → previously_seen=False

        mock_get, mock_update = self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="v1")
        )

        mock_get.assert_called_once_with("mock_bundle")
        # full update called with the actual version, not short-circuited to version=None
        mock_update.assert_called_once_with("mock_bundle", last_refreshed=mock.ANY, version="v1")
        assert manager._bundle_versions["mock_bundle"] == "v1"

    def test_refresh_dag_bundles_get_bundle_state_failure_skips_bundle(self):
        """A failure in get_bundle_state() logs and skips the bundle without aborting the loop."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle()
        manager._dag_bundles = [bundle]

        with mock.patch.object(manager, "get_bundle_state", side_effect=Exception("API error")):
            manager._refresh_dag_bundles({})

        bundle.refresh.assert_not_called()

    def test_refresh_dag_bundles_initialize_non_airflow_exception_skips_bundle(self):
        """
        A bundle whose initialize() raises a non AirflowException must be skipped, not
        left to propagate and abort refresh for every other bundle.
        """
        manager = DagFileProcessorManager(max_runs=1)
        failing_bundle = self._make_refresh_bundle()
        failing_bundle.name = "failing_bundle"
        failing_bundle.is_initialized = False
        failing_bundle.initialize.side_effect = FileNotFoundError("Repository path not found")

        healthy_bundle = self._make_refresh_bundle()
        healthy_bundle.name = "healthy_bundle"

        manager._dag_bundles = [failing_bundle, healthy_bundle]
        self._refresh_with_mocked_state(
            manager, manager._dag_bundles, BundleState(last_refreshed=None, version=None)
        )

        healthy_bundle.refresh.assert_called_once()

    def test_refresh_dag_bundles_update_bundle_state_failure_still_scans_files(self):
        """A failure in update_bundle_state() logs but does not skip file scanning.

        The bundle was already refreshed, so known_files must still be populated to prevent
        the end-of-method cleanup from treating the bundle's files as removed.
        """
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle()
        manager._dag_bundles = [bundle]

        known_files: dict[str, set[DagFileInfo]] = {}
        with (
            mock.patch.object(
                manager, "get_bundle_state", return_value=BundleState(last_refreshed=None, version=None)
            ),
            mock.patch.object(manager, "update_bundle_state", side_effect=Exception("API error")),
            mock.patch.object(
                manager,
                "_find_files_in_bundle",
                return_value=DagBundleDiscoveryResult(files=set(), failed_sources=frozenset()),
            ),
            mock.patch.object(manager, "deactivate_deleted_dags"),
            mock.patch.object(manager, "clear_orphaned_import_errors"),
            mock.patch.object(manager, "handle_removed_files"),
            mock.patch.object(manager, "_resort_file_queue"),
            mock.patch.object(manager, "_add_new_files_to_queue"),
        ):
            manager._refresh_dag_bundles(known_files)

        bundle.refresh.assert_called_once()
        # known_files must be populated so cleanup doesn't purge this bundle's files
        assert "mock_bundle" in known_files
        # _bundle_versions must NOT advance — DB still holds the old version, so the next
        # iteration will see a version mismatch and re-refresh rather than skip incorrectly
        assert "mock_bundle" not in manager._bundle_versions

    def test_refresh_dag_bundles_discovery_failure_keeps_known_files_and_dags(self):
        """A failed listing keeps the bundle's known files and does not deactivate its Dags."""
        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle()
        manager._dag_bundles = [bundle]
        known = {DagFileInfo(bundle_name="mock_bundle", rel_path=Path("dag.py"), bundle_path=bundle.path)}
        known_files = {"mock_bundle": known}

        with (
            mock.patch.object(
                manager, "get_bundle_state", return_value=BundleState(last_refreshed=None, version=None)
            ),
            mock.patch.object(manager, "update_bundle_state"),
            mock.patch.object(manager, "_find_files_in_bundle", side_effect=OSError("listing failed")),
            mock.patch.object(manager, "deactivate_deleted_dags", autospec=True) as mock_deactivate,
            mock.patch.object(manager, "clear_orphaned_import_errors", autospec=True) as mock_clear,
            mock.patch.object(manager, "handle_removed_files"),
            mock.patch.object(manager, "_resort_file_queue"),
            mock.patch.object(manager, "_add_new_files_to_queue"),
        ):
            manager._refresh_dag_bundles(known_files)

        mock_deactivate.assert_not_called()
        mock_clear.assert_not_called()
        assert known_files == {"mock_bundle": known}

    def test_refresh_dag_bundles_discovery_failure_lists_again_on_next_refresh(self):
        """A failed listing must not advance the bundle version, or the next refresh skips the bundle."""
        manager = DagFileProcessorManager(max_runs=1, bundle_refresh_check_interval=0)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v2")
        manager._dag_bundles = [bundle]
        manager._bundle_versions["mock_bundle"] = "v1"
        found = {DagFileInfo(bundle_name="mock_bundle", rel_path=Path("dag.py"), bundle_path=bundle.path)}

        with (
            mock.patch.object(
                manager, "get_bundle_state", return_value=BundleState(last_refreshed=None, version="v1")
            ),
            mock.patch.object(manager, "update_bundle_state") as mock_update,
            mock.patch.object(
                manager,
                "_find_files_in_bundle",
                side_effect=[
                    OSError("listing failed"),
                    DagBundleDiscoveryResult(files=found, failed_sources=frozenset()),
                ],
            ) as mock_find,
            mock.patch.object(manager, "deactivate_deleted_dags"),
            mock.patch.object(manager, "clear_orphaned_import_errors"),
            mock.patch.object(manager, "handle_removed_files"),
            mock.patch.object(manager, "_resort_file_queue"),
            mock.patch.object(manager, "_add_new_files_to_queue"),
        ):
            manager._refresh_dag_bundles({})
            mock_update.assert_not_called()
            assert manager._bundle_versions["mock_bundle"] == "v1"

            known_files: dict[str, set[DagFileInfo]] = {}
            manager._refresh_dag_bundles(known_files)

        assert mock_find.call_count == 2
        assert known_files == {"mock_bundle": found}
        assert manager._bundle_versions["mock_bundle"] == "v2"

    @mock.patch.object(DagFileProcessorManager, "warm_importers", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_symlink_latest_log_directory", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "prepare_bundles", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "register_exit_signals", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "prepare_process_context", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "prepare_server_process_context", autospec=True)
    @mock.patch("airflow.dag_processing.manager.gc", autospec=True)
    def test_before_run_heartbeats_before_bundle_setup_and_warms_before_freezing(
        self, mock_gc, server_context, process_context, exit_signals, mock_prepare, symlink, mock_warm
    ):
        calls = MagicMock()
        manager = DagFileProcessorManager(max_runs=1, heartbeat=calls.heartbeat)
        calls.attach_mock(mock_gc.freeze, "freeze")
        calls.attach_mock(mock_prepare, "prepare_bundles")
        calls.attach_mock(mock_warm, "warm_importers")

        manager.before_run()

        assert calls.mock_calls == [
            mock.call.heartbeat(),
            mock.call.prepare_bundles(manager),
            mock.call.warm_importers(manager),
            mock.call.freeze(),
        ]

    @mock.patch("airflow.dag_processing.manager.get_importer_registry", autospec=True)
    def test_warm_importers_heartbeats_before_each_bundle(self, mock_get_registry):
        calls = MagicMock()
        manager = DagFileProcessorManager(max_runs=1, heartbeat=calls.heartbeat)
        first, second = MagicMock(spec=BaseDagBundle), MagicMock(spec=BaseDagBundle)
        first.name, second.name = "first", "second"
        manager._dag_bundles = [first, second]
        mock_get_registry.side_effect = lambda name: getattr(calls, name)

        manager.warm_importers()

        assert calls.mock_calls == [
            mock.call.heartbeat(),
            mock.call.first.warm_importers(),
            mock.call.heartbeat(),
            mock.call.second.warm_importers(),
        ]

    @mock.patch("airflow.dag_processing.manager.get_importer_registry", autospec=True)
    def test_warm_importers_failure_does_not_stop_other_bundles(self, mock_get_registry, caplog):
        manager = DagFileProcessorManager(max_runs=1)
        broken, healthy = MagicMock(spec=BaseDagBundle), MagicMock(spec=BaseDagBundle)
        broken.name, healthy.name = "broken", "healthy"
        manager._dag_bundles = [broken, healthy]
        registries = {name: MagicMock(spec=DagImporterRegistry) for name in ("broken", "healthy")}
        registries["broken"].warm_importers.side_effect = ImportError("no module")
        mock_get_registry.side_effect = registries.__getitem__

        manager.warm_importers()

        registries["healthy"].warm_importers.assert_called_once_with()
        assert {"event": "Error loading Dag importers for bundle broken", "log_level": "error"} in caplog

    def test_unpack_bundle_version_with_bundle_version_dataclass(self):
        from airflow.dag_processing.bundles.base import BundleVersion, unpack_bundle_version

        bundle = mock.MagicMock()
        bundle.supports_versioning = True
        result = BundleVersion(version="sha256abc", data={"schema_version": 1, "files": {}})
        version, data = unpack_bundle_version(result, bundle)
        assert version == "sha256abc"
        assert data == {"schema_version": 1, "files": {}}

    def test_unpack_bundle_version_with_none(self):
        from airflow.dag_processing.bundles.base import unpack_bundle_version

        bundle = mock.MagicMock()
        bundle.supports_versioning = True
        version, data = unpack_bundle_version(None, bundle)
        assert version is None
        assert data is None

    def test_unpack_bundle_version_with_legacy_string(self):
        from airflow.dag_processing.bundles.base import unpack_bundle_version

        bundle = mock.MagicMock()
        bundle.name = "test_bundle"
        bundle.supports_versioning = True
        with pytest.warns(DeprecationWarning, match="plain string"):
            version, data = unpack_bundle_version("v1.0", bundle)
        assert version == "v1.0"
        assert data is None

    def test_unpack_bundle_version_with_string_non_versioned_bundle(self):
        """Non-versioned bundles returning a string should not emit a warning."""
        from airflow.dag_processing.bundles.base import unpack_bundle_version

        bundle = mock.MagicMock()
        bundle.name = "local_bundle"
        bundle.supports_versioning = False
        import warnings as w

        with w.catch_warnings():
            w.simplefilter("error")
            version, data = unpack_bundle_version("v1.0", bundle)
        assert version == "v1.0"
        assert data is None

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_bundle_version_data_stored_after_refresh(self, session):
        """Keep the local source metadata independently of its persisted bundle state."""
        from airflow.dag_processing.bundles.base import BundleVersion

        manager = DagFileProcessorManager(max_runs=1)
        bundle = self._make_refresh_bundle(supports_versioning=True, current_version="v1")
        # Override get_current_version to return BundleVersion with data
        test_data = {"schema_version": 1, "files": {"dag.py": "ver123"}}
        bundle.get_current_version = mock.MagicMock(
            return_value=BundleVersion(version="newhash", data=test_data)
        )
        # Pre-populate so previously_seen=True and version differs
        manager._bundle_versions["mock_bundle"] = "oldhash"

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version="oldhash")
        )

        test_data["files"]["dag.py"] = "changed"
        assert manager._bundle_versions["mock_bundle"] == "newhash"
        assert manager._bundle_parse_sources["mock_bundle"].version_data == {
            "schema_version": 1,
            "files": {"dag.py": "ver123"},
        }

    # --- statement budget ---
    #
    # A change that adds round trips to persistence has to move a number here and account for it in
    # review. The per-call counts are calibrated against Postgres and marked for it, since statement
    # counts differ by dialect; the sweep test measures both of its prices, so it runs anywhere.

    def _ready_processor(self, manager, rel_path: str, dag_dir: Path, dag_ids: list[str]):
        """Register a finished parse of ``rel_path``, with its Dags backed by a real file."""
        file = DagFileInfo(bundle_name="testing", rel_path=Path(rel_path), bundle_path=dag_dir)
        manager._file_stats.setdefault(file, DagFileStat())
        processor, _ = self.mock_processor(start_time=time.monotonic() - 1)
        processor.had_callbacks = False
        processor.parsing_result = DagFileParsingResult(
            fileloc=str(dag_dir / rel_path),
            serialized_dags=_make_serialized_dags(dag_dir / rel_path, dag_ids, rel_path),
        )
        manager._processors[file] = processor
        return file

    @staticmethod
    def _measure_persistence_call(
        session, dags: list[LazyDeserializedDAG], counted: list[LazyDeserializedDAG], rel_path: str
    ) -> Counter[tuple[str, str]]:
        """Count one steady-state call: the first pass inserts the rows, the counted pass re-persists."""
        files_parsed = {("testing", rel_path)}
        errors: dict = {}

        update_dag_parsing_results_in_db(
            "testing", None, dags, errors, 0.1, set(), session=session, files_parsed=files_parsed
        )
        session.commit()
        assert not errors, f"fixture Dags must serialize cleanly: {errors}"

        with _count_statements(session) as counts:
            update_dag_parsing_results_in_db(
                "testing", None, counted, errors, 0.1, set(), session=session, files_parsed=files_parsed
            )
            session.flush()
        return counts

    def _measure_sweep(self, session, tmp_path: Path, n_files: int, name: str, dags_per_file: int = 1) -> int:
        """Count a steady-state sweep through ``_collect_results``."""
        manager = DagFileProcessorManager(max_runs=1)
        manager._bundle_versions["testing"] = None
        sweep_dir = tmp_path / name
        sweep_dir.mkdir()

        def register():
            for i in range(n_files):
                self._ready_processor(
                    manager, f"file_{i}.py", sweep_dir, [f"dag_{i}_{d}" for d in range(dags_per_file)]
                )

        register()
        manager._collect_results()

        # Collecting consumed the processors, so register a second set for the counted sweep.
        register()
        with _count_statements(session) as counts:
            manager._collect_results()
        return sum(counts.values())

    @staticmethod
    def _measure_import_error_call(session, rel_path: str) -> Counter[tuple[str, str]]:
        """Count one steady-state call for a file that fails to parse with its error already recorded."""
        files_parsed = {("testing", rel_path)}
        recorded = {("testing", rel_path): "boom"}
        update_dag_parsing_results_in_db(
            "testing", None, [], recorded, 0.1, set(), session=session, files_parsed=files_parsed
        )
        session.commit()

        again = {("testing", rel_path): "boom again"}
        with _count_statements(session) as counts:
            update_dag_parsing_results_in_db(
                "testing", None, [], again, 0.1, set(), session=session, files_parsed=files_parsed
            )
            session.flush()
        return counts

    @pytest.mark.backend("postgres")
    @pytest.mark.parametrize("n_dags", [1, 5])
    @pytest.mark.parametrize(
        ("rewrite", "per_dag"),
        [
            pytest.param(False, UNCHANGED_PER_DAG, id="unchanged"),
            pytest.param(True, REWRITE_PER_DAG, id="rewrite"),
        ],
    )
    def test_persisting_one_file_stays_within_its_statement_budget(
        self, rewrite, per_dag, n_dags, session, testing_dag_bundle, tmp_path
    ):
        """What one file's parse result costs to persist, unchanged and rewritten."""
        rel_path = "budget_dags.py"
        dag_ids = [f"budget_dag_{i}" for i in range(n_dags)]
        dags = _make_serialized_dags(tmp_path / rel_path, dag_ids, rel_path)
        # A moved hash is what sends the call down the write path; the update interval only gates how
        # soon it can get there.
        counted = (
            _make_serialized_dags(tmp_path / rel_path, dag_ids, rel_path, n_tasks=2) if rewrite else dags
        )

        with conf_vars({("core", "min_serialized_dag_update_interval"): "0" if rewrite else "30"}):
            counts = self._measure_persistence_call(session, dags, counted, rel_path)

        expected = FIXED_PER_CALL + n_dags * per_dag
        total = sum(counts.values())
        assert total == expected, (
            f"a {n_dags}-Dag file costs {total} statements, expected {expected} "
            f"({FIXED_PER_CALL} per call + {per_dag} per Dag).\n{_statement_breakdown(counts)}"
        )

    @pytest.mark.backend("postgres")
    def test_a_file_reporting_an_import_error_stays_within_its_budget(
        self, session, testing_dag_bundle, tmp_path
    ):
        """
        The path a clean parse skips: a file that looks up the errors already recorded for it.

        Not comparable to ``FIXED_PER_CALL``, which is priced with Dags to write; this file has none.
        """
        counts = self._measure_import_error_call(session, "broken.py")

        total = sum(counts.values())
        assert total == IMPORT_ERROR_PER_CALL, (
            f"a file reporting one import error costs {total}, expected {IMPORT_ERROR_PER_CALL}."
            f"\n{_statement_breakdown(counts)}"
        )

    def test_a_sweep_pays_the_fixed_cost_once_per_call(self, session, testing_dag_bundle, tmp_path):
        """
        How a sweep scales with the number of persistence calls it takes.

        Batching a sweep into one call moves ``SWEEP_CALLS`` to 1. Both prices are measured here, so
        the assertion holds on any backend.
        """
        one_dag = self._measure_sweep(session, tmp_path, 1, "one")
        two_dags = self._measure_sweep(session, tmp_path, 1, "two", dags_per_file=2)
        per_dag = two_dags - one_dag
        fixed = one_dag - per_dag

        sweep = self._measure_sweep(session, tmp_path, SWEEP_FILES, "sweep")

        expected = SWEEP_CALLS * fixed + SWEEP_FILES * per_dag
        assert sweep == expected, (
            f"a {SWEEP_FILES}-file sweep costs {sweep} statements, expected {expected} "
            f"({SWEEP_CALLS} x {fixed} fixed + {SWEEP_FILES} x {per_dag} per Dag)."
        )

    @pytest.mark.parametrize(("publication_fails", "expected_num_dags"), [(False, 0), (True, 2)])
    @mock.patch.object(DagFileProcessorManager, "persist_parsing_result", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_api_publication_uses_dispatch_identity_without_local_persistence(
        self, create, persist, session, publication_fails, expected_num_dags
    ):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        manager._bundle_parse_sources["testing"] = DagParseSource(bundle_version="v1")
        file = _get_file_infos(["dag.py"])[0]
        manager._file_stats[file] = DagFileStat(num_dags=2)
        manager._file_queue[file] = None
        proc, read_end = self.mock_processor()
        proc.had_callbacks = False
        proc.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        self._configure_mock_processes(create, proc)
        if publication_fails:
            client.publish_parse_result.side_effect = RuntimeError("publication failed")
        try:
            manager._start_new_processes()
            manager.handle_parsing_result(file, proc, session=session)
            client.publish_parse_result.assert_not_called()
            manager._publish_pending_results()
            body = client.publish_parse_result.call_args.args[0]
            assert body.attempt_id == proc.id
            assert body.dispatch_sequence == proc.dispatch_sequence == 1
            assert body.bundle_version == "v1"
            assert body.relative_fileloc == "dag.py"
            assert body.serialized_dags == []
            assert manager._file_stats[file].run_count == 1
            assert manager._file_stats[file].num_dags == expected_num_dags
            persist.assert_not_called()
        finally:
            read_end.close()
            proc.close()

    def test_api_publication_reports_a_result_the_api_would_refuse(self, session):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        file = _get_file_infos(["dag.py"])[0]
        dag = SdkDAG("published", schedule=None)
        dag.fileloc = "/worker/dag.py"
        dag.relative_fileloc = "dag.py"
        # Mutating the set skips the SDK's constructor check, so only the API model rejects the tag.
        dag.tags.add("x" * 101)
        revision = uuid7()
        proc, read_end = self.mock_processor()
        proc.had_callbacks = False
        proc.dispatch_sequence = 1
        proc.parse_source = DagParseSource(bundle_version="v1", bundle_revision=revision)
        proc.parsing_result = DagFileParsingResult(
            fileloc=dag.fileloc, serialized_dags=[LazyDeserializedDAG.from_dag(dag)]
        )
        try:
            manager.handle_parsing_result(file, proc, session=session)
            manager._publish_pending_results()
        finally:
            read_end.close()
            proc.close()

        report = client.publish_parse_result.call_args.args[0]
        assert report.serialized_dags == []
        assert (report.bundle_version, report.bundle_revision) == ("v1", revision)
        assert report.import_errors == {
            "dag.py": "The parsing result was not published: it is not a valid Dag publication "
            "(Value error, Dag tags must be strings of at most 100 characters)."
        }
        assert manager._file_stats[file].import_errors == 1
        assert not manager._pending_publications

    @pytest.mark.parametrize("source_available", [True, False])
    def test_api_publication_carries_diagnostics_and_explicit_source_availability(self, source_available):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        file = _get_file_infos(["dag.py"])[0]
        dag = SdkDAG("published", schedule=None)
        dag.fileloc = "/worker/dag.py"
        dag.relative_fileloc = "dag.py"
        proc, read_end = self.mock_processor()
        proc.dispatch_sequence = 1
        warning = {"dag_id": dag.dag_id, "warning_type": "python:deprecated", "message": "warning"}
        unserialized_warning = {"dag_id": "failed", "warning_type": "python:deprecated", "message": "warning"}
        proc.parsing_result = DagFileParsingResult(
            fileloc=dag.fileloc,
            serialized_dags=[LazyDeserializedDAG.from_dag(dag)],
            warnings=[warning, unserialized_warning],
            parsed_definitions=["dag.py"],
            import_errors={"dag.py": "import error"},
            dag_source_codes={dag.dag_id: DagSourceCode(source_code="captured", language="python")}
            if source_available
            else {},
        )
        try:
            body = manager._build_parse_result(file, proc, 0.5)
            assert [published.model_dump() for published in body.warnings] == [warning]
            assert body.import_errors == {"dag.py": "import error"}
            assert body.parsed_definitions == ["dag.py"]
            assert body.source_codes[body.dag_source_indexes[dag.dag_id]].source_code == (
                "captured" if source_available else None
            )
        finally:
            read_end.close()
            proc.close()

    @pytest.mark.parametrize("with_valid_member", [True, False], ids=["beside-valid-member", "only-member"])
    def test_api_publication_drops_container_members_with_unrepresentable_paths(
        self, with_valid_member, caplog
    ):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        file = _get_file_infos(["archive.zip"])[0]
        invalid_location = r"archive.zip/sub\invalid.py"
        invalid_error_location = r"archive.zip/sub\broken.py"
        locations = ["archive.zip/valid.py", invalid_location] if with_valid_member else [invalid_location]
        dags = []
        for index, location in enumerate(locations):
            dag = SdkDAG(f"dag_{index}", schedule=None)
            dag.fileloc = f"/worker/{location}"
            dag.relative_fileloc = location
            dags.append(dag)
        import_errors = {invalid_error_location: "import error"}
        if with_valid_member:
            import_errors["archive.zip/broken.py"] = "import error"
        proc, read_end = self.mock_processor()
        proc.dispatch_sequence = 1
        proc.parsing_result = DagFileParsingResult(
            fileloc="/worker/archive.zip",
            serialized_dags=[LazyDeserializedDAG.from_dag(dag) for dag in dags],
            warnings=[
                {"dag_id": dag.dag_id, "warning_type": "python:deprecated", "message": "warning"}
                for dag in dags
            ],
            parsed_definitions=locations,
            import_errors=import_errors,
            dag_source_codes={
                dag.dag_id: DagSourceCode(source_code=dag.dag_id, language="python") for dag in dags
            },
        )
        try:
            body = manager._build_parse_result(file, proc, 0.5)
        finally:
            read_end.close()
            proc.close()

        published = ["dag_0"] if with_valid_member else []
        assert [dag["dag"]["dag_id"] for dag in body.serialized_dags] == published
        assert body.parsed_definitions == locations[:-1]
        assert body.import_errors == ({"archive.zip/broken.py": "import error"} if with_valid_member else {})
        assert [warning.dag_id for warning in body.warnings] == published
        assert [source.source_code for source in body.source_codes] == published
        assert {
            "event": "Not publishing definitions with an unrepresentable API path",
            "relative_fileloc": "archive.zip",
            "locations": [invalid_error_location, invalid_location],
        } in caplog

    @pytest.mark.parametrize("different_language", [False, True])
    def test_api_publication_deduplicates_factory_source(self, different_language):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        file = _get_file_infos(["factory.py"])[0]
        source_text = "#" * (42 * 1024)
        dags = []
        sources = {}
        for index in range(400):
            dag = SdkDAG(f"factory_{index}", schedule=None)
            dag.fileloc = "/worker/factory.py"
            dag.relative_fileloc = "factory.py"
            dags.append(LazyDeserializedDAG.from_dag(dag))
            sources[dag.dag_id] = DagSourceCode(
                source_code=source_text, language="sql" if different_language and index == 0 else "python"
            )
        proc, read_end = self.mock_processor()
        proc.dispatch_sequence = 1
        proc.parsing_result = DagFileParsingResult(
            fileloc="/worker/factory.py", serialized_dags=dags, dag_source_codes=sources
        )
        try:
            body = manager._build_parse_result(file, proc, 0.5)
        finally:
            read_end.close()
            proc.close()

        assert len(source_text.encode()) * len(dags) > MAX_PUBLICATION_BYTES
        assert len(body.model_dump_json().encode()) < MAX_PUBLICATION_BYTES
        assert len(body.source_codes) == (2 if different_language else 1)
        assert set(body.dag_source_indexes) == set(sources)
        for dag_id, source in sources.items():
            published = body.source_codes[body.dag_source_indexes[dag_id]]
            assert (published.source_code, published.language) == (source.source_code, source.language)

    @conf_vars({("workers", "execution_api_retries"): "1"})
    @pytest.mark.parametrize("failure", [413, 422, 403, 500, "timeout"])
    def test_rejected_publication_preserves_previous_success_stats(self, time_machine, failure):
        time_machine.move_to("2026-10-05T12:00:00Z", tick=False)
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        request = httpx2.Request("POST", "http://api/jobs/1/parse-results")
        client.publish_parse_result.side_effect = (
            httpx2.ReadTimeout("Lost response", request=request)
            if failure == "timeout"
            else httpx2.HTTPStatusError("Rejected", request=request, response=httpx2.Response(failure))
        )
        manager = create_manager(max_runs=1, api_client=client)
        file = _get_file_infos(["dag.py"])[0]
        previous = timezone.utcnow() - timedelta(seconds=manager.stale_dag_threshold + 1)
        manager._file_stats[file] = DagFileStat(num_dags=1, last_finish_time=previous)
        dag = SdkDAG("published", schedule=None)
        dag.fileloc = "/worker/dag.py"
        dag.relative_fileloc = "dag.py"
        proc, read_end = self.mock_processor()
        proc.dispatch_sequence = 1
        proc.parsing_result = DagFileParsingResult(
            fileloc=dag.fileloc, serialized_dags=[LazyDeserializedDAG.from_dag(dag)]
        )
        try:
            manager.handle_parsing_result(file, proc)
            manager._publish_pending_results()
            assert manager._file_stats[file].last_finish_time == previous
            assert manager._file_stats[file].num_dags == 1
            assert manager.processed_recently(timezone.utcnow(), file)
            assert not manager._pending_publications
        finally:
            read_end.close()
            proc.close()

    @pytest.mark.parametrize("status_code", [None, 408, 429])
    def test_publication_retries_leave_the_loop_responsive(self, mocker, status_code):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        error = (
            httpx2.ReadTimeout("Lost acknowledgment")
            if status_code is None
            else make_status_error(status_code)
        )
        client.publish_parse_result.side_effect = [error, None, None]
        heartbeat_observations = []
        with selectors.DefaultSelector() as selector:
            manager = create_manager(
                max_runs=1,
                api_client=client,
                selector=selector,
                heartbeat=lambda: heartbeat_observations.append(client.publish_parse_result.call_count),
            )
            for method in (
                "_refresh_dag_bundles",
                "_queue_requested_files_for_parsing",
                "_scan_stale_dags",
                "_cleanup_stale_bundle_versions",
                "print_stats",
            ):
                mocker.patch.object(DagFileProcessorManager, method, autospec=True)
            mocker.patch.object(DagFileProcessorManager, "fetch_callbacks", autospec=True, return_value=[])
            for file in _get_file_infos(["a.py", "b.py"]):
                proc, read_end = self.mock_processor()
                proc.dispatch_sequence = 1
                proc.parsing_result = DagFileParsingResult(fileloc=str(file.rel_path), serialized_dags=[])
                try:
                    manager.handle_parsing_result(file, proc)
                finally:
                    read_end.close()
                    proc.close()
            assert not manager.max_runs_reached()
            manager._run_parsing_loop()
        calls = client.publish_parse_result.call_args_list
        assert [call.args[0].relative_fileloc for call in calls] == ["a.py", "b.py", "a.py"]
        assert calls[0].args[0] is calls[2].args[0]
        assert {0, 1}.issubset(heartbeat_observations)
        assert not manager._pending_publications
        assert all(stat.run_count == 1 for stat in manager._file_stats.values())

    @pytest.mark.parametrize("change", ["refresh", "delete"])
    def test_pending_publication_is_discarded_when_source_changes(self, change):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        file = _get_file_infos(["dag.py"])[0]
        proc, read_end = self.mock_processor()
        proc.dispatch_sequence = 1
        proc.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        try:
            manager.handle_parsing_result(file, proc)
            if change == "refresh":
                manager._invalidate_bundle_parse_source("testing")
            else:
                manager.remove_orphaned_file_stats(present=set())
            manager._publish_pending_results()
            client.publish_parse_result.assert_not_called()
            assert not manager._pending_publications
            assert list(manager._file_queue) == ([file] if change == "refresh" else [])
        finally:
            read_end.close()
            proc.close()

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_pending_publications_bound_admission_and_prevent_reimports(self, create):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client, parallelism=1)
        manager._file_parsing_sort_mode = "alphabetical"
        file, other = _get_file_infos(["dag.py", "other.py"])
        proc, read_end = self.mock_processor()
        proc.dispatch_sequence = 1
        proc.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        manager._bundle_parse_sources["testing"] = DagParseSource()
        try:
            manager.handle_parsing_result(file, proc)
            manager.prepare_file_queue(known_files={"testing": {file, other}})
            assert list(manager._file_queue) == [other]
            manager._start_new_processes()
            create.assert_not_called()
            assert list(manager._file_queue) == [other]
            manager._parallelism = 2
            manager._file_queue = OrderedDict.fromkeys([file])
            manager._start_new_processes()
            create.assert_not_called()
        finally:
            read_end.close()
            proc.close()

    def test_requested_work_is_readmitted_ahead_of_queued_files(self):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        requested = DagFileInfo(bundle_name="testing", rel_path=Path("requested.py"))
        parked = DagFileInfo(bundle_name="testing", rel_path=Path("parked.py"))
        queued = DagFileInfo(bundle_name="other", rel_path=Path("queued.py"))
        _claim_priority_parse(manager, requested)
        manager._files_awaiting_source = dict.fromkeys([parked, requested])
        manager._file_queue[queued] = None
        manager._bundle_parse_sources["testing"] = DagParseSource()

        manager._readmit_files_with_source()

        assert list(manager._file_queue) == [requested, parked, queued]

    @mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
    def test_requested_file_still_parsing_stays_ahead_of_the_queue(self, create):
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(max_runs=1, api_client=client)
        manager._parallelism = 2
        requested, other, later = _get_file_infos(["requested.py", "other.py", "later.py"])
        _claim_priority_parse(manager, requested)
        manager._bundle_parse_sources["testing"] = DagParseSource()
        manager._processors[requested] = self.mock_processor()[0]
        manager._file_queue = OrderedDict.fromkeys([requested, other, later])
        self._configure_mock_processes(create, self.mock_processor()[0])

        manager._start_new_processes()

        assert other in manager._processors
        assert list(manager._file_queue) == [requested, later]

    @mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
    def test_queuing_a_callback_heartbeats_before_preparing_its_bundle(self, mock_prepare_callback_bundle):
        events = []
        manager = DagFileProcessorManager(max_runs=1)
        manager.heartbeat = lambda: events.append("heartbeat")
        mock_prepare_callback_bundle.side_effect = lambda manager, request: events.append("prepare")
        request = DagCallbackRequest(
            filepath="file1.py",
            dag_id="dag1",
            run_id="run1",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="some_commit_hash",
            msg=None,
        )

        manager._add_callbacks_to_queue([request])

        assert events == ["heartbeat", "prepare"]

    @pytest.mark.parametrize(
        ("durations", "expected"),
        [
            pytest.param([0.3, 0.3, 0.3], ["request", "request", "request"], id="fast-handlers"),
            pytest.param([0.3, 5, 0.3], ["request", "request", "heartbeat", "request"], id="slow-handler"),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.time", autospec=True)
    def test_servicing_sockets_heartbeats_once_handlers_take_a_second(self, clock, durations, expected):
        clock.monotonic.return_value = 100.0
        events = []
        manager = DagFileProcessorManager(max_runs=1)
        manager.heartbeat = lambda: events.append("heartbeat")

        def make_handler(duration):
            def handle_request(sock):
                events.append("request")
                clock.monotonic.return_value += duration
                return True

            return handle_request

        manager.selector = mock.create_autospec(selectors.BaseSelector, instance=True)
        manager.selector.select.return_value = [
            (
                selectors.SelectorKey(
                    fd, fd, selectors.EVENT_READ, (make_handler(duration), mock.Mock(spec=lambda sock: None))
                ),
                None,
            )
            for fd, duration in enumerate(durations)
        ]

        manager._service_processor_sockets(timeout=0)

        assert events == expected

    @mock.patch("airflow.dag_processing.manager.time", autospec=True)
    @mock.patch.object(DagFileProcessorManager, "_get_observed_filelocs", autospec=True)
    def test_listing_the_api_cannot_accept_releases_priority_capacity(self, observed, clock):
        clock.monotonic.return_value = 100
        observed.return_value = {f"{index}.py" for index in range(100001)}
        client = mock.create_autospec(DagProcessorAPIClient, instance=True)
        manager = create_manager(
            max_runs=1, api_client=client, parallelism=1, bundle_refresh_check_interval=0
        )
        bundle = self._make_refresh_bundle()
        bundle.refresh_interval = 3600
        work = make_work(bundle_name=bundle.name, relative_fileloc="a.py")
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
            work=work, inventory_sequence=1
        )
        manager._bundles_waiting_for_refresh.add(bundle.name)
        manager._bundle_versions[bundle.name] = "previous"

        self._refresh_with_mocked_state(
            manager, [bundle], BundleState(last_refreshed=None, version=None), force=True
        )

        bundle.refresh.assert_called_once()
        client.publish_inventory.assert_not_called()
        assert bundle.name not in manager._bundle_parse_sources
        assert bundle.name not in manager._pending_inventories
        assert manager._bundle_versions[bundle.name] == "previous"
        assert not manager._force_refresh_bundles
        assert not manager._bundles_waiting_for_refresh
        assert not get_api_work_source(manager)._priority_claims
        assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]
        manager.work_source.flush()
        client.claim_work.return_value = []
        manager.claim_priority_files()
        client.claim_work.assert_called_once_with("priority", [], 1)

        observed.return_value = set()
        client.publish_inventory.return_value.revision = uuid7()
        clock.monotonic.return_value += bundle.refresh_interval
        self._refresh_with_mocked_state(manager, [bundle], BundleState(last_refreshed=None, version=None))
        assert bundle.name in manager._bundle_parse_sources
        assert manager._bundle_versions[bundle.name] is None
        assert not manager._pending_inventories

    def test_refresh_dag_bundles_heartbeats_before_each_bundle_operation(self):
        events = []
        manager = DagFileProcessorManager(max_runs=1)
        manager.heartbeat = lambda: events.append("heartbeat")
        manager._dag_bundles = []
        for name, initialized in (("first", False), ("second", True)):
            bundle = self._make_refresh_bundle()
            bundle.name = name
            bundle.is_initialized = initialized
            bundle.initialize.side_effect = lambda name=name: events.append(f"initialize {name}")
            bundle.refresh.side_effect = lambda name=name: events.append(f"refresh {name}")
            manager._dag_bundles.append(bundle)

        def find_files(bundle):
            events.append(f"list {bundle.name}")
            return DagBundleDiscoveryResult(files=set(), failed_sources=frozenset())

        self._refresh_with_mocked_state(
            manager,
            manager._dag_bundles,
            BundleState(last_refreshed=None, version=None),
            find_files=find_files,
        )

        assert events == [
            *("heartbeat", "initialize first", "heartbeat", "refresh first", "heartbeat", "list first"),
            *("heartbeat", "refresh second", "heartbeat", "list second"),
        ]


class TestMultiTeamMetrics:
    """Tests for team_name tag on dag processing metrics in multi-team mode."""

    def mock_processor(self, start_time: float | None = None) -> DagFileProcessorProcess:
        proc = MagicMock()
        proc.wait.return_value = 0
        read_end, write_end = socketpair()
        ret = DagFileProcessorProcess(
            process_log=MagicMock(),
            id=uuid7(),
            pid=1234,
            process=proc,
            stdin=write_end,
            logger_filehandle=MagicMock(),
            client=MagicMock(),
            bundle_name="testing",
            dag_file_rel_path="test_dag.py",
        )
        if start_time:
            ret.start_time = start_time
        ret._open_sockets.clear()
        return ret

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names",
        autospec=True,
        return_value={"testing": "team_alpha"},
    )
    @mock.patch("airflow.dag_processing.manager.stats.incr", autospec=True)
    def test_results_discarded_on_refresh_includes_team_name(self, incr, get_team_names):
        manager = DagFileProcessorManager(max_runs=1)
        file = _get_file_infos(["dag.py"])[0]
        processor = self.mock_processor()
        processor.parsing_result = DagFileParsingResult(fileloc="dag.py", serialized_dags=[])
        manager._bundle_refresh_generations["testing"] = 1

        manager.handle_parsing_result(file, processor)

        incr.assert_called_once_with(
            "dag_processing.results_discarded_on_refresh",
            tags={"bundle_name": "testing", "team_name": "team_alpha"},
        )

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names", return_value={"testing": "team_alpha"}
    )
    @mock.patch("airflow.dag_processing.manager.stats.gauge")
    def test_log_file_processing_stats_includes_team_name(self, mock_gauge, mock_get_team_name):
        manager = DagFileProcessorManager(max_runs=1)
        dag_file = DagFileInfo(
            bundle_name="testing",
            rel_path=Path("dag_file.py"),
            bundle_path=TEST_DAGS_FOLDER,
        )
        manager._file_stats[dag_file] = DagFileStat(
            last_finish_time=timezone.utcnow() - timedelta(seconds=5),
        )

        manager._log_file_processing_stats({"testing": {dag_file}})

        mock_gauge.assert_any_call(
            "dag_processing.last_run.seconds_ago",
            mock.ANY,
            tags={
                "file_path": "dag_file.py",
                "bundle_name": "testing",
                "file_name": "dag_file",
                "team_name": "team_alpha",
            },
        )

    @conf_vars({("core", "multi_team"): "false"})
    @mock.patch("airflow.dag_processing.manager.DagBundleModel.get_team_names")
    @mock.patch("airflow.dag_processing.manager.stats.gauge")
    def test_log_file_processing_stats_omits_team_name_when_not_multi_team(
        self, mock_gauge, mock_get_team_name
    ):
        manager = DagFileProcessorManager(max_runs=1)
        dag_file = DagFileInfo(
            bundle_name="testing",
            rel_path=Path("dag_file.py"),
            bundle_path=TEST_DAGS_FOLDER,
        )
        manager._file_stats[dag_file] = DagFileStat(
            last_finish_time=timezone.utcnow() - timedelta(seconds=5),
        )

        manager._log_file_processing_stats({"testing": {dag_file}})

        mock_get_team_name.assert_not_called()
        mock_gauge.assert_any_call(
            "dag_processing.last_run.seconds_ago",
            mock.ANY,
            tags={
                "file_path": "dag_file.py",
                "bundle_name": "testing",
                "file_name": "dag_file",
            },
        )

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names", return_value={"testing": "team_alpha"}
    )
    @mock.patch("airflow.dag_processing.manager.stats.incr")
    def test_start_new_processes_includes_team_name(self, mock_incr, mock_get_team_name):
        manager = DagFileProcessorManager(max_runs=1)
        manager._bundle_parse_sources["testing"] = DagParseSource()
        dag_file = DagFileInfo(
            bundle_name="testing",
            rel_path=Path("dag_file.py"),
            bundle_path=TEST_DAGS_FOLDER,
        )
        manager._file_queue[dag_file] = None
        manager._create_process = MagicMock(return_value=self.mock_processor())

        manager._start_new_processes()

        mock_incr.assert_any_call(
            "dag_processing.processes",
            tags={
                "file_path": "dag_file.py",
                "bundle_name": "testing",
                "action": "start",
                "team_name": "team_alpha",
            },
        )

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names", return_value={"testing": "team_alpha"}
    )
    @mock.patch("airflow.dag_processing.manager.stats.incr")
    @mock.patch("airflow.dag_processing.manager.stats.decr")
    def test_kill_timed_out_processors_includes_team_name(self, mock_decr, mock_incr, mock_get_team_name):
        manager = DagFileProcessorManager(max_runs=1, processor_timeout=5)
        start_time = time.monotonic() - manager.processor_timeout - 1
        processor = self.mock_processor(start_time=start_time)
        dag_file = DagFileInfo(
            bundle_name="testing", rel_path=Path("dag_file.py"), bundle_path=TEST_DAGS_FOLDER
        )
        manager._processors = {dag_file: processor}

        with mock.patch.object(type(processor), "kill"):
            manager._kill_timed_out_processors()

        mock_decr.assert_called_once_with(
            "dag_processing.processes",
            tags={
                "file_path": "dag_file.py",
                "bundle_name": "testing",
                "action": "timeout",
                "team_name": "team_alpha",
            },
        )
        mock_incr.assert_any_call(
            "dag_processing.processor_timeouts",
            tags={"file_path": "dag_file.py", "bundle_name": "testing", "team_name": "team_alpha"},
        )

    @conf_vars({("core", "multi_team"): "true"})
    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names", return_value={"testing": "team_alpha"}
    )
    @mock.patch("airflow.dag_processing.manager.stats.timing")
    def test_process_parse_results_includes_team_name(self, mock_timing, mock_get_team_name):
        from airflow.dag_processing.manager import process_parse_results

        result = DagFileParsingResult(fileloc="/tmp/dag.py", serialized_dags=[])
        process_parse_results(
            run_duration=1.5,
            finish_time=timezone.utcnow(),
            run_count=0,
            bundle_name="testing",
            parsing_result=result,
            relative_fileloc="dag.py",
            team_name="team_alpha",
        )

        mock_timing.assert_called_once_with(
            "dag_processing.last_duration",
            timedelta(seconds=1.5),
            tags={"bundle_name": "testing", "file_name": "dag", "team_name": "team_alpha"},
        )

    @conf_vars({("core", "multi_team"): "false"})
    @mock.patch("airflow.dag_processing.manager.stats.timing")
    def test_process_parse_results_omits_team_name_when_none(self, mock_timing):
        from airflow.dag_processing.manager import process_parse_results

        result = DagFileParsingResult(fileloc="/tmp/dag.py", serialized_dags=[])
        process_parse_results(
            run_duration=1.5,
            finish_time=timezone.utcnow(),
            run_count=0,
            bundle_name="testing",
            parsing_result=result,
            relative_fileloc="dag.py",
            team_name=None,
        )

        mock_timing.assert_called_once_with(
            "dag_processing.last_duration",
            timedelta(seconds=1.5),
            tags={"bundle_name": "testing", "file_name": "dag"},
        )

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "expected_tags"),
        [
            pytest.param(
                True,
                "team_alpha",
                {
                    "file_path": "dag_file.py",
                    "bundle_name": "testing",
                    "action": "stop",
                    "team_name": "team_alpha",
                },
                id="with_team",
            ),
            pytest.param(
                False,
                None,
                {"file_path": "dag_file.py", "bundle_name": "testing", "action": "stop"},
                id="without_team",
            ),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.stats.decr")
    def test_terminate_orphan_processes_includes_team_name(
        self, mock_decr, multi_team, team_name, expected_tags
    ):
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = multi_team
        dag_file = DagFileInfo(
            bundle_name="testing", rel_path=Path("dag_file.py"), bundle_path=TEST_DAGS_FOLDER
        )
        processor = self.mock_processor()
        manager._processors = {dag_file: processor}

        with (
            mock.patch(
                "airflow.dag_processing.manager.DagBundleModel.get_team_names",
                return_value={"testing": team_name},
            ),
            mock.patch.object(type(processor), "kill"),
        ):
            # Empty "present" set means the file is orphaned, so its processor is stopped.
            manager.terminate_orphan_processes(present=set())

        mock_decr.assert_called_once_with("dag_processing.processes", tags=expected_tags)

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "expected_tags"),
        [
            pytest.param(
                True,
                "team_alpha",
                {
                    "file_path": "dag_file.py",
                    "bundle_name": "testing",
                    "action": "terminate",
                    "team_name": "team_alpha",
                },
                id="with_team",
            ),
            pytest.param(
                False,
                None,
                {"file_path": "dag_file.py", "bundle_name": "testing", "action": "terminate"},
                id="without_team",
            ),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.stats.decr")
    def test_terminate_includes_team_name(self, mock_decr, multi_team, team_name, expected_tags):
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = multi_team
        dag_file = DagFileInfo(
            bundle_name="testing", rel_path=Path("dag_file.py"), bundle_path=TEST_DAGS_FOLDER
        )
        processor = self.mock_processor()
        manager._processors = {dag_file: processor}

        with (
            mock.patch(
                "airflow.dag_processing.manager.DagBundleModel.get_team_names",
                return_value={"testing": team_name},
            ),
            mock.patch.object(type(processor), "kill"),
        ):
            manager.terminate()

        mock_decr.assert_called_once_with("dag_processing.processes", tags=expected_tags)

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "expected_tags"),
        [
            pytest.param(
                True,
                "team_alpha",
                {
                    "file_path": "a.py",
                    "bundle_name": "testing",
                    "action": "finish",
                    "team_name": "team_alpha",
                },
                id="with_team",
            ),
            pytest.param(
                False,
                None,
                {"file_path": "a.py", "bundle_name": "testing", "action": "finish"},
                id="without_team",
            ),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.DagBundleModel.get_team_names")
    @mock.patch("airflow.dag_processing.manager.stats.decr")
    def test_collect_results_includes_team_name(
        self, mock_decr, mock_get_team_names, multi_team, team_name, expected_tags
    ):
        mock_get_team_names.return_value = {"testing": team_name}
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = multi_team
        file = DagFileInfo(bundle_name="testing", rel_path=Path("a.py"), bundle_path=TEST_DAGS_FOLDER)
        manager._file_stats[file] = DagFileStat()
        processor = self.mock_processor(start_time=time.monotonic() - 1)
        processor.had_callbacks = True
        manager._processors[file] = processor

        manager._collect_results()

        assert file not in manager._processors
        mock_decr.assert_called_once_with("dag_processing.processes", tags=expected_tags)

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param("team_alpha", {"team_name": "team_alpha"}, id="with_team"),
            pytest.param(None, {}, id="without_team"),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.stats.incr")
    def test_process_parse_results_callback_only_count_includes_team_name(
        self, mock_incr, team_name, expected_tags
    ):
        from airflow.dag_processing.manager import process_parse_results

        process_parse_results(
            run_duration=1.5,
            finish_time=timezone.utcnow(),
            run_count=0,
            bundle_name="testing",
            parsing_result=None,
            is_callback_only=True,
            relative_fileloc="dag.py",
            team_name=team_name,
        )

        mock_incr.assert_called_once_with("dag_processing.callback_only_count", tags=expected_tags)

    @pytest.mark.parametrize(
        ("multi_team", "team_name", "expected_tags"),
        [
            pytest.param(True, "team_alpha", {"team_name": "team_alpha"}, id="with_team"),
            pytest.param(False, None, {}, id="without_team"),
        ],
    )
    @mock.patch("airflow.dag_processing.manager.stats.incr")
    def test_add_callback_to_queue_includes_team_name(self, mock_incr, multi_team, team_name, expected_tags):
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = multi_team
        request = DagCallbackRequest(
            filepath="test_dag.py", dag_id="test", run_id="run", bundle_name="testing", bundle_version=None
        )
        bundle = MagicMock(path=TEST_DAGS_FOLDER)

        with (
            mock.patch.object(manager, "prepare_callback_bundle", return_value=bundle),
            mock.patch.object(manager, "_add_files_to_queue"),
            mock.patch(
                "airflow.dag_processing.manager.DagBundleModel.get_team_names",
                return_value={"testing": team_name},
            ),
        ):
            manager._add_callbacks_to_queue([request])

        mock_incr.assert_called_once_with("dag_processing.other_callback_count", tags=expected_tags)

    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names",
        return_value={"bundle_a": "team_alpha"},
    )
    def test_get_team_name_caches_lookup(self, mock_get_team_names):
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = True

        assert manager._get_team_name("bundle_a") == "team_alpha"
        assert manager._get_team_name("bundle_a") == "team_alpha"
        assert manager._get_team_name("bundle_a") == "team_alpha"

        mock_get_team_names.assert_called_once()

    @mock.patch(
        "airflow.dag_processing.manager.DagBundleModel.get_team_names",
        return_value={"bundle_a": "team_alpha", "bundle_b": "team_alpha"},
    )
    def test_get_team_names_batches_and_caches(self, mock_get_team_names):
        manager = DagFileProcessorManager(max_runs=1)
        manager._multi_team = True

        manager._get_team_names({"bundle_a", "bundle_b"})
        manager._get_team_names({"bundle_a", "bundle_b"})

        # Two bundles resolved in a single batched query; the repeat call is served from cache.
        mock_get_team_names.assert_called_once()
        assert manager._bundle_name_to_team_name == {"bundle_a": "team_alpha", "bundle_b": "team_alpha"}


def test_normalized_file_path_for_stats_does_not_warn(caplog):
    """
    rel_path always contains "/" for any nested DAG file, so normalizing it for stats
    always requires substitution -- this must not log a warning on every DAG file, every
    processing cycle.
    """
    dag_file_info = DagFileInfo(
        bundle_name="testing", bundle_path=TEST_DAGS_FOLDER, rel_path=Path("dags/test/test_dag.py")
    )

    with caplog.at_level(logging.WARNING, logger="airflow._shared.observability.metrics.stats"):
        result = dag_file_info.normalized_file_path_for_stats

    assert result == "dags_test_test_dag.py"
    assert caplog.entries == []


API_CLIENT_BUNDLES = [
    {
        "name": name,
        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
        "kwargs": {"path": "/"},
    }
    for name in ("bundle_a", "bundle_b")
]


def _read_bundle_connection() -> None:
    Connection.get("bundle_conn")


class TestDagFileProcessorManagerWithAPIClient:
    """With an API client, bundle code resolves its connections through it, for the bundle it belongs to."""

    @pytest.fixture
    def api_requests(self) -> list[httpx2.Request]:
        return []

    @pytest.fixture
    def api_client(self, tmp_path, api_requests, make_registration_response):
        token_file = tmp_path / "processor.jwt"
        token_file.write_text("session-token")

        def handle(request: httpx2.Request) -> httpx2.Response:
            api_requests.append(request)
            if request.url.path.endswith("/jobs"):
                return make_registration_response()
            if request.url.path.endswith("/bundles"):
                return httpx2.Response(
                    200,
                    json=[
                        {
                            "name": bundle["name"],
                            "version": None,
                            "last_refreshed": None,
                            "revision": None,
                            "team_name": None,
                        }
                        for bundle in API_CLIENT_BUNDLES
                    ],
                )
            return httpx2.Response(
                200,
                json={
                    "conn_id": "bundle_conn",
                    "conn_type": "http",
                    "host": None,
                    "schema": None,
                    "login": None,
                    "password": None,
                    "port": None,
                    "extra": None,
                },
            )

        with DagProcessorAPIClient(
            base_url="http://api/execution/",
            token_file=token_file,
            hostname="processor-1",
            transport=httpx2.MockTransport(handle),
        ) as client:
            client.register_job()
            yield client

    @pytest.fixture
    def make_manager(self, api_client):
        managers = []

        def make(**kwargs) -> DagFileProcessorManager:
            manager = create_manager(max_runs=1, api_client=api_client, **kwargs)
            manager.prepare_api_secrets_context(api_client)
            managers.append(manager)
            return manager

        yield make
        for manager in managers:
            manager.after_run()

    @pytest.fixture(autouse=True)
    def restore_process_context(self):
        # Starting an API-mode manager sets _AIRFLOW_PROCESS_CONTEXT for the whole process.
        with mock.patch.dict(os.environ):
            yield

    @pytest.fixture(autouse=True)
    def configured_bundles(self):
        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): json.dumps(API_CLIENT_BUNDLES),
                ("core", "load_examples"): "False",
            }
        ):
            _get_bundle_config_source.cache_clear()
            yield
        _get_bundle_config_source.cache_clear()

    @staticmethod
    def _get_connection_bundles(api_requests: list[httpx2.Request]) -> list[str]:
        return [
            request.headers["Airflow-Dag-Bundle"]
            for request in api_requests
            if request.url.path.startswith("/execution/connections/")
        ]

    @pytest.mark.parametrize("kind", ["cmd", "secret"])
    @mock.patch.object(DagFileProcessorManager, "prepare_api_secrets_context", autospec=True)
    @mock.patch.object(DagBundlesManager, "sync_bundles_to_db", autospec=True)
    def test_http_processor_rejects_dynamic_configuration_before_setup(
        self, sync, prepare_context, api_client, kind
    ):
        with conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", f"dag_bundle_config_list_{kind}"): "unavailable-config",
            }
        ):
            manager = create_manager(max_runs=1, api_client=api_client)
            with pytest.raises(AirflowConfigException, match="not supported with an HTTP-backed"):
                manager.before_run()
            manager._reconcile_bundles(known_files={})
        prepare_context.assert_not_called()
        sync.assert_not_called()

    def test_uses_the_api_client_instead_of_the_in_process_api(self, make_manager, api_client):
        manager = make_manager()

        assert manager.client is api_client
        assert manager._api_server is None

    @conf_vars({("secrets", "use_cache"): "True"})
    def test_api_mode_does_not_share_sdk_secret_cache_between_bundles(self, make_manager, monkeypatch):
        monkeypatch.setattr(SecretCache, "_cache", {"inherited": "secret"})
        manager = make_manager()
        manager.heartbeat = mock.Mock(spec=lambda: None, side_effect=SystemExit)
        with pytest.raises(SystemExit):
            manager._run_parsing_loop()
        assert SecretCache._cache is None

    @mock.patch("airflow.dag_processing.manager.get_importer_registry", autospec=True)
    def test_importer_warmup_selects_its_bundle(self, registry, make_manager, api_requests):
        manager = make_manager(bundle_names_to_parse=["bundle_b"])
        manager._dag_bundles = manager.get_all_bundles()
        registry.return_value.warm_importers.side_effect = _read_bundle_connection
        manager.warm_importers()
        assert self._get_connection_bundles(api_requests) == ["bundle_b"]

    @mock.patch.object(
        DagFileProcessorManager,
        "prepare_process_context",
        autospec=True,
        side_effect=ValueError("startup failed"),
    )
    def test_startup_failure_clears_the_api_secrets_context(self, prepare, api_client):
        manager = create_manager(max_runs=1, api_client=api_client)
        with pytest.raises(ValueError, match="startup failed"):
            manager.run()
        assert not hasattr(task_runner, "SUPERVISOR_COMMS")

    @mock.patch("airflow.dag_processing.manager.gc", autospec=True)
    def test_run_resolves_secrets_through_the_api_client_instead_of_the_database(self, _, api_client):
        manager = create_manager(max_runs=1, api_client=api_client)
        with (
            mock.patch.object(manager, "prepare_server_process_context", autospec=True) as server_context,
            mock.patch.object(manager, "prepare_process_context", autospec=True),
            mock.patch.object(manager, "register_exit_signals", autospec=True),
            mock.patch.object(manager, "prepare_bundles", autospec=True),
            mock.patch.object(manager, "_symlink_latest_log_directory", autospec=True),
            mock.patch.object(manager, "warm_importers", autospec=True),
        ):
            manager.before_run()
        server_context.assert_not_called()
        assert isinstance(task_runner.SUPERVISOR_COMMS, DagProcessorSecretsComms)

        manager.after_run()

        assert not hasattr(task_runner, "SUPERVISOR_COMMS")

    @pytest.mark.parametrize(
        ("bundle_names_to_parse", "expected"),
        [(None, ["bundle_a", "bundle_b"]), (["bundle_b"], ["bundle_b"])],
    )
    @mock.patch("airflow.dag_processing.bundles.local.LocalDagBundle.__init__", autospec=True)
    def test_creates_each_bundle_for_its_bundle(
        self, mock_bundle, make_manager, api_requests, bundle_names_to_parse, expected
    ):
        def create(bundle, *, name, **kwargs):
            _read_bundle_connection()
            bundle.name = name

        mock_bundle.side_effect = create

        bundles = make_manager(bundle_names_to_parse=bundle_names_to_parse).get_all_bundles()

        assert [bundle.name for bundle in bundles] == expected
        assert self._get_connection_bundles(api_requests) == expected

    def test_refreshes_each_bundle_for_its_bundle(self, make_manager, api_requests):
        manager = make_manager()
        bundle = MagicMock(spec=BaseDagBundle)
        bundle.name = "bundle_b"
        bundle.is_initialized = False

        def initialize():
            _read_bundle_connection()
            raise OSError("clone failed")

        bundle.initialize.side_effect = initialize
        manager._dag_bundles = [bundle]

        manager._refresh_dag_bundles(known_files={})

        assert self._get_connection_bundles(api_requests) == ["bundle_b"]

    @mock.patch.object(DagBundlesManager, "get_bundle", autospec=True)
    def test_prepares_a_callback_bundle_for_its_bundle(self, mock_get_bundle, make_manager, api_requests):
        def create(_, name, version=None, version_data=None):
            _read_bundle_connection()
            bundle = MagicMock(spec=BaseDagBundle)
            bundle.supports_versioning = False
            return bundle

        mock_get_bundle.side_effect = create
        request = DagCallbackRequest(
            filepath="dag.py",
            dag_id="dag_id",
            run_id="run_id",
            bundle_name="bundle_b",
            bundle_version="v1",
            context_from_server=None,
            is_failure_callback=False,
        )

        assert make_manager().prepare_callback_bundle(request) is not None
        assert self._get_connection_bundles(api_requests) == ["bundle_b"]


@pytest.mark.parametrize(
    ("failure", "stage"),
    [
        ("transport", "construct"),
        ("server", "construct"),
        ("retired", "construct"),
        ("wrapped_retired", "construct"),
        ("retired", "initialize"),
    ],
)
@mock.patch.object(DagFileProcessorManager, "_create_bundle_manager", autospec=True)
def test_callback_construction_failure_uses_bounded_retry(create, failure, stage, tmp_path):
    with DagProcessorAPIClient(
        base_url="http://unused/", token_file=tmp_path / "unused", hostname="processor"
    ) as client:
        client._restart_required = failure == "wrapped_retired"
        manager = create_manager(max_runs=1, api_client=client)
        request = DagCallbackRequest(
            filepath="a.py", bundle_name="testing", bundle_version="v1", dag_id="dag", run_id="run"
        )
        work = make_work(bundle_name="testing", relative_fileloc="a.py")
        get_api_work_source(manager)._callback_claims[id(request)] = work
        get_api_work_source(manager)._deferred_api_callbacks.append(request)
        response = httpx2.Response(503, request=httpx2.Request("GET", "http://api/connections/git"))
        errors = {
            "transport": httpx2.ConnectError("API unavailable"),
            "server": httpx2.HTTPStatusError("API unavailable", request=response.request, response=response),
            "retired": DagProcessorRegistrationRetired("retired"),
            "wrapped_retired": RuntimeError("provider wrapped a retired registration"),
        }
        if stage == "construct":
            create.return_value.get_bundle.side_effect = errors[failure]
        else:
            create.return_value.get_bundle.return_value.supports_versioning = True
            create.return_value.get_bundle.return_value.initialize.side_effect = errors[failure]
        if "retired" in failure:
            with pytest.raises(DagProcessorRegistrationRetired):
                manager._add_callbacks_to_queue([request])
            assert not get_api_work_source(manager)._deferred_callback_retries
            return

        manager._add_callbacks_to_queue([request])
        assert id(request) in get_api_work_source(manager)._deferred_callback_retries
        assert not get_api_work_source(manager)._pending_work_acks
        get_api_work_source(manager)._deferred_callback_retries[id(request)].next_attempt_time = 0
        create.return_value.get_bundle.side_effect = None
        create.return_value.get_bundle.return_value = _make_bundle(TEST_DAGS_FOLDER)
        manager._add_callbacks_to_queue([request])
        assert not get_api_work_source(manager)._deferred_callback_retries
        assert not get_api_work_source(manager)._deferred_api_callbacks
        assert list(manager._callback_to_execute.values()) == [[request]]


@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "10", ("dag_processor", "health_check_threshold"): "10"}
)
@mock.patch("airflow.dag_processing.api_requested_work.time", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_create_bundle_manager", autospec=True)
def test_callback_constructor_outage_allows_other_work_until_retry_expires(
    create_bundle_manager, create_process, mock_time, tmp_path
):
    mock_time.monotonic.return_value = 0
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.restart_required = False
    manager = create_manager(max_runs=1, api_client=client, parallelism=2)
    bundle = _make_bundle(tmp_path)
    bundle.is_initialized = True
    manager._dag_bundles = [bundle]
    manager._bundle_parse_sources[bundle.name] = DagParseSource()

    def get_bundle(*, name, version, version_data):
        if version == "unavailable":
            raise httpx2.ConnectError("Bundle connection lookup unavailable")
        return bundle

    create_bundle_manager.return_value.get_bundle.side_effect = get_bundle
    work = []
    for version in ("unavailable", "available"):
        request = DagCallbackRequest(
            filepath=f"{version}.py",
            bundle_name=bundle.name,
            bundle_version=version,
            dag_id=version,
            run_id="run",
        )
        work.append(
            make_work(
                bundle_name=bundle.name,
                relative_fileloc=request.filepath,
                callback=request,
            )
        )
    client.claim_work.return_value = work
    manager._add_callbacks_to_queue(manager.fetch_callbacks())
    assert len(get_api_work_source(manager)._deferred_api_callbacks) == 1
    normal = DagFileInfo(bundle_name=bundle.name, rel_path=Path("normal.py"), bundle_path=tmp_path)
    manager._add_files_to_queue([normal], mode="back")

    def create(manager, file, *, source, team_name):
        proc = mock.create_autospec(DagFileProcessorProcess, instance=True)
        proc.id = uuid7()
        proc.had_callbacks = file.bundle_version is not None
        proc.parse_source = source
        return proc

    create_process.side_effect = create
    manager._start_new_processes()
    assert {file.rel_path for file in manager._processors} == {Path("available.py"), Path("normal.py")}
    assert not get_api_work_source(manager)._pending_work_acks

    mock_time.monotonic.return_value = 10
    manager._add_callbacks_to_queue(list(get_api_work_source(manager)._deferred_api_callbacks))
    assert not get_api_work_source(manager)._deferred_api_callbacks
    assert not get_api_work_source(manager)._deferred_callback_retries
    assert not get_api_work_source(manager)._pending_work_acks
    manager.work_source.flush()
    client.acknowledge_work.assert_not_called()


@pytest.mark.parametrize("outcome", ["queued", "expired", "unsupported"])
@mock.patch("airflow.dag_processing.api_requested_work.time", autospec=True)
@mock.patch("airflow.dag_processing.manager.get_claiming_importer", autospec=True)
@mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
def test_equal_claimed_callbacks_are_removed_by_identity(prepare, importer, clock, outcome):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    first = DagCallbackRequest(
        filepath="a.py", bundle_name="testing", bundle_version="v1", dag_id="dag", run_id="run"
    )
    second = first.model_copy(deep=True)
    work = [make_work(bundle_name="testing", relative_fileloc="a.py") for _ in range(2)]
    get_api_work_source(manager)._callback_claims = {id(first): work[0], id(second): work[1]}
    get_api_work_source(manager)._deferred_api_callbacks = [first, second]
    get_api_work_source(manager)._deferred_callback_retries = {
        id(first): DeferredCallback(expires_at=20, next_attempt_time=5),
        id(second): DeferredCallback(expires_at=0),
    }
    clock.monotonic.return_value = 0
    importer.return_value = object() if outcome == "unsupported" else None
    prepare.return_value = None if outcome == "expired" else _make_bundle(TEST_DAGS_FOLDER)

    manager._add_callbacks_to_queue([second])

    assert len(get_api_work_source(manager)._deferred_api_callbacks) == 1
    assert get_api_work_source(manager)._deferred_api_callbacks[0] is first
    assert set(get_api_work_source(manager)._deferred_callback_retries) == {id(first)}
    assert get_api_work_source(manager)._callback_claims[id(first)] is work[0]
    if outcome == "queued":
        assert next(iter(manager._callback_to_execute.values()))[0] is second
        assert get_api_work_source(manager)._callback_claims[id(second)] is work[1]
        assert not get_api_work_source(manager)._pending_work_acks
    else:
        assert id(second) not in get_api_work_source(manager)._callback_claims
        assert get_api_work_source(manager)._pending_work_acks == (
            [] if outcome == "expired" else [("callbacks", work[1])]
        )


@mock.patch("airflow.dag_processing.api_requested_work.time", autospec=True)
@mock.patch("airflow.dag_processing.manager.get_claiming_importer", autospec=True, return_value=None)
@mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
@mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
def test_equal_claimed_callbacks_dispatch_once_each_after_preparation_recovers(
    prepare, logger, start, importer, clock
):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    bundle = _make_bundle(TEST_DAGS_FOLDER)
    bundle.is_initialized = True
    manager._dag_bundles = [bundle]
    callback = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version="v1", dag_id="dag", run_id="run"
    )
    work = [make_work(bundle.name, callback=callback) for _ in range(2)]
    client.claim_work.return_value = work
    prepare.side_effect = [None, bundle]
    logger.return_value = (mock.MagicMock(spec=structlog.stdlib.BoundLogger), mock.mock_open()())

    def start_process(**kwargs):
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = kwargs["id"]
        process.had_callbacks = bool(kwargs["callbacks"])
        process.started_callbacks = set(range(len(kwargs["callbacks"])))
        process.missing_callbacks = set()
        process.start_time = 0
        process.parsing_result = None
        process.is_ready = True
        return process

    start.side_effect = start_process
    clock.monotonic.return_value = 10
    first_batch = manager.fetch_callbacks()
    manager._add_callbacks_to_queue(first_batch)
    manager._start_new_processes()
    prepare.assert_called_once()
    start.assert_not_called()
    client.acknowledge_work.assert_not_called()

    clock.monotonic.return_value = 11
    client.claim_work.return_value = []
    manager._add_callbacks_to_queue(manager.fetch_callbacks())
    manager._start_new_processes()
    assert prepare.call_count == 2
    start.assert_called_once()
    first, second = start.call_args.kwargs["callbacks"]
    assert first is first_batch[0]
    assert second is first_batch[1]
    assert second is not first
    assert start.call_args.kwargs["callbacks_require_ack"]
    client.acknowledge_work.assert_not_called()

    manager._collect_results()
    manager.work_source.flush()
    assert not manager._processors
    assert manager.fetch_callbacks() == []
    assert not manager.work_source.has_outstanding_work()
    assert client.acknowledge_work.call_args_list == [mock.call("callbacks", item) for item in work]


@mock.patch.object(
    DagFileProcessorManager,
    "_find_files_in_bundle",
    autospec=True,
    return_value=DagBundleDiscoveryResult(files=set(), failed_sources=frozenset()),
)
@conf_vars({("core", "multi_team"): "True"})
def test_refresh_reads_one_fresh_catalog_per_pass(find_files, tmp_path):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=0)
    states = []
    known_files = {}
    for name in ("a", "b", "c"):
        bundle = _make_bundle(tmp_path)
        bundle.name = name
        bundle.is_initialized = True
        bundle.supports_versioning = False
        bundle.refresh_interval = 300
        manager._dag_bundles.append(bundle)
        manager._bundle_versions[name] = None
        manager._bundle_parse_sources[name] = DagParseSource()
        known_files[name] = set()
        states.append(
            DagBundleStateResponse(
                name=name, version=None, last_refreshed=timezone.utcnow(), revision=uuid7(), team_name=None
            )
        )
    client.get_bundles.return_value = states
    client.publish_inventory.return_value.revision = uuid7()
    manager._refresh_dag_bundles(known_files)
    client.get_bundles.assert_called_once_with()
    find_files.assert_not_called()

    states[0] = states[0].model_copy(
        update={"last_refreshed": None, "team_name": "new_team", "revision": uuid7()}
    )
    states.pop()
    manager._refresh_dag_bundles(known_files)
    assert client.get_bundles.call_count == 2
    find_files.assert_called_once_with(manager, manager._dag_bundles[0])
    assert client.publish_inventory.call_args.args[1].expected_revision == states[0].revision
    assert manager._bundle_name_to_team_name == {"a": "new_team", "b": None}
    manager._dag_bundles[2].refresh.assert_not_called()

    file = DagFileInfo(bundle_name="b", rel_path=Path("a.py"))
    known_files["b"] = {file}
    pending_body = DagBundleInventoryBody(
        attempt_id=uuid7(), dispatch_sequence=3, expected_revision=states[0].revision, files=[]
    )
    manager._pending_inventories["a"] = PendingBundleInventory(pending_body, set(), DagParseSource())
    client.get_bundles.side_effect = httpx2.ConnectError("API unavailable")
    manager._refresh_dag_bundles(known_files)
    assert client.get_bundles.call_count == 3
    assert known_files["b"] == {file}
    assert client.publish_inventory.call_args.args[1] is pending_body
    assert find_files.call_count == 1


@mock.patch.object(
    DagFileProcessorManager,
    "_find_files_in_bundle",
    autospec=True,
    return_value=DagBundleDiscoveryResult(files=set(), failed_sources=frozenset()),
)
def test_finite_run_waits_only_for_its_first_bundle_catalog_read(find_files, tmp_path):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=0)
    bundle = _make_bundle(tmp_path)
    bundle.is_initialized = True
    bundle.supports_versioning = False
    bundle.refresh_changes_source = False
    manager._dag_bundles = [bundle]
    manager._num_run = 1
    client.get_bundles.side_effect = httpx2.ConnectError("API unavailable")

    manager._refresh_dag_bundles({})
    assert not manager.max_runs_reached()

    client.get_bundles.side_effect = None
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name=bundle.name, version=None, last_refreshed=None, revision=uuid7(), team_name=None
        )
    ]
    client.publish_inventory.return_value.revision = uuid7()
    manager._refresh_dag_bundles({})
    client.publish_inventory.assert_called_once()
    assert manager.max_runs_reached()

    client.get_bundles.side_effect = httpx2.ConnectError("API unavailable")
    manager._refresh_dag_bundles({})
    assert manager._catalog_retry_at
    assert manager.max_runs_reached()


@pytest.mark.parametrize("relisting", ["published", "listing_failed", "removed_from_catalog"])
@mock.patch.object(
    DagFileProcessorManager,
    "_find_files_in_bundle",
    autospec=True,
    return_value=DagBundleDiscoveryResult(files=set(), failed_sources=frozenset()),
)
def test_finite_run_waits_to_relist_a_bundle_after_an_inventory_conflict(find_files, relisting, tmp_path):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=0)
    bundle = _make_bundle(tmp_path)
    bundle.is_initialized = True
    bundle.supports_versioning = False
    bundle.refresh_changes_source = False
    bundle.refresh_interval = 0
    manager._dag_bundles = [bundle]
    manager._num_run = 1
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name=bundle.name, version=None, last_refreshed=None, revision=uuid7(), team_name=None
        )
    ]
    client.publish_inventory.side_effect = make_status_error(409, "revision_conflict")

    manager._refresh_dag_bundles({})
    assert not manager.max_runs_reached()

    client.publish_inventory.side_effect = None
    client.publish_inventory.return_value.revision = uuid7()
    if relisting == "listing_failed":
        find_files.side_effect = OSError("Listing unavailable")
    elif relisting == "removed_from_catalog":
        client.get_bundles.return_value = []
    manager._refresh_dag_bundles({})
    assert client.publish_inventory.call_count == (2 if relisting == "published" else 1)
    # A run waits only for the relisting the conflict requested, not for a bundle it cannot list.
    assert manager.max_runs_reached()


@pytest.mark.parametrize("catalog_failed", [False, True])
@pytest.mark.parametrize("has_pending_inventory", [False, True])
@mock.patch("airflow.dag_processing.manager.time", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
def test_catalog_omission_releases_priority_capacity_and_allows_recovery(
    find_files, clock, catalog_failed, has_pending_inventory, tmp_path
):
    clock.monotonic.return_value = 100
    (tmp_path / "a.py").touch()
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=10)
    bundles = {}
    files = {}
    claims = {}
    for name in ("missing", "ready"):
        bundle = _make_bundle(tmp_path)
        bundle.name = name
        bundle.is_initialized = True
        bundle.supports_versioning = False
        bundle.refresh_interval = 300
        bundles[name] = bundle
        file = DagFileInfo(bundle_name=name, rel_path=Path("a.py"), bundle_path=tmp_path)
        files[name] = {file}
        manager._bundle_versions[name] = None
        manager._bundle_parse_sources[name] = DagParseSource()
        work = make_work(bundle_name=name, relative_fileloc="a.py")
        claims[name] = PriorityParseClaim(work=work, inventory_sequence=1)
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = claims[name]
    manager._dag_bundles = list(bundles.values())
    previous_files = files.copy()
    previous_versions = manager._bundle_versions.copy()
    ready_source = manager._bundle_parse_sources["ready"]
    missing_source = manager._bundle_parse_sources["missing"]
    pending_body = DagBundleInventoryBody(
        attempt_id=uuid7(), dispatch_sequence=1, expected_revision=None, files=["a.py"]
    )
    if has_pending_inventory:
        manager._pending_inventories["missing"] = PendingBundleInventory(
            pending_body, files["missing"], missing_source
        )
        manager._bundle_parse_sources.pop("missing")
    manager._force_refresh_bundles.add("missing")
    manager._bundles_waiting_for_refresh.add("missing")
    ready_state = DagBundleStateResponse(
        name="ready", version=None, last_refreshed=timezone.utcnow(), revision=None, team_name=None
    )
    client.get_bundles.return_value = [ready_state]
    if catalog_failed:
        client.get_bundles.side_effect = httpx2.ConnectError("Catalog unavailable")
    client.publish_inventory.side_effect = make_status_error(503)

    manager._refresh_dag_bundles(files)

    client.get_bundles.assert_called_once_with()
    find_files.assert_not_called()
    assert files == previous_files
    assert manager._bundle_versions == previous_versions
    assert manager._bundle_parse_sources["ready"] is ready_source
    assert (
        get_api_work_source(manager)._priority_claims[claims["ready"].work.id, claims["ready"].work.claim_id]
        is claims["ready"]
    )
    if catalog_failed:
        assert (
            get_api_work_source(manager)._priority_claims[
                claims["missing"].work.id, claims["missing"].work.claim_id
            ]
            is claims["missing"]
        )
        assert not get_api_work_source(manager)._pending_work_acks
        assert manager._force_refresh_bundles == {"missing"}
        assert manager._bundles_waiting_for_refresh == {"missing"}
        if has_pending_inventory:
            client.publish_inventory.assert_called_once_with("missing", pending_body)
            assert manager._pending_inventories["missing"].body is pending_body
        else:
            client.publish_inventory.assert_not_called()
            assert manager._bundle_parse_sources["missing"] is missing_source
        return

    client.publish_inventory.assert_not_called()
    assert (claims["missing"].work.id, claims["missing"].work.claim_id) not in get_api_work_source(
        manager
    )._priority_claims
    assert get_api_work_source(manager)._pending_work_acks == [("priority", claims["missing"].work)]
    assert not manager._pending_inventories
    assert not manager._force_refresh_bundles
    assert not manager._bundles_waiting_for_refresh
    assert manager._get_dispatch_source(next(iter(files["missing"]))) is None
    manager._refresh_dag_bundles(files)
    client.get_bundles.assert_called_once_with()
    manager.work_source.flush()
    client.claim_work.return_value = []
    manager.claim_priority_files()
    client.claim_work.assert_called_once_with("priority", ["missing", "ready"], 1)

    clock.monotonic.return_value = 110
    client.get_bundles.return_value = [ready_state, ready_state.model_copy(update={"name": "missing"})]
    client.publish_inventory.side_effect = None
    revision = uuid7()
    client.publish_inventory.return_value.revision = revision
    find_files.return_value = DagBundleDiscoveryResult(files=files["missing"], failed_sources=frozenset())
    manager._refresh_dag_bundles(files)

    bundles["missing"].refresh.assert_called_once()
    bundles["ready"].refresh.assert_not_called()
    assert manager._bundle_parse_sources["missing"].bundle_revision == revision
    assert files == previous_files
    assert manager._bundle_versions == previous_versions


@mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
def test_api_inventory_preserves_failed_sources_without_discovered_files(find_files, tmp_path):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name="testing", version=None, last_refreshed=None, revision=None, team_name=None
        )
    ]
    client.publish_inventory.return_value.revision = uuid7()
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=0)
    bundle = _make_bundle(tmp_path)
    bundle.is_initialized = True
    bundle.supports_versioning = False
    manager._dag_bundles = [bundle]
    find_files.return_value = DagBundleDiscoveryResult(
        files=set(), failed_sources=frozenset({"unreadable.zip"})
    )
    known_files = {}

    manager._refresh_dag_bundles(known_files)

    body = client.publish_inventory.call_args.args[1]
    assert body.files == []
    assert body.failed_sources == ["unreadable.zip"]
    assert known_files == {"testing": set()}
    assert manager._bundle_failed_sources["testing"] == frozenset({"unreadable.zip"})


@pytest.mark.parametrize("status_code", [408, 409, 429, 503])
def test_api_inventory_failure_preserves_known_files(status_code):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    body = DagBundleInventoryBody(
        attempt_id=uuid7(),
        dispatch_sequence=1,
        expected_revision=uuid7(),
        files=[],
        failed_sources=["archive.zip"],
    )
    manager._bundle_failed_sources["testing"] = frozenset({"previous.zip"})
    manager._pending_inventories["testing"] = PendingBundleInventory(body, set(), DagParseSource())
    original_body = body.model_dump_json()
    known_files = {"testing": set(_get_file_infos(["previous.py"]))}
    previous = known_files.copy()
    response = httpx2.Response(status_code, request=httpx2.Request("POST", "http://api/inventory"))
    client.publish_inventory.side_effect = httpx2.HTTPStatusError(
        "Unavailable", request=response.request, response=response
    )
    manager._publish_bundle_inventory("testing", known_files)
    assert known_files == previous
    assert manager._bundle_failed_sources["testing"] == frozenset({"previous.zip"})
    assert not manager._bundle_parse_sources
    if status_code == 409:
        assert not manager._pending_inventories
        assert "testing" in manager._force_refresh_bundles
    else:
        assert manager._pending_inventories["testing"].body is body
        revision = uuid7()
        client.publish_inventory.side_effect = None
        client.publish_inventory.return_value = DagBundleInventoryResponse(
            attempt_id=body.attempt_id, accepted_at=timezone.utcnow(), revision=revision
        )
        manager._publish_bundle_inventory("testing", known_files)
        assert client.publish_inventory.call_args.args[1] is body
        assert body.model_dump_json() == original_body
        assert known_files == {"testing": set()}
        assert manager._bundle_parse_sources["testing"].bundle_revision == revision
        assert manager._bundle_failed_sources["testing"] == frozenset({"archive.zip"})


@pytest.mark.parametrize("status_code", [None, 408, 429, 503])
@conf_vars(
    {("workers", "execution_api_retry_wait_min"): "2", ("workers", "execution_api_retry_wait_max"): "3"}
)
@mock.patch("airflow.dag_processing.manager.time", autospec=True)
def test_pending_inventory_retries_back_off(clock, status_code, tmp_path):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name="testing", version=None, last_refreshed=None, revision=None, team_name=None
        )
    ]
    client.publish_inventory.side_effect = (
        httpx2.ConnectError("API unavailable") if status_code is None else make_status_error(status_code)
    )
    clock.monotonic.return_value = 100
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=3600)
    manager._bundles_last_refreshed = 100
    manager._dag_bundles.append(_make_bundle(tmp_path))
    body = DagBundleInventoryBody(attempt_id=uuid7(), dispatch_sequence=1, expected_revision=None, files=[])
    manager._pending_inventories["testing"] = PendingBundleInventory(body, set(), DagParseSource())

    for now, expected_sends, retry_at in [(100, 1, 102), (101, 1, 102), (102, 2, 104), (103, 2, 104)]:
        clock.monotonic.return_value = now
        manager._refresh_dag_bundles({})
        assert client.publish_inventory.call_count == expected_sends
        assert client.get_bundles.call_count == expected_sends
        assert manager._pending_inventories["testing"].next_attempt_time == retry_at

    revision = uuid7()
    client.publish_inventory.side_effect = None
    client.publish_inventory.return_value = DagBundleInventoryResponse(
        attempt_id=body.attempt_id, accepted_at=timezone.utcnow(), revision=revision
    )
    clock.monotonic.return_value = 104
    manager._refresh_dag_bundles({})
    assert client.publish_inventory.call_count == 3
    assert not manager._pending_inventories
    assert manager._bundle_parse_sources["testing"].bundle_revision == revision


@pytest.mark.parametrize("rejection", ["local_limit", "server_limit"])
@mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", 1024)
@mock.patch("airflow.dag_processing.manager.time", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
def test_oversized_inventory_preserves_previous_inventory_and_other_bundle_progress(
    create, clock, rejection, tmp_path
):
    clock.monotonic.return_value = 100
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.get_bundles.return_value = [
        DagBundleStateResponse(name=name, version=None, last_refreshed=None, revision=None, team_name=None)
        for name in ("oversized", "ready")
    ]
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=10)
    old_file, ready_file = [
        DagFileInfo(bundle_name=name, rel_path=Path("a.py"), bundle_path=tmp_path)
        for name in ("oversized", "ready")
    ]
    (tmp_path / "a.py").touch()
    known_files = {"oversized": {old_file}}
    manager._bundle_versions["oversized"] = "previous"
    manager._force_refresh_bundles.add("oversized")
    for name, files in (
        ("oversized", [f"{index}/{'é' * 80}.py" for index in range(6)] if rejection == "local_limit" else []),
        ("ready", ["a.py"]),
    ):
        bundle = _make_bundle(tmp_path)
        bundle.name = name
        bundle.refresh_interval = 300
        manager._dag_bundles.append(bundle)
        body = DagBundleInventoryBody(
            attempt_id=uuid7(), dispatch_sequence=1, expected_revision=None, version="new", files=files
        )
        if name == "oversized" and rejection == "local_limit":
            assert len(body.model_dump_json()) < 1024 < len(body.model_dump_json().encode())
        manager._pending_inventories[name] = PendingBundleInventory(
            body,
            {ready_file} if name == "ready" else set(),
            DagParseSource(bundle_version="new"),
        )

    def publish(bundle_name, body):
        if bundle_name == "oversized":
            assert rejection == "server_limit", "The oversized inventory must be rejected before sending"
            raise make_status_error(413)
        return DagBundleInventoryResponse(
            attempt_id=body.attempt_id, accepted_at=timezone.utcnow(), revision=uuid7()
        )

    client.publish_inventory.side_effect = publish
    manager._refresh_dag_bundles(known_files)
    manager._start_new_processes()

    assert known_files == {"oversized": {old_file}, "ready": {ready_file}}
    assert manager._bundle_versions == {"oversized": "previous", "ready": "new"}
    assert not manager._pending_inventories
    assert not manager._force_refresh_bundles
    assert set(manager._bundle_parse_sources) == {"ready"}
    assert list(manager._files_awaiting_source) == [old_file]
    create.assert_called_once_with(
        manager, ready_file, source=manager._bundle_parse_sources["ready"], team_name=None
    )
    calls = client.get_bundles.call_count
    manager._refresh_dag_bundles(known_files)
    assert client.get_bundles.call_count == calls


@pytest.mark.parametrize("rejection", ["local_limit", "server_limit"])
@pytest.mark.parametrize("retained_attempt", [None, "processor", "publication"])
@mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", 1024)
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
def test_oversized_inventory_releases_unassigned_priority_capacity(
    create, retained_attempt, rejection, tmp_path
):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, parallelism=3 if retained_attempt else 1)
    for name in ("oversized", "ready"):
        bundle = _make_bundle(tmp_path)
        bundle.name = name
        bundle.refresh_interval = 300
        manager._dag_bundles.append(bundle)
    (tmp_path / "a.py").touch()
    rejected_work, ready_work = [
        make_work(bundle_name=name, relative_fileloc="a.py") for name in ("oversized", "ready")
    ]
    retained_claims = {}
    if retained_attempt:
        for name, attempt_id in (("oversized", uuid7()), ("ready", None)):
            work = make_work(bundle_name=name, relative_fileloc="b.py")
            retained_claims[work.id, work.claim_id] = PriorityParseClaim(
                work=work, inventory_sequence=1, attempt_id=attempt_id
            )
            if name == "oversized":
                active_file = DagFileInfo(bundle_name=name, rel_path=Path("b.py"), bundle_path=tmp_path)
                if retained_attempt == "processor":
                    process = mock.create_autospec(DagFileProcessorProcess, instance=True)
                    process.id = attempt_id
                    manager._processors[active_file] = process
                else:
                    pending_body = mock.create_autospec(DagParseResultBody, instance=True)
                    pending_body.attempt_id = attempt_id
                    manager._pending_publications[active_file] = PendingDagPublication(
                        body=pending_body, stat=DagFileStat(), refresh_generation=1
                    )
    get_api_work_source(manager)._priority_claims.update(retained_claims)
    client.claim_work.side_effect = [[rejected_work], [ready_work]]
    manager._queue_requested_files_for_parsing()
    assert (
        get_api_work_source(manager)._priority_claims[rejected_work.id, rejected_work.claim_id].attempt_id
        is None
    )
    body = DagBundleInventoryBody(
        attempt_id=uuid7(),
        dispatch_sequence=1,
        expected_revision=None,
        files=[f"{index}/{'é' * 80}.py" for index in range(6)] if rejection == "local_limit" else [],
    )
    manager._pending_inventories["oversized"] = PendingBundleInventory(
        body, set(), DagParseSource(refresh_generation=1)
    )
    client.publish_inventory.side_effect = make_status_error(413)

    manager._publish_bundle_inventory("oversized", {})

    assert get_api_work_source(manager)._priority_claims == retained_claims
    assert get_api_work_source(manager)._pending_work_acks == [("priority", rejected_work)]
    if rejection == "local_limit":
        client.publish_inventory.assert_not_called()
    else:
        client.publish_inventory.assert_called_once_with("oversized", body)
    assert manager.claim_priority_files() == []
    client.claim_work.assert_called_once_with("priority", ["oversized", "ready"], 1)
    manager.work_source.flush()
    client.acknowledge_work.assert_called_once_with("priority", rejected_work)
    manager._queue_requested_files_for_parsing()
    assert client.claim_work.call_args_list == [
        mock.call("priority", ["oversized", "ready"], 1),
        mock.call("priority", ["ready"], 1),
    ]
    manager._force_refresh_bundles.remove("ready")
    manager._invalidate_bundle_parse_source("ready")
    ready_file = DagFileInfo(bundle_name="ready", rel_path=Path("a.py"), bundle_path=tmp_path)
    body = DagBundleInventoryBody(
        attempt_id=uuid7(), dispatch_sequence=2, expected_revision=None, files=["a.py", "b.py"]
    )
    manager._pending_inventories["ready"] = PendingBundleInventory(
        body,
        {ready_file},
        DagParseSource(refresh_generation=1),
    )
    client.publish_inventory.side_effect = None
    client.publish_inventory.return_value = DagBundleInventoryResponse(
        attempt_id=body.attempt_id, accepted_at=timezone.utcnow(), revision=uuid7()
    )
    manager._publish_bundle_inventory("ready", {})
    process = mock.create_autospec(DagFileProcessorProcess, instance=True)
    process.id = uuid7()
    process.had_callbacks = False
    create.return_value = process

    manager._start_new_processes()

    create.assert_called_once_with(
        manager, ready_file, source=manager._bundle_parse_sources["ready"], team_name=None
    )
    assert (
        get_api_work_source(manager)._priority_claims[ready_work.id, ready_work.claim_id].attempt_id
        == process.id
    )
    assert {
        key: claim
        for key, claim in get_api_work_source(manager)._priority_claims.items()
        if key != (ready_work.id, ready_work.claim_id)
    } == (retained_claims)
    assert not get_api_work_source(manager)._pending_work_acks


@pytest.mark.parametrize("auth_status", [401, 403])
def test_oversized_inventory_byte_boundary_preserves_auth_failures(auth_status):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    body = DagBundleInventoryBody(
        attempt_id=uuid7(), dispatch_sequence=1, expected_revision=None, files=["é.py"]
    )
    pending = PendingBundleInventory(body, set(), DagParseSource())
    manager._pending_inventories["testing"] = pending
    client.publish_inventory.return_value = DagBundleInventoryResponse(
        attempt_id=body.attempt_id, accepted_at=timezone.utcnow(), revision=uuid7()
    )
    size = len(body.model_dump_json().encode())
    with mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", size):
        manager._publish_bundle_inventory("testing", {})
    client.publish_inventory.assert_called_once()
    manager._pending_inventories["testing"] = pending
    with mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", size - 1):
        manager._publish_bundle_inventory("testing", {})
    client.publish_inventory.assert_called_once()
    assert not manager._pending_inventories
    assert not manager._bundle_parse_sources
    manager._pending_inventories["testing"] = pending
    client.publish_inventory.side_effect = make_status_error(auth_status)
    with pytest.raises(httpx2.HTTPStatusError):
        manager._publish_bundle_inventory("testing", {})


@pytest.mark.parametrize("claimed", [False, True])
def test_api_inventory_cleanup_preserves_claimed_callbacks(claimed):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["removed.py"])[0]
    request = DagCallbackRequest(
        filepath="removed.py", bundle_name="testing", bundle_version="older", dag_id="dag", run_id="run"
    )
    manager._callback_to_execute[file].append(request)
    if claimed:
        get_api_work_source(manager)._callback_claims[id(request)] = make_work(
            bundle_name="testing", relative_fileloc="removed.py", callback=request
        )
    manager._file_queue[file] = None
    processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
    processor.id = uuid7()
    manager._processors[file] = processor
    get_api_work_source(manager)._callback_attempts[processor.id] = {
        0: make_work(bundle_name="testing", relative_fileloc="removed.py")
    }
    manager.purge_removed_files_from_queue(set())
    manager.terminate_orphan_processes(set())
    assert list(manager._file_queue) == ([file] if claimed else [])
    processor.kill.assert_not_called()
    processor.close.assert_not_called()


@pytest.mark.parametrize("inventory_sequence", [1, 2])
@pytest.mark.parametrize("discovery_failed", [False, True])
def test_inventory_only_fails_priority_requests_after_authoritative_refresh(
    inventory_sequence, discovery_failed
):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_inventory.return_value.revision = uuid7()
    manager = create_manager(max_runs=1, api_client=client)
    work = make_work(bundle_name="testing", relative_fileloc="archive.zip/a.py")
    get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
        work=work, inventory_sequence=2
    )
    body = DagBundleInventoryBody(
        attempt_id=uuid7(),
        dispatch_sequence=inventory_sequence,
        expected_revision=None,
        files=["archive.zip"],
        failed_sources=["archive.zip"] if discovery_failed else [],
    )
    manager._pending_inventories["testing"] = PendingBundleInventory(body, set(), DagParseSource())

    manager._publish_bundle_inventory("testing", {})

    failed = inventory_sequence == 2 and not discovery_failed
    assert get_api_work_source(manager)._pending_work_acks == ([("priority", work)] if failed else [])
    assert ((work.id, work.claim_id) in get_api_work_source(manager)._priority_claims) is not failed


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
def test_pending_requested_work_does_not_block_other_available_capacity(kind):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.claim_work.return_value = []
    manager = create_manager(max_runs=1, api_client=client, parallelism=2, max_callbacks_per_loop=2)
    bundle = mock.create_autospec(BaseDagBundle, instance=True)
    bundle.name = "testing"
    bundle.supports_versioning = False
    manager._dag_bundles = [bundle]
    work = make_work(bundle_name="testing", relative_fileloc="missing.py")
    if kind == "priority":
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
            work=work, inventory_sequence=1
        )
        manager.claim_priority_files()
    else:
        get_api_work_source(manager)._callback_claims[1] = work
        manager.fetch_callbacks()
    client.claim_work.assert_called_once_with(kind, ["testing"], 1)


def _claim_priority_parse(manager: DagFileProcessorManager, file: DagFileInfo) -> ProcessorWorkItem:
    work = make_work(bundle_name=file.bundle_name, relative_fileloc=str(file.rel_path))
    get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
        work=work, inventory_sequence=0, attempt_id=uuid7()
    )
    manager._file_stats[file] = DagFileStat()
    return work


def _make_claimed_processor(
    manager: DagFileProcessorManager, work: ProcessorWorkItem, **attributes
) -> DagFileProcessorProcess:
    """Mock the parse attempt that a priority claim from ``_claim_priority_parse`` is assigned to."""
    processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
    processor.id = get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    processor.start_time = time.monotonic()
    processor.had_callbacks = False
    processor.api_request_error = None
    processor.started_callbacks = set()
    processor.missing_callbacks = set()
    processor.callback_retry_requested = False
    processor.parse_source = DagParseSource()
    processor.dispatch_sequence = 1
    for name, value in attributes.items():
        setattr(processor, name, value)
    return processor


@pytest.mark.parametrize("parallelism", [1, 2])
@pytest.mark.parametrize("older_outcome", ["published", "completed", "timeout"])
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
def test_priority_request_waits_for_its_own_refreshed_import(create, tmp_path, parallelism, older_outcome):
    (tmp_path / "a.py").write_text("from airflow.sdk import DAG\ndag = DAG('test')\n")
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(
        max_runs=1,
        api_client=client,
        parallelism=parallelism,
        processor_timeout=1,
        bundle_refresh_check_interval=0,
    )
    bundle = _make_bundle(tmp_path)
    bundle.is_initialized = True
    bundle.supports_versioning = False
    bundle.refresh_interval = 300
    manager._dag_bundles = [bundle]
    file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("a.py"), bundle_path=tmp_path)
    manager._bundle_parse_sources[bundle.name] = DagParseSource()
    old = mock.create_autospec(DagFileProcessorProcess, instance=True)
    old.id = uuid7()
    old.start_time = time.monotonic() - 5
    old.had_callbacks = False
    old.api_request_error = None
    old.parse_source = DagParseSource()
    old.dispatch_sequence = 1
    old.parsing_result = DagFileParsingResult(fileloc="a.py", serialized_dags=[])
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name=bundle.name, version=None, last_refreshed=None, revision=None, team_name=None
        )
    ]
    client.publish_inventory.side_effect = lambda name, body: DagBundleInventoryResponse(
        attempt_id=body.attempt_id, revision=uuid7(), accepted_at=timezone.utcnow()
    )
    known_files = {bundle.name: {file}}
    if older_outcome == "published":
        body = mock.create_autospec(DagParseResultBody, instance=True)
        body.attempt_id = old.id
        manager._pending_publications[file] = PendingDagPublication(
            body=body, stat=DagFileStat(), refresh_generation=0
        )
    else:
        manager._processors[file] = old
    work = make_work(bundle_name=bundle.name, relative_fileloc="a.py")
    client.claim_work.return_value = [work]
    manager._queue_requested_files_for_parsing()
    manager._refresh_dag_bundles(known_files)
    bundle.refresh.assert_not_called()
    manager._start_new_processes()
    if older_outcome == "published":
        manager._publish_pending_results()
    elif older_outcome == "completed":
        manager._processors.pop(file)
        manager.handle_parsing_result(file, old)
        manager._publish_pending_results()
    else:
        manager._kill_timed_out_processors()
        assert manager._pending_publications[file].body.attempt_id == old.id
        assert manager._pending_publications[file].is_rejection_report
        assert not get_api_work_source(manager)._pending_work_acks
        manager._publish_pending_results()
    assert not get_api_work_source(manager)._pending_work_acks
    assert (work.id, work.claim_id) in get_api_work_source(manager)._priority_claims
    assert file in manager._file_queue
    create.assert_not_called()

    manager._start_new_processes()
    create.assert_not_called()
    manager._refresh_dag_bundles(known_files)
    bundle.refresh.assert_called_once_with()
    assert manager._bundle_parse_sources[bundle.name].refresh_generation == 1
    new = mock.create_autospec(DagFileProcessorProcess, instance=True)
    new.id = uuid7()
    new.start_time = time.monotonic()
    new.had_callbacks = False
    new.api_request_error = None
    new.parse_source = manager._bundle_parse_sources[bundle.name]
    new.parsing_result = DagFileParsingResult(fileloc="a.py", serialized_dags=[])
    create.return_value = new
    manager._start_new_processes()
    create.assert_called_once_with(
        manager, file, source=manager._bundle_parse_sources[file.bundle_name], team_name=None
    )

    later = work.model_copy(update={"claim_id": uuid7()})
    manager._parallelism = 2
    client.claim_work.return_value = [later]
    manager._queue_requested_files_for_parsing()
    manager.handle_parsing_result(file, new)
    manager._publish_pending_results()
    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]
    assert (later.id, later.claim_id) in get_api_work_source(manager)._priority_claims
    assert file in manager._file_queue


@pytest.mark.parametrize("failure", ["response_lost", "server_error", "source_changed"])
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
def test_priority_request_during_publication_retry_completes_after_refresh(create, tmp_path, failure):
    (tmp_path / "a.py").write_text("from airflow.sdk import DAG\ndag = DAG('test')\n")
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, bundle_refresh_check_interval=0)
    bundle = _make_bundle(tmp_path)
    bundle.is_initialized = True
    bundle.supports_versioning = False
    bundle.refresh_interval = 300
    manager._dag_bundles = [bundle]
    file = DagFileInfo(bundle_name=bundle.name, rel_path=Path("a.py"), bundle_path=tmp_path)
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name=bundle.name, version=None, last_refreshed=None, revision=None, team_name=None
        )
    ]
    client.publish_inventory.side_effect = lambda name, body: DagBundleInventoryResponse(
        attempt_id=body.attempt_id, revision=uuid7(), accepted_at=timezone.utcnow()
    )
    known_files = {bundle.name: {file}}
    first = make_work(bundle_name=bundle.name, relative_fileloc="a.py")
    client.claim_work.return_value = [first]
    manager._queue_requested_files_for_parsing()
    manager._refresh_dag_bundles(known_files)
    proc = mock.create_autospec(DagFileProcessorProcess, instance=True)
    proc.id = uuid7()
    proc.start_time = time.monotonic()
    proc.had_callbacks = False
    proc.api_request_error = None
    proc.parse_source = manager._bundle_parse_sources[bundle.name]
    proc.parsing_result = DagFileParsingResult(fileloc="a.py", serialized_dags=[])
    create.return_value = proc
    manager._start_new_processes()
    manager._processors.pop(file)
    manager.handle_parsing_result(file, proc)
    if failure == "response_lost":
        error = httpx2.ReadError("Lost publication acknowledgment")
    else:
        response = httpx2.Response(
            409 if failure == "source_changed" else 503,
            json={"detail": {"reason": failure}},
            request=httpx2.Request("POST", "http://api/parse-results"),
        )
        error = httpx2.HTTPStatusError("Publication failed", request=response.request, response=response)
    client.publish_parse_result.side_effect = error
    manager._publish_pending_results()
    assert not get_api_work_source(manager)._pending_work_acks

    later = first.model_copy(update={"claim_id": uuid7()})
    client.claim_work.return_value = [later]
    manager._queue_requested_files_for_parsing()
    client.publish_parse_result.side_effect = None
    if failure != "source_changed":
        manager._refresh_dag_bundles(known_files)
        assert bundle.refresh.call_count == 1
        manager._start_new_processes()
        assert create.call_count == 1
        manager._pending_publications[file].next_attempt_time = 0
        manager._publish_pending_results()
        assert get_api_work_source(manager)._pending_work_acks == [("priority", first)]
        assert (later.id, later.claim_id) in get_api_work_source(manager)._priority_claims
    manager._refresh_dag_bundles(known_files)
    assert bundle.refresh.call_count == 2
    replacement = mock.create_autospec(DagFileProcessorProcess, instance=True)
    replacement.id = uuid7()
    replacement.start_time = time.monotonic()
    replacement.had_callbacks = False
    replacement.api_request_error = None
    replacement.parse_source = manager._bundle_parse_sources[bundle.name]
    replacement.parsing_result = DagFileParsingResult(fileloc="a.py", serialized_dags=[])
    create.return_value = replacement
    manager._start_new_processes()
    assert manager._processors[file] is replacement
    manager._processors.pop(file)
    manager.handle_parsing_result(file, replacement)
    manager._publish_pending_results()
    assert get_api_work_source(manager)._pending_work_acks == [("priority", first), ("priority", later)]
    assert not get_api_work_source(manager)._priority_claims
    assert not manager._pending_publications
    manager.work_source.flush()
    manager.work_source.flush()
    assert client.acknowledge_work.call_args_list == [
        mock.call("priority", first),
        mock.call("priority", later),
    ]


def test_child_exit_keeps_priority_claim_until_publication_completes():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = httpx2.ConnectError("unavailable")
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    proc = _make_claimed_processor(
        manager,
        work,
        is_ready=True,
        parsing_result=DagFileParsingResult(fileloc="a.py", serialized_dags=[]),
    )
    manager._processors[file] = proc

    manager._collect_results()
    manager._publish_pending_results()
    manager.work_source.flush()

    proc.close.assert_called_once_with()
    assert not manager._processors
    assert manager._pending_publications[file].body.attempt_id == proc.id
    assert get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id == proc.id
    client.acknowledge_work.assert_not_called()

    client.publish_parse_result.side_effect = None
    manager._pending_publications[file].next_attempt_time = 0
    manager._publish_pending_results()
    manager.work_source.flush()

    assert not manager._pending_publications
    assert not get_api_work_source(manager)._priority_claims
    client.acknowledge_work.assert_called_once_with("priority", work)


@pytest.mark.parametrize("status_code", [None, 409], ids=["published", "rejected"])
def test_publication_outcome_acknowledges_priority_claims(status_code):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    manager._pending_publications[file] = PendingDagPublication(
        body=mock.create_autospec(DagParseResultBody, instance=True), stat=DagFileStat(), refresh_generation=0
    )
    manager._pending_publications[file].body.attempt_id = (
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    )
    if status_code:
        response = httpx2.Response(status_code, request=httpx2.Request("POST", "http://api/parse-results"))
        client.publish_parse_result.side_effect = httpx2.HTTPStatusError(
            "Rejected", request=response.request, response=response
        )

    manager._publish_pending_results()

    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]
    assert not get_api_work_source(manager)._priority_claims


def test_publication_for_a_changed_source_refreshes_and_reparses():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    manager._pending_publications[file] = PendingDagPublication(
        body=mock.create_autospec(DagParseResultBody, instance=True), stat=DagFileStat(), refresh_generation=0
    )
    manager._pending_publications[file].body.attempt_id = (
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    )
    response = httpx2.Response(
        409,
        json={"detail": {"reason": "source_changed"}},
        request=httpx2.Request("POST", "http://api/parse-results"),
    )
    client.publish_parse_result.side_effect = httpx2.HTTPStatusError(
        "Rejected", request=response.request, response=response
    )

    manager._publish_pending_results()

    assert not manager._pending_publications
    assert manager._force_refresh_bundles == {"testing"}
    assert list(manager._file_queue) == [file]
    assert get_api_work_source(manager)._priority_claims[work.id, work.claim_id].work == work
    assert not get_api_work_source(manager)._pending_work_acks


def test_rejected_inventory_releases_priority_attempt_discarded_after_source_change():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, parallelism=1)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    body = mock.create_autospec(DagParseResultBody, instance=True)
    body.attempt_id = get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    manager._pending_publications[file] = PendingDagPublication(
        body=body, stat=DagFileStat(), refresh_generation=0
    )
    client.publish_parse_result.side_effect = make_status_error(409, "source_changed")

    manager._publish_pending_results()

    assert not manager._pending_publications
    assert get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id is not None
    inventory = DagBundleInventoryBody(
        attempt_id=uuid7(), dispatch_sequence=2, expected_revision=None, files=["a.py"]
    )
    manager._pending_inventories[file.bundle_name] = PendingBundleInventory(
        inventory,
        {file},
        DagParseSource(refresh_generation=1),
    )
    client.publish_inventory.side_effect = make_status_error(413)

    manager._publish_bundle_inventory(file.bundle_name, {})

    assert not get_api_work_source(manager)._priority_claims
    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]
    assert not manager._force_refresh_bundles
    manager.work_source.flush()
    client.acknowledge_work.assert_called_once_with("priority", work)
    client.claim_work.return_value = []
    manager.claim_priority_files()
    client.claim_work.assert_called_once_with("priority", [], 1)


@conf_vars({("core", "multi_team"): "True"})
def test_api_team_lookup_failure_is_retried_without_stopping_the_processor():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.get_bundles.side_effect = [
        httpx2.ConnectError("unavailable"),
        [
            DagBundleStateResponse(
                name="testing", version=None, last_refreshed=None, revision=None, team_name="team_a"
            )
        ],
    ]
    manager = create_manager(max_runs=1, api_client=client)

    assert manager._get_team_names({"testing"}) == {"testing": None}
    assert manager._get_team_names({"testing"}) == {"testing": "team_a"}


@pytest.mark.parametrize("outcome", ["no_result", "request_failed", "build_failed", "callback_only"])
@mock.patch.object(
    DagFileProcessorManager, "_build_parse_result", autospec=True, side_effect=ValueError("invalid result")
)
def test_parse_outcome_controls_priority_claim_acknowledgment(build_parse_result, outcome):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    proc = _make_claimed_processor(
        manager,
        work,
        had_callbacks=outcome == "callback_only",
        api_request_error="GetVariable (HTTP 503)" if outcome == "request_failed" else None,
        parsing_result=(
            DagFileParsingResult(fileloc="a.py", serialized_dags=[])
            if outcome in ("request_failed", "build_failed")
            else None
        ),
    )

    manager.handle_parsing_result(file, proc)

    source = get_api_work_source(manager)
    assert source._pending_work_acks == ([("priority", work)] if outcome == "build_failed" else [])
    assert bool(source._priority_claims) is (outcome != "build_failed")
    client.publish_parse_result.assert_not_called()
    if outcome in ("no_result", "request_failed"):
        pending = manager._pending_publications[file]
        assert pending.is_rejection_report
        assert pending.body.attempt_id == proc.id
        assert pending.body.dispatch_sequence == proc.dispatch_sequence
        manager._publish_pending_results()
        client.publish_parse_result.assert_called_once_with(pending.body)
        assert not manager._pending_publications
        assert source._pending_work_acks == [("priority", work)]
        assert not source._priority_claims
    else:
        assert not manager._pending_publications
    if outcome == "build_failed":
        build_parse_result.assert_called_once_with(manager, file, proc, mock.ANY)
    else:
        build_parse_result.assert_not_called()


@pytest.mark.parametrize("had_callbacks", [False, True])
def test_timed_out_parse_retains_priority_claim_until_publication(had_callbacks):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client, processor_timeout=1)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    processor = _make_claimed_processor(
        manager, work, start_time=time.monotonic() - 5, had_callbacks=had_callbacks
    )
    manager._processors[file] = processor

    manager._kill_timed_out_processors()

    processor.kill.assert_called_once_with(signal.SIGKILL)
    processor.close.assert_called_once_with()
    assert not manager._processors
    source = get_api_work_source(manager)
    assert not source._pending_work_acks
    assert source._priority_claims[work.id, work.claim_id].attempt_id == processor.id
    client.publish_parse_result.assert_not_called()
    if had_callbacks:
        assert not manager._pending_publications
    else:
        pending = manager._pending_publications[file]
        assert pending.is_rejection_report
        assert pending.body.attempt_id == processor.id
        assert pending.body.dispatch_sequence == processor.dispatch_sequence
        manager._publish_pending_results()
        client.publish_parse_result.assert_called_once_with(pending.body)
        assert not manager._pending_publications
        assert source._pending_work_acks == [("priority", work)]
        assert not source._priority_claims


@pytest.mark.parametrize("recovers", [False, True], ids=["deferred", "recovered"])
@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "10", ("dag_processor", "health_check_threshold"): "10"}
)
@mock.patch("airflow.dag_processing.api_requested_work.time", autospec=True)
@mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True, return_value=None)
def test_unpreparable_callback_is_retried_with_backoff_until_the_job_heartbeat_timeout(
    prepare, mock_time, recovers
):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    request = DagCallbackRequest(
        filepath="a.py", bundle_name="testing", bundle_version="v1", dag_id="dag", run_id="run"
    )
    work = make_work(bundle_name="testing", relative_fileloc="a.py")
    get_api_work_source(manager)._callback_claims[id(request)] = work
    get_api_work_source(manager)._deferred_api_callbacks.append(request)

    for now in (0, 0.5, 1, 2):
        mock_time.monotonic.return_value = now
        manager._add_callbacks_to_queue([request])
    assert prepare.call_count == 2

    if recovers:
        bundle = mock.create_autospec(BaseDagBundle, instance=True)
        bundle.path = TEST_DAGS_FOLDER
        prepare.return_value = bundle
    mock_time.monotonic.return_value = 10
    manager._add_callbacks_to_queue([request])

    assert prepare.call_count == 3
    assert not get_api_work_source(manager)._deferred_callback_retries
    assert not get_api_work_source(manager)._deferred_api_callbacks
    if recovers:
        assert get_api_work_source(manager)._callback_claims == {id(request): work}
        assert list(manager._callback_to_execute.values()) == [[request]]
        assert not get_api_work_source(manager)._pending_work_acks
    else:
        assert not get_api_work_source(manager)._callback_claims
        assert not get_api_work_source(manager)._pending_work_acks


def _make_pending_publication(
    file: DagFileInfo, *, attempt_id: UUID | None = None, import_errors: dict[str, str] | None = None
) -> PendingDagPublication:
    dag = SdkDAG(f"dag_in_{file.rel_path.stem}", schedule=None)
    dag.fileloc = f"/worker/{file.rel_path}"
    dag.relative_fileloc = str(file.rel_path)
    return PendingDagPublication(
        body=DagParseResultBody(
            attempt_id=attempt_id or uuid7(),
            dispatch_sequence=1,
            bundle_name=file.bundle_name,
            relative_fileloc=str(file.rel_path),
            parse_duration=0.1,
            serialized_dags=[LazyDeserializedDAG.from_dag(dag).data],
            source_codes=[ParseSourceCode(source_code="# source", language="python")],
            dag_source_indexes={dag.dag_id: 0},
            import_errors=import_errors or {},
        ),
        stat=DagFileStat(num_dags=1, run_count=1, last_finish_time=timezone.utcnow()),
        refresh_generation=0,
    )


def test_publication_sends_every_ready_result_within_the_loop_budget():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    files = _get_file_infos(["a.py", "b.py"])
    for file in files:
        manager._pending_publications[file] = _make_pending_publication(file)

    manager._publish_pending_results(deadline=time.monotonic())
    client.publish_parse_result.assert_not_called()

    manager._publish_pending_results()
    sent = [call.args[0].relative_fileloc for call in client.publish_parse_result.call_args_list]
    assert sent == ["a.py", "b.py"]
    assert not manager._pending_publications
    assert all(manager._file_stats[file].num_dags == 1 for file in files)


def test_exit_signal_during_publication_leaves_the_priority_claim_unacknowledged():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = lambda body: _serialize_while_exiting(manager)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    manager._pending_publications[file] = _make_pending_publication(
        file, attempt_id=get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    )

    with pytest.raises(PydanticSerializationError):
        manager._publish_pending_results()

    assert not get_api_work_source(manager)._pending_work_acks
    assert (work.id, work.claim_id) in get_api_work_source(manager)._priority_claims


@conf_vars({("workers", "execution_api_retries"): "1"})
@pytest.mark.parametrize(
    ("error", "message"),
    [
        (make_status_error(409, "dag_owned_by_another_bundle"), "HTTP 409: dag_owned_by_another_bundle"),
        (make_status_error(403, "plugin_not_granted"), "HTTP 403: plugin_not_granted"),
        (make_status_error(413), "HTTP 413"),
        (make_status_error(422), "HTTP 422"),
        (
            make_status_error(422, "invalid_dag", message="Unknown role: missing_role"),
            "HTTP 422: invalid_dag: Unknown role: missing_role",
        ),
    ],
)
def test_result_the_api_refuses_is_replaced_by_an_import_error(error, message):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = [error, None]
    manager = create_manager(max_runs=1, api_client=client)
    manager._dispatch_sequence = 7
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    original = _make_pending_publication(
        file,
        attempt_id=get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id,
        import_errors={"a.py/member.py": "member failed"},
    )
    manager._pending_publications[file] = original

    manager._publish_pending_results()

    report = client.publish_parse_result.call_args_list[1].args[0]
    assert report.attempt_id != original.body.attempt_id
    assert report.dispatch_sequence == 8
    assert report.serialized_dags == []
    assert report.source_codes == []
    assert report.dag_source_indexes == {}
    assert report.import_errors == {
        "a.py": f"The parsing result was not published: the API server rejected it ({message}).",
    }
    assert report.result_unavailable
    assert not manager._pending_publications
    assert manager._file_stats[file].num_dags == 0
    assert manager._file_stats[file].import_errors == 1
    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]


@conf_vars({("workers", "execution_api_retries"): "1"})
def test_server_failure_after_publication_retries_preserves_previous_result():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = [make_status_error(500), None]
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    previous = DagFileStat(num_dags=2, last_finish_time=DEFAULT_DATE)
    manager._file_stats[file] = previous
    pending = _make_pending_publication(
        file, attempt_id=get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    )
    manager._pending_publications[file] = pending

    manager._publish_pending_results()

    client.publish_parse_result.assert_called_once_with(pending.body)
    assert not manager._pending_publications
    assert manager._file_stats[file].num_dags == previous.num_dags
    assert manager._file_stats[file].last_finish_time == previous.last_finish_time
    assert manager._file_stats[file].last_attempt_time is not None
    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]


def test_rejected_result_with_unrepresentable_diagnostic_does_not_stop_other_files():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = [make_status_error(422), None]
    manager = create_manager(max_runs=1, api_client=client)
    long_file, short_file = _get_file_infos(["directory/" * 110 + "a.py", "b.py"])
    manager._file_stats[long_file] = DagFileStat(num_dags=2, last_finish_time=DEFAULT_DATE)
    for file in (long_file, short_file):
        manager._pending_publications[file] = _make_pending_publication(file)

    manager._publish_pending_results()

    assert not manager._pending_publications
    assert manager._file_stats[long_file].num_dags == 2
    assert manager._file_stats[long_file].last_finish_time == DEFAULT_DATE
    assert manager._file_stats[long_file].last_attempt_time is not None
    assert manager._file_stats[short_file].num_dags == 1
    assert [call.args[0].relative_fileloc for call in client.publish_parse_result.call_args_list] == [
        str(long_file.rel_path),
        "b.py",
    ]


@pytest.mark.parametrize(
    ("attempts", "expected_delay"),
    [
        pytest.param(1, 3, id="minimum"),
        pytest.param(3, 4, id="exponential"),
        pytest.param(5, 10, id="maximum"),
    ],
)
@conf_vars(
    {("workers", "execution_api_retry_wait_min"): "3", ("workers", "execution_api_retry_wait_max"): "10"}
)
def test_retry_delay_doubles_within_the_configured_bounds(attempts, expected_delay):
    assert _compute_retry_delay(attempts) == expected_delay


@pytest.mark.parametrize("status_code", [408, 429])
@pytest.mark.parametrize("recovers", [False, True])
@conf_vars(
    {
        ("workers", "execution_api_retries"): "3",
        ("workers", "execution_api_retry_wait_min"): "2",
        ("workers", "execution_api_retry_wait_max"): "3",
    }
)
@mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
def test_transient_publication_retries_preserve_identity_until_terminal_outcome(clock, status_code, recovers):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    error = make_status_error(status_code)
    client.publish_parse_result.side_effect = [error, error, None if recovers else error]
    manager = create_manager(max_runs=1, api_client=client)
    manager._dispatch_sequence = 7
    file = _get_file_infos(["a.py"])[0]
    previous = DagFileStat(num_dags=2, last_finish_time=DEFAULT_DATE)
    manager._file_stats[file] = previous
    pending = _make_pending_publication(file)
    pending.body.dispatch_sequence = manager._dispatch_sequence
    pending.body.bundle_version = "v1"
    pending.body.bundle_revision = uuid7()
    original_body = pending.body.model_dump_json()
    manager._pending_publications[file] = pending

    for now, expected_sends, retry_at in [(100, 1, 102), (101, 1, 102), (102, 2, 104), (103, 2, 104)]:
        clock.return_value = now
        manager._publish_pending_results()
        assert client.publish_parse_result.call_count == expected_sends
        assert manager._pending_publications[file] is pending
        assert pending.next_attempt_time == retry_at
        assert manager._file_stats[file] is previous

    clock.return_value = 104
    manager._publish_pending_results()
    manager._publish_pending_results()

    assert client.publish_parse_result.call_count == 3
    assert all(call.args[0] is pending.body for call in client.publish_parse_result.call_args_list)
    assert pending.body.model_dump_json() == original_body
    assert manager._dispatch_sequence == 7
    assert not manager._pending_publications
    if recovers:
        assert manager._file_stats[file] is pending.stat
    else:
        assert manager._file_stats[file].num_dags == previous.num_dags
        assert manager._file_stats[file].last_finish_time == previous.last_finish_time
        assert manager._file_stats[file].last_attempt_time is not None


@mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", 32 * 1024)
@pytest.mark.parametrize("oversized_field", ["import_errors", "version_data", "parsed_definitions"])
def test_rejection_report_discards_oversized_parse_metadata(oversized_field):
    limit = 32 * 1024
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = [make_status_error(413), None]
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    original = _make_pending_publication(file)
    original.body.bundle_version = "v1"
    original.body.bundle_revision = uuid7()
    oversized = {
        "import_errors": {"a.py/member.py": "é" * limit},
        "version_data": {"metadata": "é" * limit},
        "parsed_definitions": ["a.py/member.py"] * limit,
    }
    setattr(original.body, oversized_field, oversized[oversized_field])
    assert len(original.body.model_dump_json().encode()) > limit
    manager._pending_publications[file] = original

    manager._publish_pending_results()

    report = client.publish_parse_result.call_args_list[1].args[0]
    assert len(report.model_dump_json().encode()) < limit
    assert DagParseResultBody.model_validate_json(report.model_dump_json()) == report
    assert report.bundle_version == original.body.bundle_version
    assert report.bundle_revision == original.body.bundle_revision
    assert report.version_data is None
    assert report.parsed_definitions == []
    assert list(report.import_errors) == ["a.py"]
    assert manager._file_stats[file].import_errors == 1
    assert not manager._pending_publications


@mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", 32 * 1024)
def test_rejection_report_bounds_server_validation_message():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    message = "Unknown role: " + "é" * (32 * 1024)
    client.publish_parse_result.side_effect = [make_status_error(422, "invalid_dag", message=message), None]
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    manager._pending_publications[file] = _make_pending_publication(file)

    manager._publish_pending_results()

    report = client.publish_parse_result.call_args_list[1].args[0]
    assert "Unknown role: é" in report.import_errors["a.py"]
    assert len(report.model_dump_json().encode()) < 32 * 1024


def test_direct_manager_does_not_import_api_client(monkeypatch, mocker):
    monkeypatch.setitem(sys.modules, "airflow.dag_processing.api_client", None)
    namespace = runpy.run_path(sys.modules[DagFileProcessorManager.__module__].__file__)
    manager_class = namespace["DagFileProcessorManager"]
    bundle_manager = mocker.patch.object(manager_class, "_create_bundle_manager", autospec=True)
    bundle_manager.return_value.get_bundle.side_effect = ValueError("missing bundle")
    manager = manager_class(max_runs=1)

    manager._publish_pending_results()
    manager.after_run()
    request = DagCallbackRequest(
        filepath="a.py",
        dag_id="dag1",
        run_id="run1",
        is_failure_callback=False,
        bundle_name="testing",
        bundle_version="v1",
    )
    assert manager.prepare_callback_bundle(request) is None


@pytest.mark.parametrize("reason", ["bundle_inactive", "publication_superseded", None])
def test_refusal_unrelated_to_content_is_not_reported_as_an_import_error(reason):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = make_status_error(409, reason)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    manager._pending_publications[file] = _make_pending_publication(file)

    manager._publish_pending_results()

    client.publish_parse_result.assert_called_once()
    assert not manager._pending_publications


def test_refused_import_error_report_is_not_replaced_again():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.publish_parse_result.side_effect = make_status_error(413)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    manager._pending_publications[file] = _make_pending_publication(file)

    manager._publish_pending_results()

    assert client.publish_parse_result.call_count == 2
    assert not manager._pending_publications
    assert manager._file_stats[file].num_dags == 0


@mock.patch("airflow.dag_processing.manager.MAX_PUBLICATION_BYTES", 1024 * 1024)
def test_result_over_the_publication_limit_is_reported_without_sending_it():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    file = _get_file_infos(["a.py"])[0]
    work = _claim_priority_parse(manager, file)
    dag = SdkDAG("large", schedule=None, doc_md="x" * 1024 * 1024)
    dag.fileloc = "/worker/a.py"
    dag.relative_fileloc = "a.py"
    proc = mock.create_autospec(DagFileProcessorProcess, instance=True)
    proc.id = get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
    proc.start_time = time.monotonic()
    proc.had_callbacks = False
    proc.api_request_error = None
    proc.dispatch_sequence = 1
    proc.parse_source = DagParseSource()
    proc.parsing_result = DagFileParsingResult(
        fileloc="a.py", serialized_dags=[LazyDeserializedDAG.from_dag(dag)]
    )

    manager.handle_parsing_result(file, proc)

    pending = manager._pending_publications[file]
    assert pending.is_rejection_report
    assert pending.body.serialized_dags == []
    assert pending.body.import_errors == {
        "a.py": "The parsing result was not published: it exceeds the 1 MiB publication limit."
    }
    assert pending.body.result_unavailable
    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]
    client.publish_parse_result.assert_not_called()


def _make_retirement(cause: Exception) -> DagProcessorRegistrationRetired:
    retirement = DagProcessorRegistrationRetired("restart required")
    retirement.__cause__ = cause
    return retirement


@pytest.mark.parametrize(
    ("failure", "logged_retirement"),
    [
        pytest.param(None, None, id="acknowledged"),
        pytest.param(httpx2.ConnectError("unavailable"), None, id="transient"),
        pytest.param(RuntimeError("closed"), None, id="unexpected"),
        pytest.param(
            DagProcessorRegistrationRetired("retired"),
            ("DagProcessorRegistrationRetired", "retired"),
            id="retired",
        ),
        pytest.param(
            _make_retirement(make_status_error(409)), ("HTTPStatusError", "Rejected"), id="retired-by-api"
        ),
    ],
)
def test_shutdown_acknowledges_finished_work(failure, logged_retirement, caplog):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.restart_required = logged_retirement is not None
    client.acknowledge_work.side_effect = (
        [failure, None] if isinstance(failure, httpx2.ConnectError) else failure
    )
    manager = create_manager(max_runs=1, api_client=client)
    work = [make_work(bundle_name="testing", relative_fileloc="a.py") for _ in range(2)]
    get_api_work_source(manager)._pending_work_acks = [("callbacks", item) for item in work]

    manager.end()

    if failure is None:
        assert client.acknowledge_work.call_count == 2
        assert not get_api_work_source(manager)._pending_work_acks
    elif isinstance(failure, httpx2.ConnectError):
        assert client.acknowledge_work.call_args_list == [mock.call("callbacks", item) for item in work]
        assert get_api_work_source(manager)._pending_work_acks == [("callbacks", work[0])]
    else:
        client.acknowledge_work.assert_called_once()
        assert len(get_api_work_source(manager)._pending_work_acks) == 2
    if logged_retirement:
        error_type, error = logged_retirement
        assert {
            "event": "Unable to acknowledge requested work for the retired Dag processor Job",
            "error_type": error_type,
            "error": error,
            "log_level": "warning",
        } in caplog
        assert not any(event.get("exception") for event in caplog.entries)
    elif isinstance(failure, RuntimeError):
        error_event = next(
            event
            for event in caplog.entries
            if event["event"] == "Unable to acknowledge requested work before exiting"
        )
        assert error_event["log_level"] == "error"
        assert error_event.get("exception")
        exception = error_event["exception"][0]
        assert exception["exc_type"] == "RuntimeError"
        assert exception["exc_value"] == "closed"
        assert exception["frames"]


@mock.patch("airflow.dag_processing.manager.kill_child_processes_by_pids", autospec=True)
def test_shutdown_acknowledges_callbacks_that_confirmed_start_or_missing_targets(kill_pids):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    work = {}
    outcomes = {
        "started.py": ({0}, set()),
        "stopped.py": (set(), set()),
        "no_targets.py": (set(), {0}),
    }
    for file in _get_file_infos(list(outcomes)):
        processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
        processor.id = uuid7()
        processor.had_callbacks = True
        processor.is_ready = True
        processor.started_callbacks, processor.missing_callbacks = outcomes[str(file.rel_path)]
        processor.callback_retry_requested = False
        processor.api_request_error = None
        work[str(file.rel_path)] = make_work(bundle_name="testing", relative_fileloc=str(file.rel_path))
        get_api_work_source(manager)._callback_attempts[processor.id] = {0: work[str(file.rel_path)]}
        manager._processors[file] = processor

    manager.terminate()
    manager.end()

    assert client.acknowledge_work.call_args_list == [
        mock.call("callbacks", work["started.py"]),
        mock.call("callbacks", work["no_targets.py"]),
    ]
    assert get_api_work_source(manager).has_outstanding_work()
    for processor in manager._processors.values():
        processor.kill.assert_called_once_with(signal.SIGTERM, escalation_delay=5.0)
    kill_pids.assert_called_once_with([processor.pid for processor in manager._processors.values()])


@pytest.mark.parametrize(
    ("api_mode", "blocked_by"),
    [(False, "processor"), (True, "processor"), (True, "publication")],
    ids=["database-import", "api-import", "api-publication"],
)
@mock.patch.object(SecretCache, "init", autospec=True)
@mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True, return_value=10)
def test_parsing_loop_refills_ordinary_work_behind_a_busy_priority_request(
    monotonic, init_cache, mocker, api_mode, blocked_by, tmp_path
):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True) if api_mode else None
    manager = create_manager(
        max_runs=-1,
        api_client=client,
        parallelism=2,
        file_process_interval=3600,
        file_parsing_sort_mode="modified_time",
    )
    busy = DagFileInfo(bundle_name="busy", rel_path=Path("busy.py"), bundle_path=tmp_path)
    ready = DagFileInfo(bundle_name="healthy", rel_path=Path("ready.py"), bundle_path=tmp_path)
    finished_at = timezone.utcnow()
    manager._file_stats[ready] = DagFileStat(last_finish_time=finished_at)
    getmtime = mocker.patch("airflow.dag_processing.manager.os.path.getmtime", autospec=True, return_value=0)
    for file in (busy, ready):
        manager._bundle_parse_sources[file.bundle_name] = DagParseSource()
    manager._bundles_waiting_for_refresh.add(busy.bundle_name)
    manager._add_files_to_queue([busy], mode="frontprio")
    if api_mode:
        work = make_work(bundle_name=busy.bundle_name, relative_fileloc=str(busy.rel_path))
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
            work=work, inventory_sequence=0
        )

    def create_process():
        processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
        processor.id = uuid7()
        processor.had_callbacks = False
        processor.is_ready = False
        processor.start_time = 10
        return processor

    if blocked_by == "processor":
        manager._processors[busy] = create_process()
    else:
        manager._pending_publications[busy] = mock.create_autospec(PendingDagPublication, instance=True)

    occupying = DagFileInfo(bundle_name="healthy", rel_path=Path("occupying.py"), bundle_path=tmp_path)
    manager._processors[occupying] = create_process()

    def heartbeat():
        iteration = manager._num_run
        monotonic.return_value = 10 + iteration
        if iteration == 1:
            getmtime.assert_not_called()
            del manager._processors[occupying]
        elif iteration == 2:
            assert getmtime.call_count == 2
            getmtime.return_value = finished_at.timestamp() + 1
        elif 3 <= iteration <= 6:
            assert getmtime.call_count == 2
            assert ready not in manager._processors
        elif iteration == 7:
            assert getmtime.call_count == 4
            assert ready in manager._processors
            assert busy in manager._file_queue
            assert busy in manager._priority_files
            manager._processors.pop(busy, None)
            manager._pending_publications.pop(busy, None)
            manager._bundles_waiting_for_refresh.remove(busy.bundle_name)

    manager.heartbeat = heartbeat
    known_files = {busy.bundle_name: {busy}, ready.bundle_name: {ready}}
    mocker.patch.object(
        DagFileProcessorManager,
        "_refresh_dag_bundles",
        autospec=True,
        side_effect=lambda _, known_files: known_files.update(
            {busy.bundle_name: {busy}, ready.bundle_name: {ready}}
        ),
    )
    for method in (
        "_service_processor_sockets",
        "_publish_pending_results",
        "_scan_stale_dags",
        "_cleanup_stale_bundle_versions",
        "print_stats",
    ):
        mocker.patch.object(DagFileProcessorManager, method, autospec=True)
    mocker.patch.object(DagFileProcessorManager, "claim_priority_files", autospec=True, return_value=[])
    mocker.patch.object(DagFileProcessorManager, "fetch_callbacks", autospec=True, return_value=[])
    mocker.patch.object(
        DagFileProcessorManager, "max_runs_reached", autospec=True, side_effect=[False] * 7 + [True]
    )
    prepare = mocker.patch.object(
        DagFileProcessorManager,
        "prepare_file_queue",
        autospec=True,
        side_effect=DagFileProcessorManager.prepare_file_queue,
    )
    create = mocker.patch.object(
        DagFileProcessorManager,
        "_create_process",
        autospec=True,
        side_effect=lambda *a, **kw: create_process(),
    )

    manager._run_parsing_loop()

    assert prepare.call_args_list == [mock.call(manager, known_files=known_files)] * 2
    assert [call.args[1] for call in create.call_args_list] == [ready, busy]
    assert set(manager._processors) == {busy, ready}
    assert not manager._file_queue
    assert not manager._priority_files
    if api_mode:
        assert (
            get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id
            == manager._processors[busy].id
        )


@mock.patch.object(DagFileProcessorManager, "prepare_file_queue", autospec=True)
@mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True)
def test_busy_queue_rescans_at_most_once_per_interval_until_it_finds_work(monotonic, prepare):
    manager = DagFileProcessorManager(max_runs=-1)
    manager._parallelism = 3
    busy, found = _get_file_infos(["busy.py", "found.py"])
    manager._processors[busy] = mock.create_autospec(DagFileProcessorProcess, instance=True)
    manager._file_queue[busy] = None
    interval = _BUSY_QUEUE_RESCAN_INTERVAL_SECONDS

    for now in (100, 100 + interval - 1, 100 + interval):
        monotonic.return_value = now
        manager._refill_file_queue({})
    assert prepare.call_count == 2

    prepare.side_effect = lambda self, known_files: self._file_queue.update({found: None})
    monotonic.return_value = 100 + 2 * interval
    manager._refill_file_queue({})
    assert prepare.call_count == 3

    # A rescan that found work does not delay the next one once that work is dispatched.
    del manager._file_queue[found]
    manager._processors[found] = mock.create_autospec(DagFileProcessorProcess, instance=True)
    prepare.side_effect = None
    monotonic.return_value += 1
    manager._refill_file_queue({})
    assert prepare.call_count == 4


@pytest.mark.parametrize("finish_on_poll", [2, 6], ids=["dispatch-iteration", "two-full-iterations"])
def test_finite_parsing_loop_emits_one_cycle_without_rescanning_at_capacity(mocker, tmp_path, finish_on_poll):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.claim_work.return_value = []
    manager = create_manager(
        max_runs=1,
        api_client=client,
        parallelism=1,
        file_parsing_sort_mode="modified_time",
        print_stats_interval=0,
        stale_bundle_cleanup_interval=0,
    )
    file = DagFileInfo(bundle_name="testing", rel_path=Path("only.py"), bundle_path=tmp_path)
    manager._bundle_parse_sources[file.bundle_name] = source = DagParseSource()
    mocker.patch.object(
        DagFileProcessorManager,
        "_refresh_dag_bundles",
        autospec=True,
        side_effect=lambda _, known_files: known_files.update({file.bundle_name: {file}}),
    )
    getmtime = mocker.patch("airflow.dag_processing.manager.os.path.getmtime", autospec=True, return_value=0)
    emit = mocker.patch("airflow.dag_processing.manager.emit_metrics", autospec=True)
    processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
    processor.id = uuid7()
    processor.start_time = time.monotonic()
    processor.had_callbacks = False
    processor.is_ready = False
    processor.parse_source = source
    processor.parsing_result = DagFileParsingResult(fileloc=str(file.rel_path), serialized_dags=[])
    processor.api_request_error = None
    mocker.patch.object(DagFileProcessorManager, "_create_process", autospec=True, return_value=processor)

    def service_sockets(_, timeout):
        assert poll.call_count <= finish_on_poll
        if poll.call_count == finish_on_poll:
            if finish_on_poll > 2:
                emit.assert_called_once()
            processor.is_ready = True

    poll = mocker.patch.object(
        DagFileProcessorManager, "_service_processor_sockets", autospec=True, side_effect=service_sockets
    )

    manager._run_parsing_loop()

    assert manager._file_stats[file].run_count == 1
    emit.assert_called_once()
    assert manager._parsing_start_time is None
    getmtime.assert_called_once_with(file.absolute_path)


def test_parsing_loop_acknowledges_finished_work_each_iteration(mocker):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    with selectors.DefaultSelector() as selector:
        manager = create_manager(
            max_runs=1,
            api_client=client,
            selector=selector,
            heartbeat=mock.Mock(spec=lambda: None, side_effect=[None, RuntimeError("Loop did not finish")]),
        )
        for method in (
            "_refresh_dag_bundles",
            "_queue_requested_files_for_parsing",
            "_scan_stale_dags",
            "_cleanup_stale_bundle_versions",
            "print_stats",
        ):
            mocker.patch.object(DagFileProcessorManager, method, autospec=True)
        mocker.patch.object(DagFileProcessorManager, "fetch_callbacks", autospec=True, return_value=[])
        work = make_work(bundle_name="testing", relative_fileloc="a.py")
        get_api_work_source(manager)._pending_work_acks = [("callbacks", work)]

        manager._run_parsing_loop()

    client.acknowledge_work.assert_called_once_with("callbacks", work)


@pytest.mark.parametrize(
    "outstanding", ["acknowledgment", "callback_claim", "callback_attempt", "priority_claim"]
)
def test_max_runs_waits_for_outstanding_requested_work(outstanding):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = create_manager(max_runs=1, api_client=client)
    manager._num_run = 1
    source = get_api_work_source(manager)
    work = make_work(bundle_name="testing", relative_fileloc="a.py")
    assert manager.max_runs_reached()

    if outstanding == "acknowledgment":
        source._pending_work_acks.append(("callbacks", work))
    elif outstanding == "callback_claim":
        source._callback_claims[1] = work
    elif outstanding == "callback_attempt":
        source._callback_attempts[uuid7()] = {0: work}
    else:
        source._priority_claims[work.id, work.claim_id] = PriorityParseClaim(work=work, inventory_sequence=1)

    assert not manager.max_runs_reached()


@pytest.mark.parametrize(
    ("waiting_on", "eligible"),
    [
        pytest.param("inventory_retry", ["ready"], id="retry-pending"),
        pytest.param("past_inventory_retry", ["blocked", "ready"], id="retry-due"),
        pytest.param("failed_publication", ["ready"], id="failed-publication-with-held-claim"),
    ],
)
def test_bundles_waiting_on_their_inventory_take_no_priority_claims(waiting_on, eligible, tmp_path):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.claim_work.return_value = []
    manager = create_manager(max_runs=1, api_client=client, parallelism=1)
    for name in ("blocked", "ready"):
        bundle = _make_bundle(tmp_path)
        bundle.name = name
        manager._dag_bundles.append(bundle)
    if waiting_on == "failed_publication":
        pending = mock.create_autospec(PendingBundleInventory, instance=True)
        pending.attempts = 1
        manager._pending_inventories["blocked"] = pending
        held = make_work("blocked")
        get_api_work_source(manager)._priority_claims[held.id, held.claim_id] = PriorityParseClaim(
            work=held, inventory_sequence=1
        )
    else:
        retry_in = 60 if waiting_on == "inventory_retry" else -1
        manager._bundle_inventory_retry_times["blocked"] = time.monotonic() + retry_in

    assert manager.claim_priority_files() == []

    # A claim held for the waiting bundle leaves the other bundles their capacity.
    client.claim_work.assert_called_once_with("priority", eligible, 1)


def _create_finished_finite_run(client, tmp_path) -> tuple[DagFileProcessorManager, DagFileInfo]:
    manager = create_manager(max_runs=1, api_client=client)
    bundle = _make_bundle(tmp_path)
    manager._dag_bundles.append(bundle)
    file = DagFileInfo(rel_path=Path("a.py"), bundle_name=bundle.name, bundle_path=tmp_path)
    manager._file_stats[file] = DagFileStat(run_count=1)
    manager._present_file_keys.add(file.presence_key)
    manager._num_run = 1
    return manager, file


@pytest.mark.parametrize(
    ("num_run", "parse_queued", "claims"),
    [
        pytest.param(0, False, True, id="runs-remaining"),
        pytest.param(1, True, False, id="quota-complete-reparse-queued"),
        pytest.param(1, False, False, id="parsing-finished"),
    ],
)
def test_finite_run_stops_claiming_requested_work_once_parsing_finishes(
    num_run, parse_queued, claims, tmp_path
):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.claim_work.return_value = []
    manager, file = _create_finished_finite_run(client, tmp_path)
    manager._num_run = num_run
    if parse_queued:
        manager._file_queue[file] = None
    callback = DagCallbackRequest(
        filepath="a.py", bundle_name=file.bundle_name, bundle_version=None, dag_id="dag", run_id="run"
    )
    held = get_api_work_source(manager)._retain_callback_claim(make_work(file.bundle_name, callback=callback))

    assert manager.claim_priority_files() == []
    # Callbacks already claimed still reach the queue, so the run can finish them and exit.
    assert manager.fetch_callbacks() == [held]
    assert [call.args[0] for call in client.claim_work.call_args_list] == (
        ["priority", "callbacks"] if claims else []
    )
    assert get_api_work_source(manager)._draining is not claims


@pytest.mark.parametrize("inventory", ["accepted", "pending", "conflicted"])
def test_finite_run_closes_admission_during_an_overlapping_reparse(tmp_path, inventory):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager, file = _create_finished_finite_run(client, tmp_path)
    process = mock.create_autospec(DagFileProcessorProcess, instance=True)
    process.id = uuid7()
    process.had_callbacks = False
    manager._processors[file] = process
    manager._bundle_versions[file.bundle_name] = None
    if inventory == "pending":
        pending = mock.create_autospec(PendingBundleInventory, instance=True)
        pending.attempts = 1
        manager._pending_inventories[file.bundle_name] = pending
    elif inventory == "conflicted":
        manager._conflicted_inventory_bundles.add(file.bundle_name)
    assert manager.claim_priority_files() == []
    client.claim_work.assert_not_called()
    assert not manager.max_runs_reached()
    manager._processors.clear()
    manager._pending_inventories.clear()
    manager._conflicted_inventory_bundles.clear()
    assert manager.max_runs_reached()

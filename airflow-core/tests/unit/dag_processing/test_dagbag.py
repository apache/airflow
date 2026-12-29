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
import inspect
import json
import os
import pathlib
import re
import sys
import textwrap
import warnings
import zipfile
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock
from unittest.mock import patch

import pytest
import structlog
from sqlalchemy import select

from airflow import settings
from airflow.dag_processing.dagbag import (
    BundleDagBag,
    DagBag,
    _get_bundle_team_name,
    _validate_executor_fields,
    sync_bag_to_db,
)
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.processor import DagFileParsingResult
from airflow.exceptions import (
    AirflowClusterPolicyError,
    AirflowDagDuplicatedIdException,
    UnknownExecutorException,
)
from airflow.executors.executor_loader import ExecutorLoader
from airflow.models.dag import DagModel
from airflow.models.dagwarning import DagWarning, DagWarningType
from airflow.models.errors import ParseImportError
from airflow.models.pool import Pool
from airflow.models.serialized_dag import SerializedDagModel
from airflow.sdk import DAG, BaseOperator, TaskGroup
from airflow.sdk.definitions.context import _AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME
from airflow.sdk.exceptions import AirflowConfigException, TaskGroupCycleDeprecationWarning
from airflow.sdk.importers import (
    AbstractDagImporter,
    DagImportResult,
    DagImportWarning,
    DagSourceCode,
    PythonDagImporter,
    find_file_dag_definitions,
    get_file_suffix,
)
from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from tests_common.pytest_plugin import AIRFLOW_ROOT_PATH
from tests_common.test_utils import db
from tests_common.test_utils.config import conf_vars
from unit import cluster_policies
from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)
from unit.models import TEST_DAGS_FOLDER

pytestmark = pytest.mark.db_test


def _standard_example_dags_folder() -> Path:
    """
    Return the filesystem path of the standard provider's ``example_dags``.

    Importing the provider lazily keeps the test module collectable in
    environments where the standard provider is not yet installed. The
    tests that actually need the folder will fail explicitly when the
    provider is missing, instead of breaking pytest collection.
    """
    from airflow.providers.standard import example_dags

    return Path(example_dags.__file__).parent


@pytest.fixture
def standard_example_dags_folder() -> Path:
    return _standard_example_dags_folder()


PY313 = sys.version_info >= (3, 13)

# Include the words "airflow" and "dag" in the file contents,
# tricking airflow into thinking these
# files contain a DAG (otherwise Airflow will skip them)
INVALID_DAG_WITH_DEPTH_FILE_CONTENTS = "def something():\n    return airflow_DAG\nsomething()"


def db_clean_up():
    db.clear_db_dags()
    db.clear_db_runs()
    db.clear_db_serialized_dags()
    db.clear_dag_specific_permissions()


class TestValidateExecutorFields:
    """Comprehensive tests for _validate_executor_fields function."""

    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_multi_team_disabled_ignores_bundle_name(self, mock_lookup):
        """Test that when multi_team is disabled, bundle_name is ignored and no team lookup occurs."""
        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="t1", executor="test.executor")

        # multi_team disabled by default, no need to add conf_vars
        _validate_executor_fields(dag, bundle_name="some_bundle")

        # Should call ExecutorLoader without team_name (defaults to None)
        mock_lookup.assert_called_once_with("test.executor", team_name=None, validate_teams=False)

    @patch(
        "airflow.dag_processing.bundles.manager.get_configured_bundle_team_names",
        return_value={"test_bundle": "test_team"},
    )
    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_multi_team_enabled_bundle_exists_with_team(self, mock_lookup, _mock_team_names):
        """Test successful team lookup when bundle exists and has team_name."""
        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="t1", executor="team.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            _validate_executor_fields(dag, bundle_name="test_bundle")

        # Should call ExecutorLoader with team from bundle config
        mock_lookup.assert_called_once_with("team.executor", team_name="test_team", validate_teams=False)

    @patch(
        "airflow.dag_processing.bundles.manager.get_configured_bundle_team_names",
        return_value={"test_bundle": None},
    )
    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_multi_team_enabled_bundle_exists_no_team(self, mock_lookup, _mock_team_names):
        """Test when bundle exists but has no team_name (None or empty)."""
        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="t1", executor="test.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            _validate_executor_fields(dag, bundle_name="test_bundle")

        mock_lookup.assert_called_once_with("test.executor", team_name=None, validate_teams=False)

    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_multiple_tasks_with_executors(self, mock_lookup):
        """Test that all tasks with executors are validated."""
        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="t1", executor="executor1")
            BaseOperator(task_id="t2", executor="executor2")
            BaseOperator(task_id="t3")  # No executor, should be skipped

        with conf_vars({("core", "multi_team"): "True"}):
            _validate_executor_fields(dag)

        # Should be called for each task with executor
        assert mock_lookup.call_count == 2
        mock_lookup.assert_any_call("executor1", team_name=None, validate_teams=False)
        mock_lookup.assert_any_call("executor2", team_name=None, validate_teams=False)

    @patch(
        "airflow.dag_processing.bundles.manager.get_configured_bundle_team_names",
        return_value={"test_bundle": "test_team"},
    )
    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_executor_validation_failure_with_team(self, mock_lookup, _mock_team_names):
        """Test executor validation failure when team is associated (team-specific error)."""
        # ExecutorLoader raises exception
        mock_lookup.side_effect = UnknownExecutorException("Executor not found")

        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="task1", executor="invalid.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(
                UnknownExecutorException,
                match=re.escape(
                    "Task 'task1' specifies executor 'invalid.executor', which is not available "
                    "for team 'test_team' (the team associated with DAG 'test-dag') or as a global executor. "
                    "Make sure 'invalid.executor' is configured for team 'test_team' or globally in your "
                    "[core] executor configuration, or update the task's executor to use one of the "
                    "configured executors for team 'test_team' or available global executors."
                ),
            ):
                _validate_executor_fields(dag, bundle_name="test_bundle")

    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_executor_validation_failure_no_team(self, mock_lookup):
        """Test executor validation failure when no team is associated (generic error)."""
        mock_lookup.side_effect = UnknownExecutorException("Executor not found")

        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="task1", executor="invalid.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(
                UnknownExecutorException,
                match=re.escape(
                    "Task 'task1' specifies executor 'invalid.executor', which is not available. "
                    "Make sure it is listed in your [core] executor configuration, or update the task's "
                    "executor to use one of the configured executors."
                ),
            ):
                _validate_executor_fields(dag)  # No bundle_name

    @patch(
        "airflow.dag_processing.bundles.manager.get_configured_bundle_team_names",
        return_value={"test_bundle": "test_team"},
    )
    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_global_executor_fallback_success(self, mock_lookup, _mock_team_names):
        """Test that team-specific executor failure falls back to global executor successfully."""
        # First call (team-specific) fails, second call (global) succeeds
        mock_lookup.side_effect = [UnknownExecutorException("Team executor not found"), None]

        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="task1", executor="global.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            # Should not raise exception due to global fallback
            _validate_executor_fields(dag, bundle_name="test_bundle")

        # Should call lookup twice: first for team, then for global
        assert mock_lookup.call_count == 2
        mock_lookup.assert_any_call("global.executor", team_name="test_team", validate_teams=False)
        mock_lookup.assert_any_call("global.executor", team_name=None, validate_teams=False)

    @patch(
        "airflow.dag_processing.bundles.manager.get_configured_bundle_team_names",
        return_value={"test_bundle": "test_team"},
    )
    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_global_executor_fallback_failure(self, mock_lookup, _mock_team_names):
        """Test that when both team-specific and global executors fail, appropriate error is raised."""
        # Both calls fail
        mock_lookup.side_effect = UnknownExecutorException("Executor not found")

        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="task1", executor="unknown.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            with pytest.raises(
                UnknownExecutorException,
                match=re.escape(
                    "Task 'task1' specifies executor 'unknown.executor', which is not available "
                    "for team 'test_team' (the team associated with DAG 'test-dag') or as a global executor. "
                    "Make sure 'unknown.executor' is configured for team 'test_team' or globally in your "
                    "[core] executor configuration, or update the task's executor to use one of the "
                    "configured executors for team 'test_team' or available global executors."
                ),
            ):
                _validate_executor_fields(dag, bundle_name="test_bundle")

        # Should call lookup twice: first for team, then for global fallback
        assert mock_lookup.call_count == 2
        mock_lookup.assert_any_call("unknown.executor", team_name="test_team", validate_teams=False)
        mock_lookup.assert_any_call("unknown.executor", team_name=None, validate_teams=False)

    @patch(
        "airflow.dag_processing.bundles.manager.get_configured_bundle_team_names",
        return_value={"test_bundle": "test_team"},
    )
    @patch.object(ExecutorLoader, "lookup_executor_name_by_str")
    def test_team_specific_executor_success_no_fallback(self, mock_lookup, _mock_team_names):
        """Test that when team-specific executor succeeds, global fallback is not attempted."""
        # First call (team-specific) succeeds
        mock_lookup.return_value = None

        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="task1", executor="team.executor")

        with conf_vars({("core", "multi_team"): "True"}):
            _validate_executor_fields(dag, bundle_name="test_bundle")

        # Should only call lookup once for team-specific executor
        mock_lookup.assert_called_once_with("team.executor", team_name="test_team", validate_teams=False)

    @pytest.mark.usefixtures("clean_executor_loader")
    def test_validate_executor_fields_does_not_access_database(self):
        """Regression test: executor validation during DAG parsing must not access the database.

        In Airflow 3, DAG parsing happens in isolated subprocesses where database access
        is blocked via block_orm_access(). The _validate_executor_fields function must
        validate executors using only local config (validate_teams=False), without querying
        the database to verify team names exist. If validate_teams were True, the call chain
        would reach Team.get_all_team_names() which does a DB query, raising RuntimeError
        in the parsing subprocess.
        """
        with DAG("test-dag", schedule=None) as dag:
            BaseOperator(task_id="t1", executor="LocalExecutor")

        with conf_vars(
            {
                ("core", "executor"): "LocalExecutor;team1=CeleryExecutor",
                ("core", "multi_team"): "True",
            }
        ):
            # Patch _validate_teams_exist_in_database to raise RuntimeError,
            # simulating what happens in the DAG parsing subprocess where DB is blocked.
            # If the fix is correct, this should never be called.
            with patch.object(
                ExecutorLoader,
                "_validate_teams_exist_in_database",
                side_effect=RuntimeError("Direct database access via the ORM is not allowed in Airflow 3.0"),
            ):
                # Should succeed without hitting the database
                _validate_executor_fields(dag)


def test_validate_executor_field_executor_not_configured():
    with DAG("test-dag", schedule=None) as dag:
        BaseOperator(task_id="t1", executor="test.custom.executor")
    with pytest.raises(
        UnknownExecutorException,
        match=re.escape(
            "Task 't1' specifies executor 'test.custom.executor', which is not available. "
            "Make sure it is listed in your [core] executor configuration, or update the task's "
            "executor to use one of the configured executors."
        ),
    ):
        _validate_executor_fields(dag)


def test_validate_executor_field():
    with DAG("test-dag", schedule=None) as dag:
        BaseOperator(task_id="t1", executor="test.custom.executor")
    with patch.object(ExecutorLoader, "lookup_executor_name_by_str"):
        _validate_executor_fields(dag)


def test_multi_team_dagbag_parsing_does_not_reload_bundles(tmp_path):
    """Parsing a multi-DAG file in multi-team mode must not instantiate DagBundlesManager or log bundles."""
    bundle_dir = tmp_path / "bundle_a"
    bundle_dir.mkdir()
    dag_file = bundle_dir / "multi_dag.py"
    dag_file.write_text(
        textwrap.dedent(
            """
            from airflow.sdk import DAG, BaseOperator

            for i in range(5):
                with DAG(f"multi_team_dag_{i}", schedule=None):
                    BaseOperator(task_id="t1")
            """
        )
    )
    bundle_config = [
        {
            "name": "bundle-a",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(bundle_dir)},
            "team_name": "team_a",
        },
        {
            "name": "broken-other-bundle",
            "classpath": "nonexistent.module.BrokenDagBundle",
            "kwargs": {},
            "team_name": "team_b",
        },
    ]

    with (
        conf_vars(
            {
                ("core", "multi_team"): "True",
                ("core", "load_examples"): "False",
                ("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config),
            }
        ),
        patch(
            "airflow.dag_processing.dagbag._get_bundle_team_name",
            wraps=_get_bundle_team_name,
        ) as spy_team_name,
        structlog.testing.capture_logs() as logs,
    ):
        dagbag = BundleDagBag(
            dag_folder=os.fspath(dag_file),
            bundle_path=bundle_dir,
            bundle_name="bundle-a",
            safe_mode=False,
            load_op_links=False,
        )

    assert not dagbag.import_errors
    assert len(dagbag.dags) == 5
    for i in range(5):
        assert dagbag.dags[f"multi_team_dag_{i}"].task_dict["t1"].pool == "default_pool_team_a"
    assert spy_team_name.call_count == 1
    loaded_messages = [entry["event"] for entry in logs if "DAG bundles loaded:" in entry.get("event", "")]
    assert loaded_messages == []


def test_get_bundle_team_name_edge_cases(tmp_path):
    """_get_bundle_team_name handles multi_team=False, None, missing/example bundles, and team bundles."""
    bundle_config = [
        {
            "name": "team-bundle",
            "classpath": "nonexistent.module.UnusedAtLookupTime",
            "kwargs": {},
            "team_name": "team_alpha",
        },
        {
            "name": "unscoped-bundle",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(tmp_path)},
        },
    ]

    with conf_vars(
        {
            ("core", "multi_team"): "False",
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config),
        }
    ):
        assert _get_bundle_team_name("team-bundle") is None

    with conf_vars(
        {
            ("core", "multi_team"): "True",
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config),
        }
    ):
        assert _get_bundle_team_name(None) is None
        assert _get_bundle_team_name("team-bundle") == "team_alpha"
        assert _get_bundle_team_name("unscoped-bundle") is None
        assert _get_bundle_team_name("example_dags") is None
        assert _get_bundle_team_name("nonexistent-bundle") is None


def _dag_source(dag_id: str) -> str:
    return f"from airflow.sdk import DAG\n\ndag = DAG({dag_id!r}, schedule=None)\n"


class TextDagImporter(AbstractDagImporter):
    """Builds one Dag per ``.dagtxt`` file, whose content is the dag_id."""

    supported_extensions = [".dagtxt"]

    def can_handle(self, definition):
        return get_file_suffix(definition) == ".dagtxt"

    def list_dag_definitions(self, bundle, *, safe_mode=True):
        yield from find_file_dag_definitions(bundle.path, self.supported_extensions)

    def import_definition(self, definition, bundle):
        return DagImportResult(
            definition=definition,
            dags=[DAG(definition.read_text().strip(), schedule=None)],
            warnings=[
                DagImportWarning(
                    source_reference=repr(definition),
                    message="Deprecated field",
                    warning_type="test:deprecated_field",
                    line_number=1,
                )
            ],
        )

    def get_source_code(self, definition, dag_id: str | None = None):
        return DagSourceCode(source_code=definition.read_text(), language="text")


class TestDagBag:
    def setup_class(self):
        db_clean_up()

    def teardown_class(self):
        db_clean_up()

    def test_dagbag_with_bundle_name(self, tmp_path):
        """Test that DagBag constructor accepts and stores bundle_name parameter."""
        dagbag = DagBag(dag_folder=os.fspath(tmp_path), bundle_name="test_bundle")
        assert dagbag.bundle_name == "test_bundle"

        # Test with None (default)
        dagbag2 = DagBag(dag_folder=os.fspath(tmp_path))
        assert dagbag2.bundle_name is None

    def test_dag_with_bundle_name(self, tmp_path):
        """Test that bundle_name is attached to each Dag in the DagBag."""
        dag_file = tmp_path / "test_dag.py"
        dag_file.write_text(
            "from airflow.sdk import dag\n\n"
            "@dag(schedule=None)\n"
            "def test_bundle_dag(): pass\n\n"
            "test_bundle_dag()\n"
        )
        dagbag = DagBag(dag_folder=os.fspath(tmp_path), bundle_name="test_bundle")

        assert len(dagbag.dags) > 0

        for dag in dagbag.dags.values():
            assert dag.bundle_name == "test_bundle"

        dagbag2 = DagBag(dag_folder=os.fspath(tmp_path))

        assert len(dagbag2.dags) > 0

        for dag in dagbag2.dags.values():
            assert dag.bundle_name is None

    @pytest.mark.parametrize(
        ("team_name", "operator_args", "expected_pool"),
        [
            pytest.param(
                "team_a",
                "",
                Pool.get_default_team_pool_name("team_a"),
                id="default-pool-replaced",
            ),
            pytest.param(
                "team_a",
                ', pool="custom_pool"',
                "custom_pool",
                id="custom-pool-preserved",
            ),
            pytest.param(
                None,
                "",
                Pool.DEFAULT_POOL_NAME,
                id="no-team",
            ),
        ],
    )
    @patch("airflow.dag_processing.bundles.manager.get_configured_bundle_team_names")
    def test_default_pool_replaced_with_team_pool(
        self,
        mock_team_names,
        tmp_path,
        team_name,
        operator_args,
        expected_pool,
    ):
        mock_team_names.return_value = {
            "test_bundle": team_name,
        }

        dag_file = tmp_path / "test_dag.py"
        dag_file.write_text(
            textwrap.dedent(
                f"""
                from airflow.sdk import dag

                from airflow.providers.standard.operators.empty import EmptyOperator

                @dag(schedule=None)
                def my_dag():
                    EmptyOperator(task_id="task1"{operator_args})

                my_dag()
                """
            )
        )

        with conf_vars({("core", "multi_team"): "True"}):
            dagbag = DagBag(
                dag_folder=os.fspath(tmp_path),
                bundle_name="test_bundle",
            )

        dag = dagbag.get_dag("my_dag")

        assert dag is not None
        assert not dagbag.import_errors
        assert dag.task_dict["task1"].pool == expected_pool

    def test_get_existing_dag(self, tmp_path, standard_example_dags_folder):
        """
        Test that we're able to parse some example DAGs and retrieve them
        """
        dagbag = DagBag(dag_folder=standard_example_dags_folder, bundle_name="test_bundle")

        some_expected_dag_ids = ["example_bash_operator", "example_python_operator"]

        for dag_id in some_expected_dag_ids:
            dag = dagbag.get_dag(dag_id)

            assert dag is not None
            assert dag_id == dag.dag_id

        assert dagbag.size() >= 7

    def test_get_non_existing_dag(self, tmp_path):
        """
        test that retrieving a non existing dag id returns None without crashing
        """
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        non_existing_dag_id = "non_existing_dag_id"
        assert dagbag.get_dag(non_existing_dag_id) is None

    def test_serialized_dag_not_existing_doesnt_raise(self, tmp_path, session):
        """
        test that retrieving a non existing dag id returns None without crashing
        """
        non_existing_dag_id = "non_existing_dag_id"
        assert session.scalar(select(True).where(SerializedDagModel.dag_id == non_existing_dag_id)) is None

    def test_dont_load_example(self, tmp_path):
        """
        test that the example are not loaded
        """
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        assert dagbag.size() == 0

    def test_safe_mode_heuristic_match(self, tmp_path):
        """
        With safe mode enabled, a file matching the discovery heuristics
        should be discovered.
        """
        path = tmp_path / "testfile.py"
        path.write_text("# airflow\n# DAG")

        with conf_vars({("core", "dags_folder"): os.fspath(path.parent)}):
            dagbag = DagBag(safe_mode=True)

        assert len(dagbag.dagbag_stats) == 1
        assert dagbag.dagbag_stats[0].file == path.name

    def test_safe_mode_heuristic_mismatch(self, tmp_path):
        """
        With safe mode enabled, a file not matching the discovery heuristics
        should not be discovered.
        """
        path = tmp_path / "testfile.py"
        path.write_text("")
        with conf_vars({("core", "dags_folder"): os.fspath(path.parent)}):
            dagbag = DagBag(safe_mode=True)
        assert len(dagbag.dagbag_stats) == 0

    def test_safe_mode_disabled(self, tmp_path):
        """With safe mode disabled, an empty python file should be discovered."""
        path = tmp_path / "testfile.py"
        path.write_text("")
        with conf_vars({("core", "dags_folder"): os.fspath(path.parent)}):
            dagbag = DagBag(safe_mode=False)
        assert len(dagbag.dagbag_stats) == 1
        assert dagbag.dagbag_stats[0].file == path.name

    def test_dagbag_stats_file_is_relative_path_with_mixed_separators(self, tmp_path):
        """
        Test that dagbag_stats.file contains a relative path even when DAGS_FOLDER
        and filepath have different path separators (simulates Windows behavior).

        On Windows, settings.DAGS_FOLDER may use forward slashes (e.g., 'C:/foo/dags')
        while filepath from os.path operations uses backslashes (e.g., 'C:\\foo\\dags\\my_dag.py').
        This test verifies that path normalization works correctly in such cases.

        See: https://github.com/apache/airflow/issues/XXXXX
        """
        path = tmp_path / "testfile.py"
        path.write_text("# airflow\n# DAG")

        # Simulate the Windows scenario where DAGS_FOLDER has forward slashes
        # but the filesystem returns paths with backslashes
        dags_folder_with_forward_slashes = path.parent.as_posix()
        with conf_vars({("core", "dags_folder"): dags_folder_with_forward_slashes}):
            dagbag = DagBag(safe_mode=True)

        assert len(dagbag.dagbag_stats) == 1
        assert dagbag.dagbag_stats[0].file == path.name

    def test_dagbag_stats_includes_bundle_info(self, tmp_path):
        """Test that FileLoadStat includes bundle_path and bundle_name from DagBag."""
        path = tmp_path / "testfile.py"
        path.write_text("# airflow\n# DAG")

        bundle_path = tmp_path / "bundle"
        bundle_path.mkdir()
        bundle_name = "test_bundle"

        with conf_vars({("core", "dags_folder"): os.fspath(path.parent)}):
            dagbag = DagBag(
                safe_mode=True,
                bundle_path=bundle_path,
                bundle_name=bundle_name,
            )

        assert len(dagbag.dagbag_stats) == 1
        stat = dagbag.dagbag_stats[0]
        assert stat.bundle_path == bundle_path
        assert stat.bundle_name == bundle_name

    def test_dagbag_stats_bundle_info_none_when_not_provided(self, tmp_path):
        """Test that FileLoadStat has None for bundle_path and bundle_name when not provided."""
        path = tmp_path / "testfile.py"
        path.write_text("# airflow\n# DAG")

        with conf_vars({("core", "dags_folder"): os.fspath(path.parent)}):
            dagbag = DagBag(safe_mode=True)

        assert len(dagbag.dagbag_stats) == 1
        stat = dagbag.dagbag_stats[0]
        assert stat.bundle_path is None
        assert stat.bundle_name is None

    def test_process_file_that_contains_multi_bytes_char(self, tmp_path):
        """
        test that we're able to parse file that contains multi-byte char
        """
        path = tmp_path / "testfile.py"
        path.write_text("\u3042")  # write multi-byte char (hiragana)

        dagbag = DagBag(dag_folder=os.fspath(path.parent))
        assert dagbag.process_file(os.fspath(path)) == []

    def test_process_file_duplicated_dag_id(self, tmp_path):
        """Loading a DAG with ID that already existed in a DAG bag should result in an import error."""
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        def create_dag():
            from airflow.sdk import dag

            @dag(schedule=None, default_args={"owner": "owner1"})
            def my_flow():
                pass

            my_dag = my_flow()  # noqa: F841

        source_lines = [line[12:] for line in inspect.getsource(create_dag).splitlines(keepends=True)[1:]]
        path1 = tmp_path / "testfile1.py"
        path2 = tmp_path / "testfile2.py"
        path1.write_text("".join(source_lines))
        path2.write_text("".join(source_lines))

        found_1 = dagbag.process_file(os.fspath(path1))
        assert len(found_1) == 1
        assert found_1[0].dag_id == "my_flow"
        assert dagbag.import_errors == {}
        dags_in_bag = dagbag.dags

        found_2 = dagbag.process_file(os.fspath(path2))
        assert len(found_2) == 0
        assert dagbag.import_errors[os.fspath(path2)].startswith(
            "AirflowDagDuplicatedIdException: Ignoring DAG"
        )
        assert dagbag.dags == dags_in_bag  # Should not change.

    def test_import_errors_use_relative_path_with_bundle(self, tmp_path):
        """Import errors should use relative paths when bundle_path is set."""
        bundle_path = tmp_path / "bundle"
        bundle_path.mkdir()
        dag_path = bundle_path / "subdir" / "my_dag.py"
        dag_path.parent.mkdir(parents=True)

        dag_path.write_text("from airflow.sdk import DAG\nraise ImportError('test error')")

        dagbag = DagBag(
            dag_folder=os.fspath(dag_path),
            bundle_path=bundle_path,
            bundle_name="test_bundle",
        )

        expected_relative_path = "subdir/my_dag.py"
        assert expected_relative_path in dagbag.import_errors
        # Absolute path should NOT be a key
        assert os.fspath(dag_path) not in dagbag.import_errors
        assert "test error" in dagbag.import_errors[expected_relative_path]

    def test_import_errors_use_relative_path_for_bagging_errors(self, tmp_path):
        """Errors during DAG bagging should use relative paths when bundle_path is set."""
        bundle_path = tmp_path / "bundle"
        bundle_path.mkdir()

        def create_dag():
            from airflow.sdk import dag

            @dag(schedule=None, default_args={"owner": "owner1"})
            def my_flow():
                pass

            my_flow()

        source_lines = [line[12:] for line in inspect.getsource(create_dag).splitlines(keepends=True)[1:]]
        path1 = bundle_path / "testfile1.py"
        path2 = bundle_path / "testfile2.py"
        path1.write_text("".join(source_lines))
        path2.write_text("".join(source_lines))

        dagbag = DagBag(
            dag_folder=os.fspath(bundle_path),
            bundle_path=bundle_path,
            bundle_name="test_bundle",
        )

        # The DAG should load successfully from one file
        assert "my_flow" in dagbag.dags

        # One file should have a duplicate DAG error - file order is not guaranteed
        assert len(dagbag.import_errors) == 1
        error_path = next(iter(dagbag.import_errors.keys()))

        # The error key should be a relative path (not absolute)
        # and of any of the two test files
        assert error_path in ("testfile1.py", "testfile2.py")
        # Absolute paths should NOT be keys
        assert os.fspath(path1) not in dagbag.import_errors
        assert os.fspath(path2) not in dagbag.import_errors
        assert "AirflowDagDuplicatedIdException" in dagbag.import_errors[error_path]

    def test_zip_skips_members_without_dag_markers(self, test_zip_path):
        dagbag = DagBag(dag_folder=test_zip_path)

        assert f"{test_zip_path}/test_zip.py" in dagbag.parsed_definitions
        assert f"{test_zip_path}/file_no_airflow_dag.py" not in dagbag.parsed_definitions

    def test_zip_member_path_imports_only_that_member(self, tmp_path):
        zipped = tmp_path / "dags.zip"
        with zipfile.ZipFile(zipped, "w") as zf:
            zf.writestr("first.py", _dag_source("first"))
            zf.writestr("second.py", _dag_source("second"))

        dagbag = DagBag(dag_folder=zipped / "first.py", bundle_path=tmp_path, bundle_name="test_bundle")

        assert dagbag.dag_ids == ["first"]
        assert dagbag.dags["first"].relative_fileloc == "dags.zip/first.py"
        assert dagbag.parsed_definitions == ["dags.zip/first.py"]

    @pytest.mark.parametrize("dag_folder", ["", "corrupt.zip"], ids=["bundle", "archive"])
    def test_discovery_errors_use_relative_path_with_bundle(self, tmp_path, dag_folder):
        (tmp_path / "corrupt.zip").write_bytes(b"not a zip")

        dagbag = DagBag(dag_folder=tmp_path / dag_folder, bundle_path=tmp_path, bundle_name="test_bundle")

        assert list(dagbag.import_errors) == ["corrupt.zip"]

    def test_dag_source_codes(self, tmp_path):
        (tmp_path / "plain.py").write_text(_dag_source("plain"))
        with zipfile.ZipFile(tmp_path / "dags.zip", "w") as zf:
            zf.writestr("member.py", _dag_source("member"))

        dagbag = DagBag(dag_folder=tmp_path, bundle_path=tmp_path, bundle_name="test_bundle")

        assert dagbag.dag_source_codes == {
            "plain": DagSourceCode(source_code=_dag_source("plain"), language="python"),
            "member": DagSourceCode(source_code=_dag_source("member"), language="python"),
        }

    def test_dag_source_codes_drops_stale_source_when_read_fails(self, tmp_path):
        dag_file = tmp_path / "plain.py"
        dag_file.write_text(_dag_source("plain"))
        dagbag = DagBag(dag_folder=tmp_path, bundle_path=tmp_path, bundle_name="test_bundle")
        dag_file.write_text(_dag_source("plain") + "# changed\n")

        with mock.patch.object(
            PythonDagImporter, "get_source_code", autospec=True, side_effect=OSError("unreadable")
        ):
            dagbag.process_file(os.fspath(dag_file), only_if_updated=True)

        assert "plain" in dagbag.dags
        assert dagbag.dag_source_codes == {}

    @mock.patch("airflow.dag_processing.collection.update_dag_parsing_results_in_db", autospec=True)
    def test_sync_bag_to_db_passes_parsed_files_and_source_codes(self, mock_update, tmp_path):
        with zipfile.ZipFile(tmp_path / "dags.zip", "w") as zf:
            zf.writestr("member.py", _dag_source("member"))
        dagbag = DagBag(dag_folder=tmp_path, bundle_path=tmp_path, bundle_name="test_bundle")

        sync_bag_to_db(dagbag, "test_bundle", None, session=mock.sentinel.session)

        kwargs = mock_update.call_args.kwargs
        assert kwargs["files_parsed"] == {("test_bundle", "dags.zip/member.py"), ("test_bundle", "dags.zip")}
        assert kwargs["dag_source_codes"] == {
            "member": DagSourceCode(source_code=_dag_source("member"), language="python")
        }

    def test_zip(self, tmp_path, test_zip_path):
        """
        test the loading of a DAG within a zip file that includes dependencies
        """
        syspath_before = deepcopy(sys.path)
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        dagbag.process_file(test_zip_path)
        assert dagbag.get_dag("test_zip_dag")
        assert sys.path == syspath_before  # sys.path doesn't change
        assert not dagbag.import_errors

    @patch("airflow.sdk.importers.python_importer.timeout")
    @patch("airflow.dag_processing.dagbag.settings.get_dagbag_import_timeout")
    def test_process_dag_file_without_timeout(
        self, mocked_get_dagbag_import_timeout, mocked_timeout, tmp_path
    ):
        """
        Test dag file parsing without timeout
        """
        mocked_get_dagbag_import_timeout.return_value = 0

        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        dagbag.process_file(os.path.join(TEST_DAGS_FOLDER, "test_sensor.py"))
        mocked_timeout.assert_not_called()

        mocked_get_dagbag_import_timeout.return_value = -1
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        dagbag.process_file(os.path.join(TEST_DAGS_FOLDER, "test_sensor.py"))
        mocked_timeout.assert_not_called()

    @patch("airflow.sdk.importers.python_importer.timeout")
    @patch("airflow.dag_processing.dagbag.settings.get_dagbag_import_timeout")
    def test_process_dag_file_with_non_default_timeout(
        self, mocked_get_dagbag_import_timeout, mocked_timeout, tmp_path
    ):
        """
        Test customized dag file parsing timeout
        """
        timeout_value = 100
        mocked_get_dagbag_import_timeout.return_value = timeout_value

        # ensure the test value is not equal to the default value
        assert timeout_value != settings.conf.getfloat("core", "DAGBAG_IMPORT_TIMEOUT")

        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        dagbag.process_file(os.path.join(TEST_DAGS_FOLDER, "test_sensor.py"))

        mocked_timeout.assert_called_once_with(seconds=timeout_value, error_message=mock.ANY)

    @patch("airflow.dag_processing.dagbag.settings.get_dagbag_import_timeout")
    def test_check_value_type_from_get_dagbag_import_timeout(
        self, mocked_get_dagbag_import_timeout, tmp_path
    ):
        """
        Test correctness of value from get_dagbag_import_timeout
        """
        mocked_get_dagbag_import_timeout.return_value = "1"

        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        with pytest.raises(
            AirflowConfigException, match=r"Value \(1\) from get_dagbag_import_timeout must be int or float"
        ):
            dagbag.process_file(os.path.join(TEST_DAGS_FOLDER, "test_sensor.py"))

    @pytest.fixture
    def invalid_cron_dag(self) -> str:
        return os.path.join(TEST_DAGS_FOLDER, "test_invalid_cron.py")

    @pytest.fixture
    def invalid_cron_zipped_dag(self, invalid_cron_dag: str, tmp_path: pathlib.Path) -> str:
        zipped = tmp_path / "test_zip_invalid_cron.zip"
        with zipfile.ZipFile(zipped, "w") as zf:
            zf.write(invalid_cron_dag, os.path.basename(invalid_cron_dag))
        return os.fspath(zipped)

    @pytest.mark.parametrize("invalid_dag_name", ["invalid_cron_dag", "invalid_cron_zipped_dag"])
    def test_process_file_cron_validity_check(
        self, request: pytest.FixtureRequest, invalid_dag_name: str, tmp_path
    ):
        """Test if an invalid cron expression as schedule interval can be identified"""
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        assert len(dagbag.import_errors) == 0
        dagbag.process_file(request.getfixturevalue(invalid_dag_name))
        assert len(dagbag.import_errors) == 1
        assert len(dagbag.dags) == 0

    @pytest.mark.parametrize("batch_asset_events", [False, True])
    @pytest.mark.parametrize("explicit", [False, None])
    def test_process_file_compound_assets_require_batching(self, tmp_path, batch_asset_events, explicit):
        dag_file = tmp_path / "compound_assets.py"
        batching_argument = "" if explicit is None else f", batch_asset_events={explicit!r}"
        dag_file.write_text(
            textwrap.dedent(
                f"""
                from airflow.sdk import DAG, Asset, PartitionedAssetTimetable

                with DAG("compound_assets", schedule=PartitionedAssetTimetable(
                    Asset("a") & Asset("b"){batching_argument}
                )):
                    pass
                """
            )
        )
        with conf_vars({("scheduler", "batch_asset_events"): str(batch_asset_events)}):
            dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        if explicit is None:
            assert not dagbag.import_errors
            assert "compound_assets" in dagbag.dags
        else:
            assert not dagbag.dags
            assert list(dagbag.import_errors.values()) == [
                "AirflowTimetableInvalid: Asset AND conditions require batch_asset_events=True"
            ]

    def test_process_file_invalid_param_check(self, tmp_path):
        """
        test if an invalid param in the dags can be identified
        """
        invalid_dag_files = [
            "test_invalid_param.py",
            "test_invalid_param2.py",
            "test_invalid_param3.py",
            "test_invalid_param4.py",
        ]
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        assert len(dagbag.import_errors) == 0
        for file in invalid_dag_files:
            dagbag.process_file(os.path.join(TEST_DAGS_FOLDER, file))
        assert len(dagbag.import_errors) == len(invalid_dag_files)
        assert len(dagbag.dags) == 0

    def test_process_file_valid_param_check(self, tmp_path):
        """
        test if valid params in the dags param can be validated (positive test)
        """
        valid_dag_files = [
            "test_valid_param.py",
            "test_valid_param2.py",
        ]
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        assert len(dagbag.import_errors) == 0
        for file in valid_dag_files:
            dagbag.process_file(os.path.join(TEST_DAGS_FOLDER, file))
        assert len(dagbag.import_errors) == 0
        assert len(dagbag.dags) == len(valid_dag_files)

    @patch.object(DagModel, "get_current")
    def test_get_dag_without_refresh(self, mock_dagmodel, standard_example_dags_folder):
        """
        Test that, once a DAG is loaded, it doesn't get refreshed again if it
        hasn't been expired.
        """
        dag_id = "example_bash_operator"

        mock_dagmodel.return_value = DagModel()
        mock_dagmodel.return_value.last_expired = None
        mock_dagmodel.return_value.fileloc = "foo"

        class _TestDagBag(DagBag):
            import_calls = 0

            def _process_definition(self, importer, definition, *, only_if_updated):
                if os.path.basename(repr(definition)) == "example_bash_operator.py":
                    _TestDagBag.import_calls += 1
                return super()._process_definition(importer, definition, only_if_updated=only_if_updated)

        dagbag = _TestDagBag(dag_folder=standard_example_dags_folder)

        # Should not import the file again, since it's already loaded during init.
        assert dagbag.import_calls == 1
        assert dagbag.get_dag(dag_id) is not None
        assert dagbag.import_calls == 1

    @pytest.mark.parametrize(
        ("file_name", "expected_dag_id"),
        (
            pytest.param(
                "example_bash_operator.py",
                "example_bash_operator",
                id="example_bash_operator",
            ),
        ),
    )
    def test_get_dag_registration(self, file_name, expected_dag_id, standard_example_dags_folder):
        pytest.importorskip("system.standard")
        file_to_load = standard_example_dags_folder / file_name
        expected_path = standard_example_dags_folder.relative_to(AIRFLOW_ROOT_PATH) / file_name
        dagbag = DagBag(dag_folder=os.devnull)
        dagbag.process_file(os.fspath(file_to_load))
        dag = dagbag.get_dag(expected_dag_id)
        assert dag, f"{expected_dag_id} was bagged"
        assert dag.fileloc.endswith(str(expected_path))

    @pytest.mark.parametrize(
        ("expected"),
        (
            pytest.param(
                {
                    "test_zip_dag": "test_zip.zip/test_zip.py",
                    "test_zip_autoregister": "test_zip.zip/test_zip.py",
                },
                id="test_zip.zip",
            ),
        ),
    )
    def test_get_zip_dag_registration(self, test_zip_path, expected):
        dagbag = DagBag(dag_folder=os.devnull)
        dagbag.process_file(test_zip_path)
        for dag_id, path in expected.items():
            dag = dagbag.get_dag(dag_id)
            assert dag, f"{dag_id} was bagged"
            assert dag.fileloc.endswith(f"{pathlib.Path(test_zip_path).parent}/{path}")

    def test_dag_registration_with_failure(self):
        dagbag = DagBag(dag_folder=os.devnull)
        found = dagbag.process_file(str(TEST_DAGS_FOLDER / "test_invalid_dup_task.py"))
        assert found == []

    @pytest.fixture
    def zip_with_valid_dag_and_dup_tasks(self, tmp_path: pathlib.Path) -> str:
        failing_dag_file = TEST_DAGS_FOLDER / "test_invalid_dup_task.py"
        working_dag_file = TEST_DAGS_FOLDER / "test_example_bash_operator.py"
        zipped = tmp_path / "test_zip_invalid_dup_task.zip"
        with zipfile.ZipFile(zipped, "w") as zf:
            zf.write(failing_dag_file, failing_dag_file.name)
            zf.write(working_dag_file, working_dag_file.name)
        return os.fspath(zipped)

    def test_dag_registration_with_failure_zipped(self, zip_with_valid_dag_and_dup_tasks):
        dagbag = DagBag(dag_folder=os.devnull)
        found = dagbag.process_file(zip_with_valid_dag_and_dup_tasks)
        assert len(found) == 1
        assert [dag.dag_id for dag in found] == ["test_example_bash_operator"]

    @patch.object(DagModel, "get_current")
    def test_refresh_py_dag(self, mock_dagmodel, tmp_path, standard_example_dags_folder):
        """
        Test that we can refresh an ordinary .py DAG
        """
        dag_id = "example_bash_operator"
        fileloc = str(standard_example_dags_folder / "example_bash_operator.py")

        mock_dagmodel.return_value = DagModel()
        mock_dagmodel.return_value.last_expired = datetime.max.replace(tzinfo=UTC)
        mock_dagmodel.return_value.fileloc = fileloc

        class _TestDagBag(DagBag):
            import_calls = 0

            def _process_definition(self, importer, definition, *, only_if_updated):
                if repr(definition) == fileloc:
                    _TestDagBag.import_calls += 1
                return super()._process_definition(importer, definition, only_if_updated=only_if_updated)

        dagbag = _TestDagBag(dag_folder=standard_example_dags_folder)

        assert dagbag.import_calls == 1
        dag = dagbag.get_dag(dag_id)
        assert dag is not None
        assert dag_id == dag.dag_id
        assert dagbag.import_calls == 2

    @patch.object(DagModel, "get_current")
    def test_refresh_packaged_dag(self, mock_dagmodel, test_zip_path):
        """
        Test that refreshing a packaged Dag re-imports only the archive member that defines it
        """
        with zipfile.ZipFile(test_zip_path, "a") as zf:
            zf.writestr(
                "other_dag.py",
                "from airflow.sdk import DAG\n\ndag = DAG(dag_id='other_dag', schedule=None)\n",
            )
        dag_id = "test_zip_dag"
        fileloc = os.path.realpath(os.path.join(test_zip_path, "test_zip.py"))

        mock_dagmodel.return_value = DagModel()
        mock_dagmodel.return_value.last_expired = datetime.max.replace(tzinfo=UTC)
        mock_dagmodel.return_value.fileloc = fileloc

        processed: list[str] = []

        class _TestDagBag(DagBag):
            def _process_definition(self, importer, definition, *, only_if_updated):
                processed.append(repr(definition))
                return super()._process_definition(importer, definition, only_if_updated=only_if_updated)

        dagbag = _TestDagBag(dag_folder=os.path.realpath(test_zip_path))
        assert "other_dag" in dagbag.dags
        processed.clear()

        dag = dagbag.get_dag(dag_id)

        assert dag.dag_id == dag_id
        assert processed == [fileloc]

    def process_dag(self, create_dag, tmp_path):
        """
        Helper method to process a file generated from the input create_dag function.
        """
        # write source to file
        source = textwrap.dedent("".join(inspect.getsource(create_dag).splitlines(True)[1:-1]))
        path = tmp_path / "testfile.py"
        path.write_text(source)

        dagbag = DagBag(dag_folder=os.fspath(path.parent))
        found_dags = dagbag.process_file(os.fspath(path))
        return dagbag, found_dags, os.fspath(path)

    def validate_dags(self, expected_dag, actual_found_dags, actual_dagbag, should_be_found=True):
        actual_found_dag_ids = [dag.dag_id for dag in actual_found_dags]
        dag_id = expected_dag.dag_id
        actual_dagbag.log.info("validating %s", dag_id)
        assert (dag_id in actual_found_dag_ids) == should_be_found, (
            f'dag "{dag_id}" should {"" if should_be_found else "not "}'
            f'have been found after processing dag "{expected_dag.dag_id}"'
        )
        assert (dag_id in actual_dagbag.dags) == should_be_found, (
            f'dag "{dag_id}" should {"" if should_be_found else "not "}'
            f'be in dagbag.dags after processing dag "{expected_dag.dag_id}"'
        )

    def test_skip_cycle_dags(self, tmp_path):
        """
        Don't crash when loading an invalid (contains a cycle) DAG file.
        Don't load the dag into the DagBag either
        """

        # Define Dag to load
        def basic_cycle():
            import datetime

            from airflow.models.dag import DAG
            from airflow.providers.standard.operators.empty import EmptyOperator

            dag_name = "cycle_dag"
            default_args = {"owner": "owner1", "start_date": datetime.datetime(2016, 1, 1)}
            dag = DAG(dag_name, schedule=timedelta(days=1), default_args=default_args)

            # A -> A
            with dag:
                op_a = EmptyOperator(task_id="A")
                op_a.set_downstream(op_a)

            return dag

        test_dag = basic_cycle()

        # Perform processing dag
        dagbag, found_dags, file_path = self.process_dag(basic_cycle, tmp_path)

        # #Validate correctness
        # None of the dags should be found
        self.validate_dags(test_dag, found_dags, dagbag, should_be_found=False)
        assert file_path in dagbag.import_errors

    def test_process_file_nested_definition(self, tmp_path, test_zip_path):
        dagbag = DagBag(dag_folder=os.fspath(tmp_path), collect_dags=False)

        found_dags = dagbag.process_file(os.path.join(test_zip_path, "test_zip.py"))

        assert sorted(dag.dag_id for dag in found_dags) == ["test_zip_autoregister", "test_zip_dag"]

    def test_process_file_with_none(self, tmp_path):
        """
        test that process_file can handle Nones
        """
        dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        assert dagbag.process_file(None) == []

    def test_timeout_dag_errors_are_import_errors(self, tmp_path, caplog):
        """
        Test that if the DAG contains Timeout error it will be still loaded to DB as import_errors
        """
        dag_file = tmp_path / "timeout_dag.py"
        dag_file.write_text("""
import datetime
import time

import airflow
from airflow.providers.standard.operators.python import PythonOperator

time.sleep(1)  # Exceeds DAGBAG_IMPORT_TIMEOUT (0.01s), triggers timeout

with airflow.DAG(
    "import_timeout",
    start_date=datetime.datetime(2022, 1, 1),
    schedule=None) as dag:
    pass
""")

        with conf_vars({("core", "DAGBAG_IMPORT_TIMEOUT"): "0.01"}):
            dagbag = DagBag(dag_folder=os.fspath(tmp_path))

        assert dag_file.as_posix() in dagbag.import_errors
        assert "DagBag import timeout for" in caplog.text

    @staticmethod
    def _make_test_traceback(unparseable_filename: str, depth=None) -> str:
        python_311_marker = "           ^^^^^^^^^^^\n"
        python_313_marker = ["    ~~~~~~~~~^^\n"] if PY313 else []
        frames = (
            f'  File "{unparseable_filename}", line 3, in <module>\n    something()\n',
            *python_313_marker,
            f'  File "{unparseable_filename}", line 2, in something\n    return airflow_DAG\n{python_311_marker}',
        )
        depth = 0 if depth is None else -depth
        return (
            "Traceback (most recent call last):\n"
            + "".join(frames[depth:])
            + "NameError: name 'airflow_DAG' is not defined\n"
        )

    @pytest.mark.parametrize("depth", (None, 1))
    def test_import_error_tracebacks(self, tmp_path, depth):
        unparseable_filename = tmp_path.joinpath("dag.py").as_posix()
        with open(unparseable_filename, "w") as unparseable_file:
            unparseable_file.writelines(INVALID_DAG_WITH_DEPTH_FILE_CONTENTS)

        with contextlib.ExitStack() as cm:
            if depth is not None:
                cm.enter_context(conf_vars({("core", "dagbag_import_error_traceback_depth"): str(depth)}))
            dagbag = DagBag(dag_folder=unparseable_filename)
        import_errors = dagbag.import_errors

        assert unparseable_filename in import_errors
        assert import_errors[unparseable_filename] == self._make_test_traceback(unparseable_filename, depth)

    @pytest.mark.parametrize("depth", (None, 1))
    def test_import_error_tracebacks_zip(self, tmp_path, depth):
        invalid_zip_filename = (tmp_path / "test_zip_invalid.zip").as_posix()
        invalid_dag_filename = os.path.join(invalid_zip_filename, "dag.py")
        with zipfile.ZipFile(invalid_zip_filename, "w") as invalid_zip_file:
            invalid_zip_file.writestr("dag.py", INVALID_DAG_WITH_DEPTH_FILE_CONTENTS)

        with contextlib.ExitStack() as cm:
            if depth is not None:
                cm.enter_context(conf_vars({("core", "dagbag_import_error_traceback_depth"): str(depth)}))
            dagbag = DagBag(dag_folder=invalid_zip_filename)
        import_errors = dagbag.import_errors
        assert invalid_dag_filename in import_errors
        assert import_errors[invalid_dag_filename] == self._make_test_traceback(invalid_dag_filename, depth)

    @patch("airflow.settings.task_policy", cluster_policies.example_task_policy)
    def test_task_cluster_policy_violation(self):
        """
        test that file processing results in import error when task does not
        obey cluster policy.
        """
        dag_file = os.path.join(TEST_DAGS_FOLDER, "test_missing_owner.py")
        dag_id = "test_missing_owner"
        err_cls_name = "AirflowClusterPolicyViolation"

        dagbag = DagBag(dag_folder=dag_file)
        assert set() == set(dagbag.dag_ids)
        expected_import_errors = {
            dag_file: (
                f"""{err_cls_name}: DAG policy violation (DAG ID: {dag_id}, Path: {dag_file}):\n"""
                """Notices:\n"""
                """ * Task must have non-None non-default owner. Current value: airflow"""
            )
        }
        assert expected_import_errors == dagbag.import_errors

    @patch("airflow.settings.task_policy", cluster_policies.example_task_policy)
    def test_task_cluster_policy_nonstring_owner(self):
        """
        test that file processing results in import error when task does not
        obey cluster policy and has owner whose type is not string.
        """
        TEST_DAGS_CORRUPTED_FOLDER = pathlib.Path(__file__).parent.with_name("dags_corrupted")
        dag_file = os.path.join(TEST_DAGS_CORRUPTED_FOLDER, "test_nonstring_owner.py")
        dag_id = "test_nonstring_owner"
        err_cls_name = "AirflowClusterPolicyViolation"

        dagbag = DagBag(dag_folder=dag_file)
        assert set() == set(dagbag.dag_ids)
        expected_import_errors = {
            dag_file: (
                f"""{err_cls_name}: DAG policy violation (DAG ID: {dag_id}, Path: {dag_file}):\n"""
                """Notices:\n"""
                """ * owner should be a string. Current value: ['a']"""
            )
        }
        assert expected_import_errors == dagbag.import_errors

    @patch("airflow.settings.task_policy", cluster_policies.example_task_policy)
    def test_task_cluster_policy_obeyed(self):
        """
        test that dag successfully imported without import errors when tasks
        obey cluster policy.
        """
        dag_file = os.path.join(TEST_DAGS_FOLDER, "test_with_non_default_owner.py")

        dagbag = DagBag(dag_folder=dag_file)
        assert {"test_with_non_default_owner"} == set(dagbag.dag_ids)

        assert dagbag.import_errors == {}

    @patch("airflow.settings.dag_policy", cluster_policies.dag_policy)
    def test_dag_cluster_policy_obeyed(self):
        dag_file = os.path.join(TEST_DAGS_FOLDER, "test_dag_with_no_tags.py")

        dagbag = DagBag(dag_folder=dag_file)
        assert len(dagbag.dag_ids) == 0
        assert "has no tags" in dagbag.import_errors[dag_file]

    def test_dagbag_dag_collection(self):
        dagbag = DagBag(
            dag_folder=TEST_DAGS_FOLDER,
            collect_dags=False,
            bundle_name="test_collection",
        )
        # since collect_dags is False, dagbag.dags should be empty
        assert not dagbag.dags

        dagbag.collect_dags()
        assert dagbag.dags

        # test that dagbag.dags is not empty if collect_dags is True
        dagbag = DagBag(dag_folder=TEST_DAGS_FOLDER, bundle_name="test_collection")
        assert dagbag.dags

    def test_dabgag_captured_warnings(self):
        dag_file = os.path.join(TEST_DAGS_FOLDER, "test_dag_warnings.py")
        dagbag = DagBag(dag_folder=dag_file, collect_dags=False)
        assert dag_file not in dagbag.captured_warnings

        dagbag.collect_dags(dag_folder=dagbag.dag_folder, only_if_updated=False)
        assert dagbag.dagbag_stats[0].warning_num == 2
        assert dagbag.captured_warnings == {
            dag_file: (
                f"{dag_file}:46: DeprecationWarning: Deprecated Parameter",
                f"{dag_file}:48: UserWarning: Some Warning",
            )
        }
        # Python warning categories are not Dag warnings
        assert dagbag.dag_warnings == set()

        with warnings.catch_warnings():
            # Disable capture DeprecationWarning, and it should be reflected in captured warnings
            warnings.simplefilter("ignore", DeprecationWarning)
            dagbag.collect_dags(dag_folder=dagbag.dag_folder, only_if_updated=False)
            assert dag_file in dagbag.captured_warnings
            assert len(dagbag.captured_warnings[dag_file]) == 1
            assert dagbag.dagbag_stats[0].warning_num == 1

            # Disable all warnings, no captured warnings expected
            warnings.simplefilter("ignore")
            dagbag.collect_dags(dag_folder=dagbag.dag_folder, only_if_updated=False)
            assert dag_file not in dagbag.captured_warnings
            assert dagbag.dagbag_stats[0].warning_num == 0

    @pytest.fixture
    def warning_zipped_dag_path(self, tmp_path: pathlib.Path) -> str:
        warnings_dag_file = TEST_DAGS_FOLDER / "test_dag_warnings.py"
        zipped = tmp_path / "test_dag_warnings.zip"
        with zipfile.ZipFile(zipped, "w") as zf:
            zf.write(warnings_dag_file, warnings_dag_file.name)
        return os.fspath(zipped)

    def test_dabgag_captured_warnings_zip(self, warning_zipped_dag_path: str):
        in_zip_dag_file = f"{warning_zipped_dag_path}/test_dag_warnings.py"
        dagbag = DagBag(dag_folder=warning_zipped_dag_path)
        assert dagbag.dagbag_stats[0].warning_num == 2
        assert dagbag.captured_warnings == {
            in_zip_dag_file: (
                f"{in_zip_dag_file}:46: DeprecationWarning: Deprecated Parameter",
                f"{in_zip_dag_file}:48: UserWarning: Some Warning",
            )
        }

    def test_bundle_arguments_are_keyword_only(self, tmp_path):
        with pytest.raises(TypeError, match="positional"):
            DagBag("", True, True, False, tmp_path)

    @conf_vars({("dag_processor", "dag_importer_configs"): json.dumps([f"{__name__}.TextDagImporter"])})
    def test_custom_importer_dags_are_bound_to_their_definition(self, tmp_path):
        dag_file = tmp_path / "nested" / "text_dag.dagtxt"
        dag_file.parent.mkdir()
        dag_file.write_text("text_dag\n")

        dagbag = DagBag(dag_folder=tmp_path, bundle_path=tmp_path, bundle_name="test_bundle")

        dag = dagbag.dags["text_dag"]
        assert dag.fileloc == os.fspath(dag_file)
        assert dag.relative_fileloc == "nested/text_dag.dagtxt"
        assert dagbag.dag_source_codes == {
            "text_dag": DagSourceCode(source_code="text_dag\n", language="text")
        }
        assert dagbag.dag_warnings == {DagWarning("text_dag", "test:deprecated_field", "Deprecated field")}
        assert dagbag.captured_warnings == {
            os.fspath(dag_file): (f"{dag_file}:1: test:deprecated_field: Deprecated field",)
        }

    @staticmethod
    def _make_task_group_cycle_dag(*, cyclic: bool) -> DAG:
        with DAG(dag_id="test") as dag:
            with TaskGroup("group") as group:
                a = BaseOperator(task_id="a")
                b = BaseOperator(task_id="b")
            a >> BaseOperator(task_id="bridge", task_group=None if cyclic else group) >> b
        return dag

    def test_dag_warnings_task_group_cycle(self):
        dagbag = DagBag(dag_folder="", collect_dags=False)

        # Python ignores DeprecationWarning outside __main__, as in the Dag processor.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            dagbag.bag_dag(self._make_task_group_cycle_dag(cyclic=True))

        (warning,) = dagbag.dag_warnings
        assert (warning.dag_id, warning.warning_type) == ("test", DagWarningType.TASK_GROUP_CYCLE)
        assert "group and bridge depend on each other in a cycle." in warning.message

        with pytest.warns(TaskGroupCycleDeprecationWarning):
            dagbag.bag_dag(self._make_task_group_cycle_dag(cyclic=True))

        dagbag.bag_dag(self._make_task_group_cycle_dag(cyclic=False))
        assert dagbag.dag_warnings == set()

    @pytest.mark.parametrize(
        ("bagged_cyclic", "duplicate_cyclic"),
        [
            pytest.param(False, True, id="cyclic-duplicate-of-acyclic"),
            pytest.param(True, False, id="acyclic-duplicate-of-cyclic"),
        ],
    )
    def test_dag_warnings_task_group_cycle_ignores_rejected_duplicate(self, bagged_cyclic, duplicate_cyclic):
        dagbag = DagBag(dag_folder="", collect_dags=False)
        bagged = self._make_task_group_cycle_dag(cyclic=bagged_cyclic)
        bagged.fileloc = "/dags/bagged.py"
        duplicate = self._make_task_group_cycle_dag(cyclic=duplicate_cyclic)
        duplicate.fileloc = "/dags/duplicate.py"

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            dagbag.bag_dag(bagged)
            with pytest.raises(AirflowDagDuplicatedIdException):
                dagbag.bag_dag(duplicate)

        assert dagbag.dags["test"] is bagged
        assert {w.warning_type for w in dagbag.dag_warnings} == (
            {DagWarningType.TASK_GROUP_CYCLE} if bagged_cyclic else set()
        )

    @patch("airflow.dag_processing.dagbag.get_listener_manager", autospec=True)
    def test_end_from_trigger_with_listeners_names_task_and_dag(self, mock_get_listener_manager):
        mock_get_listener_manager.return_value.has_listeners = True
        with DAG("listener_dag", schedule=None) as dag:
            task = BaseOperator(task_id="deferring_task")
        task.end_from_trigger = True

        with pytest.raises(AirflowClusterPolicyError) as ctx:
            DagBag(dag_folder="", collect_dags=False).bag_dag(dag)

        assert str(ctx.value) == (
            "Listeners are not supported with end_from_trigger=True for deferrable operators. "
            "Task deferring_task in DAG listener_dag has end_from_trigger=True "
            "with listeners from plugins. Set end_from_trigger=False to use listeners."
        )

    def test_sigsegv_handling(self, tmp_path, caplog):
        """
        Test that a SIGSEGV in a DAG file is handled gracefully and does not crash the process.
        """
        # Create a DAG file that will raise a SIGSEGV
        dag_file = tmp_path / "bad_dag.py"
        dag_file.write_text(
            textwrap.dedent(
                """\
                import signal
                from airflow import DAG
                import os
                from airflow.decorators import task

                os.kill(os.getpid(), signal.SIGSEGV)

                with DAG('testbug'):
                    @task
                    def mytask():
                        print(1)
                    mytask()
                """
            )
        )

        dagbag = DagBag(dag_folder=os.fspath(tmp_path))
        assert "Received SIGSEGV signal while processing" in caplog.text
        assert dag_file.as_posix() in dagbag.import_errors

    def test_failed_signal_registration_does_not_crash_the_process(self, tmp_path, caplog):
        """Test that a ValueError raised by a signal setting on child process does not crash the main process.
        This was raised in test_dag_report.py module in api_fastapi/core_api/routes/public tests
        """
        dag_file = tmp_path / "test_dag.py"
        dag_file.write_text(
            textwrap.dedent(
                """\
                from airflow import DAG
                from airflow.decorators import task

                with DAG('testbug'):
                    @task
                    def mytask():
                        print(1)
                    mytask()
                """
            )
        )
        with mock.patch("airflow.sdk.importers.python_importer.signal.signal") as mock_signal:
            mock_signal.side_effect = ValueError("Invalid signal setting")
            DagBag(dag_folder=os.fspath(tmp_path))
            assert "SIGSEGV signal handler registration failed. Not in the main thread" in caplog.text


class TestBundlePathSysPath:
    """Tests for bundle_path sys.path handling in BundleDagBag."""

    def test_bundle_path_added_to_syspath(self, tmp_path):
        """Test that BundleDagBag adds bundle_path to sys.path when provided."""
        util_file = tmp_path / "bundle_util.py"
        util_file.write_text('def get_message(): return "Hello from bundle!"')

        dag_file = tmp_path / "test_dag.py"
        dag_file.write_text(
            textwrap.dedent(
                """\
                from airflow.sdk import DAG
                from airflow.operators.empty import EmptyOperator

                import sys
                import bundle_util

                with DAG('test_import', description=f"DAG with sys.path: {sys.path}"):
                    EmptyOperator(task_id="mytask")
                """
            )
        )

        assert str(tmp_path) not in sys.path

        dagbag = BundleDagBag(dag_folder=str(dag_file), bundle_path=tmp_path, bundle_name="test-bundle")

        # Check import was successful
        assert len(dagbag.dags) == 1
        assert not dagbag.import_errors

        dag = dagbag.get_dag("test_import")
        assert dag is not None
        assert str(tmp_path) in dag.description  # sys.path was enhanced during parse

        # Path remains in sys.path (no cleanup - intentional for ephemeral processes)
        assert str(tmp_path) in sys.path

        # Cleanup for other tests
        sys.path.remove(str(tmp_path))

    def test_bundle_path_not_duplicated(self, tmp_path):
        """Test that bundle_path is not added to sys.path if already present."""
        dag_file = tmp_path / "simple_dag.py"
        dag_file.write_text(
            textwrap.dedent(
                """\
                from airflow.sdk import DAG
                from airflow.operators.empty import EmptyOperator

                with DAG("simple_dag"):
                    EmptyOperator(task_id="mytask")
                """
            )
        )

        # Pre-add the path
        sys.path.append(str(tmp_path))
        count_before = sys.path.count(str(tmp_path))

        BundleDagBag(dag_folder=str(dag_file), bundle_path=tmp_path, bundle_name="test-bundle")

        # Should not add duplicate
        assert sys.path.count(str(tmp_path)) == count_before

        # Cleanup for other tests
        sys.path.remove(str(tmp_path))

    def test_dagbag_no_bundle_path_no_syspath_modification(self, tmp_path):
        """Test that no sys.path modification occurs when DagBag is used without bundle_path."""
        dag_file = tmp_path / "simple_dag.py"
        dag_file.write_text(
            textwrap.dedent(
                """\
                from airflow.sdk import DAG
                from airflow.operators.empty import EmptyOperator

                import sys

                with DAG("simple_dag", description=f"DAG with sys.path: {sys.path}") as dag:
                    EmptyOperator(task_id="mytask")
                """
            )
        )
        syspath_before = deepcopy(sys.path)
        dagbag = DagBag(dag_folder=str(dag_file))
        dag = dagbag.get_dag("simple_dag")

        assert str(tmp_path) not in dag.description
        assert sys.path == syspath_before


class TestBundleDagBagParsingContext:
    @pytest.mark.parametrize(
        ("bundle_name", "expected_dag_id"),
        [
            pytest.param("my-bundle", "from_my-bundle", id="sets-bundle-name"),
            pytest.param(None, "from_None", id="clears-stale-bundle-name"),
        ],
    )
    @mock.patch.dict(os.environ, {_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME: "stale-bundle"})
    def test_bundle_name_in_parsing_context(self, tmp_path, bundle_name, expected_dag_id):
        dag_file = tmp_path / "bundle_name_dag.py"
        dag_file.write_text(
            "from airflow.sdk import DAG, get_parsing_context\n"
            "\n"
            "dag = DAG(f'from_{get_parsing_context().bundle_name}', schedule=None)\n"
        )

        dagbag = BundleDagBag(dag_folder=str(dag_file), bundle_path=tmp_path, bundle_name=bundle_name)

        assert list(dagbag.dags) == [expected_dag_id]
        assert os.environ.get(_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME) == bundle_name
        sys.path.remove(str(tmp_path))


@pytest.fixture
def clean_import_errors():
    db.clear_db_import_errors()
    yield
    db.clear_db_import_errors()


LANG_SDK_FIXTURES = Path(__file__).parent / "lang_sdk_fixtures"


def _read_payloads(path: Path) -> list[dict]:
    recorded = json.loads(path.read_text())
    if "serialized_dags" in recorded:
        return [serialized["data"] for serialized in recorded["serialized_dags"]]
    # What the TS SDK's tests/conformance/serialize_typescript.ts writes: payloads keyed by Dag id.
    return list(recorded.values())


def _recorded_payloads() -> list:
    return [
        pytest.param(data, id=f"{path.stem}-{data['dag']['dag_id']}")
        for path in sorted(LANG_SDK_FIXTURES.glob("*.json"))
        for data in _read_payloads(path)
    ]


@pytest.mark.parametrize("data", _recorded_payloads())
def test_recorded_runtime_payloads_are_valid(data):
    DagSerialization.validate_serialized_dag(data)


@pytest.mark.parametrize("data", _recorded_payloads())
def test_recorded_runtime_payloads_mark_their_tasks_as_stubs(data):
    """ti_run derives arg_bindings only for a stub task, and a language runtime runs every task of a
    Dag defined in it, a TriggerDagRun one included, so each has to say so."""
    dag = DagSerialization.from_dict(data)
    for task_id, task in dag.task_dict.items():
        assert task.is_stub, task_id


@pytest.mark.parametrize("data", _recorded_payloads())
def test_recorded_runtime_payloads_say_whether_a_loop_terminal_expands(data):
    """ti_run builds a loop's context from whether its terminal task expands, a strict bool, so a
    terminal that leaves _needs_expansion out fails every task of the loop as it starts."""
    dag = DagSerialization.from_dict(data)
    for group in dag.task_group.get_task_group_dict().values():
        terminal_task_id = getattr(group, "terminal_task_id", None)
        if terminal_task_id is not None:
            assert isinstance(dag.get_task(terminal_task_id).get_needs_expansion(), bool), terminal_task_id


def _serialize_native_dag(dag_id: str, fileloc: str, relative_fileloc: str) -> dict:
    with DAG(dag_id, schedule=None) as dag:
        BaseOperator(task_id="extract")
    data = DagSerialization.to_dict(dag)
    data["dag"].update(fileloc=fileloc, relative_fileloc=relative_fileloc)
    return data


@contextlib.contextmanager
def _native_runtime(**results_by_file: list[str] | DagFileParsingResult):
    """
    Make the runtime of a ``.native`` file return what is given for that file's stem.

    A list names the Dags to serialize; a ``DagFileParsingResult`` is returned as it is.
    """

    def run(*, path, bundle_path, bundle_name, dag_file_rel_path, logger):
        result = results_by_file[Path(path).stem]
        if isinstance(result, DagFileParsingResult):
            return result
        return DagFileParsingResult(
            fileloc=os.fspath(path),
            serialized_dags=[
                LazyDeserializedDAG(data=_serialize_native_dag(dag_id, os.fspath(path), dag_file_rel_path))
                for dag_id in result
            ],
        )

    with (
        fake_coordinator(),
        patch.object(LangSDKDagFileProcessorProcess, "run", autospec=True, side_effect=run) as mock_run,
    ):
        yield mock_run


def _native_bag(tmp_path, dag_folder=None) -> DagBag:
    return DagBag(
        dag_folder=os.fspath(dag_folder or tmp_path),
        bundle_path=tmp_path,
        bundle_name="testing",
        parse_lang_sdk_files=True,
    )


class TestCoordinatorParsedFiles:
    """A file claimed by a coordinator's Dag importer is parsed by its runtime and bagged as SerializedDAGs."""

    @staticmethod
    def _reply(*dag_ids, **result):
        def reply(request, comms):
            dags = []
            for dag_id in dag_ids:
                with DAG(dag_id, schedule=None) as dag:
                    BaseOperator(task_id="extract")
                data = DagSerialization.to_dict(dag)
                data["dag"].update(fileloc=request.file, relative_fileloc="sub/dags.native")
                dags.append(LazyDeserializedDAG(data=data))
            return DagFileParsingResult(fileloc=request.file, serialized_dags=dags, **result)

        return reply

    @mock.patch.object(FakeCoordinator, "parse_dag", autospec=True)
    def test_native_file_is_bagged_as_serialized_dags(self, mock_parse_dag, tmp_path):
        mock_parse_dag.side_effect = play_runtime(self._reply("native_a", "native_b"))
        (tmp_path / "sub").mkdir()
        native = write_native_file(tmp_path / "sub" / "dags.native")

        with fake_coordinator():
            dagbag = _native_bag(tmp_path)

        assert dagbag.import_errors == {}
        assert sorted(dagbag.dag_ids) == ["native_a", "native_b"]
        dag = dagbag.dags["native_a"]
        assert isinstance(dag, SerializedDAG)
        assert isinstance(dag.task_dict["extract"], SerializedBaseOperator)
        assert (dag.fileloc, dag.relative_fileloc) == (os.fspath(native), "sub/dags.native")
        assert dag.bundle_name == "testing"
        assert dagbag.dag_source_codes["native_a"].source_code == "{}"
        assert dagbag.dag_source_codes["native_b"].source_code == "{}"

    def test_native_file_is_an_import_error_by_default(self, tmp_path):
        write_native_file(tmp_path / "dags.native")

        with _native_runtime(dags=["native_a"]) as mock_run:
            dagbag = DagBag(dag_folder=os.fspath(tmp_path), bundle_path=tmp_path, bundle_name="testing")

        assert dagbag.dags == {}
        assert dagbag.import_errors == {
            "dags.native": "A native Lang-SDK Dag is parsed only by the Dag processor"
        }
        mock_run.assert_not_called()

    def test_the_runtime_parses_the_file_in_its_bundle(self, tmp_path):
        (tmp_path / "sub").mkdir()
        native = write_native_file(tmp_path / "sub" / "dags.native")

        with _native_runtime(dags=["native_a"]) as mock_run:
            _native_bag(tmp_path)

        mock_run.assert_called_once_with(
            path=os.fspath(native),
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path="sub/dags.native",
            logger=mock.ANY,
        )

    @patch("airflow.settings.task_policy", cluster_policies.task_policy)
    @patch("airflow.settings.dag_policy", cluster_policies.dag_policy)
    def test_native_dags_skip_the_python_dag_checks(self, tmp_path):
        # The runtime path validates each Dag and applies the multi-team rules, so the bag does not.
        write_native_file(tmp_path / "dags.native")

        with _native_runtime(dags=["native_a"]):
            dagbag = _native_bag(tmp_path)

        assert dagbag.import_errors == {}
        assert dagbag.dag_ids == ["native_a"]

    def test_native_dag_with_the_id_of_a_python_dag_is_an_import_error(self, tmp_path):
        write_native_file(tmp_path / "dags.native")
        (tmp_path / "a_python.py").write_text(
            "from airflow.sdk import DAG\nwith DAG('shared_id', schedule=None): pass\n"
        )

        with _native_runtime(dags=["shared_id"]):
            dagbag = _native_bag(tmp_path)

        assert isinstance(dagbag.dags["shared_id"], DAG)
        assert dagbag.import_errors["dags.native"].startswith("AirflowDagDuplicatedIdException: ")

    def test_a_payload_that_cannot_be_deserialized_is_an_import_error(self, tmp_path):
        write_native_file(tmp_path / "dags.native")

        with (
            _native_runtime(dags=["native_a"]),
            patch.object(DagSerialization, "from_dict", side_effect=ValueError("bad payload")),
        ):
            dagbag = _native_bag(tmp_path)

        assert dagbag.dags == {}
        assert dagbag.import_errors == {"dags.native": "ValueError: bad payload"}

    def test_every_dag_of_a_runtime_result_is_bagged(self, tmp_path):
        write_native_file(tmp_path / "dags.native")
        result = DagFileParsingResult.model_validate_json(
            (LANG_SDK_FIXTURES / "java_native.json").read_text()
        )

        with _native_runtime(dags=result):
            dagbag = _native_bag(tmp_path)

        assert dagbag.import_errors == {}
        assert sorted(dagbag.dag_ids) == ["java_loop", "java_native", "java_once"]
        assert all(isinstance(dag, SerializedDAG) for dag in dagbag.dags.values())

    @pytest.mark.parametrize("data", _recorded_payloads())
    def test_every_recorded_runtime_payload_is_bagged(self, tmp_path, data):
        native = write_native_file(tmp_path / "dags.native")
        result = DagFileParsingResult(
            fileloc=os.fspath(native), serialized_dags=[LazyDeserializedDAG(data=data)]
        )

        with _native_runtime(dags=result):
            dagbag = _native_bag(tmp_path)

        dag = dagbag.dags[data["dag"]["dag_id"]]
        assert {t.task_id: t.downstream_task_ids for t in dag.tasks} == {
            t["__var"]["task_id"]: set(t["__var"].get("downstream_task_ids", []))
            for t in data["dag"]["tasks"]
        }

    @pytest.mark.usefixtures("clean_import_errors")
    def test_sync_bag_to_db_leaves_native_files_to_the_dag_processor(
        self, tmp_path, session, testing_dag_bundle
    ):
        db.clear_db_dags()
        db.clear_db_serialized_dags()
        write_native_file(tmp_path / "dags.native")
        write_native_file(tmp_path / "broken.native")
        (tmp_path / "a_python.py").write_text(
            "from airflow.sdk import DAG\nwith DAG('python_dag', schedule=None): pass\n"
        )
        session.add(ParseImportError(bundle_name="testing", filename="dags.native", stacktrace="stored"))
        session.commit()

        with _native_runtime(dags=["native_a"], broken=[]):
            dagbag = _native_bag(tmp_path)
            dagbag.import_errors["broken.native"] = "cannot start the runtime here"
            sync_bag_to_db(dagbag, "testing", None, session=session)

        assert isinstance(dagbag.dags["native_a"], SerializedDAG)
        assert set(session.scalars(select(DagModel.dag_id))) == {"python_dag"}
        assert {(e.filename, e.stacktrace) for e in session.scalars(select(ParseImportError))} == {
            ("dags.native", "stored")
        }

    @pytest.mark.usefixtures("clean_import_errors")
    def test_sync_bag_to_db_keeps_a_native_dag_whose_runtime_cannot_start(
        self, tmp_path, session, testing_dag_bundle
    ):
        db.clear_db_dags()
        native = write_native_file(tmp_path / "dags.native", command_error="no runtime")
        session.add(
            DagModel(
                dag_id="native_dag",
                bundle_name="testing",
                fileloc=os.fspath(native),
                relative_fileloc="dags.native",
                is_stale=False,
            )
        )
        session.commit()

        with fake_coordinator():
            dagbag = _native_bag(tmp_path)
            sync_bag_to_db(dagbag, "testing", None, session=session)

        assert dagbag.import_errors == {
            "dags.native": "Cannot start the Lang-SDK runtime: FileNotFoundError: no runtime"
        }
        assert session.scalar(select(DagModel.is_stale).where(DagModel.dag_id == "native_dag")) is False

    @pytest.mark.parametrize(
        ("spec", "reply", "message"),
        [
            pytest.param(
                {},
                lambda request, comms: None,
                "The Lang-SDK runtime exited with code 0 without a parse result",
                id="no-result",
            ),
            pytest.param(
                {"schema_version": "1999-01-01"},
                None,
                "Cannot start the Lang-SDK runtime: "
                "ValueError: Version '1999-01-01' not found in supervisor schema bundle",
                id="cannot-start",
            ),
            pytest.param(
                {},
                _reply(import_errors={"dags.native": "one failed", "main.ts": "two failed"}),
                "one failed\nmain.ts: two failed",
                id="runtime-errors",
            ),
        ],
    )
    def test_runtime_failures_are_import_errors(self, tmp_path, spec, reply, message):
        native = write_native_file(tmp_path / "dags.native", **spec)

        with (
            fake_coordinator(),
            mock.patch.object(FakeCoordinator, "parse_dag", autospec=True, side_effect=play_runtime(reply))
            if reply
            else contextlib.nullcontext(),
        ):
            dagbag = _native_bag(tmp_path, dag_folder=native)

        assert dagbag.dags == {}
        assert dagbag.import_errors == {"dags.native": message}

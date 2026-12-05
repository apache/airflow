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

import json
import logging
import os
from unittest import mock

import pytest

from airflow.cli import cli_parser
from airflow.cli.commands import dag_processor_command
from airflow.dag_processing.api_requested_work import ExecutionAPIWorkSource
from airflow.dag_processing.bundles.manager import _load_bundle_config_snapshot
from airflow.dag_processing.manager import DagBundleLoadError, DagFileProcessorManager
from airflow.exceptions import AirflowConfigException
from airflow.jobs.dag_processor_job_runner import DagProcessorJobRunner
from airflow.models.dagbundle import DagBundleModel
from airflow.utils.session import create_session

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dag_bundles

# The Dag processor resolves teams from the configured bundle partition, not the metadata DB, so
# that a fresh or reassigned deployment gets the right team before ``sync_bundles()`` has run.
BUNDLE_TEAMS = {
    "bundle_a": "team_a",
    "other_bundle_a": "team_a",
    "bundle_b": "team_b",
    "global_bundle": None,
}


@pytest.fixture
def dag_bundles_with_teams():
    with (
        conf_vars({("core", "multi_team"): "True"}),
        mock.patch.object(
            dag_processor_command, "get_configured_bundle_team_names", return_value=dict(BUNDLE_TEAMS)
        ),
    ):
        yield


@pytest.fixture(autouse=True)
def processor_credential():
    with conf_vars({("dag_processor", "execution_api_token_file"): "/run/processor.jwt"}):
        yield


class TestDagProcessorCommand:
    """
    Tests the CLI interface and that it correctly calls the DagProcessor
    """

    @classmethod
    def setup_class(cls):
        cls.parser = cli_parser.get_parser()

    @conf_vars({("core", "load_examples"): "False"})
    @mock.patch("airflow.cli.commands.dag_processor_command.DagProcessorJobRunner")
    def test_start_job(self, mock_runner):
        """Ensure that DagProcessorJobRunner is started"""
        args = self.parser.parse_args(["dag-processor"])
        dag_processor_command.dag_processor(args)
        mock_runner.return_value.run.assert_called_once_with()

    @conf_vars({("core", "load_examples"): "False"})
    @mock.patch("airflow.cli.commands.dag_processor_command.DagProcessorJobRunner")
    def test_bundle_names_passed(self, mock_runner, configure_testing_dag_bundle):
        args = self.parser.parse_args(["dag-processor", "--bundle-name", "testing"])
        with configure_testing_dag_bundle(os.devnull):
            dag_processor_command.dag_processor(args)
        assert mock_runner.call_args.kwargs["processor"].bundle_names_to_parse == ["testing"]
        assert mock_runner.call_args.kwargs["job"].bundle_names == ["testing"]

    @pytest.mark.usefixtures("dag_bundles_with_teams")
    @pytest.mark.parametrize(
        ("bundle_names", "expected_team_names"),
        [
            pytest.param(None, ["team_a", "team_b"], id="every-configured-bundle"),
            pytest.param(["bundle_a"], ["team_a"], id="one-bundle-of-a-team"),
            pytest.param(["bundle_a", "other_bundle_a"], ["team_a"], id="several-bundles-of-one-team"),
            pytest.param(["bundle_a", "bundle_b"], ["team_a", "team_b"], id="bundles-of-several-teams"),
            pytest.param(["bundle_a", "global_bundle"], ["team_a"], id="bundles-of-a-team-and-of-no-team"),
            pytest.param(["global_bundle"], [], id="bundle-of-no-team"),
            pytest.param(["unknown_bundle"], [], id="unknown-bundle"),
        ],
    )
    def test_get_team_names(self, bundle_names, expected_team_names):
        assert dag_processor_command._get_team_names(bundle_names) == expected_team_names

    @conf_vars({("core", "multi_team"): "False"})
    @mock.patch.object(
        dag_processor_command, "get_configured_bundle_team_names", return_value=dict(BUNDLE_TEAMS)
    )
    def test_get_team_names_returns_empty_outside_multi_team(self, mock_configured):
        assert dag_processor_command._get_team_names(["bundle_a"]) == []
        mock_configured.assert_not_called()

    @conf_vars({("core", "load_examples"): "False"})
    @mock.patch("airflow.cli.commands.dag_processor_command.DagProcessorJobRunner")
    @mock.patch("airflow.utils.cli.validate_dag_bundle_arg")
    @pytest.mark.usefixtures("dag_bundles_with_teams")
    def test_job_records_the_teams_owning_the_parsed_bundles(self, _, mock_runner):
        args = self.parser.parse_args(
            ["dag-processor", "--bundle-name", "bundle_a", "--bundle-name", "bundle_b"]
        )

        dag_processor_command.dag_processor(args)

        assert mock_runner.call_args.kwargs["job"].team_names == ["team_a", "team_b"]

    @mock.patch("airflow.cli.hot_reload.run_with_reloader")
    def test_dag_processor_with_dev_flag(self, mock_reloader):
        """Ensure that dag-processor with --dev flag uses hot-reload"""
        args = self.parser.parse_args(["dag-processor", "--dev"])
        dag_processor_command.dag_processor(args)

        # Verify that run_with_reloader was called
        mock_reloader.assert_called_once()
        # The callback function should be callable
        assert callable(mock_reloader.call_args[0][0])

    @conf_vars(
        {("core", "load_examples"): "False", ("profiling", "memray_trace_components"): "dag_processor"}
    )
    @mock.patch("airflow.cli.commands.dag_processor_command.run_command_with_daemon_option")
    @mock.patch("airflow.cli.commands.dag_processor_command.DagProcessorJobRunner")
    def test_memray_traces_the_job_and_not_the_parent_process(self, mock_runner, mock_daemon_option):
        """The callback runs on the far side of the daemon fork, so the tracer has to start there."""
        memray = mock.MagicMock()

        with mock.patch.dict("sys.modules", {"memray": memray}):
            dag_processor_command.dag_processor(self.parser.parse_args(["dag-processor"]))
            memray.Tracker.assert_not_called()

            mock_daemon_option.call_args.kwargs["callback"]()
            memray.Tracker.assert_called_once()

    @mock.patch("airflow.cli.commands.dag_processor_command.run_command_with_daemon_option", autospec=True)
    @mock.patch("airflow.dag_processing.api_client.DagProcessorAPIClient", autospec=True)
    @mock.patch.object(DagProcessorJobRunner, "run", autospec=True)
    @mock.patch(
        "airflow.cli.commands.dag_processor_command.DagFileProcessorManager",
        autospec=True,
        side_effect=DagFileProcessorManager,
    )
    @mock.patch("airflow.cli.hot_reload.run_with_reloader", autospec=True)
    @pytest.mark.parametrize("reload", [False, True], ids=["daemon", "hot-reload"])
    def test_api_manager_dependencies_are_created_in_the_child_callback(
        self,
        reloader,
        manager_class,
        run,
        client_class,
        daemon,
        configure_testing_dag_bundle,
        reload,
    ):
        with configure_testing_dag_bundle(os.devnull):
            args = self.parser.parse_args(
                ["dag-processor", "--bundle-name", "testing", *(["--dev"] if reload else [])]
            )
            dag_processor_command.dag_processor(args)
            client_class.assert_not_called()
            manager_class.assert_not_called()
            callback = reloader.call_args.args[0] if reload else daemon.call_args.kwargs["callback"]
            callback()
        assert client_class.call_args.kwargs["token_file"] == "/run/processor.jwt"
        assert client_class.call_args.kwargs["bundle_names"] == ["testing"]
        run.assert_called_once()
        (runner,) = run.call_args.args
        client = runner.processor.api_client
        assert client is client_class.return_value.__enter__.return_value
        manager_class.assert_called_once()
        assert manager_class.call_args.kwargs["api_client"] is client
        source = runner.processor.work_source
        assert isinstance(source, ExecutionAPIWorkSource)
        assert source.client is client
        assert runner.processor.work_source is source
        assert runner.processor.api_client is client
        client_class.return_value.__exit__.assert_called_once()

    @mock.patch("airflow.utils.cli.DagBundlesManager", autospec=True)
    @mock.patch("airflow.dag_processing.api_client.DagProcessorAPIClient", autospec=True)
    @mock.patch("airflow.cli.commands.dag_processor_command.run_command_with_daemon_option", autospec=True)
    def test_api_bundle_validation_does_not_construct_bundles(
        self, daemon, client_class, bundle_manager, configure_testing_dag_bundle
    ):
        with configure_testing_dag_bundle(os.devnull):
            dag_processor_command.dag_processor(
                self.parser.parse_args(["dag-processor", "--bundle-name", "testing"])
            )
            with pytest.raises(SystemExit, match="Bundles not found: missing"):
                dag_processor_command.dag_processor(
                    self.parser.parse_args(["dag-processor", "--bundle-name", "missing"])
                )
        daemon.assert_called_once()
        client_class.assert_not_called()
        bundle_manager.assert_not_called()

    @conf_vars(
        {
            ("dag_processor", "execution_api_token_file"): "/run/processor.jwt",
            ("core", "load_examples"): "False",
        }
    )
    @mock.patch("airflow.dag_processing.api_client.DagProcessorAPIClient", autospec=True)
    @mock.patch.object(DagProcessorJobRunner, "run", autospec=True, side_effect=RuntimeError("failed"))
    def test_api_client_closes_on_failure(self, run, client_class, configure_testing_dag_bundle):
        with configure_testing_dag_bundle(os.devnull), pytest.raises(RuntimeError, match="failed"):
            dag_processor_command._run_dag_processor_job(self.parser.parse_args(["dag-processor"]))
        assert client_class.call_args.kwargs["bundle_names"] == ["testing"]
        client_class.return_value.__exit__.assert_called_once()


@pytest.mark.parametrize(
    "entrypoint", [dag_processor_command.dag_processor, dag_processor_command._run_dag_processor_job]
)
@mock.patch.object(dag_processor_command, "_start_dag_processor", autospec=True)
def test_missing_credentials_fail_at_startup(start, entrypoint):
    with (
        conf_vars({("dag_processor", "execution_api_token_file"): ""}),
        pytest.raises(AirflowConfigException, match="execution_api_token_file.*airflow dag-processor-token"),
    ):
        entrypoint(cli_parser.get_parser().parse_args(["dag-processor"]))
    start.assert_not_called()


@pytest.mark.parametrize("verbose", [False, True])
@mock.patch.object(dag_processor_command, "_start_dag_processor", autospec=True)
@mock.patch("airflow.utils.cli.cli_action_loggers.on_pre_execution", autospec=True)
def test_processor_logging_without_database_audit(on_pre_execution, start, verbose, monkeypatch):
    root = logging.getLogger()
    original_level = root.level
    handler = logging.NullHandler(level=logging.INFO)
    monkeypatch.setattr(root, "handlers", [handler])
    root.setLevel(logging.INFO)
    try:
        args = cli_parser.get_parser().parse_args(["dag-processor", *(["--verbose"] if verbose else [])])
        dag_processor_command.dag_processor(args)
        assert root.level == handler.level == (logging.DEBUG if verbose else logging.INFO)
        start.assert_called_once_with(args)
        on_pre_execution.assert_not_called()
    finally:
        root.setLevel(original_level)


@pytest.mark.parametrize(("flags", "deactivate"), [([], True), (["--keep-unconfigured-bundles"], False)])
@mock.patch.object(
    dag_processor_command, "get_configured_bundle_names", autospec=True, return_value=frozenset()
)
@mock.patch.object(dag_processor_command, "DagBundlesManager", autospec=True)
@mock.patch("airflow.utils.cli.cli_action_loggers.on_pre_execution", autospec=True)
@pytest.mark.db_test
def test_trusted_catalog_provisioning(audit, manager, configured, flags, deactivate):
    args = cli_parser.get_parser().parse_args(["dag-processor-sync-bundles", *flags])
    args.func(args)
    manager.assert_called_once_with(allow_unimportable_bundles=True)
    manager.return_value.sync_bundles_to_db.assert_called_once_with(deactivate_missing=deactivate)
    manager.return_value.reassign_dags_with_unconfigured_bundles.assert_called_once_with()
    assert audit.call_args.kwargs["sub_command"] == "dag_processor_sync_bundles"


@pytest.mark.parametrize(("flag", "readiness"), [("--check-health", False), ("--check-ready", True)])
@mock.patch.object(dag_processor_command, "check_processor_health", autospec=True)
def test_local_probes_without_credentials(check_health, flag, readiness):
    with conf_vars({("dag_processor", "execution_api_token_file"): ""}):
        args = cli_parser.get_parser().parse_args(["dag-processor", flag])
        assert dag_processor_command.dag_processor(args) is check_health.return_value
    check_health.assert_called_once_with(readiness=readiness)


@mock.patch.object(
    DagProcessorJobRunner, "run", autospec=True, side_effect=DagBundleLoadError("broken bundle")
)
def test_unloadable_bundle_reports_startup_failure(run):
    args = cli_parser.get_parser().parse_args(["dag-processor"])
    with pytest.raises(SystemExit, match="^broken bundle$") as exit_info:
        dag_processor_command._run_dag_processor_job(args)
    assert exit_info.value.__suppress_context__


@pytest.fixture
def clean_bundle_catalog():
    clear_db_dag_bundles()
    yield
    clear_db_dag_bundles()


@mock.patch.object(dag_processor_command, "get_configured_bundle_names", autospec=True)
@mock.patch.object(dag_processor_command, "DagBundlesManager", autospec=True)
@pytest.mark.db_test
def test_catalog_provisioning_fails_when_a_configured_bundle_is_missing(
    sync, configured_names, clean_bundle_catalog
):
    configured_names.return_value = frozenset({"provisioned", "broken"})
    with create_session() as session:
        session.add(DagBundleModel(name="provisioned"))
    args = cli_parser.get_parser().parse_args(["dag-processor-sync-bundles"])

    with pytest.raises(SystemExit, match="^Could not provision Dag bundles: broken$"):
        args.func(args)
    sync.return_value.sync_bundles_to_db.assert_called_once()


@pytest.mark.db_test
def test_catalog_provisioning_does_not_need_bundle_classes(clean_bundle_catalog):
    """A migration image without a processor's custom bundle class can still provision the catalog."""
    config = [{"name": "custom", "classpath": "missing_company.bundles.CustomBundle", "kwargs": {}}]
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(config),
        }
    ):
        _load_bundle_config_snapshot.cache_clear()
        try:
            args = cli_parser.get_parser().parse_args(["dag-processor-sync-bundles"])
            args.func(args)
        finally:
            _load_bundle_config_snapshot.cache_clear()
    with create_session() as session:
        bundle = session.get(DagBundleModel, "custom")
        assert (bundle.active, bundle.signed_url_template) == (True, None)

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

import contextlib
import importlib
import json
import logging
import os
import sys
from io import StringIO
from unittest import mock
from unittest.mock import MagicMock, patch

import psutil
import pytest
from celery import Celery

from airflow.cli import cli_parser
from airflow.executors import executor_loader
from airflow.providers.celery.cli import celery_command
from airflow.providers.celery.cli.celery_command import _bundle_cleanup_main, _run_stale_bundle_cleanup
from airflow.providers.common.compat.sdk import conf

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
)

PY313 = sys.version_info >= (3, 13)


@pytest.fixture(autouse=True)
def mock_configure_logging():
    # On Airflow 3.0+, worker() calls the real configure_logging(output=sys.stdout.buffer), leaking a
    # handler onto pytest's captured stdout that raises "I/O operation on closed file" in later tests.
    if not AIRFLOW_V_3_0_PLUS:
        yield
        return
    with mock.patch("airflow.sdk.log.configure_logging", autospec=True) as mock_configure:
        yield mock_configure


@pytest.fixture(autouse=False)
def conf_stale_bundle_cleanup_disabled():
    with conf_vars({("dag_processor", "stale_bundle_cleanup_interval"): "0"}):
        yield


@pytest.mark.backend("mysql", "postgres")
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestCeleryStopCommand:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @pytest.mark.parametrize(
        ("process_side_effect", "terminate_side_effect", "expected_terminate_calls"),
        [
            pytest.param(None, None, 1, id="worker-running"),
            pytest.param(psutil.NoSuchProcess(123), None, 0, id="stale-pid-file"),
            pytest.param(None, psutil.NoSuchProcess(123), 1, id="worker-exits-before-terminate"),
        ],
    )
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.psutil.Process", autospec=True)
    def test_stop_worker_handles_missing_process(
        self,
        mock_process,
        mock_setup_locations,
        process_side_effect,
        terminate_side_effect,
        expected_terminate_calls,
        tmp_path,
    ):
        args = self.parser.parse_args(["celery", "stop"])
        pid = 123
        path = tmp_path / "testfile"
        path.write_text(str(pid))
        mock_setup_locations.return_value = (os.fspath(path), None, None, None)
        mock_process.side_effect = process_side_effect
        mock_process.return_value.terminate.side_effect = terminate_side_effect

        celery_command.stop_worker(args)

        assert not path.exists()
        mock_process.assert_called_once_with(pid)
        assert mock_process.return_value.terminate.call_args_list == [mock.call()] * expected_terminate_calls

    @mock.patch("airflow.providers.celery.cli.celery_command.read_pid_from_pidfile", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    def test_same_pid_file_is_used_in_start_and_stop(
        self, mock_setup_locations, mock_celery_app, mock_read_pid_from_pidfile
    ):
        pid_file = "test_pid_file"
        mock_setup_locations.return_value = (pid_file, None, None, None)
        mock_read_pid_from_pidfile.return_value = None

        # Call worker
        worker_args = self.parser.parse_args(["celery", "worker", "--skip-serve-logs"])
        celery_command.worker(worker_args)
        assert mock_celery_app.worker_main.call_args
        args, _ = mock_celery_app.worker_main.call_args
        args_str = " ".join(map(str, args[0]))
        assert f"--pidfile {pid_file}" not in args_str

        # Call stop
        stop_args = self.parser.parse_args(["celery", "stop"])
        celery_command.stop_worker(stop_args)
        mock_read_pid_from_pidfile.assert_called_once_with(pid_file)

    @mock.patch("airflow.providers.celery.cli.celery_command.remove_existing_pidfile", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.read_pid_from_pidfile", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    @mock.patch("airflow.providers.celery.cli.celery_command.psutil.Process", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    def test_custom_pid_file_is_used_in_start_and_stop(
        self,
        mock_setup_locations,
        mock_process,
        mock_celery_app,
        mock_read_pid_from_pidfile,
        mock_remove_existing_pidfile,
    ):
        pid_file = "custom_test_pid_file"
        mock_setup_locations.return_value = (pid_file, None, None, None)
        # Call worker
        worker_args = self.parser.parse_args(["celery", "worker", "--skip-serve-logs", "--pid", pid_file])
        celery_command.worker(worker_args)
        assert mock_celery_app.worker_main.call_args
        args, _ = mock_celery_app.worker_main.call_args
        args_str = " ".join(map(str, args[0]))
        assert f"--pidfile {pid_file}" not in args_str

        stop_args = self.parser.parse_args(["celery", "stop", "--pid", pid_file])
        celery_command.stop_worker(stop_args)

        mock_read_pid_from_pidfile.assert_called_once_with(pid_file)
        mock_process.return_value.terminate.assert_called()
        mock_remove_existing_pidfile.assert_called_once_with(pid_file)


@pytest.mark.backend("mysql", "postgres")
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestWorkerStart:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @mock.patch("airflow.providers.celery.cli.celery_command.kombu.pools.reset", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Celery", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    @conf_vars({("celery", "pool"): "prefork"})
    def test_worker_started_with_required_arguments(
        self, mock_celery_app, mock_popen, mock_locations, mock_celery_cls, mock_pools_reset
    ):
        pid_file = "pid_file"
        mock_locations.return_value = (pid_file, None, None, None)
        mock_celery_cls.return_value = MagicMock(spec=Celery)
        concurrency = "1"
        celery_hostname = "celery_hostname"
        queues = "queue"
        autoscale = "2,5"
        args = self.parser.parse_args(
            [
                "celery",
                "worker",
                "--autoscale",
                autoscale,
                "--concurrency",
                concurrency,
                "--celery-hostname",
                celery_hostname,
                "--queues",
                queues,
                "--without-mingle",
                "--without-gossip",
            ]
        )

        celery_command.worker(args)

        mock_celery_app.worker_main.assert_called_once_with(
            [
                "worker",
                "-O",
                "fair",
                "--queues",
                queues,
                "--concurrency",
                int(concurrency),
                "--loglevel",
                conf.get("logging", "CELERY_LOGGING_LEVEL"),
                "--hostname",
                celery_hostname,
                "--autoscale",
                autoscale,
                "--without-mingle",
                "--without-gossip",
                "--pool",
                "prefork",
            ]
        )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="set_component_mp_start_method only exists on Airflow 3.3+"
    )
    @mock.patch("airflow.utils.process_utils.set_component_mp_start_method", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.kombu.pools.reset", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Celery", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_worker_applies_celery_mp_start_method(
        self, mock_celery_app, mock_popen, mock_locations, mock_celery_cls, mock_pools_reset, mock_set_mp
    ):
        # The worker pins its stdlib multiprocessing start method (serve_logs / bundle-cleanup /
        # SecretCache Manager) from [celery] mp_start_method before spawning any helper process.
        mock_locations.return_value = ("pid_file", None, None, None)
        mock_celery_cls.return_value = MagicMock(spec=Celery)
        args = self.parser.parse_args(["celery", "worker", "--concurrency", "1", "--queues", "queue"])

        celery_command.worker(args)

        mock_set_mp.assert_called_once_with("celery")


@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestWorkerLogLevel:
    @pytest.fixture(autouse=True)
    def _disable_cli_action_logging(self):
        with (
            patch("airflow.utils.cli.cli_action_loggers.on_pre_execution", autospec=True),
            patch("airflow.utils.cli.cli_action_loggers.on_post_execution", autospec=True),
        ):
            yield

    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @conf_vars({("logging", "celery_logging_level"): "INFO"})
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_worker_verbose_overrides_configured_celery_loglevel(
        self, mock_celery_app, mock_popen, mock_locations
    ):
        mock_locations.return_value = ("pid_file", None, None, None)
        args = self.parser.parse_args(["celery", "worker", "--verbose", "--skip-serve-logs"])

        celery_command.worker(args)

        worker_options = mock_celery_app.worker_main.call_args[0][0]
        assert worker_options[worker_options.index("--loglevel") + 1] == "DEBUG"


@pytest.mark.backend("mysql", "postgres")
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestWorkerMultiTeam:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Multi-team requires Airflow 3.2+")
    @mock.patch("airflow.providers.celery.cli.celery_command.conf", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.setup_locations", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor_utils.create_celery_app", autospec=True)
    @mock.patch("airflow.executors.base_executor.ExecutorConf", autospec=True)
    def test_worker_with_team_creates_team_specific_app(
        self, mock_executor_conf_class, mock_create_celery_app, mock_popen, mock_locations, mock_global_conf
    ):
        """Test that worker with --team parameter creates team-specific Celery app and uses ExecutorConf."""
        pid_file = "pid_file"
        mock_locations.return_value = (pid_file, None, None, None)

        # Mock global conf for stale bundle cleanup check
        mock_global_conf.getint.return_value = 0

        # Setup mock team config
        mock_team_config = mock_executor_conf_class.return_value
        mock_team_config.get.side_effect = lambda section, key, **kwargs: {
            ("logging", "CELERY_LOGGING_LEVEL"): "INFO",
            ("celery", "worker_autoscale"): None,
            ("celery", "pool"): "prefork",
            ("celery", "worker_umask"): "0o077",
        }.get((section, key), kwargs.get("fallback"))
        mock_team_config.getint.return_value = 0  # For stale_bundle_cleanup_interval
        mock_team_config.has_option.return_value = True

        # Setup mock team-specific Celery app
        mock_team_app = MagicMock(spec=Celery)
        mock_team_app.control.inspect.return_value.active_queues.return_value = None
        mock_create_celery_app.return_value = mock_team_app

        # Parse args with --team
        args = self.parser.parse_args(
            [
                "celery",
                "worker",
                "--team",
                "team_a",
                "--queues",
                "team_a_queue",
                "--concurrency",
                "2",
                "--skip-serve-logs",
            ]
        )

        # Call worker
        celery_command.worker(args)

        # Verify ExecutorConf was created with correct team name
        mock_executor_conf_class.assert_called_once_with(team_name="team_a")

        # Verify create_celery_app was called with team config
        mock_create_celery_app.assert_called_once_with(mock_team_config)

        # Verify team-specific app was used for worker_main
        mock_team_app.worker_main.assert_called_once()
        args_list = mock_team_app.worker_main.call_args[0][0]
        assert "--queues" in args_list
        assert "team_a_queue" in args_list

        # Verify team config was used for configuration reads
        # We expect at least 4 config reads: CELERY_LOGGING_LEVEL, LOGGING_LEVEL, pool, worker_umask
        assert mock_team_config.get.call_count >= 4
        assert mock_team_config.has_option.called

        # Verify global conf was NOT used for these worker-specific config reads
        # The global conf should not be accessed for celery or logging config in multi-team mode
        global_conf_calls = [
            call for call in mock_global_conf.get.call_args_list if call[0][0] in ("celery", "logging")
        ]
        assert len(global_conf_calls) == 0, (
            f"Global conf should not be used in multi-team mode, but was called: {global_conf_calls}"
        )

    # Test which covers the scenario of a new provider that supports teams running on an older version of
    # Airflow. It should be run only on Airflow versions below 3.2 and above or equal to 2.11. We should
    # expect the worker to throw an Airflow configuration exception.
    @pytest.mark.skipif(AIRFLOW_V_3_2_PLUS or not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 2.11-3.1")
    def test_worker_with_team_raises_on_older_airflow_versions(self):
        args = self.parser.parse_args(
            [
                "celery",
                "worker",
                "--team",
                "team_a",
            ]
        )

        with pytest.raises(SystemExit) as exc_info:
            celery_command.worker(args)

        assert "Multi-team Celery workers require Airflow version 3.2 or higher" in str(exc_info.value)


@pytest.mark.backend("mysql", "postgres")
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestWorkerFailure:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_worker_failure_gracefull_shutdown(self, mock_celery_app, mock_popen):
        args = self.parser.parse_args(["celery", "worker"])
        mock_celery_app.worker_main.side_effect = Exception("Mock exception to trigger runtime error")
        try:
            celery_command.worker(args)
        finally:
            mock_popen().terminate.assert_called()


@pytest.mark.backend("mysql", "postgres")
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestWorkerDuplicateHostnameCheck:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @pytest.mark.db_test
    @mock.patch("airflow.providers.celery.cli.celery_command.kombu.pools.reset", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Celery", autospec=True)
    def test_worker_fails_when_hostname_already_exists(self, mock_celery_cls, mock_pools_reset):
        """Test that worker command fails when trying to start a worker with a duplicate hostname."""
        args = self.parser.parse_args(["celery", "worker", "--celery-hostname", "existing_host"])

        mock_temp_app = MagicMock(spec=Celery)
        mock_temp_app.control.inspect.return_value.active_queues.return_value = {
            "celery@existing_host": [{"name": "queue1"}],
        }
        mock_celery_cls.return_value = mock_temp_app

        # Test that SystemExit is raised with appropriate error message
        with pytest.raises(SystemExit) as exc_info:
            celery_command.worker(args)

        assert "existing_host" in str(exc_info.value)
        assert "already running" in str(exc_info.value)
        # Pool cleanup must run even when the check raises — see issue #59707
        mock_temp_app.close.assert_called_once()
        mock_pools_reset.assert_called_once()

    @pytest.mark.db_test
    @mock.patch("airflow.providers.celery.cli.celery_command.kombu.pools.reset", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Celery", autospec=True)
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_worker_starts_when_hostname_is_unique(
        self, mock_celery_app, mock_popen, mock_celery_cls, mock_pools_reset
    ):
        """Test that worker command succeeds when the hostname is unique."""
        args = self.parser.parse_args(["celery", "worker", "--celery-hostname", "new_host"])

        mock_temp_app = MagicMock(spec=Celery)
        mock_temp_app.control.inspect.return_value.active_queues.return_value = {
            "celery@existing_host": [{"name": "queue1"}],
        }
        mock_celery_cls.return_value = mock_temp_app

        # Worker should start successfully
        celery_command.worker(args)

        # Verify that worker_main was called on the real app, not the temp app
        assert mock_celery_app.worker_main.called
        mock_temp_app.worker_main.assert_not_called()
        # Real app's inspect must not be touched — it would pollute the worker's pools
        mock_celery_app.control.inspect.assert_not_called()
        # Pool cleanup must still run on the happy path
        mock_temp_app.close.assert_called_once()
        mock_pools_reset.assert_called_once()


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="configure_logging only called in Airflow 3+")
@mock.patch("airflow.utils.cli_action_loggers.on_pre_execution", autospec=True)
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestWorkerJsonLogs:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="json_output only passed to configure_logging on Airflow 3.1+"
    )
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_json_logs_defaults_to_false(
        self, mock_celery_app, mock_popen, mock_pre_exec, mock_configure_logging
    ):
        args = self.parser.parse_args(["celery", "worker"])
        celery_command.worker(args)
        mock_configure_logging.assert_called_once()
        _, kwargs = mock_configure_logging.call_args
        assert kwargs.get("json_output") is False

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="json_output only passed to configure_logging on Airflow 3.1+"
    )
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_json_logs_uses_global_logging_config(
        self, mock_celery_app, mock_popen, mock_pre_exec, mock_configure_logging
    ):
        args = self.parser.parse_args(["celery", "worker"])
        with conf_vars({("logging", "json_logs"): "True"}):
            celery_command.worker(args)
        mock_configure_logging.assert_called_once()
        _, kwargs = mock_configure_logging.call_args
        assert kwargs.get("json_output") is True

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="json_output only passed to configure_logging on Airflow 3.1+"
    )
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_celery_json_logs_overrides_global(
        self, mock_celery_app, mock_popen, mock_pre_exec, mock_configure_logging
    ):
        args = self.parser.parse_args(["celery", "worker"])
        with conf_vars({("logging", "json_logs"): "True", ("celery", "json_logs"): "False"}):
            celery_command.worker(args)
        mock_configure_logging.assert_called_once()
        _, kwargs = mock_configure_logging.call_args
        assert kwargs.get("json_output") is False

    @mock.patch("airflow.providers.celery.cli.celery_command.AIRFLOW_V_3_1_PLUS", False)
    @mock.patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_json_output_not_passed_on_airflow_3_0(
        self, mock_celery_app, mock_popen, mock_pre_exec, mock_configure_logging
    ):
        # Airflow 3.0.x's configure_logging has no json_output parameter; passing it
        # crashes the worker with TypeError. Ensure we omit it below Airflow 3.1.
        args = self.parser.parse_args(["celery", "worker"])
        with conf_vars({("logging", "json_logs"): "True"}):
            celery_command.worker(args)
        mock_configure_logging.assert_called_once()
        _, kwargs = mock_configure_logging.call_args
        assert "json_output" not in kwargs


@pytest.mark.backend("mysql", "postgres")
@pytest.mark.usefixtures("conf_stale_bundle_cleanup_disabled")
class TestFlowerCommand:
    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_run_command(self, mock_celery_app):
        args = self.parser.parse_args(
            [
                "celery",
                "flower",
                "--basic-auth",
                "admin:admin",
                "--broker-api",
                "http://username:password@rabbitmq-server-name:15672/api/",
                "--flower-conf",
                "flower_config",
                "--hostname",
                "my-hostname",
                "--port",
                "3333",
                "--url-prefix",
                "flower-monitoring",
            ]
        )

        celery_command.flower(args)
        mock_celery_app.start.assert_called_once_with(
            [
                "flower",
                conf.get("celery", "BROKER_URL"),
                "--address=my-hostname",
                "--port=3333",
                "--broker-api=http://username:password@rabbitmq-server-name:15672/api/",
                "--url-prefix=flower-monitoring",
                "--basic-auth=admin:admin",
                "--conf=flower_config",
            ]
        )

    def _test_run_command_daemon(self, mock_celery_app, mock_daemon, mock_setup_locations, mock_pid_file):
        mock_setup_locations.return_value = (
            "pidfile",
            "stdout",
            "stderr",
            "INVALID",
        )
        args = self.parser.parse_args(
            [
                "celery",
                "flower",
                "--basic-auth",
                "admin:admin",
                "--broker-api",
                "http://username:password@rabbitmq-server-name:15672/api/",
                "--flower-conf",
                "flower_config",
                "--hostname",
                "my-hostname",
                "--log-file",
                "/tmp/flower.log",
                "--pid",
                "/tmp/flower.pid",
                "--port",
                "3333",
                "--stderr",
                "/tmp/flower-stderr.log",
                "--stdout",
                "/tmp/flower-stdout.log",
                "--url-prefix",
                "flower-monitoring",
                "--daemon",
            ]
        )
        mock_open = mock.mock_open()
        with mock.patch("airflow.cli.commands.daemon_utils.open", mock_open):
            celery_command.flower(args)

        mock_celery_app.start.assert_called_once_with(
            [
                "flower",
                conf.get("celery", "BROKER_URL"),
                "--address=my-hostname",
                "--port=3333",
                "--broker-api=http://username:password@rabbitmq-server-name:15672/api/",
                "--url-prefix=flower-monitoring",
                "--basic-auth=admin:admin",
                "--conf=flower_config",
            ]
        )
        assert mock_daemon.mock_calls[:3] == [
            mock.call.DaemonContext(
                pidfile=mock_pid_file.return_value,
                files_preserve=None,
                stdout=mock_open.return_value,
                stderr=mock_open.return_value,
                umask=0o077,
            ),
            mock.call.DaemonContext().__enter__(),
            mock.call.DaemonContext().__exit__(None, None, None),
        ]

        assert mock_setup_locations.mock_calls == [
            mock.call(
                process="flower",
                pid="/tmp/flower.pid",
                stdout="/tmp/flower-stdout.log",
                stderr="/tmp/flower-stderr.log",
                log="/tmp/flower.log",
            )
        ]
        mock_pid_file.assert_has_calls([mock.call(mock_setup_locations.return_value[0], -1)])

        if PY313:
            assert mock_open.mock_calls == [
                mock.call(mock_setup_locations.return_value[1], "a"),
                mock.call().__enter__(),
                mock.call(mock_setup_locations.return_value[2], "a"),
                mock.call().__enter__(),
                mock.call().truncate(0),
                mock.call().truncate(0),
                mock.call().__exit__(None, None, None),
                mock.call().close(),
                mock.call().__exit__(None, None, None),
                mock.call().close(),
            ]
        else:
            assert mock_open.mock_calls == [
                mock.call(mock_setup_locations.return_value[1], "a"),
                mock.call().__enter__(),
                mock.call(mock_setup_locations.return_value[2], "a"),
                mock.call().__enter__(),
                mock.call().truncate(0),
                mock.call().truncate(0),
                mock.call().__exit__(None, None, None),
                mock.call().__exit__(None, None, None),
            ]

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3.0-")
    @mock.patch("airflow.cli.commands.daemon_utils.TimeoutPIDLockFile", autospec=True)
    @mock.patch("airflow.cli.commands.daemon_utils.setup_locations", autospec=True)
    @mock.patch("airflow.cli.commands.daemon_utils.daemon", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_run_command_daemon_v_3_below(
        self, mock_celery_app, mock_daemon, mock_setup_locations, mock_pid_file
    ):
        self._test_run_command_daemon(mock_celery_app, mock_daemon, mock_setup_locations, mock_pid_file)

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test requires Airflow 3.0+")
    @mock.patch("airflow.cli.commands.daemon_utils.TimeoutPIDLockFile", autospec=True)
    @mock.patch("airflow.cli.commands.daemon_utils.setup_locations", autospec=True)
    @mock.patch("airflow.cli.commands.daemon_utils.daemon", autospec=True)
    @mock.patch("airflow.providers.celery.executors.celery_executor.app", spec=Celery)
    def test_run_command_daemon_v3_above(
        self, mock_celery_app, mock_daemon, mock_setup_locations, mock_pid_file
    ):
        self._test_run_command_daemon(mock_celery_app, mock_daemon, mock_setup_locations, mock_pid_file)


class TestRemoteCeleryControlCommands:
    @pytest.fixture(autouse=True)
    def _disable_cli_action_logging(self):
        # Keep these tests as true unit tests: action_cli's default callbacks write to DB.
        with (
            patch("airflow.utils.cli.cli_action_loggers.on_pre_execution", autospec=True),
            patch("airflow.utils.cli.cli_action_loggers.on_post_execution", autospec=True),
        ):
            yield

    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "executor"): "CeleryExecutor"}):
            importlib.reload(executor_loader)
            importlib.reload(cli_parser)
            cls.parser = cli_parser.get_parser()

    @mock.patch("airflow.providers.celery.executors.celery_executor.app.control.inspect", autospec=True)
    def test_list_celery_workers(self, mock_inspect):
        args = self.parser.parse_args(["celery", "list-workers", "--output", "json"])
        mock_inspect.return_value.active_queues.return_value = {
            "celery@host_1": [{"name": "queue1"}, {"name": "queue2"}],
            "celery@host_2": [{"name": "queue3"}],
        }
        with contextlib.redirect_stdout(StringIO()) as temp_stdout:
            celery_command.list_workers(args)
            out = temp_stdout.getvalue()
            celery_workers = json.loads(out)
        for key in ["worker_name", "queues"]:
            assert key in celery_workers[0]
        assert any("celery@host_1" in h["worker_name"] for h in celery_workers)

    @mock.patch("airflow.providers.celery.executors.celery_executor.app.control.shutdown", autospec=True)
    def test_shutdown_worker(self, mock_shutdown):
        args = self.parser.parse_args(["celery", "shutdown-worker", "-H", "celery@host_1"])
        with patch(
            "airflow.providers.celery.cli.celery_command._check_if_active_celery_worker",
            return_value=None,
            autospec=True,
        ):
            celery_command.shutdown_worker(args)
            mock_shutdown.assert_called_once_with(destination=["celery@host_1"])

    @mock.patch("airflow.providers.celery.executors.celery_executor.app.control.broadcast", autospec=True)
    def test_shutdown_all_workers(self, mock_broadcast):
        args = self.parser.parse_args(["celery", "shutdown-all-workers", "-y"])
        with patch(
            "airflow.providers.celery.cli.celery_command._check_if_active_celery_worker",
            return_value=None,
            autospec=True,
        ):
            celery_command.shutdown_all_workers(args)
            mock_broadcast.assert_called_once_with("shutdown")

    @mock.patch("airflow.providers.celery.executors.celery_executor.app.control.add_consumer", autospec=True)
    def test_add_queue(self, mock_add_consumer):
        args = self.parser.parse_args(["celery", "add-queue", "-q", "test1", "-H", "celery@host_1"])
        with patch(
            "airflow.providers.celery.cli.celery_command._check_if_active_celery_worker",
            return_value=None,
            autospec=True,
        ):
            celery_command.add_queue(args)
            mock_add_consumer.assert_called_once_with("test1", destination=["celery@host_1"])

    @mock.patch(
        "airflow.providers.celery.executors.celery_executor.app.control.cancel_consumer", autospec=True
    )
    def test_remove_queue(self, mock_cancel_consumer):
        args = self.parser.parse_args(["celery", "remove-queue", "-q", "test1", "-H", "celery@host_1"])
        with patch(
            "airflow.providers.celery.cli.celery_command._check_if_active_celery_worker",
            return_value=None,
            autospec=True,
        ):
            celery_command.remove_queue(args)
            mock_cancel_consumer.assert_called_once_with("test1", destination=["celery@host_1"])

    @mock.patch(
        "airflow.providers.celery.executors.celery_executor.app.control.cancel_consumer", autospec=True
    )
    @mock.patch("airflow.providers.celery.executors.celery_executor.app.control.inspect", autospec=True)
    def test_remove_all_queues(self, mock_inspect, mock_cancel_consumer):
        args = self.parser.parse_args(["celery", "remove-all-queues", "-H", "celery@host_1"])
        mock_inspect.return_value.active_queues.return_value = {
            "celery@host_1": [{"name": "queue1"}, {"name": "queue2"}],
            "celery@host_2": [{"name": "queue3"}],
        }
        with patch(
            "airflow.providers.celery.cli.celery_command._check_if_active_celery_worker",
            return_value=None,
            autospec=True,
        ):
            celery_command.remove_all_queues(args)
            # Verify cancel_consumer was called for each queue
            expected_calls = [
                mock.call("queue1", destination=["celery@host_1"]),
                mock.call("queue2", destination=["celery@host_1"]),
            ]
            mock_cancel_consumer.assert_has_calls(expected_calls, any_order=True)
            assert mock_cancel_consumer.call_count == 2


@patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Doesn't apply to pre-3.0")
def test_stale_bundle_cleanup(mock_process):
    with _run_stale_bundle_cleanup():
        ...
    calls = mock_process.call_args_list
    assert len(calls) == 1
    actual = [x.kwargs["target"] for x in calls]
    assert actual[0] is _bundle_cleanup_main


@patch("airflow.providers.celery.cli.celery_command.Process", autospec=True)
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Doesn't apply to pre-3.0")
@conf_vars({("dag_processor", "stale_bundle_cleanup_interval"): "not-an-int"})
def test_stale_bundle_cleanup_skipped_on_non_integer_interval(mock_process):
    with _run_stale_bundle_cleanup():
        ...
    mock_process.assert_not_called()


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Doesn't apply to pre-3.0")
def test_bundle_cleanup_main_is_picklable():
    """Regression test: _bundle_cleanup_main must be a module-level function so it can be
    pickled by multiprocessing on macOS (which uses 'spawn' start method)."""
    import pickle

    pickle.dumps(_bundle_cleanup_main)


class TestLoggerSetupHandler:
    """Tests for logger_setup_handler that configures celery logging."""

    def test_logger_setup_handler_uses_task_formatter_when_separation_enabled(self):
        """When celery_stdout_stderr_separation is True, handlers should use TaskFormatter."""
        from celery.app.log import TaskFormatter

        logger = MagicMock(spec=logging.Logger)
        logger.handlers = []

        with conf_vars({("logging", "celery_stdout_stderr_separation"): "True"}):
            celery_command.logger_setup_handler(logger)

        assert len(logger.handlers) == 2
        stdout_handler, stderr_handler = logger.handlers
        assert isinstance(stdout_handler.formatter, TaskFormatter)
        assert isinstance(stderr_handler.formatter, TaskFormatter)

    def test_logger_setup_handler_stdout_stderr_split(self):
        """Verify stdout handler filters errors out, stderr handler only gets errors and above."""
        logger = MagicMock(spec=logging.Logger)
        logger.handlers = []

        with conf_vars({("logging", "celery_stdout_stderr_separation"): "True"}):
            celery_command.logger_setup_handler(logger)

        stdout_handler, stderr_handler = logger.handlers

        # stdout handler should have a filter that rejects ERROR and above
        assert len(stdout_handler.filters) == 1
        error_record = logging.LogRecord("test", logging.ERROR, "", 0, "msg", (), None)
        warning_record = logging.LogRecord("test", logging.WARNING, "", 0, "msg", (), None)
        assert stdout_handler.filters[0].filter(error_record) is False
        assert stdout_handler.filters[0].filter(warning_record) is True

        # stderr handler level should be ERROR
        assert stderr_handler.level == logging.ERROR

    def test_logger_setup_handler_noop_when_separation_disabled(self):
        """When celery_stdout_stderr_separation is False, logger handlers should not be modified."""
        logger = MagicMock(spec=logging.Logger)
        original_handlers = [logging.StreamHandler()]
        logger.handlers = original_handlers.copy()

        with conf_vars({("logging", "celery_stdout_stderr_separation"): "False"}):
            celery_command.logger_setup_handler(logger)

        # Handlers should remain unchanged
        assert logger.handlers == original_handlers

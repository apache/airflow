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
import os
import subprocess
from collections import deque
from importlib import reload
from unittest import mock

import pytest

from airflow.cli.commands.standalone_command import StandaloneCommand, SubCommand
from airflow.configuration import conf
from airflow.executors import executor_loader
from airflow.executors.executor_constants import (
    CELERY_EXECUTOR,
    KUBERNETES_EXECUTOR,
    LOCAL_EXECUTOR,
)

from tests_common.test_utils.config import conf_vars


def default_dag_discovery_config():
    """Dag discovery options at their defaults, as the generated airflow.cfg writes them."""
    return {
        ("dag_processor", key): conf.get_default_value("dag_processor", key)
        for key in ("refresh_interval", "dag_bundle_config_list")
    }


class TestStandaloneCommand:
    @pytest.mark.parametrize(
        "conf_executor_name",
        [LOCAL_EXECUTOR, CELERY_EXECUTOR, KUBERNETES_EXECUTOR],
    )
    def test_calculate_env(self, conf_executor_name):
        """Should always force a local executor compatible with the db."""
        with mock.patch.dict(
            "os.environ",
            {
                "AIRFLOW__CORE__EXECUTOR": conf_executor_name,
            },
        ):
            reload(executor_loader)
            env = StandaloneCommand().calculate_env()
            # all non local executors will fall back to localesecutor
            assert env["AIRFLOW__CORE__EXECUTOR"] == LOCAL_EXECUTOR

    @mock.patch("airflow.cli.commands.standalone_command.ExecutorLoader.import_default_executor_cls")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    @mock.patch.dict(os.environ, {}, clear=True)
    def test_calculate_env_force_executor_and_auth(self, mock_conf_get, mock_import):
        class FakeExecutor:
            is_local = False

        mock_import.return_value = (FakeExecutor, None)
        mock_conf_get.return_value = "wrong.auth.manager"
        cmd = StandaloneCommand()
        env = cmd.calculate_env()

        assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
        assert "AIRFLOW__CORE__AUTH_MANAGER" in env

    @mock.patch("airflow.cli.commands.standalone_command.ExecutorLoader.import_default_executor_cls")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    @mock.patch.dict(os.environ, {}, clear=True)
    def test_calculate_env_does_not_override_auth_if_already_set(self, mock_conf_get, mock_import):
        class FakeExecutor:
            is_local = True

        mock_import.return_value = (FakeExecutor, None)
        mock_conf_get.return_value = (
            "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
        )
        cmd = StandaloneCommand()
        env = cmd.calculate_env()

        assert "AIRFLOW__CORE__AUTH_MANAGER" not in env

    def test_calculate_env_refreshes_dags_folder_on_every_bundle_check_by_default(self):
        """The generated airflow.cfg spells out every default, which must not count as a user choice."""
        config = {**default_dag_discovery_config(), ("dag_processor", "bundle_refresh_check_interval"): "5"}
        with conf_vars(config), mock.patch.dict(os.environ):
            env = StandaloneCommand().calculate_env()

        assert env["AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL"] == "5"

    @pytest.mark.parametrize(
        ("config", "environ"),
        [
            pytest.param({("dag_processor", "refresh_interval"): "60"}, {}, id="interval-in-airflow-cfg"),
            pytest.param({}, {"AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL": "60"}, id="interval-in-env"),
            pytest.param(
                {}, {"AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL": "300"}, id="default-interval-in-env"
            ),
            pytest.param(
                {
                    ("dag_processor", "dag_bundle_config_list"): json.dumps(
                        [
                            {
                                "name": "my-git-repo",
                                "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
                                "kwargs": {},
                            }
                        ]
                    )
                },
                {},
                id="custom-bundles",
            ),
        ],
    )
    def test_calculate_env_keeps_user_chosen_dag_discovery(self, config, environ):
        with conf_vars({**default_dag_discovery_config(), **config}), mock.patch.dict(os.environ, environ):
            env = StandaloneCommand().calculate_env()

        assert env.get("AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL") == environ.get(
            "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL"
        )

    @mock.patch("airflow.cli.commands.standalone_command.os.path.exists", return_value=False)
    @mock.patch("airflow.cli.commands.standalone_command.create_auth_manager")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    def test_find_user_info_generates_password(self, mock_conf, mock_auth, mock_exists):
        def conf_side(section, key):
            if key == "simple_auth_manager_all_admins":
                return "false"
            if key == "simple_auth_manager_users":
                return "admin:admin"
            return ""

        mock_conf.side_effect = conf_side
        am = mock.Mock()
        am.get_generated_password_file.return_value = "/tmp/fake"
        mock_auth.return_value = am
        cmd = StandaloneCommand()
        cmd.find_user_info()

        am.init.assert_called_once()

    @mock.patch("airflow.cli.commands.standalone_command.create_auth_manager")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    def test_find_user_info_skips_when_all_admins_true(self, mock_conf_get, mock_create_auth):
        def conf_side(section, key):
            if key == "simple_auth_manager_all_admins":
                return "true"
            return ""

        mock_conf_get.side_effect = conf_side
        cmd = StandaloneCommand()
        cmd.find_user_info()

        mock_create_auth.assert_not_called()

    @mock.patch("airflow.cli.commands.standalone_command.create_auth_manager")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    def test_find_user_info_skips_when_users_already_configured(self, mock_conf_get, mock_create_auth):
        def conf_side(section, key):
            if key == "simple_auth_manager_all_admins":
                return "false"
            if key == "simple_auth_manager_users":
                return "custom:password"
            return ""

        mock_conf_get.side_effect = conf_side
        cmd = StandaloneCommand()
        cmd.find_user_info()

        mock_create_auth.assert_not_called()

    @mock.patch("airflow.cli.commands.standalone_command.os.path.exists", return_value=True)
    @mock.patch("airflow.cli.commands.standalone_command.create_auth_manager")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    def test_find_user_info_skips_when_password_file_exists(
        self, mock_conf_get, mock_create_auth, mock_exists
    ):
        def conf_side(section, key):
            if key == "simple_auth_manager_all_admins":
                return "false"
            if key == "simple_auth_manager_users":
                return "admin:admin"
            return ""

        mock_conf_get.side_effect = conf_side
        am = mock.Mock()
        am.get_generated_password_file.return_value = "/tmp/fake"
        mock_create_auth.return_value = am
        cmd = StandaloneCommand()
        cmd.find_user_info()

        am.init.assert_not_called()

    @mock.patch("airflow.cli.commands.standalone_command.db.initdb")
    def test_initialize_database(self, mock_initdb, monkeypatch):
        cmd = StandaloneCommand()
        monkeypatch.setattr(cmd, "print_output", lambda *a: None)
        cmd.initialize_database()

        mock_initdb.assert_called_once()

    @mock.patch("builtins.print")
    def test_print_output(self, mock_print):
        cmd = StandaloneCommand()
        cmd.print_output("scheduler", "hello\nworld")

        assert mock_print.call_count == 2

    @mock.patch(
        "airflow.cli.commands.standalone_command.most_recent_job",
        return_value=None,
    )
    def test_job_running_returns_false_if_no_recent_job(self, mock_most_recent_job):
        result = StandaloneCommand().job_running(mock.Mock(job_type="scheduler"))
        assert result is False

    @mock.patch("airflow.cli.commands.standalone_command.most_recent_job")
    def test_job_running_returns_false_if_job_not_alive(self, mock_most_recent_job):
        fake_job = mock.Mock()
        fake_job.is_alive.return_value = False
        mock_most_recent_job.return_value = fake_job

        result = StandaloneCommand().job_running(mock.Mock(job_type="scheduler"))
        assert result is False

    @mock.patch("airflow.cli.commands.standalone_command.most_recent_job")
    def test_job_running_returns_true_if_alive(self, mock_most_recent_job):
        fake_job = mock.Mock()
        fake_job.is_alive.return_value = True
        mock_most_recent_job.return_value = fake_job

        result = StandaloneCommand().job_running(mock.Mock(job_type="scheduler"))
        assert result is True

    @pytest.mark.parametrize(
        ("api_server_listening", "jobs_running", "expected"),
        [
            pytest.param(True, [True, True, True], True, id="every-component-ready"),
            pytest.param(True, [True, False], False, id="component-not-heartbeating"),
            pytest.param(False, [], False, id="api-server-port-closed"),
        ],
    )
    def test_is_ready(self, monkeypatch, api_server_listening, jobs_running, expected):
        cmd = StandaloneCommand()
        listening = mock.Mock(spec=cmd.is_api_server_listening, return_value=api_server_listening)
        jobs = iter(jobs_running)
        monkeypatch.setattr(cmd, "is_api_server_listening", listening)
        monkeypatch.setattr(cmd, "job_running", lambda *_: next(jobs))

        assert cmd.is_ready() is expected
        listening.assert_called_once_with()

    @pytest.mark.parametrize("external", ["", "/run/external.jwt"])
    @mock.patch("airflow.cli.commands.standalone_command.subprocess.run", autospec=True)
    def test_provision_dag_processor(self, run, external, tmp_path, monkeypatch):
        monkeypatch.setattr("airflow.cli.commands.standalone_command.AIRFLOW_HOME", tmp_path)
        cmd = StandaloneCommand()
        env = {"AIRFLOW_HOME": str(tmp_path)}
        with conf_vars({("dag_processor", "execution_api_token_file"): external}):
            processor_env = cmd.prepare_dag_processor(env)
        token_file = external or str(tmp_path / "standalone_dag_processor.jwt")
        assert processor_env["AIRFLOW__DAG_PROCESSOR__EXECUTION_API_TOKEN_FILE"] == token_file
        expected_calls = [mock.call(["airflow", "dag-processor-sync-bundles"], env=env, check=True)]
        if external:
            assert "dag-processor-token" not in cmd.subcommands
        else:
            issue = ["dag-processor-token", "--token-file", token_file]
            expected_calls.append(mock.call(["airflow", *issue], env=env, check=True))
            assert cmd.subcommands["dag-processor-token"].command == [*issue, "--rotate"]
        assert run.call_args_list == expected_calls

    @mock.patch("airflow.cli.commands.standalone_command.SubCommand", autospec=True)
    @mock.patch.object(StandaloneCommand, "prepare_dag_processor", autospec=True, return_value={})
    @mock.patch.object(StandaloneCommand, "initialize_database", autospec=True)
    @mock.patch.object(StandaloneCommand, "find_user_info", autospec=True)
    @mock.patch.object(StandaloneCommand, "calculate_env", autospec=True, return_value={})
    @pytest.mark.parametrize(
        ("failed_component", "restarted"),
        [
            pytest.param(None, False, id="no_failure"),
            pytest.param("dag-processor", True, id="processor_restarts"),
            pytest.param("dag-processor-token", True, id="rotator_restarts"),
            pytest.param("api-server", False, id="api_server_stops_standalone"),
        ],
    )
    def test_api_outlives_the_processor(
        self, env, user, database, prepare, subcommand, monkeypatch, failed_component, restarted
    ):
        cmd = StandaloneCommand()
        cmd.restart_delay = 0
        manager = mock.Mock()
        created: dict[str, list[mock.MagicMock]] = {}

        def make_command(_parent, *, name, **kwargs):
            command = mock.create_autospec(SubCommand, instance=True)
            generations = created.setdefault(name, [])
            manager.attach_mock(command, f"{name.replace('-', '_')}_{len(generations)}")
            generations.append(command)
            command.name = name
            command.is_alive.return_value = True
            command.returncode = 1
            command.create_replacement.side_effect = lambda: make_command(None, name=name)
            return command

        subcommand.side_effect = make_command
        cmd.subcommands["dag-processor-token"] = make_command(cmd, name="dag-processor-token")
        monkeypatch.setattr(cmd, "is_ready", lambda: False)
        monkeypatch.setattr(
            cmd,
            "is_api_server_listening",
            mock.Mock(spec=cmd.is_api_server_listening, side_effect=[False, True]),
        )

        def stop_after_start():
            if not manager.dag_processor_0.start.called:
                return
            if failed_component is None:
                raise KeyboardInterrupt
            generations = created[failed_component]
            if len(generations) > 1 and generations[-1].start.called:
                raise KeyboardInterrupt
            generations[0].is_alive.return_value = False

        monkeypatch.setattr(cmd, "update_output", stop_after_start)
        if failed_component and not restarted:
            with pytest.raises(RuntimeError, match=f"{failed_component} exited unexpectedly"):
                cmd.run()
        else:
            cmd.run()
        if failed_component:
            assert len(created[failed_component]) == (2 if restarted else 1)
            assert cmd.subcommands[failed_component] is created[failed_component][-1]
        processor = f"dag_processor_{len(created['dag-processor']) - 1}"
        calls = manager.mock_calls
        assert calls.index(mock.call.api_server_0.start()) < calls.index(mock.call.dag_processor_0.start())
        assert calls.index(getattr(mock.call, processor).join()) < calls.index(mock.call.api_server_0.stop())

    def test_subcommand_replacement_is_an_unstarted_copy(self):
        command = SubCommand(mock.Mock(), "dag-processor", ["dag-processor"], {"A": "1"})
        replacement = command.create_replacement()
        assert replacement is not command
        assert (replacement.parent, replacement.name, replacement.command, replacement.env) == (
            command.parent,
            "dag-processor",
            ["dag-processor"],
            {"A": "1"},
        )
        assert replacement.process is None
        assert replacement.returncode is None

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("0.0.0.0", "127.0.0.1"),
            ("::", "::1"),
            ("::1", "::1"),
            ("192.0.2.42", "192.0.2.42"),
            ("localhost", "localhost"),
        ],
    )
    @mock.patch("airflow.cli.commands.standalone_command.socket.create_connection", autospec=True)
    def test_probe_uses_configured_api_address(self, connect, host, expected):
        with conf_vars({("api", "host"): host, ("api", "port"): "9999"}):
            assert StandaloneCommand().is_api_server_listening()
        connect.assert_called_once_with((expected, 9999), timeout=1)
        connect.return_value.__exit__.assert_called_once()

    @pytest.mark.parametrize("exc", [OSError, ValueError])
    @mock.patch("airflow.cli.commands.standalone_command.socket.create_connection", autospec=True)
    def test_probe_returns_false_on_connection_errors(self, connect, exc):
        connect.side_effect = exc
        assert not StandaloneCommand().is_api_server_listening()

    def test_update_output_drains_queue_and_prints(self, monkeypatch):
        cmd = StandaloneCommand()
        printed = deque()
        monkeypatch.setattr(cmd, "print_output", lambda name, msg: printed.append((name, msg)))
        cmd.output_queue.append(("scheduler", b"hello\n"))
        cmd.output_queue.append(("api-server", b"world\n"))
        cmd.update_output()

        assert printed == deque(
            [
                ("scheduler", "hello"),
                ("api-server", "world"),
            ]
        )
        assert len(cmd.output_queue) == 0

    def test_print_error_calls_print_output(self, monkeypatch):
        cmd = StandaloneCommand()
        called = []
        monkeypatch.setattr(cmd, "print_output", lambda name, msg: called.append((name, msg)))
        cmd.print_error("scheduler", "boom")

        assert called

    @mock.patch("airflow.cli.commands.standalone_command.subprocess.Popen", autospec=True)
    def test_stop_before_child_starts(self, popen):
        command = SubCommand(mock.Mock(), "dag-processor", ["dag-processor"], {})
        command.stop()
        command.run()
        popen.assert_not_called()

    def test_subcommand_run_appends_output(self, monkeypatch):
        parent = mock.Mock()
        parent.output_queue = deque()
        fake_process = mock.Mock()
        fake_process.stdout = [b"line1\n", b"line2\n"]
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.subprocess.Popen",
            lambda *a, **k: fake_process,
        )
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})
        cmd.run()

        assert parent.output_queue == deque(
            [
                ("scheduler", b"line1\n"),
                ("scheduler", b"line2\n"),
            ]
        )

    def test_subcommand_stop_calls_terminate(self, monkeypatch):
        parent = mock.Mock()
        fake_process = mock.Mock()
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.subprocess.Popen",
            lambda *a, **k: fake_process,
        )
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})
        cmd.process = fake_process
        cmd.stop()

        fake_process.terminate.assert_called_once()

    def test_subcommand_stop_does_not_block_siblings_when_a_process_never_started(self):
        """Shutdown stops each component in turn, so one that never spawned must not abort the loop."""
        never_started = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        running = SubCommand(mock.Mock(spec=StandaloneCommand), "triggerer", ["triggerer"], {})
        running.process = mock.Mock(spec=subprocess.Popen)

        assert never_started.process is None
        for command in (never_started, running):
            command.stop()

        running.process.terminate.assert_called_once()

    @mock.patch("airflow.cli.commands.standalone_command.ExecutorLoader.import_default_executor_cls")
    @mock.patch("airflow.cli.commands.standalone_command.conf.get")
    @mock.patch.dict(os.environ, {}, clear=True)
    def test_calculate_env_does_not_force_executor_when_already_local(self, mock_conf_get, mock_import):
        class LocalExecutor:
            is_local = True

        mock_import.return_value = (LocalExecutor, None)
        mock_conf_get.return_value = (
            "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
        )
        cmd = StandaloneCommand()
        env = cmd.calculate_env()

        assert "AIRFLOW__CORE__EXECUTOR" not in env

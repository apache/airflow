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

import functools
import json
import os
import signal
import subprocess
import sys
from collections import deque
from importlib import reload
from unittest import mock

import httpx2
import psutil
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
        cmd.api_server_port = 9999
        port_open = mock.Mock(return_value=api_server_listening)
        jobs = iter(jobs_running)
        monkeypatch.setattr(cmd, "port_open", port_open)
        monkeypatch.setattr(cmd, "job_running", lambda *_: next(jobs))

        assert cmd.is_ready() is expected
        port_open.assert_called_once_with(9999)

    @pytest.mark.parametrize("configured_token_file", ["", "/run/external.jwt"])
    @mock.patch("airflow.cli.commands.standalone_command.subprocess.run", autospec=True)
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_provision_dag_processor(self, _, mock_run, configured_token_file, tmp_path, monkeypatch):
        """A configured token file is issued by something else, so standalone must not replace it."""
        monkeypatch.setattr("airflow.cli.commands.standalone_command.AIRFLOW_HOME", str(tmp_path))
        mock_run.return_value.returncode = 0
        env = {"EXISTING": "value"}
        cmd = StandaloneCommand()

        with conf_vars({("dag_processor", "execution_api_token_file"): configured_token_file}):
            processor_env = cmd.provision_dag_processor(env)

        token_file = configured_token_file or str(tmp_path / "standalone_dag_processor.jwt")
        assert processor_env == {
            "EXISTING": "value",
            "AIRFLOW__DAG_PROCESSOR__EXECUTION_API_TOKEN_FILE": token_file,
        }
        assert env == {"EXISTING": "value"}
        expected_commands = [["airflow", "dag-processor-sync-bundles"]]
        if configured_token_file:
            assert cmd.subcommands == {}
        else:
            issue_token = ["dag-processor-token", "--token-file", token_file]
            expected_commands.append(["airflow", *issue_token])
            rotator = cmd.subcommands["dag-processor-token"]
            assert (rotator.command, rotator.env) == ([*issue_token, "--rotate"], env)
        assert mock_run.call_args_list == [
            mock.call(command, env=env, check=False) for command in expected_commands
        ]

    @mock.patch("airflow.cli.commands.standalone_command.subprocess.run", autospec=True)
    def test_provision_dag_processor_exits_with_a_message_when_a_step_fails(self, mock_run):
        mock_run.return_value.returncode = 3

        with pytest.raises(
            SystemExit,
            match="^Could not set up the Dag processor: `airflow dag-processor-sync-bundles` exited with code 3",
        ):
            StandaloneCommand().provision_dag_processor({})

        mock_run.assert_called_once()

    @pytest.mark.parametrize("use_execution_api", [False, True])
    @mock.patch("airflow.cli.commands.standalone_command.SubCommand", autospec=True)
    @mock.patch.object(StandaloneCommand, "stop_components", autospec=True)
    @mock.patch.object(StandaloneCommand, "provision_dag_processor", autospec=True)
    @mock.patch.object(StandaloneCommand, "initialize_database", autospec=True)
    @mock.patch.object(StandaloneCommand, "find_user_info", autospec=True)
    @mock.patch.object(StandaloneCommand, "calculate_env", autospec=True, return_value={})
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_run_provisions_the_dag_processor_only_in_api_mode(
        self, _print, _env, _user, _db, mock_provision, _stop, mock_sub_command, use_execution_api
    ):
        mock_provision.return_value = {"PROVISIONED": "yes"}
        cmd = StandaloneCommand()
        with (
            conf_vars({("dag_processor", "use_execution_api"): str(use_execution_api)}),
            mock.patch.object(cmd, "update_output", autospec=True, side_effect=KeyboardInterrupt),
        ):
            cmd.run()

        calls = {call.kwargs["name"]: call.kwargs for call in mock_sub_command.call_args_list}
        processor = calls.pop("dag-processor")
        if use_execution_api:
            assert (processor["env"], processor["can_start"]) == (
                {"PROVISIONED": "yes"},
                cmd.is_execution_api_ready,
            )
        else:
            mock_provision.assert_not_called()
            assert (processor["env"], processor["can_start"]) == ({}, None)
        assert calls.keys() == {"scheduler", "api-server", "triggerer"}
        assert all(kwargs["env"] == {} and "can_start" not in kwargs for kwargs in calls.values())

    @pytest.mark.parametrize(
        ("response", "expected"),
        [
            pytest.param([httpx2.Response(200)], True, id="serving"),
            pytest.param([httpx2.Response(404)], False, id="served-by-something-else"),
            pytest.param(httpx2.ConnectError("refused"), False, id="not-listening"),
        ],
    )
    @conf_vars({("core", "execution_api_server_url"): "https://api.example.com/prefix/execution/"})
    @mock.patch("airflow.cli.commands.standalone_command.httpx2.get", autospec=True)
    def test_is_execution_api_ready(self, mock_get, response, expected):
        mock_get.side_effect = response

        assert StandaloneCommand().is_execution_api_ready() is expected
        assert mock_get.call_args.args == ("https://api.example.com/prefix/execution/health",)

    @conf_vars({("api", "port"): "9999"})
    @mock.patch("airflow.cli.commands.standalone_command.SubCommand", autospec=True)
    @mock.patch.object(StandaloneCommand, "stop_components", autospec=True)
    @mock.patch.object(StandaloneCommand, "initialize_database")
    @mock.patch.object(StandaloneCommand, "find_user_info")
    @mock.patch.object(StandaloneCommand, "calculate_env", return_value={})
    @mock.patch.object(StandaloneCommand, "print_output")
    def test_run_resolves_the_api_server_port_from_config(self, *_):
        cmd = StandaloneCommand()
        with mock.patch.object(cmd, "update_output", side_effect=KeyboardInterrupt):
            cmd.run()

        assert cmd.api_server_port == 9999

    @pytest.mark.parametrize("exc", [OSError, ValueError])
    def test_port_open_returns_false_on_errors(self, monkeypatch, exc):
        cmd = StandaloneCommand()

        class FakeSocket:
            def settimeout(self, *_):
                pass

            def connect(self, *_):
                raise exc()

            def close(self):
                pass

        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.socket.socket",
            lambda *a, **k: FakeSocket(),
        )
        assert cmd.port_open(1234) is False

    def test_port_open_returns_true_when_connect_succeeds(self, monkeypatch):
        cmd = StandaloneCommand()

        class FakeSocket:
            def settimeout(self, *_):
                pass

            def connect(self, *_):
                pass

            def close(self):
                pass

        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.socket.socket",
            lambda *a, **k: FakeSocket(),
        )

        assert cmd.port_open(1234) is True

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

    @staticmethod
    def _record_signals(monkeypatch) -> list[tuple[int, int]]:
        """Record process-group signals, and session kills as ``(pid, SIGKILL)``, instead of sending them."""
        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.os.killpg",
            lambda pgid, signum: calls.append((pgid, signum)),
        )

        def kill_session(command: SubCommand) -> None:
            if command.process is not None:
                calls.append((command.process.pid, signal.SIGKILL))

        monkeypatch.setattr(SubCommand, "_kill_session", kill_session)
        return calls

    def test_subcommand_run_appends_output(self, monkeypatch):
        self._record_signals(monkeypatch)
        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = deque()
        fake_process = mock.Mock(spec=subprocess.Popen, pid=1000)
        fake_process.stdout = [b"line1\n", b"line2\n"]
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.subprocess.Popen",
            lambda *a, **k: fake_process,
        )
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})
        fake_process.wait.side_effect = lambda: (cmd.stop(), 0)[1]
        cmd.run()

        assert parent.output_queue == deque(
            [
                ("scheduler", b"line1\n"),
                ("scheduler", b"line2\n"),
            ]
        )

    @staticmethod
    def _exiting_process(returncode: int, pid: int = 1000) -> mock.Mock:
        process = mock.Mock(spec=subprocess.Popen, pid=pid)
        process.stdout = []
        process.wait.return_value = returncode
        return process

    @mock.patch("airflow.cli.commands.standalone_command.time", autospec=True)
    def test_subcommand_run_restarts_exited_process_with_backoff(self, mock_time, monkeypatch):
        killpg = self._record_signals(monkeypatch)
        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = deque()
        cmd = SubCommand(parent, "triggerer", ["triggerer"], {})
        last = self._exiting_process(0, pid=3)
        last.wait.side_effect = lambda: (cmd.stop(), 0)[1]
        processes = [self._exiting_process(1, pid=1), self._exiting_process(-9, pid=2), last]
        popen = mock.Mock(spec=subprocess.Popen, side_effect=processes)
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        mock_time.monotonic.return_value = 0.0
        delays: list[float] = []
        monkeypatch.setattr(cmd._stopping, "wait", lambda timeout: delays.append(timeout) or False)

        cmd.run()

        assert popen.call_count == 3
        assert delays == [1.0, 2.0]
        assert parent.output_queue == deque(
            [
                ("triggerer", b"Exited with code 1, restarting in 1s"),
                ("triggerer", b"Killed by SIGKILL, restarting in 2s"),
            ]
        )
        for process in processes:
            process.wait.assert_called_once()
        assert all(call.kwargs["start_new_session"] is True for call in popen.call_args_list)
        # Whatever each run left behind in its process group is killed before the next one.
        assert killpg == [(1, signal.SIGKILL), (2, signal.SIGKILL), (3, signal.SIGINT), (3, signal.SIGKILL)]

    @mock.patch("airflow.cli.commands.standalone_command.time", autospec=True)
    def test_subcommand_run_resets_backoff_after_a_stable_run(self, mock_time, monkeypatch):
        self._record_signals(monkeypatch)
        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = deque()
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})
        last = self._exiting_process(0)
        last.wait.side_effect = lambda: (cmd.stop(), 0)[1]
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.subprocess.Popen",
            mock.Mock(
                spec=subprocess.Popen, side_effect=[self._exiting_process(1), self._exiting_process(1), last]
            ),
        )
        # (start, exit) per run: the first run is short, the second outlives stable_run_seconds.
        mock_time.monotonic.side_effect = [0.0, 1.0, 10.0, 10.0 + SubCommand.stable_run_seconds, 100.0]
        delays: list[float] = []
        monkeypatch.setattr(cmd._stopping, "wait", lambda timeout: delays.append(timeout) or False)

        cmd.run()

        assert delays == [1.0, 1.0]

    def test_subcommand_run_does_not_restart_after_stop_during_backoff(self, monkeypatch):
        """Nor does it signal the reaped process's group, whose ID may have been reused by then."""
        killpg = self._record_signals(monkeypatch)
        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = deque()
        popen = mock.Mock(spec=subprocess.Popen, return_value=self._exiting_process(1))
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})
        real_wait = cmd._stopping.wait

        def stop_while_waiting(timeout: float) -> bool:
            cmd.stop()
            return real_wait(timeout)

        monkeypatch.setattr(cmd._stopping, "wait", stop_while_waiting)

        cmd.run()

        popen.assert_called_once()
        assert killpg == [(1000, signal.SIGKILL)]
        assert cmd.process is None

    def test_subcommand_run_does_not_spawn_after_stop(self, monkeypatch):
        popen = mock.Mock(spec=subprocess.Popen)
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        cmd.stop()

        cmd.run()

        popen.assert_not_called()

    def test_subcommand_run_checks_can_start_before_every_spawn(self, monkeypatch):
        self._record_signals(monkeypatch)
        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = deque()
        events: list[str] = []
        answers = iter([False, True, False, False, True])

        def can_start() -> bool:
            answer = next(answers)
            events.append("ready" if answer else "not ready")
            return answer

        cmd = SubCommand(parent, "dag-processor", ["dag-processor"], {}, can_start=can_start)
        last = self._exiting_process(0)
        last.wait.side_effect = lambda: (cmd.stop(), 0)[1]
        processes = iter([self._exiting_process(1), last])
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.subprocess.Popen",
            lambda *_, **__: (events.append("spawn"), next(processes))[1],
        )
        delays: list[float] = []
        monkeypatch.setattr(cmd._stopping, "wait", lambda timeout: delays.append(timeout) or False)

        cmd.run()

        assert events == ["not ready", "ready", "spawn", "not ready", "not ready", "ready", "spawn"]
        assert delays == [0.5, 1.0, 0.5, 0.5]

    def test_subcommand_run_stops_while_waiting_to_start(self, monkeypatch):
        popen = mock.Mock(spec=subprocess.Popen)
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "dag-processor", ["dag-processor"], {})
        cmd.can_start = lambda: (cmd.stop(), False)[1]

        cmd.run()

        popen.assert_not_called()

    def test_subcommand_reaps_and_restarts_a_real_process(self, monkeypatch):
        """End to end with a real child: it is waited on (no zombie) and started again."""
        real_popen = subprocess.Popen
        spawned: list[subprocess.Popen[bytes]] = []

        def popen(_args: list[str], **kwargs) -> subprocess.Popen[bytes]:
            process = real_popen([sys.executable, "-c", "print('hi')"], **kwargs)
            spawned.append(process)
            return process

        class StopOnSecondRun(deque):
            def append(self, item: tuple[str, bytes]) -> None:
                super().append(item)
                if item[1].strip() == b"hi" and len(spawned) == 2:
                    cmd.stop()

        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = StopOnSecondRun()
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        monkeypatch.setattr(SubCommand, "restart_backoff_initial", 0.01)
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})

        cmd.start()
        cmd.join(timeout=30)

        assert not cmd.is_alive()
        assert len(spawned) == 2
        # Both children were waited on; stop() may terminate the second one before it exits.
        assert spawned[0].returncode == 0
        assert spawned[1].returncode is not None
        assert ("scheduler", b"Exited with code 0, restarting in 0.01s") in parent.output_queue

    def test_subcommand_restarts_a_process_whose_children_outlive_it(self, monkeypatch):
        """A child left behind holds the output pipe; it must not stop the restart, and is killed."""
        real_popen = subprocess.Popen
        spawned: list[subprocess.Popen[bytes]] = []
        orphan_pids: list[int] = []
        # Prints the PID of a background child that inherits stdout, then exits without waiting for it.
        script = "import subprocess, sys; c = subprocess.Popen(['sleep', '300']); print(c.pid, flush=True); sys.exit(3)"

        def popen(_args: list[str], **kwargs) -> subprocess.Popen[bytes]:
            process = real_popen([sys.executable, "-c", script], **kwargs)
            spawned.append(process)
            return process

        class StopOnSecondRun(deque):
            def append(self, item: tuple[str, bytes]) -> None:
                super().append(item)
                if item[1].strip().isdigit():
                    orphan_pids.append(int(item[1]))
                    if len(orphan_pids) == 2:
                        cmd.stop()

        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = StopOnSecondRun()
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        monkeypatch.setattr(SubCommand, "restart_backoff_initial", 0.01)
        monkeypatch.setattr(SubCommand, "stop_grace_seconds", 0.5)
        cmd = SubCommand(parent, "triggerer", ["triggerer"], {})

        cmd.start()
        cmd.join(timeout=30)

        assert not cmd.is_alive()
        assert len(spawned) == 2
        assert ("triggerer", b"Exited with code 3, restarting in 0.01s") in parent.output_queue
        assert len(orphan_pids) == 2
        for pid in orphan_pids:
            assert self._wait_until_gone(pid), f"child {pid} left behind by a run is still running"

    @staticmethod
    def _wait_until_gone(pid: int, timeout: float = 10.0) -> bool:
        """Whether the process is gone; a killed orphan may linger as a zombie until PID 1 reaps it."""
        try:
            process = psutil.Process(pid)
            if process.status() == psutil.STATUS_ZOMBIE:
                return True
            _, alive = psutil.wait_procs([process], timeout=timeout)
            return not alive or process.status() == psutil.STATUS_ZOMBIE
        except psutil.NoSuchProcess:
            return True

    @pytest.mark.parametrize(
        ("returncode", "expected"),
        [
            (0, "Exited with code 0"),
            (3, "Exited with code 3"),
            (-15, "Killed by SIGTERM"),
            (-200, "Killed by signal 200"),
        ],
    )
    def test_subcommand_describe_exit(self, returncode: int, expected: str):
        assert SubCommand._describe_exit(returncode) == expected

    def test_subcommand_stop_interrupts_the_process_group(self, monkeypatch):
        killpg = self._record_signals(monkeypatch)
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        cmd.process = mock.Mock(spec=subprocess.Popen, pid=1234)
        cmd.stop()

        assert killpg == [(1234, signal.SIGINT)]

    def test_subcommand_stop_does_not_block_siblings_when_a_process_never_started(self, monkeypatch):
        """Shutdown stops each component in turn, so one that never spawned must not abort the loop."""
        killpg = self._record_signals(monkeypatch)
        never_started = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        running = SubCommand(mock.Mock(spec=StandaloneCommand), "triggerer", ["triggerer"], {})
        running.process = mock.Mock(spec=subprocess.Popen, pid=1234)

        assert never_started.process is None
        for command in (never_started, running):
            command.stop()

        assert killpg == [(1234, signal.SIGINT)]

    @pytest.mark.parametrize("error", [ProcessLookupError, PermissionError])
    def test_subcommand_stop_ignores_an_already_gone_process_group(self, monkeypatch, error: type[OSError]):
        monkeypatch.setattr(
            "airflow.cli.commands.standalone_command.os.killpg", mock.Mock(spec=os.killpg, side_effect=error)
        )
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        cmd.process = mock.Mock(spec=subprocess.Popen, pid=1234)

        cmd.stop()

    def test_subcommand_kill_kills_the_process_group_and_stops_restarts(self, monkeypatch):
        killpg = self._record_signals(monkeypatch)
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        cmd.process = mock.Mock(spec=subprocess.Popen, pid=1234)
        popen = mock.Mock(spec=subprocess.Popen)
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)

        cmd.kill()
        cmd.run()

        assert killpg == [(1234, signal.SIGKILL)]
        popen.assert_not_called()

    @staticmethod
    def _fake_session(
        monkeypatch, table: dict[int, tuple[int, str]], unkillable: frozenset[int] = frozenset()
    ) -> list[int]:
        """
        Fake the process table ``pid -> (session ID, status)``; return the PIDs sent SIGKILL.

        Killing 1300 makes it fork 1250 first, a PID the scan has already passed.
        """
        killed: list[int] = []

        def process_iter(attrs: list[str]) -> list[mock.Mock]:
            return [
                mock.Mock(spec=psutil.Process, pid=pid, info={"status": status})
                for pid, (_, status) in sorted(table.items())
            ]

        def getsid(pid: int) -> int:
            if pid not in table:
                raise ProcessLookupError
            return table[pid][0]

        def kill(pid: int, signum: int) -> None:
            assert signum == signal.SIGKILL
            killed.append(pid)
            if pid in unkillable:
                raise PermissionError
            del table[pid]
            if pid == 1300:
                table[1250] = (1234, psutil.STATUS_RUNNING)

        monkeypatch.setattr("airflow.cli.commands.standalone_command.psutil.process_iter", process_iter)
        monkeypatch.setattr("airflow.cli.commands.standalone_command.os.getsid", getsid)
        monkeypatch.setattr("airflow.cli.commands.standalone_command.os.kill", kill)
        return killed

    def test_subcommand_kill_session_kills_the_session_until_nothing_new_turns_up(self, monkeypatch):
        table = {
            1234: (1234, psutil.STATUS_RUNNING),
            1300: (1234, psutil.STATUS_SLEEPING),
            1301: (1, psutil.STATUS_RUNNING),
            1302: (1234, psutil.STATUS_ZOMBIE),
        }
        killed = self._fake_session(monkeypatch, table)
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        cmd.process = mock.Mock(spec=subprocess.Popen, pid=1234)

        cmd._kill_session()

        assert sorted(killed[:2]) == [1234, 1300]
        assert killed[2:] == [1250]
        assert set(table) == {1301, 1302}

    def test_subcommand_kill_session_returns_despite_a_process_it_cannot_kill(self, monkeypatch):
        table = {1234: (1234, psutil.STATUS_RUNNING), 1400: (1234, psutil.STATUS_RUNNING)}
        killed = self._fake_session(monkeypatch, table, unkillable=frozenset({1400}))
        cmd = SubCommand(mock.Mock(spec=StandaloneCommand), "scheduler", ["scheduler"], {})
        cmd.process = mock.Mock(spec=subprocess.Popen, pid=1234)

        cmd._kill_session()

        assert sorted(killed) == [1234, 1400]

    def test_subcommand_kills_descendants_that_moved_to_their_own_process_group(self, monkeypatch):
        """Task runners call setpgid(0, 0); they must die with their component all the same."""
        real_popen = subprocess.Popen
        spawned: list[subprocess.Popen[bytes]] = []
        orphan_pids: list[int] = []
        grandchild = "import os, time; os.setpgid(0, 0); time.sleep(300)"
        # Exit only once the grandchild is in its own process group, then report its PID.
        script = (
            "import os, subprocess, sys, time; "
            f"c = subprocess.Popen([sys.executable, '-c', {grandchild!r}]); "
            "exec('while os.getpgid(c.pid) != c.pid: time.sleep(0.01)'); "
            "print(c.pid, flush=True); sys.exit(3)"
        )

        def popen(_args: list[str], **kwargs) -> subprocess.Popen[bytes]:
            process = real_popen([sys.executable, "-c", script], **kwargs)
            spawned.append(process)
            return process

        class StopOnSecondRun(deque):
            def append(self, item: tuple[str, bytes]) -> None:
                super().append(item)
                if item[1].strip().isdigit():
                    orphan_pids.append(int(item[1]))
                    if len(orphan_pids) == 2:
                        cmd.stop()

        parent = mock.Mock(spec=StandaloneCommand)
        parent.output_queue = StopOnSecondRun()
        monkeypatch.setattr("airflow.cli.commands.standalone_command.subprocess.Popen", popen)
        monkeypatch.setattr(SubCommand, "restart_backoff_initial", 0.01)
        monkeypatch.setattr(SubCommand, "stop_grace_seconds", 0.5)
        cmd = SubCommand(parent, "scheduler", ["scheduler"], {})

        cmd.start()
        cmd.join(timeout=30)

        assert not cmd.is_alive()
        assert len(spawned) == 2
        assert len(orphan_pids) == 2
        for pid in orphan_pids:
            assert self._wait_until_gone(pid), f"process {pid} in its own process group survived"

    @staticmethod
    def _component(name: str, *, alive_after_join: bool) -> mock.Mock:
        command = mock.Mock(spec=SubCommand)
        command.name = name
        command.is_alive.return_value = alive_after_join
        return command

    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_stop_components_stops_and_waits_for_every_component(self, _):
        cmd = StandaloneCommand()
        cmd.subcommands = {
            "scheduler": self._component("scheduler", alive_after_join=False),
            "triggerer": self._component("triggerer", alive_after_join=False),
        }

        cmd.stop_components()

        for command in cmd.subcommands.values():
            command.stop.assert_called_once_with()
            command.join.assert_called_once()
            command.kill.assert_not_called()

    @pytest.mark.parametrize("use_execution_api", [False, True])
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_stop_components_keeps_the_api_server_up_for_a_processor_that_uses_it(self, _, use_execution_api):
        cmd = StandaloneCommand()
        events: list[tuple[str, str]] = []
        for name in ("scheduler", "dag-processor", "api-server"):
            component = self._component(name, alive_after_join=False)
            component.stop.side_effect = functools.partial(events.append, ("stop", name))
            component.join.side_effect = lambda _timeout, name=name: events.append(("join", name))
            cmd.subcommands[name] = component

        with conf_vars({("dag_processor", "use_execution_api"): str(use_execution_api)}):
            cmd.stop_components()

        processor_exits_first = [
            ("stop", "dag-processor"),
            ("join", "dag-processor"),
            ("stop", "scheduler"),
            ("stop", "api-server"),
            ("join", "scheduler"),
            ("join", "api-server"),
        ]
        all_at_once = [
            (action, name)
            for action in ("stop", "join")
            for name in ("scheduler", "dag-processor", "api-server")
        ]
        assert events == (processor_exits_first if use_execution_api else all_at_once)

    @conf_vars({("core", "killed_task_cleanup_time"): "7"})
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_stop_components_kills_components_still_running_after_the_timeout(self, mock_print_output):
        cmd = StandaloneCommand()
        stuck = self._component("scheduler", alive_after_join=True)
        done = self._component("triggerer", alive_after_join=False)
        cmd.subcommands = {"scheduler": stuck, "triggerer": done}

        cmd.stop_components()

        stuck.kill.assert_called_once_with()
        assert stuck.join.call_args_list == [mock.call(pytest.approx(7, abs=1)), mock.call()]
        done.kill.assert_not_called()
        mock_print_output.assert_any_call(cmd, "standalone", "Killing scheduler")

    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_stop_components_kills_components_on_a_second_interrupt(self, _):
        """Even one reported stopped: an interrupted join() can mark a running thread as stopped."""
        cmd = StandaloneCommand()
        stuck = self._component("scheduler", alive_after_join=False)
        stuck.join.side_effect = [KeyboardInterrupt, None]
        cmd.subcommands = {"scheduler": stuck}

        cmd.stop_components()

        stuck.kill.assert_called_once_with()

    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_stop_components_kills_all_components_on_an_interrupt_while_stopping_them(self, _):
        cmd = StandaloneCommand()
        interrupted = self._component("scheduler", alive_after_join=False)
        interrupted.stop.side_effect = KeyboardInterrupt
        never_stopped = self._component("triggerer", alive_after_join=False)
        cmd.subcommands = {"scheduler": interrupted, "triggerer": never_stopped}

        cmd.stop_components()

        never_stopped.stop.assert_not_called()
        interrupted.kill.assert_called_once_with()
        never_stopped.kill.assert_called_once_with()

    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_stop_components_does_not_wait_again_on_an_interrupt_after_killing(self, _):
        cmd = StandaloneCommand()
        stuck = self._component("scheduler", alive_after_join=True)
        stuck.join.side_effect = [None, KeyboardInterrupt]
        cmd.subcommands = {"scheduler": stuck}

        cmd.stop_components()

        stuck.kill.assert_called_once_with()

    @mock.patch.object(
        StandaloneCommand, "print_output", autospec=True, side_effect=OSError(5, "Input/output error")
    )
    def test_stop_components_goes_on_when_output_is_gone(self, _):
        cmd = StandaloneCommand()
        command = self._component("scheduler", alive_after_join=False)
        cmd.subcommands = {"scheduler": command}

        cmd.stop_components()

        command.stop.assert_called_once_with()

    @mock.patch("airflow.cli.commands.standalone_command.SubCommand", autospec=True)
    @mock.patch.object(StandaloneCommand, "stop_components", autospec=True)
    @mock.patch.object(StandaloneCommand, "initialize_database", autospec=True)
    @mock.patch.object(StandaloneCommand, "find_user_info", autospec=True)
    @mock.patch.object(StandaloneCommand, "calculate_env", autospec=True, return_value={})
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_run_stops_components_when_output_fails(self, _print, _env, _user, _db, mock_stop, _sub):
        cmd = StandaloneCommand()
        with mock.patch.object(cmd, "update_output", autospec=True, side_effect=BrokenPipeError):
            with pytest.raises(BrokenPipeError):
                cmd.run()

        mock_stop.assert_called_once_with(cmd)

    @mock.patch("airflow.cli.commands.standalone_command.SubCommand", autospec=True)
    @mock.patch.object(StandaloneCommand, "stop_components", autospec=True)
    @mock.patch.object(StandaloneCommand, "initialize_database", autospec=True)
    @mock.patch.object(StandaloneCommand, "find_user_info", autospec=True)
    @mock.patch.object(StandaloneCommand, "calculate_env", autospec=True, return_value={})
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_run_prints_component_output_logged_while_shutting_down(
        self, mock_print, _env, _user, _db, mock_stop, _sub
    ):
        cmd = StandaloneCommand()
        mock_stop.side_effect = lambda self: self.output_queue.append(("scheduler", b"Exiting gracefully\n"))

        with mock.patch.object(cmd, "is_ready", autospec=True, side_effect=KeyboardInterrupt):
            cmd.run()

        mock_print.assert_any_call(cmd, "scheduler", "Exiting gracefully")

    @mock.patch("airflow.cli.commands.standalone_command.SubCommand", autospec=True)
    @mock.patch.object(StandaloneCommand, "stop_components", autospec=True)
    @mock.patch.object(StandaloneCommand, "initialize_database", autospec=True)
    @mock.patch.object(StandaloneCommand, "find_user_info", autospec=True)
    @mock.patch.object(StandaloneCommand, "calculate_env", autospec=True, return_value={})
    @mock.patch.object(StandaloneCommand, "print_output", autospec=True)
    def test_run_stops_components_on_an_interrupt_while_starting_them(
        self, _print, _env, _user, _db, mock_stop, mock_sub_command
    ):
        mock_sub_command.return_value.start.side_effect = KeyboardInterrupt
        previous = {signum: signal.getsignal(signum) for signum in (signal.SIGTERM, signal.SIGHUP)}
        cmd = StandaloneCommand()

        cmd.run()

        mock_stop.assert_called_once_with(cmd)
        assert {signum: signal.getsignal(signum) for signum in previous} == previous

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

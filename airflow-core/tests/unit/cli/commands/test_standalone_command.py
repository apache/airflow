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
import re
import signal
import subprocess
import sys
from collections import deque
from importlib import reload
from pathlib import Path
from unittest import mock

import psutil
import pytest
import yaml

import airflow
from airflow.cli import cli_parser
from airflow.cli.commands import standalone_command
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


class TestStandaloneEntrypoint:
    @classmethod
    def setup_class(cls):
        cls.parser = cli_parser.get_parser()

    @mock.patch.object(StandaloneCommand, "run", autospec=True)
    @mock.patch.object(standalone_command, "serve_project_history", autospec=True)
    def test_without_project_runs_every_component(self, mock_serve_project_history, mock_run):
        args = self.parser.parse_args(["standalone"])

        args.func(args)

        mock_run.assert_called_once()
        mock_serve_project_history.assert_not_called()

    @mock.patch.object(StandaloneCommand, "run", autospec=True)
    def test_port_without_project_is_refused(self, mock_run):
        args = self.parser.parse_args(["standalone", "--port", "8091"])

        with pytest.raises(SystemExit, match="--port needs --project"):
            args.func(args)

        mock_run.assert_not_called()


class TestStandaloneProject:
    @classmethod
    def setup_class(cls):
        cls.parser = cli_parser.get_parser()

    @pytest.mark.parametrize(
        ("has_pyproject", "cwd"),
        [
            pytest.param(True, "pipelines", id="pyproject-above"),
            pytest.param(False, ".", id="history-without-pyproject"),
        ],
    )
    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    def test_starts_the_server_for_the_project_around_the_current_directory(
        self, mock_execve, tmp_path, monkeypatch, has_pyproject, cwd
    ):
        if has_pyproject:
            (tmp_path / "pyproject.toml").touch()
        else:
            (tmp_path / ".airflow").mkdir()
        (tmp_path / cwd).mkdir(exist_ok=True)
        monkeypatch.chdir(tmp_path / cwd)
        for name in (
            "AIRFLOW__API__BASE_URL",
            "AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGINS",
            "AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGIN_REGEX",
            "AIRFLOW__API__ACCESS_CONTROL_ALLOW_METHODS",
            "AIRFLOW__API__ACCESS_CONTROL_ALLOW_HEADERS",
            "AIRFLOW__API__SSL_CERT",
            "AIRFLOW__API__SSL_KEY",
            "AIRFLOW__API__SSL_CA_FILE",
            "AIRFLOW__API__CLIENT_SSL_CERT",
            "AIRFLOW__API__CLIENT_SSL_KEY",
            "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE",
        ):
            monkeypatch.setenv(name, "https://airflow.example.com/airflow/")
        monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "CeleryExecutor")
        monkeypatch.setenv("AIRFLOW__TRIGGERER__QUEUES_ENABLED", "True")
        monkeypatch.setenv("AIRFLOW__LOGGING__DAG_PROCESSOR_CHILD_PROCESS_LOG_DIRECTORY", "/deployment/logs")
        monkeypatch.setenv("AIRFLOW__LOGGING__LOGGING_LEVEL", "DEBUG")
        args = self.parser.parse_args(["standalone", "--project"])

        args.func(args)

        mock_execve.assert_called_once_with(
            sys.executable, [sys.executable, "-P", "-m", "airflow.local_run.ui_server"], mock.ANY
        )
        env = mock_execve.call_args.args[2]
        assert env["AIRFLOW_HOME"] == str(tmp_path / ".airflow")
        assert env["AIRFLOW__CORE__DAGS_FOLDER"] == str(tmp_path)
        assert env.items() >= standalone_command.PROJECT_SERVER_ENVIRONMENT.items()
        assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
        assert env["AIRFLOW__API__BASE_URL"] == ""
        assert env["AIRFLOW__API__ACCESS_CONTROL_ALLOW_ORIGINS"] == ""
        assert env["AIRFLOW__API__SSL_CERT"] == ""
        assert env["AIRFLOW__API__CLIENT_SSL_CERT"] == ""
        assert env["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"] == ""
        assert env["AIRFLOW__TRIGGERER__QUEUES_ENABLED"] == "False"
        assert env["AIRFLOW__LOGGING__DAG_PROCESSOR_CHILD_PROCESS_LOG_DIRECTORY"] == str(
            tmp_path / ".airflow" / "logs" / "dag_processor"
        )
        # The server logs little; the components take the level the project, or the shell, chose.
        assert env["AIRFLOW__LOGGING__LOGGING_LEVEL"] == "WARNING"
        assert env["_AIRFLOW_LOCAL_RUN_COMPONENT_LOGGING_LEVEL"] == "DEBUG"

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    def test_server_follows_the_shell_for_its_ui_and_api_except_what_it_or_the_project_decides(
        self, mock_execve, tmp_path, monkeypatch
    ):
        (tmp_path / "pyproject.toml").write_text(
            "[tool.airflow.api]\nexpose_config = true\n[tool.airflow.triggerer]\nqueues_enabled = true\n"
        )
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("AIRFLOW__API__THEME", '{"tokens": {"colors": {}}}')
        monkeypatch.setenv("AIRFLOW__API__INSTANCE_NAME", "the deployment")
        monkeypatch.setenv("AIRFLOW__API__EXPOSE_CONFIG", "False")
        monkeypatch.setenv("AIRFLOW__API__SSL_CERT", "/deployment/server.pem")
        monkeypatch.setenv("AIRFLOW__SCHEDULER__JOB_HEARTBEAT_SEC", "17")
        monkeypatch.setenv("AIRFLOW__CORE__DEFAULT_IMPERSONATION", "deployment")
        args = self.parser.parse_args(["standalone", "--project"])

        args.func(args)

        env = mock_execve.call_args.args[2]
        assert env["AIRFLOW__API__THEME"] == '{"tokens": {"colors": {}}}'
        assert env["AIRFLOW__API__INSTANCE_NAME"] == "the deployment"
        assert env["AIRFLOW__SCHEDULER__JOB_HEARTBEAT_SEC"] == "17"
        assert env["AIRFLOW__CORE__DEFAULT_IMPERSONATION"] == "deployment"
        # What the project sets for itself is its own; and what the server decides stays the server's.
        assert env["AIRFLOW__API__EXPOSE_CONFIG"] == "True"
        assert env["AIRFLOW__API__SSL_CERT"] == ""
        assert env["AIRFLOW__TRIGGERER__QUEUES_ENABLED"] == "False"

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    def test_every_option_that_defaults_into_the_airflow_home_is_the_projects(
        self, mock_execve, tmp_path, monkeypatch
    ):
        """A new such option in the config is a place the server would write in or read from outside."""
        (tmp_path / "pyproject.toml").touch()
        monkeypatch.chdir(tmp_path)
        args = self.parser.parse_args(["standalone", "--project"])
        # Options that the project's server does not use in the way their default suggests.
        not_the_projects = {
            ("core", "plugins_folder"): "the plugins of a deployment are loaded, as for a run (documented)",
            (
                "dag_processor",
                "health_check_file",
            ): "written only when the Dag processor uses the Execution API",
        }
        config_file = Path(airflow.__file__).parent / "config_templates" / "config.yml"
        description = yaml.safe_load(config_file.read_text())

        args.func(args)

        env = mock_execve.call_args.args[2]
        under_home = {
            (section, option)
            for section, body in description.items()
            for option, details in body["options"].items()
            if "{AIRFLOW_HOME}" in str(details.get("default"))
        }
        assert under_home >= not_the_projects.keys()
        values = {
            (section, option): env.get(f"AIRFLOW__{section.upper()}__{option.upper()}", "")
            for section, option in under_home - not_the_projects.keys()
        }
        assert [option for option, value in values.items() if str(tmp_path) not in value] == []

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    def test_invalid_project_secrets_backend_is_refused(self, mock_execve, tmp_path, monkeypatch, capsys):
        (tmp_path / "pyproject.toml").write_text("[tool.airflow.secrets]\nbackend = 1\n")
        monkeypatch.chdir(tmp_path)
        args = self.parser.parse_args(["standalone", "--project"])

        with pytest.raises(SystemExit) as ctx:
            args.func(args)

        assert ctx.value.code == 4
        assert re.match(r"Error: \[tool\.airflow\.secrets\] in .* takes backend", capsys.readouterr().err)
        mock_execve.assert_not_called()

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    def test_port_is_passed_to_the_server(self, mock_execve, tmp_path, monkeypatch):
        (tmp_path / "pyproject.toml").touch()
        monkeypatch.chdir(tmp_path)
        args = self.parser.parse_args(["standalone", "--project", "--port", "8091"])

        args.func(args)

        assert mock_execve.call_args.args[1] == [
            sys.executable,
            "-P",
            "-m",
            "airflow.local_run.ui_server",
            "8091",
        ]

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    @mock.patch.object(standalone_command, "read_live_ui_url", autospec=True)
    def test_running_ui_is_reused(self, mock_read_live_ui_url, mock_execve, tmp_path, monkeypatch, capsys):
        (tmp_path / "pyproject.toml").touch()
        monkeypatch.chdir(tmp_path)
        mock_read_live_ui_url.return_value = "http://127.0.0.1:8080/"
        args = self.parser.parse_args(["standalone", "--project"])

        args.func(args)

        mock_execve.assert_not_called()
        assert (
            capsys.readouterr().out == f"The UI for {tmp_path} is already running: http://127.0.0.1:8080/\n"
        )

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    @mock.patch.object(standalone_command, "read_live_ui_url", autospec=True)
    def test_port_is_ignored_for_a_running_ui(
        self, mock_read_live_ui_url, mock_execve, tmp_path, monkeypatch, capsys
    ):
        (tmp_path / "pyproject.toml").touch()
        monkeypatch.chdir(tmp_path)
        mock_read_live_ui_url.return_value = "http://127.0.0.1:8080/"
        args = self.parser.parse_args(["standalone", "--project", "--port", "8091"])

        args.func(args)

        mock_execve.assert_not_called()
        assert capsys.readouterr().out == (
            f"The UI for {tmp_path} is already running: http://127.0.0.1:8080/ (--port is ignored)\n"
        )

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    @mock.patch.object(standalone_command, "prepare_project_home", autospec=True)
    def test_folder_that_cannot_hold_the_history_is_refused(
        self, mock_prepare_project_home, mock_execve, tmp_path, monkeypatch, capsys
    ):
        (tmp_path / "pyproject.toml").touch()
        monkeypatch.chdir(tmp_path)
        mock_prepare_project_home.side_effect = PermissionError(13, "Permission denied")
        args = self.parser.parse_args(["standalone", "--project"])

        with pytest.raises(SystemExit) as ctx:
            args.func(args)

        assert ctx.value.code == 4
        assert capsys.readouterr().err == (
            f"Error: Cannot use {tmp_path / '.airflow'} for the project's history: "
            "[Errno 13] Permission denied\n"
        )
        mock_execve.assert_not_called()

    @mock.patch.object(standalone_command.os, "execve", autospec=True)
    def test_folder_outside_a_project_is_refused(self, mock_execve, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        args = self.parser.parse_args(["standalone", "--project"])

        with pytest.raises(
            SystemExit, match=f"No project in {tmp_path}: run airflow standalone --project in"
        ):
            args.func(args)

        mock_execve.assert_not_called()
        assert not (tmp_path / ".airflow").exists()

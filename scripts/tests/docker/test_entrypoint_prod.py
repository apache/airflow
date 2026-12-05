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

import importlib.util
import signal
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "docker" / "entrypoint_prod.py"
_spec = importlib.util.spec_from_file_location("entrypoint_prod", SCRIPT_PATH)
assert _spec and _spec.loader
entrypoint = importlib.util.module_from_spec(_spec)
sys.modules["entrypoint_prod"] = entrypoint
_spec.loader.exec_module(entrypoint)


class Commands:
    """Stands in for subprocess.run: answers "airflow config get-value" and records every command."""

    def __init__(self, config: dict[tuple[str, str], str] | None = None, failing: tuple[str, ...] = ()):
        self.calls: list = []
        self.config = config or {}
        self.failing = failing

    def __call__(self, command, *args, **kwargs):
        self.calls.append(command)
        if isinstance(command, list) and command[:3] == ["airflow", "config", "get-value"]:
            return subprocess.CompletedProcess(
                command, 0, stdout=self.config.get((command[3], command[4]), "")
            )
        joined = command if isinstance(command, str) else " ".join(command)
        returncode = 1 if any(joined.startswith(prefix) for prefix in self.failing) else 0
        if kwargs.get("check") and returncode:
            raise subprocess.CalledProcessError(returncode, command, stderr="boom")
        stdout = "secret\n" if isinstance(command, list) and command[:2] == ["/bin/bash", "-c"] else ""
        return subprocess.CompletedProcess(command, returncode, stdout=stdout, stderr="")


@pytest.fixture
def commands():
    recorder = Commands()
    with mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=recorder):
        yield recorder


@pytest.fixture
def execvp():
    # exec_command resets signal dispositions just before exec; the exec is mocked here, so the reset
    # must not change the test process's own.
    with (
        mock.patch.object(entrypoint.os, "execvp", autospec=True) as execvp,
        mock.patch.object(entrypoint.signal, "signal", autospec=True),
    ):
        execvp.side_effect = SystemExit("exec")
        yield execvp


def test_exec_restores_the_default_sigpipe():
    """A command run by the entrypoint must die on SIGPIPE, as it did under the bash entrypoint."""
    driver = (
        "import importlib.util, sys; "
        "spec = importlib.util.spec_from_file_location('entrypoint_prod', sys.argv[1]); "
        "module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module); "
        "module.exec_command('/bin/sh', ['-c', 'kill -PIPE $$; echo survived'])"
    )

    result = subprocess.run(
        [sys.executable, "-c", driver, str(SCRIPT_PATH)], capture_output=True, text=True, check=False
    )

    assert "survived" not in result.stdout
    assert result.returncode == -signal.SIGPIPE


@pytest.fixture
def airflow_user():
    with (
        mock.patch.object(entrypoint.os, "getuid", autospec=True, return_value=50000),
        mock.patch.object(entrypoint.os, "geteuid", autospec=True, return_value=50000),
        mock.patch.object(entrypoint.os, "getegid", autospec=True, return_value=0),
        mock.patch.object(entrypoint.pwd, "getpwuid", autospec=True),
        mock.patch.object(entrypoint.os, "umask", autospec=True),
    ):
        yield


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        pytest.param([], "", id="none"),
        pytest.param(["scheduler"], "scheduler", id="bare"),
        pytest.param(["airflow", "triggerer"], "triggerer", id="airflow-prefix"),
        pytest.param(["bash", "-c", "exec airflow api-server --port 8080"], "api-server", id="bash-c"),
        pytest.param(["bash", "-c", "echo airflow scheduler-x"], "bash", id="bash-c-other"),
        pytest.param(["sh", "-c", "airflow dag-processor"], "dag-processor", id="sh-c"),
    ],
)
def test_get_airflow_command_to_run(args, expected):
    assert entrypoint.get_airflow_command_to_run(args) == expected


class TestRunCheckWithRetries:
    def test_succeeds(self):
        check = mock.Mock(side_effect=[(False, "no"), (True, "")])
        with mock.patch.object(entrypoint.time, "sleep", autospec=True) as sleep:
            entrypoint.run_check_with_retries("check", check, 3, 2)

        sleep.assert_called_once_with(2)

    def test_gives_up(self, capsys):
        check = mock.Mock(return_value=(False, "refused"))
        with (
            mock.patch.object(entrypoint.time, "sleep", autospec=True),
            pytest.raises(entrypoint.EntrypointExit) as exit_,
        ):
            entrypoint.run_check_with_retries("airflow db check", check, 2, 0)

        output = capsys.readouterr().out
        assert exit_.value.code == 1
        assert "ERROR! Maximum number of retries (2) reached." in output
        assert "$ airflow db check\nrefused" in output


class TestWaitForConnection:
    @pytest.mark.parametrize(
        ("url", "environ", "expected"),
        [
            pytest.param("redis://broker:6379/0", {}, ("redis", "broker", "6379"), id="explicit-port"),
            pytest.param("amqp://user@rabbit/", {}, ("amqp", "rabbit", "5672"), id="default-port"),
            pytest.param("postgresql://db/x", {}, ("postgresql", "db", "5432"), id="postgres-prefix"),
            pytest.param(
                "redis://broker/0",
                {"DB_HOST": "other", "DB_PORT": "1", "BACKEND": "custom"},
                ("custom", "other", "1"),
                id="overrides",
            ),
        ],
    )
    def test_checks_host_and_port(self, url, environ, expected, capsys):
        with mock.patch.object(entrypoint, "run_check_with_retries", autospec=True) as checks:
            entrypoint.wait_for_connection(url, environ, 5, 1)

        backend, host, port = expected
        assert f"BACKEND={backend}\nDB_HOST={host}\nDB_PORT={port}" in capsys.readouterr().out
        assert checks.call_args.args[0] == f"run_nc '{host}' '{port}'"
        assert "DB_HOST" not in environ or environ["DB_HOST"] == host

    def test_skips_without_a_port(self, capsys):
        with mock.patch.object(entrypoint, "run_check_with_retries", autospec=True) as checks:
            entrypoint.wait_for_connection("sqs://queue", {}, 5, 1)

        checks.assert_not_called()
        assert "Connectivity checks were skipped" in capsys.readouterr().err

    def test_unresolvable_host_fails_the_check(self):
        with mock.patch.object(entrypoint.socket, "gethostbyname", autospec=True, side_effect=OSError("no")):
            assert entrypoint.check_nc("nowhere", "1")() == (False, "no")


class TestCreateWwwUser:
    def test_needs_a_password(self, commands):
        with pytest.raises(entrypoint.EntrypointExit):
            entrypoint.create_www_user({})

    def test_password_command_runs_in_bash(self):
        environ = {"_AIRFLOW_WWW_USER_PASSWORD_CMD": "source /run/secrets/admin.env; echo $PW"}
        recorder = Commands()
        with mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=recorder):
            entrypoint.create_www_user(environ)

        assert recorder.calls[0] == ["/bin/bash", "-c", "source /run/secrets/admin.env; echo $PW"]

    def test_password_command_wins_and_is_unset(self):
        environ = {"_AIRFLOW_WWW_USER_PASSWORD_CMD": "cat /secret", "_AIRFLOW_WWW_USER_PASSWORD": "plain"}
        recorder = Commands(config={("core", "auth_manager"): "airflow...FabAuthManager"})
        with mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=recorder):
            entrypoint.create_www_user(environ)

        create = recorder.calls[-1]
        assert create[:3] == ["airflow", "users", "create"]
        assert create[create.index("--password") + 1] == "secret"
        assert create[create.index("--username") + 1] == "admin"
        assert "_AIRFLOW_WWW_USER_PASSWORD_CMD" not in environ

    def test_failing_password_command_is_never_printed(self, capsys):
        environ = {"_AIRFLOW_WWW_USER_PASSWORD_CMD": "get-token --token=MARKER-SECRET"}

        def fail(command, *args, **kwargs):
            assert kwargs["stdout"] == subprocess.PIPE
            assert "stderr" not in kwargs
            assert "capture_output" not in kwargs
            return subprocess.CompletedProcess(command, 3, stdout="MARKER-SECRET-OUTPUT")

        with (
            mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=fail),
            pytest.raises(entrypoint.EntrypointExit) as exit_,
        ):
            entrypoint.create_www_user(environ)

        output = capsys.readouterr()
        assert exit_.value.code == 3
        assert "MARKER-SECRET" not in output.out + output.err
        assert "_AIRFLOW_WWW_USER_PASSWORD_CMD failed with exit code 3" in output.err

    def test_plain_password_without_fab(self, commands, capsys):
        environ = {"_AIRFLOW_WWW_USER_PASSWORD": "plain"}

        entrypoint.create_www_user(environ)

        assert "Skipping user creation" in capsys.readouterr().out
        assert "_AIRFLOW_WWW_USER_PASSWORD" not in environ


class TestUsers:
    def test_missing_user_is_added_with_airflow_home(self, tmp_path):
        environ = {"AIRFLOW_USER_HOME_DIR": "/home/airflow"}
        with (
            mock.patch.object(entrypoint.pwd, "getpwuid", autospec=True, side_effect=KeyError(1)),
            mock.patch.object(entrypoint.os, "getuid", autospec=True, return_value=12345),
            mock.patch.object(entrypoint.os, "access", autospec=True, return_value=True),
            mock.patch("builtins.open", mock.mock_open()) as passwd,
        ):
            entrypoint.create_system_user_if_missing(environ)

        passwd().write.assert_called_once_with("default:x:12345:0:default user:/home/airflow:/sbin/nologin\n")
        assert environ["HOME"] == "/home/airflow"

    def test_existing_user_is_kept(self):
        environ: dict[str, str] = {}
        with mock.patch.object(entrypoint.pwd, "getpwuid", autospec=True):
            entrypoint.create_system_user_if_missing(environ)

        assert "HOME" not in environ

    def test_root_gets_pythonpath(self, capsys):
        environ = {"AIRFLOW_USER_HOME_DIR": "/home/airflow", "PYTHONPATH": "/x"}
        with mock.patch.object(entrypoint.os, "getuid", autospec=True, return_value=0):
            entrypoint.set_pythonpath_for_root_user(environ)

        python = f"python{sys.version_info.major}.{sys.version_info.minor}"
        assert environ["PYTHONPATH"] == f"/home/airflow/.local/lib/{python}/site-packages:/x"
        assert "run as root user" in capsys.readouterr().err

    @pytest.mark.parametrize(
        ("uid", "gid", "fails", "message"),
        [
            pytest.param(12345, 0, False, "", id="gid-0"),
            pytest.param(50000, 50000, False, "WARNING! You should run the image with GID", id="airflow-uid"),
            pytest.param(12345, 12345, True, "ERROR! You should run the image with GID=0", id="other"),
        ],
    )
    def test_check_uid_gid(self, uid, gid, fails, message, capsys):
        with (
            mock.patch.object(entrypoint.os, "geteuid", autospec=True, return_value=uid),
            mock.patch.object(entrypoint.os, "getegid", autospec=True, return_value=gid),
        ):
            if fails:
                with pytest.raises(entrypoint.EntrypointExit):
                    entrypoint.check_uid_gid()
            else:
                entrypoint.check_uid_gid()

        assert message in capsys.readouterr().err


@pytest.mark.usefixtures("airflow_user")
class TestRun:
    @pytest.mark.parametrize(
        ("args", "expected"),
        [
            pytest.param(["bash", "-c", "true"], ("/bin/bash", ["/bin/bash", "-c", "true"]), id="bash"),
            pytest.param(["python", "-V"], ("python", ["python", "-V"]), id="python"),
            pytest.param(["airflow", "version"], ("airflow", ["airflow", "version"]), id="airflow-prefix"),
            pytest.param(["version"], ("airflow", ["airflow", "version"]), id="bare"),
        ],
    )
    def test_execs_the_command(self, commands, execvp, args, expected):
        environ = {"PIP_USER": "true"}
        with pytest.raises(SystemExit):
            entrypoint.run(args, environ)

        execvp.assert_called_once_with(*expected)
        assert "PIP_USER" not in environ
        assert environ["LD_PRELOAD"].endswith("-linux-gnu/libstdc++.so.6")

    def test_waits_for_the_database_before_components(self, commands, execvp):
        with (
            mock.patch.object(entrypoint, "run_check_with_retries", autospec=True) as checks,
            pytest.raises(SystemExit),
        ):
            entrypoint.run(
                ["scheduler"], {"CONNECTION_CHECK_MAX_COUNT": "4", "CONNECTION_CHECK_SLEEP_TIME": "0"}
            )

        assert checks.call_args.args[0] == "airflow db check"
        assert checks.call_args.args[2:] == (4, 0)

    def test_no_wait_when_checks_are_disabled(self, commands, execvp):
        with (
            mock.patch.object(entrypoint, "run_check_with_retries", autospec=True) as checks,
            pytest.raises(SystemExit),
        ):
            entrypoint.run(["scheduler"], {"CONNECTION_CHECK_MAX_COUNT": "0"})

        checks.assert_not_called()

    def test_invalid_check_count(self, commands):
        with pytest.raises(entrypoint.EntrypointExit):
            entrypoint.run(["version"], {"CONNECTION_CHECK_MAX_COUNT": "many"})

    def test_migrate_only(self, commands, execvp, capsys):
        with pytest.raises(entrypoint.EntrypointExit) as exit_:
            entrypoint.run([], {"_AIRFLOW_DB_MIGRATE": "true"})

        assert exit_.value.code == 0
        assert ["airflow", "db", "migrate"] in commands.calls
        execvp.assert_not_called()

    def test_deprecated_upgrade_migrates_and_warns(self, commands, execvp, capsys):
        with pytest.raises(SystemExit):
            entrypoint.run(["version"], {"_AIRFLOW_DB_UPGRADE": "true"})

        assert ["airflow", "db", "migrate"] in commands.calls
        assert "'_AIRFLOW_DB_UPGRADE' is deprecated" in capsys.readouterr().err

    def test_installs_additional_requirements(self, commands, execvp, capsys):
        with pytest.raises(SystemExit):
            entrypoint.run(["version"], {"_PIP_ADDITIONAL_REQUIREMENTS": "a b==1"})

        assert ["pip", "install", "--root-user-action", "ignore", "a", "b==1"] in commands.calls
        assert "NEVER use it in production" in capsys.readouterr().err

    def test_failed_additional_requirements_exit(self):
        recorder = Commands(failing=("pip install",))
        with (
            mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=recorder),
            pytest.raises(entrypoint.EntrypointExit),
        ):
            entrypoint.run(["version"], {"_PIP_ADDITIONAL_REQUIREMENTS": "a"})

    def test_creates_the_user(self, commands, execvp):
        with (
            mock.patch.object(entrypoint, "create_www_user", autospec=True) as create,
            pytest.raises(SystemExit),
        ):
            entrypoint.run(["version"], {"_AIRFLOW_WWW_USER_CREATE": "true"})

        create.assert_called_once()

    @pytest.mark.parametrize(("executor", "waits"), [("CeleryExecutor", True), ("LocalExecutor", False)])
    def test_celery_broker_wait(self, execvp, executor, waits):
        recorder = Commands(
            config={("core", "executor"): executor, ("celery", "broker_url"): "redis://broker:6379/0"}
        )
        with (
            mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=recorder),
            mock.patch.object(entrypoint, "wait_for_connection", autospec=True) as wait,
            pytest.raises(SystemExit),
        ):
            entrypoint.run(["airflow", "celery", "worker"], {})

        assert wait.called is waits
        execvp.assert_called_once_with("airflow", ["airflow", "celery", "worker"])


@pytest.mark.usefixtures("airflow_user")
class TestMain:
    def test_failed_command_exits_with_its_code_without_repeating_it(self, capsys):
        def fail(command, *args, **kwargs):
            raise subprocess.CalledProcessError(5, command, output="MARKER-SECRET")

        with mock.patch.object(entrypoint.subprocess, "run", autospec=True, side_effect=fail):
            assert entrypoint.main(["celery", "worker"], {}) == 5

        output = capsys.readouterr()
        assert "MARKER-SECRET" not in output.out + output.err
        assert "airflow config" not in output.out + output.err

    def test_failing_password_command_exits_with_its_code(self, capsys):
        environ = {
            "_AIRFLOW_WWW_USER_CREATE": "true",
            "_AIRFLOW_WWW_USER_PASSWORD_CMD": "exit 4 # MARKER-SECRET",
        }
        with mock.patch.object(
            entrypoint.subprocess,
            "run",
            autospec=True,
            side_effect=lambda command, *a, **k: subprocess.CompletedProcess(command, 4, stdout=""),
        ):
            assert entrypoint.main(["version"], environ) == 4

        output = capsys.readouterr()
        assert "MARKER-SECRET" not in output.out + output.err

    def test_exit(self, commands):
        assert entrypoint.main([], {"_AIRFLOW_DB_MIGRATE": "true"}) == 0

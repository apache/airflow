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
"""
Behaviour of the PROD image entrypoint, as documented in docker-stack-docs/entrypoint.rst.

They pin the contract of /entrypoint, whatever it is implemented in. "breeze prod-image verify" runs them
together with test_prod_image.py - in CI after every PROD image build, and locally:

    breeze prod-image verify --python 3.14

None needs a database or a broker: the default SQLite database is used, and the connection checks are
pointed at hosts that do not resolve.
"""

from __future__ import annotations

import os
import time

import pytest
from python_on_whales import DockerException, docker

from docker_tests.docker_utils import run_cmd_in_docker

UNREACHABLE_POSTGRES = "postgresql+psycopg2://user:password@airflow-entrypoint-test-no-such-host:5432/airflow"
UNREACHABLE_REDIS = "redis://airflow-entrypoint-test-no-such-host:6379/0"
FAST_CHECKS = {"CONNECTION_CHECK_MAX_COUNT": "2", "CONNECTION_CHECK_SLEEP_TIME": "0"}
TESTING_SLIM_IMAGE = os.environ.get("TEST_SLIM_IMAGE", str(False)).lower() in ("true", "1", "yes")


def run_entrypoint(*args: str, envs: dict[str, str] | None = None, **kwargs) -> str:
    """Run /entrypoint with stderr folded into stdout, wrapped the documented way."""
    return run_cmd_in_docker(
        cmd=["-c", 'exec /entrypoint "$@" 2>&1', "entrypoint", *args],
        entrypoint="/bin/bash",
        envs=envs,
        **kwargs,
    )


def run_failing_entrypoint(*args: str, envs: dict[str, str] | None = None, **kwargs) -> DockerException:
    with pytest.raises(DockerException) as error:
        run_entrypoint(*args, envs=envs, **kwargs)
    return error.value


class TestCommands:
    def test_bash_command_passes_through(self):
        assert run_entrypoint("bash", "-c", "echo hello from bash").strip().endswith("hello from bash")

    def test_python_command_passes_through(self):
        output = run_entrypoint("python", "-c", "import sys; print(sys.prefix)")

        assert output.strip().endswith("/home/airflow/.local")

    @pytest.mark.parametrize("args", [("version",), ("airflow", "version")], ids=["bare", "with-airflow"])
    def test_airflow_command_with_and_without_airflow_prefix(self, args):
        output = run_entrypoint(*args)

        assert output.strip().splitlines()[-1][0].isdigit()

    def test_exit_code_of_the_command_is_kept(self):
        error = run_failing_entrypoint("bash", "-c", "exit 7")

        assert error.return_code == 7

    def test_custom_entrypoint_wrapping_with_exec(self):
        output = run_cmd_in_docker(
            cmd=[
                "-c",
                'export CONNECTION_CHECK_MAX_COUNT=0; exec /entrypoint "$@"',
                "wrapper",
                "bash",
                "-c",
                "echo $CONNECTION_CHECK_MAX_COUNT",
            ],
            entrypoint="/bin/bash",
        )

        assert output.strip().endswith("0")


class TestEnvironment:
    def test_umask_is_group_writable(self):
        assert run_entrypoint("bash", "-c", "umask").strip().endswith("0002")

    def test_pip_user_is_unset(self):
        output = run_entrypoint("bash", "-c", "echo ${PIP_USER:-unset}", envs={"PIP_USER": "true"})

        assert output.strip().endswith("unset")

    def test_libstdcxx_is_preloaded(self):
        assert "libstdc++.so.6" in run_entrypoint("bash", "-c", "echo $LD_PRELOAD")


class TestUsers:
    def test_arbitrary_uid_with_gid_0_gets_a_user_and_home(self):
        output = run_entrypoint("bash", "-c", "whoami; echo $HOME", user="12345:0")

        assert output.strip().splitlines()[-2:] == ["default", "/home/airflow"]

    def test_airflow_uid_with_another_gid_warns_and_runs(self):
        output = run_entrypoint("bash", "-c", "echo running", user="50000:50000")

        assert "WARNING! You should run the image with GID (Group ID) set to 0" in output
        assert output.strip().endswith("running")

    def test_other_uid_with_another_gid_fails(self):
        error = run_failing_entrypoint("bash", "-c", "echo running", user="12345:12345")

        assert error.return_code == 1
        assert "ERROR! You should run the image with GID=0" in str(error.stdout)

    def test_root_gets_the_airflow_packages_on_pythonpath(self):
        output = run_entrypoint("bash", "-c", "echo $PYTHONPATH", user="0")

        assert "The container is run as root user" in output
        assert "/home/airflow/.local/lib/python" in output


class TestDatabaseAndUsers:
    def test_migrate_without_command_exits_cleanly(self):
        output = run_entrypoint(envs={"_AIRFLOW_DB_MIGRATE": "true"})

        assert "No commands passed and _AIRFLOW_DB_MIGRATE=true. Exiting script with code 0." in output

    def test_deprecated_db_upgrade_still_migrates_and_warns(self):
        output = run_entrypoint("bash", "-c", "true", envs={"_AIRFLOW_DB_UPGRADE": "true"})

        assert "Environment variable '_AIRFLOW_DB_UPGRADE' is deprecated" in output

    def test_user_creation_needs_a_password(self):
        error = run_failing_entrypoint("bash", "-c", "true", envs={"_AIRFLOW_WWW_USER_CREATE": "true"})

        assert error.return_code == 1
        assert "Airflow Admin password not set" in str(error.stdout)

    def test_user_creation_reads_the_password_command_and_unsets_it(self):
        output = run_entrypoint(
            "bash",
            "-c",
            "echo cmd=${_AIRFLOW_WWW_USER_PASSWORD_CMD:-unset}",
            envs={"_AIRFLOW_WWW_USER_CREATE": "true", "_AIRFLOW_WWW_USER_PASSWORD_CMD": "echo secret"},
        )

        assert "Airflow Admin password not set" not in output
        assert output.strip().endswith("cmd=unset")


class TestSecretCommands:
    def test_password_command_runs_in_bash(self):
        # Arrays are bash-only - /bin/sh (dash) would fail on them, as the bash entrypoint's eval did not.
        output = run_entrypoint(
            "bash",
            "-c",
            "echo created",
            envs={
                "_AIRFLOW_WWW_USER_CREATE": "true",
                "_AIRFLOW_WWW_USER_PASSWORD_CMD": 'password=(bash-only-secret); echo "${password[0]}"',
            },
        )

        assert "Airflow Admin password not set" not in output
        assert "bash-only-secret" not in output
        assert output.strip().endswith("created")

    def test_failing_password_command_does_not_leak_it(self):
        error = run_failing_entrypoint(
            "bash",
            "-c",
            "true",
            envs={
                "_AIRFLOW_WWW_USER_CREATE": "true",
                "_AIRFLOW_WWW_USER_PASSWORD_CMD": "echo cmd-error >&2; exit 9; echo MARKER-SECRET-VALUE",
            },
        )
        output = f"{error.stdout}{error.stderr}"

        assert error.return_code == 9
        assert "MARKER-SECRET-VALUE" not in output
        # The command's own stderr still reaches the container's stderr, as with the bash entrypoint.
        assert "cmd-error" in output


class TestConnectionChecks:
    @pytest.mark.parametrize(
        "args",
        [("scheduler",), ("airflow", "scheduler"), ("bash", "-c", "exec airflow scheduler")],
        ids=["bare", "with-airflow", "bash-c"],
    )
    def test_database_is_waited_for(self, args):
        error = run_failing_entrypoint(
            *args, envs={"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": UNREACHABLE_POSTGRES, **FAST_CHECKS}
        )

        assert error.return_code == 1
        assert "ERROR! Maximum number of retries (2) reached." in str(error.stdout)
        assert "$ airflow db check" in str(error.stdout)

    def test_no_wait_for_other_commands(self):
        output = run_entrypoint(
            "bash",
            "-c",
            "echo no-wait",
            envs={"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": UNREACHABLE_POSTGRES, **FAST_CHECKS},
        )

        assert output.strip().endswith("no-wait")

    @pytest.mark.skipif(
        TESTING_SLIM_IMAGE,
        reason="The slim image has no Celery provider, so it has no Celery broker to wait for",
    )
    def test_celery_broker_is_waited_for(self):
        error = run_failing_entrypoint(
            "celery",
            "worker",
            envs={
                "AIRFLOW__CORE__EXECUTOR": "CeleryExecutor",
                "AIRFLOW__CELERY__BROKER_URL": UNREACHABLE_REDIS,
                **FAST_CHECKS,
            },
        )
        output = str(error.stdout)

        assert error.return_code == 1
        assert "BACKEND=redis" in output
        assert "DB_HOST=airflow-entrypoint-test-no-such-host" in output
        assert "DB_PORT=6379" in output
        assert "ERROR! Maximum number of retries (2) reached." in output


class TestAdditionalRequirements:
    def test_installs_them_with_a_warning(self):
        output = run_entrypoint("bash", "-c", "echo done", envs={"_PIP_ADDITIONAL_REQUIREMENTS": "pip"})

        assert "Installing additional requirements: 'pip'" in output
        assert "This is a development/test feature only. NEVER use it in production!" in output
        assert output.strip().endswith("done")


def test_sigterm_reaches_the_command_through_dumb_init():
    script = (
        "import signal, sys, time\n"
        "signal.signal(signal.SIGTERM, lambda *_: (print('got SIGTERM', flush=True), sys.exit(0)))\n"
        "print('ready', flush=True)\n"
        "time.sleep(120)\n"
    )
    container = run_cmd_in_docker(cmd=["python", "-c", script], detach=True, remove=False)
    try:
        deadline = time.monotonic() + 60
        while "ready" not in docker.logs(container) and time.monotonic() < deadline:
            time.sleep(1)
        docker.stop(container, time=30)
        container.reload()
        assert "got SIGTERM" in docker.logs(container)
        assert container.state.exit_code == 0
    finally:
        docker.remove(container, force=True)

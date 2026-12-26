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

import re
import subprocess
import time
from unittest.mock import create_autospec, patch

import pytest
from click.testing import CliRunner

from airflow_breeze.commands.testing_commands import (
    _run_test,
    providers_tests,
    pull_images_for_docker_compose,
    pull_testcontainers_images,
)
from airflow_breeze.global_constants import GroupOfTests
from airflow_breeze.params.shell_params import ShellParams
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH
from airflow_breeze.utils.run_tests import is_provider_selected_in_test_types


@pytest.fixture(autouse=True)
def mock_run_command():
    """We mock run_command to capture its call args; tests that depend on its return code set it."""
    with patch("airflow_breeze.commands.testing_commands.run_command", autospec=True) as mck:
        yield mck


@pytest.fixture(autouse=True)
def mock_get_suspended_provider_folders():
    with patch("airflow_breeze.utils.run_tests.get_suspended_provider_folders") as mck:
        mck.return_value = []
        yield mck


@pytest.fixture(autouse=True)
def mock_get_excluded_provider_folders():
    with patch("airflow_breeze.utils.run_tests.get_excluded_provider_folders") as mck:
        mck.return_value = []
        yield mck


@pytest.fixture(autouse=True)
def _mock_sleep():
    """_run_test does a 10-second sleep in CI, so we mock the sleep function to save CI test time."""
    with patch("airflow_breeze.commands.testing_commands.sleep"):
        yield


@pytest.fixture(autouse=True)
def mock_remove_docker_networks():
    """We mock remove_docker_networks to avoid making actual docker calls during these tests;
    it returns nothing so mock training is unnecessary."""
    with patch("airflow_breeze.commands.testing_commands.remove_docker_networks") as mck:
        yield mck


@pytest.mark.parametrize(
    "mock_fixture",
    ["mock_get_suspended_provider_folders", "mock_get_excluded_provider_folders"],
    ids=["suspended provider", "excluded provider"],
)
def test_irregular_provider_with_extra_ignore_should_be_valid_cmd(mock_run_command, mock_fixture, request):
    """When a provider is suspended or excluded, we expect "--ignore" switches to wind up in the cmd args"""
    fake_provider_name = "unittestingprovider"

    mock_to_train = request.getfixturevalue(mock_fixture)
    mock_to_train.return_value = [fake_provider_name]

    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers"),
        extra_pytest_args=(),
        python_version="3.9",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )

    # the docker run command is the second call to run_command; the command arg list is the first
    # positional arg of the command call
    run_cmd_call = mock_run_command.call_args_list[1]
    arg_str = " ".join(run_cmd_call.args[0])
    assert f"--ignore=providers/{fake_provider_name}/tests " in arg_str
    assert f"providers/{fake_provider_name}/tests" not in arg_str.split(" ")


def test_test_is_skipped_if_all_are_ignored(mock_run_command):
    test_providers = [
        "http",
        "standard",
    ]  # "Providers[<id>]" scans the source tree so we need to use a real provider id
    _run_test(
        shell_params=ShellParams(
            test_group=GroupOfTests.PROVIDERS, test_type=f"Providers[{','.join(test_providers)}]"
        ),
        extra_pytest_args=tuple(f"--ignore=providers/{provider}/tests" for provider in test_providers),
        python_version="3.9",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )

    mock_run_command.assert_called_once()  # called only to compose down


def test_split_provider_part_is_skipped_if_its_provider_is_ignored(mock_run_command):
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers[amazon:hooks]"),
        extra_pytest_args=("--ignore=providers/amazon/tests",),
        python_version="3.9",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )

    mock_run_command.assert_called_once()  # called only to compose down


def test_test_is_skipped_if_its_only_path_is_ignored_next_to_path_valued_options(mock_run_command):
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers[amazon:hooks]"),
        extra_pytest_args=(
            "--ignore=providers/amazon/tests",
            "--basetemp",
            "/tmp/breeze-pytest",
            "--rootdir",
            "airflow-core/tests",
        ),
        python_version="3.9",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )

    mock_run_command.assert_called_once()  # called only to compose down


def test_test_suite_is_skipped_if_all_its_paths_are_ignored(mock_run_command):
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.CORE, test_type="All-Postgres"),
        extra_pytest_args=("--ignore=airflow-core/tests/unit",),
        python_version="3.9",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )

    mock_run_command.assert_called_once()  # called only to compose down


def test_explicit_paths_go_to_pytest_as_they_are(mock_run_command):
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="None"),
        extra_pytest_args=(
            "providers/amazon/tests/unit/amazon/aws/hooks",
            "providers/http/tests",
            "--ignore=providers/amazon/tests",
        ),
        python_version="3.9",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )

    run_cmd = mock_run_command.call_args_list[1].args[0]
    assert "providers/http/tests" in run_cmd
    assert "providers/amazon/tests/unit/amazon/aws/hooks" in run_cmd


def test_test_is_skipped_when_all_providers_excluded_for_python_version(
    mock_run_command, mock_get_excluded_provider_folders
):
    """When all providers in the test type are excluded for the Python version, skip without Docker calls."""
    mock_get_excluded_provider_folders.return_value = ["http"]
    return_code, message = _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers[http]"),
        extra_pytest_args=(),
        python_version="3.14",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )
    assert return_code == 0
    assert "Skipped" in message
    mock_run_command.assert_not_called()


def test_split_provider_part_is_skipped_when_provider_excluded_for_python_version(
    mock_run_command, mock_get_excluded_provider_folders
):
    mock_get_excluded_provider_folders.return_value = ["amazon"]
    return_code, message = _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers[amazon:hooks]"),
        extra_pytest_args=(),
        python_version="3.14",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )
    assert return_code == 0
    assert "Skipped" in message
    mock_run_command.assert_not_called()


@pytest.mark.parametrize(
    ("test_types", "expected"),
    [
        pytest.param(["Providers[amazon:hooks]"], True, id="part of the provider"),
        pytest.param(["Providers[google:cloud-hooks]"], False, id="part of another provider"),
    ],
)
def test_split_provider_part_selects_its_provider(test_types: list[str], expected: bool):
    assert is_provider_selected_in_test_types("amazon", test_types) is expected


def test_test_is_not_skipped_when_some_providers_remain(mock_run_command, mock_get_excluded_provider_folders):
    """When only some providers are excluded, the test should still run."""
    mock_get_excluded_provider_folders.return_value = ["http"]
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers[http,standard]"),
        extra_pytest_args=(),
        python_version="3.14",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )
    assert mock_run_command.call_count >= 2  # compose down + compose run


def test_none_test_type_with_extra_args_does_not_skip(mock_run_command):
    """test_type=None with user-provided test paths via extra_pytest_args must not skip."""
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.CORE, test_type="None"),
        extra_pytest_args=("airflow-core/tests/unit/serialization/test_helpers.py",),
        python_version="3.14",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )
    assert mock_run_command.call_count >= 2  # compose down + compose run


@pytest.mark.parametrize(
    ("run_db_tests_only", "pytest_exit_code", "expected_return_code"),
    [
        pytest.param(True, 5, 0, id="db-only-no-tests-collected"),
        pytest.param(True, 0, 0, id="db-only-passed"),
        pytest.param(True, 1, 1, id="db-only-test-failed"),
        pytest.param(True, 2, 2, id="db-only-interrupted"),
        pytest.param(True, 137, 137, id="db-only-killed"),
        pytest.param(False, 5, 5, id="no-tests-collected-without-db-only"),
    ],
)
def test_no_tests_collected_is_success_only_for_db_only_runs(
    mock_run_command, run_db_tests_only, pytest_exit_code, expected_return_code
):
    """Pytest's "no tests collected" (5) passes only in DB-only runs; a failing test keeps its code."""
    mock_run_command.return_value.returncode = pytest_exit_code
    return_code, _ = _run_test(
        shell_params=ShellParams(
            test_group=GroupOfTests.PROVIDERS,
            test_type="Providers[http]",
            run_db_tests_only=run_db_tests_only,
        ),
        extra_pytest_args=(),
        python_version="3.10",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )
    assert return_code == expected_return_code


@pytest.mark.parametrize(
    ("test_timeout", "expected_setup_teardown", "expected_execution"),
    [
        # Below the floor: setup/teardown are raised to the floor, execution stays tight.
        (60, 180, 60),
        # At/above the floor: all three follow the requested per-test timeout.
        (300, 300, 300),
    ],
)
def test_setup_teardown_timeout_has_minimum_floor(
    mock_run_command, test_timeout, expected_setup_teardown, expected_execution
):
    """Container-backed fixtures boot in the setup phase, so setup/teardown get a higher floor while
    execution-timeout stays at the per-test value to keep catching hung tests quickly."""
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.PROVIDERS, test_type="Providers"),
        extra_pytest_args=(),
        python_version="3.9",
        output=None,
        test_timeout=test_timeout,
        skip_docker_compose_down=True,
    )
    arg_str = " ".join(mock_run_command.call_args_list[1].args[0])
    assert f"--setup-timeout={expected_setup_teardown}" in arg_str
    assert f"--teardown-timeout={expected_setup_teardown}" in arg_str
    assert f"--execution-timeout={expected_execution}" in arg_str


def test_stall_diagnosis_report_is_written_per_test_type_and_backend(mock_run_command):
    """Parallel test types share /files, so each needs its own report for the CI artifact upload."""
    _run_test(
        shell_params=ShellParams(test_group=GroupOfTests.CORE, test_type="API", backend="postgres"),
        extra_pytest_args=(),
        python_version="3.10",
        output=None,
        test_timeout=60,
        skip_docker_compose_down=True,
    )
    args = mock_run_command.call_args_list[1].args[0]
    assert "--diagnose-test-stalls-output=/files/test-stalls-api-postgres.txt" in args


@pytest.fixture
def mock_is_ci_environment():
    with patch("airflow_breeze.commands.testing_commands.is_ci_environment") as mck:
        mck.return_value = True
        yield mck


@pytest.mark.parametrize(
    ("test_group", "test_types", "expected"),
    [
        # mongo provider in the selection -> its testcontainers images are pre-pulled
        (GroupOfTests.PROVIDERS, ["Providers[mongo]"], True),
        # a bare "Providers" selector runs every provider -> mongo included
        (GroupOfTests.PROVIDERS, ["Providers"], True),
        # mongo excluded by name -> nothing pulled
        (GroupOfTests.PROVIDERS, ["Providers[mysql,neo4j]"], False),
        (GroupOfTests.PROVIDERS, ["Providers[-mongo]"], False),
        # not the providers group -> nothing pulled
        (GroupOfTests.CORE, ["Providers[mongo]"], False),
    ],
    ids=["mongo-listed", "all-providers", "mongo-not-listed", "mongo-excluded", "core-group"],
)
def test_pull_testcontainers_images_scoped_to_selected_providers(
    mock_run_command, mock_is_ci_environment, mongo_image, test_group, test_types, expected
):
    """In CI, a provider's testcontainers images are pulled only when that provider is in the run."""
    mock_run_command.side_effect = [subprocess.CompletedProcess([], code) for code in (1, 0, 0)]
    pull_testcontainers_images(ShellParams(test_group=test_group, parallel_test_types_list=test_types))
    inspect = ["docker", "image", "inspect", mongo_image]
    assert [call.args[0] for call in mock_run_command.call_args_list] == (
        [inspect, ["docker", "pull", mongo_image], inspect] if expected else []
    )


def test_pull_testcontainers_images_noop_outside_ci(mock_run_command, mock_is_ci_environment):
    """Outside CI it is a no-op -- testcontainers pulls on demand as usual."""
    mock_is_ci_environment.return_value = False
    pull_testcontainers_images(
        ShellParams(test_group=GroupOfTests.PROVIDERS, parallel_test_types_list=["Providers[mongo]"])
    )
    mock_run_command.assert_not_called()


@pytest.fixture
def run_providers(monkeypatch):
    monkeypatch.setenv("CI", "true")
    for var in (
        "JOB_START_EPOCH",
        "JOB_TIMEOUT_MINUTES",
        "SKIP_PROVIDERS",
        "TEST_TYPE",
        "EXCLUDED_PARALLEL_TEST_TYPES",
        "RUN_IN_PARALLEL",
        "SKIP_DOCKER_COMPOSE_DOWN",
        "COLLECT_ONLY",
        "RUN_DB_TESTS_ONLY",
    ):
        monkeypatch.delenv(var, raising=False)

    def invoke(selection="Providers", *args, parallel=False):
        monkeypatch.setenv("PARALLEL_TEST_TYPES", selection)
        return CliRunner().invoke(
            providers_tests,
            [
                "--python",
                "3.14",
                *(
                    ["--run-in-parallel"]
                    if parallel
                    else ["--use-xdist", "--skip-db-tests", "--no-db-cleanup", "--backend", "none"]
                ),
                *args,
            ],
            catch_exceptions=False,
        )

    with (
        patch("airflow_breeze.commands.testing_commands.build_ci_image_if_needed", autospec=True),
        patch("airflow_breeze.commands.testing_commands.fix_ownership_using_docker", autospec=True),
        patch("airflow_breeze.commands.testing_commands.cleanup_python_generated_files", autospec=True),
        patch("airflow_breeze.commands.testing_commands.perform_environment_checks", autospec=True),
        patch(
            "airflow_breeze.commands.testing_commands.notify_on_unhealthy_backend_container", autospec=True
        ),
        patch("airflow_breeze.commands.testing_commands._dump_container_logs", autospec=True),
        patch("airflow_breeze.commands.testing_commands.run_with_timeout", autospec=True),
    ):
        yield invoke


@pytest.fixture
def mongo_image():
    # Use the fixture pin independently of Breeze without importing the provider dependencies.
    source = (AIRFLOW_ROOT_PATH / "providers/mongo/tests/conftest.py").read_text()
    (image,) = re.findall(r'^MONGO_IMAGE = "([^"]+)"', source, re.MULTILINE)
    return image


def test_prepare_image_before_provider_xdist(
    mongo_image, run_providers, mock_run_command, clock, monkeypatch
):
    # A partial job configuration cannot supply a deadline. Keep the five-minute cap.
    monkeypatch.setenv("JOB_TIMEOUT_MINUTES", "15")

    def docker(cmd, **kwargs):
        commands.append(cmd)
        if cmd[1] == "pull":
            assert kwargs["timeout"] > 220
            clock.monotonic.return_value += 220
        if cmd[:3] == ["docker", "image", "inspect"]:
            return subprocess.CompletedProcess(cmd, int(["docker", "pull", mongo_image] not in commands))
        return subprocess.CompletedProcess(cmd, 2 if "run" in cmd else 0)

    commands = []
    mock_run_command.side_effect = docker
    result = run_providers()
    assert result.exit_code == 2
    down, probe, pull, verify, run, cleanup = commands
    assert "down" in down
    assert probe == verify == ["docker", "image", "inspect", mongo_image]
    assert pull == ["docker", "pull", mongo_image]
    assert {"run", "-n", "--skip-db-tests", "--no-db-cleanup", "providers/mongo/tests"} <= set(run)
    assert "rm" in cleanup


@pytest.fixture
def clock():
    with patch(
        "airflow_breeze.commands.testing_commands.time", new=create_autospec(time), create=True
    ) as clock:
        clock.monotonic.return_value = 0
        clock.time.return_value = 1000

        def advance(seconds):
            clock.monotonic.return_value += seconds

        clock.sleep.side_effect = advance
        yield clock


@pytest.mark.parametrize(
    ("responses", "expected", "error"),
    [
        pytest.param([0], "I", None, id="warm"),
        pytest.param([1, 1, 1, 1, 0, 0], "IPIIPI", None, id="transient"),
        pytest.param([1, 1, 1, 0], "IPII", None, id="appears-during-backoff"),
        pytest.param([1, 1, 0], "IPI", None, id="available-despite-error"),
        pytest.param([1, None, 0], "IPI", None, id="available-despite-timeout"),
        pytest.param([1, OSError, 0], "IPI", None, id="available-despite-client-error"),
        pytest.param([1, 1, 1] * 5, "IPI" * 5, "no such host", id="registry-down"),
        pytest.param([1, 2, 1] * 5, "IPI" * 5, "for details", id="unknown-error"),
        pytest.param([1, 0, 1] * 5, "IPI" * 5, "no such image", id="not-available-after-pull"),
    ],
)
def test_provider_image_recovery(
    mongo_image, run_providers, mock_run_command, clock, responses, expected, error
):
    operations = []

    def docker(cmd, **kwargs):
        if cmd[1] == "compose":
            return subprocess.CompletedProcess(cmd, 0)
        assert cmd[-1] == mongo_image
        assert kwargs["check"] is False
        assert kwargs["quiet"]
        assert kwargs["capture_output"]
        assert 0 < kwargs["timeout"] <= 300 - clock.monotonic()
        operations.append({"inspect": "I", "pull": "P"}[cmd[-2]])
        code = responses[len(operations) - 1]
        if code is OSError:
            raise OSError("secret")
        if code is None:
            clock.monotonic.return_value += kwargs["timeout"]
            raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])
        stderr = b"No such image" if cmd[1] == "image" else b"dial tcp: lookup secret: no such host"
        return subprocess.CompletedProcess(cmd, code, stderr=b"secret" if code == 2 else stderr)

    mock_run_command.side_effect = docker
    result = run_providers("Providers[mongo]")
    assert "".join(operations) == expected
    assert result.exit_code == (1 if error else 0)
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert sum("run" in cmd for cmd in commands) == (0 if error else 1)
    assert ("rm" in commands[-1]) == (error is None)
    if error:
        assert result.output.count(mongo_image) == 1
        assert error in result.output
        assert "exit" in result.output
        assert ("inspect" if error == "no such image" else "pull") in result.output
        assert "secret" not in result.output
        assert [call.args[0] for call in clock.sleep.call_args_list] == [15, 30, 45, 60]
    elif len(responses) > 3:
        clock.sleep.assert_called_once_with(15)


@pytest.mark.parametrize(
    ("budget", "blocked", "expected", "elapsed", "reason"),
    [
        (0, None, [], 0, "exhausted before docker image inspect"),
        (0.5, "inspect", ["inspect"], 0.5, "exhausted during docker image inspect"),
        (8, "inspect", ["inspect"], 8, "exhausted during docker image inspect"),
        (9, "pull", ["inspect", "pull", "inspect"], 6, "insufficient budget"),
        (18, None, ["inspect", "pull", "inspect"], 3, "insufficient budget"),
        (25, "pull", ["inspect", "pull", "inspect"], 21, "insufficient budget"),
        (400, "pull", ["inspect", "pull", "inspect"], 296, "insufficient budget"),
    ],
)
def test_provider_image_deadline(
    mongo_image,
    run_providers,
    mock_run_command,
    mock_remove_docker_networks,
    clock,
    monkeypatch,
    budget,
    blocked,
    expected,
    elapsed,
    reason,
):
    monkeypatch.setenv("JOB_START_EPOCH", "400")
    clock.time.return_value = 1000 - budget
    monkeypatch.setenv("JOB_TIMEOUT_MINUTES", "15")
    monkeypatch.setenv("TOTAL_TEST_TIMEOUT", "600")
    operations = []

    def docker(cmd, **kwargs):
        if cmd[1] == "compose":
            return subprocess.CompletedProcess(cmd, 0)
        operations.append(cmd[-2])
        remaining = min(300, budget) - clock.monotonic()
        assert 0 < kwargs["timeout"] <= remaining
        if cmd[-2] == blocked:
            clock.monotonic.return_value += kwargs["timeout"]
            raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])
        clock.monotonic.return_value += 1
        return subprocess.CompletedProcess(cmd, 1)

    mock_run_command.side_effect = docker
    result = run_providers()
    assert result.exit_code == 1
    assert operations == expected
    assert clock.monotonic() == elapsed
    assert reason in result.output
    assert result.output.count(mongo_image) == 1
    assert len(mock_run_command.call_args_list) == 1 + len(
        expected
    )  # Only the initial Compose down and preparation.
    mock_remove_docker_networks.assert_not_called()


@pytest.mark.parametrize(
    ("selection", "args", "excluded", "ci", "prepare", "expected"),
    [
        pytest.param("Providers[http,mongo]", (), [], True, True, {"http", "mongo"}, id="mixed"),
        pytest.param("Providers[-http]", (), [], True, True, {"mongo"}, id="other-excluded"),
        pytest.param("Providers[http]", (), [], True, False, {"http"}, id="http-only"),
        pytest.param("Providers[-mongo]", (), [], True, False, {"http"}, id="no-mongo"),
        pytest.param(
            "Providers[http,mongo]", ("--skip-providers", "mongo"), [], True, False, {"http"}, id="skip-mongo"
        ),
        pytest.param(
            "Providers[http,mongo]",
            ("--collect-only",),
            [],
            True,
            False,
            {"http", "mongo"},
            id="collect-only",
        ),
        pytest.param(
            "Providers[mongo]", ("--ignore=providers/mongo/tests",), [], True, False, set(), id="ignore-mongo"
        ),
        pytest.param("Providers[http,mongo]", (), ["mongo"], True, False, {"http"}, id="incompatible-mongo"),
        pytest.param("Providers[mongo]", (), ["mongo"], True, False, set(), id="all-incompatible"),
        pytest.param("Providers[http,mongo]", (), [], False, False, {"http", "mongo"}, id="local"),
    ],
)
def test_provider_image_follows_generated_paths(
    mongo_image,
    run_providers,
    mock_run_command,
    mock_get_excluded_provider_folders,
    monkeypatch,
    selection,
    args,
    excluded,
    ci,
    prepare,
    expected,
):
    if not ci:
        monkeypatch.delenv("CI")
    mock_get_excluded_provider_folders.return_value = excluded
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)
    assert run_providers(selection, *args).exit_code == 0
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert [cmd for cmd in commands if cmd[1] != "compose"] == (
        [["docker", "image", "inspect", mongo_image]] if prepare else []
    )
    launches = [cmd for cmd in commands if "run" in cmd]
    if expected:
        (launch,) = launches
        assert {
            provider for provider in ("http", "mongo") if f"providers/{provider}/tests" in launch
        } == expected
    else:
        assert not launches


@pytest.mark.parametrize(
    "path",
    [
        "providers/mongo/tests/unit/mongo/hooks/test_mongo.py",
        "providers/http/tests/unit/http/hooks/test_http.py",
    ],
)
def test_explicit_path_skips_provider_image_preparation(path, run_providers, mock_run_command):
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)
    assert run_providers("Providers", path).exit_code == 0
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert all(cmd[1] == "compose" for cmd in commands)
    (launch,) = [cmd for cmd in commands if "run" in cmd]
    assert path in launch
    assert "providers/mongo/tests" not in launch


def test_explicit_test_type_wins_over_default_parallel_test_types_with_skip_db_tests(
    run_providers, mock_run_command
):
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)
    result = run_providers("Providers", "--test-type", "Providers[grpc]")
    assert result.exit_code == 0
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    (launch,) = [cmd for cmd in commands if "run" in cmd]
    assert "providers/grpc/tests" in launch
    assert "providers/mongo/tests" not in launch
    assert "providers/http/tests" not in launch


def test_pool_prepares_mongo_once_before_workers(mongo_image, mock_run_command, mock_is_ci_environment):
    pool = ShellParams(
        test_group=GroupOfTests.PROVIDERS, parallel_test_types_list=["Providers[mongo]"], skip_db_tests=True
    )
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)
    pull_images_for_docker_compose(pool)
    _run_test(pool.clone_with_test("Providers[mongo]"), (), "3.14", None, 60)
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert [cmd for cmd in commands if cmd[1] != "compose"] == [["docker", "image", "inspect", mongo_image]]
    assert "providers/mongo/tests" in next(cmd for cmd in commands if "run" in cmd)


def test_xdist_with_db_tests_skips_image_preparation(mock_run_command, mock_is_ci_environment):
    params = ShellParams(
        test_group=GroupOfTests.PROVIDERS, test_type="Providers[mongo]", use_xdist=True, skip_db_tests=False
    )
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)
    _run_test(params, (), "3.14", None, 60)
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert all(cmd[1] == "compose" for cmd in commands)
    assert "providers/mongo/tests" in next(cmd for cmd in commands if "run" in cmd)


@patch("airflow_breeze.commands.testing_commands._run_tests_in_pool", autospec=True)
def test_pool_stops_if_mongo_is_unavailable(run_pool, mongo_image, mock_run_command, run_providers, clock):
    mock_run_command.return_value = subprocess.CompletedProcess([], 1, stderr=b"denied")
    result = run_providers("Providers[mongo]", parallel=True)
    assert result.exit_code == 1
    assert result.output.count(mongo_image) == 1
    assert "denied" in result.output
    run_pool.assert_not_called()
    assert [call.args[0][1] for call in mock_run_command.call_args_list] == ["compose"] + [
        "image",
        "pull",
        "image",
    ] * 5


@pytest.mark.parametrize(
    ("args", "excluded", "suspended"),
    [
        pytest.param(("--collect-only",), [], [], id="collect-only"),
        pytest.param(("--run-db-tests-only",), [], [], id="db-only"),
        pytest.param(("--skip-providers", "mongo"), [], [], id="skip-mongo"),
        pytest.param(("--ignore=providers/mongo",), [], [], id="ignored-parent"),
        pytest.param((), ["mongo"], [], id="incompatible"),
        pytest.param((), [], ["mongo"], id="suspended"),
    ],
)
@patch("airflow_breeze.commands.testing_commands._run_tests_in_pool", autospec=True)
def test_pool_skips_unneeded_images(
    run_pool,
    mock_run_command,
    run_providers,
    mock_get_excluded_provider_folders,
    mock_get_suspended_provider_folders,
    args,
    excluded,
    suspended,
):
    mock_get_excluded_provider_folders.return_value = excluded
    mock_get_suspended_provider_folders.return_value = suspended
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)
    result = run_providers("Providers[http,mongo]", *args, parallel=True)
    assert result.exit_code == 0
    run_pool.assert_called_once()
    assert [call.args[0] for call in mock_run_command.call_args_list] == [["docker", "compose", "pull"]]

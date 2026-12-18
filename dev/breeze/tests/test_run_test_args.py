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

from unittest.mock import patch

import pytest

from airflow_breeze.commands.testing_commands import _run_test, pull_testcontainers_images
from airflow_breeze.global_constants import TESTCONTAINERS_IMAGES_BY_PROVIDER, GroupOfTests
from airflow_breeze.params.shell_params import ShellParams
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


def _pulled_images(mock_run_command):
    return {
        call.args[0][-1]
        for call in mock_run_command.call_args_list
        if call.args and call.args[0][:2] == ["docker", "pull"]
    }


@pytest.mark.parametrize(
    ("test_group", "test_types", "expected"),
    [
        # mongo provider in the selection -> its testcontainers images are pre-pulled
        (GroupOfTests.PROVIDERS, ["Providers[mongo]"], set(TESTCONTAINERS_IMAGES_BY_PROVIDER["mongo"])),
        # a bare "Providers" selector runs every provider -> mongo included
        (GroupOfTests.PROVIDERS, ["Providers"], set(TESTCONTAINERS_IMAGES_BY_PROVIDER["mongo"])),
        # mongo excluded by name -> nothing pulled
        (GroupOfTests.PROVIDERS, ["Providers[mysql,neo4j]"], set()),
        (GroupOfTests.PROVIDERS, ["Providers[-mongo]"], set()),
        # not the providers group -> nothing pulled
        (GroupOfTests.CORE, ["Providers[mongo]"], set()),
    ],
    ids=["mongo-listed", "all-providers", "mongo-not-listed", "mongo-excluded", "core-group"],
)
def test_pull_testcontainers_images_scoped_to_selected_providers(
    mock_run_command, mock_is_ci_environment, test_group, test_types, expected
):
    """In CI, a provider's testcontainers images are pulled only when that provider is in the run."""
    pull_testcontainers_images(ShellParams(test_group=test_group, parallel_test_types_list=test_types))
    assert _pulled_images(mock_run_command) == expected


def test_pull_testcontainers_images_noop_outside_ci(mock_run_command, mock_is_ci_environment):
    """Outside CI it is a no-op -- testcontainers pulls on demand as usual."""
    mock_is_ci_environment.return_value = False
    pull_testcontainers_images(
        ShellParams(test_group=GroupOfTests.PROVIDERS, parallel_test_types_list=["Providers[mongo]"])
    )
    assert _pulled_images(mock_run_command) == set()

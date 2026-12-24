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

import subprocess
from unittest.mock import patch

import pytest
from click import UsageError
from click.testing import CliRunner

from airflow_breeze.commands.testing_commands import airflow_alias_tests, airflowctl_integration_tests
from airflow_breeze.utils.path_utils import AIRFLOW_ALIAS_ROOT_PATH


@pytest.fixture
def runner(monkeypatch):
    monkeypatch.setenv("SKIP_SAVING_CHOICES", "true")
    return CliRunner()


@pytest.mark.parametrize(
    ("args", "docker_image", "expected_image", "expected_skip_image_check"),
    [
        pytest.param(
            ["--airflow-version", "3.3.2", "--python", "3.12"],
            None,
            "apache/airflow:3.3.2-python3.12",
            True,
            id="released-image",
        ),
        pytest.param(
            ["--airflow-version", "3.3.2", "--python", "3.12"],
            "ghcr.io/apache/airflow/main/prod/python3.11:latest",
            "apache/airflow:3.3.2-python3.12",
            True,
            id="airflow-version-wins-over-docker-image-env",
        ),
        pytest.param(
            ["--image-name", "my/image:tag"],
            None,
            "my/image:tag",
            False,
            id="explicit-image-keeps-check",
        ),
    ],
)
@patch("airflow_breeze.commands.testing_commands.perform_environment_checks", autospec=True)
@patch(
    "airflow_breeze.commands.testing_commands.run_docker_compose_tests", autospec=True, return_value=(0, "")
)
def test_airflow_ctl_integration_tests_image_choice(
    mock_run_docker_compose_tests,
    mock_perform_environment_checks,
    runner,
    args,
    docker_image,
    expected_image,
    expected_skip_image_check,
):
    result = runner.invoke(airflowctl_integration_tests, args, env={"DOCKER_IMAGE": docker_image})

    assert result.exit_code == 0, result.output
    kwargs = mock_run_docker_compose_tests.call_args.kwargs
    assert kwargs["image_name"] == expected_image
    assert kwargs["skip_image_check"] is expected_skip_image_check


@patch("airflow_breeze.commands.testing_commands.perform_environment_checks", autospec=True)
@patch(
    "airflow_breeze.commands.testing_commands.run_docker_compose_tests", autospec=True, return_value=(0, "")
)
def test_airflow_ctl_integration_tests_rejects_airflow_version_with_image_name(
    mock_run_docker_compose_tests, mock_perform_environment_checks, runner
):
    with pytest.raises(UsageError, match="--airflow-version and --image-name cannot be used together"):
        runner.invoke(
            airflowctl_integration_tests,
            ["--airflow-version", "3.3.2", "--image-name", "my/image:tag"],
            standalone_mode=False,
            catch_exceptions=False,
        )


class TestAirflowAliasTests:
    @pytest.fixture(autouse=True)
    def clean_environment(self, monkeypatch):
        monkeypatch.delenv("AIRFLOW_ALIAS_WHEELS_DIR", raising=False)

    @pytest.fixture
    def dist_path(self, tmp_path):
        dist = tmp_path / "dist"
        dist.mkdir()
        with patch("airflow_breeze.commands.testing_commands.AIRFLOW_DIST_PATH", dist):
            yield dist

    @pytest.fixture
    def run_command(self):
        with patch(
            "airflow_breeze.commands.testing_commands.run_command",
            autospec=True,
            return_value=subprocess.CompletedProcess([], returncode=0),
        ) as mock_run_command:
            yield mock_run_command

    def test_tests_run_in_their_own_environment_from_the_alias_folder(self, runner, dist_path, run_command):
        result = runner.invoke(airflow_alias_tests, ["--python", "3.12", "--", "-k", "lifecycle", "-x"])

        assert result.exit_code == 0, result.output
        run_command.assert_called_once_with(
            [
                "uv",
                "run",
                "--isolated",
                "--no-project",
                "--python",
                "3.12",
                "--with",
                "pytest",
                "pytest",
                "--color=yes",
                "-k",
                "lifecycle",
                "-x",
            ],
            cwd=AIRFLOW_ALIAS_ROOT_PATH,
            env={"AIRFLOW_ALIAS_TEST_PYTHON": "3.12"},
            check=False,
        )

    def test_wheels_of_the_release_build_are_tested_when_present(self, runner, dist_path, run_command):
        (dist_path / "airflow-3.5.0-py3-none-any.whl").touch()

        result = runner.invoke(airflow_alias_tests, ["--python", "3.12"])

        assert result.exit_code == 0, result.output
        assert run_command.call_args.kwargs["env"] == {
            "AIRFLOW_ALIAS_TEST_PYTHON": "3.12",
            "AIRFLOW_ALIAS_WHEELS_DIR": str(dist_path.resolve()),
        }

    def test_distributions_other_than_the_alias_in_dist_are_not_a_release_build(
        self, runner, dist_path, run_command
    ):
        (dist_path / "apache_airflow_core-3.5.0-py3-none-any.whl").touch()

        result = runner.invoke(airflow_alias_tests, ["--python", "3.12"])

        assert result.exit_code == 0, result.output
        assert "AIRFLOW_ALIAS_WHEELS_DIR" not in run_command.call_args.kwargs["env"]

    def test_wheels_dir_option_wins_over_dist(self, runner, dist_path, run_command, tmp_path):
        (dist_path / "airflow-3.5.0-py3-none-any.whl").touch()
        wheels = tmp_path / "wheels"
        wheels.mkdir()

        result = runner.invoke(airflow_alias_tests, ["--python", "3.12", "--wheels-dir", str(wheels)])

        assert result.exit_code == 0, result.output
        assert run_command.call_args.kwargs["env"]["AIRFLOW_ALIAS_WHEELS_DIR"] == str(wheels.resolve())

    def test_wheels_dir_comes_from_the_environment(
        self, runner, dist_path, run_command, tmp_path, monkeypatch
    ):
        wheels = tmp_path / "wheels"
        wheels.mkdir()
        monkeypatch.setenv("AIRFLOW_ALIAS_WHEELS_DIR", str(wheels))

        result = runner.invoke(airflow_alias_tests, ["--python", "3.12"])

        assert result.exit_code == 0, result.output
        assert run_command.call_args.kwargs["env"]["AIRFLOW_ALIAS_WHEELS_DIR"] == str(wheels.resolve())

    def test_exit_code_of_pytest_is_passed_on(self, runner, dist_path, run_command):
        run_command.return_value = subprocess.CompletedProcess([], returncode=3)

        result = runner.invoke(airflow_alias_tests, ["--python", "3.12"])

        assert result.exit_code == 3

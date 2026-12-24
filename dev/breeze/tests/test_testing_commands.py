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
from click import UsageError
from click.testing import CliRunner

from airflow_breeze.commands.testing_commands import airflowctl_integration_tests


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

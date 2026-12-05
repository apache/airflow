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
from unittest import mock

import pytest

from airflow_breeze.utils import run_tests
from airflow_breeze.utils.run_tests import verify_an_image


@pytest.mark.parametrize(
    ("image_type", "slim_image", "expected_files", "expected_slim"),
    [
        pytest.param("PROD", False, ["test_prod_image.py", "test_prod_image_entrypoint.py"], None, id="prod"),
        pytest.param(
            "PROD", True, ["test_prod_image.py", "test_prod_image_entrypoint.py"], "true", id="prod-slim"
        ),
        pytest.param("CI", False, ["test_ci_image.py"], None, id="ci"),
    ],
)
@mock.patch.object(run_tests, "run_command", autospec=True)
def test_verify_an_image_runs_the_image_tests(
    mock_run_command, image_type, slim_image, expected_files, expected_slim
):
    mock_run_command.return_value = subprocess.CompletedProcess([], 0)

    return_code, _ = verify_an_image("my-image", image_type, None, slim_image, ("-k", "x"))

    assert return_code == 0
    pytest_call = mock_run_command.call_args_list[1]
    command = pytest_call.args[0]
    test_files = [arg.rsplit("/", 1)[-1] for arg in command if arg.endswith(".py")]
    assert test_files == expected_files
    assert command[-2:] == ["-k", "x"]
    assert pytest_call.kwargs["env"]["DOCKER_IMAGE"] == "my-image"
    assert pytest_call.kwargs["env"].get("TEST_SLIM_IMAGE") == expected_slim

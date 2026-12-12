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

from unittest import mock
from unittest.mock import call

import pytest
from click.testing import CliRunner

from airflow_breeze.commands.main_command import cleanup
from airflow_breeze.utils.confirm import Answer

BUILD_CACHE_PRUNE = call(["docker", "builder", "prune", "-f"], check=False)


@pytest.mark.parametrize(
    ("answers", "expected_prunes", "expected_commands", "asks_about_volumes"),
    [
        pytest.param(
            {"stopped breeze containers": Answer.YES, "build cache": Answer.NO},
            1,
            [],
            True,
            id="containers-and-images-only",
        ),
        pytest.param(
            {"stopped breeze containers": Answer.NO, "build cache": Answer.YES},
            0,
            [BUILD_CACHE_PRUNE],
            True,
            id="build-cache-only",
        ),
        pytest.param({"stopped breeze containers": Answer.QUIT}, 0, [], False, id="quit-at-containers"),
        pytest.param({"build cache": Answer.QUIT}, 0, [], False, id="quit-at-build-cache"),
    ],
)
@mock.patch("airflow_breeze.commands.main_command.prune_breeze_containers_and_airflow_images", autospec=True)
@mock.patch("airflow_breeze.commands.main_command.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.main_command.user_confirm", autospec=True)
def test_cleanup_asks_about_breeze_containers_and_shared_build_cache_separately(
    mock_user_confirm,
    mock_run_command,
    mock_prune,
    answers,
    expected_prunes,
    expected_commands,
    asks_about_volumes,
):
    mock_user_confirm.side_effect = lambda message, *_, **__: next(
        (answer for prompt, answer in answers.items() if prompt in message), Answer.NO
    )

    result = CliRunner().invoke(cleanup, catch_exceptions=False)

    assert result.exit_code == 0
    assert mock_prune.call_count == expected_prunes
    assert mock_run_command.call_args_list == expected_commands
    prompts = [confirm_call.args[0] for confirm_call in mock_user_confirm.call_args_list]
    assert any("volumes" in prompt for prompt in prompts) is asks_about_volumes

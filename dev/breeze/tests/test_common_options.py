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

import click
import pytest
from click.testing import CliRunner

from airflow_breeze.commands.common_options import option_answer, option_dry_run, option_verbose
from airflow_breeze.utils.shared_options import get_dry_run, get_forced_answer, get_verbose


@pytest.mark.parametrize(
    ("option", "variable", "arguments", "get_value", "expected"),
    [
        (option_dry_run, "DRY_RUN", ["--dry-run", "child"], get_dry_run, True),
        (option_verbose, "VERBOSE", ["--verbose", "child"], get_verbose, True),
        (option_answer, "ANSWER", ["--answer", "yes", "child"], get_forced_answer, "yes"),
        (
            option_answer,
            "ANSWER",
            ["--answer", "yes", "child", "--answer", "quit"],
            get_forced_answer,
            "quit",
        ),
    ],
)
def test_parent_command_line_wins_over_environment(
    monkeypatch, option, variable, arguments, get_value, expected
):
    @click.group()
    @option
    def parent():
        pass

    @parent.command()
    @option
    def child():
        pass

    monkeypatch.setenv(variable, "no")
    result = CliRunner().invoke(parent, arguments)
    assert result.exit_code == 0, result.output
    assert get_value() == expected

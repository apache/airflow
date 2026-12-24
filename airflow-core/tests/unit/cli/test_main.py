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

import argparse
from unittest import mock

import pytest

from airflow import __main__ as airflow_main
from airflow.cli import cli_parser

get_real_parser = cli_parser.get_parser


@pytest.mark.parametrize(
    ("argv", "writes_default_config"),
    [
        pytest.param(["dags", "list"], True, id="deployment-command"),
        pytest.param(["standalone"], True, id="standalone"),
        pytest.param(["version"], False, id="version"),
        pytest.param(["run", "pipeline.py"], False, id="run"),
        pytest.param(["standalone", "--project"], False, id="standalone-project"),
    ],
)
@mock.patch("airflow.configuration.write_default_airflow_configuration_if_needed", autospec=True)
@mock.patch.object(airflow_main.argcomplete, "autocomplete", autospec=True)
@mock.patch.object(airflow_main.cli_parser, "get_parser", autospec=True)
def test_default_configuration_is_written_for_commands_that_keep_their_files_in_airflow_home(
    mock_get_parser, mock_autocomplete, mock_write_default_config, argv, writes_default_config
):
    args = get_real_parser().parse_args(argv)
    args.func = mock.create_autospec(lambda args: None)
    mock_get_parser.return_value = mock.create_autospec(argparse.ArgumentParser, instance=True)
    mock_get_parser.return_value.parse_args.return_value = args

    airflow_main.main()

    assert mock_write_default_config.called is writes_default_config
    args.func.assert_called_once_with(args)

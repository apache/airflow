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

import os
from unittest import mock
from unittest.mock import patch

import pytest

from airflowctl.api.client import Client, ClientKind
from airflowctl.api.datamodels.generated import Config, ConfigOption, ConfigSection
from airflowctl.ctl import cli_parser
from airflowctl.ctl.commands import config_command
from airflowctl.ctl.commands.config_command import ConfigChange, ConfigParameter

# auth_backend/auth_backends mirrors a real substring pair in CONFIGS_CHANGES; the api/api_auth
# sections collide the same way, and sql_alchemy_conn overlaps neither.
CONFUSABLE_CONFIGS_CHANGES = [
    ConfigChange(config=ConfigParameter("api", "auth_backend")),
    ConfigChange(config=ConfigParameter("api_auth", "auth_backends")),
    ConfigChange(config=ConfigParameter("database", "sql_alchemy_conn")),
]

CONFUSABLE_CONFIG_RESPONSE = Config(
    sections=[
        ConfigSection(name=change.config.section, options=[ConfigOption(key=change.config.option, value="x")])
        for change in CONFUSABLE_CONFIGS_CHANGES
    ]
)


def find_reported_options(mock_rich_print) -> list[str]:
    """Return the CONFUSABLE_CONFIGS_CHANGES option names that lint reported, sorted."""
    printed = [call[0][0] for call in mock_rich_print.call_args_list]
    return sorted(
        change.config.option
        for change in CONFUSABLE_CONFIGS_CHANGES
        # Backticks delimit the name in the message, so `auth_backend` does not match `auth_backends`.
        if any(f"`{change.config.option}` configuration parameter" in line for line in printed)
    )


class TestCliConfigCommands:
    parser = cli_parser.get_parser()

    @pytest.fixture
    def confusable_api_client(self, api_client_maker):
        return api_client_maker(
            path="/api/v2/config",
            response_json=CONFUSABLE_CONFIG_RESPONSE.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

    @patch("rich.print")
    def test_lint_no_issues(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section",
                    options=[
                        ConfigOption(
                            key="test_key",
                            value="test_value",
                        )
                    ],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[green]No issues found in your airflow.cfg. It is ready for Airflow 3![/green]" in calls[0]

    @patch("airflowctl.api.client.Credentials.load")
    @patch("rich.print")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch(
        "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
        [
            ConfigChange(
                config=ConfigParameter("test_section", "test_option"),
                default_change=True,
                old_default="old_default",
                new_default="new_default",
            ),
        ],
    )
    def test_lint_detects_default_changed_configs(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section",
                    options=[
                        ConfigOption(
                            key="test_option",
                            value="old_default",
                        )
                    ],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        api_client.configs.list.return_value = response_config

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
        assert (
            "  - [yellow]Changed default value of `test_option` in `test_section` from `old_default` to `new_default`.[/yellow]"
            in calls[1]
        )

    @patch("airflowctl.api.client.Credentials.load")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch("rich.print")
    @patch(
        "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
        [
            ConfigChange(
                config=ConfigParameter("test_section", "test_option"),
                was_removed=True,
            ),
        ],
    )
    def test_lint_detects_removed_configs(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section",
                    options=[
                        ConfigOption(
                            key="test_option",
                            value="test_value",
                        )
                    ],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        api_client.configs.list.return_value = response_config

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
        assert (
            "- [yellow]Removed deprecated `test_option` configuration parameter from `test_section` section. [/yellow]"
            in calls[1]
        )

    @pytest.mark.parametrize(
        ("remove_if_equals", "config_value", "expected_has_issue"),
        [
            pytest.param("matching_value", "matching_value", True, id="non-empty-match"),
            pytest.param("", "", True, id="empty-string-match"),
            pytest.param("", "non_matching_value", False, id="empty-string-no-match"),
        ],
    )
    def test_lint_handles_remove_if_equals_rules(
        self, api_client_maker, remove_if_equals, config_value, expected_has_issue
    ):
        with (
            patch("airflowctl.api.client.Credentials.load"),
            patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"}),
            patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"}),
            patch("rich.print") as mock_rich_print,
            patch(
                "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
                [
                    ConfigChange(
                        config=ConfigParameter("test_section", "test_option"),
                        was_removed=True,
                        remove_if_equals=remove_if_equals,
                    ),
                ],
            ),
        ):
            response_config = Config(
                sections=[
                    ConfigSection(
                        name="test_section",
                        options=[
                            ConfigOption(
                                key="test_option",
                                value=config_value,
                            )
                        ],
                    )
                ]
            )

            api_client = api_client_maker(
                path="/api/v2/config",
                response_json=response_config.model_dump(),
                expected_http_status_code=200,
                kind=ClientKind.CLI,
            )

            config_command.lint(
                self.parser.parse_args(["config", "lint"]),
                api_client=api_client,
            )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        if expected_has_issue:
            assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
            assert (
                "- [yellow]Removed deprecated `test_option` configuration parameter from `test_section` section. [/yellow]"
                in calls[1]
            )
        else:
            assert (
                "[green]No issues found in your airflow.cfg. It is ready for Airflow 3![/green]" in calls[0]
            )

    @patch("airflowctl.api.client.Credentials.load")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch("rich.print")
    @patch(
        "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
        [
            ConfigChange(
                config=ConfigParameter("test_section_1", "test_option"),
                renamed_to=ConfigParameter("test_section_2", "test_option"),
            ),
        ],
    )
    def test_lint_detects_renamed_configs_different_section(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section_1",
                    options=[
                        ConfigOption(
                            key="test_option",
                            value="test_value",
                        )
                    ],
                ),
                ConfigSection(
                    name="test_section_2",
                    options=[
                        ConfigOption(
                            key="test_option",
                            value="test_value",
                        )
                    ],
                ),
            ]
        )
        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        api_client.configs.list.return_value = response_config

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
        assert (
            "- [yellow]`test_option` configuration parameter moved from `test_section_1` section to `test_section_2` section as `test_option`.[/yellow]"
            in calls[1]
        )

    @patch("airflowctl.api.client.Credentials.load")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch("rich.print")
    @patch(
        "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
        [
            ConfigChange(
                config=ConfigParameter("test_section", "test_option_1"),
                renamed_to=ConfigParameter("test_section", "test_option_2"),
            ),
        ],
    )
    def test_lint_detects_renamed_configs_same_section(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section",
                    options=[
                        ConfigOption(
                            key="test_option_1",
                            value="test_value_1",
                        ),
                        ConfigOption(
                            key="test_option_2",
                            value="test_value_2",
                        ),
                    ],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        api_client.configs.list.return_value = response_config

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
        assert (
            "- [yellow]`test_option_1` configuration parameter renamed to `test_option_2` in the `test_section` section.[/yellow]"
            in calls[1]
        )

    @patch("airflowctl.api.client.Credentials.load")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch("rich.print")
    @patch(
        "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
        [
            ConfigChange(
                config=ConfigParameter("test_section", "test_option"),
                was_removed=False,
                is_invalid_if="0",
                suggestion="Please set the `test_option` configuration parameter to a value greater than 0.",
            ),
        ],
    )
    def test_lint_detects_invalid_values(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section",
                    options=[
                        ConfigOption(
                            key="test_option",
                            value="0",
                        )
                    ],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        api_client.configs.list.return_value = response_config

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
        assert (
            "- [yellow]Invalid value `0` set for `test_option` configuration parameter in `test_section` section. "
            "Please set the `test_option` configuration parameter to a value greater than 0.[/yellow]"
            in calls[1]
        )

    @pytest.mark.parametrize(
        ("expose_config", "expect_issue"),
        [
            pytest.param("non-sensitive-only", True, id="deprecated-value"),
            pytest.param("True", False, id="boolean-value"),
        ],
    )
    @patch("rich.print")
    def test_lint_detects_deprecated_expose_config_value(
        self, mock_rich_print, expose_config, expect_issue, api_client_maker
    ):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="api",
                    options=[ConfigOption(key="expose_config", value=expose_config)],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        expected_message = "Invalid value `non-sensitive-only` set for `expose_config` configuration parameter in `api` section."

        assert any(expected_message in call for call in calls) is expect_issue

    @patch("rich.print", autospec=True)
    def test_lint_detects_removed_local_task_job_heartbeat_sec(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="scheduler",
                    options=[ConfigOption(key="local_task_job_heartbeat_sec", value="10")],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        expected_message = (
            "Removed `local_task_job_heartbeat_sec` configuration parameter from `scheduler` section. "
            "Set the task heartbeat interval with `min_heartbeat_interval` in the `workers` section."
        )

        assert any(expected_message in call for call in calls)

    @patch("rich.print", autospec=True)
    def test_lint_ignores_default_task_instance_heartbeat_sec(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="scheduler",
                    options=[ConfigOption(key="task_instance_heartbeat_sec", value="0")],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]

        assert not any("task_instance_heartbeat_sec" in call for call in calls)

    @patch("airflowctl.api.client.Credentials.load")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch("rich.print")
    @patch(
        "airflowctl.ctl.commands.config_command.CONFIGS_CHANGES",
        [
            ConfigChange(
                config=ConfigParameter("test_section", "test_option"),
                suggestion="This is a test suggestion.",
            ),
        ],
    )
    def test_lint_detects_configs_with_suggestions(self, mock_rich_print, api_client_maker):
        response_config = Config(
            sections=[
                ConfigSection(
                    name="test_section",
                    options=[
                        ConfigOption(
                            key="test_option",
                            value="test_value",
                        )
                    ],
                )
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        api_client.configs.list.return_value = response_config

        config_command.lint(
            self.parser.parse_args(["config", "lint"]),
            api_client=api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "[red]Found issues in your airflow.cfg:[/red]" in calls[0]
        assert "This is a test suggestion." in calls[1]

    @pytest.mark.parametrize(
        ("lint_args", "expected_options"),
        [
            pytest.param(
                ["--option", "auth_backends"],
                ["auth_backends"],
                id="option-matches-whole-name-not-prefix",
            ),
            pytest.param(
                ["--option", "auth_backends,sql_alchemy_conn"],
                ["auth_backends", "sql_alchemy_conn"],
                id="option-comma-separated-list",
            ),
            pytest.param(
                ["--ignore-option", "auth_backends"],
                ["auth_backend", "sql_alchemy_conn"],
                id="ignore-option-matches-whole-name-not-prefix",
            ),
            pytest.param(
                ["--section", "api_auth"],
                ["auth_backends"],
                id="section-matches-whole-name-not-prefix",
            ),
            pytest.param(
                ["--section", "api_auth,database"],
                ["auth_backends", "sql_alchemy_conn"],
                id="section-comma-separated-list",
            ),
            pytest.param(
                ["--ignore-section", "api_auth"],
                ["auth_backend", "sql_alchemy_conn"],
                id="ignore-section-matches-whole-name-not-prefix",
            ),
        ],
    )
    @patch("rich.print", autospec=True)
    @patch("airflowctl.ctl.commands.config_command.CONFIGS_CHANGES", CONFUSABLE_CONFIGS_CHANGES)
    def test_lint_filters_match_whole_names(
        self, mock_rich_print, lint_args, expected_options, confusable_api_client
    ):
        config_command.lint(
            self.parser.parse_args(["config", "lint", *lint_args]),
            api_client=confusable_api_client,
        )

        assert find_reported_options(mock_rich_print) == expected_options

    @patch("rich.print", autospec=True)
    @patch("airflowctl.ctl.commands.config_command.CONFIGS_CHANGES", CONFUSABLE_CONFIGS_CHANGES)
    def test_lint_verbose_lists_ignored_names(self, mock_rich_print, confusable_api_client):
        config_command.lint(
            self.parser.parse_args(
                ["config", "lint", "--ignore-section", "api", "--ignore-option", "auth_backend", "--verbose"]
            ),
            api_client=confusable_api_client,
        )

        calls = [call[0][0] for call in mock_rich_print.call_args_list]
        assert "Ignored sections: [green]api[/green]" in calls
        assert "Ignored options: [green]auth_backend[/green]" in calls

    @patch("airflowctl.api.client.Credentials.load")
    @patch.dict(os.environ, {"AIRFLOW_CLI_TOKEN": "TEST_TOKEN"})
    @patch.dict(os.environ, {"AIRFLOW_CLI_ENVIRONMENT": "TEST_CONFIG"})
    @patch("rich.print")
    def test_config_list_masking_preservation(
        self, mock_rich_print, _mock_credentials, api_client_maker, capsys
    ):
        """
        Verify that sensitive values masked by the API (like '< hidden >') are preserved
        and displayed correctly by the CLI list command.
        """
        response_config = Config(
            sections=[
                ConfigSection(
                    name="core",
                    options=[
                        ConfigOption(key="parallelism", value="32"),
                        ConfigOption(key="fernet_key", value="< hidden >"),
                    ],
                ),
                ConfigSection(
                    name="database",
                    options=[
                        ConfigOption(key="sql_alchemy_conn", value="< hidden >"),
                    ],
                ),
            ]
        )

        api_client = api_client_maker(
            path="/api/v2/config",
            response_json=response_config.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )
        args = self.parser.parse_args(["config", "list"])
        args.func(
            args,
            api_client=api_client,
        )

        # Output is printed to stdout by AirflowConsole (using rich)
        captured = capsys.readouterr()
        output_str = captured.out

        # Check output contains masked vales
        assert "fernet_key" in output_str
        assert "< hidden >" in output_str
        assert "sql_alchemy_conn" in output_str


def test_lint_prints_failure_containing_markup(capsys):
    api_client = mock.MagicMock(spec=Client)
    api_client.configs.list.side_effect = RuntimeError("bad [/x]")

    with pytest.raises(SystemExit) as exc_info:
        config_command.lint(cli_parser.get_parser().parse_args(["config", "lint"]), api_client=api_client)

    assert exc_info.value.code == 1
    assert "bad [/x]" in capsys.readouterr().out

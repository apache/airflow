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
import re
import shutil
from unittest import mock

import pytest

from airflow.cli import cli_parser
from airflow.cli.commands import config_command
from airflow.cli.commands.config_command import ConfigChange, ConfigParameter
from airflow.configuration import conf

from tests_common.test_utils.config import conf_vars

STATSD_CONFIG_BEGIN_WITH = "# `StatsD <https://github.com/statsd/statsd>`"


class TestCliConfigList:
    @classmethod
    def setup_class(cls):
        cls.parser = cli_parser.get_parser()

    @mock.patch("airflow.cli.commands.config_command.StringIO")
    @mock.patch("airflow.cli.commands.config_command.conf")
    def test_cli_show_config_should_write_data(self, mock_conf, mock_stringio):
        config_command.show_config(self.parser.parse_args(["config", "list", "--color", "off"]))
        mock_conf.write.assert_called_once_with(
            mock_stringio.return_value.__enter__.return_value,
            section=None,
            include_examples=False,
            include_descriptions=False,
            include_sources=False,
            include_env_vars=False,
            include_providers=True,
            comment_out_everything=False,
            hide_sensitive=False,
            show_values=False,
            only_defaults=False,
        )

    @mock.patch("airflow.cli.commands.config_command.StringIO")
    @mock.patch("airflow.cli.commands.config_command.conf")
    def test_cli_show_config_should_write_data_specific_section(self, mock_conf, mock_stringio):
        config_command.show_config(
            self.parser.parse_args(["config", "list", "--section", "core", "--color", "off"])
        )
        mock_conf.write.assert_called_once_with(
            mock_stringio.return_value.__enter__.return_value,
            section="core",
            include_examples=False,
            include_descriptions=False,
            include_sources=False,
            include_env_vars=False,
            include_providers=True,
            comment_out_everything=False,
            hide_sensitive=False,
            show_values=False,
            only_defaults=False,
        )

    @conf_vars({("core", "testkey"): "test_value"})
    def test_cli_show_config_should_display_key(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--show-values"])
            )
        output = temp_stdout.getvalue()
        assert "[core]" in output
        assert "testkey = test_value" in temp_stdout.getvalue()

    def test_cli_show_config_should_not_show_sensitive_values(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(
                    ["config", "list", "--color", "off", "--show-values", "--hide-sensitive"]
                )
            )
        output = temp_stdout.getvalue()
        assert "sql_alchemy_conn = < hidden >" in output
        assert "fernet_key = < hidden >" in output

    def test_cli_show_config_should_not_show_values(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(self.parser.parse_args(["config", "list", "--color", "off"]))
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert all(not line.startswith("testkey =") for line in lines if line)

    def test_cli_show_config_should_only_show_comments_when_no_defaults(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(self.parser.parse_args(["config", "list", "--color", "off"]))
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert all(not line.startswith("#") or line.endswith("= ") for line in lines if line)

    def test_cli_show_config_shows_descriptions(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--include-descriptions"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        # comes from metrics description
        assert all(not line.startswith("# Source: ") for line in lines if line)
        assert any(line.startswith(STATSD_CONFIG_BEGIN_WITH) for line in lines if line)
        assert all(not line.startswith("# Example:") for line in lines if line)
        assert all(not line.startswith("# Variable:") for line in lines if line)

    def test_cli_show_config_shows_examples(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--include-examples"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert all(not line.startswith("# Source: ") for line in lines if line)
        assert all(not line.startswith(STATSD_CONFIG_BEGIN_WITH) for line in lines if line)
        assert any(line.startswith("# Example:") for line in lines if line)
        assert all(not line.startswith("# Variable:") for line in lines if line)

    def test_cli_show_config_shows_variables(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--include-env-vars"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert all(not line.startswith("# Source: ") for line in lines if line)
        assert all(not line.startswith(STATSD_CONFIG_BEGIN_WITH) for line in lines if line)
        assert all(not line.startswith("# Example:") for line in lines if line)
        assert any(line.startswith("# Variable:") for line in lines if line)

    def test_cli_show_config_shows_sources(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--include-sources"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert any(line.startswith("# Source: ") for line in lines if line)
        assert all(not line.startswith(STATSD_CONFIG_BEGIN_WITH) for line in lines if line)
        assert all(not line.startswith("# Example:") for line in lines if line)
        assert all(not line.startswith("# Variable:") for line in lines if line)

    def test_cli_show_config_defaults(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--defaults", "--show-values"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert all(not line.startswith("# Source: ") for line in lines if line)
        assert any(line.startswith(STATSD_CONFIG_BEGIN_WITH) for line in lines if line)
        assert any(not line.startswith("# Example:") for line in lines if line)
        assert any(not line.startswith("# Example:") for line in lines if line)
        assert any(line.startswith("# Variable:") for line in lines if line)
        assert any(
            line.startswith("# hostname_callable = airflow.utils.net.getfqdn") for line in lines if line
        )

    @conf_vars({("core", "hostname_callable"): "testfn"})
    def test_cli_show_config_defaults_not_show_conf_changes(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--defaults", "--show-values"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert any(
            line.startswith("# hostname_callable = airflow.utils.net.getfqdn") for line in lines if line
        )

    @mock.patch("os.environ", {"AIRFLOW__CORE__HOSTNAME_CALLABLE": "test_env"})
    def test_cli_show_config_defaults_do_not_show_env_changes(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--defaults", "--show-values"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert any(
            line.startswith("# hostname_callable = airflow.utils.net.getfqdn") for line in lines if line
        )

    @conf_vars({("core", "hostname_callable"): "testfn"})
    def test_cli_show_changed_defaults_when_overridden_in_conf(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--show-values"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert any(line.startswith("hostname_callable = testfn") for line in lines if line)

    @mock.patch("os.environ", {"AIRFLOW__CORE__HOSTNAME_CALLABLE": "test_env"})
    def test_cli_show_changed_defaults_when_overridden_in_env(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--show-values"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert any(line.startswith("hostname_callable = test_env") for line in lines if line)

    def test_cli_has_providers(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--show-values"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        assert any(line.startswith("celery_config_options") for line in lines if line)

    def test_cli_comment_out_everything(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.show_config(
                self.parser.parse_args(["config", "list", "--color", "off", "--comment-out-everything"])
            )
        output = temp_stdout.getvalue()
        lines = output.splitlines()
        bad_lines = [l for l in lines if l and not (not l.strip() or l.startswith(("#", "[")))]  # noqa: E741
        assert bad_lines == []


class TestCliConfigGetValue:
    @classmethod
    def setup_class(cls):
        cls.parser = cli_parser.get_parser()

    @conf_vars({("core", "test_key"): "test_value"})
    def test_should_display_value(self, stdout_capture):
        with stdout_capture as temp_stdout:
            config_command.get_value(self.parser.parse_args(["config", "get-value", "core", "test_key"]))

        assert temp_stdout.getvalue().strip() == "test_value"

    @mock.patch("airflow.cli.commands.config_command.conf")
    def test_should_not_raise_exception_when_section_for_config_with_value_defined_elsewhere_is_missing(
        self, mock_conf
    ):
        # no section in config
        mock_conf.has_section.return_value = False
        # pretend that the option is defined by other means
        mock_conf.has_option.return_value = True

        config_command.get_value(self.parser.parse_args(["config", "get-value", "some_section", "value"]))

    def test_should_raise_exception_when_option_is_missing(self, caplog):
        config_command.get_value(
            self.parser.parse_args(["config", "get-value", "missing-section", "dags_folder"])
        )
        assert "section/key [missing-section/dags_folder] not found in config" in caplog.text


class TestConfigLint:
    @pytest.mark.parametrize(
        "removed_config", [config for config in config_command.CONFIGS_CHANGES if config.was_removed]
    )
    def test_lint_detects_removed_configs(self, removed_config, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=True):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip()) if output else ""
        normalized_message = (
            re.sub(r"\s+", " ", removed_config.message.strip()) if removed_config.message else ""
        )

        assert normalized_message.lower() in normalized_output.lower()

    @pytest.mark.parametrize(
        "default_changed_config",
        [config for config in config_command.CONFIGS_CHANGES if config.default_change],
    )
    def test_lint_detects_default_changed_configs(self, default_changed_config, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=True):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        if default_changed_config.message is not None:
            normalized_output = re.sub(r"\s+", " ", output.strip())
            normalized_message = re.sub(r"\s+", " ", default_changed_config.message.strip())

            assert normalized_message in normalized_output

    @pytest.mark.parametrize(
        ("section", "option", "suggestion"),
        [
            (
                "core",
                "check_slas",
                "The SLA feature is removed in Airflow 3.0, to be replaced with Airflow Alerts in future",
            ),
            (
                "core",
                "strict_dataset_uri_validation",
                "Dataset URI with a defined scheme will now always be validated strictly, raising a hard error on validation failure.",
            ),
            (
                "logging",
                "enable_task_context_logger",
                "Remove TaskContextLogger: Replaced by the Log table for better handling of task log messages outside the execution context.",
            ),
        ],
    )
    def test_lint_with_specific_removed_configs(self, section, option, suggestion, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=True):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        expected_message = f"Removed deprecated `{option}` configuration parameter from `{section}` section."
        assert expected_message in normalized_output

        assert suggestion in normalized_output

    def test_lint_specific_section_option(self, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=True):
            with stdout_capture as temp_stdout:
                config_command.lint_config(
                    cli_parser.get_parser().parse_args(
                        ["config", "lint", "--section", "core", "--option", "check_slas"]
                    )
                )

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        assert (
            "Removed deprecated `check_slas` configuration parameter from `core` section."
            in normalized_output
        )

    def test_lint_with_invalid_section_option(self, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=False):
            with stdout_capture as temp_stdout:
                config_command.lint_config(
                    cli_parser.get_parser().parse_args(
                        ["config", "lint", "--section", "invalid_section", "--option", "invalid_option"]
                    )
                )

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        assert "No issues found in your airflow.cfg." in normalized_output

    def test_lint_detects_multiple_issues(self, stdout_capture):
        with mock.patch(
            "airflow.configuration.conf.has_option",
            side_effect=lambda section, option, lookup_from_deprecated: (
                option in ["check_slas", "strict_dataset_uri_validation"]
            ),
        ):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        assert (
            "Removed deprecated `check_slas` configuration parameter from `core` section."
            in normalized_output
        )
        assert (
            "Removed deprecated `strict_dataset_uri_validation` configuration parameter from `core` section."
            in normalized_output
        )

    @pytest.mark.parametrize(
        "removed_configs",
        [
            [
                (
                    "core",
                    "check_slas",
                    "The SLA feature is removed in Airflow 3.0, to be replaced with Airflow Alerts in future",
                ),
                (
                    "core",
                    "strict_dataset_uri_validation",
                    "Dataset URI with a defined scheme will now always be validated strictly, raising a hard error on validation failure.",
                ),
                (
                    "logging",
                    "enable_task_context_logger",
                    "Remove TaskContextLogger: Replaced by the Log table for better handling of task log messages outside the execution context.",
                ),
            ],
        ],
    )
    def test_lint_detects_multiple_removed_configs(self, removed_configs, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=True):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        for section, option, suggestion in removed_configs:
            expected_message = (
                f"Removed deprecated `{option}` configuration parameter from `{section}` section."
            )
            assert expected_message in normalized_output

            if suggestion:
                assert suggestion in normalized_output

    @pytest.mark.parametrize(
        "renamed_configs",
        [
            # Case 1: Renamed configurations within the same section
            [
                ("core", "non_pooled_task_slot_count", "core", "default_pool_task_slot_count"),
                ("scheduler", "processor_poll_interval", "scheduler", "scheduler_idle_sleep_time"),
            ],
            # Case 2: Renamed configurations across sections
            [
                ("admin", "hide_sensitive_variable_fields", "core", "hide_sensitive_var_conn_fields"),
                ("core", "worker_precheck", "celery", "worker_precheck"),
            ],
        ],
    )
    def test_lint_detects_renamed_configs(self, renamed_configs, stdout_capture):
        with mock.patch("airflow.configuration.conf.has_option", return_value=True):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        for old_section, old_option, new_section, new_option in renamed_configs:
            if old_section == new_section:
                expected_message = f"`{old_option}` configuration parameter renamed to `{new_option}` in the `{old_section}` section."
            else:
                expected_message = f"`{old_option}` configuration parameter moved from `{old_section}` section to `{new_section}` section as `{new_option}`."
            assert expected_message in normalized_output

    @pytest.mark.parametrize(
        ("env_var", "config_change", "expected_message"),
        [
            (
                "AIRFLOW__CORE__CHECK_SLAS",
                ConfigChange(
                    config=ConfigParameter("core", "check_slas"),
                    suggestion="The SLA feature is removed in Airflow 3.0, to be replaced with Airflow Alerts in future",
                ),
                "Removed deprecated `check_slas` configuration parameter from `core` section.",
            ),
            (
                "AIRFLOW__CORE__strict_dataset_uri_validation",
                ConfigChange(
                    config=ConfigParameter("core", "strict_dataset_uri_validation"),
                    suggestion="Dataset URI with a defined scheme will now always be validated strictly, raising a hard error on validation failure.",
                ),
                "Removed deprecated `strict_dataset_uri_validation` configuration parameter from `core` section.",
            ),
        ],
    )
    def test_lint_detects_configs_with_env_vars(
        self,
        env_var,
        config_change,
        expected_message,
        stdout_capture,
    ):
        with mock.patch.dict(os.environ, {env_var: "some_value"}):
            with mock.patch("airflow.configuration.conf.has_option", return_value=True):
                with stdout_capture as temp_stdout:
                    config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

                output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        assert expected_message in normalized_output
        assert config_change.suggestion in normalized_output

    def test_lint_detects_invalid_config(self, stdout_capture):
        with mock.patch.dict(os.environ, {"AIRFLOW__CORE__PARALLELISM": "0"}):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        assert (
            "Invalid value `0` set for `parallelism` configuration parameter in `core` section."
            in normalized_output
        )

    def test_lint_detects_invalid_config_negative(self, stdout_capture):
        with mock.patch.dict(os.environ, {"AIRFLOW__CORE__PARALLELISM": "42"}):
            with stdout_capture as temp_stdout:
                config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

            output = temp_stdout.getvalue()

        normalized_output = re.sub(r"\s+", " ", output.strip())

        assert "Invalid value" not in normalized_output

    @pytest.mark.parametrize(
        ("expose_config", "expect_issue"),
        [
            pytest.param("non-sensitive-only", True, id="deprecated-value"),
            pytest.param("True", False, id="boolean-value"),
        ],
    )
    def test_lint_detects_deprecated_expose_config_value(self, expose_config, expect_issue, stdout_capture):
        with conf_vars({("api", "expose_config"): expose_config}), stdout_capture as temp_stdout:
            config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

        normalized_output = re.sub(r"\s+", " ", temp_stdout.getvalue().strip())
        expected_message = "Invalid value `non-sensitive-only` set for `expose_config` configuration parameter in `api` section."

        assert (expected_message in normalized_output) is expect_issue

    @pytest.mark.parametrize(
        ("remove_if_equals", "config_value", "expect_issue"),
        [
            pytest.param("removed_value", "removed_value", True, id="match"),
            pytest.param("removed_value", "kept_value", False, id="no-match"),
            pytest.param("", "", True, id="empty-string-match"),
            pytest.param("", "kept_value", False, id="empty-string-no-match"),
        ],
    )
    def test_lint_reports_conditional_removal_only_when_value_matches(
        self, remove_if_equals, config_value, expect_issue, stdout_capture
    ):
        config_change = ConfigChange(
            config=ConfigParameter("test_section", "test_option"),
            was_removed=True,
            remove_if_equals=remove_if_equals,
        )
        with (
            mock.patch.object(config_command, "CONFIGS_CHANGES", [config_change]),
            conf_vars({("test_section", "test_option"): config_value}),
            stdout_capture as temp_stdout,
        ):
            config_command.lint_config(cli_parser.get_parser().parse_args(["config", "lint"]))

        normalized_output = re.sub(r"\s+", " ", temp_stdout.getvalue().strip())
        expected_message = (
            "Removed deprecated `test_option` configuration parameter from `test_section` section."
        )

        assert (expected_message in normalized_output) is expect_issue

    @pytest.mark.parametrize(
        ("section", "option", "value"),
        [
            ("core", "hostname", ":"),
            ("email", "email_backend", "airflow.contrib.utils.sendgrid.send_email"),
            ("elasticsearch", "log_id_template", "{dag_id}-{task_id}-{logical_date}-{try_number}"),
            (
                "logging",
                "log_filename_template",
                "{{ ti.dag_id }}/{{ ti.task_id }}/{{ ts }}/{{ try_number }}.log",
            ),
            (
                "logging",
                "log_filename_template",
                "dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/"
                "{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}"
                "attempt={{ try_number }}.log",
            ),
        ],
    )
    def test_lint_detects_shipped_conditional_removals(self, section, option, value, stdout_capture):
        env_var = f"AIRFLOW__{section.upper()}__{option.upper()}"
        with mock.patch.dict(os.environ, {env_var: value}), stdout_capture as temp_stdout:
            config_command.lint_config(
                cli_parser.get_parser().parse_args(["config", "lint", "--section", section])
            )

        normalized_output = re.sub(r"\s+", " ", temp_stdout.getvalue().strip())

        assert f"`{option}` configuration parameter from `{section}` section." in normalized_output

    @pytest.mark.parametrize("option", ["local_task_job_heartbeat_sec", "task_instance_heartbeat_sec"])
    def test_lint_detects_removed_task_heartbeat_options(self, option, stdout_capture):
        with conf_vars({("scheduler", option): "10"}), stdout_capture as temp_stdout:
            config_command.lint_config(
                cli_parser.get_parser().parse_args(["config", "lint", "--section", "scheduler"])
            )

        normalized_output = re.sub(r"\s+", " ", temp_stdout.getvalue().strip())

        assert f"Removed `{option}` configuration parameter from `scheduler` section." in normalized_output
        assert "`min_heartbeat_interval` in the `workers` section" in normalized_output


class TestCliConfigUpdate:
    @conf_vars({("core", "executor"): "SequentialExecutor"})
    def test_update_config_all_options_dry_run(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        initial_config = "[core]\nexecutor = SequentialExecutor\n"
        cfg_file.write_text(initial_config)

        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))

        def fake_write_custom_config(file, **kwargs):
            file.write("updated_config_dry_run")

        monkeypatch.setattr(conf, "write_custom_config", fake_write_custom_config)

        parser = cli_parser.get_parser()
        args = parser.parse_args(
            [
                "config",
                "update",
                "--all-recommendations",
            ]
        )

        config_command.update_config(args)

        output = capsys.readouterr().out

        assert "Dry-run mode enabled" in output
        assert "The following are the changes in airflow config:" in output

        current_cfg = cfg_file.read_text()
        assert initial_config in current_cfg, "Dry-run should not modify the config file."

    @conf_vars({("core", "executor"): "SequentialExecutor"})
    def test_update_config_dry_run_does_not_touch_filesystem(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        cfg_file.write_text("[core]\nexecutor = SequentialExecutor\n")

        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(conf, "write_custom_config", lambda file, **kwargs: file.write("preview_config"))

        def read_only_copy2(src, dst):
            raise OSError("Read-only file system")

        monkeypatch.setattr(shutil, "copy2", read_only_copy2)

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--all-recommendations"])

        config_command.update_config(args)

        output = capsys.readouterr().out
        assert "preview_config" in output
        assert "Backup saved as" not in output
        assert not (tmp_path / "airflow.cfg.bak").exists()

    @conf_vars({("core", "executor"): "SequentialExecutor"})
    def test_update_config_all_options_fix(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        initial_config = "[core]\nexecutor = SequentialExecutor\n"
        cfg_file.write_text(initial_config)

        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))

        def fake_write_custom_config(file, **kwargs):
            file.write("updated_config")

        monkeypatch.setattr(conf, "write_custom_config", fake_write_custom_config)

        def fake_copy2(src, dst):
            with open(dst, "w") as f:
                f.write("backup_config")

        monkeypatch.setattr(shutil, "copy2", fake_copy2)

        parser = cli_parser.get_parser()
        args = parser.parse_args(
            [
                "config",
                "update",
                "--fix",
                "--all-recommendations",
            ]
        )

        config_command.update_config(args)

        output = capsys.readouterr().out
        assert "Backup saved as" in output
        assert "The following are the changes in airflow config:" in output

        updated_cfg = cfg_file.read_text()
        assert "updated_config" in updated_cfg, "Fix mode should update the configuration file."

        backup_path = str(cfg_file) + ".bak"
        assert os.path.exists(backup_path), "Backup file should be created."
        backup_content = open(backup_path).read()
        assert "backup_config" in backup_content, "Backup file should contain the original content."

    @pytest.mark.parametrize("option", ["local_task_job_heartbeat_sec", "task_instance_heartbeat_sec"])
    def test_update_config_fix_removes_task_heartbeat_options(self, option, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        cfg_file.write_text(f"[scheduler]\n{option} = 10\n")
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(
            conf, "as_dict", lambda *args, **kwargs: {"scheduler": {option: ("10", "airflow.cfg")}}
        )
        monkeypatch.setattr(conf, "write_custom_config", lambda file, **kwargs: file.write(""))

        args = cli_parser.get_parser().parse_args(["config", "update", "--fix", "--all-recommendations"])
        config_command.update_config(args)

        output = capsys.readouterr().out
        assert f"Removed 'scheduler/{option}' from configuration." in output
        assert "Renamed" not in output

    @pytest.mark.parametrize(
        ("flag", "present_key", "absent_key"),
        [
            ("--option", "core/dag_concurrency", "core/worker_precheck"),
            ("--ignore-option", "core/worker_precheck", "core/dag_concurrency"),
        ],
    )
    def test_update_config_filters_by_bare_option_name(
        self, flag, present_key, absent_key, tmp_path, monkeypatch, capsys
    ):
        cfg_file = tmp_path / "airflow.cfg"
        cfg_file.write_text("[core]\ndag_concurrency = 16\nworker_precheck = True\n")
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(
            conf,
            "as_dict",
            lambda *args, **kwargs: {
                "core": {
                    "dag_concurrency": ("16", "airflow.cfg"),
                    "worker_precheck": ("True", "airflow.cfg"),
                }
            },
        )
        monkeypatch.setattr(conf, "write_custom_config", lambda file, **kwargs: file.write(""))

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--all-recommendations", flag, "dag_concurrency"])
        config_command.update_config(args)

        output = capsys.readouterr().out
        assert f"'{present_key}'" in output
        assert f"'{absent_key}'" not in output

    @conf_vars(
        {
            ("database", "sql_alchemy_conn"): "postgresql://airflow:S3cr3tPassword@db:5432/airflow",
            ("core", "dags_folder"): "/opt/airflow/dags",
            ("core", "dataset_manager_kwargs"): '{"password": "LegacyDatasetSecret"}',
            ("core", "internal_api_secret_key"): "LegacyInternalApiSecret",
            ("smtp", "smtp_password"): "LegacySmtpSecret",
        }
    )
    def test_update_config_dry_run_masks_sensitive_values(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        cfg_file.write_text("[core]\nexecutor = SequentialExecutor\n")
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update"])

        config_command.update_config(args)

        output = capsys.readouterr().out
        assert "S3cr3tPassword" not in output
        assert "LegacyDatasetSecret" not in output
        assert "LegacyInternalApiSecret" not in output
        assert "LegacySmtpSecret" not in output
        assert "< hidden >" in output
        assert "/opt/airflow/dags" in output, "Non-sensitive values must stay visible in the preview."
        assert "Use `--show-sensitive` to" in output

    @conf_vars({("database", "sql_alchemy_conn"): "postgresql://airflow:S3cr3tPassword@db:5432/airflow"})
    def test_update_config_dry_run_show_sensitive_reveals_values(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        cfg_file.write_text("[core]\nexecutor = SequentialExecutor\n")
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--show-sensitive"])

        config_command.update_config(args)

        output = capsys.readouterr().out
        assert "S3cr3tPassword" in output
        assert "Use `--show-sensitive` to" not in output

    @conf_vars({("database", "sql_alchemy_conn"): "postgresql://airflow:S3cr3tPassword@db:5432/airflow"})
    def test_update_config_fix_always_writes_real_values(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        cfg_file.write_text("[core]\nexecutor = SequentialExecutor\n")
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(shutil, "copy2", lambda src, dst: None)

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--fix"])

        config_command.update_config(args)

        written_cfg = cfg_file.read_text()
        assert "S3cr3tPassword" in written_cfg, "--fix must write real values to airflow.cfg."
        assert "< hidden >" not in written_cfg

    @conf_vars(
        {
            ("core", "executor"): "SequentialExecutor",
            ("dag_processor", "dag_bundle_config_list"): (
                '[\n    {\n        "name": "custom-dags-folder"\n    }\n]'
            ),
        }
    )
    def test_update_config_fix_writes_multiline_values_readably(self, tmp_path, monkeypatch, capsys):
        # regression test for https://github.com/apache/airflow/issues/79344:
        # airflow config update --fix must write multi-line values with indented
        # continuation lines so configparser can read the file back.
        import configparser

        cfg_file = tmp_path / "airflow.cfg"
        initial_config = (
            "[dag_processor]\n"
            "dag_bundle_config_list = [\n"
            "    {\n"
            '        "name": "custom-dags-folder"\n'
            "    }\n"
            "]\n"
        )
        cfg_file.write_text(initial_config)
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(shutil, "copy2", lambda src, dst: None)

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--fix"])
        config_command.update_config(args)

        written_cfg = cfg_file.read_text()
        assert "[dag_processor]" in written_cfg
        assert "dag_bundle_config_list = [" in written_cfg
        # Continuation lines must be indented so configparser can re-read them.
        assert any(line.startswith("    {") for line in written_cfg.splitlines())

        # The file written by --fix must be readable by configparser back to the same value.
        # The original bug wrote continuation lines at column 0, which configparser rejects.
        expected = configparser.ConfigParser()
        expected.read_string(initial_config)
        reparsed = configparser.ConfigParser()
        reparsed.read_string(written_cfg)
        assert reparsed.get("dag_processor", "dag_bundle_config_list") == expected.get(
            "dag_processor", "dag_bundle_config_list"
        )

    def test_write_custom_config_writes_empty_value_as_blank_assignment(self):
        import io

        from airflow.configuration import AirflowConfigParser

        parser = AirflowConfigParser()
        parser.read_string("[core]\nempty_opt =\n")

        for comment_out_defaults in (True, False):
            buf = io.StringIO()
            parser.write_custom_config(buf, comment_out_defaults=comment_out_defaults)
            content = buf.getvalue()
            assert "empty_opt = \n" in content or "empty_opt =\n" in content

    def test_update_config_fix_does_not_truncate_cfg_when_writing_fails(self, tmp_path, monkeypatch, capsys):
        # regression test: airflow.cfg must never be truncated to 0 bytes if the update fails.
        cfg_file = tmp_path / "airflow.cfg"
        initial_config = "[core]\nexecutor = SequentialExecutor\n"
        cfg_file.write_text(initial_config)
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(shutil, "copy2", lambda src, dst: None)

        def failing_write_custom_config(file, **kwargs):
            raise RuntimeError("boom")

        monkeypatch.setattr(conf, "write_custom_config", failing_write_custom_config)

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--fix"])

        with pytest.raises(RuntimeError, match="boom"):
            config_command.update_config(args)

        assert cfg_file.read_text() == initial_config, "airflow.cfg must be left untouched on failure."
        assert cfg_file.stat().st_size > 0

    def test_update_config_fix_writes_through_atomic_replace(self, tmp_path, monkeypatch, capsys):
        cfg_file = tmp_path / "airflow.cfg"
        initial_config = "[core]\nexecutor = SequentialExecutor\n"
        cfg_file.write_text(initial_config)
        monkeypatch.setattr(config_command, "AIRFLOW_CONFIG", str(cfg_file))
        monkeypatch.setattr(shutil, "copy2", lambda src, dst: None)

        parser = cli_parser.get_parser()
        args = parser.parse_args(["config", "update", "--fix"])
        config_command.update_config(args)

        written = cfg_file.read_text()
        assert written.strip(), "airflow.cfg must not be empty after --fix."
        # The temporary file used for the atomic replace must not be left behind.
        leftovers = [p.name for p in tmp_path.iterdir() if p.name.startswith(".airflow.cfg.")]
        assert leftovers == []


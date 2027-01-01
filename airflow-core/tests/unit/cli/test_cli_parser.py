#!/usr/bin/env python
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
import contextlib
import logging
import os
import re
import subprocess
import sys
import timeit
from collections import Counter
from collections.abc import Callable, Iterable
from importlib import reload
from io import StringIO
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest

from airflow.cli import cli_config, cli_parser
from airflow.cli.cli_config import (
    ActionCommand,
    Arg,
    CLICommand,
    GroupCommand,
    core_commands,
    lazy_load_command,
)
from airflow.cli.utils import CliConflictError
from airflow.configuration import AIRFLOW_HOME
from airflow.executors import executor_loader

from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.db_test

LEGAL_LONG_OPTION_PATTERN = re.compile(r"^--[a-z0-9]+(-[a-z0-9]+)*$")
LEGAL_SHORT_OPTION_PATTERN = re.compile(r"^-[a-zA-Z]$")
LEGAL_POSITIONAL_ARG_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
LEGAL_COMMAND_NAME_PATTERN = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")


def _iter_command_groups(
    group_name: str,
    commands: Iterable[CLICommand],
) -> Iterable[tuple[str, list[CLICommand]]]:
    command_list = list(commands)
    yield group_name, command_list
    for command in command_list:
        if isinstance(command, GroupCommand):
            yield from _iter_command_groups(f"{group_name} > {command.name}", command.subcommands)


def _get_command_groups() -> list[tuple[str, list[CLICommand]]]:
    top_level_sources: list[tuple[str, Iterable[CLICommand]]] = [
        ("airflow_commands", cli_parser.airflow_commands),
        ("dag_cli_commands", cli_config.dag_cli_commands),
    ]
    for name, value in vars(cli_config).items():
        if (
            name.endswith("_COMMANDS")
            and isinstance(value, (list, tuple))
            and all(isinstance(item, (ActionCommand, GroupCommand)) for item in value)
        ):
            top_level_sources.append((f"cli_config.{name}", value))
    return [
        group
        for source_name, commands in top_level_sources
        for group in _iter_command_groups(source_name, commands)
    ]


def _get_cli_args() -> list[tuple[str, Arg]]:
    args_by_id: dict[int, tuple[str, Arg]] = {}
    for name, value in vars(cli_config).items():
        if isinstance(value, Arg):
            args_by_id[id(value)] = (f"cli_config.{name}", value)

    for group_name, commands in _get_command_groups():
        for command in commands:
            if isinstance(command, ActionCommand):
                for arg in command.args:
                    args_by_id.setdefault(id(arg), (f"{group_name} > {command.name}", arg))
    return list(args_by_id.values())


def _assert_valid_flag(source: str, flag: str, *, allow_positional: bool) -> None:
    if flag.startswith("--"):
        assert LEGAL_LONG_OPTION_PATTERN.match(flag) is not None, (
            f"{source}: long flag {flag!r} must use kebab-case"
        )
    elif flag.startswith("-"):
        assert LEGAL_SHORT_OPTION_PATTERN.match(flag) is not None, (
            f"{source}: short flag {flag!r} must be a single letter"
        )
    else:
        assert allow_positional, f"{source}: multi-flag Arg cannot contain positional {flag!r}"
        assert LEGAL_POSITIONAL_ARG_PATTERN.match(flag) is not None, (
            f"{source}: positional arg {flag!r} must be a lowercase identifier"
        )


@pytest.fixture
def restore_cli_parser():
    yield
    reload(cli_parser)


class TestCli:
    def test_arg_flags_are_non_empty_tuples(self):
        """Test that every Arg defines flags as a non-empty tuple with distinct values."""
        cli_args = _get_cli_args()
        assert cli_args
        for source, arg in cli_args:
            assert isinstance(arg.flags, tuple), (
                f"{source}: Arg flags must be a tuple, got {type(arg.flags).__name__} ({arg.flags!r})"
            )
            assert arg.flags, f"{source}: Arg flags tuple must not be empty"
            assert len(arg.flags) == len(set(arg.flags)), (
                f"{source}: Arg defines duplicate flags {arg.flags!r}"
            )

    def test_arg_option_long_only(self):
        """Test that single-flag CLI Arg names follow long, short, or positional conventions."""
        cli_args = _get_cli_args()
        assert cli_args
        single_flag_args = [
            (source, arg) for source, arg in cli_args if isinstance(arg.flags, tuple) and len(arg.flags) == 1
        ]
        assert single_flag_args
        for source, arg in single_flag_args:
            _assert_valid_flag(source, arg.flags[0], allow_positional=True)

    def test_arg_option_mix_short_long(self):
        """Test that multi-flag CLI Arg names use valid short and long options."""
        cli_args = _get_cli_args()
        assert cli_args
        multi_flag_args = [
            (source, arg) for source, arg in cli_args if isinstance(arg.flags, tuple) and len(arg.flags) >= 2
        ]
        assert multi_flag_args
        for source, arg in multi_flag_args:
            if len(arg.flags) == 2 and not arg.flags[0].startswith("--"):
                assert arg.flags[1].startswith("--"), (
                    f"{source}: second flag {arg.flags[1]!r} must be a long flag"
                )
            for flag in arg.flags:
                _assert_valid_flag(source, flag, allow_positional=False)

    def test_arg_help_text(self):
        """Test that every Arg defines a non-empty help string."""
        cli_args = _get_cli_args()
        assert cli_args
        for source, arg in cli_args:
            help_text = arg.kwargs.get("help")
            assert isinstance(help_text, str), (
                f"{source}: Arg {arg.flags!r} must define help as a string, got {help_text!r}"
            )
            assert help_text.strip(), f"{source}: Arg {arg.flags!r} help text must not be empty"

    def test_subcommand_name_and_help(self):
        """Test that every command and group uses a kebab-case name and defines non-empty help."""
        command_groups = _get_command_groups()
        assert command_groups
        for group_name, commands in command_groups:
            for command in commands:
                assert LEGAL_COMMAND_NAME_PATTERN.match(command.name) is not None, (
                    f"{group_name}: command name {command.name!r} must use kebab-case"
                )
                assert isinstance(command.help, str), (
                    f"{group_name} > {command.name}: command help must be a string, got {command.help!r}"
                )
                assert command.help.strip(), f"{group_name} > {command.name}: command help must not be empty"

    def test_subcommand_conflict(self):
        """Test that no command group contains duplicate subcommand names."""
        command_groups = _get_command_groups()
        assert command_groups
        for group_name, commands in command_groups:
            duplicates = [
                name
                for name, count in Counter(command.name.lower() for command in commands).items()
                if count > 1
            ]
            assert not duplicates, f"Command group {group_name} has duplicate subcommands: {duplicates}"

    def test_subcommand_arg_name_conflict(self):
        """Test that no command repeats the same Arg definition."""
        command_groups = _get_command_groups()
        assert command_groups
        for group_name, commands in command_groups:
            for command in commands:
                if isinstance(command, ActionCommand):
                    duplicates = [arg.flags for arg, count in Counter(command.args).items() if count > 1]
                    assert not duplicates, (
                        f"Command {group_name} > {command.name} has duplicate Arg definitions: {duplicates}"
                    )

    def test_subcommand_arg_flag_conflict(self):
        """Test that no command defines conflicting positional, short, or long flags."""
        command_groups = _get_command_groups()
        assert command_groups
        for group_name, commands in command_groups:
            for command in commands:
                if isinstance(command, ActionCommand):
                    flags = [
                        flag
                        for arg in command.args
                        for flag in (arg.flags if isinstance(arg.flags, (tuple, list)) else (arg.flags,))
                    ]
                    duplicates = [flag for flag, count in Counter(flags).items() if count > 1]
                    assert not duplicates, (
                        f"Command {group_name} > {command.name} has duplicate flags: {duplicates}"
                    )

    @staticmethod
    def mock_duplicate_command():
        return [
            ActionCommand(
                name="test_command",
                help="does nothing",
                func=lambda: None,
                args=[],
            ),
            ActionCommand(
                name="test_command",
                help="just a command that'll conflict with the other one",
                func=lambda: None,
                args=[],
            ),
        ]

    @pytest.mark.usefixtures("restore_cli_parser")
    @patch(
        "airflow.providers_manager.ProvidersManager.cli_command_functions",
        new_callable=mock.PropertyMock,
    )
    def test_dynamic_conflict_detection(self, mock_cli_command_functions: MagicMock):
        mock_cli_command_functions.return_value = [self.mock_duplicate_command]

        test_command = ActionCommand(
            name="test_command",
            help="does nothing",
            func=lambda: None,
            args=[],
        )
        core_commands.append(test_command)

        try:
            with pytest.raises(CliConflictError, match="test_command"):
                # force re-evaluation of cli commands (done in top level code)
                reload(cli_parser)
        finally:
            core_commands.remove(test_command)

    @pytest.mark.usefixtures("restore_cli_parser")
    @pytest.mark.parametrize(
        "module_pattern",
        ["airflow.auth.managers", "airflow.executors.executor_loader"],
    )
    def test_should_not_import_in_cli_parser(self, module_pattern: str):
        """Test that cli_parser does not import auth_managers or executor_loader at import time."""
        # Remove the module from sys.modules if present to force a fresh import
        import sys

        modules_to_remove = [mod for mod in sys.modules.keys() if module_pattern in mod]
        removed_modules = {}
        for mod in modules_to_remove:
            removed_modules[mod] = sys.modules.pop(mod)

        try:
            reload(cli_parser)
            # Check that the module pattern is not in sys.modules after reload
            loaded_modules = list(sys.modules.keys())
            matching_modules = [mod for mod in loaded_modules if module_pattern in mod]
            assert not matching_modules, (
                f"Module pattern '{module_pattern}' found in sys.modules: {matching_modules}"
            )
        finally:
            # Restore removed modules
            sys.modules.update(removed_modules)

    @pytest.mark.parametrize(
        (
            "cli_command_functions",
            "cli_command_providers",
            "executor_without_check",
            "expected_loaded_executors",
        ),
        [
            pytest.param(
                [],
                set(),
                {
                    ("path.to.KubernetesExecutor", "apache-airflow-providers-cncf-kubernetes"),
                },
                ["path.to.KubernetesExecutor"],
                id="empty cli section should load all the executors by ExecutorLoader",
            ),
            pytest.param(
                [lambda: [ActionCommand(name="celery", help="", func=lambda: None, args=[])]],
                {"apache-airflow-providers-celery"},
                {
                    ("path.to.CeleryExecutor", "apache-airflow-providers-celery"),
                    ("path.to.KubernetesExecutor", "apache-airflow-providers-cncf-kubernetes"),
                },
                ["path.to.KubernetesExecutor"],
                id="only partial executor define cli section in provider info, should load the rest by ExecutorLoader",
            ),
            pytest.param(
                [
                    lambda: [ActionCommand(name="celery", help="", func=lambda: None, args=[])],
                    lambda: [ActionCommand(name="kubernetes", help="", func=lambda: None, args=[])],
                ],
                {"apache-airflow-providers-celery", "apache-airflow-providers-cncf-kubernetes"},
                {
                    ("path.to.CeleryExecutor", "apache-airflow-providers-celery"),
                    ("path.to.KubernetesExecutor", "apache-airflow-providers-cncf-kubernetes"),
                },
                [],
                id="all executors define cli section in provider info, should not load any by ExecutorLoader",
            ),
        ],
    )
    @pytest.mark.usefixtures("restore_cli_parser")
    @patch("airflow.executors.executor_loader.ExecutorLoader.import_executor_cls")
    @patch(
        "airflow.executors.executor_loader.ExecutorLoader.get_executor_names",
    )
    @patch(
        "airflow.providers_manager.ProvidersManager.executor_without_check",
        new_callable=mock.PropertyMock,
    )
    @patch(
        "airflow.providers_manager.ProvidersManager.cli_command_providers",
        new_callable=mock.PropertyMock,
    )
    @patch(
        "airflow.providers_manager.ProvidersManager.cli_command_functions",
        new_callable=mock.PropertyMock,
    )
    def test_compat_cli_loading_for_executors_commands(
        self,
        mock_cli_command_functions: MagicMock,
        mock_cli_command_providers: MagicMock,
        mock_executor_without_check: MagicMock,
        mock_get_executor_names: MagicMock,
        mock_import_executor_cls: MagicMock,
        cli_command_functions: list[Callable[[], list[ActionCommand | cli_parser.GroupCommand]]],
        cli_command_providers: set[str],
        executor_without_check: set[tuple[str, str]],
        expected_loaded_executors: list[str],
        caplog,
    ):
        # Create mock ExecutorName objects
        mock_executor_names = [
            MagicMock(name=executor_name.split(".")[-1], module_path=executor_name)
            for executor_name, _ in executor_without_check
        ]

        # Create mock executor classes that return empty command lists
        mock_executor_instance = MagicMock()
        mock_executor_instance.get_cli_commands.return_value = []
        mock_import_executor_cls.return_value = (mock_executor_instance, None)

        # mock
        mock_cli_command_functions.return_value = cli_command_functions
        mock_cli_command_providers.return_value = cli_command_providers
        mock_executor_without_check.return_value = executor_without_check
        mock_get_executor_names.return_value = mock_executor_names

        # act
        with caplog.at_level(logging.WARNING, logger="airflow.cli.cli_parser"):
            reload(cli_parser)

        # assert
        expected_warning = "Please define the 'cli' section in the 'get_provider_info' for custom executors to avoid this warning."
        if expected_loaded_executors:
            assert expected_warning in caplog.text
            for executor_path in expected_loaded_executors:
                assert executor_path in caplog.text
        else:
            assert expected_warning not in caplog.text

        # Verify import_executor_cls was called with correct ExecutorName objects
        if expected_loaded_executors:
            expected_calls = [
                mock.call(executor_name)
                for executor_name in mock_executor_names
                if executor_name.module_path in expected_loaded_executors
            ]
            mock_import_executor_cls.assert_has_calls(expected_calls, any_order=True)
        else:
            mock_import_executor_cls.assert_not_called()

    @pytest.mark.parametrize(
        (
            "cli_command_functions",
            "cli_command_providers",
            "auth_manager_without_check",
            "auth_manager_cls_path",
            "expected_loaded",
        ),
        [
            pytest.param(
                [],
                set(),
                {
                    (
                        "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
                        "apache-airflow-providers-fab",
                    ),
                },
                "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
                True,
                id="empty cli section should load auth manager",
            ),
            pytest.param(
                [lambda: [ActionCommand(name="fab", help="", func=lambda: None, args=[])]],
                {"apache-airflow-providers-fab"},
                {
                    (
                        "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
                        "apache-airflow-providers-fab",
                    ),
                },
                "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
                False,
                id="auth manager with cli section should not load by import_string",
            ),
            pytest.param(
                [],
                set(),
                {
                    (
                        "airflow.providers.amazon.aws.auth_manager.aws_auth_manager.AwsAuthManager",
                        "apache-airflow-providers-amazon",
                    ),
                    (
                        "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
                        "apache-airflow-providers-fab",
                    ),
                },
                "airflow.providers.amazon.aws.auth_manager.aws_auth_manager.AwsAuthManager",
                True,
                id="only configured auth manager should be loaded",
            ),
        ],
    )
    @pytest.mark.usefixtures("restore_cli_parser")
    @patch(
        "airflow.providers_manager.ProvidersManager.cli_command_functions",
        new_callable=mock.PropertyMock,
    )
    @patch(
        "airflow.providers_manager.ProvidersManager.cli_command_providers",
        new_callable=mock.PropertyMock,
    )
    @patch(
        "airflow.providers_manager.ProvidersManager.auth_manager_without_check",
        new_callable=mock.PropertyMock,
    )
    @patch("airflow.configuration.conf.get")
    @patch("airflow._shared.module_loading.import_string")
    def test_compat_cli_loading_for_auth_manager_commands(
        self,
        mock_import_string: MagicMock,
        mock_conf_get: MagicMock,
        mock_auth_manager_without_check: MagicMock,
        mock_cli_command_providers: MagicMock,
        mock_cli_command_functions: MagicMock,
        cli_command_functions: list[Callable[[], list[ActionCommand | cli_parser.GroupCommand]]],
        cli_command_providers: set[str],
        auth_manager_without_check: set[tuple[str, str]],
        auth_manager_cls_path: str,
        expected_loaded: bool,
        caplog,
    ):
        # Create mock auth manager instance that returns empty command lists
        mock_auth_manager_instance = MagicMock()
        mock_auth_manager_instance.get_cli_commands.return_value = []
        mock_auth_manager_cls = MagicMock(return_value=mock_auth_manager_instance)
        mock_import_string.return_value = mock_auth_manager_cls

        # Mock configuration
        mock_conf_get.return_value = auth_manager_cls_path

        # mock providers manager
        mock_cli_command_functions.return_value = cli_command_functions
        mock_cli_command_providers.return_value = cli_command_providers
        mock_auth_manager_without_check.return_value = auth_manager_without_check

        # act
        with caplog.at_level(logging.WARNING, logger="airflow.cli.cli_parser"):
            reload(cli_parser)

        # assert
        expected_warning = "Please define the 'cli' section in the 'get_provider_info' for custom auth manager to avoid this warning."
        if expected_loaded:
            assert expected_warning in caplog.text
            assert auth_manager_cls_path in caplog.text
            mock_import_string.assert_called_once_with(auth_manager_cls_path)
            mock_auth_manager_cls.assert_called_once()
            mock_auth_manager_instance.get_cli_commands.assert_called_once()
        else:
            if auth_manager_cls_path in [path for path, _ in auth_manager_without_check]:
                # Auth manager is in the without_check but also in cli_providers, so warning should appear
                # but import_string should NOT be called
                assert expected_warning not in caplog.text
                mock_import_string.assert_not_called()
            else:
                # Auth manager is not in the without_check, no warning
                mock_import_string.assert_not_called()

    def test_falsy_default_value(self):
        arg = cli_config.Arg(("--test",), default=0, type=int)
        parser = argparse.ArgumentParser()
        arg.add_to_parser(parser)

        args = parser.parse_args(["--test", "10"])
        assert args.test == 10

        args = parser.parse_args([])
        assert args.test == 0

    @pytest.mark.parametrize(
        ("argv", "expected"),
        [
            # None, not a bool: the parser must not bake ``[scheduler] only_idle`` in at import time.
            ([], None),
            (["--only-idle"], True),
            (["--no-only-idle"], False),
        ],
    )
    def test_only_idle_flag_is_tri_state(self, argv, expected):
        args = cli_parser.get_parser().parse_args(["scheduler", *argv])
        assert args.only_idle is expected

    def test_only_idle_help_survives_rich_markup_rendering(self):
        """The help formatter renders Rich markup, which silently swallows ``[section]`` text."""
        stdout = StringIO()
        with contextlib.redirect_stdout(stdout), pytest.raises(SystemExit):
            cli_parser.get_parser().parse_args(["scheduler", "--help"])

        assert "scheduler.only_idle" in stdout.getvalue()

    def test_commands_and_command_group_sections(self):
        parser = cli_parser.get_parser()

        with contextlib.redirect_stdout(StringIO()) as stdout:
            with pytest.raises(SystemExit):
                parser.parse_args(["--help"])
            stdout_val = stdout.getvalue()
        assert "Commands" in stdout_val
        assert "Groups" in stdout_val

    def test_dag_parser_commands_and_comamnd_group_sections(self):
        parser = cli_parser.get_parser(dag_parser=True)

        with contextlib.redirect_stdout(StringIO()) as stdout:
            with pytest.raises(SystemExit):
                parser.parse_args(["--help"])
            stdout_val = stdout.getvalue()
        assert "Commands" in stdout_val
        assert "Groups" in stdout_val

    def test_should_display_help(self):
        parser = cli_parser.get_parser()

        all_command_as_args = [
            command_as_args
            for top_command in cli_parser.airflow_commands
            for command_as_args in (
                [[top_command.name]]
                if isinstance(top_command, cli_parser.ActionCommand)
                else [[top_command.name, nested_command.name] for nested_command in top_command.subcommands]
            )
        ]
        for cmd_args in all_command_as_args:
            with pytest.raises(SystemExit):
                parser.parse_args([*cmd_args, "--help"])

    def test_backfill_reprocess_behavior_help_uses_user_facing_names(self):
        parser = cli_parser.get_parser()

        with contextlib.redirect_stdout(StringIO()) as stdout, pytest.raises(SystemExit):
            parser.parse_args(["backfill", "create", "--help"])

        normalized_help = " ".join(stdout.getvalue().split())
        assert "--reprocess-behavior {none,failed,completed}" in normalized_help
        assert (
            "'none' (Missing Runs), 'failed' (Missing and Errored Runs), or 'completed' (All Runs)"
            in normalized_help
        )

    def test_dag_cli_should_display_help(self):
        parser = cli_parser.get_parser(dag_parser=True)

        all_command_as_args = [
            command_as_args
            for top_command in cli_config.dag_cli_commands
            for command_as_args in (
                [[top_command.name]]
                if isinstance(top_command, cli_parser.ActionCommand)
                else [[top_command.name, nested_command.name] for nested_command in top_command.subcommands]
            )
        ]
        for cmd_args in all_command_as_args:
            with pytest.raises(SystemExit):
                parser.parse_args([*cmd_args, "--help"])

    @pytest.mark.parametrize(
        ("selected_names", "source_commands"),
        [
            pytest.param(cli_config.DAG_CLI_DAGS_SUBCOMMANDS, cli_config.DAGS_COMMANDS, id="dags"),
            pytest.param(cli_config.DAG_CLI_TASKS_SUBCOMMANDS, cli_config.TASKS_COMMANDS, id="tasks"),
        ],
    )
    def test_dag_cli_subcommands_all_exist(self, selected_names, source_commands):
        """A name that no longer exists is silently dropped, so guard against stale entries."""
        assert set(selected_names) <= {command.name for command in source_commands}

    def test_dag_cli_parser_keeps_args_when_rebuilt(self):
        """``_remove_dag_id_opt`` must not hand argparse a one-shot generator."""
        cli_parser.get_parser.cache_clear()
        first = vars(cli_parser.get_parser(dag_parser=True).parse_args(["dags", "pause"]))
        cli_parser.get_parser.cache_clear()
        second = vars(cli_parser.get_parser(dag_parser=True).parse_args(["dags", "pause"]))
        assert "treat_dag_id_as_regex" in first
        assert first.keys() == second.keys()

    def test_positive_int(self):
        assert cli_config.positive_int(allow_zero=True)("1") == 1
        assert cli_config.positive_int(allow_zero=True)("0") == 0

        with pytest.raises(argparse.ArgumentTypeError):
            cli_config.positive_int(allow_zero=False)("0")
        with pytest.raises(argparse.ArgumentTypeError):
            cli_config.positive_int(allow_zero=True)("-1")

    @pytest.mark.parametrize(
        ("value", "match"),
        [
            pytest.param("not json", "Failed to parse JSON", id="invalid-json"),
            pytest.param('{"task_id": "x", "value": 1}', "must be a JSON list", id="not-a-list"),
            pytest.param("[1]", "must be a JSON object", id="entry-not-an-object"),
            pytest.param('[{"task_id": "x", "value": 1, "extra": 2}]', "unknown field", id="unknown-field"),
            pytest.param('[{"value": 1}]', "non-empty string 'task_id'", id="missing-task-id"),
            pytest.param(
                '[{"task_id": "x", "key": "", "value": 1}]',
                "non-empty string 'key'",
                id="empty-key",
            ),
            pytest.param('[{"task_id": "x"}]', "needs a 'value'", id="missing-value"),
            pytest.param(
                '[{"task_id": "x", "value": 1}, {"task_id": "x", "value": 2}]',
                "unique \\(task_id, key\\) pairs",
                id="duplicate-task-and-key",
            ),
        ],
    )
    def test_parse_xcoms_rejects_invalid(self, value, match):
        with pytest.raises(argparse.ArgumentTypeError, match=match):
            cli_config._parse_xcoms(value)

    def test_parse_xcoms_defaults_key(self):
        assert cli_config._parse_xcoms('[{"task_id": "x", "value": {"a": 1}}]') == [
            {"task_id": "x", "value": {"a": 1}}
        ]

    def test_writable_text_file_dash_returns_stdout(self):
        assert cli_config.writable_text_file("-") is sys.stdout

    def test_writable_text_file_opens_path_as_utf8(self, tmp_path):
        path = tmp_path / "out.json"
        with cli_config.writable_text_file(str(path)) as file:
            assert file.encoding == "UTF-8"
            file.write("héllo")
        assert path.read_text(encoding="utf-8") == "héllo"

    @pytest.mark.parametrize("name", ["missing/out.json", ""], ids=["missing-parent", "directory"])
    def test_writable_text_file_rejects_unopenable_path(self, tmp_path, name):
        with pytest.raises(argparse.ArgumentTypeError, match="can't open"):
            cli_config.writable_text_file(str(tmp_path / name))

    @pytest.mark.parametrize(
        "arg",
        [
            pytest.param(cli_config.ARG_VAR_EXPORT, id="variables-export"),
            pytest.param(cli_config.ARG_CONN_EXPORT, id="connections-export"),
        ],
    )
    def test_export_file_args_avoid_deprecated_file_type(self, arg):
        # argparse.FileType warns when constructed on Python 3.14+, so every CLI command printed it.
        assert arg.kwargs["type"] is cli_config.writable_text_file

    def test_variables_import_help_message_consistency(self):
        """
        Test that ARG_VAR_IMPORT help message accurately reflects supported file formats.

        This test ensures that when new file formats are added to FILE_PARSERS,
        developers remember to update the CLI help message accordingly.
        """
        from airflow.cli.cli_config import ARG_VAR_IMPORT
        from airflow.secrets.local_filesystem import FILE_PARSERS

        # Get actually supported formats
        supported_formats = set(FILE_PARSERS.keys())

        # Check each supported format is mentioned in help as .ext
        help_text = ARG_VAR_IMPORT.kwargs["help"].lower()
        missing_in_help = {fmt for fmt in supported_formats if f".{fmt}" not in help_text}

        assert not missing_in_help, (
            f"CLI help message for 'airflow variables import' is missing supported formats.\n"
            f"Supported formats: {sorted(supported_formats)}\n"
            f"Missing from help: {sorted(missing_in_help)}\n"
            f"Help message: '{ARG_VAR_IMPORT.kwargs['help']}'\n"
            f"Please update ARG_VAR_IMPORT help message in cli_config.py to include: {', '.join([f'.{fmt}' for fmt in sorted(missing_in_help)])}"
        )

    @pytest.mark.parametrize(
        "arg",
        [
            pytest.param(cli_config.ARG_DAG_LIST_COLUMNS, id="dags-list"),
            pytest.param(cli_config.ARG_ASSET_LIST_COLUMNS, id="assets-list"),
        ],
    )
    def test_list_columns_help_matches_default(self, arg):
        default_columns = list(arg.kwargs["default"])

        assert f"(default: {default_columns})" in arg.kwargs["help"]

    @pytest.mark.parametrize(
        ("executor", "expected_args"),
        [
            ("CeleryExecutor", ["celery"]),
            ("KubernetesExecutor", ["kubernetes"]),
            ("LocalExecutor", []),
            # custom executors are mapped to the regular ones in `conftest.py`
            ("custom_executor.CustomLocalExecutor", []),
            ("custom_executor.CustomCeleryExecutor", ["celery"]),
            ("custom_executor.CustomKubernetesExecutor", ["kubernetes"]),
        ],
    )
    def test_cli_parser_executors(self, executor, expected_args):
        """Test that CLI commands for the configured executor are present"""
        for expected_arg in expected_args:
            with (
                conf_vars({("core", "executor"): executor}),
                contextlib.redirect_stderr(StringIO()) as stderr,
            ):
                reload(executor_loader)
                reload(cli_parser)
                parser = cli_parser.get_parser()
                with pytest.raises(SystemExit) as e:  # running the help command exits, so we prevent that
                    parser.parse_args([expected_arg, "--help"])
                assert e.value.code == 0, stderr.getvalue()  # return code 0 == no problem
                stderr_val = stderr.getvalue()
                assert "airflow command error" not in stderr_val

    def test_non_existing_directory_raises_when_metavar_is_dir_for_db_export_cleaned(self):
        """Test that the error message is correct when the directory does not exist."""
        with contextlib.redirect_stderr(StringIO()) as stderr:
            parser = cli_parser.get_parser()
            with pytest.raises(SystemExit):
                parser.parse_args(["db", "export-archived", "--output-path", "/non/existing/directory"])
            error_msg = stderr.getvalue()

        assert error_msg == (
            "\nairflow db export-archived command error: The directory "
            "'/non/existing/directory' does not exist!, see help above.\n"
        )

    @pytest.mark.parametrize("export_format", ["json", "yaml", "unknown"])
    @patch("airflow.cli.cli_config.os.path.isdir", return_value=True)
    def test_invalid_choice_raises_for_export_format_in_db_export_archived_command(
        self, mock_isdir, export_format
    ):
        """Test that invalid choice raises for export-format in db export-cleaned command."""
        with contextlib.redirect_stderr(StringIO()) as stderr:
            parser = cli_parser.get_parser()
            with pytest.raises(SystemExit):
                parser.parse_args(
                    ["db", "export-archived", "--export-format", export_format, "--output-path", "mydir"]
                )
            error_msg = stderr.getvalue()
        assert (
            "airflow db export-archived command error: argument --export-format: invalid choice" in error_msg
        )

    @pytest.mark.parametrize(
        "argv",
        [
            pytest.param(["pools", "set", "foo", "1", "test", "--output", "json"], id="set"),
            pytest.param(["pools", "delete", "foo", "--output", "json"], id="delete"),
        ],
    )
    def test_pools_set_and_delete_reject_output_flag(self, argv):
        with contextlib.redirect_stderr(StringIO()) as stderr:
            parser = cli_parser.get_parser()
            with pytest.raises(SystemExit) as e:
                parser.parse_args(argv)
        assert e.value.code == 2
        assert "unrecognized arguments: --output json" in stderr.getvalue()

    @pytest.mark.parametrize("bad_value", ["abc", "-1"])
    def test_dags_list_jobs_rejects_invalid_limit(self, bad_value):
        with contextlib.redirect_stderr(StringIO()) as stderr:
            parser = cli_parser.get_parser()
            with pytest.raises(SystemExit) as e:
                parser.parse_args(["dags", "list-jobs", "--limit", bad_value])
        assert e.value.code == 2
        assert f"argument --limit: invalid positive int value: '{bad_value}'" in stderr.getvalue()

    @pytest.mark.parametrize(
        "action_cmd",
        [
            ActionCommand(name="name", help="help", func=lazy_load_command(""), args=(), hide=True),
            ActionCommand(name="name", help="help", func=lazy_load_command(""), args=(), hide=False),
        ],
    )
    @patch("argparse._SubParsersAction")
    def test_add_command_with_hide(self, mock_subparser_actions, action_cmd):
        cli_parser._add_command(mock_subparser_actions, action_cmd)
        if action_cmd.hide:
            mock_subparser_actions.add_parser.assert_called_once_with(
                action_cmd.name, epilog=action_cmd.epilog
            )
        else:
            mock_subparser_actions.add_parser.assert_called_once_with(
                action_cmd.name, help=action_cmd.help, description=action_cmd.help, epilog=action_cmd.epilog
            )


# We need to run it from sources with PYTHONPATH, not command line tool,
# because we need to make sure that we have providers configured from source provider.yaml files

CONFIG_FILE = Path(AIRFLOW_HOME) / "airflow.cfg"


class TestCliSubprocess:
    """
    We need to run it from sources using "__main__" and setting the PYTHONPATH, not command line tool,
    because we need to make sure that we have providers loaded from source provider.yaml files rather
    than from provider distributions which might not be installed in the test environment.
    """

    def test_cli_run_time(self):
        setup_code = "import subprocess"
        command = [sys.executable, "-m", "airflow", "--help"]
        env = {"PYTHONPATH": os.pathsep.join(sys.path)}
        timing_code = f"subprocess.run({command},env={env})"

        # Warm-up run
        subprocess.run(command, env=env, capture_output=True, check=False)
        # Take the min across several samples to measure best-case startup and tolerate transient CI
        # slowness; keep the count bounded so the test does not take a very long time. The threshold is
        # deliberately loose -- this guards against gross startup regressions, not small fluctuations,
        # and a tight bound flakes on loaded/cold runners (e.g. the Pendulum2 special-test job).
        num_samples = 5
        threshold = 8
        raw_times = timeit.repeat(stmt=timing_code, setup=setup_code, number=1, repeat=num_samples)
        timing_result = min(raw_times)
        assert timing_result < threshold

    def test_airflow_config_contains_providers(self):
        """
        Test that airflow config has providers included by default.

        This test is run as a separate subprocess, to make sure we do not have providers manager
        initialized in the main process from other tests.
        """
        CONFIG_FILE.unlink(missing_ok=True)
        result = subprocess.run(
            [sys.executable, "-m", "airflow", "config", "list"],
            env={"PYTHONPATH": os.pathsep.join(sys.path)},
            check=False,
            text=True,
        )
        assert result.returncode == 0
        assert CONFIG_FILE.exists()
        assert "celery_config_options" in CONFIG_FILE.read_text()

    def test_airflow_config_output_contains_providers_by_default(self):
        """Test that airflow config has providers excluded in config list when asked for it."""
        CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
        CONFIG_FILE.touch(exist_ok=True)

        result = subprocess.run(
            [sys.executable, "-m", "airflow", "config", "list"],
            env={"PYTHONPATH": os.pathsep.join(sys.path)},
            check=False,
            text=True,
            capture_output=True,
        )
        assert result.returncode == 0
        assert "celery_config_options" in result.stdout

    def test_airflow_config_output_does_not_contain_providers_when_excluded(self):
        """Test that airflow config has providers excluded in config list when asked for it."""
        CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
        CONFIG_FILE.unlink(missing_ok=True)
        CONFIG_FILE.touch(exist_ok=True)
        result = subprocess.run(
            [sys.executable, "-m", "airflow", "config", "list", "--exclude-providers"],
            env={"PYTHONPATH": os.pathsep.join(sys.path)},
            check=False,
            text=True,
            capture_output=True,
        )
        assert result.returncode == 0
        assert "celery_config_options" not in result.stdout

#!/usr/bin/env python
#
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
"""Explicit configuration and definition of Airflow CLI commands."""

from __future__ import annotations

import argparse
import ast
import datetime
import inspect
import json
import math
import os
import sys
import typing
from argparse import Namespace
from collections.abc import Callable, Iterable
from enum import Enum
from functools import cached_property, partial
from pathlib import Path
from typing import Any, NamedTuple

import httpx
import rich
from pydantic import BaseModel, ValidationError
from rich.markup import escape

import airflowctl.api.datamodels.generated as generated_datamodels
from airflowctl.api.client import NEW_API_CLIENT, Client, ClientKind, _request_method, provide_api_client
from airflowctl.api.operations import BaseOperations, ServerResponseError
from airflowctl.ctl.console_formatting import AirflowConsole, is_data_sequence
from airflowctl.ctl.utils.validation import split_validation_errors
from airflowctl.ctl.utils.yaml import safe_load
from airflowctl.exceptions import AirflowCtlException
from airflowctl.utils.module_loading import import_string

BUILD_DOCS = "BUILDING_AIRFLOW_DOCS" in os.environ


def lazy_load_command(import_path: str) -> Callable:
    """Create a lazy loader for command."""
    _, _, name = import_path.rpartition(".")

    def command(*args, **kwargs):
        func = import_string(import_path)
        return func(*args, **kwargs)

    command.__name__ = name

    return command


_WRITE_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


def _warn_if_write_may_have_applied(error: httpx.HTTPError) -> None:
    """Warn that a failed write is not retried because the server may already have applied it."""
    if isinstance(error, httpx.HTTPStatusError) and error.response.status_code < 500:
        return
    if isinstance(error, (httpx.ConnectTimeout, httpx.PoolTimeout)):
        return
    method = _request_method(error)
    if method in _WRITE_METHODS:
        rich.print(
            f"[yellow]The {method} request failed, but it may already have been applied on the server. "
            "Check the server state before retrying.[/yellow]",
            file=sys.stderr,
        )


def safe_call_command(function: Callable, args: Iterable[Arg]) -> None:
    if os.getenv("AIRFLOW_CLI_DEBUG_MODE") == "true":
        rich.print(
            "[yellow]Debug mode is enabled. Please be aware that your credentials are not secure.\n"
            "Please unset AIRFLOW_CLI_DEBUG_MODE or set it to false.[/yellow]",
            file=sys.stderr,
        )

    try:
        function(args)
    except AirflowCtlException as e:
        # The base class, so a new AirflowCtl error never regresses to a raw traceback.
        rich.print(f"command failed due to {escape(str(e))}", file=sys.stderr)
        sys.exit(1)
    except (httpx.RemoteProtocolError, httpx.ReadError, httpx.WriteError) as e:
        rich.print(f"[red]Remote protocol error: {escape(str(e))}[/red]", file=sys.stderr)
        if "Server disconnected without sending a response." in str(e):
            rich.print(
                f"[red]Server response error: {escape(str(e))}. "
                "Please check if the server is running and the API URL is correct.[/red]",
                file=sys.stderr,
            )
        _warn_if_write_may_have_applied(e)
        sys.exit(1)
    except httpx.TimeoutException as e:
        rich.print(f"[red]Request timeout error: {escape(str(e))}[/red]", file=sys.stderr)
        if "timed out" in str(e):
            rich.print(
                "[red]Please check if the server is running and the API ready to accept calls.[/red]",
                file=sys.stderr,
            )
        _warn_if_write_may_have_applied(e)
        sys.exit(1)
    except ServerResponseError as e:
        rich.print(f"Server response error: {escape(str(e))}", file=sys.stderr)
        if "Client error message:" in str(e):
            rich.print(
                "[red]Client error, [/red] "
                "Please check the command and its parameters. "
                "If you need help, run the command with --help.",
                file=sys.stderr,
            )
        _warn_if_write_may_have_applied(e)
        sys.exit(1)
    # Must stay below ``ServerResponseError``, which subclasses it. Responses the client could not
    # turn into a ``ServerResponseError`` -- a 3xx, or a 4xx/5xx whose body is not JSON -- reach us
    # as the bare httpx error.
    except httpx.HTTPStatusError as e:
        rich.print(f"[red]Server response error: {escape(str(e))}[/red]", file=sys.stderr)
        if e.response.is_redirect:
            rich.print(
                "[red]The server answered with a redirect, which airflowctl does not follow. "
                "Please check that the API URL you logged in with points at the Airflow API server.[/red]",
                file=sys.stderr,
            )
        _warn_if_write_may_have_applied(e)
        sys.exit(1)
    except ValidationError as e:
        errors = e.errors()
        first: dict[str, Any] = dict(errors[0]) if errors else {}
        title = escape(e.title)
        location = escape(".".join(str(part) for part in first.get("loc", ())) or "<root>")
        detail = f"{title} (invalid '{location}': {escape(first.get('msg', ''))})"
        if first.get("type") == "json_invalid":
            message = (
                f"Server returned a non-JSON response for {title}; "
                "check that the API URL points at the Airflow API server."
            )
        elif e.title.endswith("Body"):
            message = f"Input did not match the airflowctl model {detail}."
        else:
            message = (
                f"Response did not match the airflowctl model {detail}. "
                "If the server is newer than this client, try upgrading airflowctl."
            )
        rich.print(f"[red]{message}[/red]", file=sys.stderr)
        sys.exit(1)


class DefaultHelpParser(argparse.ArgumentParser):
    """CustomParser to display help message."""

    def error(self, message):
        """Override error and use print_help instead of print_usage."""
        self.print_help()
        self.exit(2, f"\n{self.prog} command error: {message}, see help above.\n")


# Used in Arg to enable `None` as a distinct value from "not passed"
_UNSET = object()


class Arg:
    """Class to keep information about command line argument."""

    def __init__(
        self,
        flags=_UNSET,
        help=_UNSET,
        action=_UNSET,
        default=_UNSET,
        nargs=_UNSET,
        type=_UNSET,
        choices=_UNSET,
        required=_UNSET,
        metavar=_UNSET,
        dest=_UNSET,
    ):
        self.flags = flags
        self.kwargs = {}
        for k, v in locals().items():
            if k not in ("self", "flags") and v is not _UNSET:
                self.kwargs[k] = v

    def add_to_parser(self, parser: argparse.ArgumentParser):
        """Add this argument to an ArgumentParser."""
        if "metavar" in self.kwargs and "type" not in self.kwargs:
            if self.kwargs["metavar"] == "DIRPATH":

                def type(x):
                    return self._is_valid_directory(parser, x)

                self.kwargs["type"] = type
        kwargs = self.kwargs.copy()
        if kwargs.get("action") is argparse.BooleanOptionalAction:
            kwargs.pop("type", None)
        parser.add_argument(*self.flags, **kwargs)

    def _is_valid_directory(self, parser, arg):
        if not os.path.isdir(arg):
            parser.error(f"The directory '{arg}' does not exist!")
        return arg


class _StoreIfPresent(argparse.Action):
    """Keep a value supplied via the flag when argparse fills an omitted positional with None."""

    def __call__(self, parser, namespace, values, option_string=None) -> None:
        if values is not None:
            setattr(namespace, self.dest, values)


class _RequiredBodyArg(Arg):
    """Accept a required request field in model order or by its existing option name."""

    def add_to_parser(self, parser: argparse.ArgumentParser) -> None:
        field = self.flags[0]
        group = parser.add_mutually_exclusive_group(required=True)
        group.add_argument(field, nargs="?", action=_StoreIfPresent, **self.kwargs)
        group.add_argument(f"--{CommandFactory._sanitize_arg_parameter_key(field)}", **self.kwargs)


def positive_int(*, allow_zero):
    """Define a positive int type for an argument."""

    def _check(value):
        try:
            value = int(value)
            if allow_zero and value == 0:
                return value
            if value > 0:
                return value
        except ValueError:
            pass
        raise argparse.ArgumentTypeError(f"invalid positive int value: '{value}'")

    return _check


def positive_finite_float(value):
    """Parse a float argument that must be positive and finite."""
    try:
        parsed = float(value)
    except ValueError:
        parsed = None
    if parsed is None or not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError(f"invalid positive number: '{value}'")
    return parsed


def string_list_type(val):
    """Parse comma-separated list and returns list of string (strips whitespace)."""
    return [x.strip() for x in val.split(",")]


def json_dict_type(val: str | dict[str, Any]) -> dict[str, Any]:
    """Parse JSON object argument."""
    if isinstance(val, dict):
        return val
    try:
        parsed = json.loads(val)
    except json.JSONDecodeError as e:
        raise argparse.ArgumentTypeError(f"invalid JSON object: {val!r}") from e
    if not isinstance(parsed, dict):
        raise argparse.ArgumentTypeError(f"expected JSON object: {val!r}")
    return parsed


def is_iso_datetime_type(val: str | datetime.datetime) -> datetime.datetime:
    """Parse an ISO-8601 datetime argument."""
    if isinstance(val, datetime.datetime):
        return val
    try:
        return datetime.datetime.fromisoformat(val)
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"invalid datetime value: {val!r}") from e


def is_iso_date_type(val: str | datetime.date) -> datetime.date:
    """
    Parse an ISO-8601 date string into a datetime.date.

    Used as the argparse ``type=`` callable for datetime.date-typed CLI
    parameters, mirroring is_iso_datetime_type() above.
    """
    if isinstance(val, datetime.date):
        return val
    try:
        return datetime.date.fromisoformat(val)
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"Invalid ISO-8601 date: {val!r}") from e


def _load_help_texts_yaml() -> dict[str, dict[str, str]]:
    """Load the help texts yaml for the auto-generated commands."""
    help_texts_path = Path(__file__).parent / "help_texts.yaml"
    with open(help_texts_path) as yaml_file:
        help_texts = safe_load(yaml_file)
    return help_texts


# Common Positional Arguments
ARG_FILE = Arg(
    flags=("file",),
    metavar="FILEPATH",
    help="File path to read from for import commands.",
)
ARG_OUTPUT = Arg(
    (
        "--output",
        "-o",
    ),
    help="Output format. Allowed values: json, yaml, plain, table (default: json)",
    metavar="(table, json, yaml, plain)",
    choices=("table", "json", "yaml", "plain"),
    default="json",
    type=str,
)


# Authentication arguments
ARG_AUTH_URL = Arg(
    flags=("--api-url",),
    type=str,
    default=None,
    dest="api_url",
    help="The URL of the Airflow API server",
)
ARG_AUTH_TOKEN = Arg(
    flags=("--api-token",),
    type=str,
    dest="api_token",
    help="The token to use for authentication",
)
ARG_AUTH_ENVIRONMENT = Arg(
    flags=("-e", "--env"),
    type=str,
    default="production",
    help="The environment to run the command in",
)
ARG_AUTH_USERNAME = Arg(
    flags=("--username",),
    type=str,
    dest="username",
    help="The username to use for authentication",
)
ARG_AUTH_SKIP_KEYRING = Arg(
    flags=("--skip-keyring",),
    dest="skip_keyring",
    default=False,
    action="store_true",
    help="Skip storing credentials in keyring",
)
ARG_AUTH_PASSWORD = Arg(
    flags=("--password",),
    type=str,
    dest="password",
    help="The password to use for authentication",
)
ARG_AUTH_SSO = Arg(
    flags=("--sso",),
    dest="sso",
    default=False,
    action="store_true",
    help="Log in through the browser with the identity provider of the API server, if it offers it",
)
ARG_AUTH_NO_BROWSER = Arg(
    flags=("--no-browser",),
    dest="no_browser",
    default=False,
    action="store_true",
    help=(
        "With --sso, print the login URL instead of opening a browser. "
        "The browser must run on this machine, because the login redirects to 127.0.0.1; "
        "use --device-code otherwise"
    ),
)
ARG_AUTH_DEVICE_CODE = Arg(
    flags=("--device-code",),
    dest="device_code",
    default=False,
    action="store_true",
    help=(
        "Log in with the identity provider of the API server by entering a code on any device, "
        "for example over SSH or in a container, where the browser login of --sso cannot reach this machine. "
        "Takes precedence over --sso when both are passed"
    ),
)
ARG_AUTH_TIMEOUT = Arg(
    flags=("--timeout",),
    type=positive_finite_float,
    default=None,
    dest="timeout",
    help=(
        "With --sso or --device-code, seconds to wait for the login to complete (default: 300). "
        "With --device-code, the wait also ends when the code expires"
    ),
)

# Dag Commands Args
ARG_DAG_ID = Arg(
    flags=("dag_id",),
    type=str,
    help="The Dag ID",
)
ARG_DAG_RUN_ID = Arg(
    flags=("--run-id",),
    type=str,
    help="The Dag run ID to clear",
)
ARG_DAG_PARTITION_KEY = Arg(
    flags=("--partition-key",),
    type=str,
    help="The Dag run partition key to clear",
)
ARG_DAG_PARTITION_DATE_START = Arg(
    flags=("--partition-date-start",),
    type=str,
    help=(
        "Inclusive lower bound of the partition_date window, interpreted as a local calendar "
        "day in the Dag's timetable timezone. Any time-of-day component is ignored."
    ),
)
ARG_DAG_PARTITION_DATE_END = Arg(
    flags=("--partition-date-end",),
    type=str,
    help=(
        "Inclusive upper bound of the partition_date window, interpreted as a local calendar "
        "day in the Dag's timetable timezone. Any time-of-day component is ignored."
    ),
)
ARG_DAG_CLEAR_ONLY_FAILED = Arg(
    flags=("-f", "--only-failed"),
    default=False,
    action="store_true",
    help="Only clear failed task instances",
)
ARG_DAG_CLEAR_ONLY_RUNNING = Arg(
    flags=("-r", "--only-running"),
    default=False,
    action="store_true",
    help="Only clear running task instances",
)
ARG_DAG_CLEAR_KEEP_TASK_STATE = Arg(
    flags=("--keep-task-state",),
    default=False,
    action="store_true",
    help="Keep the task state store entries of cleared tasks so they resume from them",
)
ARG_DAG_CLEAR_YES = Arg(
    flags=("-y", "--yes"),
    default=False,
    action="store_true",
    help="Do not prompt to confirm clearing task instances",
)

# Task Commands Args
ARG_TASK_ID = Arg(
    flags=("task_id",),
    type=str,
    help="The task ID",
)
ARG_RUN_ID = Arg(
    flags=("run_id",),
    type=str,
    nargs="?",
    help="The run ID of the Dag run (pass this or --logical-date, not both)",
)
ARG_LOGICAL_DATE = Arg(
    flags=("--logical-date",),
    type=str,
    help="The logical date of the Dag run with a timezone offset (pass this or run_id, not both)",
)
ARG_MAP_INDEX = Arg(
    flags=("--map-index",),
    type=int,
    default=-1,
    help="Mapped task index",
)

# Task logs command args. Required primitive parameters stay positional per the
# airflowctl parameter style consensus (#66768).
ARG_TASKS_LOGS_DAG_RUN_ID = Arg(
    flags=("dag_run_id",),
    type=str,
    help="The run ID of the Dag run",
)
ARG_TRY_NUMBER = Arg(
    flags=("--try-number",),
    type=int,
    required=True,
    help="The try number of the task instance logs to fetch",
)

ARG_ACTION_ON_EXISTING_KEY = Arg(
    flags=("-a", "--action-on-existing-key"),
    type=str,
    default="overwrite",
    help="Action to take if the entity already exists.",
    choices=("overwrite", "fail", "skip"),
)

# Jobs command args
ARG_JOB_TYPE_FILTER = Arg(
    flags=("--job-type",),
    choices=("SchedulerJob", "TriggererJob", "DagProcessorJob"),
    help="The type of job(s) that will be checked.",
)
ARG_JOB_HOSTNAME_FILTER = Arg(
    flags=("--hostname",),
    type=str,
    default=None,
    help="The hostname of job(s) that will be checked.",
)
ARG_JOB_LOCAL_FILTER = Arg(
    flags=("--local",),
    action="store_true",
    help="If passed, this command will only show jobs from the local host.",
)
ARG_JOB_LIMIT = Arg(
    flags=("--limit",),
    type=positive_int(allow_zero=True),
    default=1,
    help="The number of recent jobs that will be checked. To disable limit, set 0.",
)
ARG_JOB_ALLOW_MULTIPLE = Arg(
    flags=("--allow-multiple",),
    action="store_true",
    help="If passed, this command will be successful even if multiple matching alive jobs are found.",
)

# Config arguments
ARG_CONFIG_SECTION = Arg(
    flags=("--section",),
    type=string_list_type,
    dest="section",
    help="The section name(s) of the configuration, comma separated",
)
ARG_CONFIG_OPTION = Arg(
    flags=("--option",),
    type=string_list_type,
    dest="option",
    help="The option name(s) of the configuration, comma separated",
)
ARG_CONFIG_IGNORE_SECTION = Arg(
    flags=("--ignore-section",),
    type=string_list_type,
    dest="ignore_section",
    help="The configuration section name(s) being ignored, comma separated",
)
ARG_CONFIG_IGNORE_OPTION = Arg(
    flags=("--ignore-option",),
    type=string_list_type,
    dest="ignore_option",
    help="The configuration option name(s) being ignored, comma separated",
)
ARG_CONFIG_VERBOSE = Arg(
    flags=(
        "-v",
        "--verbose",
    ),
    help="Enables detailed output, including the list of ignored sections and options",
    default=False,
    action="store_true",
)

# Provider arguments
ARG_PROVIDER_NAME = Arg(
    flags=("provider_name",),
    type=str,
    help="The package name of the provider",
)
ARG_PROVIDER_FULL = Arg(
    flags=("-f", "--full"),
    help="Show the complete provider metadata",
    default=False,
    action="store_true",
)

# Version Command Args
ARG_REMOTE = Arg(
    flags=("--remote",),
    help="Fetch the Airflow version in remote server, otherwise only shows the local airflowctl version",
    default=False,
    action="store_true",
)


class ActionCommand(NamedTuple):
    """Single CLI command."""

    name: str
    help: str
    func: Callable
    args: Iterable[Arg]
    description: str | None = None
    epilog: str | None = None
    hide: bool = False


class GroupCommand(NamedTuple):
    """ClI command with subcommands."""

    name: str
    help: str
    subcommands: Iterable
    description: str | None = None
    epilog: str | None = None


CLICommand = ActionCommand | GroupCommand


class CommandFactory:
    """Factory class that creates 1-1 mapping with airflowctl/api/operations."""

    datamodels_extended_map: dict[str, list[str]]
    operations: list[dict]
    args_map: dict[tuple, list[Arg]]
    func_map: dict[tuple, Callable]
    commands_map: dict[str, list[CLICommand]]
    group_commands_list: list[CLICommand]
    auth_environment_command_list: list[str]
    exclude_operation_names: list[str]
    exclude_method_names: list[str]
    help_texts: dict[str, dict[str, str]]

    def __init__(self, file_path: str | Path | None = None):
        self.datamodels_extended_map = {}
        self.func_map = {}
        self.operations = []
        self.args_map = {}
        self.commands_map = {}
        self.group_commands_list = []
        self.help_texts = _load_help_texts_yaml()
        self.file_path = inspect.getfile(BaseOperations) if file_path is None else file_path
        # Excluded Lists are in Class Level for further usage and avoid searching them
        # Exclude parameters that are not needed for CLI from datamodels
        self.excluded_parameters = ["schema_"]
        self.auth_environment_command_list = [
            "list",
            "get",
            "create",
            "delete",
            "update",
            "trigger",
            "add",
            "edit",
            "set",
            "clear",
        ]
        self.exclude_operation_names = ["LoginOperations", "VersionOperations", "BaseOperations"]
        self.exclude_method_names = [
            "error",
            "__init__",
            "__init_subclass__",
            "_check_flag_and_exit_if_server_response_error",
            # Excluding bulk operation. Out of scope for CLI. Should use implemented commands.
            "bulk",
        ]
        self.excluded_output_keys = [
            "total_entries",
        ]
        # Lookup for building nested subcommands. Each entry is the shared method suffix
        # (hyphenated into the subcommand name).
        # e.g. list_state_store -> "taskinstances state-store list".
        self.subgroups: dict[str, set[str]] = {
            "AssetsOperations": {"state_store"},
            "TaskInstancesOperations": {"state_store"},
        }

    def _inspect_operations(self) -> None:
        """Parse file and return matching Operation Method with details."""

        def _union_members(node: ast.expr) -> list[str]:
            """Get individual type names from a union type annotation."""
            if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
                return _union_members(node.left) + _union_members(node.right)
            return [ast.unparse(node)]

        def get_function_details(node: ast.FunctionDef, parent_node: ast.ClassDef) -> dict:
            """Extract function name, arguments, and return annotation."""
            func_name = node.name
            args = []
            return_annotation: str = ""

            # In ``ast.arguments``, ``defaults`` aligns with the *tail* of
            # ``args``. A parameter is required when its position from the
            # left is *before* the first defaulted position. Equivalent to
            # ``len(args) - len(defaults)``.
            positional_args = [a for a in node.args.args if a.arg != "self"]
            defaults_count = len(node.args.defaults)
            required_count = len(positional_args) - defaults_count
            required_param_names: set[str] = {a.arg for a in positional_args[:required_count]}
            # Parameters whose signature default carries real meaning (e.g. ``limit: int = 100``).
            # ``argparse`` fills an omitted flag with ``None``, so these have to be dropped from
            # the call instead of being forwarded, or the method never sees its own default.
            non_none_default_param_names: set[str] = {
                arg.arg
                for arg, default in zip(positional_args[required_count:], node.args.defaults)
                if not (isinstance(default, ast.Constant) and default.value is None)
            }

            for arg in positional_args:
                arg_name = arg.arg
                arg_type = ast.unparse(arg.annotation) if arg.annotation else "Any"
                args.append({arg_name: arg_type})

            if node.returns:
                return_annotation = [
                    t for t in _union_members(node.returns) if t != ServerResponseError.__name__
                ].pop()

            return {
                "name": func_name,
                "parameters": args,
                "required_param_names": required_param_names,
                "non_none_default_param_names": non_none_default_param_names,
                "return_type": return_annotation,
                "parent": parent_node,
            }

        with open(self.file_path, encoding="utf-8") as file:
            tree = ast.parse(file.read(), filename=self.file_path)

        for node in ast.walk(tree):
            if (
                isinstance(node, ast.ClassDef)
                and "Operations" in node.name
                and node.name not in self.exclude_operation_names
                and node.body
            ):
                for child in node.body:
                    if isinstance(child, ast.FunctionDef) and child.name not in self.exclude_method_names:
                        self.operations.append(get_function_details(node=child, parent_node=node))

    @staticmethod
    def _sanitize_arg_parameter_key(parameter_key: str) -> str:
        return parameter_key.replace("_", "-")

    @staticmethod
    def _sanitize_method_param_key(parameter_key: str) -> str:
        return parameter_key.replace("-", "_")

    @staticmethod
    def _is_primitive_type(type_name: str) -> bool:
        primitive_types = {
            "int",
            "float",
            "bool",
            "str",
            "bytes",
            "list",
            "dict",
            "tuple",
            "set",
            "datetime.date",
            "datetime.datetime",
        }
        # Handle Optional types (e.g., "datetime.datetime | None", "str | None")
        # Strip " | None" suffix to check the base type
        base_type = type_name.replace(" | None", "").strip()
        return base_type in primitive_types

    @staticmethod
    def _python_type_from_string(type_name: str | type) -> type | Callable:
        """
        Return the corresponding Python *type* for a primitive type name string.

        This helper is used when generating ``argparse`` CLI arguments from the
        OpenAPI-derived operation signatures. Without this mapping the CLI would
        incorrectly assume every primitive parameter is a *string*, potentially
        leading to type errors or unexpected behaviour when invoking the REST
        API.
        """
        if "|" in str(type_name):
            type_name = [t.strip() for t in str(type_name).split("|") if t.strip() != "None"].pop()
        mapping: dict[str, type | Callable] = {
            "int": int,
            "float": float,
            "bool": bool,
            "str": str,
            "bytes": bytes,
            "list": string_list_type,
            "dict": json_dict_type,
            "tuple": tuple,
            "set": set,
            "datetime.date": is_iso_date_type,
            "datetime.datetime": is_iso_datetime_type,
            "dict[str, typing.Any]": json_dict_type,
        }
        # Default to ``str`` to preserve previous behaviour for any unrecognised
        # type names while still allowing the CLI to function.
        if isinstance(type_name, type):
            type_name = type_name.__name__
        return mapping.get(str(type_name), str)

    @staticmethod
    def _create_arg(
        arg_flags: tuple,
        arg_type: type | Callable,
        arg_help: str,
        arg_action: argparse.BooleanOptionalAction | None,
        arg_dest: str | None = None,
        arg_default: Any | None = None,
        arg_required: bool = False,
    ) -> Arg:
        return Arg(
            flags=arg_flags,
            type=arg_type,
            dest=arg_dest,
            help=arg_help,
            default=arg_default,
            action=arg_action,
            required=True if arg_required else _UNSET,
        )

    @staticmethod
    def _create_positional_arg(
        parameter_key: str,
        arg_type: type | Callable,
        arg_help: str,
    ) -> Arg:
        """
        Build a positional ``Arg`` for a required primitive parameter.

        ``argparse`` rejects ``default`` and ``dest`` on positional arguments,
        so this helper keeps both unset and uses the raw parameter name (with
        underscores) as the flag so the parsed ``Namespace`` attribute lines up
        with the operation method's signature.
        """
        return Arg(
            flags=(parameter_key,),
            type=arg_type,
            help=arg_help,
        )

    @staticmethod
    def _allows_none(annotation: Any) -> bool:
        """Return True if the annotation accepts None, e.g. ``str | None``."""
        return type(None) in typing.get_args(annotation)

    def _find_subgroup_suffix(self, operation_group_name: str, operation_name: str) -> str | None:
        """Find the subgroup suffix an operation belongs to, if one exists."""
        for suffix in self.subgroups.get(operation_group_name, set()):
            if operation_name.endswith(f"_{suffix}"):
                return suffix
        return None

    @staticmethod
    def _get_bool_arg_default(field_default: Any) -> bool | None:
        """
        Get the default for a generated bool flag from its datamodel field default.

        An omitted flag must keep the API semantics: a bare ``tasks clear`` keeps ``dry_run=True``,
        and an optional field such as ``is_paused`` or ``include_deferred`` stays ``None`` so it is
        not sent at all instead of overwriting the stored value with ``False``.
        """
        if field_default is None or isinstance(field_default, bool):
            return field_default
        return False

    def _create_arg_for_non_primitive_type(
        self,
        parameter_type: str,
        parameter_key: str,
    ) -> list[Arg]:
        """Create Arg for non-primitive type Pydantic."""
        parameter_type_map = getattr(generated_datamodels, parameter_type)
        commands: list[Arg] = []
        # Rebuilt per visit: datamodels are shared across operations, so appending would duplicate fields.
        self.datamodels_extended_map[parameter_type] = []
        for field, field_type in parameter_type_map.model_fields.items():
            if field in self.excluded_parameters:
                continue
            self.datamodels_extended_map[parameter_type].append(field)
            if type(field_type.annotation) is type:
                annotation = field_type.annotation
            else:
                try:
                    annotation = field_type.annotation.__args__[0]
                except AttributeError:
                    annotation = field_type.annotation

            required = (
                field_type.is_required()
                and annotation is not bool
                and not self._allows_none(field_type.annotation)
            )
            if required and field_type.annotation in (str, int, float):
                commands.append(
                    _RequiredBodyArg(
                        flags=(field,), type=annotation, help=f"{field} for {parameter_key} operation"
                    )
                )
                continue
            commands.append(
                self._create_arg(
                    arg_flags=(f"--{self._sanitize_arg_parameter_key(field)}",),
                    arg_type=self._python_type_from_string(annotation),
                    arg_action=argparse.BooleanOptionalAction if annotation is bool else None,  # type: ignore
                    arg_help=f"{field} for {parameter_key} operation",
                    arg_default=(
                        self._get_bool_arg_default(field_type.default) if annotation is bool else None
                    ),
                    arg_required=required,
                )
            )
        return commands

    def _create_args_map_from_operation(self):
        """Create Arg from Operation Method checking for parameters and return types."""
        for operation in self.operations:
            args = []
            required_names: set[str] = operation.get("required_param_names") or set()
            for parameter in operation.get("parameters"):
                for parameter_key, parameter_type in parameter.items():
                    if self._is_primitive_type(type_name=parameter_type):
                        base_parameter_type = parameter_type.replace(" | None", "").strip()
                        is_bool = base_parameter_type == "bool"
                        # Required, non-bool primitives are exposed as positional
                        # arguments per the dev-list lazy consensus
                        # (https://lists.apache.org/thread/m1qvcvow3l17ytv40vhslh40wn3rntrm).
                        # Bool stays --flag/--no-flag and ``parameter_type``
                        # ending in ``| None`` is treated as optional.
                        is_required_positional = (
                            parameter_key in required_names and not is_bool and "| None" not in parameter_type
                        )
                        if is_required_positional:
                            args.append(
                                self._create_positional_arg(
                                    parameter_key=parameter_key,
                                    arg_type=self._python_type_from_string(parameter_type),
                                    arg_help=(
                                        f"{parameter_key} for {operation.get('name')} "
                                        f"operation in {operation.get('parent').name}"
                                    ),
                                )
                            )
                        else:
                            args.append(
                                self._create_arg(
                                    arg_flags=("--" + self._sanitize_arg_parameter_key(parameter_key),),
                                    arg_type=self._python_type_from_string(parameter_type),
                                    arg_action=argparse.BooleanOptionalAction if is_bool else None,
                                    arg_help=(
                                        f"{parameter_key} for {operation.get('name')} "
                                        f"operation in {operation.get('parent').name}"
                                    ),
                                    arg_default=None,
                                )
                            )
                    else:
                        args.extend(
                            self._create_arg_for_non_primitive_type(
                                parameter_type=parameter_type, parameter_key=parameter_key
                            )
                        )

            args.append(ARG_OUTPUT)
            if any(operation.get("name").startswith(cmd) for cmd in self.auth_environment_command_list):
                args.append(ARG_AUTH_ENVIRONMENT)

            self.args_map[(operation.get("name"), operation.get("parent").name)] = args

    def _apply_datamodel_defaults(self, datamodel: type, params: dict) -> dict:
        """
        Apply datamodel-specific default values and checks.

        Centralizes special handling for different datamodels to keep
        CLI parameter processing logic clean and maintainable.

        Args:
            datamodel: The Pydantic datamodel class
            params: Dictionary of parameters for the datamodel

        Returns:
            Updated params dictionary with defaults applied
        """
        # Handle TriggerDAGRunPostBody: default logical_date to now
        # This matches the Airflow UI behavior where the form pre-fills with current time
        if (
            datamodel.__name__ == "TriggerDAGRunPostBody"
            and "logical_date" in params
            and params["logical_date"] is None
        ):
            params["logical_date"] = datetime.datetime.now(datetime.UTC)

        # Handle ClearTaskInstancesBody: list options arrive as a single string but the API expects
        # lists (--task-ids items are a task_id or [task_id, map_index]); accept comma-separated
        # values or a JSON list
        if datamodel.__name__ == "ClearTaskInstancesBody":
            for field in ("task_ids", "task_instance_ids", "whole_expansion_ids"):
                raw_value = params.get(field)
                if not isinstance(raw_value, str):
                    continue
                if raw_value.lstrip().startswith("["):
                    try:
                        params[field] = json.loads(raw_value)
                    except json.JSONDecodeError as e:
                        raise SystemExit(
                            f"Invalid JSON list for --{field.replace('_', '-')} {raw_value!r}: {e}"
                        )
                else:
                    params[field] = [item.strip() for item in raw_value.split(",") if item.strip()]

        # The server requires exactly one of these, so fail early instead of showing its raw validation error
        if datamodel.__name__ == "DAGPatchBody":
            provided = [field for field in ("is_paused", "scheduling_state") if params.get(field) is not None]
            if len(provided) != 1:
                raise SystemExit("Provide exactly one of --is-paused / --no-is-paused or --scheduling-state.")

        # The server requires include_deferred on a pool PATCH without an update mask
        if datamodel.__name__ == "PoolPatchBody" and params.get("include_deferred") is None:
            raise SystemExit("Provide --include-deferred or --no-include-deferred.")

        return params

    def _validate_datamodel(self, datamodel: type[BaseModel], params: dict) -> Any:
        """
        Validate CLI input against ``datamodel`` and exit with a readable message when it is invalid.

        Optional CLI flags default to ``None``, so a required datamodel field the user did not pass
        reaches pydantic as ``None``. Report those as missing flags instead of a raw traceback.
        """
        try:
            return datamodel.model_validate(params)
        except ValidationError as e:
            missing, invalid = split_validation_errors(
                datamodel, e, lambda field: f"--{self._sanitize_arg_parameter_key(field)}"
            )
            messages = []
            if missing:
                messages.append(f"the following arguments are required: {', '.join(missing)}")
            messages.extend(invalid)
            raise SystemExit("Invalid arguments: " + "; ".join(messages))

    def _create_func_map_from_operation(self):
        """Create function map from Operation Method checking for parameters and return types."""

        @provide_api_client(kind=ClientKind.CLI)
        def _get_func(args: Namespace, api_operation: dict, api_client: Client = NEW_API_CLIENT, **kwargs):
            import importlib

            imported_operation = importlib.import_module("airflowctl.api.operations")
            operation_class_object = getattr(imported_operation, api_operation["parent"].name)
            operation_class = operation_class_object(client=api_client)
            operation_method_object = getattr(operation_class, api_operation["name"])

            # Walk through all args and create a dictionary such as args.abc -> {"abc": "value"}
            method_params = {}
            datamodel = None
            datamodel_param_name = None
            args_dict = vars(args)
            non_none_default_param_names = api_operation.get("non_none_default_param_names") or set()
            for parameter in api_operation["parameters"]:
                for parameter_key, parameter_type in parameter.items():
                    if self._is_primitive_type(type_name=parameter_type):
                        value = args_dict[parameter_key]
                        if value is None and parameter_key in non_none_default_param_names:
                            continue
                        method_params[self._sanitize_method_param_key(parameter_key)] = value
                    else:
                        datamodel = getattr(generated_datamodels, parameter_type)
                        for expanded_parameter in self.datamodels_extended_map[parameter_type]:
                            if parameter_key not in method_params:
                                method_params[parameter_key] = {}
                                datamodel_param_name = parameter_key
                            if expanded_parameter in self.excluded_parameters:
                                continue
                            if expanded_parameter in args_dict.keys():
                                method_params[parameter_key][
                                    self._sanitize_method_param_key(expanded_parameter)
                                ] = args_dict[expanded_parameter]

            if datamodel:
                if datamodel_param_name:
                    # Apply datamodel-specific defaults (e.g., logical_date for TriggerDAGRunPostBody)
                    method_params[datamodel_param_name] = self._apply_datamodel_defaults(
                        datamodel, method_params[datamodel_param_name]
                    )
                    method_params[datamodel_param_name] = self._validate_datamodel(
                        datamodel, method_params[datamodel_param_name]
                    )
                else:
                    method_params = self._validate_datamodel(datamodel, method_params)
                method_output = operation_method_object(**method_params)
            else:
                method_output = operation_method_object(**method_params)

            def convert_to_dict(obj: Any, api_operation_name: str) -> dict | Any:
                """Recursively convert an object to a dictionary or list of dictionaries."""
                if hasattr(obj, "model_dump"):
                    return obj.model_dump(mode="json")
                # Handle delete operation which returns a string of the deleted entity name
                if isinstance(obj, str):
                    return {"operation": api_operation_name, "entity": obj}
                # Handle operations that return None (e.g., create_defaults)
                if obj is None:
                    return {"operation": api_operation_name, "status": "success"}
                return obj

            def check_operation_and_collect_list_of_dict(dict_obj: dict, top_level: bool = False) -> list:
                """Check if the object is a nested dictionary and collect list of dictionaries."""

                def is_dict_nested(obj: dict) -> bool:
                    """Check if the object is a nested dictionary."""
                    return any(isinstance(i, dict) or isinstance(i, list) for i in obj.values())

                if is_dict_nested(dict_obj):
                    iteration_dict = dict_obj.copy()
                    for key, value in iteration_dict.items():
                        if key in self.excluded_output_keys:
                            del dict_obj[key]
                            continue
                        if isinstance(value, Enum):
                            dict_obj[key] = value.value
                        if isinstance(value, list):
                            dict_obj[key] = value
                        if isinstance(value, dict):
                            dict_obj[key] = check_operation_and_collect_list_of_dict(value)

                # If dict_obj only have single key return value instead of list
                # This can happen since we are excluding some keys from user such as total_entries from list operations
                if len(dict_obj) == 1:
                    key, value = next(iter(dict_obj.items()))
                    # Printed rows must be records, so plain values such as Dag tags get one row each.
                    if top_level and isinstance(value, list) and not is_data_sequence(value):
                        return [{key: item} for item in value]
                    return value
                # If not nested, return the object as a list which the result should be already a dict
                return [dict_obj]

            AirflowConsole().print_as(
                data=check_operation_and_collect_list_of_dict(
                    dict_obj=convert_to_dict(method_output, api_operation["name"]), top_level=True
                ),
                output=args.output,
            )
            if (
                isinstance(method_output, generated_datamodels.ConnectionTestResponse)
                and not method_output.status
            ):
                raise SystemExit(1)

        for operation in self.operations:
            self.func_map[(operation.get("name"), operation.get("parent").name)] = partial(
                _get_func, api_operation=operation
            )

    def _create_group_commands_from_operation(self):
        """Create GroupCommand from Operation Methods."""
        subgroup_commands_map: dict[tuple[str, str], list[ActionCommand]] = {}
        for operation in self.operations:
            operation_name = operation["name"]
            operation_group_name = operation["parent"].name
            help_text = self.help_texts.get(operation_group_name.replace("Operations", "").lower(), {}).get(
                operation_name.replace("_", "-")
            )
            if operation_group_name not in self.commands_map:
                self.commands_map[operation_group_name] = []
            subgroup_suffix = self._find_subgroup_suffix(
                operation_group_name=operation_group_name, operation_name=operation_name
            )
            command_name = (
                operation_name.removesuffix(f"_{subgroup_suffix}") if subgroup_suffix else operation_name
            )
            action_command = ActionCommand(
                name=command_name.replace("_", "-"),
                help=help_text,
                func=self.func_map[(operation_name, operation_group_name)],
                args=self.args_map[(operation_name, operation_group_name)],
            )
            if subgroup_suffix:
                subgroup_commands_map.setdefault((operation_group_name, subgroup_suffix), []).append(
                    action_command
                )
            else:
                self.commands_map[operation_group_name].append(action_command)

        for (operation_group_name, subgroup_suffix), action_commands in subgroup_commands_map.items():
            subgroup_name = subgroup_suffix.replace("_", "-")
            self.commands_map[operation_group_name].append(
                GroupCommand(
                    name=subgroup_name,
                    help=self.help_texts.get(operation_group_name.replace("Operations", "").lower(), {}).get(
                        subgroup_name
                    ),
                    subcommands=action_commands,
                )
            )

        for group_name, action_commands in self.commands_map.items():
            self.group_commands_list.append(
                GroupCommand(
                    name=group_name.replace("Operations", "").lower(),
                    help=f"Perform {group_name.replace('Operations', '')} operations",
                    subcommands=action_commands,
                )
            )

    @cached_property
    def group_commands(self) -> list[CLICommand]:
        """
        List of GroupCommands generated for airflowctl.

        Cached because the builders below append to ``self.operations`` /
        ``self.commands_map`` / ``self.group_commands_list``: recomputing would
        duplicate every group and subcommand instead of replacing them.
        """
        self._inspect_operations()
        self._create_args_map_from_operation()
        self._create_func_map_from_operation()
        self._create_group_commands_from_operation()

        return self.group_commands_list


def add_auth_token_to_all_commands(commands: Iterable[CLICommand]) -> list[CLICommand]:
    """Add ARG_AUTH_TOKEN to all ActionCommands."""
    new_commands: list[CLICommand] = []
    for command in commands:
        if isinstance(command, ActionCommand):
            new_args = list(command.args)
            if ARG_AUTH_TOKEN not in new_args:
                new_args.append(ARG_AUTH_TOKEN)
            new_commands.append(command._replace(args=new_args))
        elif isinstance(command, GroupCommand):
            new_subcommands = add_auth_token_to_all_commands(command.subcommands)
            new_commands.append(command._replace(subcommands=new_subcommands))
        else:
            new_commands.append(command)
    return new_commands


def merge_commands(
    base_commands: list[CLICommand], commands_will_be_merged: list[CLICommand]
) -> list[CLICommand]:
    """
    Merge custom commands into generated commands.

    Custom subcommands replace generated subcommands with the same name.

    Args:
        base_commands: List of base commands to be extended.
        commands_will_be_merged: List of group commands to be merged with base_commands.

    Returns:
        List of merged commands.
    """
    merge_command_map = {}
    new_commands: list[CLICommand] = []
    for command in commands_will_be_merged:
        if isinstance(command, ActionCommand):
            new_commands.append(command)
        if isinstance(command, GroupCommand):
            merge_command_map[command.name] = command
    merged_commands = []
    # Common commands
    for command in base_commands:
        if command.name in merge_command_map.keys():
            merged_command = merge_command_map[command.name]
            if isinstance(command, GroupCommand):
                replacement_names = {subcommand.name for subcommand in merged_command.subcommands}
                current_subcommands = [
                    subcommand
                    for subcommand in command.subcommands
                    if subcommand.name not in replacement_names
                ]
                current_subcommands.extend(list(merged_command.subcommands))
                new_commands.append(
                    GroupCommand(
                        name=command.name,
                        help=command.help,
                        subcommands=current_subcommands,
                        description=merged_command.description,
                        epilog=command.epilog,
                    )
                )
            elif isinstance(command, ActionCommand):
                new_commands.append(merged_command)
            merged_commands.append(command.name)
        else:
            new_commands.append(command)
    # Discrete commands
    new_commands.extend(
        [
            merged_command
            for merged_command in merge_command_map.values()
            if merged_command.name not in merged_commands
        ]
    )
    return new_commands


command_factory = CommandFactory()

AUTH_COMMANDS = (
    ActionCommand(
        name="login",
        help="Log in to the Airflow API server with an API token or a username and password",
        description=(
            "Log in to the Airflow API server and store the credentials for the selected environment. "
            "Pass --api-token (or set AIRFLOW_CLI_TOKEN), or --username and --password; "
            "missing credentials are prompted for when running in a terminal. "
            "Pass --sso to log in through the browser when the API server offers it, "
            "or --device-code to log in with a code on another device instead."
        ),
        func=lazy_load_command("airflowctl.ctl.commands.auth_command.login"),
        args=(
            ARG_AUTH_URL,
            ARG_AUTH_ENVIRONMENT,
            ARG_AUTH_USERNAME,
            ARG_AUTH_PASSWORD,
            ARG_AUTH_SKIP_KEYRING,
            ARG_AUTH_SSO,
            ARG_AUTH_NO_BROWSER,
            ARG_AUTH_DEVICE_CODE,
            ARG_AUTH_TIMEOUT,
        ),
    ),
    ActionCommand(
        name="list-envs",
        help="List all CLI environments that the user has logged into",
        description="List all CLI environments with their authentication status",
        func=lazy_load_command("airflowctl.ctl.commands.auth_command.list_envs"),
        args=(ARG_OUTPUT,),
    ),
    ActionCommand(
        name="token",
        help="Generate and print a JWT token for the given credentials",
        description=(
            "Authenticate with username and password, or through the identity provider with --sso "
            "or --device-code, "
            "and print the access token to stdout. "
            "Username and password are prompted interactively if not provided. "
            "In non-interactive runs, pass --username and either pass --password "
            "or pipe the password on stdin."
        ),
        func=lazy_load_command("airflowctl.ctl.commands.auth_command.get_token"),
        args=(
            ARG_AUTH_URL,
            ARG_AUTH_USERNAME,
            ARG_AUTH_PASSWORD,
            ARG_AUTH_SSO,
            ARG_AUTH_NO_BROWSER,
            ARG_AUTH_DEVICE_CODE,
            ARG_AUTH_TIMEOUT,
        ),
    ),
)

CONFIG_COMMANDS = (
    ActionCommand(
        name="lint",
        help="Lint options for the configuration changes while migrating from Airflow 2 to Airflow 3",
        description="Lint options for the configuration changes while migrating from Airflow 2 to Airflow 3",
        func=lazy_load_command("airflowctl.ctl.commands.config_command.lint"),
        args=(
            ARG_CONFIG_SECTION,
            ARG_CONFIG_OPTION,
            ARG_CONFIG_IGNORE_SECTION,
            ARG_CONFIG_IGNORE_OPTION,
            ARG_CONFIG_VERBOSE,
        ),
    ),
)

CONNECTION_COMMANDS = (
    ActionCommand(
        name="import",
        help="Import connections from a file exported with local CLI.",
        func=lazy_load_command("airflowctl.ctl.commands.connection_command.import_"),
        args=(
            Arg(flags=("file",), metavar="FILEPATH", help="Connections JSON file"),
            ARG_ACTION_ON_EXISTING_KEY,
        ),
    ),
)

DAG_COMMANDS = (
    ActionCommand(
        name="clear",
        help="Clear task instances for Dag runs selected by run ID, partition key, or partition date",
        func=lazy_load_command("airflowctl.ctl.commands.dag_command.clear"),
        args=(
            ARG_DAG_ID,
            ARG_DAG_RUN_ID,
            ARG_DAG_PARTITION_KEY,
            ARG_DAG_PARTITION_DATE_START,
            ARG_DAG_PARTITION_DATE_END,
            ARG_DAG_CLEAR_ONLY_FAILED,
            ARG_DAG_CLEAR_ONLY_RUNNING,
            ARG_DAG_CLEAR_KEEP_TASK_STATE,
            ARG_DAG_CLEAR_YES,
        ),
    ),
    ActionCommand(
        name="drain",
        help="Drain a Dag",
        func=lazy_load_command("airflowctl.ctl.commands.dag_command.drain"),
        args=(
            ARG_DAG_ID,
            ARG_OUTPUT,
        ),
    ),
    ActionCommand(
        name="next-execution",
        help="Show the next scheduled execution time for a Dag",
        func=lazy_load_command("airflowctl.ctl.commands.dag_command.next_execution"),
        args=(
            ARG_DAG_ID,
            ARG_OUTPUT,
        ),
    ),
    ActionCommand(
        name="pause",
        help="Pause a Dag",
        func=lazy_load_command("airflowctl.ctl.commands.dag_command.pause"),
        args=(
            ARG_DAG_ID,
            ARG_OUTPUT,
        ),
    ),
    ActionCommand(
        name="state",
        help="Get the status of a Dag run",
        func=lazy_load_command("airflowctl.ctl.commands.dag_command.state"),
        args=(
            ARG_DAG_ID,
            ARG_RUN_ID,
            ARG_LOGICAL_DATE,
        ),
    ),
    ActionCommand(
        name="unpause",
        help="Unpause a Dag",
        func=lazy_load_command("airflowctl.ctl.commands.dag_command.unpause"),
        args=(
            ARG_DAG_ID,
            ARG_OUTPUT,
        ),
    ),
)

POOL_COMMANDS = (
    ActionCommand(
        name="import",
        help="Import pools",
        func=lazy_load_command("airflowctl.ctl.commands.pool_command.import_"),
        args=(ARG_FILE, ARG_ACTION_ON_EXISTING_KEY),
    ),
    ActionCommand(
        name="export",
        help="Export all pools",
        func=lazy_load_command("airflowctl.ctl.commands.pool_command.export"),
        args=(
            ARG_FILE,
            ARG_OUTPUT,
        ),
    ),
)

TASK_COMMANDS = (
    ActionCommand(
        name="failed-deps",
        help="Returns the unmet dependencies for a task instance",
        description=(
            "Returns the unmet dependencies for a task instance from the perspective of the scheduler. "
            "In other words, why a task instance doesn't get scheduled and then queued by the scheduler, "
            "and then run by an executor."
        ),
        func=lazy_load_command("airflowctl.ctl.commands.task_command.failed_deps"),
        args=(
            ARG_DAG_ID,
            ARG_TASK_ID,
            ARG_RUN_ID,
            ARG_LOGICAL_DATE,
            ARG_MAP_INDEX,
        ),
    ),
    ActionCommand(
        name="state",
        help="Get the state of a task instance",
        description=(
            "Get the state of a task instance. "
            "Select the run with either run_id or --logical-date (pass exactly one). "
            "Prints the state value, or None when the task instance has no state yet."
        ),
        func=lazy_load_command("airflowctl.ctl.commands.task_command.state"),
        args=(
            ARG_DAG_ID,
            ARG_TASK_ID,
            ARG_RUN_ID,
            ARG_LOGICAL_DATE,
            ARG_MAP_INDEX,
        ),
    ),
    ActionCommand(
        name="states-for-dag-run",
        help="Get the status of all task instances in a Dag run",
        description=(
            "Get the status of all task instances in a Dag run. "
            "Select the run with either run_id or --logical-date (pass exactly one)."
        ),
        func=lazy_load_command("airflowctl.ctl.commands.task_command.states_for_dag_run"),
        args=(
            ARG_DAG_ID,
            ARG_RUN_ID,
            ARG_LOGICAL_DATE,
            ARG_OUTPUT,
        ),
    ),
    ActionCommand(
        name="logs",
        help="Get the logs of a task instance",
        description="Get the logs of a task instance for a given try number.",
        func=lazy_load_command("airflowctl.ctl.commands.task_command.logs"),
        args=(
            ARG_DAG_ID,
            ARG_TASKS_LOGS_DAG_RUN_ID,
            ARG_TASK_ID,
            ARG_MAP_INDEX,
            ARG_TRY_NUMBER,
        ),
    ),
)

VARIABLE_COMMANDS = (
    ActionCommand(
        name="import",
        help="Import variables from a file exported with local CLI.",
        func=lazy_load_command("airflowctl.ctl.commands.variable_command.import_"),
        args=(ARG_FILE, ARG_ACTION_ON_EXISTING_KEY),
    ),
)

JOB_COMMANDS = (
    ActionCommand(
        name="check",
        help="Check if job(s) are still alive.",
        func=lazy_load_command("airflowctl.ctl.commands.jobs_command.check"),
        args=(
            ARG_JOB_TYPE_FILTER,
            ARG_JOB_HOSTNAME_FILTER,
            ARG_JOB_LOCAL_FILTER,
            ARG_JOB_LIMIT,
            ARG_JOB_ALLOW_MULTIPLE,
        ),
    ),
)

PROVIDER_COMMANDS = (
    ActionCommand(
        name="get",
        help="Retrieve an installed provider by its package name",
        func=lazy_load_command("airflowctl.ctl.commands.provider_command.get_provider"),
        args=(
            ARG_PROVIDER_NAME,
            ARG_PROVIDER_FULL,
            ARG_OUTPUT,
        ),
    ),
)

core_commands: list[CLICommand] = [
    GroupCommand(
        name="auth",
        help="Manage authentication for CLI. "
        "Either pass token from environment variable/parameter or pass username and password.",
        subcommands=AUTH_COMMANDS,
    ),
    GroupCommand(
        name="config",
        help="View, lint and update configurations.",
        subcommands=CONFIG_COMMANDS,
    ),
    GroupCommand(
        name="connections",
        help="Manage Airflow connections",
        subcommands=CONNECTION_COMMANDS,
    ),
    GroupCommand(
        name="dags",
        help="Manage Airflow Dags",
        subcommands=DAG_COMMANDS,
    ),
    GroupCommand(
        name="jobs",
        help="Manage Airflow jobs",
        subcommands=JOB_COMMANDS,
    ),
    GroupCommand(
        name="pools",
        help="Manage Airflow pools",
        subcommands=POOL_COMMANDS,
    ),
    GroupCommand(
        name="providers",
        help="Manage installed Airflow providers",
        subcommands=PROVIDER_COMMANDS,
    ),
    GroupCommand(
        name="tasks",
        help="Manage Airflow tasks",
        subcommands=TASK_COMMANDS,
    ),
    ActionCommand(
        name="version",
        help="Show version information",
        description="Show version information",
        func=lazy_load_command("airflowctl.ctl.commands.version_command.version_info"),
        args=(
            ARG_AUTH_ENVIRONMENT,
            ARG_REMOTE,
        ),
    ),
    GroupCommand(
        name="variables",
        help="Manage Airflow variables",
        subcommands=VARIABLE_COMMANDS,
    ),
]
# Add generated group commands
core_commands = merge_commands(
    base_commands=command_factory.group_commands, commands_will_be_merged=core_commands
)
# Add ARG_AUTH_TOKEN to all commands
core_commands = add_auth_token_to_all_commands(core_commands)

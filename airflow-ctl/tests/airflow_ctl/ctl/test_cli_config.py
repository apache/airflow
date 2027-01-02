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
import datetime
import json
from argparse import BooleanOptionalAction
from datetime import UTC
from pathlib import Path
from textwrap import dedent
from typing import Any
from unittest import mock

import httpx
import pytest

from airflowctl.api.client import Client
from airflowctl.api.datamodels.generated import (
    AssetEventAccessControl,
    BackfillPostBody,
    ClearTaskInstancesBody,
    ConnectionBody,
    ConnectionTestResponse,
    DAGPatchBody,
    DagSchedulingState,
    Note,
    PoolBody,
    PoolCollectionResponse,
    PoolPatchBody,
    PoolResponse,
)
from airflowctl.api.operations import (
    AssetsOperations,
    BackfillOperations,
    ConnectionsOperations,
    DagRunOperations,
    DagsOperations,
    PoolsOperations,
    ServerResponseError,
)
from airflowctl.ctl import cli_parser
from airflowctl.ctl.cli_config import (
    ARG_AUTH_TOKEN,
    ARG_OUTPUT,
    ActionCommand,
    Arg,
    CommandFactory,
    GroupCommand,
    add_auth_token_to_all_commands,
    build_output_records,
    is_iso_date_type,
    is_iso_datetime_type,
    json_dict_type,
    merge_commands,
    positive_finite_float,
    safe_call_command,
)
from airflowctl.ctl.console_formatting import AirflowConsole
from airflowctl.ctl.utils.yaml import safe_load
from airflowctl.exceptions import (
    AirflowCtlConnectionException,
    AirflowCtlCredentialInvalidException,
    AirflowCtlCredentialNotFoundException,
    AirflowCtlKeyringException,
    AirflowCtlNotFoundException,
)

UUID_A = "0199f0a8-0000-7000-8000-000000000001"
UUID_B = "0199f0a8-0000-7000-8000-000000000002"


@pytest.fixture
def no_op_method():
    """
    No operation method to be used as a placeholder for the actual method.
    """

    def no_op():
        pass

    return no_op


@pytest.fixture(scope="module")
def test_args_create():
    return [
        (
            "--dag-id",
            {
                "help": "dag_id for backfill operation",
                "action": None,
                "default": None,
                "type": str,
                "dest": None,
            },
        ),
        (
            "--from-date",
            {
                "help": "from_date for backfill operation",
                "action": None,
                "default": None,
                "type": str,
                "dest": None,
            },
        ),
        (
            "--to-date",
            {
                "help": "to_date for backfill operation",
                "action": None,
                "default": None,
                "type": str,
                "dest": None,
            },
        ),
        (
            "--run-backwards",
            {
                "help": "run_backwards for backfill operation",
                "action": BooleanOptionalAction,
                "default": False,
                "type": bool,
                "dest": None,
            },
        ),
        (
            "--dag-run-conf",
            {
                "help": "dag_run_conf for backfill operation",
                "action": None,
                "default": None,
                "type": json_dict_type,
                "dest": None,
            },
        ),
        (
            "--reprocess-behavior",
            {
                "help": "reprocess_behavior for backfill operation",
                "action": None,
                "default": None,
                "type": str,
                "dest": None,
            },
        ),
        (
            "--max-active-runs",
            {
                "help": "max_active_runs for backfill operation",
                "action": None,
                "default": None,
                "type": int,
                "dest": None,
            },
        ),
    ]


"""
    help="Output format. Allowed values: json, yaml, plain, table (default: json)",
    metavar="(table, json, yaml, plain)",
    choices=("table", "json", "yaml", "plain"),
    default="json",
"""


@pytest.fixture(scope="module")
def test_args_list():
    return [
        (
            "--output",
            {
                "help": "Output format. Allowed values: json, yaml, plain, table (default: json)",
                "default": "json",
                "type": str,
                "dest": None,
            },
        ),
    ]


@pytest.fixture(scope="module")
def test_args_get():
    return [
        (
            "backfill_id",
            {
                "help": "backfill_id for get operation in BackfillsOperations",
                "type": str,
            },
        ),
        (
            "--output",
            {
                "help": "Output format. Allowed values: json, yaml, plain, table (default: json)",
                "default": "json",
                "type": str,
                "dest": None,
            },
        ),
    ]


@pytest.fixture(scope="module")
def test_args_delete():
    return [
        (
            "backfill_id",
            {
                "help": "backfill_id for delete operation in BackfillsOperations",
                "type": str,
            },
        ),
        (
            "--output",
            {
                "help": "Output format. Allowed values: json, yaml, plain, table (default: json)",
                "default": "json",
                "type": str,
                "dest": None,
            },
        ),
    ]


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        pytest.param({"status": "ok"}, [{"status": "ok"}], id="single-scalar-field"),
        pytest.param({"config": {"a": 1, "b": 2}}, [{"config": {"a": 1, "b": 2}}], id="single-dict-field"),
        pytest.param(
            {"dag_id": "d", "conf": {"foo": "bar"}},
            [{"dag_id": "d", "conf": {"foo": "bar"}}],
            id="nested-single-key-dict",
        ),
        pytest.param(
            {"dag_id": "d", "params": {"a": 1, "b": {"c": 2}}},
            [{"dag_id": "d", "params": {"a": 1, "b": {"c": 2}}}],
            id="nested-multi-key-dict",
        ),
        pytest.param(
            {"dag_id": "d", "conf": {"total_entries": 3, "ids": ["a"]}},
            [{"dag_id": "d", "conf": {"total_entries": 3, "ids": ["a"]}}],
            id="nested-excluded-key",
        ),
    ],
)
def test_build_output_records_keeps_single_record_shape(response, expected):
    assert build_output_records(response, excluded_keys=frozenset({"total_entries"})) == expected


class TestCommandFactory:
    @classmethod
    def _save_temp_operations_py(cls, tmp_path: Path, file_content: str) -> Path:
        """
        Save a temporary operations.py file with a simple Command Class to test the command factory.

        Writing inside a per-test ``tmp_path`` keeps the file isolated under
        parallel execution (pytest-xdist), avoiding cross-worker overwrites of
        a shared ``test_command.py`` in the cwd. Returns the full path.
        """
        temp_file = tmp_path / "test_command.py"
        temp_file.write_text(dedent(file_content))
        return temp_file

    def test_command_factory(
        self,
        tmp_path,
        no_op_method,
        test_args_create,
        test_args_list,
        test_args_get,
        test_args_delete,
    ):
        """
        Test the command factory.
        """
        # Create temporary file with pytest and write simple Command Class(check airflow-ctl/src/airflowctl/api/operations.py) to file
        # to test the command factory
        # Create a temporary file
        temp_file = self._save_temp_operations_py(
            tmp_path=tmp_path,
            file_content="""
                class NotAnOperation:
                    def test_method(self):
                        '''I am not included in the command factory.'''
                        pass

                class BackfillsOperations(BaseOperations):
                    def create(self, backfill: BackfillPostBody) -> BackfillResponse | ServerResponseError:
                        try:
                            self.response = self.client.post("backfills", json=backfill.model_dump(mode="json"))
                            return BackfillResponse.model_validate_json(self.response.content)
                        except ServerResponseError as e:
                            raise e
                    def list(self) -> BackfillListResponse:
                        params = {"dag_id": dag_id} if dag_id else {}
                        self.response = self.client.get("backfills", params=params)
                        return BackfillListResponse.model_validate_json(self.response.content)
                    def get(self, backfill_id: str) -> BackfillResponse | ServerResponseError:
                        self.response = self.client.get(f"backfills/{backfill_id}")
                        return BackfillResponse.model_validate_json(self.response.content)
                    def delete(self, backfill_id: str) -> ServerResponseError | None:
                        self.response = self.client.delete(f"backfills/{backfill_id}")
                        return None
            """,
        )

        command_factory = CommandFactory(file_path=str(temp_file))
        generated_group_commands = command_factory.group_commands

        for generated_group_command in generated_group_commands:
            assert isinstance(generated_group_command, GroupCommand)
            assert generated_group_command.name == "backfills"
            assert generated_group_command.help == "Perform Backfills operations"
            for sub_command in generated_group_command.subcommands:
                if sub_command.name == "create":
                    for arg, test_arg in zip(sub_command.args, test_args_create):
                        assert arg.flags[0] == test_arg[0]
                        assert arg.kwargs["help"] == test_arg[1]["help"]
                        assert arg.kwargs["action"] == test_arg[1]["action"]
                        assert arg.kwargs["default"] == test_arg[1]["default"]
                        assert arg.kwargs["type"] == test_arg[1]["type"]
                        assert arg.kwargs["dest"] == test_arg[1]["dest"]
                        print(arg.flags)
                elif sub_command.name == "list":
                    for arg, test_arg in zip(sub_command.args, test_args_list):
                        assert arg.flags[0] == test_arg[0]
                        assert arg.kwargs["help"] == test_arg[1]["help"]
                        assert arg.kwargs["default"] == test_arg[1]["default"]
                        assert arg.kwargs["type"] == test_arg[1]["type"]
                elif sub_command.name == "get":
                    for arg, test_arg in zip(sub_command.args, test_args_get):
                        assert arg.flags[0] == test_arg[0]
                        assert arg.kwargs["help"] == test_arg[1]["help"]
                        assert arg.kwargs.get("default") == test_arg[1].get("default")
                        assert arg.kwargs["type"] == test_arg[1]["type"]
                elif sub_command.name == "delete":
                    for arg, test_arg in zip(sub_command.args, test_args_delete):
                        assert arg.flags[0] == test_arg[0]
                        assert arg.kwargs["help"] == test_arg[1]["help"]
                        assert arg.kwargs.get("default") == test_arg[1].get("default")
                        assert arg.kwargs["type"] == test_arg[1]["type"]

    def test_command_factory_builds_nested_subgroup(self, tmp_path):
        """Methods matching a declared suffix collapse into a nested GroupCommand."""
        temp_file = self._save_temp_operations_py(
            tmp_path=tmp_path,
            file_content="""
                class TaskInstancesOperations(BaseOperations):
                    def list(self, dag_id: str, dag_run_id: str) -> TaskInstanceCollectionResponse:
                        ...
                    def list_state_store(self, dag_id: str, dag_run_id: str, task_id: str) -> TaskStateStoreCollectionResponse:
                        ...
                    def get_state_store(self, dag_id: str, dag_run_id: str, task_id: str, key: str) -> TaskStateStoreResponse:
                        ...
            """,
        )

        command_factory = CommandFactory(file_path=str(temp_file))
        taskinstances = next(g for g in command_factory.group_commands if g.name == "taskinstances")
        subcommand_by_name = {c.name: c for c in taskinstances.subcommands}

        assert isinstance(subcommand_by_name["list"], ActionCommand)

        state_store = subcommand_by_name["state-store"]
        assert isinstance(state_store, GroupCommand)
        assert state_store.help == "Manage the state store of a task instance"
        assert sorted(c.name for c in state_store.subcommands) == ["get", "list"]
        assert all(isinstance(c, ActionCommand) for c in state_store.subcommands)

    def test_find_subgroup_suffix(self):
        """Suffix match is scoped to the declaring operations class."""
        command_factory = CommandFactory()

        assert (
            command_factory._find_subgroup_suffix("TaskInstancesOperations", "list_state_store")
            == "state_store"
        )
        assert command_factory._find_subgroup_suffix("TaskInstancesOperations", "list") is None
        assert command_factory._find_subgroup_suffix("DagsOperations", "list_state_store") is None

    def test_command_factory_optional_bool_uses_boolean_optional_action(self, tmp_path):
        """Optional bool parameters should support --flag and --no-flag forms."""
        temp_file = self._save_temp_operations_py(
            tmp_path=tmp_path,
            file_content="""
                class JobsOperations(BaseOperations):
                    def list(self, is_alive: bool | None = None) -> JobCollectionResponse | ServerResponseError:
                        self.response = self.client.get("jobs")
                        return JobCollectionResponse.model_validate_json(self.response.content)
            """,
        )

        command_factory = CommandFactory(file_path=str(temp_file))
        generated_group_commands = command_factory.group_commands

        jobs_list_args = []
        for generated_group_command in generated_group_commands:
            if generated_group_command.name != "jobs":
                continue
            for sub_command in generated_group_command.subcommands:
                if sub_command.name == "list":
                    jobs_list_args = list(sub_command.args)
                    break

        is_alive_arg = next(arg for arg in jobs_list_args if arg.flags == ("--is-alive",))
        assert is_alive_arg.kwargs["action"] == BooleanOptionalAction
        assert is_alive_arg.kwargs["default"] is None
        assert is_alive_arg.kwargs["type"] is bool

    def test_command_factory_parses_json_dict_datamodel_fields(self):
        """Dict datamodel fields should parse JSON object CLI values."""
        command_factory = CommandFactory()
        dags_trigger_args = []
        for generated_group_command in command_factory.group_commands:
            if generated_group_command.name != "dags":
                continue
            for sub_command in generated_group_command.subcommands:
                if sub_command.name == "trigger":
                    dags_trigger_args = list(sub_command.args)
                    break

        conf_arg = next(arg for arg in dags_trigger_args if arg.flags == ("--conf",))
        parsed_conf = conf_arg.kwargs["type"]('{"my-key": "my-value"}')

        assert parsed_conf == {"my-key": "my-value"}

    def test_group_commands_is_stable_across_repeated_access(self):
        """Reading ``group_commands`` twice must not duplicate groups or subcommands."""
        command_factory = CommandFactory()

        # Snapshot the names and sizes rather than the list itself: both accesses
        # hand back the same object, so only values captured before the second
        # access can witness it mutating them.
        first = [(group.name, len(group.subcommands)) for group in command_factory.group_commands]
        second = [(group.name, len(group.subcommands)) for group in command_factory.group_commands]

        assert second == first
        assert len(second) == len({name for name, _ in second})

    def test_command_factory_parses_comma_separated_list_fields(self):
        """List fields should parse comma-separated CLI values as whole items."""
        command_factory = CommandFactory()

        list_type = command_factory._python_type_from_string("list")

        assert list_type("dag1, dag2") == ["dag1", "dag2"]

    def test_command_factory_parses_nested_model_fields_as_json(self):
        """A nested model field takes a JSON object, not a plain string."""
        command_factory = CommandFactory()

        assert command_factory._python_type_from_string(AssetEventAccessControl) is json_dict_type

    def test_command_factory_keeps_root_model_fields_as_strings(self):
        """A RootModel field such as ``Note`` still takes a plain string."""
        command_factory = CommandFactory()

        assert command_factory._python_type_from_string(Note) is str

    def test_json_dict_type_returns_dict_input_unchanged(self):
        """A dict input is returned as-is without re-parsing."""
        value = {"my-key": "my-value"}

        assert json_dict_type(value) is value

    def test_json_dict_type_parses_json_object(self):
        """A JSON object string is parsed into a dict."""
        assert json_dict_type('{"my-key": "my-value"}') == {"my-key": "my-value"}

    def test_json_dict_type_rejects_invalid_json(self):
        """Invalid JSON raises an ArgumentTypeError."""
        with pytest.raises(argparse.ArgumentTypeError, match="invalid JSON object"):
            json_dict_type("{not valid json}")

    @pytest.mark.parametrize(
        "value",
        ["[]", '"string"', "123", "true", "null"],
    )
    def test_json_dict_type_rejects_non_object_json(self, value):
        """Valid JSON that is not an object raises an ArgumentTypeError."""
        with pytest.raises(argparse.ArgumentTypeError, match="expected JSON object"):
            json_dict_type(value)

    def test_is_iso_datetime_type_returns_datetime_input_unchanged(self):
        """A datetime.datetime input is returned as-is without re-parsing."""

        value = datetime.datetime(2026, 7, 1, tzinfo=UTC)

        assert is_iso_datetime_type(value) is value

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("2026-07-01", "2026-07-01T00:00:00"),
            ("2026-07-01T00:00:00", "2026-07-01T00:00:00"),
            ("2026-07-01T12:34:56+00:00", "2026-07-01T12:34:56+00:00"),
            ("2026-07-01T12:34:56Z", "2026-07-01T12:34:56+00:00"),
        ],
    )
    def test_is_iso_datetime_type_parses_iso_string(self, value, expected):
        """An ISO-8601 datetime string (date-only or full) is parsed into a datetime."""
        assert is_iso_datetime_type(value).isoformat() == expected

    def test_is_iso_datetime_type_rejects_invalid_value(self):
        """A non-parseable string raises an ArgumentTypeError."""
        with pytest.raises(argparse.ArgumentTypeError, match="invalid datetime value"):
            is_iso_datetime_type("not-a-date")

    def test_is_iso_datetime_type_accepts_trailing_z(self):
        """A trailing Z (as emitted by the API) parses on all supported Python versions."""
        assert is_iso_datetime_type("2026-07-01T12:00:00Z") == datetime.datetime(
            2026, 7, 1, 12, 0, 0, tzinfo=UTC
        )

    def test_is_iso_date_type_parses_iso_date(self):
        """An ISO-8601 date string is parsed into a datetime.date."""
        assert is_iso_date_type("2026-07-01") == datetime.date(2026, 7, 1)

    def test_is_iso_date_type_returns_date_input_unchanged(self):
        """A datetime.date input is returned as-is without re-parsing."""
        d = datetime.date(2026, 7, 1)
        assert is_iso_date_type(d) is d

    def test_is_iso_date_type_rejects_invalid_value(self):
        """A non-parseable string raises an ArgumentTypeError."""
        with pytest.raises(argparse.ArgumentTypeError, match="Invalid ISO-8601 date"):
            is_iso_date_type("not-a-date")

    def test_command_factory_required_primitive_param_is_positional(self, tmp_path):
        """Required primitive parameters (no default, not Optional) become positional arguments.

        Following the dev-list lazy consensus on ``airflowctl`` parameter style
        (`<https://lists.apache.org/thread/m1qvcvow3l17ytv40vhslh40wn3rntrm>`_),
        required parameters of auto-generated commands should be positional and
        optional parameters keep the ``--flag`` form.
        """
        temp_file = self._save_temp_operations_py(
            tmp_path=tmp_path,
            file_content="""
                class WidgetsOperations(BaseOperations):
                    def get(self, widget_id: str) -> WidgetResponse | ServerResponseError:
                        self.response = self.client.get(f"widgets/{widget_id}")
                        return WidgetResponse.model_validate_json(self.response.content)
                    def delete(self, widget_id: str) -> ServerResponseError | None:
                        self.response = self.client.delete(f"widgets/{widget_id}")
                        return None
                    def update_version(
                        self, widget_id: str, version: int, note: str | None = None
                    ) -> WidgetResponse | ServerResponseError:
                        self.response = self.client.patch(
                            f"widgets/{widget_id}/version/{version}",
                            json={"note": note},
                        )
                        return WidgetResponse.model_validate_json(self.response.content)
            """,
        )

        command_factory = CommandFactory(file_path=str(temp_file))
        sub_commands = {}
        for generated_group_command in command_factory.group_commands:
            if generated_group_command.name != "widgets":
                continue
            for sub_command in generated_group_command.subcommands:
                sub_commands[sub_command.name] = sub_command

        # get: single required str -> positional
        get_args = list(sub_commands["get"].args)
        widget_id_arg = next(arg for arg in get_args if arg.flags[0] in ("widget_id", "--widget-id"))
        assert widget_id_arg.flags == ("widget_id",)
        assert widget_id_arg.kwargs["type"] is str
        assert "default" not in widget_id_arg.kwargs
        assert "action" not in widget_id_arg.kwargs

        # delete: same shape
        delete_args = list(sub_commands["delete"].args)
        delete_widget_id_arg = next(
            arg for arg in delete_args if arg.flags[0] in ("widget_id", "--widget-id")
        )
        assert delete_widget_id_arg.flags == ("widget_id",)

        # update-version: two required (str + int) positional, ``note`` keeps --flag form
        update_args = list(sub_commands["update-version"].args)
        update_widget_id_arg = next(
            arg for arg in update_args if arg.flags[0] in ("widget_id", "--widget-id")
        )
        version_arg = next(arg for arg in update_args if arg.flags[0] in ("version", "--version"))
        note_arg = next(arg for arg in update_args if arg.flags[0] in ("note", "--note"))
        assert update_widget_id_arg.flags == ("widget_id",)
        assert version_arg.flags == ("version",)
        assert version_arg.kwargs["type"] is int
        assert note_arg.flags == ("--note",)
        assert note_arg.kwargs["default"] is None

    def test_command_factory_primitive_param_with_default_keeps_flag(self, tmp_path):
        """Primitive parameters with a default value keep the ``--flag`` form."""
        temp_file = self._save_temp_operations_py(
            tmp_path=tmp_path,
            file_content="""
                class WidgetsOperations(BaseOperations):
                    def list(self, limit: int = 100) -> WidgetCollectionResponse | ServerResponseError:
                        self.response = self.client.get("widgets", params={"limit": limit})
                        return WidgetCollectionResponse.model_validate_json(self.response.content)
            """,
        )

        command_factory = CommandFactory(file_path=str(temp_file))
        list_args = []
        for generated_group_command in command_factory.group_commands:
            if generated_group_command.name != "widgets":
                continue
            for sub_command in generated_group_command.subcommands:
                if sub_command.name == "list":
                    list_args = list(sub_command.args)
                    break

        limit_arg = next(arg for arg in list_args if arg.flags[0] in ("limit", "--limit"))
        assert limit_arg.flags == ("--limit",)
        assert limit_arg.kwargs["type"] is int

    @pytest.mark.parametrize(
        ("group", "command", "required_flags"),
        [
            pytest.param(
                "connections", "create", {"--connection-id", "--conn-type"}, id="connections-create"
            ),
            pytest.param("pools", "create", {"--name", "--slots"}, id="pools-create"),
        ],
    )
    def test_required_datamodel_fields_become_required_flags(self, group, command, required_flags):
        """Required fields of a body model are generated as required ``--flags``."""
        command_factory = CommandFactory()
        group_command = next(g for g in command_factory.group_commands if g.name == group)
        sub_command = next(c for c in group_command.subcommands if c.name == command)

        required = {arg.flags[0] for arg in sub_command.args if arg.kwargs.get("required") is True}
        assert required == required_flags

        for arg in sub_command.args:
            action = arg.kwargs.get("action")
            if action is BooleanOptionalAction:
                assert not arg.kwargs.get("required"), "bool flags always have a default"

    def test_optional_datamodel_fields_default_to_none(self):
        """Optional non-bool fields stay ``None`` so Pydantic sees them as not provided."""
        command_factory = CommandFactory()
        group_command = next(g for g in command_factory.group_commands if g.name == "connections")
        sub_command = next(c for c in group_command.subcommands if c.name == "create")

        parser = argparse.ArgumentParser()
        for arg in sub_command.args:
            arg.add_to_parser(parser)

        namespace = parser.parse_args(["--connection-id", "c1", "--conn-type", "http"])

        assert namespace.connection_id == "c1"
        assert namespace.conn_type == "http"
        assert namespace.host is None
        assert namespace.login is None
        assert namespace.description is None

    def test_every_generated_command_accepts_the_output_flag(self):
        """``_get_func`` always prints through ``args.output``, so every generated command must declare it."""
        command_factory = CommandFactory()

        def iter_action_commands(commands, prefix):
            """Yield (qualified_name, ActionCommand) for leaves, descending into nested subgroups."""
            for command in commands:
                name = f"{prefix}{command.name}"
                if isinstance(command, GroupCommand):
                    yield from iter_action_commands(command.subcommands, prefix=f"{name} ")
                else:
                    yield name, command

        missing = [
            name
            for group_command in command_factory.group_commands
            for name, sub_command in iter_action_commands(
                group_command.subcommands, prefix=f"{group_command.name} "
            )
            if ARG_OUTPUT not in sub_command.args
        ]

        assert missing == []

    def test_required_but_nullable_datamodel_field_stays_optional(self):
        """A field with no default that accepts None (e.g. ``logical_date``) must not become a required flag."""
        command_factory = CommandFactory()
        dags_group = next(g for g in command_factory.group_commands if g.name == "dags")
        trigger = next(c for c in dags_group.subcommands if c.name == "trigger")

        logical_date_arg = next(arg for arg in trigger.args if arg.flags == ("--logical-date",))
        assert not logical_date_arg.kwargs.get("required")


class TestCliConfigMethods:
    @pytest.mark.parametrize("value", ["0", "-1", "inf", "nan", "abc"])
    def test_positive_finite_float_rejects_invalid_values(self, value):
        with pytest.raises(argparse.ArgumentTypeError, match="invalid positive number"):
            positive_finite_float(value)

    def test_positive_finite_float_accepts_positive_values(self):
        assert positive_finite_float("0.5") == 0.5

    @pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"])
    @pytest.mark.parametrize(
        ("failure", "ambiguous"),
        [
            (httpx.ReadTimeout, True),
            (httpx.ReadError, True),
            (httpx.RemoteProtocolError, True),
            (httpx.ConnectTimeout, False),
            (httpx.PoolTimeout, False),
            (httpx.WriteTimeout, True),
            (httpx.WriteError, True),
            ("json-500", True),
            ("plain-503", True),
            ("json-400", False),
            ("plain-401", False),
            ("redirect", False),
            ("connection", False),
        ],
    )
    def test_safe_call_command_warns_only_for_ambiguous_writes(self, method, failure, ambiguous, capsys):
        request = httpx.Request(method, "http://localhost/operation")
        error: Exception
        if failure == "connection":
            error = AirflowCtlConnectionException("Connection refused. Is the API server running?")
        elif isinstance(failure, str):
            status_code = {
                "json-500": 500,
                "plain-503": 503,
                "json-400": 400,
                "plain-401": 401,
                "redirect": 302,
            }[failure]
            response = httpx.Response(status_code, request=request, json={"detail": "boom"})
            error_type = ServerResponseError if failure.startswith("json-") else httpx.HTTPStatusError
            error = error_type("request failed", request=request, response=response)
        else:
            error = failure("request failed", request=request)

        def raise_error(_args):
            raise error

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1
        stderr = " ".join(capsys.readouterr().err.split())
        warning_expected = ambiguous and method in {"POST", "PUT", "PATCH", "DELETE"}
        assert ("may already have been applied" in stderr) is warning_expected
        assert ("Check the server state before retrying" in stderr) is warning_expected

    @pytest.mark.parametrize(
        "raised_exception",
        [
            AirflowCtlCredentialNotFoundException("missing credentials"),
            AirflowCtlCredentialInvalidException("unusable credentials"),
            AirflowCtlConnectionException("connection failed"),
            AirflowCtlKeyringException("keyring failure"),
            AirflowCtlNotFoundException("resource not found"),
        ],
        ids=[
            "credential-not-found",
            "credential-invalid",
            "connection-error",
            "keyring-error",
            "not-found",
        ],
    )
    def test_safe_call_command_exits_non_zero_for_airflowctl_exceptions(self, raised_exception):
        def raise_error(_args):
            raise raised_exception

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1

    @pytest.mark.parametrize(
        "raised_exception",
        [
            httpx.RemoteProtocolError("remote protocol error"),
            httpx.ReadError("read error"),
            httpx.WriteError("write error"),
        ],
        ids=["remote-protocol-error", "read-error", "write-error"],
    )
    def test_safe_call_command_exits_non_zero_for_httpx_protocol_errors(self, raised_exception):
        def raise_error(_args):
            raise raised_exception

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1

    @pytest.mark.parametrize(
        "raised_exception",
        [
            httpx.ReadTimeout("timed out"),
            httpx.ConnectTimeout("timed out"),
            httpx.WriteTimeout("timed out"),
            httpx.PoolTimeout("timed out"),
        ],
        ids=["read-timeout", "connect-timeout", "write-timeout", "pool-timeout"],
    )
    def test_safe_call_command_exits_non_zero_for_httpx_timeouts(self, raised_exception):
        def raise_error(_args):
            raise raised_exception

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1

    def test_safe_call_command_exits_non_zero_for_server_response_error(self):
        request = httpx.Request("GET", "http://localhost:8080/api/v2/dags")
        response = httpx.Response(500, request=request, json={"detail": "boom"})

        def raise_error(_args):
            raise ServerResponseError("server error", request=request, response=response)

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1

    @pytest.mark.parametrize(
        ("raised_exception", "expected"),
        [
            pytest.param(
                AirflowCtlNotFoundException("resource not found"),
                ["command failed due to resource not found"],
                id="airflowctl",
            ),
            pytest.param(
                httpx.RemoteProtocolError("Server disconnected without sending a response."),
                ["Remote protocol error:", "check if the server is running and the API URL is correct"],
                id="protocol",
            ),
            pytest.param(
                httpx.ReadTimeout("timed out"),
                ["Request timeout error: timed out", "the API ready to accept calls"],
                id="timeout",
            ),
            pytest.param(
                ServerResponseError.from_response(
                    httpx.Response(
                        400,
                        request=httpx.Request("GET", "http://localhost:8080/api/v2/dags"),
                        json={"detail": "bad"},
                    )
                ),
                [
                    "Server response error: Client error message:",
                    "Please check the command and its parameters",
                ],
                id="server-response",
            ),
        ],
    )
    def test_safe_call_command_reports_errors_on_stderr(self, raised_exception, expected, capsys):
        def raise_error(_args):
            raise raised_exception

        with pytest.raises(SystemExit):
            safe_call_command(raise_error, args=argparse.Namespace())

        captured = capsys.readouterr()
        assert captured.out == ""
        err = " ".join(captured.err.split())
        for text in expected:
            assert text in err

    @pytest.mark.parametrize(
        "raised_exception",
        [
            AirflowCtlNotFoundException("not found [/bogus]"),
            httpx.RemoteProtocolError("protocol error [/bogus]"),
            httpx.ReadTimeout("timed out [/bogus]"),
            httpx.HTTPStatusError(
                "status error [/bogus]",
                request=httpx.Request("GET", "http://localhost:8080/api/v2/dags"),
                response=httpx.Response(302),
            ),
            ServerResponseError(
                "server error [/bogus]",
                request=httpx.Request("GET", "http://localhost:8080/api/v2/dags"),
                response=httpx.Response(500, json={"detail": "boom"}),
            ),
        ],
        ids=["airflowctl", "protocol", "timeout", "http-status", "server-response"],
    )
    def test_safe_call_command_prints_error_text_containing_markup(self, raised_exception, capsys):
        def raise_error(_args):
            raise raised_exception

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "[/bogus]" in captured.err

    @pytest.mark.parametrize(
        ("response", "hint_expected"),
        [
            pytest.param(
                httpx.Response(302, headers={"location": "https://sso.example.com/login"}),
                True,
                id="redirect",
            ),
            pytest.param(
                httpx.Response(502, headers={"content-type": "text/html"}, content=b"<html>nope</html>"),
                False,
                id="non-json-server-error",
            ),
            pytest.param(
                httpx.Response(401, headers={"content-type": "text/html"}, content=b"<html>nope</html>"),
                False,
                id="non-json-client-error",
            ),
        ],
    )
    def test_safe_call_command_exits_non_zero_for_bare_http_status_error(
        self, response, hint_expected, capsys
    ):
        response.request = httpx.Request("GET", "http://localhost:8080/api/v2/dags")

        def raise_error(_args):
            response.raise_for_status()

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_error, args=argparse.Namespace())

        assert ctx.value.code == 1
        # Rich hard-wraps at the console width, so normalise before matching on a phrase.
        err = " ".join(capsys.readouterr().err.split())
        assert "Server response error:" in err
        assert ("does not follow" in err) is hint_expected

    @pytest.mark.parametrize(
        ("model", "payload", "expected", "unexpected"),
        [
            pytest.param(
                PoolResponse,
                {},
                ["Response did not match the airflowctl model PoolResponse", "upgrading airflowctl"],
                [],
                id="response",
            ),
            pytest.param(
                PoolCollectionResponse,
                {"pools": [{}], "total_entries": 1},
                ["PoolCollectionResponse", "pools.0."],
                [],
                id="nested-location",
            ),
            pytest.param(
                PoolBody,
                {"slots": "abc", "name": "p"},
                ["Input did not match the airflowctl model PoolBody"],
                ["upgrading airflowctl"],
                id="request-body",
            ),
        ],
    )
    def test_safe_call_command_exits_non_zero_for_validation_error(
        self, model, payload, expected, unexpected, capsys
    ):
        def raise_validation_error(_args):
            model.model_validate(payload)

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_validation_error, args=argparse.Namespace())

        assert ctx.value.code == 1
        err = " ".join(capsys.readouterr().err.split())
        for text in expected:
            assert text in err
        for text in unexpected:
            assert text not in err

    def test_safe_call_command_reports_non_json_response(self, capsys):
        def raise_validation_error(_args):
            PoolResponse.model_validate_json(b"<html>login</html>")

        with pytest.raises(SystemExit) as ctx:
            safe_call_command(raise_validation_error, args=argparse.Namespace())

        assert ctx.value.code == 1
        err = " ".join(capsys.readouterr().err.split())
        assert "Server returned a non-JSON response for PoolResponse" in err

    def test_add_to_parser_drops_type_for_boolean_optional_action(self):
        """Test add_to_parser removes type for BooleanOptionalAction."""
        parser = argparse.ArgumentParser()
        arg = Arg(
            flags=("--run-backwards",),
            action=BooleanOptionalAction,
            default=False,
            help="run_backwards for backfill operation",
            type=bool,
        )

        arg.add_to_parser(parser)

        assert parser.parse_args(["--run-backwards"]).run_backwards is True
        assert parser.parse_args(["--no-run-backwards"]).run_backwards is False

    def test_merge_commands(self, no_op_method):
        """Test the merge_commands method."""
        # Create two Command objects with different names and help texts
        action_commands_1 = (
            ActionCommand(
                name="subcommand1",
                help="This is command 1",
                func=no_op_method,
                args=(),
            ),
            ActionCommand(
                name="subcommand2",
                help="This is command 2",
                func=no_op_method,
                args=(),
            ),
        )
        action_commands_2 = (
            ActionCommand(
                name="subcommand3",
                help="This is command 3",
                func=no_op_method,
                args=(),
            ),
            ActionCommand(
                name="subcommand4",
                help="This is command 4",
                func=no_op_method,
                args=(),
            ),
        )
        command_list_1 = [
            GroupCommand(
                name="command1",
                help="This is command 1",
                subcommands=action_commands_1,
            ),
            GroupCommand(
                name="command2",
                help="This is command 2",
                subcommands=action_commands_2,
            ),
        ]
        command_list_2 = [
            GroupCommand(
                name="command1",
                help="This is command 1 new help",
                description="This is command 1 new description",
                subcommands=action_commands_2,
            ),
            GroupCommand(
                name="command4",
                help="This is command 4",
                subcommands=action_commands_1,
            ),
        ]

        # Merge the commands
        merged_command = merge_commands(base_commands=command_list_1, commands_will_be_merged=command_list_2)
        merged_command_names = [command.name for command in merged_command]
        assert "command1" in merged_command_names
        assert "command2" in merged_command_names
        assert "command3" not in merged_command_names
        assert "command4" in merged_command_names

        for command in merged_command:
            if command.name == "command1":
                # assert command.help == "This is command 1 new help"
                # assert command.description == "This is command 1 new description"
                sub_command_names = [sc.name for sc in list(command.subcommands)]
                print(f"sub_command_names: {sub_command_names}")
                assert "subcommand1" in sub_command_names
                assert "subcommand2" in sub_command_names
                assert "subcommand3" in sub_command_names
                assert "subcommand4" in sub_command_names

    def test_merge_commands_replaces_duplicate_subcommand(self, no_op_method):
        generated = GroupCommand(
            name="providers",
            help="Generated providers commands",
            subcommands=(
                ActionCommand(name="get", help="Generated get", func=no_op_method, args=()),
                ActionCommand(name="list", help="Generated list", func=no_op_method, args=()),
            ),
        )
        custom = GroupCommand(
            name="providers",
            help="Custom providers commands",
            subcommands=(ActionCommand(name="get", help="Custom get", func=no_op_method, args=()),),
        )

        merged = merge_commands(base_commands=[generated], commands_will_be_merged=[custom])

        subcommands = list(merged[0].subcommands)
        assert [command.name for command in subcommands] == ["list", "get"]
        assert subcommands[-1].help == "Custom get"

    def test_add_auth_token_to_all_commands(self, no_op_method):
        """Test the add_auth_token_to_all_commands method."""
        ARG_1 = Arg(
            flags=("--arg1",),
        )
        ARG_2 = Arg(
            flags=("--arg1",),
        )
        action_commands_1 = (
            ActionCommand(
                name="subcommand1",
                help="This is subcommand 1",
                func=no_op_method,
                args=(),
            ),
            ActionCommand(
                name="subcommand2",
                help="This is subcommand 2",
                func=no_op_method,
                args=(ARG_1,),
            ),
        )
        command_list = [
            GroupCommand(
                name="command1",
                help="This is command 1 new help",
                description="This is command 1 new description",
                subcommands=action_commands_1,
            ),
            ActionCommand(
                name="command2",
                help="This is command 2",
                func=no_op_method,
                args=(ARG_1, ARG_2),
            ),
        ]

        command_list = add_auth_token_to_all_commands(command_list)

        merged_command_names = [command.name for command in command_list]
        assert "command1" in merged_command_names
        assert "command2" in merged_command_names
        assert len(command_list) == 2

        expected_subcommand_1_args = [ARG_AUTH_TOKEN]
        expected_subcommand_2_args = [ARG_1, ARG_AUTH_TOKEN]
        expected_command_2_args = [ARG_1, ARG_2, ARG_AUTH_TOKEN]

        for command in command_list:
            if command.name == "command1":
                sub_command_names = [sc.name for sc in list(command.subcommands)]
                assert "subcommand1" in sub_command_names
                assert "subcommand2" in sub_command_names
                assert len(sub_command_names) == 2
                for sub_command in command.subcommands:
                    if sub_command.name == "subcommand1":
                        assert sub_command.args == expected_subcommand_1_args
                    if sub_command.name == "subcommand2":
                        assert sub_command.args == expected_subcommand_2_args
            if command.name == "command2":
                assert command.args == expected_command_2_args

    def test_trigger_dag_run_defaults_logical_date_to_now(self):
        """Test that trigger command defaults logical_date to now when not provided."""
        from datetime import datetime

        from airflowctl.api.datamodels.generated import TriggerDAGRunPostBody

        # Simulate the logic in _get_func from cli_config.py
        # This is the actual code path that runs when user doesn't provide --logical-date

        # Step 1: Simulate CLI args being parsed (logical_date=None)
        method_params = {
            "trigger_dag_run": {
                "dag_run_id": None,
                "data_interval_start": None,
                "data_interval_end": None,
                "logical_date": None,  # User did not provide --logical-date
                "run_after": None,
                "conf": None,
                "note": None,
                "partition_key": None,
            }
        }

        # Step 2: Apply the defaulting logic (from cli_config.py lines 622-630)
        datamodel = TriggerDAGRunPostBody
        datamodel_param_name = "trigger_dag_run"

        if (
            datamodel.__name__ == "TriggerDAGRunPostBody"
            and "logical_date" in method_params[datamodel_param_name]
            and method_params[datamodel_param_name]["logical_date"] is None
        ):
            method_params[datamodel_param_name]["logical_date"] = datetime.now(UTC)

        # Step 3: Create the Pydantic model (what happens in the actual code)
        trigger_body = datamodel.model_validate(method_params[datamodel_param_name])

        # Step 4: Verify logical_date was set to now
        assert trigger_body.logical_date is not None, "logical_date should be defaulted to now"
        assert isinstance(trigger_body.logical_date, datetime)

        # Verify it's close to current time (within 5 seconds)
        time_diff = abs((datetime.now(UTC) - trigger_body.logical_date).total_seconds())
        assert time_diff < 5, f"logical_date should be close to now, but diff is {time_diff} seconds"

        # Also verify timezone is UTC
        assert trigger_body.logical_date.tzinfo is not None, "logical_date should have timezone info"

    def test_apply_datamodel_defaults_trigger_dag_run_with_none(self):
        """Test _apply_datamodel_defaults sets logical_date to now when None for TriggerDAGRunPostBody."""
        from datetime import datetime

        from airflowctl.api.datamodels.generated import TriggerDAGRunPostBody

        command_factory = CommandFactory()

        # Test with logical_date=None
        params = {"logical_date": None, "conf": {}}
        result = command_factory._apply_datamodel_defaults(TriggerDAGRunPostBody, params)

        assert result["logical_date"] is not None, "logical_date should be defaulted to now"
        assert isinstance(result["logical_date"], datetime)

        # Verify it's close to current time (within 5 seconds)
        time_diff = abs((datetime.now(UTC) - result["logical_date"]).total_seconds())
        assert time_diff < 5, f"logical_date should be close to now, but diff is {time_diff} seconds"

        # Verify timezone is UTC
        assert result["logical_date"].tzinfo is not None, "logical_date should have timezone info"

    def test_apply_datamodel_defaults_trigger_dag_run_with_value(self):
        """Test _apply_datamodel_defaults preserves existing logical_date for TriggerDAGRunPostBody."""
        from datetime import datetime

        from airflowctl.api.datamodels.generated import TriggerDAGRunPostBody

        command_factory = CommandFactory()

        # Test with an existing logical_date value
        specific_date = datetime(2026, 1, 15, 12, 0, 0, tzinfo=UTC)
        params = {"logical_date": specific_date, "conf": {}}
        result = command_factory._apply_datamodel_defaults(TriggerDAGRunPostBody, params)

        # Should preserve the provided value, not override it
        assert result["logical_date"] == specific_date, "logical_date should not be changed when already set"

    def test_apply_datamodel_defaults_trigger_dag_run_without_logical_date(self):
        """Test _apply_datamodel_defaults doesn't add logical_date if not present."""
        from airflowctl.api.datamodels.generated import TriggerDAGRunPostBody

        command_factory = CommandFactory()

        # Test without logical_date key
        params = {"conf": {}}
        result = command_factory._apply_datamodel_defaults(TriggerDAGRunPostBody, params)

        # Should not add logical_date if it wasn't in params
        assert "logical_date" not in result, "logical_date should not be added if not originally present"

    def test_apply_datamodel_defaults_other_datamodel(self):
        """Test _apply_datamodel_defaults doesn't modify params for other datamodels."""
        from airflowctl.api.datamodels.generated import BackfillPostBody

        command_factory = CommandFactory()

        # Test with a different datamodel (BackfillPostBody)
        params = {"dag_id": "test_dag", "from_date": None}
        result = command_factory._apply_datamodel_defaults(BackfillPostBody, params)

        # Should return params unchanged for other datamodels
        assert result == params, "Params should be unchanged for non-TriggerDAGRunPostBody datamodels"

    def test_tasks_clear_args_follow_datamodel_defaults(self):
        """Bool flags of ``tasks clear`` keep the ClearTaskInstancesBody defaults so a bare invocation only dry-runs."""
        command_factory = CommandFactory()
        tasks_group = next(
            group_command for group_command in command_factory.group_commands if group_command.name == "tasks"
        )
        clear_command = next(
            sub_command for sub_command in tasks_group.subcommands if sub_command.name == "clear"
        )
        args_by_flag = {arg.flags[0]: arg for arg in clear_command.args}

        assert "dag_id" in args_by_flag, "required path parameter should be positional"
        assert args_by_flag["--dry-run"].kwargs["action"] == BooleanOptionalAction
        assert args_by_flag["--dry-run"].kwargs["default"] is True
        assert args_by_flag["--only-failed"].kwargs["default"] is True
        assert args_by_flag["--reset-dag-runs"].kwargs["default"] is True
        assert args_by_flag["--only-running"].kwargs["default"] is False
        assert args_by_flag["--run-on-latest-version"].kwargs["default"] is None
        assert args_by_flag["--task-ids"].kwargs["type"] is str
        assert "--output" in args_by_flag

    def test_tasks_get_and_list_args_parse(self):
        """``tasks get`` and ``tasks list`` parse positionals and optional flags, and reject missing required args."""
        command_factory = CommandFactory()
        tasks_group = next(
            group_command for group_command in command_factory.group_commands if group_command.name == "tasks"
        )
        sub_commands = {sub_command.name: sub_command for sub_command in tasks_group.subcommands}

        get_parser = argparse.ArgumentParser()
        for arg in sub_commands["get"].args:
            arg.add_to_parser(get_parser)
        namespace = get_parser.parse_args(["example_bash_operator", "runme_0"])
        assert namespace.dag_id == "example_bash_operator"
        assert namespace.task_id == "runme_0"
        assert namespace.version_number is None
        namespace = get_parser.parse_args(["example_bash_operator", "runme_0", "--version-number", "3"])
        assert namespace.version_number == 3
        with pytest.raises(SystemExit):
            get_parser.parse_args(["example_bash_operator"])

        list_parser = argparse.ArgumentParser()
        for arg in sub_commands["list"].args:
            arg.add_to_parser(list_parser)
        namespace = list_parser.parse_args(["example_bash_operator"])
        assert namespace.dag_id == "example_bash_operator"
        assert namespace.order_by is None
        namespace = list_parser.parse_args(["example_bash_operator", "--order-by=-start_date"])
        assert namespace.order_by == "-start_date"
        with pytest.raises(SystemExit):
            list_parser.parse_args([])

    @pytest.mark.parametrize(
        ("field", "raw_value", "expected_value"),
        [
            ("task_ids", "task_1", ["task_1"]),
            ("task_ids", "task_1,task_2", ["task_1", "task_2"]),
            ("task_ids", " task_1 , task_2 ,", ["task_1", "task_2"]),
            ("task_ids", '["task_1", ["mapped_task", 0]]', ["task_1", ["mapped_task", 0]]),
            ("task_ids", None, None),
            ("task_instance_ids", f"{UUID_A},{UUID_B}", [UUID_A, UUID_B]),
            ("task_instance_ids", f'["{UUID_A}"]', [UUID_A]),
            ("task_instance_ids", None, None),
            ("whole_expansion_ids", f" {UUID_A} , {UUID_B} ,", [UUID_A, UUID_B]),
            ("whole_expansion_ids", f'["{UUID_A}"]', [UUID_A]),
            ("whole_expansion_ids", None, None),
        ],
    )
    def test_apply_datamodel_defaults_clear_task_instances_list_fields(
        self, field, raw_value, expected_value
    ):
        """Test _apply_datamodel_defaults parses list option strings for ClearTaskInstancesBody."""
        command_factory = CommandFactory()
        result = command_factory._apply_datamodel_defaults(
            ClearTaskInstancesBody, {field: raw_value, "dry_run": True}
        )

        assert result[field] == expected_value
        assert result["dry_run"] is True

    @pytest.mark.parametrize(
        ("field", "flag"),
        [
            ("task_ids", "--task-ids"),
            ("task_instance_ids", "--task-instance-ids"),
            ("whole_expansion_ids", "--whole-expansion-ids"),
        ],
    )
    def test_apply_datamodel_defaults_clear_task_instances_invalid_json_list_fields(self, field, flag):
        """Test _apply_datamodel_defaults rejects malformed JSON lists passed to list options."""
        command_factory = CommandFactory()
        with pytest.raises(SystemExit, match=f"Invalid JSON list for {flag}"):
            command_factory._apply_datamodel_defaults(ClearTaskInstancesBody, {field: '["oops'})

    def test_clear_task_instances_body_accepts_parsed_list_fields(self):
        """Test the parsed --task-instance-ids and --whole-expansion-ids values validate."""
        command_factory = CommandFactory()
        params = command_factory._apply_datamodel_defaults(
            ClearTaskInstancesBody,
            {"task_instance_ids": f"{UUID_A},{UUID_B}", "whole_expansion_ids": UUID_A},
        )

        body = ClearTaskInstancesBody.model_validate(params)

        assert [str(ti_id) for ti_id in body.task_instance_ids.root] == [UUID_A, UUID_B]
        assert [str(ti_id) for ti_id in body.whole_expansion_ids] == [UUID_A]

    def test_validate_datamodel_returns_model_for_valid_params(self):
        """Test _validate_datamodel returns the validated datamodel when all required fields are given."""
        command_factory = CommandFactory()
        body = command_factory._validate_datamodel(
            ConnectionBody, {"connection_id": "my_conn", "conn_type": "http"}
        )

        assert isinstance(body, ConnectionBody)
        assert body.connection_id == "my_conn"
        assert body.conn_type == "http"

    def test_validate_datamodel_reports_missing_required_fields_as_flags(self):
        """Test missing required fields are reported as CLI flags instead of a pydantic traceback."""
        command_factory = CommandFactory()
        with pytest.raises(SystemExit) as ctx:
            command_factory._validate_datamodel(ConnectionBody, {"connection_id": None, "conn_type": None})

        message = str(ctx.value)
        assert "the following arguments are required: --connection-id, --conn-type" in message
        assert "ValidationError" not in message

    def test_validate_datamodel_does_not_report_optional_fields_as_missing(self):
        """Test an unset optional field is not reported as a missing argument."""
        command_factory = CommandFactory()
        with pytest.raises(SystemExit) as ctx:
            command_factory._validate_datamodel(
                ConnectionBody, {"connection_id": "my_conn", "conn_type": None, "host": None}
            )

        message = str(ctx.value)
        assert "--conn-type" in message
        assert "--connection-id" not in message
        assert "--host" not in message

    def test_validate_datamodel_reports_invalid_values_with_flag_name(self):
        """Test a value of the wrong type is reported against its flag, not as a missing argument."""
        command_factory = CommandFactory()
        with pytest.raises(SystemExit) as ctx:
            command_factory._validate_datamodel(
                ConnectionBody, {"connection_id": "my_conn", "conn_type": "http", "port": "not-a-port"}
            )

        message = str(ctx.value)
        assert "--port" in message
        assert "required" not in message

    def test_create_command_without_required_option_is_rejected_by_parser(self, capsys):
        """Test argparse rejects ``connections create`` without --conn-type: exit code 2, message on stderr."""
        parser = cli_parser.get_parser()

        with pytest.raises(SystemExit) as ctx:
            parser.parse_args(["connections", "create", "--api-token", "token", "--connection-id", "my_conn"])

        assert ctx.value.code == 2
        assert "the following arguments are required: --conn-type" in capsys.readouterr().err

    @pytest.mark.parametrize(
        ("group_name", "subcommand_name", "expected_help"),
        [
            ("assets", "get", "Retrieve an asset by its ID"),
            ("assets", "state-store", "Manage the state store of an asset"),
            ("connections", "get", "Retrieve a connection by its ID"),
            ("taskinstances", "list", "List all task instances for a given Dag run"),
            ("taskinstances", "get", "Get a task instance for a given Dag run"),
            ("taskinstances", "get-dependencies", "Get unmet scheduler dependencies for a task instance"),
            ("taskinstances", "state-store", "Manage the state store of a task instance"),
            ("tasks", "get", "Retrieve a task for a Dag by its ID and task ID"),
            ("tasks", "list", "List tasks for a Dag"),
            ("tasks", "clear", "Clear task instances of a Dag by its ID"),
        ],
    )
    def test_help_texts_used_for_auto_generated_commands(self, group_name, subcommand_name, expected_help):
        """Test that help texts from YAML are used for auto-generated commands."""
        command_factory = CommandFactory()
        for group_command in command_factory.group_commands:
            if group_command.name == group_name:
                for subcommand in group_command.subcommands:
                    if subcommand.name == subcommand_name:
                        assert subcommand.help == expected_help, (
                            "Help message should match the help_text.yaml"
                        )
                        return
        pytest.fail(f"Auto-generated command not found: {group_name} {subcommand_name}")

    def test_command_factory_wires_iso_parser_to_datetime_params(self):
        """A generated datetime CLI arg parses an ISO date end to end."""
        command_factory = CommandFactory()
        dagrun_list_args = []

        for group in command_factory.group_commands:
            if group.name != "dagrun":
                continue

            for sub in group.subcommands:
                if sub.name == "list":
                    dagrun_list_args = list(sub.args)
                    break

        start_date_arg = next(a for a in dagrun_list_args if a.flags == ("--start-date",))

        assert start_date_arg.kwargs["type"]("2026-07-01") == datetime.datetime(2026, 7, 1)

    @staticmethod
    def _call_generated_command(monkeypatch, operations_class, method_name: str, **parsed_args):
        """Run the auto-generated command for ``operations_class.method_name`` and return its call kwargs."""
        monkeypatch.setattr("airflowctl.ctl.cli_config.AirflowConsole.print_as", lambda *_, **__: None)

        command_factory = CommandFactory()
        command_factory._inspect_operations()
        operation = next(
            op
            for op in command_factory.operations
            if op["name"] == method_name and op["parent"].name == operations_class.__name__
        )
        command_factory.operations = [operation]
        command_factory._create_func_map_from_operation()

        namespace = argparse.Namespace(
            output="json",
            **{key: parsed_args.get(key) for parameter in operation["parameters"] for key in parameter},
        )
        with mock.patch.object(operations_class, method_name, autospec=True) as mocked_method:
            command_factory.func_map[(method_name, operations_class.__name__)](
                namespace, api_client=mock.MagicMock()
            )
        return mocked_method.call_args.kwargs

    @pytest.mark.parametrize(
        ("parsed_limit", "limit_is_forwarded"),
        [
            pytest.param(None, False, id="omitted-flag-keeps-signature-default"),
            pytest.param(25, True, id="explicit-flag-overrides-signature-default"),
        ],
    )
    def test_primitive_param_with_non_none_default_is_not_clobbered(
        self, monkeypatch, parsed_limit, limit_is_forwarded
    ):
        """``DagRunOperations.list`` declares ``limit: int = 100``; argparse's None must not override it."""
        call_kwargs = self._call_generated_command(monkeypatch, DagRunOperations, "list", limit=parsed_limit)

        assert ("limit" in call_kwargs) is limit_is_forwarded
        if limit_is_forwarded:
            assert call_kwargs["limit"] == parsed_limit

    def test_primitive_param_defaulting_to_none_is_still_forwarded(self, monkeypatch):
        """Only a non-None signature default is worth protecting, so ``state: str | None = None`` still goes through."""
        call_kwargs = self._call_generated_command(monkeypatch, DagRunOperations, "list")

        assert call_kwargs["state"] is None

    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(ConnectionsOperations, "test", autospec=True)
    def test_connections_test_reaches_the_printer(self, mocked_test, mocked_print_as):
        """``connections test`` has no CRUD-verb prefix, so argparse used to leave ``args.output`` undefined."""
        mocked_test.return_value = ConnectionTestResponse(status=True, message="ok")
        args = cli_parser.get_parser().parse_args(
            ["connections", "test", "--connection-id", "my_conn", "--conn-type", "http"]
        )

        args.func(args, api_client=mock.MagicMock(spec=Client))

        assert mocked_print_as.call_args.kwargs["output"] == "json"

    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(ConnectionsOperations, "test", autospec=True)
    def test_failed_connections_test_prints_result_and_exits_non_zero(self, mocked_test, mocked_print_as):
        mocked_test.return_value = ConnectionTestResponse(status=False, message="Connection refused")
        args = cli_parser.get_parser().parse_args(
            ["connections", "test", "--connection-id", "my_conn", "--conn-type", "http"]
        )

        with pytest.raises(SystemExit) as exc_info:
            args.func(args, api_client=mock.MagicMock(spec=Client))

        assert exc_info.value.code == 1
        assert mocked_print_as.call_args.kwargs["data"] == [
            {"status": False, "message": "Connection refused"}
        ]

    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(ConnectionsOperations, "create_defaults", autospec=True)
    def test_operation_returning_none_prints_success(self, mocked_create_defaults, mocked_print_as):
        """An operation that returns nothing is reported as a successful operation row."""
        mocked_create_defaults.return_value = None
        args = cli_parser.get_parser().parse_args(["connections", "create-defaults"])

        args.func(args, api_client=mock.MagicMock(spec=Client))

        assert mocked_print_as.call_args.kwargs["data"] == [
            {"operation": "create_defaults", "status": "success"}
        ]

    @pytest.mark.parametrize(
        ("output", "parse", "expected"),
        [
            pytest.param("json", json.loads, [{"tags": "etl"}, {"tags": "nightly"}], id="json"),
            pytest.param("yaml", safe_load, [{"tags": "etl"}, {"tags": "nightly"}], id="yaml"),
            pytest.param("table", str.split, ["tags", "=======", "etl", "nightly"], id="table"),
            pytest.param("plain", str.split, ["tags", "etl", "nightly"], id="plain"),
        ],
    )
    def test_collection_of_plain_values_prints_one_row_per_value(
        self, api_client_maker, capsys, output, parse, expected
    ):
        """``dags get-tags`` receives plain strings, and the printer only renders records."""
        api_client = api_client_maker(
            path="/api/v2/dagTags",
            response_json={"tags": ["etl", "nightly"], "total_entries": 2},
            expected_http_status_code=200,
        )
        args = cli_parser.get_parser().parse_args(["dags", "get-tags", "--output", output])

        args.func(args, api_client=api_client)

        assert parse(capsys.readouterr().out) == expected

    def test_list_of_records_prints_records_unwrapped(self, api_client_maker, capsys):
        pools: list[dict[str, Any]] = [
            {
                "name": name,
                "slots": 128,
                "description": None,
                "include_deferred": False,
                "occupied_slots": 0,
                "running_slots": 0,
                "queued_slots": 0,
                "scheduled_slots": 0,
                "open_slots": 128,
                "deferred_slots": 0,
                "team_name": None,
            }
            for name in ("default_pool", "etl")
        ]
        api_client = api_client_maker(
            path="/api/v2/pools",
            response_json={"pools": pools, "total_entries": 2},
            expected_http_status_code=200,
        )
        args = cli_parser.get_parser().parse_args(["pools", "list", "--output", "json"])

        args.func(args, api_client=api_client)

        rows = json.loads(capsys.readouterr().out)
        assert [row["name"] for row in rows] == ["default_pool", "etl"]
        assert all(row.keys() == pools[0].keys() for row in rows)

    def test_nested_single_key_list_is_not_split_into_rows(self, api_client_maker, capsys):
        api_client = api_client_maker(
            path="/api/v2/dags/example/dagRuns/manual_run",
            response_json={
                "dag_run_id": "manual_run",
                "dag_id": "example",
                "logical_date": None,
                "queued_at": None,
                "start_date": None,
                "end_date": None,
                "duration": None,
                "data_interval_start": None,
                "data_interval_end": None,
                "run_after": "2025-01-01T00:00:00Z",
                "last_scheduling_decision": None,
                "run_type": "manual",
                "state": "success",
                "triggered_by": None,
                "triggering_user_name": None,
                "conf": {"ids": ["a", "b"]},
                "note": None,
                "dag_versions": [],
                "bundle_version": None,
                "dag_display_name": "example",
                "partition_key": None,
                "partition_date": None,
            },
            expected_http_status_code=200,
        )
        args = cli_parser.get_parser().parse_args(
            ["dagrun", "get", "example", "manual_run", "--output", "json"]
        )

        args.func(args, api_client=api_client)

        rows = json.loads(capsys.readouterr().out)
        assert [row["dag_run_id"] for row in rows] == ["manual_run"]
        assert rows[0]["conf"] == {"ids": ["a", "b"]}

    @pytest.mark.parametrize(
        ("extra_argv", "expected_body"),
        [
            pytest.param(
                ["--scheduling-state", "paused"],
                DAGPatchBody(scheduling_state=DagSchedulingState.PAUSED),
                id="scheduling-state-alone",
            ),
            pytest.param(["--is-paused"], DAGPatchBody(is_paused=True), id="explicit-pause"),
            pytest.param(["--no-is-paused"], DAGPatchBody(is_paused=False), id="explicit-unpause"),
        ],
    )
    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(DagsOperations, "update", autospec=True)
    def test_dags_update_sends_only_given_state(
        self, mocked_update, mocked_print_as, extra_argv, expected_body
    ):
        args = cli_parser.get_parser().parse_args(["dags", "update", "my_dag", *extra_argv])

        args.func(args, api_client=mock.MagicMock(spec=Client))

        assert mocked_update.call_args.kwargs["dag_body"] == expected_body

    @pytest.mark.parametrize(
        "extra_argv",
        [
            pytest.param([], id="no-state-does-not-unpause"),
            pytest.param(["--is-paused", "--scheduling-state", "paused"], id="both-states"),
        ],
    )
    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(DagsOperations, "update", autospec=True)
    def test_dags_update_requires_exactly_one_state(self, mocked_update, mocked_print_as, extra_argv):
        args = cli_parser.get_parser().parse_args(["dags", "update", "my_dag", *extra_argv])

        with pytest.raises(
            SystemExit, match="exactly one of --is-paused / --no-is-paused or --scheduling-state"
        ):
            args.func(args, api_client=mock.MagicMock(spec=Client))

        mocked_update.assert_not_called()

    @pytest.mark.parametrize(
        ("extra_argv", "expected_include_deferred"),
        [
            pytest.param(["--include-deferred"], True, id="explicit-include"),
            pytest.param(["--no-include-deferred"], False, id="explicit-exclude"),
        ],
    )
    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(PoolsOperations, "update", autospec=True)
    def test_pools_update_sends_given_include_deferred(
        self, mocked_update, mocked_print_as, extra_argv, expected_include_deferred
    ):
        args = cli_parser.get_parser().parse_args(
            ["pools", "update", "--pool", "p", "--slots", "10", *extra_argv]
        )

        args.func(args, api_client=mock.MagicMock(spec=Client))

        assert mocked_update.call_args.kwargs["pool_body"] == PoolPatchBody(
            pool="p", slots=10, include_deferred=expected_include_deferred
        )

    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(PoolsOperations, "update", autospec=True)
    def test_pools_update_requires_include_deferred(self, mocked_update, mocked_print_as):
        """Omitting ``--include-deferred`` must neither send ``include_deferred=False`` nor reach the server."""
        args = cli_parser.get_parser().parse_args(["pools", "update", "--pool", "p", "--slots", "10"])

        with pytest.raises(SystemExit, match="Provide --include-deferred or --no-include-deferred"):
            args.func(args, api_client=mock.MagicMock(spec=Client))

        mocked_update.assert_not_called()

    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(AssetsOperations, "create_event", autospec=True)
    def test_assets_create_event_sends_access_control(self, mocked_create_event, mocked_print_as):
        """``--access-control`` takes a JSON object and sends it as the nested model."""
        args = cli_parser.get_parser().parse_args(
            [
                "assets",
                "create-event",
                "--asset-id",
                "1",
                "--access-control",
                '{"consumer_teams": ["team_a"], "allow_global": false}',
            ]
        )

        args.func(args, api_client=mock.MagicMock(spec=Client))

        assert mocked_create_event.call_args.kwargs["asset_event_body"].access_control == (
            AssetEventAccessControl(consumer_teams=["team_a"], allow_global=False)
        )

    @pytest.mark.parametrize(
        ("extra_argv", "expected_run_on_latest_version"),
        [
            pytest.param([], None, id="omitted-flag-stays-unset"),
            pytest.param(["--run-on-latest-version"], True, id="explicit-run-on-latest"),
            pytest.param(["--no-run-on-latest-version"], False, id="explicit-run-on-original"),
        ],
    )
    @mock.patch.object(AirflowConsole, "print_as", autospec=True)
    @mock.patch.object(BackfillOperations, "create", autospec=True)
    def test_backfill_create_omitted_run_on_latest_version_stays_unset(
        self, mocked_create, mocked_print_as, extra_argv, expected_run_on_latest_version
    ):
        """Omitting ``--run-on-latest-version`` must not send ``run_on_latest_version=False``."""
        args = cli_parser.get_parser().parse_args(
            [
                "backfill",
                "create",
                "--dag-id",
                "d",
                "--from-date",
                "2024-01-01T00:00:00Z",
                "--to-date",
                "2024-01-02T00:00:00Z",
                *extra_argv,
            ]
        )

        args.func(args, api_client=mock.MagicMock(spec=Client))

        backfill = mocked_create.call_args.kwargs["backfill"]
        assert isinstance(backfill, BackfillPostBody)
        assert backfill.run_on_latest_version is expected_run_on_latest_version

    def test_parser_resolves_nested_subcommand(self):
        """The parser descends into the state-store subgroup, binds the func, and keeps the auth token."""
        args = cli_parser.get_parser().parse_args(
            ["taskinstances", "state-store", "list", "my_dag", "my_run", "my_task"]
        )

        assert callable(args.func)
        assert args.dag_id == "my_dag"
        assert hasattr(args, "api_token")

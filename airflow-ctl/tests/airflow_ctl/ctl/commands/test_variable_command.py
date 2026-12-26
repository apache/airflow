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

import json
from types import SimpleNamespace

import pytest

from airflowctl.api.client import ClientKind
from airflowctl.api.datamodels.generated import (
    BulkActionResponse,
    BulkResponse,
    VariableCollectionResponse,
    VariableResponse,
)
from airflowctl.ctl import cli_parser
from airflowctl.ctl.commands import variable_command


class TestCliVariableCommands:
    key = "key"
    value = "value"
    description = "description"
    export_file_name = "exported_json.json"
    parser = cli_parser.get_parser()
    variable_collection_response = VariableCollectionResponse(
        variables=[
            VariableResponse(
                key=key, value=value, description=description, is_encrypted=False, team_name=None
            ),
        ],
        total_entries=1,
    )
    bulk_response_success = BulkResponse(
        create=BulkActionResponse(success=[key], errors=[]), update=None, delete=None
    )
    bulk_response_error = BulkResponse(
        create=BulkActionResponse(
            success=[],
            errors=[
                {"error": f"The variables with these keys: {{'{key}'}} already exist.", "status_code": 409}
            ],
        ),
        update=None,
        delete=None,
    )

    def test_import_success(self, api_client_maker, tmp_path, monkeypatch):
        api_client = api_client_maker(
            path="/api/v2/variables",
            response_json=self.bulk_response_success.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        variable_file = {
            self.key: self.value,
        }

        expected_json_path.write_text(json.dumps(variable_file))
        response = variable_command.import_(
            self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
            api_client=api_client,
        )
        assert response == [self.key]

    @pytest.mark.parametrize(
        "falsy_value",
        [
            "",
            0,
            False,
            None,
        ],
        ids=["empty_string", "zero", "false", "null"],
    )
    def test_import_falsy_values(self, tmp_path, monkeypatch, falsy_value):
        """Test that falsy values (empty string, 0, False) are correctly imported."""
        captured_variables = None

        def bulk(variables):
            nonlocal captured_variables
            captured_variables = variables
            return self.bulk_response_success

        api_client = SimpleNamespace(variables=SimpleNamespace(bulk=bulk))

        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        variable_file = {
            self.key: {"value": falsy_value, "description": "test falsy value"},
        }

        expected_json_path.write_text(json.dumps(variable_file))
        response = variable_command.import_(
            self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
            api_client=api_client,
        )
        assert response == [self.key]
        entity = captured_variables.actions[0].entities[0]
        assert entity.value.root == falsy_value
        assert entity.description == "test falsy value"

    @pytest.mark.parametrize(
        ("file_entry", "expected_fields"),
        [
            pytest.param("plain", {}, id="plain-value"),
            pytest.param({"value": "plain"}, {}, id="value-without-description"),
            pytest.param(
                {"value": "plain", "description": "described"},
                {"description": "described"},
                id="description-supplied",
            ),
            pytest.param(
                {"value": "plain", "description": None}, {"description": None}, id="explicit-null-description"
            ),
        ],
    )
    def test_import_sends_description_only_when_supplied(
        self, tmp_path, monkeypatch, file_entry, expected_fields
    ):
        """An omitted description stays unset so an overwrite keeps the stored one; an explicit null is kept."""
        captured_variables = None

        def bulk(variables):
            nonlocal captured_variables
            captured_variables = variables
            return self.bulk_response_success

        api_client = SimpleNamespace(variables=SimpleNamespace(bulk=bulk))

        monkeypatch.chdir(tmp_path)
        variable_file = tmp_path / self.export_file_name
        variable_file.write_text(json.dumps({self.key: file_entry}))
        variable_command.import_(
            self.parser.parse_args(["variables", "import", variable_file.as_posix()]),
            api_client=api_client,
        )

        entity = captured_variables.actions[0].entities[0]
        assert entity.model_dump(mode="json", exclude_unset=True) == {
            "key": self.key,
            "value": "plain",
            **expected_fields,
        }

    def test_import_rejects_non_object_json(self, tmp_path, monkeypatch, capsys):
        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        expected_json_path.write_text(json.dumps([self.key]))

        with pytest.raises(SystemExit) as exit_info:
            variable_command.import_(
                self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
            )

        assert exit_info.value.code == 1
        output = capsys.readouterr().out
        assert "Invalid variable file:" in output
        assert expected_json_path.as_posix() in output

    @pytest.mark.parametrize(
        ("variable_file", "expected_key", "expected_reason"),
        [
            (
                {"my_key": {"value": "v", "description": 5}},
                "'my_key'",
                "description: Input should be a valid string",
            ),
            ({" ": "v"}, "' '", "key: String should match pattern '\\S'"),
            ({"k" * 251: "v"}, f"'{'k' * 251}'", "key: String should have at most 250 characters"),
        ],
        ids=["non-string-description", "blank-key", "too-long-key"],
    )
    def test_import_reports_invalid_variable(
        self, tmp_path, monkeypatch, capsys, variable_file, expected_key, expected_reason
    ):
        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        expected_json_path.write_text(json.dumps(variable_file))
        bulk_called = False

        def bulk(variables):
            nonlocal bulk_called
            bulk_called = True

        api_client = SimpleNamespace(variables=SimpleNamespace(bulk=bulk))

        with pytest.raises(SystemExit) as exit_info:
            variable_command.import_(
                self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
                api_client=api_client,
            )

        assert exit_info.value.code == 1
        output = " ".join(capsys.readouterr().out.split())
        assert (
            f"Invalid variable {expected_key} in {expected_json_path.as_posix()}: {expected_reason}" in output
        )
        assert not bulk_called

    def test_import_error(self, api_client_maker, tmp_path, monkeypatch):
        api_client = api_client_maker(
            path="/api/v2/variables",
            response_json=self.bulk_response_error.model_dump(),
            expected_http_status_code=200,
            kind=ClientKind.CLI,
        )

        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        variable_file = {
            self.key: self.value,
        }

        expected_json_path.write_text(json.dumps(variable_file))
        with pytest.raises(SystemExit):
            variable_command.import_(
                self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
                api_client=api_client,
            )

    def test_print_file_error_containing_markup(self, capsys):
        variable_command._print_file_error("Missing variable file", "/tmp/[/x]/vars.json")
        output = capsys.readouterr().out
        assert "/tmp/[/x]/vars.json" in output

    def test_import_success_prints_variable_keys_containing_markup(self, tmp_path, monkeypatch, capsys):
        bulk_response = BulkResponse(
            create=BulkActionResponse(success=["key_[/x]"], errors=[]), update=None, delete=None
        )
        api_client = SimpleNamespace(variables=SimpleNamespace(bulk=lambda variables: bulk_response))
        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        expected_json_path.write_text(json.dumps({"key_[/x]": "value"}))

        response = variable_command.import_(
            self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
            api_client=api_client,
        )
        assert response == ["key_[/x]"]
        output = capsys.readouterr().out
        assert "key_[/x]" in output

    def test_import_error_containing_markup(self, tmp_path, monkeypatch, capsys):
        bulk_response = BulkResponse(
            create=BulkActionResponse(
                success=[],
                errors=[{"error": "Failed for [/x] key", "status_code": 400}],
            ),
            update=None,
            delete=None,
        )
        api_client = SimpleNamespace(variables=SimpleNamespace(bulk=lambda variables: bulk_response))
        monkeypatch.chdir(tmp_path)
        expected_json_path = tmp_path / self.export_file_name
        expected_json_path.write_text(json.dumps({self.key: self.value}))

        with pytest.raises(SystemExit) as exit_info:
            variable_command.import_(
                self.parser.parse_args(["variables", "import", expected_json_path.as_posix()]),
                api_client=api_client,
            )
        assert exit_info.value.code == 1
        output = capsys.readouterr().out
        assert "[/x]" in output

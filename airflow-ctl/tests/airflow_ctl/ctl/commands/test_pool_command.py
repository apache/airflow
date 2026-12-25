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
"""Tests for pool commands."""

from __future__ import annotations

import json
from unittest import mock

import pytest

from airflowctl.api.client import Client
from airflowctl.api.datamodels.generated import (
    BulkActionOnExistence,
    BulkBodyPoolBody,
    BulkCreateActionPoolBody,
)
from airflowctl.ctl.commands import pool_command


@pytest.fixture
def mock_client():
    """Create a mock client."""
    with mock.patch("airflowctl.api.client.get_client") as mock_get_client:
        client = mock.MagicMock(spec=Client)
        mock_get_client.return_value.__enter__.return_value = client
        yield client


class TestPoolImportCommand:
    """Test cases for pool import command."""

    def test_import_missing_file(self, mock_client, tmp_path):
        """Test import with missing file."""
        non_existent = tmp_path / "non_existent.json"
        with pytest.raises(SystemExit, match=f"Missing pools file {non_existent}"):
            pool_command.import_(mock.MagicMock(file=non_existent, action_on_existing_key="fail"))

    def test_import_invalid_json(self, mock_client, tmp_path):
        """Test import with invalid JSON file."""
        invalid_json = tmp_path / "invalid.json"
        invalid_json.write_text("invalid json")
        with pytest.raises(SystemExit, match="Invalid json file"):
            pool_command.import_(mock.MagicMock(file=invalid_json, action_on_existing_key="fail"))

    def test_import_invalid_pool_config(self, mock_client, tmp_path):
        """Test import with invalid pool configuration."""
        invalid_pool = tmp_path / "invalid_pool.json"
        invalid_pool.write_text(json.dumps([{"invalid": "config"}]))
        with pytest.raises(SystemExit, match="Invalid pool configuration: {'invalid': 'config'}"):
            pool_command.import_(mock.MagicMock(file=invalid_pool, action_on_existing_key="fail"))

    @pytest.mark.parametrize(
        ("pool_config", "expected_reason"),
        [
            (
                {"name": "bad_pool", "slots": "many"},
                "slots: Input should be a valid integer, unable to parse string as an integer",
            ),
            ({"name": "bad_pool", "slots": -5}, "slots: Input should be greater than or equal to -1"),
            (
                {"name": "bad_pool", "slots": 1, "include_deferred": "maybe"},
                "include_deferred: Input should be a valid boolean, unable to interpret input",
            ),
            (
                {"name": "bad_pool", "slots": "many", "include_deferred": "maybe"},
                "slots: Input should be a valid integer, unable to parse string as an integer; "
                "include_deferred: Input should be a valid boolean, unable to interpret input",
            ),
            ({"name": None, "slots": 1}, "missing required field(s): name"),
        ],
        ids=[
            "non-integer-slots",
            "slots-below-minimum",
            "non-boolean-include-deferred",
            "non-integer-slots-and-non-boolean-include-deferred",
            "null-name",
        ],
    )
    def test_import_reports_invalid_pool(self, mock_client, tmp_path, pool_config, expected_reason):
        """Test that an invalid pool value is reported as a readable error instead of a traceback."""
        pools_file = tmp_path / "pools.json"
        pools_file.write_text(json.dumps([pool_config]))

        with pytest.raises(SystemExit) as exc_info:
            pool_command.import_(mock.MagicMock(file=pools_file, action_on_existing_key="fail"))

        assert (
            str(exc_info.value) == f"Invalid pool {pool_config['name']!r} in {pools_file}: {expected_reason}"
        )
        mock_client.pools.bulk.assert_not_called()

    def test_import_reports_invalid_pool_after_valid_one(self, mock_client, tmp_path):
        """Test that an invalid pool stops the whole import, so the valid pool before it is not sent."""
        pools_file = tmp_path / "pools.json"
        pools_file.write_text(
            json.dumps([{"name": "good_pool", "slots": 1}, {"name": "bad_pool", "slots": "many"}])
        )

        with pytest.raises(SystemExit) as exc_info:
            pool_command.import_(mock.MagicMock(file=pools_file, action_on_existing_key="fail"))

        assert str(exc_info.value) == (
            f"Invalid pool 'bad_pool' in {pools_file}: "
            "slots: Input should be a valid integer, unable to parse string as an integer"
        )
        mock_client.pools.bulk.assert_not_called()

    def test_import_success(self, mock_client, tmp_path, capsys):
        """Test successful pool import."""
        pools_file = tmp_path / "pools.json"
        pools_data = [
            {
                "name": "test_pool",
                "slots": 1,
                "description": "Test pool",
                "include_deferred": True,
            }
        ]
        pools_file.write_text(json.dumps(pools_data))

        # Mock the bulk response with the correct structure
        mock_response = mock.MagicMock()
        mock_response.success = ["test_pool"]
        mock_response.errors = []

        mock_bulk_builder = mock.MagicMock()
        mock_bulk_builder.create = mock_response

        mock_client.pools.bulk.return_value = mock_bulk_builder

        pool_command.import_(mock.MagicMock(file=pools_file, action_on_existing_key="fail"))

        # Verify bulk operation was called with correct parameters
        mock_client.pools.bulk.assert_called_once()
        call_args = mock_client.pools.bulk.call_args[1]
        assert isinstance(call_args["pools"], BulkBodyPoolBody)
        assert len(call_args["pools"].actions) == 1
        action = call_args["pools"].actions[0]
        assert isinstance(action, BulkCreateActionPoolBody)
        assert action.action == "create"
        assert action.action_on_existence == BulkActionOnExistence.FAIL
        assert len(action.entities) == 1
        assert action.entities[0].name == "test_pool"
        assert action.entities[0].slots == 1
        assert action.entities[0].description == "Test pool"
        assert action.entities[0].include_deferred is True

        # Update the assertion to match the actual output format
        captured = capsys.readouterr()
        assert str(["test_pool"]) in captured.out

    @pytest.mark.parametrize(
        ("action_on_existing_key", "expected_enum"),
        [
            ("overwrite", BulkActionOnExistence.OVERWRITE),
            ("skip", BulkActionOnExistence.SKIP),
            ("fail", BulkActionOnExistence.FAIL),
        ],
    )
    def test_import_action_on_existing_key(
        self, mock_client, tmp_path, action_on_existing_key, expected_enum
    ):
        """Test that --action-on-existing-key is passed through to the bulk API."""
        pools_file = tmp_path / "pools.json"
        pools_file.write_text(json.dumps([{"name": "test_pool", "slots": 1}]))

        mock_response = mock.MagicMock()
        mock_response.success = ["test_pool"]
        mock_response.errors = []
        mock_bulk_builder = mock.MagicMock()
        mock_bulk_builder.create = mock_response
        mock_client.pools.bulk.return_value = mock_bulk_builder

        pool_command.import_(mock.MagicMock(file=pools_file, action_on_existing_key=action_on_existing_key))

        call_args = mock_client.pools.bulk.call_args[1]
        action = call_args["pools"].actions[0]
        assert action.action_on_existence == expected_enum

    @pytest.mark.parametrize(
        "supplied_fields",
        [
            pytest.param({}, id="none-supplied"),
            pytest.param(
                {"description": "Test pool", "include_deferred": True, "team_name": "data-team"},
                id="all-supplied",
            ),
            pytest.param(
                {"description": None, "include_deferred": None, "team_name": None}, id="all-explicit-null"
            ),
            pytest.param({"include_deferred": False}, id="some-supplied"),
        ],
    )
    def test_import_sends_only_supplied_optional_fields(self, mock_client, tmp_path, supplied_fields):
        """An omitted field stays unset so an overwrite keeps the stored value; an explicit null is kept."""
        pools_file = tmp_path / "pools.json"
        pools_file.write_text(json.dumps([{"name": "test_pool", "slots": 1, **supplied_fields}]))

        mock_response = mock.MagicMock()
        mock_response.success = ["test_pool"]
        mock_response.errors = []
        mock_bulk_builder = mock.MagicMock()
        mock_bulk_builder.create = mock_response
        mock_client.pools.bulk.return_value = mock_bulk_builder

        pool_command.import_(mock.MagicMock(file=pools_file, action_on_existing_key="overwrite"))

        entity = mock_client.pools.bulk.call_args[1]["pools"].actions[0].entities[0]
        assert entity.model_dump(exclude_unset=True) == {"name": "test_pool", "slots": 1, **supplied_fields}

    def test_import_forwards_team_name(self, mock_client, tmp_path):
        """Test that team_name in the file reaches the server instead of being sent as null."""
        pools_file = tmp_path / "pools.json"
        pools_file.write_text(json.dumps([{"name": "test_pool", "slots": 1, "team_name": "data-team"}]))

        mock_response = mock.MagicMock()
        mock_response.success = ["test_pool"]
        mock_response.errors = []
        mock_bulk_builder = mock.MagicMock()
        mock_bulk_builder.create = mock_response
        mock_client.pools.bulk.return_value = mock_bulk_builder

        pool_command.import_(mock.MagicMock(file=pools_file, action_on_existing_key="overwrite"))

        sent = mock_client.pools.bulk.call_args[1]["pools"].model_dump(mode="json")
        assert sent["actions"][0]["entities"][0]["team_name"] == "data-team"


class TestPoolExportCommand:
    """Test cases for pool export command."""

    def test_export_json_to_file(self, mock_client, tmp_path, capsys):
        """Test successful pool export to file with json output."""
        export_file = tmp_path / "export.json"
        # Create a proper pool object with dictionary attributes instead of MagicMock
        pool = {
            "name": "test_pool",
            "slots": 1,
            "description": "Test pool",
            "include_deferred": True,
            "occupied_slots": 0,
            "running_slots": 0,
            "queued_slots": 0,
            "scheduled_slots": 0,
            "open_slots": 1,
            "deferred_slots": 0,
            "team_name": None,
        }
        # Create a mock response with proper dictionary attributes
        mock_pools = mock.MagicMock()
        mock_pools.pools = [type("Pool", (), pool)()]
        mock_pools.total_entries = 1
        mock_client.pools.list.return_value = mock_pools

        pool_command.export(mock.MagicMock(file=export_file, output="json"))

        # Verify the exported file content
        exported_data = json.loads(export_file.read_text())
        assert len(exported_data) == 1
        assert exported_data[0]["name"] == "test_pool"
        assert exported_data[0]["slots"] == 1
        assert exported_data[0]["description"] == "Test pool"
        assert exported_data[0]["include_deferred"] is True

        # Verify output message
        captured = capsys.readouterr()
        expected_output = f"Exported {len(exported_data)} pool(s) to {export_file}"
        assert expected_output in captured.out.replace("\n", "")

    @pytest.mark.parametrize("output_format", ["table", "yaml", "plain"])
    def test_export_non_json_uses_airflow_console(self, mock_client, tmp_path, output_format):
        """Test that non-JSON export delegates to AirflowConsole.print_as() with correct data and format."""
        pool_attrs = {
            "name": "test_pool",
            "slots": 5,
            "description": "Test pool",
            "include_deferred": True,
            "occupied_slots": 0,
            "running_slots": 0,
            "queued_slots": 0,
            "scheduled_slots": 0,
            "open_slots": 5,
            "deferred_slots": 0,
            "team_name": None,
        }
        mock_pools = mock.MagicMock()
        mock_pools.pools = [type("Pool", (), pool_attrs)()]
        mock_pools.total_entries = 1
        mock_client.pools.list.return_value = mock_pools

        with mock.patch("airflowctl.ctl.commands.pool_command.AirflowConsole") as mock_console_cls:
            pool_command.export(mock.MagicMock(file=tmp_path / "unused.json", output=output_format))
            mock_console_cls.return_value.print_as.assert_called_once_with(
                data=[pool_attrs],
                output=output_format,
            )

    def test_export_includes_team_name(self, mock_client, tmp_path):
        """Test that export writes team_name so the file can be imported back without losing it."""
        export_file = tmp_path / "export.json"
        pool_attrs = {
            "name": "test_pool",
            "slots": 1,
            "description": "Test pool",
            "include_deferred": True,
            "occupied_slots": 0,
            "running_slots": 0,
            "queued_slots": 0,
            "scheduled_slots": 0,
            "open_slots": 1,
            "deferred_slots": 0,
            "team_name": "data-team",
        }
        mock_pools = mock.MagicMock()
        mock_pools.pools = [type("Pool", (), pool_attrs)()]
        mock_pools.total_entries = 1
        mock_client.pools.list.return_value = mock_pools

        pool_command.export(mock.MagicMock(file=export_file, output="json"))

        exported_data = json.loads(export_file.read_text())
        assert exported_data[0]["team_name"] == "data-team"

    def test_export_failure(self, mock_client, tmp_path):
        """Test pool export with API failure."""
        export_file = tmp_path / "export.json"
        mock_client.pools.list.side_effect = Exception("API Error")

        with pytest.raises(SystemExit, match="Failed to export pools: API Error"):
            pool_command.export(mock.MagicMock(file=export_file, output="json"))

    def test_export_json_file_path_containing_markup(self, mock_client, tmp_path, capsys):
        """Test that exporting to a file path containing markup tags does not crash."""
        markup_dir = tmp_path / "dir["
        markup_dir.mkdir()
        export_file = markup_dir / "test].json"
        mock_pools = mock.MagicMock()
        mock_pools.pools = [
            type(
                "Pool",
                (),
                {
                    "name": "p",
                    "slots": 1,
                    "description": "",
                    "include_deferred": False,
                    "occupied_slots": 0,
                    "running_slots": 0,
                    "queued_slots": 0,
                    "scheduled_slots": 0,
                    "open_slots": 1,
                    "deferred_slots": 0,
                    "team_name": None,
                },
            )()
        ]
        mock_pools.total_entries = 1
        mock_client.pools.list.return_value = mock_pools

        pool_command.export(mock.MagicMock(file=export_file, output="json"))

        out = capsys.readouterr().out.replace("\n", "")
        assert str(export_file) in out

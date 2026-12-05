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

import pytest
from ci.prek import check_helm_schema_defs_used as checker


def test_find_unused_definitions():
    schema = {
        "properties": {
            "default": {"$ref": "#/$defs/outer"},
            "via_property": {"$ref": "#/properties/default"},
            "values": {
                "default": {"$ref": "#/$defs/data_only"},
                "examples": [{"$ref": "#/$defs/data_only"}],
                "properties": {"examples": {"$ref": "#/$defs/slash~1name"}},
            },
        },
        "$defs": {
            "outer": {"allOf": [{"$ref": "#/$defs/inner"}]},
            "inner": {"items": {"$ref": "#/$defs/outer"}},
            "slash/name": {"type": "string"},
            "data_only": {"type": "string"},
            "unreachable": {"$ref": "#/$defs/unreachable"},
        },
    }

    assert checker.get_unused_definitions(schema) == {"data_only", "unreachable"}


def test_reference_to_definition_subschema_only_follows_that_subschema():
    schema = {
        "properties": {"value": {"$ref": "#/$defs/outer/properties/selected"}},
        "$defs": {
            "outer": {
                "properties": {
                    "selected": {"$ref": "#/$defs/ab"},
                    "other": {"$ref": "#/$defs/unreachable"},
                }
            },
            "ab": {},
            "unreachable": {},
        },
    }

    assert checker.get_unused_definitions(schema) == {"unreachable"}


@pytest.mark.parametrize("reference", ["#anchor", "#/$defs/missing", "#/$defs/scalar"])
def test_invalid_local_refs_raise(reference):
    schema = {"properties": {"value": {"$ref": reference}}, "$defs": {"scalar": "not a schema"}}

    with pytest.raises(ValueError, match="(?i)schema reference"):
        checker.get_unused_definitions(schema)


@pytest.mark.parametrize(
    ("reference", "expected_status", "expected_output"),
    [
        ("#/$defs/used", 1, "Unused chart schema definitions:\n - unused\n"),
        ("#/$defs/unused", 1, "Unused chart schema definitions:\n - used\n"),
    ],
)
def test_main_reports_unused_definitions(
    reference, expected_status, expected_output, tmp_path, monkeypatch, capsys
):
    schema_file = tmp_path / "values.schema.json"
    schema_file.write_text(
        json.dumps({"properties": {"value": {"$ref": reference}}, "$defs": {"used": {}, "unused": {}}})
    )
    monkeypatch.setattr(checker, "VALUES_SCHEMA_FILE", schema_file)

    assert checker.main() == expected_status
    assert capsys.readouterr().out == expected_output


def test_main_succeeds_when_all_definitions_are_used(tmp_path, monkeypatch):
    schema_file = tmp_path / "values.schema.json"
    schema_file.write_text(
        json.dumps({"properties": {"value": {"$ref": "#/$defs/used"}}, "$defs": {"used": {}}})
    )
    monkeypatch.setattr(checker, "VALUES_SCHEMA_FILE", schema_file)

    assert checker.main() == 0

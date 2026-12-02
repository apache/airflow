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
from unittest import mock

import pytest
from ci.prek import vendor_k8s_json_schema
from ci.prek.vendor_k8s_json_schema import migrate_refs


def test_migrate_refs_preserves_instance_data():
    schema = {
        "properties": {
            "default": {"$ref": "#/definitions/shared"},
            "examples": {"items": {"$ref": "#/definitions/shared"}},
        },
        "patternProperties": {"^item": {"$ref": "#/definitions/shared"}},
        "items": {"$ref": "#/definitions/shared"},
        "allOf": [{"$ref": "#/definitions/shared"}],
        "prefixItems": [{"$ref": "#/definitions/shared"}],
        "default": {"$ref": "#/definitions/instance"},
        "examples": [{"$ref": "#/definitions/instance"}],
    }

    migrate_refs(schema)

    assert schema == {
        "properties": {
            "default": {"$ref": "#/$defs/shared"},
            "examples": {"items": {"$ref": "#/$defs/shared"}},
        },
        "patternProperties": {"^item": {"$ref": "#/$defs/shared"}},
        "items": {"$ref": "#/$defs/shared"},
        "allOf": [{"$ref": "#/$defs/shared"}],
        "prefixItems": [{"$ref": "#/$defs/shared"}],
        "default": {"$ref": "#/definitions/instance"},
        "examples": [{"$ref": "#/definitions/instance"}],
    }


@mock.patch("ci.prek.vendor_k8s_json_schema.get_remote_schema", autospec=True)
def test_vendoring_migrates_and_keeps_remote_refs_stable(get_remote_schema, tmp_path, monkeypatch):
    schema_file = tmp_path / "values.schema.json"
    schema_file.write_text(
        json.dumps(
            {
                "properties": {"resource": {"$ref": "#/definitions/io.k8s.Outer"}},
                "definitions": {"local": {"type": "string"}},
            }
        )
    )
    monkeypatch.setattr(vendor_k8s_json_schema, "VALUES_SCHEMA_FILE", schema_file)
    get_remote_schema.return_value = {
        "definitions": {
            "io.k8s.Outer": {"properties": {"child": {"$ref": "#/definitions/io.k8s.Inner"}}},
            "io.k8s.Inner": {"type": "string"},
        }
    }

    vendor_k8s_json_schema.main()
    result = json.loads(schema_file.read_text())
    assert "definitions" not in result
    assert result["properties"]["resource"]["$ref"] == "#/$defs/io.k8s.Outer"
    assert result["$defs"]["io.k8s.Outer"]["properties"]["child"]["$ref"] == "#/$defs/io.k8s.Inner"
    assert result["$defs"]["io.k8s.Inner"] == {"type": "string"}
    assert result["$defs"]["local"] == {"type": "string"}

    vendor_k8s_json_schema.main()
    assert json.loads(schema_file.read_text()) == result


def test_vendoring_rejects_ambiguous_definition_keys(tmp_path, monkeypatch):
    schema_file = tmp_path / "values.schema.json"
    schema_file.write_text('{"definitions": {}, "$defs": {}}')
    monkeypatch.setattr(vendor_k8s_json_schema, "VALUES_SCHEMA_FILE", schema_file)

    with pytest.raises(ValueError, match="both definitions and"):
        vendor_k8s_json_schema.main()

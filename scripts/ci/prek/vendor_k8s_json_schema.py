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
# /// script
# requires-python = ">=3.11,<3.12"
# dependencies = [
#   "requests==2.32.3",
# ]
# ///
from __future__ import annotations

import copy
import json
from collections.abc import Iterator

import requests
from common_prek_utils import AIRFLOW_ROOT_PATH

K8S_DEFINITIONS = (
    "https://raw.githubusercontent.com/yannh/kubernetes-json-schema"
    "/master/v1.31.0-standalone-strict/_definitions.json"
)
VALUES_SCHEMA_FILE = AIRFLOW_ROOT_PATH / "chart/values.schema.json"
_SCHEMA_MAP_KEYWORDS = frozenset(
    {"properties", "patternProperties", "definitions", "$defs", "dependentSchemas"}
)
_SCHEMA_VALUE_KEYWORDS = frozenset(
    {
        "items",
        "additionalItems",
        "additionalProperties",
        "unevaluatedItems",
        "unevaluatedProperties",
        "contains",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
        "allOf",
        "anyOf",
        "oneOf",
        "prefixItems",
    }
)


def find_refs(props: dict) -> Iterator[str]:
    for value in props.values():
        if "$ref" in value:
            yield value["$ref"]

        if "items" in value:
            if "$ref" in value["items"]:
                yield value["items"]["$ref"]

        if "properties" in value:
            yield from find_refs(value["properties"])


def get_remote_schema(url: str) -> dict:
    req = requests.get(url)
    req.raise_for_status()
    return req.json()


def find_subschemas(node: dict) -> Iterator[dict]:
    for keyword, children in node.items():
        if keyword in _SCHEMA_MAP_KEYWORDS and isinstance(children, dict):
            yield from (child for child in children.values() if isinstance(child, dict))
        elif keyword in _SCHEMA_VALUE_KEYWORDS:
            if isinstance(children, dict):
                yield children
            elif isinstance(children, list):
                yield from (child for child in children if isinstance(child, dict))


def migrate_refs(node: dict) -> None:
    ref = node.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/definitions/"):
        node["$ref"] = "#/$defs/" + ref.removeprefix("#/definitions/")

    for child in find_subschemas(node):
        migrate_refs(child)


def main() -> None:
    with open(VALUES_SCHEMA_FILE) as f:
        schema = json.load(f)

    if "definitions" in schema:
        if "$defs" in schema:
            raise ValueError("Schema contains both `definitions` and `$defs`")

        schema["$defs"] = schema.pop("definitions")

    migrate_refs(schema)
    schema["$defs"] = {k: v for k, v in schema.get("$defs", {}).items() if not k.startswith("io.k8s")}

    defs = get_remote_schema(K8S_DEFINITIONS)
    refs = set(find_refs(schema["properties"]))

    for _ in range(15):
        starting_refs = refs

        for ref in refs:
            ref_id = ref.split("/")[-1]
            remote_def = defs["definitions"].get(ref_id)

            if remote_def:
                remote_def = copy.deepcopy(remote_def)
                migrate_refs(remote_def)
                schema["$defs"][ref_id] = remote_def

        refs = set(find_refs(schema["$defs"]))
        if refs == starting_refs:
            break
    else:
        raise SystemExit("Wasn't able to find all nested references in 15 cycles")

    schema["$defs"] = dict(sorted(schema["$defs"].items()))
    with open(VALUES_SCHEMA_FILE, "w") as f:
        json.dump(schema, f, indent=4)
        f.write("\n")


if __name__ == "__main__":
    main()
